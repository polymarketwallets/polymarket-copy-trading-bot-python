"""Turns the fills of the traders you follow into your own orders (port of node/copytrade/src/engine.ts).

- Every fill is decided at most once: the eventId — and, for an order, a pending-order record — is written to the
  state file BEFORE the order is sent. A crash then costs at most a missed copy, never a second order, and the
  pending record lets the next run find out whether it filled.
- An order whose result is not known (killed-but-maybe-filled, or no answer) is looked up again from `tick()` until
  its fill or its absence is established — the record survives restarts.
- A target's SELL becomes a persisted exit, retried until the position is gone.
- All state changes run one at a time through a single lock.
"""
from __future__ import annotations

import asyncio
import math
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional, Protocol, TypeVar

from .config import Config, TargetConfig
from dataclasses import replace
from .filters import book_gate, market_gate, slippage_gate
from .log import Logger
from .polymarket import FEE_ROUNDING_SLACK, MAX_TAKER_FEE, SHARE_SLACK, Book, FeeRate, Market, OrderMatch, OrderOutcome, Settled, TradeFill, bookable, id_kind, market_protocol, shares_within, taker_fee, taker_fee_at, taker_fee_bound, taker_fee_least_for_price, taker_fee_most_for_price
from .state import BotState
from .units import UNIT, clamp_limit, fmt_usd, from_micro, js_num, parse_fill_ts, round_buy_shares, shell_quote, to_micro

T = TypeVar("T")

# an unconfirmed order that stays unmatched after this many lookups (and 5 minutes) had no fill
RECHECK_ATTEMPTS = 5
RECHECK_MIN_AGE_MS = 5 * 60_000
# a balance too low to sell must hold for this many readings and this long before the exit gives up
BALANCE_CONFIRM_ATTEMPTS = 5
BALANCE_CONFIRM_MS = 10 * 60_000
# an order that cannot be looked up for a day is surrendered to the operator
RECHECK_GIVE_UP_MS = 24 * 3600_000
# a booked fill not CONFIRMED as booked this long after it was booked: the operator is told
SETTLE_GRACE_MS = 5 * 60_000
CENT = 10_000
# settlement lookups per tick: the rest wait for the next one
SETTLE_LOOKUPS_PER_TICK = 5


def _stored_rate(x: dict[str, Any]) -> Optional[FeeRate]:
    """the fee schedule an order's reservation was made with ({"r", "e"} in the state, as the Node bot writes it; null =
    fee-free); one from before 1.1.1 has none: the highest"""
    if "feeRate" not in x:
        return MAX_TAKER_FEE
    v = x["feeRate"]
    return None if v is None else FeeRate(float(v["r"]), float(v["e"]))


def _rate_json(rate: Optional[FeeRate]) -> Optional[dict[str, float]]:
    return None if rate is None else {"r": rate.r, "e": rate.e}


def _with_settlement(f: TradeFill) -> TradeFill:
    """a gateway's fills with settlement filled in: one that reports none is read as before 1.1.0 (all of it settled)"""
    return f if f.confirmed is not None else replace(f, confirmed=Settled(f.shares, f.usdc, f.feeShares, f.feeUsdc))


def _settle_advice(side: str) -> str:
    """what the operator should do about a fill that did not settle as booked"""
    if side == "buy":
        return ("the books carry this BUY as booked and are not changed (a FAILED can still settle), and its reservation stays held: "
                "check on polymarket.com how many shares arrived; once it is still unsettled after a day, run "
                "`reconcile <key> --release --settled <shares that arrived> [--usdc <total paid>]`")
    return ("the books took these shares off and are not changed (a FAILED can still settle): check the order and the wallet on polymarket.com. "
            "Sell by hand only once this SELL can no longer deliver them, and only shares no other followed trader holds in this token")


class Exchange(Protocol):
    """The slice of PolymarketGateway the engine uses — a fake in tests, the real one in production."""

    @property
    def can_trade(self) -> bool: ...
    async def condition_id_for(self, token_id: str) -> str: ...
    async def market(self, condition_id: str, max_age_ms: float = 30_000, with_end_date: bool = False) -> Market: ...
    async def orderbook(self, token_id: str) -> Book: ...
    # `v2`: a Polymarket V2 position (ExchangeV3), else a CTF token — from market_protocol. Omitted = CTF only.
    async def buy_fok(self, token_id: str, condition_id: str, limit: int, shares: int, v2: Optional[bool] = None) -> OrderOutcome: ...
    async def sell_fak(self, token_id: str, condition_id: str, limit: int, shares: int, v2: Optional[bool] = None) -> OrderOutcome: ...
    async def fills_of(self, order_id: Optional[str], condition_id: str, since_ms: float, match: Optional[OrderMatch] = None) -> TradeFill: ...
    async def token_balance(self, token_id: str, v2: Optional[bool] = None) -> int: ...


def validate_reconcile(p: dict[str, Any], r: tuple[int, int]) -> None:
    """What an operator may enter for an order: never more shares than were sent, never a negative amount, and a price
    the order could actually have filled at (a BUY at its limit or better, a SELL at its limit or better), one cent of
    rounding either way. A wrong entry must not move the books — or the caps they feed."""
    shares, usdc = r
    if shares <= 0:
        raise ValueError("filled shares must be above 0 (use --none for no fill)")
    if usdc < 0:
        raise ValueError("usdc cannot be negative")
    if p.get("shares") and shares > int(p["shares"]):
        raise ValueError(f"the order was for {js_num(from_micro(int(p['shares'])))} shares; {js_num(from_micro(shares))} cannot have filled")
    if p.get("limit"):
        at_limit = shares * int(p["limit"]) // UNIT
        cent = 10_000
        # a BUY's usdc is everything it cost: its pUSD taker fee included (at most what p(1 − p) can make it)
        # (the fee at the schedule the order was sent with; the highest one for an order from before 1.1.1)
        # (price and fee at once: with p(1 − p) the total n·p + r·n·p(1 − p) only grows with p — its most is at the limit)
        rate = _stored_rate(p)
        fee_most = taker_fee_at(shares, int(p["limit"]), rate) if rate is not None and rate.e == 1 else taker_fee_bound(shares, int(p["limit"]), rate)
        most = at_limit + fee_most
        if p["side"] == "buy" and usdc > most + cent + (FEE_ROUNDING_SLACK if most > at_limit else 0):
            raise ValueError(f"{fmt_usd(usdc)} for {js_num(from_micro(shares))} shares is above the BUY limit ({fmt_usd(most)} max, fee included)")
        if p["side"] == "sell" and usdc + cent < at_limit:
            raise ValueError(f"{fmt_usd(usdc)} for {js_num(from_micro(shares))} shares is below the SELL limit ({fmt_usd(at_limit)} min)")


def _short(a: str) -> str:
    return f"{a[:6]}…{a[-4:]}"


def _avg(r: OrderOutcome) -> Optional[float]:
    return (r.usdc * UNIT // r.shares) / 1e6 if r.shares > 0 else None


def _js_round(x: float) -> int:
    return math.floor(x + 0.5)


# A position opened from a signal is booked under that signal: its fading is the only one that may sell it, and the
# signals together have one budget, apart from the traders followed.
SIGNAL_PREFIX = "signal:"
# the API rounds avgPrice to two decimals: the true entry may be this much lower, and slippage is measured from there
AVG_PRICE_ROUNDING = 0.005


def signal_target(signal_id: str) -> str:
    return f"{SIGNAL_PREFIX}{signal_id}"


class CopyEngine:
    def __init__(
        self,
        cfg: Config,
        exchange: Exchange,
        state: BotState,
        log: Logger,
        targets: Optional[dict[str, TargetConfig]],  # address → settings; None = every subscribed entity
        now: Optional[Callable[[], float]] = None,  # epoch ms
        recheck_ms: float = 30_000,  # first delay before an unconfirmed order is looked up again (doubling)
        exit_retry_ms: float = 30_000,  # first delay before a failed exit is retried (doubling, capped at 5 min)
    ) -> None:
        self.cfg = cfg
        self.exchange = exchange
        self.state = state
        self.log = log
        self.targets = targets
        self.now = now or (lambda: time.time() * 1000)
        self.recheck_ms = recheck_ms
        self.exit_retry_ms = exit_retry_ms
        self._lock = asyncio.Lock()

    def _dt(self) -> datetime:
        return datetime.fromtimestamp(self.now() / 1000, timezone.utc)

    async def _serial(self, fn: Callable[[], Awaitable[T]]) -> T:
        async with self._lock:
            return await fn()

    async def on_fill(self, fill: dict[str, Any], meta: Any) -> None:
        """The FillStream handler. Never raises: a raise would make the stream redeliver, forever."""
        source = getattr(meta, "source", None) or (meta.get("source") if isinstance(meta, dict) else "ws")

        async def run() -> None:
            try:
                await self._handle(fill, source)
            except Exception as e:  # only reached by a bug: every expected failure is a decision, a pending order or exit
                self.log.error("fill handling failed", {"eventId": fill.get("eventId"), "error": str(e)})
                self.state.mark_processed(fill["eventId"])
                self.state.log_decision({"eventId": fill["eventId"], "decision": "error", "reason": str(e)})
                self.state.save()

        await self._serial(run)

    async def on_signal(self, s: dict[str, Any]) -> None:
        """One signal, at most once. Never raises: the poller must go on to the next."""

        async def run() -> None:
            try:
                await self._handle_signal(s)
            except Exception as e:
                event_id = f"signal:{s.get('id')}"
                self.log.error("signal handling failed", {"eventId": event_id, "error": str(e)})
                self.state.mark_processed(event_id)
                self.state.log_decision({"eventId": event_id, "decision": "error", "reason": str(e)})
                self.state.save()

        await self._serial(run)

    def held_signals(self) -> list[str]:
        """the signals behind open positions and unconfirmed BUYs: their fading still has to be seen"""
        targets = [p["target"] for p in self.state.open_outcomes() if p["target"].startswith(SIGNAL_PREFIX)]
        return list(dict.fromkeys(t[len(SIGNAL_PREFIX):] for t in targets))

    async def _handle_signal(self, s: dict[str, Any]) -> None:
        state, sc = self.state, self.cfg.signals
        token_id = str(s.get("tokenId") or "")
        target = signal_target(s["id"])
        # a BUY still being confirmed may turn into a position: queue the exit anyway, it waits for the BUY
        if sc.exitOnFading and s["state"] == "fading" and (state.position(target, token_id) or self._pending_buy(target, token_id)):
            exit_id = f"signal-exit:{s['id']}"
            if state.is_processed(exit_id):
                return
            now = self.now()
            state.add_pending_exit({"eventId": exit_id, "target": target, "tokenId": token_id, "firstAt": now, "attempts": 0, "nextAt": now})
            self._decide({"eventId": exit_id, "target": target, "side": "SELL", "tokenId": token_id}, "exit_queued")
            exit_ = next(e for e in state.pending_exits() if e["target"] == target and e["tokenId"] == token_id)
            return await self._attempt_exit(exit_)
        event_id = f"signal:{s['id']}"
        if state.is_processed(event_id):
            return
        base = {"eventId": event_id, "target": target, "side": "BUY", "role": "signal", "tokenId": token_id, "price": s["avgPrice"],
                "usdc": s["usd"], "wallets": s["wallets"], "source": "signal"}
        kind = id_kind(token_id)
        if kind == "combo":
            return self._decide(base, "skipped_combo")
        if kind == "invalid":
            return self._decide(base, "skipped_invalid_token_id")
        if s["state"] == "fading":
            return self._decide(base, "skipped_signal_fading")
        if s["wallets"] < sc.minWallets:
            return self._decide(base, "skipped_signal_wallets")
        if s["usd"] < sc.minTotalUsdc:
            return self._decide(base, "skipped_signal_total")
        if sc.categories and (s.get("category") or "") not in sc.categories:
            return self._decide(base, "skipped_signal_category")
        fired = datetime.fromisoformat(s["firedAt"].replace("Z", "+00:00")).timestamp() * 1000
        age = self.now() - fired
        if not age <= sc.maxAgeSec * 1000:
            return self._decide(base, "skipped_stale", ageSec=_js_round(age / 1000))
        # one BUY per outcome across all signals: each signal is its own target, so the per-target count cannot see this
        if any(p["target"].startswith(SIGNAL_PREFIX) and p["tokenId"] == token_id for p in state.open_outcomes()):
            return self._decide(base, "skipped_max_buys_per_outcome")
        fill = {"eventId": event_id, "tokenId": token_id, "price": f"{max(0.0, s['avgPrice'] - AVG_PRICE_ROUNDING):.6f}"}
        await self._buy(fill, base, target, TargetConfig(target, orderSizeUsdc=sc.orderSizeUsdc, maxBuysPerOutcome=1),
                        signal={"maxSlippage": sc.maxSlippage, "maxOpenPerTarget": sc.maxOpenPositions})

    # ── bookkeeping
    def _decide(self, base: dict[str, Any], decision: str, **extra: Any) -> None:
        self.state.mark_processed(base["eventId"])
        self.state.log_decision({**base, "decision": decision, **extra})
        self.state.save()
        picked = {k: base[k] for k in ("side", "role", "price") if base.get(k) is not None}
        self.log.info(decision, {"target": _short(base["target"]), **picked, **extra})

    def _record(self, entry: dict[str, Any], level: str = "info") -> None:
        self.state.log_decision(entry)
        self.state.save()
        fields = {**entry, "target": _short(entry["target"]) if isinstance(entry.get("target"), str) else None}
        getattr(self.log, level)(str(entry.get("decision")), fields)

    def _commit_order(self, event_id: Optional[str], pending: dict[str, Any], entry: dict[str, Any]) -> None:
        """Persist "decided" plus a pending-order record BEFORE the order leaves: the at-most-once guarantee, and the
        record is how a fill whose answer was lost still gets booked."""
        if event_id:
            self.state.mark_processed(event_id)
        self.state.add_pending_order(pending)
        self.state.log_decision(entry)
        self.state.save()

    def _recheck_delay(self, attempts: int) -> float:
        return min(self.recheck_ms * 2**attempts, 10 * 60_000)

    def _exit_delay(self, attempts: int) -> float:
        return min(self.exit_retry_ms * 2**attempts, 5 * 60_000)

    # ── a fill arrives
    async def _handle(self, fill: dict[str, Any], source: str) -> None:
        cfg, state = self.cfg, self.state
        if state.is_processed(fill["eventId"]):
            return
        target = fill["entityId"].lower()
        base: dict[str, Any] = {
            "eventId": fill["eventId"], "target": target, "wallet": fill["wallet"], "side": fill["side"], "role": fill["role"],
            "tokenId": fill["tokenId"], "price": fill["price"], "usdc": from_micro(int(fill["usdc"])), "tx": fill["txHash"], "source": source,
        }
        tcfg = self.targets.get(target) if self.targets is not None else None
        if self.targets is not None and tcfg is None:
            return self._decide(base, "skipped_not_a_target")
        if fill["role"] not in cfg.copy.roles:
            return self._decide(base, "skipped_role")
        # a combo (combinatorial V2 position) is a multi-leg parlay traded by RFQ, never on the order book: not copyable
        kind = id_kind(fill["tokenId"])
        if kind == "combo":
            return self._decide(base, "skipped_combo")
        # an id not in canonical decimal form could be any position once parsed: never look it up or trade it
        if kind == "invalid":
            return self._decide(base, "skipped_invalid_token_id")
        # one copy per target transaction: a taker order that walks several makers, or a maker order hit several
        # times in one tx, is still one decision by the trader
        tx_key = f"{target}|{fill['txHash']}|{fill['tokenId']}|{fill['side']}"
        if state.is_handled_tx(tx_key):
            return self._decide(base, "skipped_same_tx")

        if fill["side"] == "BUY":
            # freshness is an ENTRY rule: a replay after downtime must not buy history. An exit is not subject to
            # it — if the target left while we were down, we still want out.
            age = self.now() - parse_fill_ts(fill["ts"])
            if not (age <= cfg.copy.maxFillAgeSec * 1000):  # NaN counts as stale
                return self._decide(base, "skipped_stale", ageSec=None if math.isnan(age) else _js_round(age / 1000))
            state.mark_handled_tx(tx_key)
            return await self._buy(fill, base, target, tcfg)
        state.mark_handled_tx(tx_key)
        if cfg.copy.sellMode == "none":
            return self._decide(base, "skipped_sell_mode_none")
        # a BUY still being confirmed may turn into a position: queue the exit anyway, it waits for the BUY
        if not state.position(target, fill["tokenId"]) and not self._pending_buy(target, fill["tokenId"]):
            return self._decide(base, "skipped_no_position")
        now = self.now()
        state.add_pending_exit({"eventId": fill["eventId"], "target": target, "tokenId": fill["tokenId"], "firstAt": now, "attempts": 0, "nextAt": now})
        self._decide(base, "exit_queued")
        exit_ = next(e for e in state.pending_exits() if e["target"] == target and e["tokenId"] == fill["tokenId"])
        await self._attempt_exit(exit_)

    async def _buy(self, fill: dict[str, Any], base: dict[str, Any], target: str, tcfg: Optional[TargetConfig],
                   signal: Optional[dict[str, Any]] = None) -> None:
        """`signal`: this BUY comes from a signal, which has its own slippage and position limits and no target trade size"""
        cfg, state, ex = self.cfg, self.state, self.exchange
        if not signal and from_micro(int(fill["usdc"])) < cfg.copy.minTargetNotionalUsdc:
            return self._decide(base, "skipped_small_target_trade")

        held = state.position(target, fill["tokenId"])
        max_buys = tcfg.maxBuysPerOutcome if tcfg and tcfg.maxBuysPerOutcome is not None else cfg.copy.maxBuysPerOutcome
        if held and held["buyCount"] >= max_buys:
            return self._decide(base, "skipped_max_buys_per_outcome", buyCount=held["buyCount"])
        if state.has_unknown_reservation():
            return self._decide(base, "skipped_reconcile_required")
        # an order still being confirmed on this outcome counts as open: buying again could double up
        # — and so does a booked BUY still being settled once its position is gone (an exit sold it): shares it may yet bring
        # must not land on top of a new buy (a held position adds normally: that is what DCA is). Nor does a new position open
        # while the SELL that closed the last one is settling: its exit is still open and would sell it.
        if any(p["target"] == target and p["tokenId"] == fill["tokenId"] and p["side"] == "buy" for p in state.pending_orders()) \
                or (not held and any(u["target"] == target and u["tokenId"] == fill["tokenId"] and not u.get("sharesSettled") for u in state.unsettled())) \
                or (not held and any(e["target"] == target and e["tokenId"] == fill["tokenId"] for e in state.pending_exits())):
            # (nor while an exit is still open on it with no position: a crash before it closed must not let it sell a new one)
            return self._decide(base, "skipped_order_unconfirmed")
        # the caps count unconfirmed BUYs too: each may turn out filled, and all of them together must still fit
        # inside the limits the user set
        if not held:
            open_ = state.open_outcomes()
            per_target = signal["maxOpenPerTarget"] if signal else cfg.copy.maxOpenPositionsPerTarget
            mine = [p for p in open_ if (p["target"].startswith(SIGNAL_PREFIX) if signal else p["target"] == target)]
            if len(mine) >= per_target:
                return self._decide(base, "skipped_target_position_cap")
            if len(open_) >= cfg.copy.maxOpenPositions:
                return self._decide(base, "skipped_position_cap")
        budget = to_micro(tcfg.orderSizeUsdc if tcfg and tcfg.orderSizeUsdc is not None else cfg.copy.orderSizeUsdc)
        committed = state.spent_today(self._dt()) + state.reserved_usdc()
        if cfg.risk.maxDailySpendUsdc > 0 and committed + budget > to_micro(cfg.risk.maxDailySpendUsdc):
            return self._decide(base, "skipped_daily_spend_cap", spentToday=fmt_usd(state.spent_today(self._dt())), reserved=fmt_usd(state.reserved_usdc()))

        try:
            condition_id = held["conditionId"] if held else await ex.condition_id_for(fill["tokenId"])
            market = await ex.market(condition_id, 30_000, cfg.copy.minSecondsToEndDate > 0 or cfg.copy.maxSecondsToEndDate > 0)
        except Exception as e:
            return self._decide(base, "skipped_market_lookup_failed", reason=str(e)[:200])
        mg = market_gate(market, "buy", cfg.copy, self.now())
        if not mg["ok"]:
            return self._decide(base, "skipped_market", reason=mg["reason"])
        outcome = next((t for t in market.tokens if t.tokenId == fill["tokenId"]), None)
        if outcome is None:
            return self._decide(base, "skipped_token_not_in_market")
        # CTF token or V2 position: signed for different exchanges. When the market and the id disagree, do not guess.
        proto = market_protocol(market, fill["tokenId"])
        if not proto["ok"]:
            return self._decide(base, "skipped_market_version", reason=proto["reason"])
        try:
            book = await ex.orderbook(fill["tokenId"])
        except Exception as e:
            return self._decide(base, "skipped_book_failed", reason=str(e)[:200])
        bg = book_gate(book, "buy", cfg.copy)
        if not bg["ok"]:
            return self._decide(base, "skipped_book", reason=bg["reason"])
        ask = book.asks[0].price
        sg = slippage_gate(ask, to_micro(fill["price"]), replace(cfg.copy, maxSlippage=signal["maxSlippage"]) if signal else cfg.copy)
        if not sg["ok"]:
            return self._decide(base, "skipped_slippage", reason=sg["reason"])

        limit = clamp_limit(ask, book.tickSize)
        # the taker fee (pUSD, on top of the price) is part of what a BUY spends: the size holds it within the order's budget,
        # and the daily cap counts it — at most what p(1 − p) can make it (dry-run alike: it shows what live would do)
        # (a gateway that cannot read it at all: unknown, not free)
        fee_rate: Optional[FeeRate] = MAX_TAKER_FEE
        fee_known = False
        if hasattr(ex, "fee_rate"):
            try:
                fee_rate, fee_known = await ex.fee_rate(condition_id), True
            except Exception:
                fee_rate, fee_known = MAX_TAKER_FEE, False
        # (the lookups took time: the market's window is checked again as of now)
        mg_now = market_gate(market, "buy", cfg.copy, self.now())
        if not mg_now["ok"]:
            return self._decide(base, "skipped_market", reason=mg_now["reason"])
        shares = shares_within(budget, limit, fee_rate)
        if shares <= 0 or (book.minOrderSize and shares < book.minOrderSize):
            return self._decide(base, "skipped_below_min_order", shares=from_micro(shares), min=from_micro(book.minOrderSize) if book.minOrderSize else None)
        pos = {"target": target, "tokenId": fill["tokenId"], "conditionId": condition_id, "question": market.question, "outcome": outcome.outcome}

        key = f"buy|{fill['eventId']}"
        now = self.now()
        # (with the room the exchange's own rounding of the fee may take: what the size was made to fit)
        fee_most = taker_fee_bound(shares, limit, fee_rate)
        reserve = shares * limit // UNIT + fee_most + (FEE_ROUNDING_SLACK if fee_most > 0 else 0)
        if cfg.risk.maxDailySpendUsdc > 0 and committed + reserve > to_micro(cfg.risk.maxDailySpendUsdc):
            return self._decide(base, "skipped_daily_spend_cap", spentToday=fmt_usd(state.spent_today(self._dt())), reserved=fmt_usd(state.reserved_usdc()),
                                withFee=fmt_usd(reserve))
        if cfg.mode == "dry-run":
            # a live order at a limit below the ask (its price grid rounds it down) fills nothing: nor does the simulation
            if ask > limit:
                return self._decide(base, "skipped_book", reason=f"ask {js_num(from_micro(ask))} is above the highest price this market accepts ({js_num(from_micro(limit))})")
            # the simulated fill at the ask, its fee as the market's schedule makes it — and when that cannot be read, the most
            # it can be (said: feeEstimated), as live reserves it
            fee = taker_fee(shares, ask, fee_rate) if fee_known else taker_fee_bound(shares, ask, MAX_TAKER_FEE)
            usdc = shares * ask // UNIT
            state.add_buy(pos, shares, usdc + fee)
            state.add_spend(usdc + fee, self._dt())
            return self._decide(base, "dry_run_buy", shares=from_micro(shares), fillPrice=from_micro(ask), cost=fmt_usd(usdc + fee),
                                **({"fee": fmt_usd(fee)} if fee > 0 else {}), **({} if fee_known else {"feeEstimated": True}),
                                market=market.question, outcome=outcome.outcome)
        self._commit_order(fill["eventId"], {"key": key, "side": "buy", "orderId": None, **pos, "shares": str(shares), "limit": str(limit),
                                             "reserveUsdc": str(reserve), "feeRate": _rate_json(fee_rate), "sentAt": now, "attempts": 0, "nextAt": now + self._recheck_delay(0)},
                           {**base, "decision": "buy_submitted", "limit": from_micro(limit), "shares": from_micro(shares)})
        r = await ex.buy_fok(fill["tokenId"], condition_id, limit, shares, proto["v2"])
        self._after_order(key, r, base, {"market": market.question, "outcome": outcome.outcome})

    def _after_order(self, key: str, r: OrderOutcome, base: dict[str, Any], extra: dict[str, Any]) -> None:
        """Book what an order did, or leave its pending record for tick() to resolve."""
        state = self.state
        found = next((x for x in state.pending_orders() if x["key"] == key), None)
        if found is None:
            return
        # the signed order carries fewer shares than asked (SDK rounding): that is the order's size from here on
        if r.sentShares is not None and r.sentShares < int(found.get("shares") or 0):
            state.update_pending_order(key, shares=str(r.sentShares))
        p = next(x for x in state.pending_orders() if x["key"] == key)
        if r.status == "filled" and not (r.unconfirmed and not r.orderId):
            state.remove_pending_order(key)
            # a pUSD fee is booked only for what is CONFIRMED: the rest stays in the reservation until the watch sees it settle
            # (a gateway written before 1.1.1 reports confirmed as (shares, net, usdc): no fee in it)
            fee = (r.confirmed[3] if r.confirmed and len(r.confirmed) > 3 else 0) if r.unconfirmed else r.feeUsdc
            self._book(p, TradeFill(shares=r.shares, usdc=r.usdc, feeUsdc=fee, feeShares=r.shares - r.netShares, orderIds=[r.orderId]))
            if r.unconfirmed:
                wk = self._watch_settlement(p, r.orderId, r.shares, r.netShares, r.usdc, r.toldShares, r.totalUnknown, r.observedShares, r.confirmed,
                                            fee=0 if r.netShares < r.shares else fee)
                # every share CONFIRMED already, only the fee open: nothing waits on its shares (exits, new buys)
                if wk and r.sharesSettled:
                    u = next((x for x in state.unsettled() if x["key"] == wk), None)
                    if u:
                        state.update_unsettled(wk, sharesSettled=True, **self._fee_only_reserve(u, int(u["netShares"])))
                # a SELL's pnl is logged below with the fee known now: a larger one CONFIRMED later corrects it
                if wk and p["side"] == "sell":
                    # (its pnl is logged below: with its fee if the fee could be read (exact), else without — then the fee read
                    # once it settles corrects it)
                    state.update_unsettled(wk, confirmedFeeUsdc=str(r.confirmed[3] if r.confirmed and len(r.confirmed) > 3 else 0),
                                           **({"pnlFeeUsdc": str(r.feeUsdc), "pnlShares": str(r.observed[0] if r.observed is not None else r.shares)}
                                              if r.feeUnknown else {}))
                elif wk and r.confirmed and len(r.confirmed) > 3 and not r.feeUnknown:  # (a gateway from before 1.1.1 says no fee: not read)
                    # the shares whose fee is booked: what is CONFIRMED, if its fee could be read
                    u = next((x for x in state.unsettled() if x["key"] == wk), None)
                    if u:
                        state.update_unsettled(wk, **self._covering(u, r.confirmed[1]))
            # what was seen filled is logged; a SELL's books may take off more (shares that may still go: see bookable)
            seen_shares, seen_usdc = r.observed if r.observed is not None else (r.shares, r.usdc)
            self._record({**base, "decision": "bought" if p["side"] == "buy" else "sold", "orderId": r.orderId,
                          "shares": from_micro(r.netShares if p["side"] == "buy" else seen_shares), "usdc": fmt_usd(seen_usdc),
                          **({"feeUnknown": True} if r.feeUnknown else {"fee": fmt_usd(r.feeUsdc)}), "avg": (seen_usdc * UNIT // seen_shares) / 1e6 if seen_shares > 0 else None,
                          **({"bookedOff": from_micro(r.shares)} if r.observed is not None else {}),
                          **({"settlement": "pending"} if r.unconfirmed else {}), **extra})
            return
        # filled but not settled, and no order id to watch it by: it stays open — the id-less path hands it to the operator
        if r.status == "failed":
            state.remove_pending_order(key)
            self._record({**base, "decision": "buy_rejected" if p["side"] == "buy" else "sell_rejected", "reason": r.reason})
            return
        # none / unknown: it may still have filled — keep the record, tick() will find out
        # (a fill reported without an order id is evidence of a match: the order is never given up as unfilled, only handed
        # to the operator)
        state.update_pending_order(key, orderId=r.orderId or None, **({"sawFailed": True} if r.sawFailed else {}),
                                   **({"sawMatched": True} if r.status == "filled" or r.sawMatched else {}),
                                   **({"toldShares": str(r.toldShares)} if r.status == "none" and r.toldShares else {}),
                                   **({"seenShares": str(r.seenShares)} if r.seenShares else {}),
                                   **({"observedShares": str(r.observedShares)} if r.status == "none" and r.observedShares else {}))
        self._record({**base, "decision": "buy_unconfirmed" if p["side"] == "buy" else "sell_unconfirmed", "orderId": r.orderId or None, "reason": r.reason},
                     "warn" if r.status == "unknown" else "info")

    @staticmethod
    def _fee_most_of(w: dict[str, Any], shares: int) -> int:
        """The most a BUY's taker fee can be for `shares`: what was booked for the shares its fee was read for, and the most the
        order's schedule makes of the rest (with the exchange's rounding room when any of it is still to come)."""
        rest = max(shares - int(w.get("feeCoveredShares") or 0), 0)
        bound = taker_fee_bound(rest, int(w.get("limit") or UNIT // 2), _stored_rate(w)) if rest > 0 else 0
        return int(w.get("feeUsdc") or 0) + bound + (FEE_ROUNDING_SLACK if bound > 0 else 0)

    @staticmethod
    def _fee_only_reserve(w: dict[str, Any], net: int) -> dict[str, str]:
        """A BUY whose shares are all settled waits only for its fee: of its reservation, it keeps at most the most that fee
        can still be (the price is spent, nothing more can fill) — the rest of the day's room is free again."""
        if w["side"] != "buy":
            return {}
        bound = taker_fee_bound(net, int(w.get("limit") or UNIT // 2), _stored_rate(w))
        most = bound + (FEE_ROUNDING_SLACK if bound > 0 else 0) - int(w.get("feeUsdc") or 0)  # (with the exchange's rounding room)
        return {"reserveUsdc": str(max(0, min(most, int(w.get("reserveUsdc") or 0))))}

    def _close_idle_exit(self, target: str, token_id: str) -> Callable[[], None]:
        """The settlement that kept an exit waiting is in, and nothing is left to sell nor can come: the exit is done now —
        not at its next retry, by which time a new BUY of the same outcome could have opened a position it would sell."""
        state = self.state

        def none() -> None:
            return None
        if not any(e["target"] == target and e["tokenId"] == token_id for e in state.pending_exits()) or state.position(target, token_id):
            return none
        if self._pending_buy(target, token_id) or self._settling_sell(target, token_id):
            return none
        if any(p["target"] == target and p["tokenId"] == token_id for p in state.pending_orders()):
            return none
        if any(u["target"] == target and u["tokenId"] == token_id and u["side"] == "sell" and not u.get("sharesSettled") for u in state.unsettled()):
            return none
        state.remove_pending_exit(target, token_id)
        # only the state here: the caller's own records save it (with theirs first), then this one is said
        return lambda: self._record({"eventId": f"exit:{target}:{token_id}", "target": target, "tokenId": token_id, "side": "SELL", "decision": "exit_done"})

    def _settling_sell(self, target: str, token_id: str) -> bool:
        """a SELL on this outcome still being settled (not expired: an expired one waits for the operator's release)"""
        return any(u["side"] == "sell" and u["target"] == target and u["tokenId"] == token_id and not u.get("expired") and not u.get("sharesSettled")
                   for u in self.state.unsettled())

    def _pending_buy(self, target: str, token_id: str) -> bool:
        """A BUY on this outcome that may still change what we hold: an order not confirmed yet, or a booked fill whose
        settlement is still being checked (its shares may not be in the wallet yet)."""
        return any(p["side"] == "buy" and p["target"] == target and p["tokenId"] == token_id for p in self.state.pending_orders()) \
            or any(u["side"] == "buy" and u["target"] == target and u["tokenId"] == token_id and not u.get("marketClosed") and not u.get("sharesSettled")
                   for u in self.state.unsettled())

    def _needs_reconcile(self, p: dict[str, Any], reason: str) -> None:
        """Hand an order to a human. It stays pending — reservation and all — until reconcile()."""
        self.state.update_pending_order(p["key"], needsReconcile=reason)
        self._record({"eventId": f"recheck:{p['key']}", "target": p["target"], "decision": "order_needs_reconcile", "side": p["side"],
                      "orderId": p["orderId"], "tokenId": p["tokenId"], "key": p["key"], "reason": reason}, "error")

    async def release_settlement(self, key: str, settled: int, paid_usdc: Optional[int] = None, fee_usdc: Optional[int] = None) -> None:
        """The operator's word on an expired watch (only those: one still being looked up is not theirs to end): `settled`
        = the shares this order really settled, read off polymarket.com (a BUY: the shares that arrived, fees taken). A SELL that delivered more than was booked takes the
        rest off the position (less was already off the books; what is left in the wallet is sold by hand); a BUY's position
        moves to what it really got, for `paid_usdc` (required when it differs). Its protection ends."""

        async def run() -> None:
            nonlocal settled, fee_usdc
            w = next((x for x in self.state.unsettled() if x["key"] == key), None)
            if w is None:
                raise RuntimeError(f"no fill being settled under {key}")
            if not w.get("expired"):
                raise RuntimeError(f"{key} is still being settled by the bot: only a fill unsettled after a day is released by hand")
            if settled < 0:
                raise RuntimeError("settled cannot be negative")
            booked = int(w["shares"])
            most = max(int(w.get("askedShares") or 0), booked)
            if settled > most:
                raise RuntimeError(f"the order was for {js_num(from_micro(most))} shares; {js_num(from_micro(settled))} cannot have settled")
            # nor less than was seen CONFIRMED (final): a BUY counts what arrived, net of its fee shares
            least = int((w.get("confirmedNetShares") if w["side"] == "buy" else w.get("confirmedShares")) or 0)
            if settled < least:
                raise RuntimeError(f"{js_num(from_micro(least))} shares of it were seen CONFIRMED; {js_num(from_micro(settled))} cannot be all that settled")
            # its shares settled already (the books carry them): only its fee is open — the shares cannot be told again
            if w.get("sharesSettled"):
                exact = int((w.get("netShares") or w["shares"]) if w["side"] == "buy" else w["shares"])
                if not exact - SHARE_SLACK <= settled <= exact + SHARE_SLACK:
                    raise RuntimeError(f"its shares settled already as {js_num(from_micro(exact))}: only its fee is open — give --settled {js_num(from_micro(exact))}")
                settled = exact  # (the slack is for typing it: the books do not move)
            late_sold = 0
            cost_back = 0
            pnl_fix: Optional[int] = None
            if w["side"] == "sell":
                # a SELL whose pnl was logged with a fee not yet final: the taker fee it really paid says what that pnl missed
                if w.get("pnlFeeUsdc") is not None:
                    if fee_usdc is None:
                        raise RuntimeError("this SELL's pnl was logged before its taker fee was known: release it with the taker fee it really paid: --fee <usdc> (0 if none)")
                    most_fee = taker_fee_bound(settled, UNIT // 2, MAX_TAKER_FEE) + CENT
                    if fee_usdc < 0 or fee_usdc > most_fee:
                        raise RuntimeError(f"a taker fee of {fmt_usd(fee_usdc)} cannot be right for {js_num(from_micro(settled))} shares ({fmt_usd(most_fee)} at most)")
                    least_fee = int(w.get("confirmedFeeUsdc") or 0)
                    if fee_usdc + CENT < least_fee:
                        raise RuntimeError(f"a taker fee of {fmt_usd(least_fee)} was seen CONFIRMED; {fmt_usd(fee_usdc)} cannot be all it paid")
                    pnl_fix = int(w["pnlFeeUsdc"]) - self._fee_of_pnl_shares(w, fee_usdc, settled)
                if settled > booked:
                    self.state.reduce(w["target"], w["tokenId"], settled - booked)
            else:
                # a BUY: `settled` = the shares that really arrived (fees taken). Other than booked, or with what it really cost
                # given, the position takes both; the daily spend only ever goes up
                booked_net = int(w.get("netShares") or w["shares"])
                # what it cost always comes with it: a fee not yet seen CONFIRMED is in no other figure
                if paid_usdc is None:
                    raise RuntimeError("a BUY is released with what it really cost, its taker fee included: --usdc <total paid>")
                if paid_usdc is not None:
                    if paid_usdc < 0:
                        raise RuntimeError("usdc cannot be negative")
                    # nor less than what was seen CONFIRMED (final)
                    floor = int(w.get("confirmedUsdc") or 0) + int(w.get("feeUsdc") or 0)  # CONFIRMED price and the fee booked for it
                    if paid_usdc + CENT < floor:
                        raise RuntimeError(f"{fmt_usd(floor)} of it was seen CONFIRMED (fee included); {fmt_usd(paid_usdc)} cannot be all it cost")
                    # nothing can have cost more than the order's size at its limit, plus the most its taker fee can be (a cent of rounding)
                    # (its shares settled already: what they cost is known — only the fee of them is open)
                    if w.get("sharesSettled"):
                        cap = (int(w.get("usdc") or 0) + taker_fee_bound(int(w.get("netShares") or w["shares"]), int(w.get("limit") or UNIT // 2), _stored_rate(w))
                               + CENT + FEE_ROUNDING_SLACK)
                        if paid_usdc > cap:
                            raise RuntimeError(f"its shares settled for {fmt_usd(int(w.get('usdc') or 0))}: with the most their fee can be, {fmt_usd(cap)} at most; "
                                               f"{fmt_usd(paid_usdc)} cannot be right")
                    elif w.get("limit"):
                        # the shares that really arrived, at the limit, and their fee at the schedule the order was sent with — an
                        # order whose fee came in shares (before V2) arrived net of it: its size bounds it as before
                        fee_in_shares = int(w.get("netShares") or w["shares"]) < int(w["shares"])
                        n = most if fee_in_shares else settled
                        f_most = 0 if fee_in_shares else self._fee_most_of(w, n)  # (its fee was in shares: no pUSD fee)
                        # (the shares seen CONFIRMED at what they cost, the rest at most at the limit)
                        sure_n = int(w.get("confirmedNetShares") or 0)
                        sure = sure_n if not fee_in_shares and w.get("confirmedUsdc") is not None and sure_n <= n else 0
                        price_most = (int(w["confirmedUsdc"]) if sure > 0 else 0) + (n - sure) * int(w["limit"]) // UNIT
                        # (with p(1 − p): price and fee of the shares not seen CONFIRMED peak together at the limit — the fee taken there)
                        rate_w = _stored_rate(w)
                        # (the shares a lookup read the fee of need not be among those another saw CONFIRMED: beyond the fee booked, the
                        # CONFIRMED shares take at most the schedule's bound — their price is known — and the rest price and fee at the limit)
                        joint = (int(w.get("feeUsdc") or 0) + taker_fee_bound(sure, int(w["limit"]), rate_w)
                                 + taker_fee_at(n - sure, int(w["limit"]), rate_w) + FEE_ROUNDING_SLACK
                                 if not fee_in_shares and rate_w is not None and rate_w.e == 1 and sure < n else None)
                        cap = price_most + (joint if joint is not None and joint < f_most else f_most) + CENT
                        if paid_usdc > cap:
                            raise RuntimeError(f"the BUY could cost at most {fmt_usd(cap)}; {fmt_usd(paid_usdc)} cannot be right")
                    # `paid_usdc` is everything it cost, fee included: so are the cost and the spend booked for it so far
                    fee = int(w.get("feeUsdc") or 0)
                    booked_usdc = int(w.get("usdc") or 0) + fee
                    pos_of = {"target": w["target"], "tokenId": w["tokenId"], "conditionId": w["conditionId"],
                              "question": w.get("question"), "outcome": w.get("outcome")}
                    # shares that never came off the books (and off this watch's count, before any fee is split by it); a position
                    # they empty leaves what it still cost as the logged pnl's correction
                    def drop_missing(cost_delta: int) -> int:
                        # its market resolved: nothing goes back on the books — what it cost other than booked is the logged pnl's
                        # (the payout logged when it resolved counted the shares on the books: a resolution with a BUY still settling
                        # is flagged includesUnsettled — correcting that payout is not done here)
                        if w.get("marketClosed"):
                            return cost_delta
                        before = self.state.position(w["target"], w["tokenId"])
                        # (this watch first: then the position, which keeps what all its BUYs hold within what it has)
                        if settled < booked_net:
                            gone = booked_net - settled
                            now_w = next((x for x in self.state.unsettled() if x["key"] == w["key"]), w)

                            def less(v: Any) -> str:
                                return str(max(int(v or 0) - gone, 0))
                            self.state.update_unsettled(w["key"], netShares=str(settled), heldShares=less(now_w.get("heldShares")),
                                                        uncoveredHeld=less(now_w.get("uncoveredHeld") or now_w.get("heldShares")))
                        self.state.add_confirmed(pos_of, settled - booked_net, cost_delta)
                        # what the position could not take (it is gone — or was, the sales having taken it — or its cost would go
                        # below 0) was the logged pnl's: a cost left over is what that pnl missed (> 0), one taken off too much is what
                        # it over-counted (< 0)
                        after = self.state.position(w["target"], w["tokenId"])
                        want = (int(before["costUsdc"]) if before else 0) + cost_delta
                        return want if not after else (want if int(after["costUsdc"]) == 0 and want < 0 else 0)
                    sure_net = int(w.get("confirmedNetShares") or 0)
                    sure_exact = w.get("confirmedUsdc") is not None and sure_net + SHARE_SLACK >= settled and sure_net <= settled + SHARE_SLACK
                    # fewer shares than booked and the history short of them: what it cost cannot be told into price and fee — the
                    # operator gives the fee (the shares that never came go off at their price, the fee is split as a late fee is)
                    # (a pre-V2 order's fee came in shares: no pUSD fee to give)
                    fee_in_shares = int(w.get("netShares") or w["shares"]) < int(w["shares"])
                    if not w.get("sharesSettled") and settled < booked_net and not sure_exact and not fee_in_shares and _stored_rate(w) is not None and fee_usdc is None:
                        raise RuntimeError("fewer shares came than were booked, and the history does not show their price: give the taker fee it paid too: "
                                           "--fee <usdc> (0 if none)")
                    # the price of what came known exactly (seen CONFIRMED): its fee is the rest — given or not, the same books follow
                    if sure_exact and not fee_in_shares and fee_usdc is None:
                        implied0 = paid_usdc - int(w["confirmedUsdc"])
                        fee_usdc = 0 if -CENT <= implied0 < 0 else implied0  # (a cent under: rounding, not a negative fee)
                    # (the schedule and the price bound the fee: with p(1 − p) — which is concave — trades of n shares that cost c in all
                    # take at most r·c·(1 − c/n), and at the limit L at least r·c·(1 − L); a power above 1 at most r·c)
                    rate = _stored_rate(w)

                    # (at the fee's own precision: the rate is not rounded to the micro here)
                    def by_price(price: int, n: int) -> Optional[int]:
                        f = taker_fee_most_for_price(n, price, rate)
                        return None if f is None else f + CENT + FEE_ROUNDING_SLACK

                    def least_by_price(price: int) -> Optional[int]:
                        # (every trade at p ≤ L pays r·p(1 − p) ≥ r·p(1 − L): the whole fee is at least r·c·(1 − L), and the fee booked)
                        if rate is None or rate.e != 1 or not w.get("limit"):
                            return None
                        by_schedule = taker_fee_least_for_price(price, int(w["limit"]), rate) or 0
                        return max(by_schedule, int(w.get("feeUsdc") or 0)) - CENT
                    if fee_usdc is not None:
                        # the fee and the price it leaves must each be possible: the fee at most what the order's schedule makes of the
                        # shares that came (a cent of rounding), the price no less than seen CONFIRMED and no more than at the limit
                        lim = int(w.get("limit") or UNIT // 2)
                        most_fee = self._fee_most_of(w, settled) + CENT
                        if fee_usdc < 0 or fee_usdc > paid_usdc or fee_usdc > most_fee:
                            raise RuntimeError(f"a taker fee of {fmt_usd(fee_usdc)} cannot be right for {js_num(from_micro(settled))} shares ({fmt_usd(most_fee)} at most)")
                        # nor less than the fee booked for it already (seen CONFIRMED): it cannot be taken back
                        if fee_usdc + CENT < int(w.get("feeUsdc") or 0):
                            raise RuntimeError(f"a taker fee of {fmt_usd(int(w.get('feeUsdc') or 0))} was booked for it already (CONFIRMED); "
                                               f"{fmt_usd(fee_usdc)} cannot be all it paid")
                        price = paid_usdc - fee_usdc
                        if price + CENT < int(w.get("confirmedUsdc") or 0):
                            raise RuntimeError(f"{fmt_usd(int(w.get('confirmedUsdc') or 0))} of its price was seen CONFIRMED; {fmt_usd(price)} without the fee cannot be it")
                        gross = most if fee_in_shares else settled  # (its fee in shares: what it paid for was more than what came)
                        # (the shares seen CONFIRMED at what they cost, the rest at most at the limit)
                        sure_n = int(w.get("confirmedNetShares") or 0)
                        sure = sure_n if not fee_in_shares and w.get("confirmedUsdc") is not None and sure_n <= gross else 0
                        most2 = (int(w["confirmedUsdc"]) if sure > 0 else 0) + (gross - sure) * lim // UNIT
                        if price > most2 + CENT:
                            raise RuntimeError(f"{fmt_usd(price)} without the fee is more than {js_num(from_micro(gross))} shares can have cost ({fmt_usd(most2)})")
                        cap_p = by_price(price, gross)
                        if cap_p is not None and fee_usdc > cap_p:
                            raise RuntimeError(f"a taker fee of {fmt_usd(fee_usdc)} cannot be right for {js_num(from_micro(gross))} shares at {fmt_usd(price)} ({fmt_usd(cap_p)} at most)")
                        floor_p = least_by_price(price)
                        if floor_p is not None and fee_usdc < floor_p:
                            raise RuntimeError(f"a taker fee of {fmt_usd(fee_usdc)} cannot be right for {js_num(from_micro(gross))} shares at {fmt_usd(price)} ({fmt_usd(floor_p)} at least)")
                    # the price of what came known exactly (seen CONFIRMED): the rest of what it cost is its fee — which must be one the
                    # order's schedule can make of those shares, and the fee given (if any) must be it
                    if sure_exact and not fee_in_shares:
                        implied = paid_usdc - int(w["confirmedUsdc"])
                        # (the fee booked for what its fee was read for, at most the schedule's for the rest)
                        most_fee = self._fee_most_of(w, settled) + CENT
                        cap_p = by_price(int(w["confirmedUsdc"]), settled)
                        most3 = cap_p if cap_p is not None and cap_p < most_fee else most_fee
                        if implied > most3:
                            raise RuntimeError(f"its shares settled for {fmt_usd(int(w['confirmedUsdc']))}: {fmt_usd(paid_usdc)} leaves a fee of {fmt_usd(implied)}, "
                                               f"more than {fmt_usd(most3)} it can be")
                        if fee_usdc is not None and (fee_usdc > implied + CENT or fee_usdc + CENT < implied):
                            raise RuntimeError(f"its shares settled for {fmt_usd(int(w['confirmedUsdc']))}: the fee is {fmt_usd(implied)} of {fmt_usd(paid_usdc)}, "
                                               f"not {fmt_usd(fee_usdc)}")
                    if w.get("sharesSettled"):
                        # its shares and their price are settled: only a fee beyond what was booked can move — never the price
                        if paid_usdc > booked_usdc:
                            late_sold = self._split_late(w, paid_usdc - booked_usdc)
                    elif settled < booked_net and sure_exact and paid_usdc > int(w["confirmedUsdc"]) + fee:
                        # fewer shares than booked, their price known (what was seen CONFIRMED is exactly them): the shares that never
                        # came go off at what they were booked for, and the rest of what it cost is fee — split as a late fee is
                        left = drop_missing(int(w["confirmedUsdc"]) - int(w.get("usdc") or 0))
                        late_sold, cost_back = late_sold + max(left, 0), cost_back + max(-left, 0)
                        late_sold += self._split_late(w, paid_usdc - int(w["confirmedUsdc"]) - fee)
                    elif settled <= booked_net and fee_usdc is not None:
                        # the fee given (as many or fewer shares): the price of what came is the rest — it moves the position's cost (and
                        # the missing shares go off at the difference), the fee beyond what was booked is split as a late fee is
                        left = drop_missing(paid_usdc - fee_usdc - int(w.get("usdc") or 0))
                        late_sold, cost_back = late_sold + max(left, 0), cost_back + max(-left, 0)
                        more = fee_usdc - fee
                        if more > 0:
                            late_sold += self._split_late(w, more)
                        elif more < 0:
                            cost_back += -more
                    elif settled <= booked_net and paid_usdc > booked_usdc:
                        # more cost and no more shares: the shares sold before take their part as a pnl correction (as a late fee does)
                        if settled < booked_net:
                            left = drop_missing(0)
                            late_sold, cost_back = late_sold + max(left, 0), cost_back + max(-left, 0)
                        late_sold += self._split_late(w, paid_usdc - booked_usdc)
                    else:
                        left = drop_missing(paid_usdc - booked_usdc)
                        late_sold, cost_back = late_sold + max(left, 0), cost_back + max(-left, 0)
                    spent_so_far = int(w.get("spentUsdc") or w.get("usdc") or 0) + fee
                    if paid_usdc > spent_so_far:
                        self.state.add_spend(paid_usdc - spent_so_far, self._dt())
            self.state.remove_unsettled(key)
            exit_done = self._close_idle_exit(w["target"], w["tokenId"])
            # (one line for all this release corrects: its first save carries the books, and no part of it can be lost)
            if late_sold > 0 and cost_back > 0:
                self._record({"eventId": f"release-pnl:{key}", "target": w["target"], "decision": "pnl_correction", "side": "buy", "orderId": w.get("orderId"),
                              "tokenId": w["tokenId"], "pnl": fmt_usd(cost_back - late_sold), "pnlMicro": str(cost_back - late_sold), "fee": fmt_usd(late_sold),
                              "costBack": fmt_usd(cost_back),
                              "reason": "its late taker fee, and the cost of shares that never arrived the sales had taken: the logged pnl is off by this"}, "warn")
            elif late_sold > 0:
                self._late_fee(w, f"release-fee:{key}", late_sold)
            elif cost_back > 0:
                self._record({"eventId": f"release-cost:{key}", "target": w["target"], "decision": "pnl_correction", "side": "buy", "orderId": w.get("orderId"),
                              "tokenId": w["tokenId"], "pnl": fmt_usd(cost_back), "pnlMicro": str(cost_back),
                              "reason": "shares that never arrived had been sold out of the position at a cost they did not have: the logged pnl is short by this"}, "warn")
            if pnl_fix:
                self._record({"eventId": f"release-pnl:{key}:{w.get('orderId')}", "target": w["target"], "decision": "pnl_correction", "side": "sell", "orderId": w.get("orderId"),
                              "tokenId": w["tokenId"], "pnl": fmt_usd(pnl_fix), "pnlMicro": str(pnl_fix), "fee": fmt_usd(fee_usdc or 0),
                              "reason": "the SELL's taker fee was other than its logged pnl took off (it was not known then)"}, "warn")
            self._record({"eventId": f"release:{key}", "target": w["target"], "decision": "settlement_released", "side": w["side"],
                          "orderId": w["orderId"], "tokenId": w["tokenId"], "booked": from_micro(booked), "settled": from_micro(settled),
                          **({"usdc": fmt_usd(paid_usdc)} if paid_usdc is not None else {})}, "warn")
            exit_done()

        await self._serial(run)

    async def reconcile(self, key: str, result: Optional[tuple[int, int]]) -> None:
        """The operator's verdict on an order the bot could not settle: None = it did not fill; otherwise (shares, usdc)
        it filled for (read them off polymarket.com). Releases the reservation."""

        async def run() -> None:
            p = next((x for x in self.state.pending_orders() if x["key"] == key), None)
            if p is None:
                raise RuntimeError(f"no pending order {key}")
            # an order seen matched (or seen FAILED: that can still turn CONFIRMED) is the bot's to follow until it hands it over
            if not p.get("needsReconcile") and (p.get("sawFailed") or p.get("sawMatched") or int(p.get("seenShares") or 0) > 0):
                raise RuntimeError(f"{key} was seen matched and is still being followed by the bot: it can be settled by hand once `reconcile` lists it")
            if result:
                validate_reconcile(p, result)
            self.state.remove_pending_order(key)
            if result and result[0] > 0:
                self._book(p, TradeFill(shares=result[0], usdc=result[1], orderIds=[p["orderId"]] if p.get("orderId") else []))
            self._record({"eventId": f"reconcile:{key}", "target": p["target"], "decision": "reconciled", "side": p["side"], "tokenId": p["tokenId"],
                          "filled": from_micro(result[0]) if result else 0, "usdc": fmt_usd(result[1]) if result else "$0.00"})

        await self._serial(run)

    def _split_late(self, w: dict[str, Any], gap: int) -> int:
        """A BUY's cost found after it was booked (a taker fee confirmed late, or the total the operator gives): it is the
        cost of the shares whose fee was not booked yet — of those, the ones still held take it (all covered: of all its
        shares, the ones still held); returned is the part of shares sold (or settled) before, what their logged pnl is short by."""
        pos = None if w.get("marketClosed") else self.state.position(w["target"], w["tokenId"])
        if not pos:
            return gap
        now_w = next((x for x in self.state.unsettled() if x["key"] == w["key"]), w)
        ours = int(now_w["netShares"])
        covered = int(now_w.get("feeCoveredShares") or 0)
        uncovered = max(ours - covered, 0)
        u_held = int(now_w.get("uncoveredHeld") or now_w.get("heldShares") or pos["shares"])
        held_all = int(now_w.get("heldShares") or pos["shares"])
        to_cost = (gap * min(u_held, uncovered) // uncovered if uncovered > 0
                   else (gap * min(held_all, ours) // ours if ours > 0 else gap))
        if to_cost > 0:
            self.state.add_cost(w["target"], w["tokenId"], to_cost)
        return gap - to_cost

    @staticmethod
    def _covering(w: dict[str, Any], net: int) -> dict[str, str]:
        """A BUY watch's fee now covers `net` CONFIRMED shares (never fewer than before: an emptier lookup proves nothing):
        the shares still uncovered keep their held part in proportion."""
        ours = int(w["netShares"])
        was = int(w.get("feeCoveredShares") or 0)
        covered = min(net, ours) if net > was else was
        uncovered_was = max(ours - was, 0)
        uncovered = max(ours - covered, 0)
        u_held = int(w.get("uncoveredHeld") or w.get("heldShares") or 0)
        return {"feeCoveredShares": str(covered), "uncoveredHeld": str(u_held * uncovered // uncovered_was if uncovered_was > 0 else 0)}

    @staticmethod
    def _fee_of_pnl_shares(w: dict[str, Any], fee: int, shares: int) -> int:
        """of a SELL's fee over `shares` CONFIRMED, the part on the shares its logged pnl was on"""
        on = int(w["pnlShares"]) if w.get("pnlShares") is not None else shares
        return fee * on // shares if shares > on + SHARE_SLACK and shares > 0 else fee

    def _late_fee(self, w: dict[str, Any], event_id: str, usdc: int) -> None:
        self._record({"eventId": event_id, "target": w["target"], "decision": "late_fee", "side": w["side"], "orderId": w.get("orderId"),
                      "tokenId": w["tokenId"], "fee": fmt_usd(usdc), "pnl": fmt_usd(-usdc), "pnlMicro": str(-usdc),
                      "reason": "more of the BUY's cost (its taker fee) was known only after shares of it were sold or settled: their logged pnl is short by this"
                      if w["side"] == "buy" else "the SELL's taker fee CONFIRMED is more than its logged pnl took off: that pnl is short by this"},
                     "warn")

    def _book(self, p: dict[str, Any], f: TradeFill) -> None:
        """Apply a fill to the books. BUY fees are taken in shares, so the position is what actually landed."""
        # inventory on this outcome just changed: earlier "nothing there" readings no longer count
        self.state.update_pending_exit(p["target"], p["tokenId"], lowBalanceReads=0, lowBalanceSince=None)
        for oid in f.orderIds:
            if oid:
                self.state.mark_booked(oid)
        if p["side"] == "buy":
            # a V2 taker fee is paid in pUSD on top of the price: part of what the shares cost, and of what was spent
            paid = f.usdc + (0 if f.feeShares > 0 else f.feeUsdc)
            self.state.add_buy({"target": p["target"], "tokenId": p["tokenId"], "conditionId": p["conditionId"],
                                "question": p.get("question"), "outcome": p.get("outcome")}, f.shares - f.feeShares, paid)
            self.state.add_spend(paid, self._dt())
        else:
            self.state.reduce(p["target"], p["tokenId"], f.shares)

    async def _attempt_exit(self, exit_: dict[str, Any]) -> None:
        """Sell what this target led us into. Called right away when the target sells, and again from tick() until the
        position is gone. Sells at most min(our position, balance − what other targets hold in the same token): the
        wallet's balance is shared, the books are per target."""
        cfg, state, ex, log = self.cfg, self.state, self.exchange, self.log
        target, token_id = exit_["target"], exit_["tokenId"]
        base = {"eventId": exit_["eventId"], "target": target, "tokenId": token_id, "side": "SELL"}

        # every retry except a low-balance reading breaks the run of low readings
        def retry(decision: str, low_run: Optional[tuple[int, float]] = None, **extra: Any) -> None:
            state.update_pending_exit(target, token_id, attempts=exit_["attempts"] + 1, nextAt=self.now() + self._exit_delay(exit_["attempts"]),
                                      lowBalanceReads=low_run[0] if low_run else 0, lowBalanceSince=low_run[1] if low_run else None)
            self._record({**base, "decision": decision, "attempt": exit_["attempts"] + 1, **extra}, "warn")

        def done(decision: str, level: str = "info", **extra: Any) -> None:
            state.remove_pending_exit(target, token_id)
            self._record({**base, "decision": decision, **extra}, level)

        held = state.position(target, token_id)
        if not held:
            # the BUY that would give us the position is still being confirmed (or awaits reconcile): wait for its
            # verdict — filled means sell it, not filled means there is nothing to exit. So does a SELL still settling: its
            # settlement may yet give shares back to sell.
            if self._pending_buy(target, token_id) or self._settling_sell(target, token_id):
                state.update_pending_exit(target, token_id, nextAt=self.now() + self._exit_delay(0))
                state.save()
                return
            return done("exit_done")
        # an exit order still being confirmed, or one whose settlement is still being checked (it may yet deliver more than
        # was booked): wait for it rather than sell the same shares twice
        if any(p["target"] == target and p["tokenId"] == token_id and p["side"] == "sell" for p in state.pending_orders()) \
                or any(u["target"] == target and u["tokenId"] == token_id and u["side"] == "sell" and not u.get("sharesSettled") for u in state.unsettled()):
            state.update_pending_exit(target, token_id, nextAt=self.now() + self._exit_delay(0), lowBalanceReads=0, lowBalanceSince=None)
            state.save()
            return

        try:
            market = await ex.market(held["conditionId"], 0)
            book = await ex.orderbook(token_id)
        except Exception as e:
            return retry("exit_retry_lookup_failed", reason=str(e)[:200])
        # resolved: the settlement sweep takes it from here. Paused (inactive / not accepting orders) is temporary —
        # keep the exit and try again, or a pause during the target's SELL strands us in it.
        if market.closed:
            return done("exit_dropped_market_closed")
        mg = market_gate(market, "sell", cfg.copy, self.now())
        if not mg["ok"]:
            return retry("exit_retry_market_paused", reason=mg["reason"])
        proto = market_protocol(market, token_id)
        if not proto["ok"]:
            return retry("exit_retry_market_version", reason=proto["reason"])
        bg = book_gate(book, "sell", cfg.copy)
        if not bg["ok"]:
            return retry("exit_retry_no_bids")
        bid = book.bids[0].price
        shares = int(held["shares"])

        if cfg.mode == "dry-run":
            usdc = shares * bid // UNIT
            rate: Optional[FeeRate] = MAX_TAKER_FEE
            known = False
            if hasattr(ex, "fee_rate"):
                try:
                    rate, known = await ex.fee_rate(held["conditionId"]), True
                except Exception:
                    rate, known = MAX_TAKER_FEE, False
            fee = taker_fee(shares, bid, rate) if known else taker_fee_bound(shares, bid, rate)  # (unreadable: the most it can be)
            state.reduce(target, token_id, shares)
            return done("dry_run_sell", shares=from_micro(shares), fillPrice=from_micro(bid), proceeds=fmt_usd(usdc), **({"fee": fmt_usd(fee)} if fee > 0 else {}),
                        **({} if known else {"feeEstimated": True}), pnl=fmt_usd(usdc - fee - int(held["costUsdc"])))

        try:
            balance = await ex.token_balance(token_id, proto["v2"])
        except Exception as e:
            return retry("exit_retry_balance_failed", reason=str(e)[:200])
        others = state.shares_held_by_others(target, token_id)
        # shares other targets sold at a match not CONFIRMED yet: still in the wallet, and not ours
        # — and those other targets' BUYs still being settled may have brought beyond what they booked
        settling = state.unsettled_sells_by_others(target, token_id) + state.unsettled_buy_extra_by_others(target, token_id)
        available = balance - others - settling
        if available < shares:
            shares = available if available > 0 else 0
        # (or because another target's sale is still being checked at all: its books may still carry shares it has sold)
        if shares <= 0 and (settling > 0 or any(u["side"] == "sell" and u["tokenId"] == token_id and u["target"] != target and not u.get("sharesSettled")
                                                for u in state.unsettled())):
            # short only because of another target's sale still settling: wait for it — this proves nothing about our balance
            return retry("exit_retry_other_sale_settling", balance=from_micro(balance), bookedToOthers=from_micro(others),
                         settlingForOthers=from_micro(settling))
        if shares <= 0 and state.unsettled_buys_by_others(target, token_id):
            # another target's BUY is booked but may not be in the wallet yet: the shortfall may be theirs, not ours — wait for it
            return retry("exit_retry_other_buy_settling", balance=from_micro(balance), bookedToOthers=from_micro(others))
        if shares <= 0:
            # The balance endpoint can lag a fill we have just booked (a late BUY, a fresh reconcile). One reading of
            # "not there" is not proof: retry, and only give up once it has held for a while.
            if self._pending_buy(target, token_id):
                # inventory on this outcome may still change: this reading proves nothing, start over after
                return retry("exit_retry_balance_short_buy_pending", balance=from_micro(balance), bookedToOthers=from_micro(others))
            since = exit_.get("lowBalanceSince")
            run = ((exit_.get("lowBalanceReads") or 0) + 1, since if since is not None else self.now())
            settled = run[0] >= BALANCE_CONFIRM_ATTEMPTS and self.now() - run[1] >= BALANCE_CONFIRM_MS
            if not settled:
                return retry("exit_retry_zero_balance" if balance == 0 else "exit_retry_balance_short", run,
                             balance=from_micro(balance), bookedToOthers=from_micro(others), lowReads=run[0])
            if balance == 0:
                state.drop(target, token_id)
                return done("exit_no_balance")
            log.error("the wallet holds less of this outcome than the books say; not selling shares booked to other targets — reconcile by hand",
                      {"target": _short(target), "tokenId": token_id[:16], "balance": from_micro(balance), "bookedToOthers": from_micro(others)})
            return done("exit_blocked_reconcile", "error", balance=from_micro(balance), bookedToOthers=from_micro(others))

        # shares ARE there: whatever run of low readings came before is over
        state.update_pending_exit(target, token_id, lowBalanceReads=0, lowBalanceSince=None)
        key = f"sell|{exit_['eventId']}|{exit_['attempts']}"
        now = self.now()
        self._commit_order(None, {"key": key, "side": "sell", "orderId": None, "target": target, "tokenId": token_id, "conditionId": held["conditionId"],
                                  **{k: held[k] for k in ("question", "outcome") if held.get(k) is not None},
                                  "shares": str(shares), "limit": str(clamp_limit(bid, book.tickSize)), "reserveUsdc": "0",
                                  "sentAt": now, "attempts": 0, "nextAt": now + self._recheck_delay(0)},
                           {**base, "decision": "sell_submitted", "limit": from_micro(bid), "shares": from_micro(shares)})
        r = await ex.sell_fak(token_id, held["conditionId"], bid, shares, proto["v2"])
        # the profit is on what was seen sold; the books may take off more (shares that may still go)
        sold_shares, sold_usdc = r.observed if r.observed is not None else (r.shares, r.usdc)
        cost_of_sold = int(held["costUsdc"]) * sold_shares // int(held["shares"])
        self._after_order(key, r, base, {"pnl": fmt_usd(sold_usdc - r.feeUsdc - cost_of_sold)} if r.status == "filled" else {})
        # done only when nothing is left AND nothing on this outcome can still change that: a BUY being confirmed (a DCA
        # add), or this SELL's settlement (it may give shares back)
        if (r.status == "filled" and not state.position(target, token_id) and not self._pending_buy(target, token_id)
                and not self._settling_sell(target, token_id)):
            return done("exit_done")
        # partial, unfilled, unconfirmed or rejected: try again later
        state.update_pending_exit(target, token_id, attempts=exit_["attempts"] + 1, nextAt=self.now() + self._exit_delay(exit_["attempts"]))
        state.save()

    def _watch_settlement(self, p: dict[str, Any], order_id: Optional[str], shares: int, net_shares: int, usdc: int, told: int,
                          total_unknown: bool, observed: int = 0, confirmed: Optional[tuple[int, ...]] = None, fee: int = 0) -> Optional[str]:
        """Keep an eye on a fill booked before it settled (see the state's `unsettled`). Without an order id it cannot
        be looked up."""
        if not order_id:
            self._record({"eventId": f"settle:{p['key']}", "target": p["target"], "decision": "settlement_unverifiable", "side": p["side"],
                          "tokenId": p["tokenId"], "key": p["key"], "reason": "booked from the order response without an order id: check polymarket.com that it settled"}, "warn")
            return None
        now = self.now()
        # the part of the BUY's reservation not booked may still be spent: it moves to the watch
        left = int(p["reserveUsdc"]) - usdc - fee if p["side"] == "buy" and p.get("reserveUsdc") else 0
        return self.state.add_unsettled({
            "key": p["key"], "side": p["side"], "orderId": order_id, "target": p["target"], "tokenId": p["tokenId"],
            **({"feeRate": p["feeRate"]} if "feeRate" in p else {}),
            "conditionId": p["conditionId"], **({"question": p["question"]} if p.get("question") is not None else {}),
            **({"outcome": p["outcome"]} if p.get("outcome") is not None else {}),
            "sinceMs": p["sentAt"] - 30_000, **({"askedShares": p["shares"]} if p.get("shares") else {}), **({"limit": p["limit"]} if p.get("limit") else {}), "shares": str(shares), "netShares": str(net_shares), "usdc": str(usdc),
            "toldShares": str(told if told > shares else 0), **({"observedShares": str(observed)} if observed > 0 else {}),
            **({"confirmedShares": str(confirmed[0]), "confirmedNetShares": str(confirmed[1]), "confirmedUsdc": str(confirmed[2])} if confirmed else {}),
            **({"reserveUsdc": str(left)} if left > 0 else {}),
            **({"spentUsdc": str(usdc), "feeUsdc": str(fee), "heldShares": str(net_shares), "uncoveredHeld": str(net_shares)} if p["side"] == "buy" else {}),
            **({"totalUnknown": True} if total_unknown else {}),
            "bookedAt": now, "attempts": 0, "nextAt": now + self._recheck_delay(0),
        })

    async def _check_settlement(self, w: dict[str, Any], now: float) -> None:
        """One look at a booked fill's settlement. Settled as booked: done. Otherwise the books are left as they are — a
        FAILED can still turn CONFIRMED, so moving them could sell what is not ours or lose what is — and the operator is
        told once the grace period is over; the order is watched for a day."""
        state = self.state
        booked = int(w["shares"])

        def end(decision: str, level: str, first: Optional[dict[str, Any]] = None, **extra: Any) -> None:
            state.remove_unsettled(w["key"])
            exit_done = self._close_idle_exit(w["target"], w["tokenId"])  # (before the first save: the watch and the exit it held go together)
            if first:
                self._record(first, "warn")  # (its save carries the books and the watch's end together)
            flush_booked_more()
            self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": decision, "side": w["side"], "orderId": w["orderId"],
                          "tokenId": w["tokenId"], **extra}, level)
            exit_done()

        # (a book-up is said only once this round's fee is booked too: the first save carries both)
        booked_more: list[dict[str, Any]] = []

        def flush_booked_more() -> None:
            while booked_more:
                self._record(booked_more.pop(0), "warn")

        def later() -> None:
            state.update_unsettled(w["key"], attempts=w["attempts"] + 1, nextAt=now + self._recheck_delay(w["attempts"] + 1))
            flush_booked_more()
            state.save()

        def give_up(decision: str, **extra: Any) -> None:
            # a day without settling as booked: the watch stops looking, but keeps what it protects — a SELL's shares may still
            # be in the wallet, a BUY may still spend its reservation — until the operator releases it
            state.update_unsettled(w["key"], expired=True)
            flush_booked_more()
            fresh = next((x for x in state.unsettled() if x["key"] == w["key"]), w)
            cmd = f"pmwallets-copytrade reconcile {shell_quote(w['key'])} --release --settled"
            if fresh.get("sharesSettled"):
                # its shares settled already: they hold nothing up — a BUY keeps only what its fee can still be
                n = int(fresh.get("netShares") or fresh["shares"]) if w["side"] == "buy" else int(fresh["shares"])
                release = (f"its shares are settled (nothing of them is held up{'; only the most its fee can be stays reserved' if w['side'] == 'buy' else ''}): "
                           f"{cmd} {js_num(from_micro(n))} " + ("--usdc <all it cost, fee included>" if w["side"] == "buy" else "--fee <the taker fee it paid>"))
            else:
                held_what = "its shares stay protected" if w["side"] == "sell" else "its reservation and outcome stay held"
                args = "--usdc <all it cost, fee included> --fee <its taker fee>" if w["side"] == "buy" else "--fee <the taker fee it paid>"
                release = f"{held_what} until {cmd} <shares> {args}, once polymarket.com shows how many really settled"
            self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": decision, "side": w["side"], "orderId": w["orderId"],
                          "tokenId": w["tokenId"], "key": w["key"], **extra, "release": release}, "error")

        try:
            f = _with_settlement(await self.exchange.fills_of(w["orderId"], w["conditionId"], w["sinceMs"]))
        except Exception as e:
            if now - w["bookedAt"] > RECHECK_GIVE_UP_MS:
                return give_up("settlement_unverified", booked=from_micro(booked),
                               reason=f"could not look the order up for a day: {str(e)[:160]} — check polymarket.com that it settled")
            if now - w["bookedAt"] >= SETTLE_GRACE_MS and not w.get("alerted"):
                # past the grace period and still not looked up: the operator is told now, not in a day
                state.update_unsettled(w["key"], alerted=True)
                self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": "settlement_unverified_yet", "side": w["side"],
                              "orderId": w["orderId"], "tokenId": w["tokenId"], "key": w["key"], "booked": from_micro(booked),
                              "reason": f"its trades cannot be looked up: {str(e)[:160]} — still trying; check polymarket.com that it settled"}, "error")
            return later()
        # the most shares ever seen matched for this order: a later lookup showing less proves nothing
        seen_now = f.shares + f.failedShares
        observed = max(int(w.get("observedShares") or 0), seen_now)
        confirmed_most = max(int(w.get("confirmedShares") or 0), f.confirmed.shares)
        confirmed_net_most = max(int(w.get("confirmedNetShares") or 0), f.confirmed.shares - f.confirmed.feeShares)
        confirmed_usdc_most = max(int(w.get("confirmedUsdc") or 0), f.confirmed.usdc)
        if seen_now > 0:
            state.update_unsettled(w["key"], observedShares=str(observed), confirmedShares=str(confirmed_most), confirmedNetShares=str(confirmed_net_most),
                                   confirmedUsdc=str(confirmed_usdc_most))
        # what the order's response (or the pending order) said matched: a figure, compared to rounding
        told = int(w.get("toldShares") or 0)
        c = f.confirmed
        confirmed = c.shares
        grace_over = now - w["bookedAt"] >= SETTLE_GRACE_MS
        # what the books carry, against what CONFIRMED: shares, the net shares (BUY fees come in shares) and the USDC (to the cent)
        net = c.shares - c.feeShares if w["side"] == "buy" else c.shares
        booked_net = int(w.get("netShares") or w["shares"])
        booked_usdc = int(w["usdc"]) if w.get("usdc") is not None else c.usdc
        if confirmed > booked + SHARE_SLACK:
            # more CONFIRMED than booked: CONFIRMED is final, so the books follow it up — never down (a FAILED can still settle)
            pos = {"target": w["target"], "tokenId": w["tokenId"], "conditionId": w["conditionId"], "question": w.get("question"), "outcome": w.get("outcome")}
            spent = int(w.get("spentUsdc") or w.get("usdc") or 0)
            more = max(c.usdc - spent, 0)  # beyond what the daily spend already counts
            patch: dict[str, Any] = {"shares": str(confirmed), "netShares": str(net), "usdc": str(c.usdc)}
            if w["side"] == "buy":
                # its market resolved meanwhile: the shares are redeemed by Polymarket, not held — only the money is booked
                if not w.get("marketClosed"):
                    # the position's cost follows what was really paid, either way; the daily spend only ever goes up
                    state.add_confirmed(pos, net - booked_net, c.usdc - booked_usdc)
                state.add_spend(more, self._dt())
                # the reservation as it is now: the fee step above may have taken from it already this round
                fresh = next((x for x in state.unsettled() if x["key"] == w["key"]), w)
                # the shares it adds are held (until a sale scales them)
                if fresh.get("heldShares") is not None and not w.get("marketClosed"):
                    patch["heldShares"] = str(int(fresh["heldShares"]) + net - booked_net)
                    patch["uncoveredHeld"] = str(int(fresh.get("uncoveredHeld") or fresh["heldShares"]) + net - booked_net)
                patch["reserveUsdc"] = str(max(int(fresh.get("reserveUsdc") or 0) - more, 0))
                patch["spentUsdc"] = str(spent + more)
            else:
                state.reduce(w["target"], w["tokenId"], confirmed - booked)
            state.update_pending_exit(w["target"], w["tokenId"], lowBalanceReads=0, lowBalanceSince=None)
            state.update_unsettled(w["key"], **patch)
            booked_more.append({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": "settlement_booked_more", "side": w["side"], "orderId": w["orderId"],
                                "tokenId": w["tokenId"], "booked": from_micro(booked), "confirmed": from_micro(confirmed)})
            booked, booked_net, booked_usdc = confirmed, net, c.usdc
        if w["side"] == "buy" and not f.feeUnknown:
            # the pUSD fee of what is CONFIRMED (final): beyond what was booked, it is cost and spend too — booked once, and after
            # the shares above, so a position they opened again carries its fee
            now_w = next((x for x in state.unsettled() if x["key"] == w["key"]), w)
            fee_booked = int(now_w.get("feeUsdc") or 0)
            if c.feeUsdc > fee_booked:
                gap = c.feeUsdc - fee_booked
                sold = self._split_late(now_w, gap)
                state.add_spend(gap, self._dt())
                state.update_unsettled(w["key"], feeUsdc=str(c.feeUsdc), reserveUsdc=str(max(int(now_w.get("reserveUsdc") or 0) - gap, 0)),
                                       **self._covering(now_w, net))
                # (said once the books carry it all: the record saves them in one go)
                if sold > 0:
                    self._late_fee(w, f"fee:{w['key']}:{c.feeUsdc}", sold)
            else:
                state.update_unsettled(w["key"], **self._covering(now_w, net))
        if w["side"] == "buy":
            flush_booked_more()  # (a SELL's: end() writes its pnl correction first)
        if w["side"] == "sell" and not f.feeUnknown and c.feeUsdc > int(w.get("confirmedFeeUsdc") or 0):
            state.update_unsettled(w["key"], confirmedFeeUsdc=str(c.feeUsdc))
        usdc_gap = c.usdc - booked_usdc
        usdc_off = not -CENT <= usdc_gap <= CENT
        # every trade CONFIRMED and the shares as booked (to rounding), and nothing less than the response (or an earlier lookup)
        # said matched. The grace period only decides when the operator is told. When nothing said how much matched in all,
        # only the whole order CONFIRMED proves the history complete (an order cannot fill beyond its size; waiting proves
        # nothing): short of that, the watch runs its day and goes to the operator.
        gap = confirmed - booked
        asked = int(w.get("askedShares") or 0)
        total_known = not w.get("totalUnknown") or (asked > 0 and confirmed >= asked)  # exactly: no reports to reconcile here
        # (a BUY whose fee could not be read is not done: its fee is still to be booked; nor a SELL whose logged pnl awaits
        # it — their shares are settled all the same: the books take them, and the watch stays for the fee alone)
        fee_pending = f.feeUnknown and (w["side"] == "buy" or w.get("pnlFeeUsdc") is not None)
        as_booked = (confirmed > 0 and f.failedShares == 0 and confirmed == f.shares and -SHARE_SLACK <= gap <= SHARE_SLACK
                     and confirmed + SHARE_SLACK >= told and confirmed >= observed and total_known)
        # the shares settled: a USDC that differs from what was booked is reported, and holds nothing up
        if as_booked:
            # all of it CONFIRMED (final): the books take the exact figures — rounding, and the net shares a BUY really got
            pos = {"target": w["target"], "tokenId": w["tokenId"], "conditionId": w["conditionId"], "question": w.get("question"), "outcome": w.get("outcome")}
            d_net = net - booked_net if w["side"] == "buy" else booked - confirmed  # shares the position should gain
            # a BUY's net shares move without its cost (the USDC is settled below); a SELL that sold more sells at the average cost
            # (a SELL that sold a rounding less leaves the crumb, too small to sell, off the books)
            if (d_net != 0 and not w.get("marketClosed")) if w["side"] == "buy" else d_net > SHARE_SLACK:
                state.add_confirmed(pos, d_net, 0)
            elif d_net < 0 and w["side"] == "sell":
                state.reduce(w["target"], w["tokenId"], -d_net)
            # a BUY that cost other than booked: the position's cost follows, and more is spent too (the daily cap counts it)
            if w["side"] == "buy" and usdc_gap != 0:
                state.add_cost(w["target"], w["tokenId"], usdc_gap)
            latest = next((x for x in state.unsettled() if x["key"] == w["key"]), w)  # a correction above may have counted spend already
            spent_so_far = int(latest.get("spentUsdc") or latest.get("usdc") or 0)
            if w["side"] == "buy" and c.usdc > spent_so_far:
                state.add_spend(c.usdc - spent_so_far, self._dt())
            if fee_pending:
                # the shares are settled — nothing waits on them any more (exits, new buys) — the fee alone is still to come: the
                # watch carries the exact figures now, so the next look adds only the fee
                patch: dict[str, Any] = {"sharesSettled": True, "shares": str(confirmed), "netShares": str(net), "usdc": str(c.usdc)}
                if w["side"] == "buy":
                    patch["spentUsdc"] = str(max(c.usdc, spent_so_far))
                    patch.update(self._fee_only_reserve(next((x for x in state.unsettled() if x["key"] == w["key"]), w), net))
                    if latest.get("heldShares") is not None and not w.get("marketClosed"):
                        patch["heldShares"] = str(max(int(latest["heldShares"]) + d_net, 0))
                        patch["uncoveredHeld"] = str(max(int(latest.get("uncoveredHeld") or latest["heldShares"]) + d_net, 0))
                state.update_unsettled(w["key"], **patch)
                exit_done = self._close_idle_exit(w["target"], w["tokenId"])
                flush_booked_more()
                # a day without the fee: the operator gives it (release); until then it holds nothing up but its reservation
                if now - w["bookedAt"] > RECHECK_GIVE_UP_MS:
                    give_up("settlement_fee_unknown", shares=from_micro(confirmed), reason=(
                        "its shares settled but its taker fee could not be read for a day: release it with --settled <shares> --usdc <all it cost, fee included>"
                        if w["side"] == "buy" else
                        "its shares settled but its taker fee could not be read for a day: release it with --settled <shares> --fee <the taker fee it paid>"))
                else:
                    later()
                return exit_done()
            # a SELL whose pnl was logged without its fee: the fee of the shares that pnl was on, read now that all is final
            correction: Optional[dict[str, Any]] = None
            if w["side"] == "sell" and w.get("pnlFeeUsdc") is not None:
                # (a pre-V2 trade's fee was in its own figures, at fee_rate_bps: a SELL paid it in cash — it is fee all the same)
                legacy_cash = c.feeShares * c.usdc // c.shares if c.shares > 0 and c.feeShares > 0 else 0
                fix = int(w["pnlFeeUsdc"]) - self._fee_of_pnl_shares(w, c.feeUsdc + legacy_cash, confirmed)
                if fix:
                    correction = {"eventId": f"fee:{w['key']}:{w.get('orderId')}", "target": w["target"], "decision": "pnl_correction", "side": "sell", "orderId": w.get("orderId"),
                                  "tokenId": w["tokenId"], "pnl": fmt_usd(fix), "pnlMicro": str(fix), "fee": fmt_usd(c.feeUsdc),
                                  "reason": "the SELL's pnl was logged before its taker fee could be read"}
            return end("settlement_confirmed", "warn" if w.get("alerted") or usdc_off else "info", first=correction, shares=from_micro(confirmed),
                       **({"bookedUsdc": fmt_usd(booked_usdc), "confirmedUsdc": fmt_usd(c.usdc)} if usdc_off else {}))
        facts = {"booked": from_micro(booked), "confirmed": from_micro(confirmed), "failed": from_micro(f.failedShares), "pending": from_micro(f.shares - confirmed),
                 "bookedNet": from_micro(booked_net), "confirmedNet": from_micro(net), "bookedUsdc": fmt_usd(booked_usdc), "confirmedUsdc": fmt_usd(c.usdc)}
        if now - w["bookedAt"] > RECHECK_GIVE_UP_MS:
            return give_up("settlement_unresolved", **facts, reason=_settle_advice(w["side"]))
        if grace_over and not w.get("alerted"):
            state.update_unsettled(w["key"], alerted=True)
            self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": "settlement_mismatch", "side": w["side"], "orderId": w["orderId"],
                          "tokenId": w["tokenId"], "key": w["key"], **facts, "reason": _settle_advice(w["side"])}, "error")
        later()

    async def tick(self) -> None:
        """Periodic work: resolve orders whose outcome is not known yet, retry pending exits. Everything it needs is in
        the state file, so it picks up exactly where a previous run stopped."""

        async def run() -> None:
            state, ex = self.state, self.exchange
            now = self.now()
            for p in list(state.pending_orders()):
                if p.get("needsReconcile") or p["nextAt"] > now:
                    continue
                legacy = False
                try:
                    since = p["sentAt"] - 30_000 if p["orderId"] else p["sentAt"] - 5_000
                    raw = await ex.fills_of(p["orderId"], p["conditionId"], since,
                                            OrderMatch(p["tokenId"], p["side"], int(p.get("shares") or 0), int(p.get("limit") or 0), state.is_booked))
                    legacy = raw.confirmed is None
                    f = _with_settlement(raw)
                except Exception as e:
                    if now - p["sentAt"] > RECHECK_GIVE_UP_MS:
                        self._needs_reconcile(p, f"could not look the order up for a day: {str(e)[:160]}")
                    else:
                        state.update_pending_order(p["key"], attempts=p["attempts"] + 1, nextAt=now + self._recheck_delay(p["attempts"] + 1))
                        state.save()
                    continue
                if f.candidates:
                    # the answer to our post was lost and something that looks like it filled: it may be ours, a manual
                    # trade, or another target's order — booking it to this target could sell the wrong position later.
                    # Keep the reservation and let the operator decide.
                    listed = "; ".join(f"{c['orderId']} {js_num(from_micro(c['shares']))} sh / {fmt_usd(c['usdc'])}" for c in f.candidates)
                    self._needs_reconcile(p, f"the order id never came back; possible fill(s): {listed}")
                    continue
                # the most shares ever seen matched for this order: a later lookup showing less proves nothing
                expected = max(int(p.get("seenShares") or 0), f.shares + f.failedShares)
                # exact history, kept apart from the response's figure (which is compared to rounding)
                observed_so_far = max(int(p.get("observedShares") or 0), f.shares + f.failedShares)
                # once seen FAILED, a trade still only MATCHED (or RETRYING) is not booked: the order waits for a CONFIRMED one
                if f.shares > 0 and not (p.get("sawFailed") and f.confirmed.shares == 0):
                    state.remove_pending_order(p["key"])
                    # once seen FAILED, a BUY books only what is CONFIRMED: the rest is the watch's to follow (and to book up)
                    # (and whatever was seen FAILED before or not, its pUSD fee is booked only for what is CONFIRMED)
                    if p.get("sawFailed") and p["side"] == "buy":
                        fb = replace(f, shares=f.confirmed.shares, usdc=f.confirmed.usdc, feeShares=f.confirmed.feeShares, feeUsdc=f.confirmed.feeUsdc)
                    elif p["side"] == "buy":
                        fb = replace(f, feeUsdc=f.feeUsdc if f.feeShares > 0 else f.confirmed.feeUsdc)
                    else:
                        fb = f
                    b = bookable(fb, p["side"], expected)
                    self._book(p, b)
                    # how much matched in all is known only if the order's answer said so; otherwise only the whole order CONFIRMED settles it
                    told = int(p.get("toldShares") or 0)
                    # a gateway that reports no settlement (written before 1.1.0) is taken at its word, as before: nothing to watch
                    if not legacy:
                        wk = self._watch_settlement(p, p["orderId"], b.shares, b.shares - b.feeShares if p["side"] == "buy" else b.shares, b.usdc,
                                               max(told, expected), told == 0, observed_so_far,
                                               (f.confirmed.shares, f.confirmed.shares - f.confirmed.feeShares, f.confirmed.usdc), fee=0 if b.feeShares > 0 else b.feeUsdc)
                        u = next((x for x in state.unsettled() if x["key"] == wk), None) if wk else None
                        if u and p["side"] == "buy" and not f.feeUnknown:
                            state.update_unsettled(wk, **self._covering(u, f.confirmed.shares - f.confirmed.feeShares))
                        # every share CONFIRMED as seen, only the fee unreadable: fee-only from the start (nothing waits on its shares)
                        # (what the history showed before is exact: no rounding slack for it — only the response's own figure has one)
                        if (wk and f.feeUnknown and f.failedShares == 0 and f.confirmed.shares >= f.shares and told > 0
                                and f.confirmed.shares >= observed_so_far and told <= f.shares + SHARE_SLACK):
                            u = next((x for x in state.unsettled() if x["key"] == wk), None)
                            if u:
                                state.update_unsettled(wk, sharesSettled=True, **self._fee_only_reserve(u, int(u["netShares"])))
                    self._record({"eventId": f"recheck:{p['key']}", "target": p["target"], "decision": "late_fill", "side": p["side"],
                                  "orderId": p["orderId"] or ",".join(f.orderIds),
                                  "shares": from_micro(f.shares - f.feeShares if p["side"] == "buy" else f.shares), "usdc": fmt_usd(f.usdc),
                                  **({"feeUnknown": True} if f.feeUnknown else {"fee": fmt_usd(f.feeUsdc)}),
                                  **({"booked": from_micro(b.shares)} if b.shares != f.shares else {}), **({} if legacy else {"settlement": "pending"})}, "warn")
                    continue
                if f.failedShares > 0 or p.get("sawFailed") or p.get("sawMatched") or int(p.get("seenShares") or 0) > 0:
                    # it matched, but settlement FAILED: nothing moved — yet a FAILED can still turn CONFIRMED (and a lookup that
                    # shows nothing proves nothing once it has been seen). The order stays open, reservation and all, until it
                    # settles or a day has passed; then the operator decides.
                    if now - p["sentAt"] > RECHECK_GIVE_UP_MS:
                        self._needs_reconcile(p, "it was seen matched (or its trades FAILED to settle on chain) and nothing settled for a day: check polymarket.com whether any of it did")
                    else:
                        state.update_pending_order(p["key"], attempts=p["attempts"] + 1, nextAt=now + self._recheck_delay(p["attempts"] + 1),
                                                 **({"sawFailed": True} if f.failedShares > 0 else {}),
                                                 seenShares=str(expected), observedShares=str(observed_so_far))
                        state.save()
                    continue
                if p["attempts"] + 1 >= RECHECK_ATTEMPTS and now - p["sentAt"] >= RECHECK_MIN_AGE_MS:
                    state.remove_pending_order(p["key"])
                    self._record({"eventId": f"recheck:{p['key']}", "target": p["target"], "decision": "confirmed_no_fill", "side": p["side"], "orderId": p["orderId"]})
                else:
                    state.update_pending_order(p["key"], attempts=p["attempts"] + 1, nextAt=now + self._recheck_delay(p["attempts"] + 1))
                    state.save()
            # a few lookups per tick (each reads the market's trades): the exits below must not wait behind a burst of them
            lookups = 0
            for w in sorted(state.unsettled(), key=lambda x: x["nextAt"]):
                if w.get("expired") or w["nextAt"] > now:
                    continue
                lookups += 1
                if lookups > SETTLE_LOOKUPS_PER_TICK:
                    break
                await self._check_settlement(w, now)
            for e in list(state.pending_exits()):
                if e["nextAt"] > now:
                    continue
                await self._attempt_exit(e)

        await self._serial(run)

    async def sweep_settled(self) -> None:
        """Drop positions whose market has resolved (redeemed on Polymarket); they must stop counting against caps."""

        async def run() -> None:
            for p in self.state.positions():
                try:
                    m = await self.exchange.market(p["conditionId"], 0)
                except Exception:
                    continue
                if not m.closed:
                    continue
                tok = next((t for t in m.tokens if t.tokenId == p["tokenId"]), None)
                winner = bool(tok and (tok.winner is True or (tok.price is not None and tok.price >= 0.99)))
                value = int(p["shares"]) if winner else 0
                pnl = fmt_usd(value - int(p["costUsdc"]))
                self.state.drop(p["target"], p["tokenId"])
                self.state.remove_pending_exit(p["target"], p["tokenId"])
                # the market is settled: a SELL still being checked has nothing left to protect; a BUY keeps its watch (it may
                # still spend its reservation) but no longer brings shares into the books
                # keep watching either way (a SELL that does not settle leaves the winning shares in the wallet: the operator must
                # hear of it), but no exit and no new shares on the books
                for u in [x for x in self.state.unsettled() if x["target"] == p["target"] and x["tokenId"] == p["tokenId"]]:
                    self.state.update_unsettled(u["key"], marketClosed=True)
                # a BUY still being checked on it: the payout counts shares that may never have arrived
                unsure = any(u["target"] == p["target"] and u["tokenId"] == p["tokenId"] and u["side"] == "buy" for u in self.state.unsettled())
                self.state.log_decision({"eventId": f"settle:{p['conditionId']}:{p['tokenId']}:{p['target']}", "target": p["target"], "decision": "settled",
                                         "market": m.question, "outcome": p.get("outcome"), "won": winner, "payout": fmt_usd(value), "pnl": pnl,
                                         **({"includesUnsettled": True} if unsure else {})})
                self.log.info("settled", {"target": _short(p["target"]), "market": m.question, "outcome": p.get("outcome"), "won": winner, "pnl": pnl})
            # fills still being checked whose position is already gone (an exit sold it): their market may have resolved too
            st = self.state
            orphans = {u["conditionId"] for u in st.unsettled()
                       if not st.position(u["target"], u["tokenId"]) and not u.get("marketClosed")}
            for condition_id in orphans:
                try:
                    m = await self.exchange.market(condition_id, 0)
                except Exception:
                    continue
                if not m.closed:
                    continue
                for u in [x for x in st.unsettled() if x["conditionId"] == condition_id and not st.position(x["target"], x["tokenId"])]:
                    st.update_unsettled(u["key"], marketClosed=True)
                    # nothing can come back to sell in a resolved market: an exit waiting on it is over
                    st.remove_pending_exit(u["target"], u["tokenId"])
            self.state.save()

        await self._serial(run)

    def positions(self) -> list[dict[str, Any]]:
        return self.state.positions()
