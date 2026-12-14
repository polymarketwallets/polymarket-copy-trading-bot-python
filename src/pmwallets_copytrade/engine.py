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
from .polymarket import SHARE_SLACK, Book, Market, OrderMatch, OrderOutcome, Settled, TradeFill, bookable, id_kind, market_protocol
from .state import BotState
from .units import UNIT, clamp_limit, fmt_usd, from_micro, js_num, parse_fill_ts, round_buy_shares, to_micro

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


def _with_settlement(f: TradeFill) -> TradeFill:
    """a gateway's fills with settlement filled in: one that reports none is read as before 1.1.0 (all of it settled)"""
    return f if f.confirmed is not None else replace(f, confirmed=Settled(f.shares, f.usdc, f.feeShares))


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
        if p["side"] == "buy" and usdc > at_limit + cent:
            raise ValueError(f"{fmt_usd(usdc)} for {js_num(from_micro(shares))} shares is above the BUY limit ({fmt_usd(at_limit)} max)")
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
                or (not held and any(u["target"] == target and u["tokenId"] == fill["tokenId"] for u in state.unsettled())):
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
        shares = round_buy_shares(budget * UNIT // ask, limit)
        if shares <= 0 or (book.minOrderSize and shares < book.minOrderSize):
            return self._decide(base, "skipped_below_min_order", shares=from_micro(shares), min=from_micro(book.minOrderSize) if book.minOrderSize else None)
        pos = {"target": target, "tokenId": fill["tokenId"], "conditionId": condition_id, "question": market.question, "outcome": outcome.outcome}

        if cfg.mode == "dry-run":
            usdc = shares * ask // UNIT
            state.add_buy(pos, shares, usdc)
            state.add_spend(usdc, self._dt())
            return self._decide(base, "dry_run_buy", shares=from_micro(shares), fillPrice=from_micro(ask), cost=fmt_usd(usdc), market=market.question, outcome=outcome.outcome)

        key = f"buy|{fill['eventId']}"
        now = self.now()
        reserve = shares * limit // UNIT
        self._commit_order(fill["eventId"], {"key": key, "side": "buy", "orderId": None, **pos, "shares": str(shares), "limit": str(limit),
                                             "reserveUsdc": str(reserve), "sentAt": now, "attempts": 0, "nextAt": now + self._recheck_delay(0)},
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
            self._book(p, TradeFill(shares=r.shares, usdc=r.usdc, feeUsdc=r.feeUsdc, feeShares=r.shares - r.netShares, orderIds=[r.orderId]))
            if r.unconfirmed:
                self._watch_settlement(p, r.orderId, r.shares, r.netShares, r.usdc, r.toldShares, r.totalUnknown, r.observedShares, r.confirmed)
            # what was seen filled is logged; a SELL's books may take off more (shares that may still go: see bookable)
            seen_shares, seen_usdc = r.observed if r.observed is not None else (r.shares, r.usdc)
            self._record({**base, "decision": "bought" if p["side"] == "buy" else "sold", "orderId": r.orderId,
                          "shares": from_micro(r.netShares if p["side"] == "buy" else seen_shares), "usdc": fmt_usd(seen_usdc),
                          "fee": fmt_usd(r.feeUsdc), "avg": (seen_usdc * UNIT // seen_shares) / 1e6 if seen_shares > 0 else None,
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

    def _settling_sell(self, target: str, token_id: str) -> bool:
        """a SELL on this outcome still being settled (not expired: an expired one waits for the operator's release)"""
        return any(u["side"] == "sell" and u["target"] == target and u["tokenId"] == token_id and not u.get("expired")
                   for u in self.state.unsettled())

    def _pending_buy(self, target: str, token_id: str) -> bool:
        """A BUY on this outcome that may still change what we hold: an order not confirmed yet, or a booked fill whose
        settlement is still being checked (its shares may not be in the wallet yet)."""
        return any(p["side"] == "buy" and p["target"] == target and p["tokenId"] == token_id for p in self.state.pending_orders()) \
            or any(u["side"] == "buy" and u["target"] == target and u["tokenId"] == token_id and not u.get("marketClosed") for u in self.state.unsettled())

    def _needs_reconcile(self, p: dict[str, Any], reason: str) -> None:
        """Hand an order to a human. It stays pending — reservation and all — until reconcile()."""
        self.state.update_pending_order(p["key"], needsReconcile=reason)
        self._record({"eventId": f"recheck:{p['key']}", "target": p["target"], "decision": "order_needs_reconcile", "side": p["side"],
                      "orderId": p["orderId"], "tokenId": p["tokenId"], "key": p["key"], "reason": reason}, "error")

    async def release_settlement(self, key: str, settled: int, paid_usdc: Optional[int] = None) -> None:
        """The operator's word on an expired watch (only those: one still being looked up is not theirs to end): `settled`
        = the shares this order really settled, read off polymarket.com (a BUY: the shares that arrived, fees taken). A SELL that delivered more than was booked takes the
        rest off the position (less was already off the books; what is left in the wallet is sold by hand); a BUY's position
        moves to what it really got, for `paid_usdc` (required when it differs). Its protection ends."""

        async def run() -> None:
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
            if w["side"] == "sell":
                if settled > booked:
                    self.state.reduce(w["target"], w["tokenId"], settled - booked)
            else:
                # a BUY: `settled` = the shares that really arrived (fees taken). Other than booked, or with what it really cost
                # given, the position takes both; the daily spend only ever goes up
                booked_net = int(w.get("netShares") or w["shares"])
                if settled != booked_net and paid_usdc is None:
                    raise RuntimeError("a BUY that settled other than booked needs what it really cost: --usdc <total paid>")
                if paid_usdc is not None:
                    if paid_usdc < 0:
                        raise RuntimeError("usdc cannot be negative")
                    # nor less than what was seen CONFIRMED (final)
                    if paid_usdc + CENT < int(w.get("confirmedUsdc") or 0):
                        raise RuntimeError(f"{fmt_usd(int(w['confirmedUsdc']))} of it was seen CONFIRMED; {fmt_usd(paid_usdc)} cannot be all it cost")
                    # nothing can have cost more than the order's size at its limit (a cent of rounding)
                    if w.get("limit"):
                        cap = most * int(w["limit"]) // UNIT + CENT
                        if paid_usdc > cap:
                            raise RuntimeError(f"the BUY could cost at most {fmt_usd(cap)}; {fmt_usd(paid_usdc)} cannot be right")
                    booked_usdc = int(w.get("usdc") or 0)
                    if not w.get("marketClosed"):
                        self.state.add_confirmed({"target": w["target"], "tokenId": w["tokenId"], "conditionId": w["conditionId"],
                                                  "question": w.get("question"), "outcome": w.get("outcome")}, settled - booked_net, paid_usdc - booked_usdc)
                    spent_so_far = int(w.get("spentUsdc") or w.get("usdc") or 0)
                    if paid_usdc > spent_so_far:
                        self.state.add_spend(paid_usdc - spent_so_far, self._dt())
            self.state.remove_unsettled(key)
            self._record({"eventId": f"release:{key}", "target": w["target"], "decision": "settlement_released", "side": w["side"],
                          "orderId": w["orderId"], "tokenId": w["tokenId"], "booked": from_micro(booked), "settled": from_micro(settled),
                          **({"usdc": fmt_usd(paid_usdc)} if paid_usdc is not None else {})}, "warn")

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

    def _book(self, p: dict[str, Any], f: TradeFill) -> None:
        """Apply a fill to the books. BUY fees are taken in shares, so the position is what actually landed."""
        # inventory on this outcome just changed: earlier "nothing there" readings no longer count
        self.state.update_pending_exit(p["target"], p["tokenId"], lowBalanceReads=0, lowBalanceSince=None)
        for oid in f.orderIds:
            if oid:
                self.state.mark_booked(oid)
        if p["side"] == "buy":
            self.state.add_buy({"target": p["target"], "tokenId": p["tokenId"], "conditionId": p["conditionId"],
                                "question": p.get("question"), "outcome": p.get("outcome")}, f.shares - f.feeShares, f.usdc)
            self.state.add_spend(f.usdc, self._dt())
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
                or any(u["target"] == target and u["tokenId"] == token_id and u["side"] == "sell" for u in state.unsettled()):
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
            state.reduce(target, token_id, shares)
            return done("dry_run_sell", shares=from_micro(shares), fillPrice=from_micro(bid), proceeds=fmt_usd(usdc), pnl=fmt_usd(usdc - int(held["costUsdc"])))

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
        if shares <= 0 and (settling > 0 or any(u["side"] == "sell" and u["tokenId"] == token_id and u["target"] != target for u in state.unsettled())):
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
                          total_unknown: bool, observed: int = 0, confirmed: Optional[tuple[int, int, int]] = None) -> None:
        """Keep an eye on a fill booked before it settled (see the state's `unsettled`). Without an order id it cannot
        be looked up."""
        if not order_id:
            self._record({"eventId": f"settle:{p['key']}", "target": p["target"], "decision": "settlement_unverifiable", "side": p["side"],
                          "tokenId": p["tokenId"], "key": p["key"], "reason": "booked from the order response without an order id: check polymarket.com that it settled"}, "warn")
            return
        now = self.now()
        # the part of the BUY's reservation not booked may still be spent: it moves to the watch
        left = int(p["reserveUsdc"]) - usdc if p["side"] == "buy" and p.get("reserveUsdc") else 0
        self.state.add_unsettled({
            "key": p["key"], "side": p["side"], "orderId": order_id, "target": p["target"], "tokenId": p["tokenId"],
            "conditionId": p["conditionId"], **({"question": p["question"]} if p.get("question") is not None else {}),
            **({"outcome": p["outcome"]} if p.get("outcome") is not None else {}),
            "sinceMs": p["sentAt"] - 30_000, **({"askedShares": p["shares"]} if p.get("shares") else {}), **({"limit": p["limit"]} if p.get("limit") else {}), "shares": str(shares), "netShares": str(net_shares), "usdc": str(usdc),
            "toldShares": str(told if told > shares else 0), **({"observedShares": str(observed)} if observed > 0 else {}),
            **({"confirmedShares": str(confirmed[0]), "confirmedNetShares": str(confirmed[1]), "confirmedUsdc": str(confirmed[2])} if confirmed else {}),
            **({"reserveUsdc": str(left)} if left > 0 else {}),
            **({"spentUsdc": str(usdc)} if p["side"] == "buy" else {}),
            **({"totalUnknown": True} if total_unknown else {}),
            "bookedAt": now, "attempts": 0, "nextAt": now + self._recheck_delay(0),
        })

    async def _check_settlement(self, w: dict[str, Any], now: float) -> None:
        """One look at a booked fill's settlement. Settled as booked: done. Otherwise the books are left as they are — a
        FAILED can still turn CONFIRMED, so moving them could sell what is not ours or lose what is — and the operator is
        told once the grace period is over; the order is watched for a day."""
        state = self.state
        booked = int(w["shares"])

        def end(decision: str, level: str, **extra: Any) -> None:
            state.remove_unsettled(w["key"])
            self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": decision, "side": w["side"], "orderId": w["orderId"],
                          "tokenId": w["tokenId"], **extra}, level)

        def later() -> None:
            state.update_unsettled(w["key"], attempts=w["attempts"] + 1, nextAt=now + self._recheck_delay(w["attempts"] + 1))
            state.save()

        def give_up(decision: str, **extra: Any) -> None:
            # a day without settling as booked: the watch stops looking, but keeps what it protects — a SELL's shares may still
            # be in the wallet, a BUY may still spend its reservation — until the operator releases it
            state.update_unsettled(w["key"], expired=True)
            held_what = "its shares stay protected" if w["side"] == "sell" else "its reservation and outcome stay held"
            self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": decision, "side": w["side"], "orderId": w["orderId"],
                          "tokenId": w["tokenId"], "key": w["key"], **extra,
                          "release": f"{held_what} until `pmwallets-copytrade reconcile {w['key']} --release --settled <shares>`, once polymarket.com shows how many really settled"}, "error")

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
                patch["reserveUsdc"] = str(max(int(w.get("reserveUsdc") or 0) - more, 0))
                patch["spentUsdc"] = str(spent + more)
            else:
                state.reduce(w["target"], w["tokenId"], confirmed - booked)
            state.update_pending_exit(w["target"], w["tokenId"], lowBalanceReads=0, lowBalanceSince=None)
            state.update_unsettled(w["key"], **patch)
            self._record({"eventId": f"settle:{w['key']}", "target": w["target"], "decision": "settlement_booked_more", "side": w["side"], "orderId": w["orderId"],
                          "tokenId": w["tokenId"], "booked": from_micro(booked), "confirmed": from_micro(confirmed)}, "warn")
            booked, booked_net, booked_usdc = confirmed, net, c.usdc
        usdc_gap = c.usdc - booked_usdc
        usdc_off = not -CENT <= usdc_gap <= CENT
        # every trade CONFIRMED and the shares as booked (to rounding), and nothing less than the response (or an earlier lookup)
        # said matched. The grace period only decides when the operator is told. When nothing said how much matched in all,
        # only the whole order CONFIRMED proves the history complete (an order cannot fill beyond its size; waiting proves
        # nothing): short of that, the watch runs its day and goes to the operator.
        gap = confirmed - booked
        asked = int(w.get("askedShares") or 0)
        total_known = not w.get("totalUnknown") or (asked > 0 and confirmed >= asked)  # exactly: no reports to reconcile here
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
            return end("settlement_confirmed", "warn" if w.get("alerted") or usdc_off else "info", shares=from_micro(confirmed),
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
                    fb = replace(f, shares=f.confirmed.shares, usdc=f.confirmed.usdc, feeShares=f.confirmed.feeShares) \
                        if p.get("sawFailed") and p["side"] == "buy" else f
                    b = bookable(fb, p["side"], expected)
                    self._book(p, b)
                    # how much matched in all is known only if the order's answer said so; otherwise only the whole order CONFIRMED settles it
                    told = int(p.get("toldShares") or 0)
                    # a gateway that reports no settlement (written before 1.1.0) is taken at its word, as before: nothing to watch
                    if not legacy:
                        self._watch_settlement(p, p["orderId"], b.shares, b.shares - b.feeShares if p["side"] == "buy" else b.shares, b.usdc,
                                               max(told, expected), told == 0, observed_so_far,
                                               (f.confirmed.shares, f.confirmed.shares - f.confirmed.feeShares, f.confirmed.usdc))
                    self._record({"eventId": f"recheck:{p['key']}", "target": p["target"], "decision": "late_fill", "side": p["side"],
                                  "orderId": p["orderId"] or ",".join(f.orderIds),
                                  "shares": from_micro(f.shares - f.feeShares if p["side"] == "buy" else f.shares), "usdc": fmt_usd(f.usdc),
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
