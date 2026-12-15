"""One-off trading commands for AI agents and scripts: look a market up, read the account, place one order (port of
the Node bot's src/agent.ts — same checks in the same order, same results, same key journal on disk).

These do not touch the copy engine's books (positions, daily spend, pending orders): an order placed here is the
caller's own trade. What they do keep is the rule the engine lives by — an order is sent at most once: with a `key`
(use the fill's eventId), the key is claimed on disk BEFORE the order leaves, and any later call with the same key
returns what happened the first time instead of sending again.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional, Protocol

import httpx

from .config import Config
from .polymarket import FEE_ROUNDING_SLACK, MAX_TAKER_FEE, Book, FeeRate, Level, Market, OrderOutcome, id_kind, market_protocol, shares_within, taker_fee, taker_fee_bound
from .units import UNIT, clamp_limit, from_micro, round_buy_shares, round_sell_shares
from .secrets import redact


class AgentExchange(Protocol):
    """The slice of PolymarketGateway these commands use — a fake in tests."""

    @property
    def can_trade(self) -> bool: ...
    async def condition_id_for(self, token_id: str) -> str: ...
    async def market(self, condition_id: str, max_age_ms: float = 30_000, with_end_date: bool = False) -> Market: ...
    async def orderbook(self, token_id: str) -> Book: ...
    async def buy_fok(self, token_id: str, condition_id: str, limit: int, shares: int, v2: Optional[bool] = None) -> OrderOutcome: ...
    async def sell_fak(self, token_id: str, condition_id: str, limit: int, shares: int, v2: Optional[bool] = None) -> OrderOutcome: ...
    async def token_balance(self, token_id: str, v2: Optional[bool] = None) -> int: ...


@dataclass
class OrderRequest:
    side: str  # "buy" | "sell"
    token_id: str
    usdc: Optional[float] = None  # BUY: the most USDC to spend (the order never costs more)
    shares: Optional[float] = None  # BUY: exact shares; SELL: shares to sell (capped at what the account holds)
    all: Optional[bool] = None  # SELL: everything the account holds of this outcome
    max_price: Optional[float] = None  # BUY: pay at most this per share (default: the best ask now)
    min_price: Optional[float] = None  # SELL: take at least this per share (default: the best bid now)
    key: Optional[str] = None  # idempotency key: the same key never sends a second order


# An order's result is a dict with the Node bot's keys, in its order:
#   mode, side, tokenId, market {conditionId, question, outcome}, key?, limitPrice?, sharesAsked?, maxCost? (BUY),
#   status, orderId?, shares?, usdc?, fee?, avgPrice?, reason?, duplicate?, verify?, note?
# status: filled = got (some) shares · none = nothing matched · failed = rejected, nothing can fill · unknown = sent,
# no usable answer: it MAY have filled · dry_run = simulated against the live book, nothing sent · skipped = not sent
# (the price is outside your limit). duplicate: this key was used before, the result is the first call's and nothing
# was sent now. verify: check the account's trades before acting again.

VERIFY_NOTE = "the result is not certain: check `trades` / `positions` before sending another order for this. Retrying with the same key never sends twice."
# an order seen matched whose settlement is open: nothing the tools show can say it will not still go through
MATCHED_NOTE = ("it matched, and its settlement on chain is not final yet: do not send it again with a new key — it may still go through; "
                "ask a human to check the order on polymarket.com. Retrying with the same key never sends twice.")

# String.prototype.trim's whitespace
_JS_WS = "\t\n\v\f\r                  　﻿"


def js_str(x: Any) -> str:
    """A number as JavaScript's String(x) prints it (25 not 25.0, 0.00001 not 1e-05, 1e-7 not 1e-07), so every message
    and every JSON answer reads the same as the Node bot's."""
    if isinstance(x, bool):
        return "true" if x else "false"
    if isinstance(x, int):
        return str(x)
    if not isinstance(x, float):
        return str(x)
    if math.isnan(x):
        return "NaN"
    if math.isinf(x):
        return "Infinity" if x > 0 else "-Infinity"
    if x == int(x) and abs(x) < 1e21:
        return str(int(x))
    r = repr(x)
    if "e" not in r:
        return r
    if 1e-6 <= abs(x) < 1e21:
        return format(Decimal(r), "f")
    mant, exp = r.split("e")
    e = int(exp)
    return f"{mant}e{'+' if e > 0 else '-'}{abs(e)}"


def js_json(v: Any, indent: Optional[int] = None, _level: int = 0) -> str:
    """JSON.stringify(v, null, indent): numbers printed as JavaScript prints them, non-ASCII kept as is."""
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return js_str(v) if math.isfinite(v) else "null"
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    pad = "\n" + " " * (indent * (_level + 1)) if indent else ""
    end = "\n" + " " * (indent * _level) if indent else ""
    if isinstance(v, dict):
        if not v:
            return "{}"
        sep = ": " if indent else ":"
        items = [f"{pad}{json.dumps(str(k), ensure_ascii=False)}{sep}{js_json(x, indent, _level + 1)}" for k, x in v.items()]
        return "{" + ",".join(items) + end + "}"
    if isinstance(v, (list, tuple)):
        if not v:
            return "[]"
        return "[" + ",".join(f"{pad}{js_json(x, indent, _level + 1)}" for x in v) + end + "]"
    raise TypeError(f"not JSON serializable: {type(v).__name__}")


def _is_num(v: Any) -> bool:
    """Number.isFinite: a finite number (a bool is not one)"""
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def validate_order(r: OrderRequest) -> None:
    if r.side not in ("buy", "sell"):
        raise ValueError("side must be buy or sell")
    kind = id_kind(r.token_id)
    if kind == "invalid":
        raise ValueError("tokenId must be the outcome token id in decimal (the `tokenId` of a fill)")
    if kind == "combo":
        raise ValueError("combinatorial positions are RFQ only, not on the order book")

    def pos(v: Any, name: str) -> None:
        if v is not None and not (_is_num(v) and v > 0):
            raise ValueError(f"{name} must be a number above 0")

    def price(v: Any, name: str) -> None:
        if v is not None and not (_is_num(v) and 0 < v < 1):
            raise ValueError(f"{name} must be between 0 and 1 (a price per share)")

    pos(r.usdc, "usdc")
    pos(r.shares, "shares")
    price(r.max_price, "maxPrice")
    price(r.min_price, "minPrice")
    if r.side == "buy":
        if (r.usdc is None) == (r.shares is None):
            raise ValueError("a BUY needs exactly one of usdc (the most to spend) or shares")
        if r.all:
            raise ValueError("all is for SELL")
        if r.min_price is not None:
            raise ValueError("minPrice is for SELL; a BUY takes maxPrice")
    else:
        if (r.shares is None) == (not r.all):
            raise ValueError("a SELL needs exactly one of shares or all")
        if r.usdc is not None:
            raise ValueError("a SELL is sized in shares (or all), not usdc")
        if r.max_price is not None:
            raise ValueError("maxPrice is for BUY; a SELL takes minPrice")
    # the length JavaScript counts (UTF-16 code units), so a key one bot accepts the other does too
    if r.key is not None and (not isinstance(r.key, str) or not r.key.strip(_JS_WS) or len(r.key.encode("utf-16-le")) // 2 > 300):
        raise ValueError("key must be a non-empty string of at most 300 characters")


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class OrderKeys:
    """Claimed-key journal: one file per key, created exclusively, so two calls with one key cannot both send. Same
    directory, file names and contents as the Node bot's, so one data directory serves both."""

    def __init__(self, data_dir: str, mode: str) -> None:
        self.dir = Path(data_dir) / f"agent-orders.{mode}"

    def _file(self, key: str) -> Path:
        return self.dir / f"{hashlib.sha256(key.encode('utf8')).hexdigest()[:32]}.json"

    def get(self, key: str) -> Optional[dict[str, Any]]:
        """the first call's record, if this key was claimed before"""
        try:
            text = self._file(key).read_bytes().decode("utf8", errors="replace")  # as readFileSync(…, 'utf8')
        except FileNotFoundError:
            return None
        # created but not yet (or never fully) written: another call is sending now, or died doing it — the key is taken
        try:
            rec = json.loads(text, parse_constant=_no_constant)
            if isinstance(rec, dict) and isinstance(rec.get("status"), str):
                return rec
        except ValueError:
            pass  # partial
        return {"status": "sending", "key": key, "claimedAt": "(not recorded)"}

    def claim(self, key: str) -> bool:
        """True = claimed now; False = someone has it. The claim is synced to disk — file and directory entries — before
        this returns, so a power cut after the order leaves cannot forget it; a failing sync raises and nothing is sent."""
        mkdir_durable(self.dir)
        try:
            fd = os.open(self._file(key), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
        except FileExistsError:
            return False
        try:
            _write_all(fd, js_json({"status": "sending", "key": key, "claimedAt": _iso_now()}))
            os.fsync(fd)
        finally:
            os.close(fd)
        _sync_dir(self.dir)
        return True

    def record(self, key: str, result: dict[str, Any]) -> None:
        f = self._file(key)
        tmp = f.with_name(f.name + ".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o666)
        try:
            # an exchange error quoted in `reason` may echo a credential: none may reach the file (the key name is the hash)
            _write_all(fd, js_json(redact(result)))
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, f)
        _sync_dir(self.dir)


def _write_all(fd: int, text: str) -> None:
    data = text.encode("utf8")
    while data:
        data = data[os.write(fd, data):]


def mkdir_durable(path: "str | os.PathLike[str]") -> None:
    """mkdir -p, durably: every directory level it creates is synced into its parent. Otherwise a power cut could take
    a freshly created dataDir — and the key journal inside it — with it, and the same key would order again."""
    missing: list[str] = []
    d = os.path.abspath(path)
    while True:
        try:
            os.listdir(d)
            break
        except FileNotFoundError:
            missing.insert(0, d)
            if os.path.dirname(d) == d:
                break
        d = os.path.dirname(d)
    for d in missing:
        try:
            os.mkdir(d)
        except FileExistsError:
            pass
        _sync_dir(os.path.dirname(d))


def _sync_dir(path: "str | os.PathLike[str]") -> None:
    """make new files and renames in `path` durable; Windows cannot open a directory, and NTFS journals them anyway"""
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _duplicate_of(prev: dict[str, Any], req: OrderRequest, mode: str) -> dict[str, Any]:
    if prev.get("status") == "sending":
        # claimed, and the outcome was never written: the process died while sending, or another call is sending now
        return {"mode": mode, "status": "unknown", "side": req.side, "tokenId": req.token_id,
                "market": {"conditionId": "", "question": "", "outcome": None}, "key": req.key, "duplicate": True, "verify": True,
                "reason": f"an order with this key was being sent at {prev.get('claimedAt', 'undefined')} and its result was not recorded",
                "note": VERIFY_NOTE}
    return {**prev, "duplicate": True}


def _buy_most(shares: int, limit: int, fee: Optional[FeeRate]) -> int:
    """the most a BUY can cost: at the limit, with the most its fee can be and the room the exchange's rounding of it takes"""
    f = taker_fee_bound(shares, limit, fee)
    return shares * limit // UNIT + f + (FEE_ROUNDING_SLACK if f > 0 else 0)


_NO_FEE = object()


def walk_book(levels: list[Level], side: str, limit: int, shares: int, fee: Any = _NO_FEE) -> dict[str, int]:
    """what crossing `levels` up to `limit` would fill, level by level (a dry run's answer) — with `fee`, the taker fee
    level by level too, as each trade is charged (it is not linear in the price)"""
    left = shares
    usdc = 0
    paid = 0
    for lv in levels:
        if left <= 0:
            break
        if (lv.price > limit) if side == "buy" else (lv.price < limit):
            break
        take = lv.size if lv.size < left else left
        usdc += take * lv.price // UNIT
        if fee is not _NO_FEE:
            paid += taker_fee(take, lv.price, fee)
        left -= take
    return {"shares": shares - left, "usdc": usdc, **({"fee": paid} if fee is not _NO_FEE else {})}


_DECIMAL = re.compile(r"^(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$")


def micro_toward(x: float, direction: str) -> int:
    """A caller's number in 1e-6 units, rounded the way that never widens their limit ("up" | "down"): a budget, a
    maximum price or a share count DOWN, a minimum price UP. Plain rounding would turn usdc 1.9999999 into 2 and minPrice
    0.3800001 into 0.38. Worked on the number's shortest decimal form (what the caller wrote, e.g. "0.3800000001" or
    "1e-07"), exactly, so no digit that decides the direction is lost to binary floating point. repr gives the same
    shortest round-trip digits as JavaScript's String(x); only the spelling of the exponent differs, which the parse
    absorbs."""
    v = float(x)
    if not math.isfinite(v) or v < 0:
        raise ValueError(f"not a non-negative number: {js_str(v)}")
    m = _DECIMAL.match(repr(v + 0.0))  # + 0.0: -0.0 reads as 0, as String(-0) does
    if not m:
        raise ValueError(f"cannot read {js_str(v)} as a decimal")
    digits = int(m.group(1) + (m.group(2) or ""))
    # value = digits × 10^(exp − fractional digits); in micro units: × 10^6
    shift = int(m.group(3) or 0) - len(m.group(2) or "") + 6
    if shift >= 0:
        return digits * 10**shift
    q, r = divmod(digits, 10**-shift)
    return q if direction == "down" or r == 0 else q + 1


def on_tick(price: int, tick: Optional[int], direction: str) -> int:
    """`price` on the market's tick grid, rounded the safe way for the side ("up" | "down"); unknown tick → unchanged"""
    if not tick or tick <= 0:
        return price
    down = price // tick * tick
    return down if direction == "down" or down == price else down + tick


async def place_order(cfg: Config, ex: AgentExchange, req: OrderRequest, keys: OrderKeys) -> dict[str, Any]:
    """Place (or, in dry-run mode, simulate) one order. A BUY is fill-or-kill: exactly the computed shares at the limit
    or better, or nothing. A SELL is fill-and-kill: whatever crosses at the limit or better, the rest cancelled."""
    validate_order(req)
    mode = cfg.mode
    if req.key:
        prev = keys.get(req.key)
        if prev:
            return _duplicate_of(prev, req, mode)
    condition_id = await ex.condition_id_for(req.token_id)
    market = await ex.market(condition_id, 0)
    outcome = next((t for t in market.tokens if t.tokenId == req.token_id), None)
    base: dict[str, Any] = {"mode": mode, "side": req.side, "tokenId": req.token_id,
                            "market": {"conditionId": condition_id, "question": market.question, "outcome": outcome.outcome if outcome else None},
                            **({"key": req.key} if req.key else {})}

    def refuse(reason: str) -> dict[str, Any]:
        return {**base, "status": "skipped", "reason": reason}

    if not outcome:
        raise RuntimeError("the token is not an outcome of the market the CLOB returned for it")
    if market.closed:
        return refuse("market is closed (resolved): redeem on polymarket.com instead")
    if market.active is False or market.acceptingOrders is False:
        return refuse("market is not accepting orders right now")
    proto = market_protocol(market, req.token_id)
    if not proto["ok"]:
        return refuse(proto["reason"])
    book = await ex.orderbook(req.token_id)
    # a V2 taker fee is paid in pUSD on top of the price: a BUY's ceiling holds it too (unreadable: the most it can be)
    # (a gateway that cannot read it: unknown, not free)
    fee_rate: Optional[FeeRate] = MAX_TAKER_FEE
    fee_known = False
    # (read only where it is used — a BUY's size, a dry run's figures: a live SELL is sent at once, its fee read with its fills)
    if req.side == "sell" and mode != "dry-run":
        fee_rate, fee_known = None, True
    elif hasattr(ex, "fee_rate"):
        try:
            fee_rate, fee_known = await ex.fee_rate(condition_id), True  # type: ignore[attr-defined]
        except Exception:
            fee_rate, fee_known = MAX_TAKER_FEE, False

    if req.side == "buy":
        ask = book.asks[0].price if book.asks else None
        if ask is None:
            return refuse("nobody is selling: the book has no asks")
        cap = micro_toward(req.max_price, "down") if req.max_price is not None else ask
        # a caller's price need not sit on the tick grid: round a BUY limit DOWN to it, never above what they allowed
        limit = clamp_limit(on_tick(cap, book.tickSize, "down"), book.tickSize)
        if ask > limit:
            grid = f" ({js_str(from_micro(limit))} on the market's price grid)" if limit != cap else ""
            return refuse(f"best ask {js_str(from_micro(ask))} is above maxPrice {js_str(req.max_price if req.max_price is not None else from_micro(ask))}{grid}")
        # usdc is a ceiling: sized at the limit, the order cannot cost more than it whatever it matches — so a maxPrice
        # well above the ask buys fewer shares (usdc / maxPrice); a maxPrice near the ask spends close to usdc
        # — and the taker fee on top: the shares are sized so price and the most their fee can be stay within usdc
        if req.usdc is not None:
            # the largest size on the market's grid whose cost at the limit and most fee fit: a search, not an estimate
            shares = shares_within(micro_toward(req.usdc, "down"), limit, fee_rate)
        else:
            shares = round_buy_shares(micro_toward(req.shares, "down"), limit)
        if shares <= 0:
            return refuse("the amount is too small for one share at this price")
        if book.minOrderSize and shares < book.minOrderSize:
            return refuse(f"{js_str(from_micro(shares))} shares is below the market's minimum order of {js_str(from_micro(book.minOrderSize))}")
    else:
        bid = book.bids[0].price if book.bids else None
        if bid is None:
            return refuse("nobody is buying: the book has no bids")
        floor = micro_toward(req.min_price, "up") if req.min_price is not None else bid
        # and a SELL floor UP to it, never below what they allowed — a floor above the highest price the market takes
        # cannot be met, and is refused rather than lowered to it
        up = on_tick(floor, book.tickSize, "up")
        limit = clamp_limit(up, book.tickSize)
        if limit < up:
            return refuse(f"minPrice {js_str(req.min_price) if req.min_price is not None else 'undefined'} is above the highest price this market accepts ({js_str(from_micro(limit))})")
        if bid < limit:
            grid = f" ({js_str(from_micro(limit))} on the market's price grid)" if limit != floor else ""
            return refuse(f"best bid {js_str(from_micro(bid))} is below minPrice {js_str(req.min_price if req.min_price is not None else from_micro(bid))}{grid}")
        want = None if req.all else micro_toward(req.shares, "down")
        if ex.can_trade:
            held = await ex.token_balance(req.token_id, proto["v2"])
            if want is None or want > held:
                want = held
        elif want is None:
            raise RuntimeError("--all reads the account balance, which needs the Polymarket keys in the config (or give --shares)")
        shares = round_sell_shares(want)
        if shares <= 0:
            return refuse("the account holds none of this outcome")
    # never more than the caller allowed, whatever the arithmetic above did
    if req.side == "buy" and req.usdc is not None and _buy_most(shares, limit, fee_rate) > micro_toward(req.usdc, "down"):
        return refuse("the amount cannot cover one share and its taker fee at this price")
    asked: dict[str, Any] = {"limitPrice": from_micro(limit), "sharesAsked": from_micro(shares),
                             **({"maxCost": from_micro(_buy_most(shares, limit, fee_rate))} if req.side == "buy" else {})}

    if mode == "dry-run":
        sim = walk_book(book.asks if req.side == "buy" else book.bids, req.side, limit, shares, fee_rate)
        # a FOK BUY that cannot fill completely fills nothing
        got = {"shares": 0, "usdc": 0, "fee": 0} if req.side == "buy" and sim["shares"] < shares else sim
        sim_fee = got.get("fee", 0)
        return {**base, **asked, "status": "dry_run", "shares": from_micro(got["shares"]), "usdc": from_micro(got["usdc"]),
                **({"fee": from_micro(sim_fee)} if sim_fee > 0 else {}), **({} if fee_known else {"feeEstimated": True}),
                "avgPrice": (got["usdc"] * UNIT // got["shares"]) / 1e6 if got["shares"] > 0 else None,
                "note": "dry-run: simulated against the current book, nothing was sent" if got["shares"] > 0
                else "dry-run: the book could not fill this at the limit (a real order would match nothing); nothing was sent"}
    if not ex.can_trade:
        raise RuntimeError("live mode needs the Polymarket keys in the config")
    if req.key and not keys.claim(req.key):
        prev = keys.get(req.key)
        if prev:
            return _duplicate_of(prev, req, mode)
        raise RuntimeError("could not claim the key")
    try:
        if req.side == "buy":
            r = await ex.buy_fok(req.token_id, condition_id, limit, shares, proto["v2"])
        else:
            r = await ex.sell_fak(req.token_id, condition_id, limit, shares, proto["v2"])
    except Exception as e:
        # the gateway reports send failures as outcomes; a raise here is unexpected, and the order may have left
        r = OrderOutcome(orderId="", status="unknown", shares=0, usdc=0, feeUsdc=0, netShares=0, reason=f"error while sending: {e}"[:300], recheck=True)
    # a SELL's books may take off more than was seen filled (shares that may still go): the caller is shown what was seen
    seen_shares, seen_usdc = r.observed if r.observed is not None else (r.shares, r.usdc)
    got_shares = r.netShares if req.side == "buy" else seen_shares
    result: dict[str, Any] = {
        **base, **asked, "status": r.status,
        **({"orderId": r.orderId} if r.orderId else {}),
        # (a fee that could not be read is not 0: said as unknown)
        **({"shares": from_micro(got_shares), "usdc": from_micro(seen_usdc), **({"feeUnknown": True} if r.feeUnknown else {"fee": from_micro(r.feeUsdc)}),
            "avgPrice": (seen_usdc * UNIT // seen_shares) / 1e6 if seen_shares > 0 else None} if r.status == "filled" else {}),
        # filled, but not every trade is CONFIRMED on chain yet: settlement can still fail, and then nothing moved
        # (every share settled, only the fee unread: settled — its fee is said unknown above, not its settlement)
        **({"settlement": "pending"} if r.status == "filled" and r.unconfirmed and not r.sharesSettled else {}),
        **({"reason": r.reason} if r.reason else {}),
        **({"settlement": "pending", "verify": True, "note": MATCHED_NOTE} if r.status == "none" and (r.sawFailed or r.sawMatched)
           else {"verify": True, "note": VERIFY_NOTE} if r.status == "unknown" or r.recheck else {}),
    }
    if req.key:
        keys.record(req.key, result)
    return result


async def describe_market(ex: Any, token_id: str, depth: int = 5) -> dict[str, Any]:
    """Market, outcome and the top of the book for one token: what to look at before deciding."""
    if id_kind(token_id) == "invalid":
        raise ValueError("tokenId must be the outcome token id in decimal")
    condition_id = await ex.condition_id_for(token_id)
    market = await ex.market(condition_id, 0, True)
    try:
        book: Any = await ex.orderbook(token_id)
    except Exception as e:
        book = {"error": str(e)}

    def lv(level: Level) -> dict[str, Any]:
        return {"price": from_micro(level.price), "shares": from_micro(level.size)}

    return {
        "conditionId": condition_id, "question": market.question, "endDate": market.endDate, "closed": market.closed,
        "acceptingOrders": market.acceptingOrders,
        "outcome": next((t.outcome for t in market.tokens if t.tokenId == token_id), None),
        "outcomes": [{"tokenId": t.tokenId, "outcome": t.outcome, "price": t.price} for t in market.tokens],
        "book": book if isinstance(book, dict) else {
            "bestAsk": from_micro(book.asks[0].price) if book.asks else None,
            "bestBid": from_micro(book.bids[0].price) if book.bids else None,
            "asks": [lv(x) for x in book.asks[:depth]], "bids": [lv(x) for x in book.bids[:depth]],
            "tickSize": from_micro(book.tickSize) if book.tickSize else None,
            "minOrderSize": from_micro(book.minOrderSize) if book.minOrderSize else None,
        },
    }


DATA_API = "https://data-api.polymarket.com"
_ADDRESS = re.compile(r"^0x[0-9a-fA-F]{40}$")


def _no_constant(name: str) -> Any:
    raise ValueError(f"Unexpected token {name} in JSON")  # JSON.parse has no NaN / Infinity


async def _data_api(path: str, http: Optional[httpx.AsyncClient]) -> list[Any]:
    async def get(c: httpx.AsyncClient) -> httpx.Response:
        return await asyncio.wait_for(c.get(DATA_API + path), 10)  # the whole request, as AbortSignal.timeout

    if http is None:
        async with httpx.AsyncClient(timeout=10.0) as c:  # trust_env: honours HTTPS_PROXY
            res = await get(c)
    else:
        res = await get(http)
    text = res.text
    if res.status_code >= 300 or res.status_code < 200:
        raise RuntimeError(f"Polymarket data API {res.status_code}: {text[:200]}")
    body = json.loads(text, parse_constant=_no_constant)
    if not isinstance(body, list):
        raise RuntimeError("Polymarket data API: unexpected answer")
    return body


def _pick(row: Any, fields: list[tuple[str, str]]) -> dict[str, Any]:
    """`row` renamed; a field the row lacks is left out (JSON.stringify drops an undefined one)"""
    r = row if isinstance(row, dict) else {}
    return {out: r[src] for out, src in fields if src in r}


_POSITION_FIELDS = [("tokenId", "asset"), ("conditionId", "conditionId"), ("title", "title"), ("outcome", "outcome"), ("slug", "slug"),
                    ("endDate", "endDate"), ("shares", "size"), ("avgPrice", "avgPrice"), ("curPrice", "curPrice"), ("cost", "initialValue"),
                    ("value", "currentValue"), ("pnl", "cashPnl"), ("redeemable", "redeemable")]
_TRADE_FIELDS = [("side", "side"), ("tokenId", "asset"), ("conditionId", "conditionId"), ("title", "title"), ("outcome", "outcome"),
                 ("shares", "size"), ("price", "price"), ("tx", "transactionHash")]


async def positions(address: str, http: Optional[httpx.AsyncClient] = None) -> list[dict[str, Any]]:
    """Open positions of the trading account (Polymarket's public data API)."""
    if not isinstance(address, str) or not _ADDRESS.match(address):
        raise ValueError("not an address")
    rows = await _data_api(f"/positions?user={address}&sizeThreshold=0.01&limit=500", http)
    return [_pick(p, _POSITION_FIELDS) for p in rows]


def _trade_time(v: Any) -> Any:
    """unix seconds → ISO time (as new Date(s * 1000).toISOString()); anything else as given"""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return v
    ms = int(v * 1000)  # Date truncates to whole milliseconds; NaN / ±Infinity raise, as toISOString does
    return datetime.fromtimestamp(ms // 1000, timezone.utc).replace(microsecond=(ms % 1000) * 1000) \
        .isoformat(timespec="milliseconds").replace("+00:00", "Z")


async def trades(address: str, limit: float = 50, http: Optional[httpx.AsyncClient] = None) -> list[dict[str, Any]]:
    """Recent trades of the trading account, newest first."""
    if not isinstance(address, str) or not _ADDRESS.match(address):
        raise ValueError("not an address")
    # Math.min(Math.max(1, Math.floor(limit)), 500), NaN included
    n = "NaN" if math.isnan(limit) else js_str(min(max(1.0, math.floor(limit) if math.isfinite(limit) else limit), 500.0))
    rows = await _data_api(f"/trades?user={address}&limit={n}&takerOnly=false", http)
    out = []
    for t in rows:
        row = t if isinstance(t, dict) else {}
        out.append({**({"at": _trade_time(row["timestamp"])} if "timestamp" in row else {}), **_pick(row, _TRADE_FIELDS)})
    return out
