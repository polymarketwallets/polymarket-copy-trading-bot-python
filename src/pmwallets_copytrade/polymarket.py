"""The Polymarket side: market lookups, order books and order placement on the CLOB v2.

Ported from a copy-trading bot that ran live on Polymarket (via the Node port of this package). The comments
keep the reason for each rule — every one answers an order that was rejected or a fill that was lost.

py-clob-client-v2 is synchronous; every call to it runs in a worker thread (asyncio.to_thread).
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import re
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Optional
from urllib.parse import quote

import httpx

from .config import PolymarketConfig
from .secrets import add_secret
from .log import Logger
from .units import UNIT, clamp_limit, from_micro, round_buy_shares, round_sell_shares, to_micro


@dataclass
class Level:
    price: int
    size: int


@dataclass
class Book:
    tokenId: str
    bids: list[Level]
    asks: list[Level]
    tickSize: Optional[int] = None
    minOrderSize: Optional[int] = None


@dataclass
class Token:
    tokenId: str
    outcome: str
    winner: Optional[bool] = None
    price: Optional[float] = None


@dataclass
class Market:
    conditionId: str
    question: str
    closed: bool
    active: bool
    acceptingOrders: Optional[bool] = None
    endDate: Optional[str] = None
    tokens: list[Token] = field(default_factory=list)
    # the CLOB's `version`: "v1" = a CTF market, "v2" = a Polymarket V2 market; None when the CLOB does not say
    version: Optional[str] = None


@dataclass
class OrderOutcome:
    orderId: str
    # filled  = got shares (possibly fewer than asked for a FAK)
    # none    = the exchange took the order and matched nothing
    # failed  = nothing was sent, or the exchange rejected it outright: no fill is possible
    # unknown = sent, but no usable answer came back (timeout, dropped connection): it may have filled
    status: str
    shares: int = 0
    usdc: int = 0  # paid (BUY) or received (SELL), fees not deducted
    feeUsdc: int = 0
    netShares: int = 0  # BUY fees are taken in shares; this is what actually lands in the wallet
    reason: Optional[str] = None
    recheck: bool = False  # "killed" responses have carried real partial fills — re-check later
    # filled, but not every trade behind it is CONFIRMED on chain yet (or it was read from the order response alone):
    # the match is booked at once; settlement follows and can still fail
    unconfirmed: bool = False
    toldShares: int = 0  # filled: the most shares seen matched — the response's own figure, or the first lookup's (FAILED included)
    # filled: the shares the first lookup showed matched (FAILED included) — exact history, not a figure to round
    observedShares: int = 0
    # filled: what the first lookup showed CONFIRMED — (gross shares, net of fee shares, usdc)
    confirmed: Optional[tuple[int, int, int]] = None
    # filled: the response gave no figures, so nothing says how much matched in all — the history may still be short
    totalUnknown: bool = False
    # none: its trades were seen FAILED — they may still turn CONFIRMED, so the order must not be given up as unfilled
    sawFailed: bool = False
    seenShares: int = 0  # none: the most shares seen matched for it (FAILED ones and the response's own figure included)
    # none: the response said it matched but not how much — an empty lookup must not give the order up
    sawMatched: bool = False
    # the shares the signed order really carries, when the SDK's rounding made them fewer than asked
    sentShares: Optional[int] = None
    # filled SELL: (shares, usdc) actually seen filled, when the books take off more (see bookable) — what a caller is shown
    observed: Optional[tuple[int, int]] = None


@dataclass
class Settled:
    shares: int = 0
    usdc: int = 0
    feeShares: int = 0


@dataclass
class TradeFill:
    # every trade that has not FAILED (matched or confirmed)
    shares: int = 0
    usdc: int = 0
    feeUsdc: int = 0
    feeShares: int = 0
    orderIds: list[str] = field(default_factory=list)
    # unknown-id lookup: taker orders in this token and side, sent since then, not attributed to anything we booked,
    # that are consistent with what we sent — [{"orderId", "shares", "usdc"}]. Never booked automatically: any of them
    # could be a manual trade or another target's order; they are shown to the operator to reconcile.
    candidates: Optional[list[dict[str, Any]]] = None
    # (added in 1.1.0, after the fields above so positional callers keep working)
    # the CONFIRMED part of the above: what settled on chain for good. None = the gateway does not say (one written before
    # 1.1.0): the engine then reads all of it as settled, as before
    confirmed: Optional[Settled] = None
    # shares (and their USDC) in trades whose settlement FAILED — not counted above, but a FAILED can still turn CONFIRMED
    failedShares: int = 0
    failedUsdc: int = 0


@dataclass
class OrderMatch:
    """What the unknown-id lookup must match: the order exactly as we sent it."""

    tokenId: str
    side: str  # "buy" | "sell"
    shares: int
    limit: int
    is_booked: Callable[[str], bool]


def classify_post(http: Optional[int], body: Any) -> str:
    """How to read what posting an order gave back — shared rule with the Node bot (testdata/post-classification.json).

    `http` is the HTTP status (None = no response at all), `body` the parsed body. With py-clob-client-v2 a 2xx comes
    back as the returned dict, an HTTP error as PolyApiException(status_code, error_msg=parsed body or text), and a
    transport failure as an exception without a status.
      answer   — a body carrying an order id, or a 2xx without an error: the exchange took the order; read it
      rejected — a 4xx with a readable error, or a 2xx success=false with an error message: nothing can fill
      unknown  — everything else (5xx, gateway pages, empty/unreadable bodies, transport errors): may have filled
    """
    if http is None or not isinstance(body, dict):
        return "unknown"
    if body.get("orderID") or body.get("orderId"):
        return "answer"
    err = body.get("errorMsg") or body.get("error")
    if 200 <= http < 300:
        return "rejected" if err else "answer"
    if 400 <= http < 500 and isinstance(err, str) and err.strip():
        return "rejected"
    return "unknown"


def trade_time_ms(v: Any) -> float:
    """match_time comes as unix seconds (string or number) or an ISO string."""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return v * 1000 if v < 1e12 else v
    s = str(v if v is not None else "")
    if re.fullmatch(r"\d+(\.\d+)?", s):
        n = float(s)
        return n * 1000 if n < 1e12 else n
    try:
        from datetime import datetime, timezone
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp() * 1000
    except ValueError:
        return 0


# Polymarket V2 trades on ExchangeV3; its shares live in PositionManager (ERC-1155), not in Conditional Tokens.
EXCHANGE_V3 = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa"
# the CLOB's asset type for V2 positions (the SDK's AssetType has no member for it yet)
CONDITIONAL_V2 = "CONDITIONAL-V2"


def id_kind(token_id: str) -> str:
    """What an outcome id is by its shape: "ctf", "v2", "combo" or "invalid". A V2 position id is a 256-bit layout:
      moduleId 8 | baseHash 128 | arity 16 | reserved 64 | resolutionChain 16 | conditionIndex 16 | outcomeIndex 8
    with moduleId 1 (binary), 2 (neg risk) or 3 (combinatorial) and the reserved bits 0. A CTF token id is a keccak
    hash: about 1 in 85 of them starts with 1–3 (real ones do), but all 64 reserved bits being zero as well is ~2^-70.
    Every other canonical id counts as CTF — the CLOB lookups are what prove a CTF token exists.

    Only the canonical decimal form is an id here (no sign, leading zeros, whitespace or hex, below 2^256): the SDK reads
    any of those as the same number, so `0x01…` or a zero-padded V2 id would pass as "CTF" and be signed as one.
    Anything else is "invalid" and is never looked up or traded."""
    if not isinstance(token_id, str) or not re.fullmatch(r"0|[1-9][0-9]*", token_id):
        return "invalid"
    i = int(token_id)
    if i >> 256:
        return "invalid"
    module_id = i >> 248
    if module_id not in (1, 2, 3) or (i >> 40) & 0xFFFF_FFFF_FFFF_FFFF:
        return "ctf"
    return "combo" if module_id == 3 else "v2"


def market_protocol(market: Market, token_id: str) -> dict[str, Any]:
    """Which order path an outcome of this market takes: {"ok": True, "v2": bool} or {"ok": False, "reason": str}. The
    market's own `version` decides; the id's shape must agree with it, or nothing is traded (a wrong guess signs for the
    wrong exchange). A market the CLOB gives no version keeps the CTF path that every market had before V2, but only for
    an id that is not V2-shaped."""
    kind = id_kind(token_id)
    version = market.version.lower() if market.version is not None else None
    if kind == "invalid":
        return {"ok": False, "reason": "not a canonical decimal id"}
    if kind == "combo":
        return {"ok": False, "reason": "combinatorial position (RFQ only, not on the order book)"}
    if version == "v2":
        return {"ok": True, "v2": True} if kind == "v2" else {"ok": False, "reason": "V2 market, but the id is not a V2 position id"}
    if version == "v1":
        return {"ok": True, "v2": False} if kind == "ctf" else {"ok": False, "reason": "CTF market, but the id is a V2 position id"}
    if version is None:
        return {"ok": True, "v2": False} if kind == "ctf" else {"ok": False, "reason": "V2 position id, but the CLOB does not say the market is V2"}
    return {"ok": False, "reason": f"unknown market version {json.dumps(market.version)}"}


def _assert_canonical(token_id: str) -> str:
    """Refuses an id that is not in canonical decimal form (see id_kind), before it reaches a lookup or the SDK."""
    kind = id_kind(token_id)
    if kind == "invalid":
        raise ValueError(f"{json.dumps(str(token_id)[:24])} is not a canonical decimal token id")
    return kind


def _assert_asset(token_id: str, v2: Optional[bool]) -> None:
    """Refuses an id that does not fit the protocol: a combo never, a V2 position only with `v2` True, a CTF token only
    with `v2` False. `v2` omitted (callers from before V2) means CTF, so such a caller can never trade a V2 position."""
    kind = _assert_canonical(token_id)
    if kind == "combo":
        raise ValueError(f"{token_id[:16]}… is a combinatorial position (RFQ only, not on the order book)")
    if (v2 is True) != (kind == "v2"):
        raise ValueError(f"{token_id[:16]}… is not a {'V2 position' if v2 else 'CTF token'} id")


def order_asset(token_id: str, v2: Optional[bool] = None) -> dict[str, str]:
    """The order's asset: `position_id` signs for ExchangeV3, `token_id` for the CTF exchanges. Raises on a mismatch."""
    _assert_asset(token_id, v2)
    return {"position_id": token_id} if v2 else {"token_id": token_id}


# when Polymarket starts accepting only the maximum pUSD allowance (2026-12-29, 10:00 ET), ms epoch
MAX_ALLOWANCE_FROM = 1798556400000

# the maximum ERC-20 allowance (2^256 − 1), as `approve(spender, type(uint256).max)` sets it
MAX_ALLOWANCE = 2**256 - 1


def approval_state(v: int) -> str:
    """One pUSD approval: "approved" (the maximum), "partial" or "zero". From 2026-12-29 Polymarket accepts only the
    maximum: an order from a wallet with any smaller allowance is rejected for insufficient allowance, even when the
    allowance covers it."""
    return "approved" if v >= MAX_ALLOWANCE else "partial" if v > 0 else "zero"


def exchange_v3_approval(allowances: dict[str, int]) -> str:
    """The pUSD approval the CLOB reports for ExchangeV3: "approved", "partial", "zero", or "missing" (not listed)."""
    hit = next((v for k, v in allowances.items() if k.lower() == EXCHANGE_V3.lower()), None)
    return "missing" if hit is None else approval_state(hit)


def trade_settlement(status: Any) -> str:
    """A trade's settlement, from its `status`. Polymarket books a match before it settles: MATCHED, then CONFIRMED or
    FAILED (MINED/RETRYING on older engines), and a FAILED can still be followed by CONFIRMED — only CONFIRMED is final.
    Shared rule with the Node bot (testdata/trade-status.json)."""
    s = str(status if status is not None else "").strip().upper()
    if s.startswith("TRADE_STATUS_"):
        s = s[len("TRADE_STATUS_"):]
    if s == "CONFIRMED":
        return "confirmed"
    if s == "FAILED":
        return "failed"
    return "pending"  # MATCHED, MINED, RETRYING, missing or new: not settled yet


GAMMA_URL = "https://gamma-api.polymarket.com"
GAMMA_TIMEOUT_S = 2.0  # the whole request: httpx timeouts bound each phase, not the total

_ZERO_FILL = re.compile(r"no orders found|couldn't be fully filled|fully filled or killed", re.I)


def _to_micro_balance(v: Any) -> int:
    s = str(v)
    return to_micro(s) if "." in s else int(s)


class PolymarketGateway:
    def __init__(self, cfg: PolymarketConfig, log: Logger, http: Optional[httpx.AsyncClient] = None) -> None:
        self.cfg = cfg
        self.log = log
        self.clob: Any = None
        self._signer: Optional[str] = None
        self._http = http or httpx.AsyncClient(timeout=10.0)  # trust_env: honours HTTPS_PROXY
        self._token_to_condition: dict[str, str] = {}
        self._tick_sizes: dict[str, int] = {}
        self._market_cache: dict[str, tuple[float, Market]] = {}
        self._gamma_ends: dict[str, tuple[float, Optional[str]]] = {}

    @property
    def can_trade(self) -> bool:
        return self.clob is not None

    @property
    def signer_address(self) -> Optional[str]:
        """the address that signs (the private key's), after connect()"""
        return self._signer

    async def closed_only(self) -> bool:
        """True when Polymarket only lets this account close positions (e.g. a restricted region)."""
        r = await self._read(self._require_clob().get_closed_only_mode)
        if isinstance(r, dict) and (r.get("error") or r.get("errorMsg")):
            raise RuntimeError(str(r.get("errorMsg") or r.get("error")))
        return isinstance(r, dict) and r.get("closed_only") is True

    async def connect(self) -> None:
        """Build the trading client and its L2 credentials. Without a private key the gateway is read-only."""
        if not self.cfg.privateKey:
            return
        from py_clob_client_v2 import ApiCreds, ClobClient

        cfg = self.cfg

        def build() -> Any:
            base = dict(host=cfg.clobUrl, chain_id=137, key=cfg.privateKey, signature_type=cfg.signatureType, funder=cfg.funderAddress)
            creds = None
            if cfg.apiKey and cfg.apiSecret and cfg.apiPassphrase:
                creds = ApiCreds(api_key=cfg.apiKey, api_secret=cfg.apiSecret, api_passphrase=cfg.apiPassphrase)
            else:
                l1 = ClobClient(**base)
                # derive first: idempotent, returns the key this wallet already has. create-or-derive tries
                # create() first, and on an existing key the server answers 400.
                try:
                    creds = l1.derive_api_key()
                except Exception:
                    creds = None
                if not creds or not creds.api_key:
                    creds = l1.create_api_key()
                if not creds or not creds.api_key or not creds.api_secret or not creds.api_passphrase:
                    raise RuntimeError("could not derive Polymarket API credentials")
            # derived at run time, so no config scan knows them: register them before anything can log them
            for v in (creds.api_key, creds.api_secret, creds.api_passphrase):
                add_secret(v)
            return ClobClient(**base, creds=creds)

        self.clob = await asyncio.to_thread(build)
        signer = self.clob.get_address()
        self._signer = signer
        self.log.info("polymarket trading client ready", {"signer": signer, "funder": cfg.funderAddress or signer})

    async def _get_json(self, path: str) -> Any:
        res = await self._http.get(f"{self.cfg.clobUrl}{path}")
        try:
            body = res.json()
        except ValueError:
            body = res.text
        if res.status_code >= 400:
            raise RuntimeError(f"CLOB {path} → HTTP {res.status_code}: {str(res.text)[:200]}")
        return body

    async def condition_id_for(self, token_id: str) -> str:
        _assert_canonical(token_id)
        hit = self._token_to_condition.get(token_id)
        if hit:
            return hit
        r = await self._get_json(f"/markets-by-token/{quote(token_id, safe='')}")
        cid = r.get("condition_id") if isinstance(r, dict) else None
        if not isinstance(cid, str) or not cid:
            raise RuntimeError(f"no market for token {token_id[:16]}…")
        self._token_to_condition[token_id] = cid
        return cid

    async def _gamma_end_date(self, condition_id: str, max_age_ms: float) -> Optional[str]:
        """When the market settles, from Gamma. The CLOB's `end_date_iso` is only a date for short markets (a 5-minute
        Bitcoin market ending 03:45Z says 00:00Z), which the end-date filters read as already past — and let through.
        Kept as long as a market is (end dates can move); a failure is remembered too, so an unreachable Gamma costs
        one short wait per market, not one per fill. None when Gamma cannot say: the CLOB value is used instead."""
        from .filters import parse_market_end_date  # filters imports this module

        hit = self._gamma_ends.get(condition_id)
        if hit and time.time() * 1000 - hit[0] < max(max_age_ms, 0 if hit[1] else 30_000):
            return hit[1]
        end: Optional[str] = None
        try:
            res = await asyncio.wait_for(self._http.get(f"{GAMMA_URL}/markets", params={"condition_ids": condition_id}), GAMMA_TIMEOUT_S)
            rows = res.json() if res.status_code < 300 else None
            row = next((r for r in rows if isinstance(r, dict) and str(r.get("conditionId") or "").lower() == condition_id.lower()), None) \
                if isinstance(rows, list) else None
            v = row.get("endDate") if row else None
            if isinstance(v, str) and parse_market_end_date(v) is not None:
                end = v
        except Exception:
            pass  # fall back to the CLOB
        self._gamma_ends[condition_id] = (time.time() * 1000, end)
        return end

    async def market(self, condition_id: str, max_age_ms: float = 30_000, with_end_date: bool = False) -> Market:
        """CLOB market by condition id; cached for `max_age_ms`. `with_end_date` also asks Gamma when it settles — only
        the BUY gate needs that, and exits and the settlement sweep must not wait on a second service."""
        if with_end_date:
            market, gamma_end = await asyncio.gather(self._clob_market(condition_id, max_age_ms), self._gamma_end_date(condition_id, max_age_ms))
            return dataclasses.replace(market, endDate=gamma_end) if gamma_end else market
        return await self._clob_market(condition_id, max_age_ms)

    async def _clob_market(self, condition_id: str, max_age_ms: float) -> Market:
        hit = self._market_cache.get(condition_id)
        if hit and time.time() * 1000 - hit[0] < max_age_ms:
            return hit[1]
        m = await self._get_json(f"/markets/{quote(condition_id, safe='')}")
        if not isinstance(m, dict) or m.get("error"):
            raise RuntimeError(f"CLOB market {condition_id}: {str(m)[:200]}")

        def b(v: Any, d: bool) -> bool:
            if isinstance(v, bool):
                return v
            if isinstance(v, str):
                return v.lower() == "true"
            return d

        end = m.get("end_date_iso")
        market = Market(
            conditionId=m.get("condition_id") or condition_id,
            question=m.get("question") or "",
            closed=b(m.get("closed"), False),
            active=b(m.get("active"), True),
            acceptingOrders=None if m.get("accepting_orders") is None else b(m.get("accepting_orders"), True),
            endDate=end if isinstance(end, str) and end else None,
            version=m["version"] if isinstance(m.get("version"), str) and m["version"] else None,
            tokens=[
                Token(tokenId=str(t.get("token_id") or ""), outcome=str(t.get("outcome") or ""),
                      winner=t.get("winner") if isinstance(t.get("winner"), bool) else None,
                      price=t.get("price") if isinstance(t.get("price"), (int, float)) and not isinstance(t.get("price"), bool) else None)
                for t in (m.get("tokens") or [])
            ],
        )
        self._market_cache[condition_id] = (time.time() * 1000, market)
        return market

    async def orderbook(self, token_id: str) -> Book:
        """The CLOB returns asks DESCENDING and bids ASCENDING — the best price is LAST. Every caller reads
        levels[0] as the best, so normalise: asks ascending, bids descending."""
        _assert_canonical(token_id)
        ob = await self._get_json(f"/book?token_id={quote(token_id, safe='')}")
        if not isinstance(ob, dict) or not isinstance(ob.get("bids"), list) or not isinstance(ob.get("asks"), list):
            raise RuntimeError(f"malformed book for {token_id[:16]}…")
        tick = to_micro(ob["tick_size"]) if ob.get("tick_size") else None
        if tick:
            self._tick_sizes[token_id] = tick
        lv = lambda l: Level(to_micro(l["price"]), to_micro(l["size"]))  # noqa: E731
        return Book(
            tokenId=token_id,
            asks=sorted((lv(l) for l in ob["asks"]), key=lambda x: x.price),
            bids=sorted((lv(l) for l in ob["bids"]), key=lambda x: -x.price),
            tickSize=tick,
            minOrderSize=to_micro(ob["min_order_size"]) if ob.get("min_order_size") else None,
        )

    def _require_clob(self) -> Any:
        if self.clob is None:
            raise RuntimeError("trading client not connected (live mode needs a private key)")
        return self.clob

    @staticmethod
    def _failed(reason: str) -> OrderOutcome:
        return OrderOutcome(orderId="", status="failed", reason=reason)

    async def buy_fok(self, token_id: str, condition_id: str, limit: int, shares: int, v2: Optional[bool] = None) -> OrderOutcome:
        """BUY exactly `shares` at `limit` or better, or nothing (FOK). Share-denominated create_order + post_order,
        NOT a USDC-budget market order: that can overfill when the book improves between our read and the match.
        `v2`: a Polymarket V2 position (see market_protocol) — signed for ExchangeV3."""
        clob = self._require_clob()
        price = clamp_limit(limit, self._tick_sizes.get(token_id))
        size = round_buy_shares(shares, price)
        if size <= 0:
            return self._failed("size_zero_after_rounding")
        since = time.time() * 1000 - 30_000
        from py_clob_client_v2 import OrderArgs, OrderType

        try:
            signed = await asyncio.to_thread(clob.create_order, OrderArgs(**order_asset(token_id, v2), price=from_micro(price), size=from_micro(size), side="BUY"))
        except Exception as e:
            return self._failed(f"sign_error: {e}"[:300])  # nothing left this machine
        return await self._post(clob, signed, OrderType.FOK, "buy", condition_id, since, size, price, asked=shares)

    async def sell_fak(self, token_id: str, condition_id: str, limit: int, shares: int, v2: Optional[bool] = None) -> OrderOutcome:
        """SELL up to `shares`, taking whatever crosses at `limit` or better, cancelling the rest (FAK)."""
        clob = self._require_clob()
        price = clamp_limit(limit, self._tick_sizes.get(token_id))
        size = round_sell_shares(shares)
        if size <= 0:
            return self._failed("size_zero_after_rounding")
        since = time.time() * 1000 - 30_000
        from py_clob_client_v2 import MarketOrderArgs, OrderType

        try:
            args = MarketOrderArgs(**order_asset(token_id, v2), amount=from_micro(size), side="SELL", price=from_micro(price), order_type=OrderType.FAK)
            signed = await asyncio.to_thread(clob.create_market_order, args, None)
        except Exception as e:
            return self._failed(f"sign_error: {e}"[:300])
        return await self._post(clob, signed, OrderType.FAK, "sell", condition_id, since, size, price, asked=shares)

    async def _post(self, clob: Any, signed: Any, order_type: Any, side: str, condition_id: str, since: float, size: int, price: int,
                    asked: Optional[int] = None) -> OrderOutcome:
        """Once an order has left, only a definitive answer settles it (see classify_post). The outcome carries the size as
        signed when rounding (ours before signing, or the SDK's) made it smaller than `asked`."""
        sent = signed_shares(signed, side) or size
        out = await self._post_signed(clob, signed, order_type, side, condition_id, since, sent, price)
        return replace(out, sentShares=sent) if sent < (asked if asked is not None else size) else out

    async def _post_signed(self, clob: Any, signed: Any, order_type: Any, side: str, condition_id: str, since: float, size: int, price: int) -> OrderOutcome:
        try:
            resp = await asyncio.to_thread(clob.post_order, signed, order_type)
            http: Optional[int] = 200
        except Exception as e:
            http = getattr(e, "status_code", None)
            resp = getattr(e, "error_msg", None) if http is not None else None
            if http is None:
                return self._unknown(f"post_error: {e}")
        kind = classify_post(http, resp)
        if kind == "unknown":
            import json as _json
            return self._unknown(f"post_error: no usable answer (HTTP {http}): {_json.dumps(resp, default=str)[:200]}")
        return await self._settle(resp, kind, side, condition_id, since, size, price)

    @staticmethod
    def _unknown(reason: str) -> OrderOutcome:
        return OrderOutcome(orderId="", status="unknown", reason=reason[:300], recheck=True)

    async def _settle(self, resp: dict[str, Any], kind: str, side: str, condition_id: str, since: float, asked_shares: int, asked_price: int) -> OrderOutcome:
        """Turn an answer into what we actually got (see the Node gateway for the full story)."""
        order_id = resp.get("orderID") or resp.get("orderId") or ""
        err = str(resp.get("errorMsg") or resp.get("error") or "")
        if kind == "rejected":
            return self._failed(err[:300])
        if err and _ZERO_FILL.search(err):
            return OrderOutcome(orderId=order_id, status="none", reason=err[:200], recheck=True)
        if err:
            self.log.warn("order response carried an error with an order id; reading fills", {"orderId": order_id, "err": err[:200]})

        fill: Optional[TradeFill]
        try:
            fill = await self.fills_of(order_id, condition_id, since)
        except Exception:
            fill = None
        # the response's own amounts: what the match says, before the history shows it
        try:
            making = float(resp.get("makingAmount") or 0)
            taking = float(resp.get("takingAmount") or 0)
        except (TypeError, ValueError):
            making = taking = 0.0
        told = to_micro(taking if side == "buy" else making) if making > 0 and taking > 0 else 0
        if fill is not None and fill.shares == 0 and fill.failedShares > 0:
            # it matched, but settlement failed on chain: no shares moved. A FAILED can still turn CONFIRMED, so the
            # order stays open for the re-check instead of being booked from the response below.
            return OrderOutcome(orderId=order_id, status="none", reason="settlement_failed", recheck=True, sawFailed=True,
                                seenShares=max(told, fill.failedShares), toldShares=told, observedShares=fill.failedShares)
        first_seen = fill.shares + fill.failedShares if fill is not None else 0
        seen = max(told, first_seen)
        unconfirmed = True
        if fill is not None and fill.shares > 0:
            # a FAILED trade beside the others can still turn CONFIRMED, and a history showing less than the response said
            # may not show every trade yet: neither is settled — and with no figure in the response nothing says the history
            # shows every trade yet
            unconfirmed = told == 0 or fill.confirmed.shares < fill.shares or fill.failedShares > 0 or told > fill.shares + fill.failedShares + SHARE_SLACK
        else:
            # trade history can lag the match; take the response's own amounts (settlement still to be seen)
            if told > 0:
                fill = TradeFill(shares=told, usdc=to_micro(making if side == "buy" else taking), orderIds=[order_id])
            elif str(resp.get("status") or "").lower() == "matched":
                # matched, but no figure and no trade to read yet: how much is not known — the order stays open (a match was
                # seen, so an empty lookup never gives it up) and is booked from the history when it shows
                return OrderOutcome(orderId=order_id, status="none", reason="matched_amount_unknown", recheck=True, sawMatched=True)
        if fill is None or fill.shares == 0:
            return OrderOutcome(orderId=order_id, status="none", reason="no_fill_found", recheck=True)
        seen_fill = fill
        fill = bookable(fill, side, told)
        net = fill.shares - fill.feeShares if side == "buy" else fill.shares
        return OrderOutcome(orderId=order_id, status="filled", shares=fill.shares, usdc=fill.usdc, feeUsdc=fill.feeUsdc, netShares=net, unconfirmed=unconfirmed,
                            toldShares=seen if unconfirmed else 0, totalUnknown=unconfirmed and told == 0,
                            observedShares=first_seen if unconfirmed else 0,
                            confirmed=(fill.confirmed.shares, fill.confirmed.shares - fill.confirmed.feeShares, fill.confirmed.usdc)
                            if unconfirmed and fill.confirmed is not None and fill.confirmed.shares > 0 else None,
                            observed=(seen_fill.shares, seen_fill.usdc) if fill.shares != seen_fill.shares else None)

    async def fills_of(self, order_id: Optional[str], condition_id: str, since_ms: float, match: Optional[OrderMatch] = None) -> TradeFill:
        """Our fills for one order (see attribute_fills). The CLOB cannot filter trades by order id, so scope by
        market + time, all pages."""
        clob = self._require_clob()
        from py_clob_client_v2 import TradeParams

        trades = await asyncio.to_thread(clob.get_trades, TradeParams(market=condition_id, after=int(since_ms // 1000)), False)
        return attribute_fills(trades if isinstance(trades, list) else [], order_id, since_ms, match)

    @staticmethod
    async def _read(fn: Any, *args: Any) -> Any:
        """Call a py-clob-client-v2 read. It raises on an HTTP error where the TS client returns the error body; hand
        that body back so the caller's error check (and message) is the same as the Node bot's. A transport error
        (no response at all) propagates."""
        try:
            return await asyncio.to_thread(fn, *args)
        except Exception as e:
            if getattr(e, "status_code", None) is None:
                raise
            body = getattr(e, "error_msg", None)
            if isinstance(body, dict) and (body.get("error") or body.get("errorMsg")):
                return body
            return {"error": body if isinstance(body, str) and body else f"HTTP {e.status_code}"}

    async def token_balance(self, token_id: str, v2: Optional[bool] = None) -> int:
        """Outcome-token balance of the trading account (1e-6 shares). V2 positions are their own asset type."""
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams

        clob = self._require_clob()
        _assert_asset(token_id, v2)
        params = BalanceAllowanceParams(asset_type=CONDITIONAL_V2 if v2 else AssetType.CONDITIONAL, token_id=token_id)
        # The CLOB caches balances server-side: make it re-read the chain first. If that fails, the reading would be the
        # same possibly-stale cache — fail the read instead of letting it count as a fresh one.
        upd = await self._read(clob.update_balance_allowance, params)
        if isinstance(upd, dict) and (upd.get("error") or upd.get("errorMsg")):
            raise RuntimeError(f"balance refresh failed: {str(upd.get('errorMsg') or upd.get('error'))[:200]}")
        r = await self._read(clob.get_balance_allowance, params)
        if isinstance(r, dict) and (r.get("error") or r.get("errorMsg")):
            raise RuntimeError(str(r.get("errorMsg") or r.get("error")))
        return _to_micro_balance(r["balance"]) if isinstance(r, dict) and r.get("balance") else 0

    async def collateral(self) -> tuple[int, dict[str, int]]:
        """USDC balance plus the exchange approvals the CLOB sees for it (spender → allowance, 1e-6)."""
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams

        clob = self._require_clob()
        params = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        upd = await self._read(clob.update_balance_allowance, params)
        if isinstance(upd, dict) and (upd.get("error") or upd.get("errorMsg")):
            raise RuntimeError(f"balance refresh failed: {str(upd.get('errorMsg') or upd.get('error'))[:200]}")
        r = await self._read(clob.get_balance_allowance, params)
        if isinstance(r, dict) and (r.get("error") or r.get("errorMsg")):
            raise RuntimeError(str(r.get("errorMsg") or r.get("error")))

        def amount(v: Any) -> int:
            t = str(v if v is not None else "0")
            return to_micro(t) if "." in t else int(t or "0")

        r = r if isinstance(r, dict) else {}
        # anything but a mapping of spender → amount reads as "no approvals known" (check fails on that)
        raw = r.get("allowances")
        allowances = {k: amount(v) for k, v in raw.items()} if isinstance(raw, dict) else {}
        return amount(r.get("balance")), allowances

    async def collateral_balance(self) -> int:
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams

        r = await self._read(self._require_clob().get_balance_allowance, BalanceAllowanceParams(asset_type=AssetType.COLLATERAL))
        if isinstance(r, dict) and (r.get("error") or r.get("errorMsg")):
            raise RuntimeError(str(r.get("errorMsg") or r.get("error")))
        return _to_micro_balance(r["balance"]) if isinstance(r, dict) and r.get("balance") else 0

def signed_shares(signed: Any, side: str) -> Optional[int]:
    """The shares a signed order really carries (the SDK may round below what it was given): a SELL gives the shares
    (makerAmount), a BUY takes them (takerAmount), both in 1e-6. None when the signed object does not say."""
    o = getattr(signed, "order", None) or signed
    v = o.get("makerAmount" if side == "sell" else "takerAmount") if isinstance(o, dict) else getattr(o, "makerAmount" if side == "sell" else "takerAmount", None)
    if isinstance(v, int) and not isinstance(v, bool) and v > 0:
        return v
    if isinstance(v, str) and v.isdigit() and int(v) > 0:
        return int(v)
    return None


# amounts closer than this (0.01 share) are the same: the response's figures are decimals, the history's are rounded per trade
SHARE_SLACK = 10_000


def bookable(f: TradeFill, side: str, expected: int = 0) -> TradeFill:
    """What to book for a fill some of whose trades FAILED (and may still settle), or whose history does not show
    everything yet, erring on the safe side each way: a BUY books only what did not fail (no shares that may never arrive
    are sold), a SELL books every share that may have gone as gone (none of them is offered again while the first sale may
    still deliver them) — what the order response (or an earlier lookup) said matched included."""
    if side == "buy":
        return f
    shares = f.shares + f.failedShares
    usdc = f.usdc + f.failedUsdc
    if expected > shares + SHARE_SLACK:
        return replace(f, shares=expected, usdc=usdc * expected // shares if shares > 0 else usdc)
    return f if shares == f.shares else replace(f, shares=shares, usdc=usdc)


def _add(out: TradeFill, t: dict[str, Any]) -> None:
    """Count one trade; a FAILED one moved nothing and only goes into failedShares."""
    size = to_micro(t["size"])
    settlement = trade_settlement(t.get("status"))
    price = to_micro(t["price"])
    if settlement == "failed":
        out.failedShares += size
        out.failedUsdc += size * price // UNIT
        return
    # BUY taker fees are charged in shares: size × fee_rate_bps / 10000, converted at the fill price
    fee_shares = size * int(t.get("fee_rate_bps") or 0) // 10_000
    out.shares += size
    out.usdc += size * price // UNIT
    out.feeShares += fee_shares
    out.feeUsdc += fee_shares * price // UNIT
    if settlement == "confirmed":
        out.confirmed.shares += size
        out.confirmed.usdc += size * price // UNIT
        out.confirmed.feeShares += fee_shares


def attribute_fills(trades: list[dict[str, Any]], order_id: Optional[str], since_ms: float, match: Optional[OrderMatch] = None) -> TradeFill:
    """Our fills for one order, from our own trade history.

    Known order id: every trade whose taker_order_id is it. Unknown id (the post never answered): nothing is
    attributed. The unattributed taker orders in this token and side since the send time that are consistent with
    what we sent (no more shares than we asked for, every fill at our limit or better) are returned as `candidates`:
    a similar manual trade, or another target's order in the same token, is indistinguishable from ours by its shape,
    so only a human can say which one it was.
    """
    if order_id:
        out = TradeFill(confirmed=Settled())
        oid = order_id.lower()
        for t in trades:
            if str(t.get("taker_order_id") or "").lower() == oid:
                _add(out, t)
        if out.shares > 0:
            out.orderIds.append(oid)
        return out
    if match is None:
        return TradeFill(candidates=[])
    by_order: dict[str, list[dict[str, Any]]] = {}
    for t in trades:
        taker = str(t.get("taker_order_id") or "").lower()
        if not taker or match.is_booked(taker):
            continue
        if str(t.get("trader_side") or "").upper() != "TAKER":
            continue
        if str(t.get("asset_id")) != match.tokenId or str(t.get("side") or "").lower() != match.side:
            continue
        if trade_time_ms(t.get("match_time")) < since_ms:
            continue
        by_order.setdefault(taker, []).append(t)
    candidates: list[dict[str, Any]] = []
    for oid, ts in by_order.items():
        # every trade counts here, FAILED ones too: a FAILED can still turn CONFIRMED, and only a human can say whether
        # the order is ours — a candidate keeps the order (and its reservation) open for them
        shares = usdc = 0
        within = True
        for t in ts:
            px = to_micro(t["price"])
            if (px > match.limit) if match.side == "buy" else (px < match.limit):
                within = False
            size = to_micro(t["size"])
            shares += size
            usdc += size * px // UNIT
        if within and shares <= match.shares:
            candidates.append({"orderId": oid, "shares": shares, "usdc": usdc})
    return TradeFill(candidates=candidates)
