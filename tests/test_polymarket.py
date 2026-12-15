import json
from pathlib import Path

import httpx
import pytest
from py_clob_client_v2.exceptions import PolyApiException

from pmwallets_copytrade.config import PolymarketConfig
from pmwallets_copytrade.polymarket import (
    CONDITIONAL_V2, EXCHANGE_V3, MAX_ALLOWANCE, Market, OrderMatch, OrderOutcome, PolymarketGateway, Settled, approval_state, attribute_fills, classify_post,
    exchange_v3_approval, id_kind, market_protocol, order_asset, trade_settlement,
)
from pmwallets_copytrade.units import to_micro

CASES = json.loads((Path(__file__).resolve().parents[1] / "testdata" / "post-classification.json").read_text())["cases"]
POSITION_IDS = json.loads((Path(__file__).resolve().parents[1] / "testdata" / "position-ids.json").read_text())


class Silent:
    def info(self, *a, **k): ...
    def warn(self, *a, **k): ...
    def error(self, *a, **k): ...


class FakeClob:
    """py-clob-client-v2 as it really behaves: a 2xx is the returned dict; an HTTP error raises
    PolyApiException(response); no response at all raises a transport error."""

    def __init__(self, http, body):
        self.http, self.body = http, body

    def create_order(self, args):
        return object()

    def post_order(self, signed, order_type):
        if self.http is None:
            raise httpx.ConnectError("socket hang up")
        if 200 <= self.http < 300:
            return self.body
        content = b"" if self.body is None else (self.body.encode() if isinstance(self.body, str) else json.dumps(self.body).encode())
        raise PolyApiException(httpx.Response(self.http, content=content))

    def get_trades(self, params, only_first_page=False):
        return []


# what each classification must turn into at the gateway's output
OUTCOME = {"answer": {"filled", "none"}, "rejected": {"failed"}, "unknown": {"unknown"}}


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
async def test_post_classification_contract_through_the_gateway(case):
    gw = PolymarketGateway(PolymarketConfig(), Silent())
    gw.clob = FakeClob(case["http"], case["body"])
    r = await gw.buy_fok("1001", "CID", to_micro("0.5"), to_micro(10), False)
    assert r.status in OUTCOME[case["expect"]], (case["name"], r)


def test_classify_post_rule():
    for c in CASES:
        # the pair the gateway hands to classify_post: (status, parsed body) — a PolyApiException carries resp.json() or the text
        body = c["body"] if isinstance(c["body"], dict) else (c["body"] or "")
        assert classify_post(c["http"], body if c["http"] is not None else None) == c["expect"], c["name"]


# ── Polymarket V2 position ids (shared contract with the Node bot)
@pytest.mark.parametrize("case", POSITION_IDS["ids"], ids=[c["name"] for c in POSITION_IDS["ids"]])
def test_id_kind(case):
    assert id_kind(case["id"]) == case["kind"]


@pytest.mark.parametrize("case", POSITION_IDS["markets"], ids=[c["name"] for c in POSITION_IDS["markets"]])
def test_market_protocol(case):
    r = market_protocol(Market("C", "", False, True, version=case["version"]), case["id"])
    got = ("v2" if r["v2"] else "ctf") if r["ok"] else "skip"
    assert got == case["expect"]


def test_order_asset_is_position_id_for_v2_token_id_for_ctf_and_never_a_guess():
    v2, ctf = POSITION_IDS["ids"][0]["id"], POSITION_IDS["ids"][6]["id"]
    assert order_asset(v2, True) == {"position_id": v2}
    assert order_asset(ctf, False) == {"token_id": ctf}
    with pytest.raises(ValueError, match="not a V2 position"):
        order_asset(ctf, True)
    with pytest.raises(ValueError, match="not a CTF token"):
        order_asset(v2, False)
    combo = POSITION_IDS["ids"][4]["id"]
    for flag in (True, False, None):
        with pytest.raises(ValueError, match="combinatorial"):
            order_asset(combo, flag)
    # callers from before V2 pass no flag: CTF only
    assert order_asset(ctf) == {"token_id": ctf}
    with pytest.raises(ValueError, match="not a CTF token"):
        order_asset(v2)


V2 = "456322662693127080402085893806415780684933579476723864069977356327020658688"
CTF = "69515744437473089728151261939146426925489297565662421305942992110046228478629"


class RoutingClob:
    """records what the gateway hands py-clob-client-v2"""

    def __init__(self):
        self.created, self.market, self.balance = [], [], []

    def create_order(self, args):
        self.created.append(args)
        return object()

    def create_market_order(self, args, options=None):
        self.market.append(args)
        return object()

    def post_order(self, signed, order_type):
        return {"success": True, "orderID": "0xo", "status": "matched", "makingAmount": "5", "takingAmount": "10"}

    def get_trades(self, params, only_first_page=False):
        return []

    def update_balance_allowance(self, params):
        self.balance.append(params)
        return ""

    def get_balance_allowance(self, params):
        self.balance.append(params)
        return {"balance": "1000000"}


def routing_gw():
    g = PolymarketGateway(PolymarketConfig(clobUrl="http://x", signatureType=0), Silent())
    g.clob = RoutingClob()
    return g, g.clob


async def test_buy_routes_v2_to_position_id_and_ctf_to_token_id():
    g, clob = routing_gw()
    assert (await g.buy_fok(V2, "C", to_micro("0.5"), to_micro(10), True)).status == "filled"
    await g.buy_fok(CTF, "C", to_micro("0.5"), to_micro(10), False)
    assert (clob.created[0].position_id, clob.created[0].token_id) == (V2, None)
    assert (clob.created[1].position_id, clob.created[1].token_id) == (None, CTF)


async def test_sell_routes_the_same_on_the_fak_market_order():
    g, clob = routing_gw()
    await g.sell_fak(V2, "C", to_micro("0.5"), to_micro(10), True)
    await g.sell_fak(CTF, "C", to_micro("0.5"), to_micro(10), False)
    assert (clob.market[0].position_id, clob.market[0].token_id) == (V2, None)
    assert (clob.market[1].position_id, clob.market[1].token_id) == (None, CTF)


async def test_an_id_that_does_not_fit_the_protocol_fails_before_anything_is_signed():
    g, clob = routing_gw()
    r = await g.buy_fok(CTF, "C", to_micro("0.5"), to_micro(10), True)
    assert r.status == "failed" and r.reason.startswith("sign_error")
    assert clob.created == []


COMBO = "1628948707922995775031622509772078765406110626872621424817699628095377506304"


async def test_a_combo_is_never_signed_whatever_the_flag():
    g, clob = routing_gw()
    for flag in (True, False, None):
        b = await g.buy_fok(COMBO, "C", to_micro("0.5"), to_micro(10), flag)
        s = await g.sell_fak(COMBO, "C", to_micro("0.5"), to_micro(10), flag)
        for r in (b, s):
            assert r.status == "failed" and "combinatorial" in r.reason
    assert clob.created == [] and clob.market == []
    with pytest.raises(ValueError, match="combinatorial"):
        await g.token_balance(COMBO, True)
    assert clob.balance == []


async def test_an_id_not_in_canonical_form_never_reaches_the_sdk_or_a_lookup():
    """hex, zero-padded, whitespace, signed, too large: refused before anything is signed, read or fetched"""
    invalid = [c["id"] for c in POSITION_IDS["ids"] if c["kind"] == "invalid"]
    assert len(invalid) > 10
    fetched = []

    def handler(request):
        fetched.append(request.url)
        return httpx.Response(200, json={})

    g, clob = routing_gw()
    g._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    for tid in invalid:
        for flag in (True, False, None):
            for r in (await g.buy_fok(tid, "C", to_micro("0.5"), to_micro(10), flag), await g.sell_fak(tid, "C", to_micro("0.5"), to_micro(10), flag)):
                assert r.status == "failed" and "canonical" in r.reason, tid
            with pytest.raises(ValueError, match="canonical"):
                await g.token_balance(tid, flag)
            with pytest.raises(ValueError, match="canonical"):
                order_asset(tid, flag)
        with pytest.raises(ValueError, match="canonical"):
            await g.condition_id_for(tid)
        with pytest.raises(ValueError, match="canonical"):
            await g.orderbook(tid)
    assert clob.created == [] and clob.market == [] and clob.balance == []
    assert fetched == []


async def test_callers_from_before_v2_keep_the_ctf_path_and_cannot_reach_a_v2_position():
    g, clob = routing_gw()
    assert (await g.buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))).status == "filled"
    assert (await g.sell_fak(CTF, "C", to_micro("0.5"), to_micro(10))).status == "filled"
    assert await g.token_balance(CTF) == 1_000_000
    assert clob.created[0].token_id == CTF and clob.market[0].token_id == CTF
    assert [p.asset_type for p in clob.balance] == ["CONDITIONAL", "CONDITIONAL"]
    assert (await g.buy_fok(V2, "C", to_micro("0.5"), to_micro(10))).status == "failed"
    assert (await g.sell_fak(V2, "C", to_micro("0.5"), to_micro(10))).status == "failed"
    with pytest.raises(ValueError, match="not a CTF token"):
        await g.token_balance(V2)
    assert len(clob.created) + len(clob.market) + len(clob.balance) == 4


async def test_balance_asset_type_conditional_v2_for_v2_conditional_for_ctf():
    g, clob = routing_gw()
    assert await g.token_balance(V2, True) == 1_000_000
    await g.token_balance(CTF, False)
    assert CONDITIONAL_V2 == "CONDITIONAL-V2"
    assert [(p.asset_type, p.token_id) for p in clob.balance] == [("CONDITIONAL-V2", V2)] * 2 + [("CONDITIONAL", CTF)] * 2


async def test_reads_the_market_version_from_the_clob():
    def handler(request):
        return httpx.Response(200, json={"condition_id": "C", "question": "q", "tokens": [], "version": "v2"})

    g = PolymarketGateway(PolymarketConfig(clobUrl="http://clob", signatureType=0), Silent(), http=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    assert (await g.market("C", 0)).version == "v2"


def test_exchange_v3_approval_by_address_in_any_case():
    assert exchange_v3_approval({EXCHANGE_V3.lower(): MAX_ALLOWANCE}) == "approved"
    assert exchange_v3_approval({"0xA": 1, EXCHANGE_V3: 0}) == "zero"
    assert exchange_v3_approval({"0xA": 1}) == "missing"


def test_only_the_maximum_allowance_counts_as_approved():
    # from 2026-12-29 a smaller allowance rejects orders even when it covers them; this is what the CLOB reports for a
    # wallet approved the usual way
    assert str(MAX_ALLOWANCE) == "115792089237316195423570985008687907853269984665640564039457584007913129639935"
    assert approval_state(MAX_ALLOWANCE) == "approved"
    assert approval_state(MAX_ALLOWANCE - 1) == "partial"
    assert approval_state(to_micro(1_000_000)) == "partial"
    assert approval_state(0) == "zero"
    assert exchange_v3_approval({EXCHANGE_V3: to_micro(500)}) == "partial"


STATUS_CASES = json.loads((Path(__file__).resolve().parents[1] / "testdata" / "trade-status.json").read_text())["cases"]


@pytest.mark.parametrize("c", STATUS_CASES, ids=[json.dumps(c["status"]) for c in STATUS_CASES])
def test_trade_settlement_shared_contract(c):
    assert trade_settlement(c["status"]) == c["expect"]


def test_a_failed_trade_moved_nothing():
    f = attribute_fills([T(status="CONFIRMED"), T(size="5", status="MATCHED"), T(size="7", status="FAILED")], "0xa", 0)
    assert f.shares == to_micro(15)
    assert f.usdc == to_micro("7.5")
    assert f.confirmed == Settled(to_micro(10), to_micro(5), 0, 0)
    assert f.failedShares == to_micro(7)
    only = attribute_fills([T(status="FAILED")], "0xa", 0)
    assert only.shares == 0 and only.orderIds == []
    # an order whose id was lost: a FAILED trade that fits is still shown to the operator — it may yet turn CONFIRMED
    assert attribute_fills([T(status="FAILED")], None, SINCE, match()).candidates == [{"orderId": "0xa", "shares": to_micro(10), "usdc": to_micro(5)}]


def T(**o):
    t = {"taker_order_id": "0xa", "trader_side": "TAKER", "asset_id": "TOK", "side": "BUY", "size": "10", "price": "0.50",
         "fee_rate_bps": "0", "match_time": "1790000000"}
    t.update(o)
    return t


def match(shares=None, limit=None, booked=()):
    return OrderMatch("TOK", "buy", shares if shares is not None else to_micro(10), limit if limit is not None else to_micro("0.51"),
                      lambda i: i in booked)


SINCE = 1_790_000_000_000 - 1000


def test_known_id_every_trade_of_that_order():
    f = attribute_fills([T(), T(taker_order_id="0xb"), T(size="5")], "0xA", 0)
    assert f.shares == to_micro(15) and f.orderIds == ["0xa"]


def test_unknown_id_nothing_attributed_only_candidates():
    f = attribute_fills([T(), T(taker_order_id="0xz", asset_id="OTHER")], None, SINCE, match())
    assert f.shares == 0
    assert f.candidates == [{"orderId": "0xa", "shares": to_micro(10), "usdc": to_micro(5)}]


def test_not_even_a_candidate():
    for t in (T(size="11"), T(price="0.52"), T(trader_side="MAKER"), T(match_time="1789999000")):
        assert attribute_fills([t], None, SINCE, match()).candidates == []
    assert attribute_fills([T()], None, SINCE, match(booked=("0xa",))).candidates == []


class BalanceClob:
    def __init__(self, update, balance="0"):
        self.update, self.balance = update, balance

    def update_balance_allowance(self, params):
        if isinstance(self.update, Exception):
            raise self.update
        return self.update

    def get_balance_allowance(self, params):
        return {"balance": self.balance}


async def test_token_balance_failed_refresh_fails_the_read():
    def gw(update, balance="0"):
        g = PolymarketGateway(PolymarketConfig(clobUrl="http://x", signatureType=0), Silent())
        g.clob = BalanceClob(update, balance)
        return g

    with pytest.raises(RuntimeError, match="refresh failed"):
        await gw({"error": "internal"}).token_balance("1001", False)
    # py-clob-client-v2 raises on HTTP errors: read like the TS client's returned error body, same message
    with pytest.raises(RuntimeError, match="balance refresh failed: internal"):
        await gw(PolyApiException(httpx.Response(500, content=b'{"error":"internal"}'))).token_balance("1001", False)
    with pytest.raises(httpx.ConnectError, match="ECONNRESET"):
        await gw(httpx.ConnectError("ECONNRESET")).token_balance("1001", False)
    assert await gw("", "19000000").token_balance("1001", False) == 19_000_000



async def test_balance_http_error_reads_like_the_node_bot():
    class Clob:
        def get_balance_allowance(self, params):
            raise PolyApiException(httpx.Response(404, content=b'{"error":"no deposit wallet found for owner"}'))

    g = PolymarketGateway(PolymarketConfig(clobUrl="http://x", signatureType=3), Silent())
    g.clob = Clob()
    with pytest.raises(RuntimeError) as e:
        await g.collateral_balance()
    assert str(e.value) == "no deposit wallet found for owner"



async def test_collateral_approvals():
    """reads spender → amount, and treats a missing or malformed map as none known"""
    class Clob:
        def __init__(self, resp):
            self.resp = resp

        def update_balance_allowance(self, params):
            return ""

        def get_balance_allowance(self, params):
            return self.resp

    def gw(resp):
        g = PolymarketGateway(PolymarketConfig(clobUrl="http://x", signatureType=0), Silent())
        g.clob = Clob(resp)
        return g

    assert await gw({"balance": "5000000", "allowances": {"0xA": "0", "0xB": "1000"}}).collateral() == (5_000_000, {"0xA": 0, "0xB": 1000})
    assert (await gw({"balance": "5000000"}).collateral())[1] == {}
    assert (await gw({"balance": "5000000", "allowances": []}).collateral())[1] == {}
    assert (await gw({"balance": "5000000", "allowances": "x"}).collateral())[1] == {}



_CID = "0xe1648bc0c286911bcb5fc228972268d3ca413aa4a6b4a6b03b8c983ba706f957"
_CLOB = {"condition_id": _CID, "question": "Bitcoin Up or Down - 5m", "closed": False, "active": True, "accepting_orders": True,
         "end_date_iso": "2026-09-25T00:00:00Z", "tokens": []}


class _Venues:
    """a fake CLOB + Gamma; `gamma` can be swapped between calls"""
    def __init__(self, gamma):
        self.gamma, self.gamma_calls = gamma, 0

    def __call__(self, req: httpx.Request) -> httpx.Response:
        if req.url.host == "clob":
            return httpx.Response(200, json=_CLOB)
        self.gamma_calls += 1
        return self.gamma(req)


def _at(end):
    return lambda req: httpx.Response(200, json=[{"conditionId": _CID, "endDate": end}])


def _gw(venues):
    http = httpx.AsyncClient(transport=httpx.MockTransport(venues))
    return PolymarketGateway(PolymarketConfig(clobUrl="http://clob", signatureType=0), Silent(), http)


async def test_takes_the_end_time_from_gamma_the_clob_gives_short_markets_only_a_date():
    assert (await _gw(_Venues(_at("2026-09-25T03:45:00Z"))).market(_CID, 30_000, True)).endDate == "2026-09-25T03:45:00Z"


@pytest.mark.parametrize("gamma", [
    lambda req: httpx.Response(502, text="oops"),
    lambda req: httpx.Response(200, json=[]),
    lambda req: httpx.Response(200, json=[{"conditionId": "0xother", "endDate": "2026-09-25T03:45:00Z"}]),
    lambda req: httpx.Response(200, json=[{"conditionId": _CID, "endDate": "soon"}]),
], ids=["down", "unknown market", "another market", "no usable date"])
async def test_falls_back_to_the_clob_date_when_gamma_cannot_say(gamma):
    assert (await _gw(_Venues(gamma)).market(_CID, 30_000, True)).endDate == "2026-09-25T00:00:00Z"


async def test_asks_gamma_only_when_the_caller_needs_the_end_date():
    v = _Venues(_at("2026-09-25T03:45:00Z"))
    assert (await _gw(v).market(_CID, 0)).endDate == "2026-09-25T00:00:00Z"
    assert v.gamma_calls == 0


async def test_follows_an_end_date_that_moves():
    v = _Venues(_at("2026-09-25T03:45:00Z"))
    g = _gw(v)
    assert (await g.market(_CID, 30_000, True)).endDate == "2026-09-25T03:45:00Z"
    v.gamma = _at("2026-09-26T03:45:00Z")
    assert (await g.market(_CID, 0, True)).endDate == "2026-09-26T03:45:00Z"


async def test_remembers_that_gamma_failed_so_an_outage_costs_one_wait_per_market():
    v = _Venues(lambda req: httpx.Response(502, text="oops"))
    g = _gw(v)
    await g.market(_CID, 0, True)
    assert (await g.market(_CID, 0, True)).endDate == "2026-09-25T00:00:00Z"
    assert v.gamma_calls == 1


async def test_gives_up_on_a_slow_gamma_as_a_whole_not_per_phase(monkeypatch):
    import asyncio
    from pmwallets_copytrade import polymarket
    monkeypatch.setattr(polymarket, "GAMMA_TIMEOUT_S", 0.05)

    async def handler(req: httpx.Request) -> httpx.Response:
        if req.url.host == "clob":
            return httpx.Response(200, json=_CLOB)
        await asyncio.sleep(5)
        return _at("2026-09-25T03:45:00Z")(req)

    g = PolymarketGateway(PolymarketConfig(clobUrl="http://clob", signatureType=0), Silent(),
                          httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    m = await asyncio.wait_for(g.market(_CID, 0, True), 1.0)
    assert m.endDate == "2026-09-25T00:00:00Z"


# ── reading what an order did (settle)
def settle_gw(trades, post=None):
    g, clob = routing_gw()

    async def fee_free(path):
        return {"c": path.split("/")[-1]}  # this market, fee-free
    g._get_json = fee_free
    clob.get_trades = lambda params, only_first_page=False: trades
    if post is not None:
        clob.post_order = lambda signed, order_type: post
    return g


def _tr(**o):
    return T(**{"taker_order_id": "0xo", "size": "10", "price": "0.5", **o})


async def test_settle_booked_at_the_match_and_unconfirmed_until_every_trade_is_confirmed():
    m = await settle_gw([_tr(status="MATCHED")]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (m.status, m.shares, m.unconfirmed) == ("filled", to_micro(10), True)
    c = await settle_gw([_tr(status="CONFIRMED")]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (c.status, c.unconfirmed) == ("filled", False)


async def test_settle_confirmed_beside_failed_is_not_settled():
    r = await settle_gw([_tr(size="4", status="CONFIRMED"), _tr(size="6", status="FAILED")]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.shares, r.unconfirmed) == ("filled", to_micro(4), True)
    assert (r.observedShares, r.confirmed) == (to_micro(10), (to_micro(4), to_micro(4), to_micro(2), 0))


async def test_settle_history_showing_less_than_the_response_is_not_settled():
    r = await settle_gw([_tr(size="4", status="CONFIRMED")]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.shares, r.unconfirmed, r.toldShares) == ("filled", to_micro(4), True, to_micro(10))
    a = await settle_gw([_tr(status="CONFIRMED")]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert a.unconfirmed is False


async def test_settle_failed_beside_others_buy_books_what_did_not_fail_sell_books_them_as_gone():
    trades = [_tr(size="6", status="CONFIRMED"), _tr(size="4", status="FAILED")]
    b = await settle_gw(trades).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (b.status, b.shares, b.unconfirmed) == ("filled", to_micro(6), True)
    s = await settle_gw([{**t, "side": "SELL"} for t in trades]).sell_fak(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (s.status, s.shares, s.usdc, s.unconfirmed, s.observed) == ("filled", to_micro(10), to_micro(5), True, (to_micro(6), to_micro(3)))


async def test_settle_sell_history_short_of_the_response_books_what_it_said():
    post = {"success": True, "orderID": "0xo", "status": "matched", "makingAmount": "10", "takingAmount": "5"}
    s = await settle_gw([_tr(size="4", status="CONFIRMED", side="SELL")], post).sell_fak(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (s.status, s.shares, s.usdc, s.unconfirmed, s.toldShares) == ("filled", to_micro(10), to_micro(5), True, to_micro(10))


async def test_settle_no_figures_total_unknown_and_first_failed_count_as_seen():
    post = {"success": True, "orderID": "0xo", "status": "matched"}
    r = await settle_gw([_tr(size="4", status="CONFIRMED"), _tr(size="6", status="FAILED")], post).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.shares, r.unconfirmed, r.toldShares, r.totalUnknown) == ("filled", to_micro(4), True, to_micro(10), True)
    a = await settle_gw([_tr(status="CONFIRMED")], post).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (a.unconfirmed, a.totalUnknown) == (True, True)


async def test_settle_matched_without_figures_or_history_is_not_booked():
    r = await settle_gw([], {"success": True, "orderID": "0xo", "status": "matched"}).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.shares, r.reason, r.recheck, r.sawMatched, r.seenShares) == ("none", 0, "matched_amount_unknown", True, True, 0)


async def test_settle_filled_unsettled_without_order_id():
    r = await settle_gw([], {"success": True, "status": "matched", "makingAmount": "5", "takingAmount": "10"}).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.orderId, r.unconfirmed) == ("filled", "", True)


def test_taker_fee_matches_what_polymarket_charged():
    from pmwallets_copytrade.polymarket import FeeRate, taker_fee
    assert abs(taker_fee(to_micro("5.697"), to_micro("0.33"), FeeRate(0.05)) / 1e6 - 0.06298) < 5e-6  # 2026-12-15 on-chain sample
    assert taker_fee(to_micro(100), to_micro("0.5"), FeeRate(0.05)) == to_micro("1.25")  # the docs' example
    assert taker_fee(to_micro(100), to_micro("0.5"), None) == 0  # fee-free market
    assert abs(taker_fee(to_micro(100), to_micro("0.5"), FeeRate(0.05, 2)) / 1e6 - 0.3125) < 1e-6


async def test_fee_unreadable_is_said_not_guessed_and_read_again():
    g, clob = routing_gw()
    calls = {"n": 0}

    async def boom(path):
        calls["n"] += 1
        raise RuntimeError("HTTP 502")
    g._get_json = boom
    clob.get_trades = lambda params, only_first_page=False: [T(taker_order_id="0xo", size="100", price="0.5", status="CONFIRMED")]
    f = await g.fills_of("0xo", "C", 0)
    assert (f.shares, f.feeUsdc, f.feeUnknown) == (to_micro(100), 0, True)
    assert (await g.fills_of("0xo", "C", 0)).feeUnknown and calls["n"] == 1  # (failed under a minute ago: not waited on again)
    assert (await g.fills_of("0xo", "C2", 0)).feeUnknown and calls["n"] == 1  # (nor for another market: the service did not answer)
    g._fee_failed_at.clear()  # (a minute on)
    await g.fills_of("0xo", "C", 0)
    assert calls["n"] == 2
    g._fee_failed_at.clear()

    async def back(path):
        return {"c": "C", "fd": {"r": 0.01, "e": 1}}  # back: the real rate
    g._get_json = back
    assert (await g.fills_of("0xo", "C", 0)).feeUsdc == to_micro("0.25")


async def test_fee_read_only_when_there_is_something_to_charge():
    g, clob = routing_gw()

    async def boom(path):
        raise RuntimeError("HTTP 502")
    g._get_json = boom
    clob.get_trades = lambda params, only_first_page=False: [T(taker_order_id="0xo", size="10", price="0.5", status="FAILED")]
    f = await g.fills_of("0xo", "C", 0)
    assert (f.shares, f.failedShares) == (0, to_micro(10))


def test_fee_bound_rounds_up_so_split_trades_never_add_up_to_more():
    from pmwallets_copytrade.polymarket import FeeRate, taker_fee, taker_fee_bound
    for fee in [FeeRate(0.05, 1.0), FeeRate(0.05, 2.0), FeeRate(0.0313, 1.0), FeeRate(0.0100004, 0.0), FeeRate(0.0123454, 0.0), FeeRate(0.05, 0.0)]:
        piece = to_micro("0.03")
        total = sum(taker_fee(piece, to_micro("0.5"), fee) for _ in range(100))
        assert total <= taker_fee_bound(piece * 100, to_micro("0.5"), fee)


def test_a_size_within_a_budget_stays_within_it_at_any_rate_precision():
    from pmwallets_copytrade.polymarket import FeeRate, shares_within, taker_fee
    for budget, limit, fee in [(to_micro(2000), to_micro("0.01"), FeeRate(0.0100004, 0.0)), (to_micro("51234.5"), to_micro("0.5"), FeeRate(0.0123454, 0.0)),
                               (to_micro(1049), to_micro("0.001"), FeeRate(0.05, 1.0))]:
        n = shares_within(budget, limit, fee)
        assert n > 0
        assert n * limit // 1_000_000 + taker_fee(n, limit, fee) <= budget


def test_the_bounds_a_price_puts_on_a_fee_hold_for_any_mix_of_trades():
    import random
    from pmwallets_copytrade.polymarket import FeeRate, taker_fee, taker_fee_at, taker_fee_bound, taker_fee_least_for_price, taker_fee_most_for_price
    rnd = random.Random(12345)
    for _ in range(3000):
        fee = FeeRate(rnd.choice([0.05, 0.02, 0.0123454, 0.0100004, 0.03]), 1.0)
        limit = rnd.randrange(10_000, 990_000)
        n = c = f = 0
        for _k in range(rnd.randrange(1, 5)):
            p = rnd.randrange(1_000, limit)
            size = rnd.randrange(0, 5_000) * 10_000 + 10_000
            n += size
            c += size * p // 1_000_000
            f += taker_fee(size, p, fee)
        assert f <= taker_fee_most_for_price(n, c, fee) + 10  # (trade fees and the price are floored to 1e-6 each)
        assert f + 10 >= taker_fee_least_for_price(c, limit, fee)
        assert f <= taker_fee_bound(n, limit, fee) + 10
        assert c + f <= n * limit // 1_000_000 + taker_fee_at(n, limit, fee) + 10


async def test_missing_fee_exponent_is_zero_as_in_polymarkets_own_client():
    from pmwallets_copytrade.polymarket import FeeRate, taker_fee
    for fd, want in [({"r": 0.05}, FeeRate(0.05, 0.0)), ({"r": 0.05, "e": 0}, FeeRate(0.05, 0.0)), ({"r": "0.05", "e": "1"}, FeeRate(0.05, 1.0))]:
        g, _ = routing_gw()

        async def answer(path, fd=fd):
            return {"c": "C", "fd": fd}
        g._get_json = answer
        assert await g.fee_rate("C") == want
    assert taker_fee(to_micro(100), to_micro("0.5"), FeeRate(0.05, 0.0)) == to_micro(5)  # shares × r


async def test_fee_answer_not_a_market_or_unreadable_rate_is_not_fee_free():
    g, _ = routing_gw()
    bad_fds = [{"r": "x"}, {"r": 0.05, "e": -1}, {"r": None, "e": 1}, {"r": ""}, {"r": True}, {"r": []}, {"r": 0.05, "e": None}, None, "x"]
    for bad in ["<html>maintenance</html>", [], {}, {"c": "OTHER"}] + [{"c": "C", "fd": fd} for fd in bad_fds]:
        g._fee_rates.clear()

        async def answer(path, bad=bad):
            return bad
        g._get_json = answer
        with pytest.raises(RuntimeError):
            await g.fee_rate("C")

    async def market(path):
        return {"c": "C2", "t": []}  # this market, without fd: fee-free
    g._get_json = market
    assert await g.fee_rate("C2") is None


def test_our_taker_trades_carry_the_fee_legacy_share_fee_kept():
    from pmwallets_copytrade.polymarket import FeeRate
    f = attribute_fills([T(size="100", price="0.5")], "0xa", 0, None, FeeRate(0.05))
    assert (f.shares, f.usdc, f.feeUsdc, f.feeShares) == (to_micro(100), to_micro(50), to_micro("1.25"), 0)
    legacy = attribute_fills([T(size="100", price="0.5", fee_rate_bps="200")], "0xa", 0, None, FeeRate(0.05))
    assert (legacy.feeShares, legacy.feeUsdc) == (to_micro(2), to_micro(1))


def test_signed_shares():
    from pmwallets_copytrade.polymarket import signed_shares

    class O:
        makerAmount = "18990000"
        takerAmount = "9300000"

    class Nested:
        order = {"makerAmount": "5000000", "takerAmount": "10000000"}
    assert signed_shares(O(), "sell") == 18_990_000
    assert signed_shares(Nested(), "buy") == 10_000_000
    for bad in ({}, None, {"makerAmount": "1.5"}, {"makerAmount": "0"}):
        assert signed_shares(bad, "sell") is None


async def test_settle_fee_unreadable_is_not_settled():
    g = settle_gw([_tr(status="CONFIRMED")])

    async def boom(path):
        raise RuntimeError("HTTP 502")
    g._get_json = boom
    r = await g.buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.unconfirmed, r.feeUsdc, r.feeUnknown, r.sharesSettled) == ("filled", True, 0, True, True)


async def test_settle_from_the_response_alone_is_unconfirmed():
    r = await settle_gw([]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.shares, r.unconfirmed, r.feeUnknown) == ("filled", to_micro(10), True, True)


async def test_settle_every_trade_failed_books_nothing_not_even_from_the_response():
    r = await settle_gw([_tr(status="FAILED")]).buy_fok(CTF, "C", to_micro("0.5"), to_micro(10))
    assert (r.status, r.shares, r.reason, r.recheck, r.sawFailed) == ("none", 0, "settlement_failed", True, True)


def test_order_outcome_keeps_its_positional_order_for_gateways_written_before():
    # (1.1.1's fields come last: a gateway that builds it positionally still means what it meant)
    r = OrderOutcome("o", "none", 0, 0, 0, 0, "killed", True, False, 0, 0, None, False, True, 10_000_000)
    assert (r.sawFailed, r.seenShares, r.feeUnknown, r.sharesSettled) == (True, 10_000_000, False, False)
