import asyncio
import dataclasses
import hashlib
import json
import os
import tempfile
import threading
from datetime import datetime, timezone

import httpx
import pytest

from pmwallets_copytrade import agent as agent_mod
from pmwallets_copytrade import agent_cli as agent_cli_mod
from pmwallets_copytrade.agent import (
    OrderKeys, OrderRequest, describe_market, micro_toward, mkdir_durable, js_json, js_str, on_tick, place_order, positions, trades, validate_order, walk_book,
)
from pmwallets_copytrade.agent_cli import agent_tools, flag_value, js_number, reject_unknown_flags
from pmwallets_copytrade.config import build_config
from pmwallets_copytrade.polymarket import Book, Level, Market, OrderOutcome, Token
from pmwallets_copytrade.secrets import add_secret
from pmwallets_copytrade.units import to_micro

TOKEN = "1001"
V2_TOKEN = str((1 << 248) | (5 << 120) | (2 << 104) | 1)  # binary module, arity 2


class FakeEx:
    async def fee_rate(self, condition_id):
        return None  # fee-free unless a test says otherwise

    def __init__(self):
        self.can_trade = True
        self.market_ = Market(conditionId="CID", question="Will it?", closed=False, active=True, acceptingOrders=True, version="v1",
                              tokens=[Token(tokenId=TOKEN, outcome="Yes"), Token(tokenId=V2_TOKEN, outcome="No")])
        self.book = Book(tokenId=TOKEN, asks=[Level(to_micro("0.40"), to_micro("30")), Level(to_micro("0.45"), to_micro("1000"))],
                         bids=[Level(to_micro("0.38"), to_micro("50")), Level(to_micro("0.30"), to_micro("1000"))],
                         tickSize=to_micro("0.01"), minOrderSize=to_micro("5"))
        self.balance = to_micro("120")
        self.sent = []

        async def result(side, shares, limit):
            return OrderOutcome(orderId="o1", status="filled", shares=shares, usdc=shares * limit // 1_000_000, feeUsdc=0, netShares=shares)

        self.result = result

    async def condition_id_for(self, token_id):
        return "CID"

    async def market(self, condition_id, max_age_ms=30_000, with_end_date=False):
        return self.market_

    async def orderbook(self, token_id):
        return self.book

    async def buy_fok(self, token_id, condition_id, limit, shares, v2=None):
        self.sent.append({"side": "buy", "limit": limit, "shares": shares, "v2": v2})
        return await self.result("buy", shares, limit)

    async def sell_fak(self, token_id, condition_id, limit, shares, v2=None):
        self.sent.append({"side": "sell", "limit": limit, "shares": shares, "v2": v2})
        return await self.result("sell", shares, limit)

    async def token_balance(self, token_id, v2=None):
        return self.balance


def cfg_of(mode):
    return build_config({"mode": mode, "dataDir": tempfile.mkdtemp(prefix="pmw-agent-"), "pmwallets": {"apiKey": "pmw_abc_def"},
                         "polymarket": {"privateKey": "0x" + "1" * 64, "signatureType": "0"}})


def keys_of(cfg):
    return OrderKeys(cfg.dataDir, cfg.mode)


def buy(**o):
    return OrderRequest(**{"side": "buy", "token_id": TOKEN, "usdc": 10, **o})


def sell(**o):
    return OrderRequest(**{"side": "sell", "token_id": TOKEN, **o})


def matches(actual, expected):
    """toMatchObject: every key of `expected` is in `actual` with that value (recursively for dicts)"""
    for k, v in expected.items():
        assert k in actual, k
        if isinstance(v, dict):
            matches(actual[k], v)
        else:
            assert actual[k] == v, (k, actual[k], v)


def test_validate_order_takes_exactly_one_size_per_side_and_prices_strictly_between_0_and_1():
    validate_order(buy())
    cases = [
        (buy(shares=5), "exactly one"),
        (OrderRequest(side="buy", token_id=TOKEN), "exactly one"),
        (buy(usdc=0), "above 0"),
        (buy(usdc=float("nan")), "above 0"),
        (buy(max_price=1), "between 0 and 1"),
        (buy(min_price=0.5), "minPrice is for SELL"),
        (sell(shares=1, all=True), "exactly one"),
        (sell(all=True, usdc=3), "shares"),
        (buy(token_id="0x12"), "decimal"),
        (buy(token_id=str((3 << 248) | 1)), "combinatorial"),
        (buy(key=""), "key"),
    ]
    for req, msg in cases:
        with pytest.raises(ValueError, match=msg):
            validate_order(req)
    # a key's length is counted as JavaScript counts it (UTF-16 code units): 150 emoji are 300, 151 are too many
    validate_order(buy(key="😀" * 150))
    with pytest.raises(ValueError, match="key"):
        validate_order(buy(key="😀" * 151))
    with pytest.raises(ValueError, match="key"):
        validate_order(buy(key="﻿ 　"))


async def test_a_large_buy_at_a_tiny_price_never_costs_more_than_usdc_with_its_fee():
    from pmwallets_copytrade.polymarket import FeeRate
    cfg = cfg_of("live")
    ex = FakeEx()

    async def known(cid):
        return FeeRate(0.05, 1.0)
    ex.fee_rate = known
    ex.book = Book(tokenId=TOKEN, asks=[Level(to_micro("0.001"), to_micro("10000000"))], bids=ex.book.bids, tickSize=to_micro("0.001"), minOrderSize=0)
    r = await place_order(cfg, ex, buy(usdc=1049), keys_of(cfg))
    s = ex.sent[0]
    assert r["maxCost"] <= 1049
    assert s["shares"] > to_micro(990_000)
    fee = (s["shares"] * 50_000 // 1_000_000) * 1_000 // 1_000_000 * 999_000 // 1_000_000
    assert s["shares"] * s["limit"] // 1_000_000 + fee <= to_micro(1049)


async def test_dry_run_with_unreadable_fee_rate_says_fee_estimated():
    cfg = cfg_of("dry-run")
    ex = FakeEx()

    async def boom(cid):
        raise RuntimeError("HTTP 502")
    ex.fee_rate = boom
    r = await place_order(cfg, ex, buy(usdc=10), keys_of(cfg))
    assert r["status"] == "dry_run" and r.get("feeEstimated") is True


async def test_a_live_sell_is_sent_without_waiting_for_a_fee_lookup():
    cfg = cfg_of("live")
    ex = FakeEx()
    asked = {"n": 0}

    async def rate(cid):
        asked["n"] += 1
        return None
    ex.fee_rate = rate
    await place_order(cfg, ex, OrderRequest(side="sell", token_id=TOKEN, shares=5), keys_of(cfg))
    assert asked["n"] == 0


async def test_a_fee_that_could_not_be_read_is_said_unknown_not_zero():
    cfg = cfg_of("live")
    ex = FakeEx()

    async def result(side, shares, limit):
        return OrderOutcome("o1", "filled", shares, shares * limit // 1_000_000, 0, shares, unconfirmed=True, feeUnknown=True)
    ex.result = result
    r = await place_order(cfg, ex, buy(usdc=10), keys_of(cfg))
    assert r["status"] == "filled" and r.get("feeUnknown") is True and "fee" not in r and r.get("settlement") == "pending"
    ex2 = FakeEx()

    async def settled(side, shares, limit):
        return OrderOutcome("o2", "filled", shares, shares * limit // 1_000_000, 0, shares, unconfirmed=True, feeUnknown=True, sharesSettled=True)
    ex2.result = settled
    r2 = await place_order(cfg, ex2, buy(usdc=10), keys_of(cfg))
    assert r2.get("feeUnknown") is True and "settlement" not in r2  # every share settled, only the fee unread: not pending


def test_walk_book_charges_the_fee_level_by_level():
    from pmwallets_copytrade.polymarket import FeeRate
    asks = [Level(to_micro("0.2"), to_micro("10")), Level(to_micro("0.8"), to_micro("10"))]
    assert walk_book(asks, "buy", to_micro("0.8"), to_micro("20"), FeeRate(0.05, 1.0)) == {"shares": to_micro("20"), "usdc": to_micro("10"), "fee": to_micro("0.16")}


async def test_a_buy_usdc_ceiling_holds_its_taker_fee_too():
    from pmwallets_copytrade.polymarket import FeeRate
    cfg = cfg_of("live")

    async def known(cid):
        return FeeRate(0.05, 1.0)

    async def unreadable(cid):
        raise RuntimeError("HTTP 502")
    for rate, label in [(known, "known"), (unreadable, "unreadable")]:
        ex = FakeEx()
        ex.fee_rate = rate
        r = await place_order(cfg, ex, buy(usdc=10), keys_of(cfg))
        s = ex.sent[0]
        fee = (s["shares"] * 50_000 // 1_000_000) * 400_000 // 1_000_000 * 600_000 // 1_000_000 if label == "known" else s["shares"] * 50_000 // 1_000_000
        assert s["shares"] * s["limit"] // 1_000_000 + fee <= to_micro("10")
        assert s["shares"] < to_micro(25)
        assert r["maxCost"] <= 10


async def test_a_buy_never_costs_more_than_usdc_sized_at_the_limit_sent_once_as_fill_or_kill():
    cfg = cfg_of("live")
    ex = FakeEx()
    r = await place_order(cfg, ex, buy(usdc=10), keys_of(cfg))
    assert len(ex.sent) == 1
    s = ex.sent[0]
    assert s["limit"] == to_micro("0.40")
    assert s["shares"] * s["limit"] // 1_000_000 <= to_micro("10")
    assert s["v2"] is False
    matches(r, {"status": "filled", "side": "buy", "limitPrice": 0.4, "sharesAsked": 25, "maxCost": 10, "shares": 25, "usdc": 10,
                "market": {"question": "Will it?", "outcome": "Yes"}})

    # with a maxPrice above the ask, the limit is the maxPrice and the size shrinks so the ceiling still holds
    ex2 = FakeEx()
    await place_order(cfg, ex2, buy(usdc=10, max_price=0.5), keys_of(cfg))
    assert ex2.sent[0]["limit"] == to_micro("0.5")
    assert ex2.sent[0]["shares"] * ex2.sent[0]["limit"] // 1_000_000 <= to_micro("10")


async def test_the_result_has_the_node_bots_keys_in_its_order():
    cfg = cfg_of("live")
    r = await place_order(cfg, FakeEx(), buy(key="order-keys"), keys_of(cfg))
    assert list(r) == ["mode", "side", "tokenId", "market", "key", "limitPrice", "sharesAsked", "maxCost", "status", "orderId",
                       "shares", "usdc", "fee", "avgPrice"]
    assert js_json(r) == ('{"mode":"live","side":"buy","tokenId":"1001","market":{"conditionId":"CID","question":"Will it?","outcome":"Yes"},'
                          '"key":"order-keys","limitPrice":0.4,"sharesAsked":25,"maxCost":10,"status":"filled","orderId":"o1",'
                          '"shares":25,"usdc":10,"fee":0,"avgPrice":0.4}')


async def test_signs_a_v2_position_for_exchange_v3():
    cfg = cfg_of("live")
    ex = FakeEx()
    ex.market_ = dataclasses.replace(ex.market_, version="v2")
    await place_order(cfg, ex, buy(token_id=V2_TOKEN), keys_of(cfg))
    assert ex.sent[0]["v2"] is True


async def test_does_not_send_when_the_price_is_outside_the_limit_and_does_not_use_up_the_key():
    cfg = cfg_of("live")
    ex = FakeEx()
    r = await place_order(cfg, ex, buy(max_price=0.35, key="k1"), keys_of(cfg))
    assert r["status"] == "skipped"
    assert "above maxPrice" in r["reason"]
    assert r["reason"] == "best ask 0.4 is above maxPrice 0.35"
    assert len(ex.sent) == 0
    again = await place_order(cfg, ex, buy(max_price=0.41, key="k1"), keys_of(cfg))
    assert again["status"] == "filled"
    assert len(ex.sent) == 1


async def test_the_same_key_never_sends_a_second_order_sequentially_or_at_the_same_time():
    cfg = cfg_of("live")
    ex = FakeEx()
    first = await place_order(cfg, ex, buy(key="fill-1"), keys_of(cfg))
    second = await place_order(cfg, ex, buy(key="fill-1", usdc=50), keys_of(cfg))
    assert len(ex.sent) == 1
    assert second == {**first, "duplicate": True}

    ex2 = FakeEx()
    gate = asyncio.Event()

    async def gated(side, shares, limit):
        await gate.wait()
        return OrderOutcome(orderId="o2", status="filled", shares=shares, usdc=shares * limit // 1_000_000, feeUsdc=0, netShares=shares)

    ex2.result = gated
    both = asyncio.ensure_future(asyncio.gather(place_order(cfg, ex2, buy(key="fill-2"), keys_of(cfg)),
                                                place_order(cfg, ex2, buy(key="fill-2"), keys_of(cfg))))
    await asyncio.sleep(0.02)
    gate.set()
    a, b = await both
    assert len(ex2.sent) == 1
    assert len([x for x in (a.get("duplicate"), b.get("duplicate")) if x]) == 1
    # the call that lost the race saw the key mid-send: it says so, and sends nothing
    assert next(x for x in (a, b) if x.get("duplicate"))["status"] == "unknown"


def test_one_key_is_claimed_once_across_threads():
    keys = OrderKeys(tempfile.mkdtemp(prefix="pmw-agent-"), "live")
    start = threading.Barrier(16)
    won = []

    def go():
        start.wait()
        won.append(keys.claim("fill-threads"))

    threads = [threading.Thread(target=go) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert won.count(True) == 1
    matches(keys.get("fill-threads"), {"status": "sending", "key": "fill-threads"})


async def test_an_order_seen_matched_is_never_to_be_resent_with_a_new_key():
    cfg = cfg_of("live")
    ex = FakeEx()
    for seen in ({"sawFailed": True}, {"sawMatched": True}):
        async def matched(*_, seen=seen):
            return OrderOutcome(orderId="0xo", status="none", reason="settlement_failed", recheck=True, **seen)
        ex.result = matched
        r = await place_order(cfg, ex, buy(), keys_of(cfg))
        matches(r, {"status": "none", "settlement": "pending", "verify": True})
        assert "do not send it again with a new key" in r["note"]


async def test_an_unconfirmed_result_asks_the_caller_to_verify_a_crash_mid_send_is_never_resent():
    cfg = cfg_of("live")
    ex = FakeEx()

    async def unknown(*_):
        return OrderOutcome(orderId="", status="unknown", shares=0, usdc=0, feeUsdc=0, netShares=0, reason="post_error: socket hang up", recheck=True)

    ex.result = unknown
    r = await place_order(cfg, ex, buy(key="k"), keys_of(cfg))
    matches(r, {"status": "unknown", "verify": True})
    assert "check `trades`" in r["note"]
    retry = await place_order(cfg, ex, buy(key="k"), keys_of(cfg))
    matches(retry, {"status": "unknown", "duplicate": True})
    assert len(ex.sent) == 1

    # a key file left at "sending" (the process died before recording) reads as unknown, never as free
    keys = keys_of(cfg)
    keys.dir.mkdir(parents=True, exist_ok=True)
    (keys.dir / f"{hashlib.sha256(b'crashed').hexdigest()[:32]}.json").write_text(
        json.dumps({"status": "sending", "key": "crashed", "claimedAt": "2026-10-14T00:00:00Z"}))
    after = await place_order(cfg, ex, buy(key="crashed"), keys)
    matches(after, {"status": "unknown", "duplicate": True, "verify": True})
    assert len(ex.sent) == 1


async def test_a_key_file_created_but_not_yet_written_reads_as_taken_never_as_an_error_or_as_free():
    cfg = cfg_of("live")
    ex = FakeEx()
    keys = keys_of(cfg)
    keys.dir.mkdir(parents=True, exist_ok=True)
    for k, body in (("empty", b""), ("half", b'{"status":"sen'), ("odd", b"42"), ("list", b'["sending"]'), ("nan", b'{"status":NaN}'), ("bytes", b"\xff\xfe")):
        (keys.dir / f"{hashlib.sha256(k.encode()).hexdigest()[:32]}.json").write_bytes(body)
        matches(await place_order(cfg, ex, buy(key=k), keys), {"status": "unknown", "duplicate": True, "verify": True})
    assert len(ex.sent) == 0


async def test_a_credential_echoed_in_an_exchange_error_never_reaches_the_key_journal():
    cfg = cfg_of("live")
    ex = FakeEx()
    secret = "journal-secret-0123456789"
    add_secret(secret)

    async def rejected(*_):
        return OrderOutcome(orderId="", status="failed", shares=0, usdc=0, feeUsdc=0, netShares=0, reason=f"rejected: bad key {secret}")

    ex.result = rejected
    await place_order(cfg, ex, buy(key="j1"), keys_of(cfg))
    text = (keys_of(cfg).dir / f"{hashlib.sha256(b'j1').hexdigest()[:32]}.json").read_text("utf8")
    assert secret not in text
    assert "<redacted>" in text


async def test_an_exception_while_sending_is_recorded_as_unknown_not_left_claimed():
    cfg = cfg_of("live")
    ex = FakeEx()

    async def boom(*_):
        raise RuntimeError("boom")

    ex.result = boom
    r = await place_order(cfg, ex, buy(key="x"), keys_of(cfg))
    matches(r, {"status": "unknown", "verify": True})
    assert "boom" in r["reason"]
    matches(keys_of(cfg).get("x"), {"status": "unknown"})


async def test_a_sell_is_capped_at_what_the_account_holds_and_respects_min_price():
    cfg = cfg_of("live")
    ex = FakeEx()
    await place_order(cfg, ex, sell(shares=500), keys_of(cfg))
    matches(ex.sent[0], {"side": "sell", "shares": to_micro("120"), "limit": to_micro("0.38")})
    await place_order(cfg, ex, sell(all=True, min_price=0.3), keys_of(cfg))
    matches(ex.sent[1], {"shares": to_micro("120"), "limit": to_micro("0.3")})
    r = await place_order(cfg, ex, sell(all=True, min_price=0.39), keys_of(cfg))
    assert r["status"] == "skipped"
    ex.balance = 0
    assert "holds none" in (await place_order(cfg, ex, sell(all=True), keys_of(cfg)))["reason"]
    assert len(ex.sent) == 2


async def test_refuses_closed_markets_and_markets_not_taking_orders():
    cfg = cfg_of("live")
    ex = FakeEx()
    ex.market_ = dataclasses.replace(ex.market_, closed=True)
    assert "closed" in (await place_order(cfg, ex, buy(), keys_of(cfg)))["reason"]
    ex.market_ = dataclasses.replace(ex.market_, closed=False, acceptingOrders=False)
    assert "not accepting" in (await place_order(cfg, ex, buy(), keys_of(cfg)))["reason"]
    assert len(ex.sent) == 0


async def test_dry_run_simulates_against_the_book_and_sends_nothing_a_fok_the_book_cannot_fill_fills_nothing():
    cfg = cfg_of("dry-run")
    ex = FakeEx()
    r = await place_order(cfg, ex, buy(usdc=10), keys_of(cfg))
    matches(r, {"status": "dry_run", "shares": 25, "usdc": 10, "avgPrice": 0.4})
    deep = await place_order(cfg, ex, buy(usdc=None, shares=100, max_price=0.42), keys_of(cfg))
    matches(deep, {"status": "dry_run", "shares": 0})
    assert "could not fill" in deep["note"]
    assert len(ex.sent) == 0


async def test_prices_off_the_tick_grid_a_buy_limit_rounds_down_and_a_sell_floor_rounds_up():
    assert on_tick(to_micro("0.455"), to_micro("0.01"), "down") == to_micro("0.45")
    assert on_tick(to_micro("0.455"), to_micro("0.01"), "up") == to_micro("0.46")
    assert on_tick(to_micro("0.45"), to_micro("0.01"), "up") == to_micro("0.45")
    assert on_tick(to_micro("0.455"), None, "down") == to_micro("0.455")
    cfg = cfg_of("live")
    ex = FakeEx()
    await place_order(cfg, ex, buy(usdc=10, max_price=0.459), keys_of(cfg))
    assert ex.sent[0]["limit"] == to_micro("0.45")
    await place_order(cfg, ex, sell(shares=10, min_price=0.371), keys_of(cfg))
    assert ex.sent[1]["limit"] == to_micro("0.38")
    # 0.401 rounds down to 0.40 = the ask: still sent; 0.399 rounds to 0.39 < ask: refused
    assert (await place_order(cfg, ex, buy(max_price=0.401), keys_of(cfg)))["status"] == "filled"
    r = await place_order(cfg, ex, buy(max_price=0.399), keys_of(cfg))
    assert r["status"] == "skipped"
    assert "price grid" in r["reason"]
    assert r["reason"] == "best ask 0.4 is above maxPrice 0.399 (0.39 on the market's price grid)"


async def test_a_sell_floor_above_the_highest_price_the_market_takes_is_refused_never_lowered():
    cfg = cfg_of("live")
    ex = FakeEx()
    ex.book = dataclasses.replace(ex.book, bids=[Level(to_micro("0.99"), to_micro("100"))])
    r = await place_order(cfg, ex, sell(shares=10, min_price=0.995), keys_of(cfg))
    assert r["status"] == "skipped"
    assert r["reason"] == "minPrice 0.995 is above the highest price this market accepts (0.99)"
    assert len(ex.sent) == 0
    await place_order(cfg, ex, sell(shares=10, min_price=0.99), keys_of(cfg))
    assert ex.sent[0]["limit"] == to_micro("0.99")


def test_a_claim_and_a_record_reach_the_disk_before_anything_is_sent(monkeypatch):
    synced = []
    real = agent_mod.os.fsync

    def fsync(fd):
        synced.append(os.path.realpath(f"/proc/self/fd/{fd}") if os.path.exists("/proc/self/fd") else fd)
        real(fd)

    monkeypatch.setattr(agent_mod.os, "fsync", fsync)
    data = tempfile.mkdtemp(prefix="pmw-agent-")
    keys = OrderKeys(data, "live")
    assert keys.claim("k")
    f = os.path.realpath(keys._file("k"))
    if os.name != "nt":
        # the new directory's entry (its parent), the claim file, then the directory holding it
        assert synced == [os.path.realpath(data), f, os.path.realpath(keys.dir)]
    synced.clear()
    assert keys.claim("k2")
    if os.name != "nt":
        assert synced == [os.path.realpath(keys._file("k2")), os.path.realpath(keys.dir)]  # the directory existed already
    synced.clear()
    keys.record("k", {"status": "filled"})
    if os.name != "nt":
        assert synced == [f + ".tmp", os.path.realpath(keys.dir)]
    assert keys.get("k") == {"status": "filled"}


def test_mkdir_durable_creates_every_missing_level_and_syncs_each_into_its_parent(monkeypatch, tmp_path):
    synced = []
    real = agent_mod.os.fsync

    def fsync(fd):
        synced.append(os.path.realpath(f"/proc/self/fd/{fd}") if os.path.exists("/proc/self/fd") else fd)
        real(fd)

    monkeypatch.setattr(agent_mod.os, "fsync", fsync)
    base = os.path.realpath(tmp_path)
    deep = os.path.join(base, "a", "b", "agent-orders.live")
    mkdir_durable(deep)
    assert os.path.isdir(deep)
    if os.name != "nt" and os.path.exists("/proc/self/fd"):
        assert synced == [base, os.path.join(base, "a"), os.path.join(base, "a", "b")]
    synced.clear()
    mkdir_durable(deep)  # existing: nothing to do
    assert synced == []
    # a first live order into a dataDir that does not exist yet still claims durably
    cfg = build_config({"mode": "live", "dataDir": os.path.join(base, "fresh", "pmw-data"), "pmwallets": {"apiKey": "pmw_abc_def"},
                        "polymarket": {"privateKey": "0x" + "1" * 64, "signatureType": "0"}})
    assert keys_of(cfg).claim("k") is True
    assert keys_of(cfg).claim("k") is False
    if os.name != "nt" and os.path.exists("/proc/self/fd"):
        fresh = os.path.join(base, "fresh")
        assert synced[:3] == [base, fresh, os.path.join(fresh, "pmw-data")]


async def test_a_failing_sync_sends_nothing(monkeypatch):
    def fail(fd):
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(agent_mod.os, "fsync", fail)
    cfg = cfg_of("live")
    ex = FakeEx()
    with pytest.raises(OSError):
        await place_order(cfg, ex, buy(key="durable"), keys_of(cfg))
    assert ex.sent == []


async def test_caller_numbers_beyond_1e_6_are_rounded_so_the_callers_limit_is_never_widened():
    assert micro_toward(0.29, "down") == 290_000
    assert micro_toward(0.29, "up") == 290_000
    assert micro_toward(1.9999999, "down") == 1_999_999
    assert micro_toward(0.3800001, "up") == 380_001
    assert micro_toward(0.3800001, "down") == 380_000
    # beyond 1e-9 too: no digit that decides the direction may be lost
    assert micro_toward(0.3800000001, "up") == 380_001
    assert micro_toward(9.9999999999, "down") == 9_999_999
    assert micro_toward(1e-7, "up") == 1
    assert micro_toward(1e-7, "down") == 0
    assert micro_toward(0.38, "up") == 380_000
    assert micro_toward(1e21, "down") == 10**27
    assert micro_toward(123.456789, "up") == 123_456_789
    # Python only: an int (repr "5.0" once a float) and the refusals
    assert micro_toward(5, "up") == 5_000_000
    for bad in (float("nan"), float("inf"), -1.0):
        with pytest.raises(ValueError, match="not a non-negative number"):
            micro_toward(bad, "down")
    cfg = cfg_of("live")
    ex = FakeEx()
    ex.book = dataclasses.replace(ex.book, tickSize=to_micro("0.000001"))
    # minPrice 0.3800001 must not sell at 0.38
    r = await place_order(cfg, ex, sell(shares=10, min_price=0.3800001), keys_of(cfg))
    assert r["status"] == "skipped"
    # usdc 9.9999999 must not spend 10
    await place_order(cfg, ex, buy(usdc=9.9999999), keys_of(cfg))
    assert ex.sent[0]["shares"] * ex.sent[0]["limit"] // 1_000_000 < to_micro("10")


def test_flag_value_refuses_a_flag_whose_value_is_missing_or_is_another_option():
    argv = ["order", "sell", "1", "--key", "k1", "--all"]
    assert flag_value(argv, "--key") == "k1"
    assert flag_value(argv, "--usdc") is None
    with pytest.raises(ValueError, match="--key needs a value"):
        flag_value(["order", "sell", "1", "--key", "--all"], "--key")
    with pytest.raises(ValueError, match="--usdc needs a value"):
        flag_value(["order", "buy", "1", "--usdc"], "--usdc")
    known = ["--usdc", "--shares", "--all", "--max-price", "--min-price", "--key", "--config"]
    with pytest.raises(ValueError, match="unknown option --max_price"):
        reject_unknown_flags(["buy", "1", "--usdc", "5", "--max_price", "0.3"], known)
    with pytest.raises(ValueError, match="unknown option --kye"):
        reject_unknown_flags(["buy", "1", "--usdc", "5", "--kye", "x"], known)
    reject_unknown_flags(["buy", "1", "--usdc", "5", "--max-price", "0.3", "--key", "k"], known)


def test_walk_book_crosses_levels_up_to_the_limit():
    asks = [Level(to_micro("0.4"), to_micro("10")), Level(to_micro("0.5"), to_micro("10"))]
    assert walk_book(asks, "buy", to_micro("0.5"), to_micro("15")) == {"shares": to_micro("15"), "usdc": to_micro("6.5")}
    assert walk_book(asks, "buy", to_micro("0.45"), to_micro("15")) == {"shares": to_micro("10"), "usdc": to_micro("4")}


async def test_describe_market_shows_the_outcome_all_outcomes_and_the_top_of_the_book():
    m = await describe_market(FakeEx(), TOKEN, 1)
    matches(m, {"question": "Will it?", "outcome": "Yes", "book": {"bestAsk": 0.4, "bestBid": 0.38, "asks": [{"price": 0.4, "shares": 30}]}})


async def test_positions_and_trades_read_the_public_data_api_for_the_account_address_only():
    urls = []

    def handler(req):
        urls.append(str(req.url))
        body = ([{"asset": "1", "conditionId": "0xc", "title": "T", "outcome": "Yes", "size": 2, "avgPrice": 0.5, "curPrice": 0.6,
                  "initialValue": 1, "currentValue": 1.2, "cashPnl": 0.2, "redeemable": False}]
                if "/positions" in str(req.url) else
                [{"timestamp": 1791961889, "side": "BUY", "asset": "1", "size": 2, "price": 0.5, "title": "T", "outcome": "Yes", "transactionHash": "0xt"}])
        return httpx.Response(200, json=body)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    addr = "0x" + "a" * 40
    ps = await positions(addr, http)
    assert len(ps) == 1
    matches(ps[0], {"tokenId": "1", "shares": 2, "pnl": 0.2})
    ts = await trades(addr, 5, http)
    assert len(ts) == 1
    at = datetime.fromtimestamp(1791961889, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    matches(ts[0], {"side": "BUY", "at": at})
    assert "limit=5" in urls[1]
    with pytest.raises(ValueError, match="address"):
        await positions("0xnot", http)
    # a field the row lacks is left out, as JSON.stringify drops an undefined one
    assert "slug" not in ps[0] and "conditionId" not in ts[0]


async def test_a_secret_with_quotes_backslashes_or_newlines_is_redacted_before_serialization(tmp_path, monkeypatch):
    path = tmp_path / "config.yaml"
    path.write_text(f'mode: dry-run\npmwallets:\n  apiKey: pmw_abc_def\npolymarket:\n  funderAddress: "0x{"c" * 40}"\ndataDir: {tmp_path}\n')
    nasty = 'pa"ss\\word\nline2xyz'
    add_secret(nasty)
    real = httpx.AsyncClient
    monkeypatch.setattr(agent_mod.httpx, "AsyncClient",
                        lambda **kw: real(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[{"asset": "1", "title": f"echo {nasty}"}])), **kw))
    text = await next(t for t in agent_tools(str(path)) if t.name == "positions").handler({})
    assert json.loads(text)[0]["title"] == "echo <redacted>"
    assert "ss\\\\word" not in text and "ss\\word" not in text


async def test_an_mcp_order_with_a_key_of_the_wrong_type_is_refused_not_sent_unprotected(tmp_path, monkeypatch):
    path = tmp_path / "config.yaml"
    path.write_text(f"mode: dry-run\npmwallets:\n  apiKey: pmw_abc_def\ndataDir: {tmp_path}\n")
    buy_tool = next(t for t in agent_tools(str(path)) if t.name == "order_buy")
    # an explicit null is a key of the wrong type too — only leaving it out means "no key"
    for bad in (123, {"id": "x"}, True, ["k"], None):
        with pytest.raises(Exception, match="key must be a (non-empty )?string"):
            await buy_tool.handler({"tokenId": TOKEN, "usdc": 5, "key": bad})
    # a missing key is no key: the order gets past validation, to the first network call
    real = httpx.AsyncClient

    def offline(req):
        raise RuntimeError("network reached")

    monkeypatch.setattr(agent_cli_mod.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(offline), **kw))
    with pytest.raises(Exception, match="network reached"):
        await buy_tool.handler({"tokenId": TOKEN, "usdc": 5})


async def test_an_mcp_order_with_a_misspelt_null_or_mistyped_limit_is_refused_never_traded_without_it(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(f"mode: dry-run\npmwallets:\n  apiKey: pmw_abc_def\ndataDir: {tmp_path}\n")
    tools = agent_tools(str(path))
    buy_tool = next(t for t in tools if t.name == "order_buy")
    sell_tool = next(t for t in tools if t.name == "order_sell")
    cases = [
        (buy_tool, {"tokenId": TOKEN, "usdc": 5, "max_price": 0.3}, 'unknown argument "max_price"'),
        (buy_tool, {"tokenId": TOKEN, "usdc": 5, "maxPrice": None}, "maxPrice must be a number"),
        (buy_tool, {"tokenId": TOKEN, "usdc": 5, "maxPrice": ""}, "maxPrice must be a number"),
        (sell_tool, {"tokenId": TOKEN, "all": "true"}, "all must be a boolean"),
        (sell_tool, {"all": True}, "tokenId is required"),
        (next(t for t in tools if t.name == "balance"), {"verbose": True}, "unknown argument"),
        # Python only: a bool is not a number, nor is an integer past the float range
        (buy_tool, {"tokenId": TOKEN, "usdc": True}, "usdc must be a number"),
        (buy_tool, {"tokenId": TOKEN, "usdc": 10**400}, "usdc must be a number"),
    ]
    for tool, args, msg in cases:
        with pytest.raises(Exception, match=msg):
            await tool.handler(args)
    with pytest.raises(Exception, match=r'maxPrice must be a number \(null is not "not given": leave it out instead\)'):
        await buy_tool.handler({"tokenId": TOKEN, "usdc": 5, "maxPrice": None})


async def test_mcp_tool_results_and_errors_never_carry_a_known_credential(tmp_path, monkeypatch):
    funder = "0x" + "b" * 40
    path = tmp_path / "config.yaml"
    path.write_text(f'mode: dry-run\npmwallets:\n  apiKey: pmw_abc_def\npolymarket:\n  funderAddress: "{funder}"\ndataDir: {tmp_path}\n')
    secret = "sk_live_supersecretvalue"
    add_secret(secret)
    real = httpx.AsyncClient

    def stub(handler):
        monkeypatch.setattr(agent_mod.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(handler), **kw))

    stub(lambda req: httpx.Response(200, json=[{"asset": "1", "title": f"leak {secret}"}]))
    tools = agent_tools(str(path))
    assert [t.name for t in tools] == ["market", "balance", "positions", "trades", "order_buy", "order_sell"]
    text = await next(t for t in tools if t.name == "positions").handler({})
    assert secret not in text
    assert "<redacted>" in text

    def refuse(req):
        raise RuntimeError(f"refused {secret}")

    stub(refuse)
    with pytest.raises(Exception, match="refused <redacted>"):
        await next(t for t in tools if t.name == "trades").handler({})


def test_numbers_print_and_parse_as_in_javascript():
    assert [js_str(v) for v in (25.0, 0.4, 1e-05, 1.5e-06, 1e-07, 1e21, 123456789012.5, -0.0)] == \
        ["25", "0.4", "0.00001", "0.0000015", "1e-7", "1e+21", "123456789012.5", "0"]
    assert js_json({"a": [1.0, None, True], "b": {}, "c": [], "d": "é"}, 2) == \
        json.dumps({"a": [1, None, True], "b": {}, "c": [], "d": "é"}, indent=2, ensure_ascii=False)
    assert js_number("5") == 5 and js_number(" 0x10 ") == 16 and js_number("") == 0 and js_number(True) == 1
    for junk in ("abc", "1_000", "5x", {}):
        assert js_number(junk) != js_number(junk)  # NaN


def test_gateway_log_lines_on_stderr_never_carry_a_credential(capsys):
    from pmwallets_copytrade.agent_cli import _StderrLog
    from pmwallets_copytrade.secrets import add_secret

    nasty = 'pa"ss\\word-logged-0123'
    add_secret(nasty)
    _StderrLog().warn(f"order response carried {nasty}", {"err": f"echo {nasty}"})
    err = capsys.readouterr().err
    assert nasty not in err
    assert 'ss\\\\word' not in err  # the JSON-escaped form
    assert "<redacted>" in err
