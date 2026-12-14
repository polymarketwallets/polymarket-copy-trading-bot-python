import asyncio
import re
import itertools
import json
from datetime import datetime, timezone

import pytest

from pmwallets import FillMeta
from pmwallets_copytrade.config import TargetConfig, build_config
from pmwallets_copytrade.engine import CopyEngine, signal_target
from dataclasses import replace

from pmwallets_copytrade.polymarket import Book, Level, Market, OrderOutcome, Settled, Token, TradeFill
from pmwallets_copytrade.signals import poll_signals, read_signals
from pmwallets_copytrade.state import BotState, InstanceLock
from pmwallets_copytrade.units import to_micro

NOW = datetime(2026, 9, 24, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000
T1 = "0x" + "1" * 40
T2 = "0x" + "2" * 40
WS = FillMeta("ws")
REPLAY = FillMeta("replay")


class Silent:
    def info(self, *a, **k): ...
    def warn(self, *a, **k): ...
    def error(self, *a, **k): ...


_n = itertools.count(1)


def fill(**o):
    n = next(_n)
    f = {
        "eventId": f"137:{n}:0xh:0xtx{n}:1", "chain": 137, "entityId": T1, "wallet": T1, "ts": "2026-09-24 11:59:50",
        "block": 1000 + n, "blockHash": "0xh", "txHash": f"0xtx{n}", "logIndex": 1, "exchange": "pm_ctf_v2",
        "side": "BUY", "role": "taker", "tokenId": "1001", "price": "0.500000", "shares": "100000000", "usdc": "50000000", "fee": "0",
    }
    f.update(o)
    return f


def filled(order_id):
    return lambda shares, limit: OrderOutcome(order_id, "filled", shares, shares * limit // 1_000_000, 0, shares)


class FakeExchange:
    can_trade = True

    def __init__(self):
        self.market_ = Market("CID", "Will it?", False, True, True, "2026-12-31T00:00:00Z", [Token("1001", "Yes")])
        self.book = Book("1001", bids=[Level(to_micro("0.49"), to_micro("1000"))], asks=[Level(to_micro("0.51"), to_micro("1000"))],
                         tickSize=to_micro("0.01"), minOrderSize=to_micro("5"))
        self.buys, self.sells = [], []
        self.buy_result = filled("o1")
        self.sell_result = filled("s1")
        self.balance = 10**12
        self.late_fill = TradeFill()
        self.fills_calls = []
        self.balance_fails = 0
        self.v2s = []  # the protocol flag each order and balance read was given, in call order

    async def condition_id_for(self, token_id):
        return "CID"

    async def market(self, condition_id, max_age_ms=30_000, with_end_date=False):
        return self.market_

    async def orderbook(self, token_id):
        return self.book

    async def buy_fok(self, token_id, condition_id, limit, shares, v2):
        self.v2s.append(("buy", v2))
        self.buys.append((limit, shares))
        return self.buy_result(shares, limit)

    async def sell_fak(self, token_id, condition_id, limit, shares, v2):
        self.v2s.append(("sell", v2))
        self.sells.append((limit, shares))
        return self.sell_result(shares, limit)

    async def fills_of(self, order_id, condition_id, since_ms, match=None):
        self.fills_calls.append(order_id)
        f = self.late_fill
        # a fill given without settlement detail counts as CONFIRMED in full; raw_fill: nothing of it is CONFIRMED
        if f.confirmed is None:
            f = replace(f, confirmed=Settled() if getattr(self, "raw_fill", False) or f.failedShares else Settled(f.shares, f.usdc, f.feeShares))
        return f

    async def token_balance(self, token_id, v2):
        self.v2s.append(("balance", v2))
        if self.balance_fails > 0:
            self.balance_fails -= 1
            raise RuntimeError("timeout")
        return self.balance


LIVE = {"mode": "live", "polymarket": {"privateKey": "ab" * 32, "signatureType": 0}}


class H:
    def __init__(self, tmp_path, raw=None, targets=None):
        self.dir = str(tmp_path)
        self.cfg = build_config({"pmwallets": {"apiKey": "pmw_a_b"}, "dataDir": self.dir, **(raw or {})})
        self.ex = FakeExchange()
        self.clock = {"t": NOW}
        self._targets = targets
        self.state = BotState(self.dir, self.cfg.mode)
        self.engine = self.make(self.state)

    def make(self, state, exchange=None):
        return CopyEngine(self.cfg, exchange or self.ex, state, Silent(),
                          {t: TargetConfig(t) for t in self._targets} if self._targets else None,
                          now=lambda: self.clock["t"], recheck_ms=1000, exit_retry_ms=1000)

    def restart(self, exchange=None):
        """a fresh engine on the same data directory — what a restart looks like"""
        return self.make(BotState(self.dir, self.cfg.mode), exchange)

    def decisions(self):
        return [json.loads(l) for l in self.state.decisions_file.read_text().strip().split("\n")]

    def kinds(self):
        return [d["decision"] for d in self.decisions()]

    def last(self):
        return self.decisions()[-1]


async def test_dry_run_buy(tmp_path):
    h = H(tmp_path)
    await h.engine.on_fill(fill(), WS)
    assert h.last()["decision"] == "dry_run_buy" and h.last()["fillPrice"] == 0.51
    assert re.match(r"^\d{4}-\d{2}-\d{2}T", h.last()["at"]), "the decision log line keeps its timestamp"
    p = h.state.position(T1, "1001")
    assert p["shares"] == "19000000"  # $10 / 0.51 = 19.6, but at 0.51 only whole shares land on the cent grid
    assert p["buyCount"] == 1
    assert h.ex.buys == []


async def test_live_buy_net_shares(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "filled", shares, shares * limit // 1_000_000, 10_000, shares - 20_000)
    await h.engine.on_fill(fill(), WS)
    assert h.ex.buys == [(to_micro("0.51"), 19_000_000)]
    assert h.state.position(T1, "1001")["shares"] == str(19_000_000 - 20_000)
    assert h.last()["decision"] == "bought" and h.last()["orderId"] == "o1"
    assert h.state.spent_today(datetime.fromtimestamp(NOW / 1000, timezone.utc)) == 19_000_000 * 510_000 // 1_000_000


async def test_once_per_fill_and_per_tx(tmp_path):
    h = H(tmp_path)
    f = fill()
    await h.engine.on_fill(f, WS)
    await h.engine.on_fill(f, REPLAY)
    await h.engine.on_fill({**f, "eventId": f["eventId"][:-2] + ":2", "logIndex": 2}, WS)
    assert [d["decision"] for d in h.decisions()] == ["dry_run_buy", "skipped_same_tx"]


async def test_remembers_across_restart(tmp_path):
    h = H(tmp_path)
    f = fill()
    await h.engine.on_fill(f, WS)
    again = CopyEngine(h.cfg, h.ex, BotState(h.dir, h.cfg.mode), Silent(), None, now=lambda: NOW)
    await again.on_fill(f, REPLAY)
    assert len(h.decisions()) == 1


async def test_decided_on_disk_before_the_order_leaves(tmp_path):
    for side in ("BUY", "SELL"):
        h = H(tmp_path / side, LIVE)
        await h.engine.on_fill(fill(), WS)
        f = fill(side=side)
        seen = {}

        def see():
            seen["onDisk"] = f["eventId"] in json.loads(h.state.file.read_text())["processed"]

        h.ex.buy_result = lambda shares, limit: (see(), OrderOutcome("o", "filled", shares, shares * limit // 1_000_000, 0, shares))[1]
        h.ex.sell_result = lambda shares, limit: (see(), OrderOutcome("s", "filled", shares, shares * limit // 1_000_000, 0, shares))[1]
        await h.engine.on_fill(f, WS)
        assert seen["onDisk"] is True


async def test_stale(tmp_path):
    h = H(tmp_path)
    await h.engine.on_fill(fill(ts="2026-09-24 11:55:00"), REPLAY)
    assert h.last()["decision"] == "skipped_stale" and h.last()["ageSec"] == 300


@pytest.mark.parametrize("decision,f,raw", [
    ("skipped_small_target_trade", {"usdc": "5000000"}, {}),
    ("skipped_slippage", {"price": "0.450000"}, {}),
    ("skipped_role", {"role": "maker"}, {"copy": {"roles": ["taker"]}}),
])
async def test_skips(tmp_path, decision, f, raw):
    h = H(tmp_path, raw)
    await h.engine.on_fill(fill(**f), WS)
    assert h.last()["decision"] == decision


async def test_only_targets(tmp_path):
    h = H(tmp_path, targets=[T2])
    await h.engine.on_fill(fill(), WS)
    assert h.last()["decision"] == "skipped_not_a_target"


async def test_thin_book(tmp_path):
    h = H(tmp_path)
    h.ex.book.asks = [Level(to_micro("0.51"), to_micro("20"))]
    await h.engine.on_fill(fill(), WS)
    assert h.last()["decision"] == "skipped_book" and "depth" in h.last()["reason"]


async def test_dca_and_position_caps(tmp_path):
    h = H(tmp_path, {"copy": {"maxBuysPerOutcome": 2, "maxOpenPositionsPerTarget": 1}})
    for _ in range(3):
        await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(tokenId="1003"), WS)
    assert [d["decision"] for d in h.decisions()] == ["dry_run_buy", "dry_run_buy", "skipped_max_buys_per_outcome", "skipped_target_position_cap"]


async def test_daily_cap(tmp_path):
    h = H(tmp_path, {"risk": {"maxDailySpendUsdc": 15}, "copy": {"maxBuysPerOutcome": 5}})
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(), WS)
    assert [d["decision"] for d in h.decisions()] == ["dry_run_buy", "skipped_daily_spend_cap"]


def killed(order_id="o9", reason="killed"):
    return lambda s, l: OrderOutcome(order_id, "none", reason=reason, recheck=True)


async def test_unconfirmed_buy_blocks_a_second_buy(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed()
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(), WS)
    assert h.kinds() == ["buy_submitted", "buy_unconfirmed", "skipped_order_unconfirmed"]


def unknown_post():
    return lambda s, l: OrderOutcome("", "unknown", reason="post_error", recheck=True)


async def test_unconfirmed_buys_hold_budget_and_position_slot(tmp_path):
    h = H(tmp_path / "a", {**LIVE, "risk": {"maxDailySpendUsdc": 15}})
    h.ex.buy_result = unknown_post()
    await h.engine.on_fill(fill(tokenId="1001"), WS)
    await h.engine.on_fill(fill(tokenId="1002"), WS)
    assert h.kinds()[-1] == "skipped_daily_spend_cap"
    assert len(h.ex.buys) == 1
    g = H(tmp_path / "b", {**LIVE, "copy": {"maxOpenPositions": 1}})
    g.ex.buy_result = unknown_post()
    await g.engine.on_fill(fill(tokenId="1001"), WS)
    await g.engine.on_fill(fill(tokenId="1002"), WS)
    assert g.kinds()[-1] == "skipped_position_cap"


def ts_at(ms):
    """a feed timestamp a few seconds before `ms`"""
    return datetime.fromtimestamp((ms - 5_000) / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


async def test_order_handed_to_the_operator_keeps_its_reservation(tmp_path):
    h = H(tmp_path, {**LIVE, "risk": {"maxDailySpendUsdc": 15}})
    h.ex.buy_result = unknown_post()
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(candidates=[{"orderId": "0xa", "shares": 19_000_000, "usdc": 9_690_000}, {"orderId": "0xb", "shares": 5_000_000, "usdc": 2_550_000}])
    for _ in range(20):
        h.clock["t"] += 60_000
        await h.engine.tick()
    assert h.state.positions() == []
    assert [d["decision"] for d in h.decisions()].count("order_needs_reconcile") == 1
    [p] = h.state.pending_orders()
    assert re.search(r"0xa .*0xb", p["needsReconcile"])
    # the $9.69 it may have spent still counts: another $10 BUY would break the $15 cap
    h.ex.buy_result = filled("o2")
    await h.engine.on_fill(fill(tokenId="1002", ts=ts_at(h.clock["t"])), WS)
    assert h.last()["decision"] == "skipped_daily_spend_cap"
    # the operator checks polymarket.com: it did fill
    await h.engine.reconcile(p["key"], (19_000_000, 9_690_000))
    assert h.state.pending_orders() == []
    assert h.state.position(T1, "1001")["shares"] == "19000000"
    assert h.last()["decision"] == "reconciled" and h.last()["filled"] == 19


async def test_pending_order_from_an_older_build_fails_closed(tmp_path):
    h = H(tmp_path, LIVE)
    h.state.file.write_text(json.dumps({"version": 1, "positions": {}, "processed": [], "handledTx": [], "spend": {"day": "", "usdc": "0"},
                                         "pendingOrders": [{"key": "buy|old", "side": "buy", "orderId": None, "target": T1, "tokenId": "1001",
                                                            "conditionId": "CID", "sentAt": NOW, "attempts": 0, "nextAt": NOW}],
                                         "pendingExits": [], "bookedOrderIds": []}))
    again = h.restart()
    st = BotState(h.dir, "live")
    assert "older build" in st.pending_orders()[0]["needsReconcile"]
    await again.on_fill(fill(tokenId="1002"), WS)
    assert h.last()["decision"] == "skipped_reconcile_required"
    h.clock["t"] += 60 * 60_000
    await again.tick()
    assert h.ex.fills_calls == []  # never looked up with a made-up size, never dropped
    await again.reconcile("buy|old", None)
    await again.on_fill(fill(ts=ts_at(h.clock["t"])), WS)
    assert h.last()["decision"] == "bought"


async def test_killed_order_that_filled_is_booked_by_tick_even_after_restart(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed(reason="order couldn't be fully filled")
    await h.engine.on_fill(fill(), WS)
    assert h.state.position(T1, "1001") is None
    assert [(p["orderId"], p["side"]) for p in h.state.pending_orders()] == [("o9", "buy")]
    again = h.restart()  # the process restarts before the re-check is due
    h.ex.late_fill = TradeFill(12_000_000, 6_120_000, 0, 0, ["o9"])
    await again.tick()  # not due yet
    assert h.ex.fills_calls == []
    h.clock["t"] += 1_000
    await again.tick()
    assert h.ex.fills_calls == ["o9"]
    st = BotState(h.dir, "live")
    assert st.position(T1, "1001")["shares"] == "12000000"
    assert st.pending_orders() == []
    assert st.is_booked("o9")
    assert h.last()["decision"] == "late_fill"


async def test_order_whose_id_never_came_back_goes_to_the_operator(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda s, l: OrderOutcome("", "unknown", reason="post_error: socket hang up", recheck=True)
    await h.engine.on_fill(fill(), WS)
    assert [p["orderId"] for p in h.state.pending_orders()] == [None]
    h.ex.late_fill = TradeFill(candidates=[{"orderId": "0xabc", "shares": 19_000_000, "usdc": 9_690_000}])
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.ex.fills_calls == [None]
    assert h.state.positions() == []
    assert re.search(r"0xabc 19 sh", h.state.pending_orders()[0]["needsReconcile"])
    assert h.state.pending_orders()[0]["needsReconcile"] == "the order id never came back; possible fill(s): 0xabc 19 sh / $9.69"


async def test_two_targets_two_unanswered_orders_only_second_filled(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unknown_post()
    await h.engine.on_fill(fill(entityId=T1), WS)
    await h.engine.on_fill(fill(entityId=T2), WS)
    assert len(h.state.pending_orders()) == 2
    h.ex.late_fill = TradeFill(candidates=[{"orderId": "0xsecond", "shares": 19_000_000, "usdc": 9_690_000}])
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.state.positions() == []
    assert all(p.get("needsReconcile") for p in h.state.pending_orders())
    second = next(p for p in h.state.pending_orders() if p["target"] == T2)
    await h.engine.reconcile(second["key"], (19_000_000, 9_690_000))
    await h.engine.reconcile(h.state.pending_orders()[0]["key"], None)
    assert h.state.position(T2, "1001")["shares"] == "19000000"
    assert h.state.position(T1, "1001") is None


async def test_gives_up_only_after_repeated_empty_lookups_over_5_minutes(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed()
    await h.engine.on_fill(fill(), WS)
    for _ in range(20):
        if not h.state.pending_orders():
            break
        h.clock["t"] += 60_000
        await h.engine.tick()
    assert h.state.pending_orders() == []
    assert h.last()["decision"] == "confirmed_no_fill"
    assert h.clock["t"] - NOW >= 5 * 60_000


async def test_sell_capped_at_balance(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.balance = 10_000_000  # less than the 19 we think we hold
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.ex.sells == [(to_micro("0.49"), 10_000_000)]
    assert h.state.position(T1, "1001")["shares"] == "9000000"
    assert h.kinds()[-3:] == ["exit_queued", "sell_submitted", "sold"]
    assert len(h.state.pending_exits()) == 1  # 9 shares still booked: keep trying


async def test_never_sells_shares_booked_to_another_target(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(entityId=T1), WS)
    await h.engine.on_fill(fill(entityId=T2), WS)
    h.ex.balance = 25_000_000  # books say 19 + 19; someone sold 13 by hand
    await h.engine.on_fill(fill(entityId=T1, side="SELL"), WS)
    assert h.ex.sells == [(to_micro("0.49"), 6_000_000)]  # 25 − T2's 19
    assert h.state.position(T2, "1001")["shares"] == "19000000"


async def test_blocks_and_asks_for_reconcile_when_all_left_is_others(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(entityId=T1), WS)
    await h.engine.on_fill(fill(entityId=T2), WS)
    h.ex.balance = 19_000_000
    await h.engine.on_fill(fill(entityId=T1, side="SELL"), WS)
    assert h.last()["decision"] == "exit_retry_balance_short"  # could be a lagging balance
    for _ in range(10):
        if not h.state.pending_exits():
            break
        h.clock["t"] += 5 * 60_000
        await h.engine.tick()
    assert h.ex.sells == []
    assert h.last()["decision"] == "exit_blocked_reconcile"


async def test_zero_balance_right_after_a_late_fill_is_not_nothing_to_sell(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed()
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.ex.late_fill = TradeFill(19_000_000, 9_690_000, 0, 0, ["o9"])
    h.ex.balance = 0  # the balance endpoint has not caught up
    h.clock["t"] += 1_000
    await h.engine.tick()  # books the late BUY, exit sees 0
    assert h.state.position(T1, "1001")["shares"] == "19000000"
    assert len(h.state.pending_exits()) == 1
    again = h.restart()  # …and it survives a restart
    h.ex.balance = 19_000_000
    h.clock["t"] += 5_000
    await again.tick()
    assert h.ex.sells == [(to_micro("0.49"), 19_000_000)]
    assert BotState(h.dir, "live").positions() == []


async def test_zero_balance_for_10_minutes_finally_closes_the_books(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.balance = 0
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert len(h.state.positions()) == 1
    for _ in range(10):
        if not h.state.pending_exits():
            break
        h.clock["t"] += 5 * 60_000
        await h.engine.tick()
    assert h.state.positions() == []
    assert h.last()["decision"] == "exit_no_balance"


async def test_other_retries_do_not_count_as_low_balance_readings(tmp_path):
    from dataclasses import replace
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.market_ = replace(h.ex.market_, acceptingOrders=False)
    await h.engine.on_fill(fill(side="SELL"), WS)
    for _ in range(6):  # 30 min, 7 retries
        h.clock["t"] += 5 * 60_000
        await h.engine.tick()
    h.ex.market_ = replace(h.ex.market_, acceptingOrders=True)
    h.ex.balance = 0  # a single stale 0
    h.clock["t"] += 5 * 60_000
    await h.engine.tick()
    assert len(h.state.positions()) == 1
    assert h.last()["decision"] == "exit_retry_zero_balance" and h.last()["lowReads"] == 1


async def test_seeing_shares_ends_a_run_of_low_readings_even_if_the_sell_fails(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.balance = 0
    await h.engine.on_fill(fill(side="SELL"), WS)
    for _ in range(3):  # 4 low readings, 15 min
        h.clock["t"] += 5 * 60_000
        await h.engine.tick()
    assert h.state.pending_exits()[0]["lowBalanceReads"] == 4
    h.ex.balance = 19_000_000  # shares show up
    h.ex.sell_result = lambda s, l: OrderOutcome("", "failed", reason="rejected")
    h.clock["t"] += 5 * 60_000
    await h.engine.tick()
    assert h.state.pending_exits()[0]["lowBalanceReads"] == 0
    h.ex.balance = 0  # one stale 0 again
    h.clock["t"] += 5 * 60_000
    await h.engine.tick()
    assert len(h.state.positions()) == 1
    assert h.last()["decision"] == "exit_retry_zero_balance" and h.last()["lowReads"] == 1


async def test_low_readings_while_a_buy_is_pending_never_accumulate(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19 booked
    h.ex.buy_result = killed("o2")
    await h.engine.on_fill(fill(), WS)  # DCA add pending
    h.ex.balance = 0
    await h.engine.on_fill(fill(side="SELL"), WS)
    for _ in range(6):
        h.clock["t"] += 5 * 60_000
        await h.engine.tick()
    # the add resolved as "no fill" somewhere in there; the run of low readings only started afterwards
    assert len(h.state.positions()) == 1
    assert "exit_retry_balance_short_buy_pending" in h.kinds()


async def test_transient_failure_is_retried_until_the_exit_happens(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.balance_fails = 2
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.ex.sells == []
    assert h.last()["decision"] == "exit_retry_balance_failed"
    h.clock["t"] += 1_000
    await h.engine.tick()
    h.clock["t"] += 2_000
    await h.engine.tick()
    assert len(h.ex.sells) == 1
    assert h.state.positions() == []
    assert h.state.pending_exits() == []
    assert h.last()["decision"] == "exit_done"


async def test_pending_exit_survives_a_restart(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.balance_fails = 1
    await h.engine.on_fill(fill(side="SELL"), WS)
    again = h.restart()
    h.clock["t"] += 1_000
    await again.tick()
    assert len(h.ex.sells) == 1


async def test_paused_market_keeps_the_exit(tmp_path):
    from dataclasses import replace
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.market_ = replace(h.ex.market_, acceptingOrders=False)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.last()["decision"] == "exit_retry_market_paused"
    h.ex.market_ = replace(h.ex.market_, acceptingOrders=True)
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert len(h.ex.sells) == 1
    assert h.state.positions() == []


async def test_old_sell_still_exits(tmp_path):
    h = H(tmp_path)
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL", ts="2026-09-24 09:00:00"), REPLAY)
    assert h.state.positions() == []


async def test_unconfirmed_exit_order_is_waited_for_not_doubled(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.sell_result = killed("s9", "no orders found")
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.clock["t"] += 1_000
    h.ex.late_fill = TradeFill(19_000_000, 9_310_000, 0, 0, ["s9"])
    await h.engine.tick()  # books the late sell first, then the exit finds nothing left
    assert len(h.ex.sells) == 1
    assert h.state.positions() == []


async def test_sell_during_unconfirmed_buy_is_kept_and_executed_once_filled(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed()
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.last()["decision"] == "exit_queued"
    assert h.ex.sells == []
    # restart, then the BUY is found filled
    again = h.restart()
    h.ex.late_fill = TradeFill(19_000_000, 9_690_000, 0, 0, ["o9"])
    h.clock["t"] += 1_000
    await again.tick()
    h.clock["t"] += 1_000
    await again.tick()
    assert h.ex.sells == [(to_micro("0.49"), 19_000_000)]
    assert BotState(h.dir, "live").positions() == []


async def test_exit_outlives_the_position_while_a_dca_add_is_unconfirmed(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # first BUY: 19 shares booked
    h.ex.buy_result = killed("o2")
    await h.engine.on_fill(fill(), WS)  # the add is unconfirmed
    await h.engine.on_fill(fill(side="SELL"), WS)  # target exits: the 19 are sold
    assert h.ex.sells == [(to_micro("0.49"), 19_000_000)]
    assert len(h.state.pending_exits()) == 1  # …but the exit stays
    h.ex.late_fill = TradeFill(19_000_000, 9_690_000, 0, 0, ["o2"])
    h.clock["t"] += 1_000
    await h.engine.tick()  # the add did fill
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert len(h.ex.sells) == 2
    assert h.state.positions() == []
    # the late add is still being settled (nothing said how much it bought in all): the exit stays until it is
    h.clock["t"] = NOW + 6 * 60_000
    await h.engine.tick()
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.unsettled() == []
    assert h.state.pending_exits() == []
    assert len(h.ex.sells) == 2


async def test_sell_during_unconfirmed_buy_is_dropped_once_reconciled_as_none(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed()
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL"), WS)
    await h.engine.reconcile(h.state.pending_orders()[0]["key"], None)
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.pending_exits() == []
    assert h.ex.sells == []
    assert h.last()["decision"] == "exit_done"


async def test_never_sells_another_targets_position(tmp_path):
    h = H(tmp_path)
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(entityId=T2, side="SELL"), WS)
    assert h.last()["decision"] == "skipped_no_position"
    assert h.state.position(T1, "1001") is not None


async def test_dry_run_sell(tmp_path):
    h = H(tmp_path)
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.last()["decision"] == "dry_run_sell" and h.last()["fillPrice"] == 0.49
    assert h.state.positions() == []


async def test_sell_mode_none(tmp_path):
    h = H(tmp_path, {"copy": {"sellMode": "none"}})
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.last()["decision"] == "skipped_sell_mode_none"


async def test_reconcile_refuses_amounts_the_order_could_not_have_produced(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unknown_post()
    await h.engine.on_fill(fill(), WS)  # 19 shares at limit 0.51 → at most $9.69
    key = h.state.pending_orders()[0]["key"]
    with pytest.raises(ValueError, match="negative"):
        await h.engine.reconcile(key, (19_000_000, -100_000_000))
    with pytest.raises(ValueError, match="was for 19 shares; 20 cannot"):
        await h.engine.reconcile(key, (20_000_000, 9_000_000))
    with pytest.raises(ValueError, match=r"\$12\.00 for 19 shares is above the BUY limit \(\$9\.69 max\)"):
        await h.engine.reconcile(key, (19_000_000, 12_000_000))
    with pytest.raises(ValueError, match="above 0"):
        await h.engine.reconcile(key, (0, 0))
    assert len(h.state.pending_orders()) == 1
    assert h.state.reserved_usdc() == 9_690_000
    await h.engine.reconcile(key, (19_000_000, 9_690_000))
    assert h.state.pending_orders() == []


async def test_settlement_sweep(tmp_path):
    h = H(tmp_path)
    await h.engine.on_fill(fill(), WS)
    h.ex.market_ = Market("CID", "Will it?", True, True, True, "2026-12-31T00:00:00Z", [Token("1001", "Yes", winner=True)])
    await h.engine.sweep_settled()
    assert h.state.positions() == []
    last = h.last()
    assert (last["decision"], last["won"], last["payout"]) == ("settled", True, "$19.00")


def test_instance_lock(tmp_path):
    import socket
    a = InstanceLock(str(tmp_path), "live")
    a.acquire()
    with pytest.raises(RuntimeError, match="another pmwallets-copytrade"):
        InstanceLock(str(tmp_path), "live").acquire()
    InstanceLock(str(tmp_path), "dry-run").acquire()
    a.release()
    (tmp_path / "lock.live").write_text(json.dumps({"pid": 2**22 + 12345, "host": socket.gethostname()}))
    InstanceLock(str(tmp_path), "live").acquire()


def test_instance_lock_reads_a_node_lock_held_by_a_live_process(tmp_path):
    import os
    import socket
    (tmp_path / "lock.live").write_text(json.dumps({"pid": os.getpid(), "host": socket.gethostname(), "startedAt": "2026-09-24T12:00:00.000Z"}))
    with pytest.raises(RuntimeError, match="another pmwallets-copytrade"):
        InstanceLock(str(tmp_path), "live").acquire()


# ── Polymarket V2 markets
V2 = "456322662693127080402085893806415780684933579476723864069977356327020658688"
CTF = "69515744437473089728151261939146426925489297565662421305942992110046228478629"
COMBO = "1628948707922995775031622509772078765406110626872621424817699628095377506304"


def v2_market(h, token_id, version):
    from dataclasses import replace
    h.ex.market_ = replace(h.ex.market_, version=version, tokens=[Token(token_id, "Up")])
    h.ex.book = replace(h.ex.book, tokenId=token_id)


async def test_v2_position_buys_and_sells_on_the_v2_path(tmp_path):
    h = H(tmp_path, LIVE)
    v2_market(h, V2, "v2")
    await h.engine.on_fill(fill(tokenId=V2), WS)
    assert h.last()["decision"] == "bought"
    await h.engine.on_fill(fill(tokenId=V2, side="SELL"), WS)
    assert h.kinds()[-4:] == ["exit_queued", "sell_submitted", "sold", "exit_done"]
    assert h.ex.v2s == [("buy", True), ("balance", True), ("sell", True)]


async def test_ctf_market_stays_on_the_ctf_path(tmp_path):
    h = H(tmp_path, LIVE)
    v2_market(h, CTF, "v1")
    await h.engine.on_fill(fill(tokenId=CTF), WS)
    await h.engine.on_fill(fill(tokenId=CTF, side="SELL"), WS)
    assert h.ex.v2s == [("buy", False), ("balance", False), ("sell", False)]


async def test_combo_is_skipped_before_any_lookup_either_side(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(tokenId=COMBO), WS)
    await h.engine.on_fill(fill(tokenId=COMBO, side="SELL"), WS)
    assert h.kinds() == ["skipped_combo", "skipped_combo"]
    assert h.ex.v2s == []


async def test_an_id_not_in_canonical_form_is_skipped_before_any_lookup_either_side(tmp_path):
    h = H(tmp_path, LIVE)
    for token_id in ("0" + V2, "0x010244fc458730a0481ec6b69383fde885000000000000000000000000000000", " " + CTF):
        await h.engine.on_fill(fill(tokenId=token_id), WS)
        await h.engine.on_fill(fill(tokenId=token_id, side="SELL"), WS)
    assert h.kinds() == ["skipped_invalid_token_id"] * 6
    assert h.ex.v2s == []


@pytest.mark.parametrize("token_id,version", [(CTF, "v2"), (V2, "v1"), (V2, None), (V2, "v9")])
@pytest.mark.parametrize("raw", [LIVE, {}], ids=["live", "dry-run"])
async def test_market_and_id_disagree_nothing_is_bought(tmp_path, token_id, version, raw):
    h = H(tmp_path, raw)
    v2_market(h, token_id, version)
    await h.engine.on_fill(fill(tokenId=token_id), WS)
    assert h.last()["decision"] == "skipped_market_version"
    assert h.ex.buys == []
    assert h.state.positions() == []


async def test_exit_whose_market_no_longer_fits_its_id_is_retried_not_guessed(tmp_path):
    from dataclasses import replace
    h = H(tmp_path, LIVE)
    v2_market(h, V2, "v2")
    await h.engine.on_fill(fill(tokenId=V2), WS)
    h.ex.market_ = replace(h.ex.market_, version=None)
    await h.engine.on_fill(fill(tokenId=V2, side="SELL"), WS)
    assert h.last()["decision"] == "exit_retry_market_version"
    assert h.ex.sells == []
    h.ex.market_ = replace(h.ex.market_, version="v2")
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert len(h.ex.sells) == 1


def sig(**o):
    return {"id": f"s{next(_sig)}", "tokenId": "1001", "state": "forming", "firedAt": _fired(), "wallets": 4, "usd": 9000, "avgPrice": 0.5, "category": "sports", **o}


_sig = itertools.count(1)


def _fired(ago_ms=30_000):
    return datetime.fromtimestamp((NOW - ago_ms) / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def on(**o):
    return {"signals": {"enabled": True, **o}}


async def test_signal_buys_once_in_dry_run_under_its_own_target(tmp_path):
    h = H(tmp_path, on(orderSizeUsdc=20))
    s = sig()
    await h.engine.on_signal(s)
    await h.engine.on_signal(s)
    assert h.kinds().count("dry_run_buy") == 1
    assert h.state.position(signal_target(s["id"]), "1001")
    assert h.ex.buys == []


async def test_signal_sends_a_real_order_in_live_mode(tmp_path):
    h = H(tmp_path, {**on(), "mode": "live", "polymarket": {"privateKey": "0x" + "ab" * 32, "signatureType": 0}})
    await h.engine.on_signal(sig())
    assert len(h.ex.buys) == 1 and h.last()["decision"] == "bought"


async def test_second_signal_on_a_held_outcome_buys_nothing(tmp_path):
    h = H(tmp_path, on())
    await h.engine.on_signal(sig())
    await h.engine.on_signal(sig())
    assert h.last()["decision"] == "skipped_max_buys_per_outcome"


@pytest.mark.parametrize("o,want", [
    ({"wallets": 2}, "skipped_signal_wallets"), ({"usd": 100}, "skipped_signal_total"), ({"state": "fading"}, "skipped_signal_fading"),
    ({"firedAt": _fired(600_000)}, "skipped_stale"), ({"tokenId": None}, "skipped_invalid_token_id"),
])
async def test_signal_filters(tmp_path, o, want):
    h = H(tmp_path, on())
    await h.engine.on_signal(sig(**o))
    assert h.last()["decision"] == want
    assert h.state.open_outcomes() == []


async def test_signal_categories(tmp_path):
    h = H(tmp_path, on(categories=["crypto"]))
    await h.engine.on_signal(sig())
    assert h.last()["decision"] == "skipped_signal_category"


async def test_signal_keeps_the_daily_cap_and_the_price_band(tmp_path):
    h = H(tmp_path, {**on(orderSizeUsdc=50), "risk": {"maxDailySpendUsdc": 20}})
    await h.engine.on_signal(sig())
    assert h.last()["decision"] == "skipped_daily_spend_cap"
    (tmp_path / "b").mkdir()
    h2 = H(tmp_path / "b", {**on(maxSlippage=1), "copy": {"maxPrice": 0.4}})
    await h2.engine.on_signal(sig())
    assert h2.last()["decision"] == "skipped_book"


async def test_signal_own_slippage_and_position_cap(tmp_path):
    h = H(tmp_path, on(maxSlippage=0.01))   # asks 0.51: within 0.01 of 0.50, not of the 0.495 it may have been rounded from
    await h.engine.on_signal(sig())
    assert h.last()["decision"] == "skipped_slippage"
    (tmp_path / "b").mkdir()
    h2 = H(tmp_path / "b", on(maxOpenPositions=1))
    await h2.engine.on_signal(sig())
    await h2.engine.on_signal(sig(tokenId="1002"))
    assert h2.last()["decision"] == "skipped_target_position_cap"


async def test_signal_holds_through_fading_unless_asked_to_leave(tmp_path):
    h = H(tmp_path, on())
    s = sig()
    await h.engine.on_signal(s)
    await h.engine.on_signal({**s, "state": "fading"})
    assert h.state.pending_exits() == []
    (tmp_path / "b").mkdir()
    o = H(tmp_path / "b", on(exitOnFading=True))
    await o.engine.on_signal(s)
    await o.engine.on_signal({**s, "state": "fading"})
    await o.engine.on_signal({**s, "state": "fading"})
    assert o.kinds().count("exit_queued") == 1


async def test_another_signals_fading_never_sells_this_one(tmp_path):
    h = H(tmp_path, on(exitOnFading=True))
    old = sig(firedAt=_fired(3_600_000))
    await h.engine.on_signal(old)
    fresh = sig()
    await h.engine.on_signal(fresh)
    await h.engine.on_signal({**old, "state": "fading"})
    assert h.state.pending_exits() == []
    assert h.state.position(signal_target(fresh["id"]), "1001")


async def test_fading_on_an_unconfirmed_buy_queues_the_exit_across_a_restart(tmp_path):
    h = H(tmp_path, {**on(exitOnFading=True), "mode": "live", "polymarket": {"privateKey": "0x" + "ab" * 32, "signatureType": 0}})
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "unknown", reason="no answer")
    s = sig()
    await h.engine.on_signal(s)
    assert not h.state.position(signal_target(s["id"]), "1001")
    assert h.last()["decision"] == "buy_unconfirmed"
    await h.engine.on_signal({**s, "state": "fading"})
    assert [e["target"] for e in BotState(h.dir, h.cfg.mode).pending_exits()] == [signal_target(s["id"])]


class _Reader:
    def __init__(self, held=None):
        self.asked, self.held = [], held

    async def signals(self, **q):
        self.asked.append(q)
        return {"entries": [self.held] if q.get("ids") and self.held else []}


async def test_a_held_signal_pushed_off_the_list_is_still_read(tmp_path):
    h = H(tmp_path, on(exitOnFading=True))
    s = sig()
    await h.engine.on_signal(s)
    assert h.engine.held_signals() == [s["id"]]
    r = _Reader({**s, "state": "fading"})
    await read_signals(r, h.engine, h.cfg.signals)
    assert r.asked[1]["ids"] == s["id"]
    assert "exit_queued" in h.kinds()
    assert not h.state.position(signal_target(s["id"]), "1001")  # dry-run: the exit ran at once


async def test_without_exit_on_fading_nothing_held_is_read(tmp_path):
    h = H(tmp_path, on())
    await h.engine.on_signal(sig())
    r = _Reader()
    await read_signals(r, h.engine, h.cfg.signals)
    assert len(r.asked) == 1


async def test_the_polling_loop_really_reads_and_acts(tmp_path):
    h = H(tmp_path, on(exitOnFading=True))
    s = sig()
    await h.engine.on_signal(s)
    r = _Reader({**s, "state": "fading"})
    h.cfg.signals.pollSec = 0.001
    task = asyncio.create_task(poll_signals(r, h.engine, h.cfg.signals, Silent()))
    await asyncio.sleep(0.05)
    task.cancel()
    assert r.asked and "exit_queued" in h.kinds()


async def test_the_polling_loop_stops_on_a_plan_without_signals(tmp_path):
    from pmwallets import PmwError
    h = H(tmp_path, on())

    class Refused:
        async def signals(self, **q):
            raise PmwError(403, {"error": "plan_required"})

    h.cfg.signals.pollSec = 0.001
    await asyncio.wait_for(poll_signals(Refused(), h.engine, h.cfg.signals, Silent()), 2)


# ── settlement on chain (a match is booked before it settles)
B = 19_000_000
COST = 9_690_000  # the default BUY: 19 shares at 0.51


def unconfirmed(order_id, told=0, shares_override=None):
    def r(shares, limit):
        n = shares_override if shares_override is not None else shares
        return OrderOutcome(order_id, "filled", n, n * limit // 1_000_000, 0, n, unconfirmed=True, toldShares=told or 0)
    return r


def failed_fill(n):
    return TradeFill(failedShares=n)


def confirmed_fill(n, usdc):
    return TradeFill(shares=n, usdc=usdc, orderIds=["o1"], confirmed=Settled(n, usdc, 0))


def snapshot(h):
    return json.dumps({"p": h.state.positions(),
                       "s": h.state.spent_today(datetime.fromtimestamp(NOW / 1000, timezone.utc))}, sort_keys=True)


def none_failed(shares, limit):
    return OrderOutcome("o1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True)


async def test_settlement_booked_at_once_and_watched_until_confirmed(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    assert h.state.position(T1, "1001")["shares"] == str(B)
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["orderId"] == "o1" and u[0]["side"] == "buy" and u[0]["shares"] == str(B)
    assert h.last()["decision"] == "bought" and h.last()["settlement"] == "pending"
    h.ex.late_fill = confirmed_fill(B, COST)
    await h.engine.tick()  # not due yet
    assert h.ex.fills_calls == []
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.ex.fills_calls == ["o1"]
    assert h.state.unsettled() == []
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"], p["buyCount"]) == (str(B), str(COST), 1)
    assert h.last()["decision"] == "settlement_confirmed"


@pytest.mark.parametrize("side", ["buy", "sell"])
async def test_settlement_mismatch_never_moves_the_books(tmp_path, side):
    h = H(tmp_path, LIVE)
    if side == "sell":
        await h.engine.on_fill(fill(), WS)  # a plain, settled BUY
        h.ex.sell_result = unconfirmed("o1")
        await h.engine.on_fill(fill(side="SELL"), WS)
    else:
        h.ex.buy_result = unconfirmed("o1")
        await h.engine.on_fill(fill(), WS)
    books = snapshot(h)
    h.ex.late_fill = failed_fill(B)
    h.clock["t"] += 1_000
    await h.engine.tick()  # FAILED, inside the grace period: nothing said yet
    assert "settlement_mismatch" not in h.kinds()
    h.clock["t"] = NOW + 5 * 60_000 + 1
    for _ in range(3):
        await h.engine.tick()
        h.clock["t"] += 11 * 60_000
    assert h.kinds().count("settlement_mismatch") == 1
    m = next(d for d in h.decisions() if d["decision"] == "settlement_mismatch")
    assert (m["side"], m["booked"], m["confirmed"], m["failed"]) == (side, 19, 0, 19)
    assert snapshot(h) == books
    assert len(h.ex.sells) == (1 if side == "sell" else 0)  # nothing re-sold
    h.clock["t"] = NOW + 24 * 3600_000 + 60_000
    await h.engine.tick()
    assert "settlement_unresolved" in h.kinds()
    assert snapshot(h) == books
    # what it protects stays after the day — no more lookups — until the operator releases it
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["expired"] is True
    calls = len(h.ex.fills_calls)
    h.clock["t"] += 3600_000
    await h.engine.tick()
    assert len(h.ex.fills_calls) == calls
    await h.engine.release_settlement(u[0]["key"], 0, 0)
    assert h.state.unsettled() == []
    assert h.last()["decision"] == "settlement_released" and h.last()["settled"] == 0


async def test_settlement_failed_then_confirmed_closes_the_watch(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = failed_fill(B)
    h.clock["t"] = NOW + 5 * 60_000 + 1
    await h.engine.tick()
    assert "settlement_mismatch" in h.kinds()
    again = h.restart()  # survives a restart
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 20 * 60_000
    await again.tick()
    assert BotState(h.dir, "live").unsettled() == []
    assert h.last()["decision"] == "settlement_confirmed"


async def test_settlement_all_failed_order_stays_open_and_is_booked_if_confirmed(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = none_failed
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = failed_fill(B)
    for _ in range(8):
        h.clock["t"] += 2 * 60_000
        await h.engine.tick()
    assert h.state.position(T1, "1001") is None
    po = h.state.pending_orders()
    assert len(po) == 1 and po[0]["orderId"] == "o1"  # not given up after 5 minutes
    assert h.state.reserved_usdc() > 0
    assert "confirmed_no_fill" not in h.kinds()
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"]) == (str(B), str(COST))
    assert h.state.pending_orders() == []
    assert h.last()["decision"] == "late_fill"


async def test_settlement_once_seen_failed_an_empty_lookup_does_not_give_up(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True)
    await h.engine.on_fill(fill(), WS)
    assert h.state.pending_orders()[0].get("sawFailed") is True
    h.ex.raw_fill = True  # the history then shows nothing at all
    for _ in range(8):
        h.clock["t"] += 2 * 60_000
        await h.engine.tick()
    assert [p["orderId"] for p in h.state.pending_orders()] == ["o1"]
    assert "confirmed_no_fill" not in h.kinds()
    h.clock["t"] = NOW + 24 * 3600_000 + 60_000
    await h.engine.tick()
    assert "FAILED" in h.state.pending_orders()[0]["needsReconcile"]


async def test_settlement_late_sell_with_failed_trades_books_them_as_gone(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "none", 0, 0, 0, 0, reason="order couldn't be fully filled", recheck=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.ex.late_fill = TradeFill(shares=11_000_000, usdc=5_390_000, orderIds=["s1"], confirmed=Settled(11_000_000, 5_390_000, 0),
                               failedShares=8_000_000, failedUsdc=3_920_000)
    h.ex.sell_result = filled("s2")
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001") is None
    assert len(h.ex.sells) == 1  # nothing re-sold
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["side"] == "sell" and u[0]["shares"] == str(B)


async def test_settlement_all_confirmed_takes_the_net_shares(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, feeShares=190_000, orderIds=["o1"], confirmed=Settled(B, COST, 190_000))
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.last()["decision"] == "settlement_confirmed"
    assert h.state.position(T1, "1001")["shares"] == "18810000"
    assert h.state.unsettled() == []


async def test_settlement_within_rounding_settles_with_the_exact_figure(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 4_000_000, 1_960_000, 0, 4_000_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.ex.late_fill = confirmed_fill(4_005_000, 1_962_450)
    h.ex.sell_result = filled("s2")
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert "settlement_confirmed" in h.kinds()
    assert h.state.unsettled() == []
    assert [x[1] for x in h.ex.sells] == [19_000_000, 14_995_000]  # the exit sells what is really left


async def test_settlement_unsettled_fill_without_order_id_is_not_booked(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("", "filled", shares, shares * limit // 1_000_000, 0, shares, unconfirmed=True)
    await h.engine.on_fill(fill(), WS)
    assert h.state.position(T1, "1001") is None
    po = h.state.pending_orders()
    assert [p["orderId"] for p in po] == [None] and po[0]["sawMatched"] is True
    assert h.last()["decision"] == "buy_unconfirmed"
    # no look-alike trade shows up: it is not given up as unfilled — after a day the operator decides
    h.ex.late_fill = TradeFill(candidates=[])
    for _ in range(8):
        h.clock["t"] += 2 * 60_000
        await h.engine.tick()
    assert [p["orderId"] for p in h.state.pending_orders()] == [None]
    assert h.state.reserved_usdc() > 0
    h.clock["t"] = NOW + 24 * 3600_000 + 60_000
    await h.engine.tick()
    assert h.state.pending_orders()[0].get("needsReconcile")


async def test_settlement_empty_history_settles_nothing(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 5_000, 2_450, 0, 5_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.ex.raw_fill = True
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert len(h.state.unsettled()) == 1
    assert "settlement_confirmed" not in h.kinds()


async def test_settlement_buy_fewer_net_shares_keeps_its_cost(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, feeShares=190_000, orderIds=["o1"], confirmed=Settled(B, COST, 190_000))
    h.clock["t"] += 1_000
    await h.engine.tick()
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"]) == ("18810000", str(COST))


async def test_settlement_expired_buy_released_with_more_adds_them(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=4_000_000, usdc=2_040_000, orderIds=["o1"], confirmed=Settled(4_000_000, 2_040_000, 0),
                               failedShares=15_000_000, failedUsdc=7_650_000)
    h.clock["t"] = NOW + 25 * 3600_000
    await h.engine.tick()
    u = h.state.unsettled()
    assert u[0]["expired"] is True
    with pytest.raises(RuntimeError, match="--usdc"):
        await h.engine.release_settlement(u[0]["key"], B)
    await h.engine.release_settlement(u[0]["key"], B, COST)
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"]) == (str(B), str(COST))


async def test_settlement_sell_logs_what_was_seen_sold(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19 at 0.51, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 10_000_000, 5_000_000, 0, 10_000_000, unconfirmed=True,
                                                          observed=(4_000_000, 2_000_000))
    await h.engine.on_fill(fill(side="SELL"), WS)
    d = h.last()
    assert (d["decision"], d["shares"], d["usdc"], d["bookedOff"], d["pnl"]) == ("sold", 4, "$2.00", 10, "$-0.04")
    assert h.state.position(T1, "1001")["shares"] == "9000000"


async def test_settlement_buy_other_usdc_moves_the_cost(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = confirmed_fill(B, COST - 190_000)
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["costUsdc"] == str(COST - 190_000)


async def test_settlement_no_new_position_while_the_last_sell_settles(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = unconfirmed("s1")
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.state.position(T1, "1001") is None
    await h.engine.on_fill(fill(), WS)  # the target buys again before our SELL settled
    assert h.last()["decision"] == "skipped_order_unconfirmed"
    assert len(h.ex.buys) == 1


async def test_settlement_resolved_market_takes_its_watches(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.market_ = Market("CID", "Will it?", True, True, True, "2026-12-31T00:00:00Z", [Token("1001", "Yes", winner=True)])
    await h.engine.sweep_settled()
    assert h.state.positions() == []
    # the BUY may still spend its reservation: it stays watched, but brings no shares into a resolved market
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["marketClosed"] is True
    h.ex.late_fill = confirmed_fill(25_000_000, 12_750_000)
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.state.positions() == []


async def test_settlement_buy_settling_with_its_position_sold_holds_the_outcome(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    await h.engine.on_fill(fill(side="SELL"), WS)  # the 4 are sold
    assert h.state.position(T1, "1001") is None
    h.ex.buy_result = unconfirmed("o2")
    await h.engine.on_fill(fill(), WS)
    assert h.last()["decision"] == "skipped_order_unconfirmed"
    assert len(h.ex.buys) == 1


async def test_settlement_matched_without_figures_is_not_booked_nor_given_up(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="matched_amount_unknown", recheck=True, sawMatched=True)
    await h.engine.on_fill(fill(), WS)
    assert h.state.position(T1, "1001") is None
    h.ex.raw_fill = True
    for _ in range(8):
        h.clock["t"] += 2 * 60_000
        await h.engine.tick()
    assert [p["orderId"] for p in h.state.pending_orders()] == ["o1"]
    h.ex.raw_fill = False
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == str(B)


async def test_settlement_history_short_after_grace_is_not_settled(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = confirmed_fill(4_000_000, 2_040_000)
    h.clock["t"] = NOW + 5 * 60_000 + 1
    await h.engine.tick()
    assert "settlement_confirmed" not in h.kinds()
    m = next(d for d in h.decisions() if d["decision"] == "settlement_mismatch")
    assert (m["booked"], m["confirmed"]) == (4, 4)
    assert len(h.state.unsettled()) == 1


async def test_settlement_sell_seen_failed_then_partial_history_books_all_seen_as_gone(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True, seenShares=B)
    await h.engine.on_fill(fill(side="SELL"), WS)
    po = h.state.pending_orders()
    assert po[0].get("sawFailed") is True and po[0].get("seenShares") == str(B)
    h.ex.late_fill = TradeFill(shares=4_000_000, usdc=1_960_000, orderIds=["s1"])  # only 4, CONFIRMED
    h.ex.sell_result = filled("s2")
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001") is None
    assert len(h.ex.sells) == 1  # nothing re-sold
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["side"] == "sell" and u[0]["shares"] == str(B) and u[0]["toldShares"] == "0"


async def test_settlement_partial_buy_keeps_the_rest_of_its_reservation(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    assert h.state.reserved_usdc() == COST - 2_040_000  # 19 × 0.51 reserved, 4 × 0.51 booked
    h.ex.late_fill = confirmed_fill(4_000_000, 2_040_000)
    h.clock["t"] = NOW + 24 * 3600_000 + 60_000
    await h.engine.tick()
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["expired"] is True  # a day on: still held, for the operator
    assert h.state.reserved_usdc() == COST - 2_040_000
    await h.engine.release_settlement(u[0]["key"], 4_000_000)
    assert h.state.unsettled() == []
    assert h.state.reserved_usdc() == 0


async def test_settlement_exit_waits_while_its_last_sell_is_settling(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 10_000_000, 10_000_000 * limit // 1_000_000, 0, 10_000_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.state.position(T1, "1001")["shares"] == "9000000"
    h.ex.sell_result = filled("s2")
    h.ex.raw_fill = True
    h.ex.late_fill = TradeFill(shares=10_000_000, usdc=4_900_000, orderIds=["s1"])  # MATCHED
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert len(h.ex.sells) == 1  # still settling: no second SELL
    h.ex.late_fill = confirmed_fill(10_000_000, 4_900_000)
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert [x[1] for x in h.ex.sells] == [19_000_000, 9_000_000]


async def test_settlement_watch_remembers_the_most_it_saw(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=4_000_000, usdc=2_040_000, orderIds=["o1"], confirmed=Settled(4_000_000, 2_040_000, 0),
                               failedShares=6_000_000, failedUsdc=3_060_000)
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.state.unsettled()[0]["observedShares"] == "10000000"
    h.ex.late_fill = confirmed_fill(4_000_000, 2_040_000)
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert "settlement_confirmed" not in h.kinds()
    assert len(h.state.unsettled()) == 1


async def test_settlement_total_unknown_needs_the_whole_order(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "filled", shares, shares * limit // 1_000_000, 0, shares, unconfirmed=True, totalUnknown=True)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = confirmed_fill(B, COST)  # all 19 the order asked for
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.state.unsettled() == []
    assert h.last()["decision"] == "settlement_confirmed"


async def test_settlement_total_unknown_part_stays_held_for_the_operator(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "filled", 4_000_000, 2_040_000, 0, 4_000_000, unconfirmed=True, totalUnknown=True)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = confirmed_fill(4_000_000, 2_040_000)  # 4 of 19: the rest may simply not show yet
    h.clock["t"] = NOW + 6 * 60_000
    await h.engine.tick()
    assert len(h.state.unsettled()) == 1
    assert "settlement_confirmed" not in h.kinds()
    h.clock["t"] = NOW + 25 * 3600_000
    await h.engine.tick()
    assert h.state.unsettled()[0]["expired"] is True


async def test_settlement_buy_released_with_fewer_takes_the_rest_off(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=4_000_000, usdc=2_040_000, orderIds=["o1"], confirmed=Settled(4_000_000, 2_040_000, 0),
                               failedShares=15_000_000, failedUsdc=7_650_000)
    h.clock["t"] = NOW + 25 * 3600_000
    await h.engine.tick()
    with pytest.raises(RuntimeError, match="seen CONFIRMED"):  # $2.04 was
        await h.engine.release_settlement(h.state.unsettled()[0]["key"], 4_000_000, 0)
    await h.engine.release_settlement(h.state.unsettled()[0]["key"], 4_000_000, 2_040_000)
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"]) == ("4000000", "2040000")


async def test_settlement_other_targets_buy_booked_short_is_not_ours(tmp_path):
    h = H(tmp_path, LIVE, targets=[T1, T2])
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(entityId=T2), WS)  # T2: 4 booked of a 19-share order
    h.ex.buy_result = filled("o9")
    await h.engine.on_fill(fill(entityId=T1), WS)  # T1: 19, settled
    h.ex.balance = 38_000_000  # T1's 19 + all 19 of T2's order
    await h.engine.on_fill(fill(entityId=T1, side="SELL"), WS)
    assert [x[1] for x in h.ex.sells] == [19_000_000]  # T1's own 19, not 34


async def test_settlement_release_same_shares_other_price(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.raw_fill = True
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"])  # MATCHED for a day
    h.clock["t"] = NOW + 25 * 3600_000
    await h.engine.tick()
    day = datetime.fromtimestamp(h.clock["t"] / 1000, timezone.utc)
    spent = h.state.spent_today(day)
    key = h.state.unsettled()[0]["key"]
    with pytest.raises(RuntimeError, match=r"could cost at most \$9\.70"):  # 19 at the 0.51 limit
        await h.engine.release_settlement(key, B, COST * 100)
    await h.engine.release_settlement(key, B, COST - 1_000_000)
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"]) == (str(B), str(COST - 1_000_000))
    assert h.state.spent_today(day) - spent == 0  # the spend never goes back down


async def test_settlement_other_targets_pending_buy_is_not_ours(tmp_path):
    h = H(tmp_path, LIVE, targets=[T1, T2])
    await h.engine.on_fill(fill(entityId=T1), WS)
    await h.engine.on_fill(fill(entityId=T1), WS)  # T1: 38 on the books
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o2", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True)
    await h.engine.on_fill(fill(entityId=T2), WS)  # T2's order: seen FAILED, still open
    h.ex.balance = 38_000_000  # 19 of them are T2's: its order has turned CONFIRMED on chain already
    await h.engine.on_fill(fill(entityId=T1, side="SELL"), WS)
    assert [x[1] for x in h.ex.sells] == [19_000_000]


async def test_settlement_buy_confirmed_cheaper_moves_cost_down(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = confirmed_fill(10_000_000, 1_500_000)  # more shares, for less money
    h.clock["t"] += 1_000
    await h.engine.tick()
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"]) == ("10000000", "1500000")


async def test_settlement_exit_waits_for_another_targets_buy(tmp_path):
    h = H(tmp_path, LIVE, targets=[T1, T2])
    await h.engine.on_fill(fill(entityId=T2), WS)  # T2: 19, settled
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(entityId=T1), WS)  # T1: 19 booked, not in the wallet yet
    h.ex.balance = 19_000_000  # only T2's
    h.ex.raw_fill = True
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"])  # T1's still MATCHED
    await h.engine.on_fill(fill(entityId=T2, side="SELL"), WS)
    for _ in range(8):
        h.clock["t"] += 3 * 60_000
        await h.engine.tick()
    assert "exit_retry_other_buy_settling" in h.kinds()
    assert "exit_blocked_reconcile" not in h.kinds()
    assert any(e["target"] == T2 for e in h.state.pending_exits())


async def test_settlement_resolved_market_takes_watches_without_a_position(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.sell_result = unconfirmed("s1")
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.state.positions() == []
    h.ex.market_ = Market("CID", "Will it?", True, True, True, "2026-12-31T00:00:00Z", [Token("1001", "Yes")])
    await h.engine.sweep_settled()
    # still watched — a SELL that fails leaves the winning shares in the wallet — but no exit is left waiting on it
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["side"] == "sell" and u[0]["marketClosed"] is True
    assert h.state.pending_exits() == []


async def test_settlement_sell_usdc_difference_is_reported_and_holds_nothing_up(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 10_000_000, 4_900_000, 0, 10_000_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.ex.sell_result = filled("s2")
    h.ex.late_fill = confirmed_fill(10_000_000, 4_400_000)
    h.clock["t"] += 60_000
    await h.engine.tick()
    d = next(x for x in h.decisions() if x["decision"] == "settlement_confirmed")
    assert (d["bookedUsdc"], d["confirmedUsdc"]) == ("$4.90", "$4.40")
    assert [x[1] for x in h.ex.sells] == [19_000_000, 9_000_000]


async def test_settlement_buy_that_cost_more_counts_the_difference(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    day = datetime.fromtimestamp(NOW / 1000, timezone.utc)
    before = h.state.spent_today(day)
    h.ex.late_fill = confirmed_fill(B, COST + 190_000)
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.last()["decision"] == "settlement_confirmed" and h.last()["confirmedUsdc"] == "$9.88"
    assert h.state.spent_today(day) - before == 190_000


async def test_settlement_other_targets_unsettled_sale_is_not_ours(tmp_path):
    h = H(tmp_path, LIVE, targets=[T1, T2])
    await h.engine.on_fill(fill(entityId=T1), WS)  # T1: 19, settled
    await h.engine.on_fill(fill(entityId=T2), WS)  # T2: 19 booked …
    h.ex.sell_result = unconfirmed("s1")
    await h.engine.on_fill(fill(entityId=T1, side="SELL"), WS)  # T1 sells its 19: matched, not settled
    h.ex.balance = 19_000_000  # … but only T1's 19 are in the wallet (T2's never arrived)
    h.ex.sell_result = filled("s2")
    await h.engine.on_fill(fill(entityId=T2, side="SELL"), WS)
    assert len(h.ex.sells) == 1  # T1's 19 are not T2's to sell
    assert "exit_retry_other_sale_settling" in h.kinds()
    # T2's exit waits, not given up — and T1's stays until its own SELL has settled
    assert sorted(e["target"] for e in h.state.pending_exits()) == sorted([T1, T2])


async def test_settlement_only_an_expired_sell_is_released_and_extra_sold_comes_off(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    with pytest.raises(RuntimeError, match="only a fill unsettled"):
        await h.engine.release_settlement(h.state.unsettled()[0]["key"], 0)  # still being looked up
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 1_000
    await h.engine.tick()  # settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 4_000_000, 1_960_000, 0, 4_000_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    key = h.state.unsettled()[0]["key"]
    with pytest.raises(RuntimeError, match="only a fill unsettled"):
        await h.engine.release_settlement(key, 0)  # still being looked up
    h.ex.late_fill = TradeFill(shares=4_000_000, usdc=1_960_000, orderIds=["s1"], confirmed=Settled(4_000_000, 1_960_000, 0),
                               failedShares=6_000_000, failedUsdc=2_940_000)
    h.clock["t"] = NOW + 25 * 3600_000
    await h.engine.tick()  # a day later: 6 still FAILED
    u = h.state.unsettled()
    assert len(u) == 1 and u[0]["key"] == key and u[0]["expired"] is True
    assert h.state.position(T1, "1001")["shares"] == "15000000"
    with pytest.raises(RuntimeError, match="cannot have settled"):
        await h.engine.release_settlement(key, 100_000_000)
    with pytest.raises(RuntimeError, match="seen CONFIRMED"):  # 4 were
        await h.engine.release_settlement(key, 1_000_000)
    assert len(h.state.unsettled()) == 1
    await h.engine.release_settlement(key, 10_000_000)  # it really sold 10
    assert h.state.position(T1, "1001")["shares"] == "9000000"
    assert h.state.unsettled() == []


async def test_settlement_booked_buy_settling_keeps_the_exit_alive(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.balance = 0  # not in the wallet yet
    h.ex.raw_fill = True
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"])  # MATCHED
    await h.engine.on_fill(fill(side="SELL"), WS)
    for _ in range(8):  # well past the low-balance limit
        h.clock["t"] += 3 * 60_000
        await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == str(B)
    assert len(h.state.pending_exits()) == 1
    assert "exit_no_balance" not in h.kinds()
    h.ex.late_fill = confirmed_fill(B, COST)
    h.ex.balance = B
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    assert [x[1] for x in h.ex.sells] == [B]


async def test_settlement_failed_for_a_day_goes_to_the_operator(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = none_failed
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = failed_fill(B)
    h.clock["t"] = NOW + 24 * 3600_000 + 60_000
    await h.engine.tick()
    po = h.state.pending_orders()
    assert len(po) == 1 and "FAILED to settle" in po[0]["needsReconcile"]


async def test_settlement_partial_history_waits_inside_the_grace_period(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)
    u = h.state.unsettled()
    assert u[0]["shares"] == "4000000" and u[0]["toldShares"] == str(B)
    h.ex.late_fill = confirmed_fill(4_000_000, 2_040_000)
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert len(h.state.unsettled()) == 1  # 4 seen, 19 said: wait
    day = datetime.fromtimestamp(NOW / 1000, timezone.utc)
    spent = h.state.spent_today(day)
    h.ex.late_fill = confirmed_fill(B, COST)  # the rest shows up, CONFIRMED (final): the books follow it up
    h.clock["t"] = NOW + 5 * 60_000 + 1
    await h.engine.tick()
    m = next(d for d in h.decisions() if d["decision"] == "settlement_booked_more")
    assert (m["booked"], m["confirmed"]) == (4, 19)
    p = h.state.position(T1, "1001")
    assert (p["shares"], p["costUsdc"], p["buyCount"]) == (str(B), str(COST), 1)
    assert h.state.spent_today(day) - spent == COST - 2_040_000
    assert h.state.unsettled() == []
    assert h.state.reserved_usdc() == 0


async def test_settlement_sell_confirmed_more_takes_the_rest_off(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)  # 19, settled
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 4_000_000, 1_960_000, 0, 4_000_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.state.position(T1, "1001")["shares"] == "15000000"
    h.ex.late_fill = confirmed_fill(10_000_000, 4_900_000)
    h.ex.sell_result = filled("s2")
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert "settlement_booked_more" in h.kinds()
    assert h.state.unsettled() == []
    assert [x[1] for x in h.ex.sells] == [19_000_000, 9_000_000]  # the exit sells what is really left


async def test_settlement_order_seen_matched_is_not_the_operators_yet(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True)
    await h.engine.on_fill(fill(), WS)
    key = h.state.pending_orders()[0]["key"]
    with pytest.raises(RuntimeError, match="still being followed"):
        await h.engine.reconcile(key, None)
    h.ex.late_fill = failed_fill(B)
    h.clock["t"] = NOW + 25 * 3600_000
    await h.engine.tick()  # a day on: handed over
    await h.engine.reconcile(key, None)
    assert h.state.pending_orders() == []


async def test_settlement_legacy_gateway_partial_is_booked_without_watch(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.sell_result = killed("s9")
    await h.engine.on_fill(fill(side="SELL"), WS)

    async def legacy(*a, **k):
        return TradeFill(shares=4_000_000, usdc=1_960_000, orderIds=["s9"])
    h.ex.fills_of = legacy
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == "15000000"
    assert h.state.unsettled() == []


async def test_settlement_gateway_without_settlement_is_read_as_settled(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = killed("o9")

    async def legacy(*a, **k):
        return TradeFill(shares=B, usdc=COST, orderIds=["o9"])  # no `confirmed`: written before 1.1.0
    await h.engine.on_fill(fill(), WS)
    h.ex.fills_of = legacy
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == str(B)
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.unsettled() == []


async def test_settlement_daily_spend_counts_each_order_once(tmp_path):
    h = H(tmp_path, LIVE)
    day = datetime.fromtimestamp(NOW / 1000, timezone.utc)
    before = h.state.spent_today(day)
    h.ex.buy_result = unconfirmed("o1", told=B, shares_override=4_000_000)
    await h.engine.on_fill(fill(), WS)  # 4 booked for $2.04
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"], confirmed=Settled(10_000_000, 1_500_000, 0))
    h.clock["t"] += 1_000
    await h.engine.tick()  # 10 CONFIRMED for less: nothing more spent
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 60_000
    await h.engine.tick()  # all 19 for $9.69
    assert h.state.spent_today(day) - before == COST


async def test_settlement_sell_a_rounding_less_leaves_the_crumb_off(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 19_000_000, 9_310_000, 0, 19_000_000, unconfirmed=True)
    await h.engine.on_fill(fill(side="SELL"), WS)
    h.ex.late_fill = confirmed_fill(18_995_000, 9_307_550)
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert "settlement_confirmed" in h.kinds()
    assert h.state.positions() == []


async def test_settlement_signed_order_smaller_than_asked_is_its_size(tmp_path):
    h = H(tmp_path, LIVE)
    await h.engine.on_fill(fill(), WS)
    h.ex.sell_result = lambda shares, limit: OrderOutcome("s1", "filled", 18_990_000, 9_305_100, 0, 18_990_000, unconfirmed=True, totalUnknown=True,
                                                          sentShares=18_990_000)
    await h.engine.on_fill(fill(side="SELL"), WS)
    assert h.state.unsettled()[0]["askedShares"] == "18990000"
    h.ex.late_fill = confirmed_fill(18_990_000, 9_305_100)
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert "settlement_confirmed" in h.kinds()  # the whole signed order CONFIRMED


async def test_settlement_failed_crumb_is_not_rounded_away(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"], confirmed=Settled(B, COST, 0), failedShares=9_000, failedUsdc=4_590)
    h.clock["t"] += 1_000
    await h.engine.tick()
    h.ex.late_fill = confirmed_fill(B, COST)  # the FAILED crumb is gone from the next lookup
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert "settlement_confirmed" not in h.kinds()
    assert h.state.unsettled()[0]["observedShares"] == str(B + 9_000)


async def test_settlement_pending_history_carries_into_the_watch(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True, toldShares=B)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = failed_fill(B + 9_000)
    h.clock["t"] += 60_000
    await h.engine.tick()  # all FAILED: 19.009 seen
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()  # 19 CONFIRMED: booked late
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    assert h.state.unsettled()[0]["observedShares"] == str(B + 9_000)
    assert "settlement_confirmed" not in h.kinds()


async def test_settlement_after_failed_only_confirmed_is_booked(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True, observedShares=B)
    await h.engine.on_fill(fill(), WS)
    assert h.state.pending_orders()[0]["observedShares"] == str(B)
    h.ex.raw_fill = True
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"])  # MATCHED again
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001") is None
    assert len(h.state.pending_orders()) == 1
    h.ex.raw_fill = False
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == str(B)


async def test_settlement_empty_lookup_does_not_mark_matched_order_failed(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="matched_amount_unknown", recheck=True, sawMatched=True)
    await h.engine.on_fill(fill(), WS)
    h.ex.raw_fill = True
    h.clock["t"] += 60_000
    await h.engine.tick()  # empty history
    assert not h.state.pending_orders()[0].get("sawFailed")
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"])  # MATCHED
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == str(B)


async def test_settlement_after_failed_buy_books_only_confirmed(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = lambda shares, limit: OrderOutcome("o1", "none", 0, 0, 0, 0, reason="settlement_failed", recheck=True, sawFailed=True)
    await h.engine.on_fill(fill(), WS)
    h.ex.late_fill = TradeFill(shares=B, usdc=COST, orderIds=["o1"], confirmed=Settled(4_000_000, 2_040_000, 0))  # 4 CONFIRMED, 15 MATCHED
    h.clock["t"] += 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == "4000000"
    h.ex.late_fill = confirmed_fill(B, COST)
    h.clock["t"] += 10 * 60_000
    await h.engine.tick()
    assert h.state.position(T1, "1001")["shares"] == str(B)


async def test_settlement_other_targets_sale_being_checked_keeps_exit_alive(tmp_path):
    h = H(tmp_path, LIVE, targets=[T1, T2])
    await h.engine.on_fill(fill(entityId=T1), WS)  # T1: 19
    await h.engine.on_fill(fill(entityId=T2), WS)  # T2: 19
    h.state.add_unsettled({"key": "kA", "side": "sell", "orderId": "sA", "target": T1, "tokenId": "1001", "conditionId": "CID", "sinceMs": NOW,
                           "shares": "4000000", "netShares": "4000000", "usdc": "1960000", "toldShares": "0", "confirmedShares": "4000000",
                           "totalUnknown": True, "askedShares": "19000000", "bookedAt": NOW, "attempts": 0, "nextAt": NOW + 3600_000})
    h.ex.balance = 19_000_000  # T1's books still say 19 though it sold more: T2 reads 0
    await h.engine.on_fill(fill(entityId=T2, side="SELL"), WS)
    for _ in range(8):
        h.clock["t"] += 3 * 60_000
        await h.engine.tick()
    assert "exit_blocked_reconcile" not in h.kinds()
    assert any(e["target"] == T2 for e in h.state.pending_exits())


async def test_settlement_lookups_per_tick_are_capped(tmp_path):
    h = H(tmp_path, LIVE)
    for i in range(7):
        h.state.add_unsettled({"key": f"k{i}", "side": "buy", "orderId": f"o{i}", "target": T1, "tokenId": "1001", "conditionId": "CID", "sinceMs": NOW,
                               "shares": "1000000", "netShares": "1000000", "usdc": "500000", "toldShares": "0", "bookedAt": NOW, "attempts": 0, "nextAt": NOW - i})
    h.clock["t"] = NOW + 1
    await h.engine.tick()
    assert h.ex.fills_calls == ["o6", "o5", "o4", "o3", "o2"]


async def test_settlement_lookups_failing_past_grace_are_reported(tmp_path):
    h = H(tmp_path, LIVE)
    h.ex.buy_result = unconfirmed("o1")
    await h.engine.on_fill(fill(), WS)

    async def down(*a, **k):
        raise RuntimeError("CLOB down")
    h.ex.fills_of = down
    h.clock["t"] += 1_000
    await h.engine.tick()
    assert "settlement_unverified_yet" not in h.kinds()
    h.clock["t"] = NOW + 5 * 60_000 + 1
    await h.engine.tick()
    h.clock["t"] += 20 * 60_000
    await h.engine.tick()
    assert h.kinds().count("settlement_unverified_yet") == 1
    assert len(h.state.unsettled()) == 1
