"""The bot's own memory: open positions, what it already decided, orders and exits still in flight, today's spend.
Same file format as the Node bot (state.<mode>.json, decisions.<mode>.jsonl, lock.<mode>) — the two implementations
can take over each other's data directory, and exclude each other while running."""
from __future__ import annotations

import json
import os
import socket
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from . import __version__
from .files import RotatingFile
from .secrets import redact

MAX_REMEMBERED = 20_000
# a busy trader yields thousands of decisions a day: keep the newest ~120 MB
DECISIONS_MAX_BYTES = 20 * 1024 * 1024


def pos_key(target: str, token_id: str) -> str:
    return f"{target}|{token_id}"


def _iso(dt: Optional[datetime] = None) -> str:
    dt = dt or datetime.now(timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _day(now: Optional[datetime]) -> str:
    return (now or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime("%Y-%m-%d")


def _trim(lst: list[str], index: set[str]) -> None:
    if len(lst) <= MAX_REMEMBERED:
        return
    cut = len(lst) - MAX_REMEMBERED
    for x in lst[:cut]:
        index.discard(x)
    del lst[:cut]


class BotState:
    """Positions (keyed per target: target A's SELL never sells what we bought following target B; amounts are
    micro-unit strings); pending orders — written BEFORE an order is sent (orderId None until answered) and removed
    only once its fill or absence is established; pending exits — a target left and we still have to."""

    def __init__(self, directory: str, mode: str) -> None:
        d = Path(directory)
        d.mkdir(parents=True, exist_ok=True)
        self.file = d / f"state.{mode}.json"
        self.decisions_file = d / f"decisions.{mode}.jsonl"
        self._decisions = RotatingFile(self.decisions_file, DECISIONS_MAX_BYTES, 5)
        raw: dict[str, Any] = json.loads(self.file.read_text("utf8")) if self.file.exists() else {}
        self.data: dict[str, Any] = {
            "version": 1,
            "positions": raw.get("positions") or {},
            "processed": raw.get("processed") or [],
            "handledTx": raw.get("handledTx") or [],
            "spend": raw.get("spend") or {"day": "", "usdc": "0"},
            "pendingOrders": raw.get("pendingOrders") or [],
            "pendingExits": raw.get("pendingExits") or [],
            "bookedOrderIds": raw.get("bookedOrderIds") or [],
            # fills booked before Polymarket CONFIRMED them on chain (same records as the Node bot's UnsettledFill)
            "unsettled": raw.get("unsettled") or [],
            # from 1.1.1 a BUY's reservation holds its pUSD taker fee too: a file without this mark gets the fee added once
            "feeReserved": True,
        }
        # a BUY watch from before 1.1.1 does not know how much of it the position holds: at most its shares, at most the
        # position — from here on every sale scales it
        # (several of one position share what it holds in proportion — as average cost shares out a sale — never more in all)
        total: dict[str, int] = {}
        for u in self.data["unsettled"]:
            if u.get("side") == "buy" and u.get("heldShares") is None and not u.get("marketClosed"):
                k = pos_key(u["target"], u["tokenId"])
                total[k] = total.get(k, 0) + int(u.get("netShares") or u["shares"])

        def held_of(u: dict[str, Any]) -> dict[str, Any]:
            if u.get("side") != "buy" or u.get("heldShares") is not None:
                return u
            k = pos_key(u["target"], u["tokenId"])
            pos = self.data["positions"].get(k)
            ours = int(u.get("netShares") or u["shares"])
            has = int(pos["shares"]) if pos and not u.get("marketClosed") else 0
            s_all = total.get(k, ours)
            mine = ours * has // s_all if s_all > has and s_all > 0 else ours
            # (and no fee of it booked yet: 1.1.0 booked none)
            return {**u, "heldShares": str(mine), "uncoveredHeld": str(mine)}
        self.data["unsettled"] = [held_of(u) for u in self.data["unsettled"]]
        # written before 1.1.1: BUYs still in flight reserved their price only — the most their fee can be is added (once:
        # the mark goes into the file with the next save, and until then the file is unchanged, so a rerun adds the same)
        if self.file.exists() and not raw.get("feeReserved"):
            from .polymarket import MAX_TAKER_FEE, taker_fee_bound

            def fee(shares: Any, limit: Any) -> int:
                return taker_fee_bound(int(shares), int(limit), MAX_TAKER_FEE) if shares and limit else 0
            self.data["pendingOrders"] = [
                {**p, "reserveUsdc": str(int(p["reserveUsdc"]) + fee(p.get("shares"), p.get("limit")))}
                if p.get("side") == "buy" and p.get("reserveUsdc") is not None else p
                for p in self.data["pendingOrders"]]
            self.data["unsettled"] = [
                {**u, "reserveUsdc": str(int(u.get("reserveUsdc") or 0) + fee(u.get("askedShares") or u.get("shares"), u.get("limit")))}
                if u.get("side") == "buy" else u
                for u in self.data["unsettled"]]
        # a file no release since redaction wrote: the reasons in it may quote a credential no one here knows any more
        if self.file.exists() and "writtenBy" not in raw:
            self.data["pendingOrders"] = [{**p, "needsReconcileUnredacted": True} if p.get("needsReconcile") else p
                                          for p in self.data["pendingOrders"]]
        # fail closed on a record that lacks what the reconciliation needs: never read a missing amount as 0
        self.data["pendingOrders"] = [
            p if p.get("needsReconcile") or (p.get("shares") and p.get("limit") and p.get("reserveUsdc") is not None)
            else {**p, "needsReconcile": "written by an older build: the size and limit that were sent are unknown"}
            for p in self.data["pendingOrders"]
        ]
        self._processed = set(self.data["processed"])
        self._handled_tx = set(self.data["handledTx"])
        self._booked = set(self.data["bookedOrderIds"])

    def save(self) -> None:
        _trim(self.data["processed"], self._processed)
        _trim(self.data["handledTx"], self._handled_tx)
        _trim(self.data["bookedOrderIds"], self._booked)
        tmp = self.file.with_name(self.file.name + ".tmp")
        # the reasons kept on unfinished orders quote exchange errors: no credential they echo may land in the file
        # writtenBy: the release that last wrote the file — from 0.1.4 every free-text field is redacted before it is written
        out = {**self.data, "writtenBy": __version__, "pendingOrders": redact(self.data["pendingOrders"]), "pendingExits": redact(self.data["pendingExits"])}
        tmp.write_text(json.dumps(out, indent=1))
        os.replace(tmp, self.file)

    def is_processed(self, event_id: str) -> bool:
        return event_id in self._processed

    def mark_processed(self, event_id: str) -> None:
        if event_id in self._processed:
            return
        self._processed.add(event_id)
        self.data["processed"].append(event_id)

    def is_handled_tx(self, key: str) -> bool:
        return key in self._handled_tx

    def mark_handled_tx(self, key: str) -> None:
        if key in self._handled_tx:
            return
        self._handled_tx.add(key)
        self.data["handledTx"].append(key)

    def is_booked(self, order_id: str) -> bool:
        return order_id.lower() in self._booked

    def mark_booked(self, order_id: str) -> None:
        oid = (order_id or "").lower()
        if not oid or oid in self._booked:
            return
        self._booked.add(oid)
        self.data["bookedOrderIds"].append(oid)

    def position(self, target: str, token_id: str) -> Optional[dict[str, Any]]:
        return self.data["positions"].get(pos_key(target, token_id))

    def positions(self) -> list[dict[str, Any]]:
        return list(self.data["positions"].values())

    def shares_held_by_others(self, target: str, token_id: str) -> int:
        """shares of this token booked to targets other than `target`"""
        return sum(int(p["shares"]) for p in self.positions() if p["tokenId"] == token_id and p["target"] != target)

    def add_buy(self, p: dict[str, Any], shares: int, usdc: int) -> dict[str, Any]:
        key = pos_key(p["target"], p["tokenId"])
        cur = self.data["positions"].get(key)
        if cur:
            nxt = {**cur, "shares": str(int(cur["shares"]) + shares), "costUsdc": str(int(cur["costUsdc"]) + usdc), "buyCount": cur["buyCount"] + 1}
        else:
            nxt = {**{k: v for k, v in p.items() if v is not None}, "shares": str(shares), "costUsdc": str(usdc), "buyCount": 1, "openedAt": _iso()}
        self.data["positions"][key] = nxt
        return nxt

    def reduce(self, target: str, token_id: str, shares: int) -> None:
        """Reduce by what was sold; the position is dropped once nothing sellable is left."""
        key = pos_key(target, token_id)
        cur = self.data["positions"].get(key)
        if not cur:
            return
        held = int(cur["shares"])
        left = held - shares
        self._scale_held(target, token_id, 0 if left <= 100 else left, held)
        if left <= 100:  # < 1e-4 share: dust
            del self.data["positions"][key]
            return
        cost = int(cur["costUsdc"]) * left // held  # the remaining position keeps its average price
        self.data["positions"][key] = {**cur, "shares": str(left), "costUsdc": str(cost)}

    def add_confirmed(self, p: dict[str, Any], shares: int, usdc: int) -> None:
        """Shares CONFIRMED beyond what a BUY booked: they are ours for good (CONFIRMED is final) — added to the position
        without counting as another buy. Opens the position again if an exit has closed it meanwhile."""
        key = pos_key(p["target"], p["tokenId"])
        cur = self.data["positions"].get(key)
        # fewer shares for the same money (BUY fees come in shares): the cost stays — it was paid
        left = (int(cur["shares"]) if cur else 0) + shares
        if left <= 100:
            # (emptied: no BUY still settling holds any of it any more — a new position later is not theirs)
            self._scale_held(p["target"], p["tokenId"], 0, 1)
            self.data["positions"].pop(key, None)
            return
        cost = max((int(cur["costUsdc"]) if cur else 0) + usdc, 0)
        if cur:
            self.data["positions"][key] = {**cur, "shares": str(left), "costUsdc": str(cost)}
        else:
            self.data["positions"][key] = {**{k: v for k, v in p.items() if v is not None}, "shares": str(left), "costUsdc": str(cost),
                                           "buyCount": 1, "openedAt": _iso()}
        # shares taken off (they never came): the BUYs still settling cannot hold more of it, together, than it has
        if shares < 0:
            held = sum(int(u["heldShares"]) for u in self.data["unsettled"]
                       if u.get("side") == "buy" and u.get("heldShares") is not None and u.get("target") == p["target"] and u.get("tokenId") == p["tokenId"])
            if held > left:
                self._scale_held(p["target"], p["tokenId"], left, held)

    def add_cost(self, target: str, token_id: str, usdc: int) -> None:
        """Move a position's cost basis by what a settled BUY really cost against what was booked (never below 0)."""
        key = pos_key(target, token_id)
        cur = self.data["positions"].get(key)
        if cur:
            self.data["positions"][key] = {**cur, "costUsdc": str(max(int(cur["costUsdc"]) + usdc, 0))}

    def drop(self, target: str, token_id: str) -> None:
        self._scale_held(target, token_id, 0, 1)
        self.data["positions"].pop(pos_key(target, token_id), None)

    def _scale_held(self, target: str, token_id: str, num: int, den: int) -> None:
        """a sale (or a drop) of the position: the BUYs still settling keep that much of what they put in, as its cost does
        (heldShares — of a BUY's shares, how many the position still holds at average cost)"""
        self.data["unsettled"] = [
            {**u, "heldShares": str(int(u["heldShares"]) * num // den),
             **({"uncoveredHeld": str(int(u["uncoveredHeld"]) * num // den)} if u.get("uncoveredHeld") is not None else {})}
            if u.get("side") == "buy" and u.get("heldShares") is not None and u.get("target") == target and u.get("tokenId") == token_id else u
            for u in self.data["unsettled"]]

    # ── orders whose result is not known yet
    def pending_orders(self) -> list[dict[str, Any]]:
        return self.data["pendingOrders"]

    def reserved_usdc(self) -> int:
        """USDC reserved by BUYs whose outcome is not known yet (held against the daily cap) — a booked BUY still being
        settled included: what it may yet spend beyond what was booked"""
        return sum(int(p["reserveUsdc"]) for p in self.data["pendingOrders"] if p["side"] == "buy" and p.get("reserveUsdc")) \
            + sum(int(u["reserveUsdc"]) for u in self.data["unsettled"] if u["side"] == "buy" and u.get("reserveUsdc"))

    def has_unknown_reservation(self) -> bool:
        """a BUY whose reservation is unknown: the caps cannot be computed, so no new BUY may go out"""
        return any(p["side"] == "buy" and not p.get("reserveUsdc") for p in self.data["pendingOrders"])

    def open_outcomes(self) -> list[dict[str, str]]:
        """(target, token) pairs that are open or may be about to be: booked positions plus unconfirmed BUYs"""
        seen: set[str] = set()
        out: list[dict[str, str]] = []
        # a booked BUY still being settled may yet bring (more) shares: it holds its slot even when its position is empty
        for x in self.positions() + [p for p in self.data["pendingOrders"] if p["side"] == "buy"] + [u for u in self.data["unsettled"] if u["side"] == "buy" and not u.get("marketClosed") and not u.get("sharesSettled")]:
            k = pos_key(x["target"], x["tokenId"])
            if k not in seen:
                seen.add(k)
                out.append({"target": x["target"], "tokenId": x["tokenId"]})
        return out

    def add_pending_order(self, p: dict[str, Any]) -> None:
        self.data["pendingOrders"] = [x for x in self.data["pendingOrders"] if x["key"] != p["key"]] + [p]

    def update_pending_order(self, key: str, **patch: Any) -> None:
        # a reason written now is redacted: the mark that the old one was not goes with it
        fresh = patch.get("needsReconcile") is not None

        def apply(x: dict[str, Any]) -> dict[str, Any]:
            y = {**x, **patch}
            if fresh:
                y.pop("needsReconcileUnredacted", None)
            return y
        self.data["pendingOrders"] = [apply(x) if x["key"] == key else x for x in self.data["pendingOrders"]]

    def remove_pending_order(self, key: str) -> None:
        self.data["pendingOrders"] = [x for x in self.data["pendingOrders"] if x["key"] != key]

    # ── fills booked before they settled on chain: watched and reported, never moved by the bot
    def unsettled(self) -> list[dict[str, Any]]:
        return self.data["unsettled"]

    def unsettled_buy_extra_by_others(self, target: str, token_id: str) -> int:
        """Shares of this token other targets' BUYs still being settled may have brought beyond what they booked (the order's
        size, or what was seen, less what is booked): they may already be in the wallet, and are not ours."""
        n = 0
        for u in self.data["unsettled"]:
            if u["side"] != "buy" or u["tokenId"] != token_id or u["target"] == target or u.get("marketClosed") or u.get("sharesSettled"):
                continue
            # against what the books carry: the net shares
            n += max(max(int(u.get("askedShares") or 0), int(u.get("toldShares") or 0)) - int(u.get("netShares") or u["shares"]), 0)
        # a BUY order of theirs not booked yet (unconfirmed, or seen FAILED) may have delivered its whole size already
        n += sum(int(p["shares"]) for p in self.data["pendingOrders"]
                 if p["side"] == "buy" and p["tokenId"] == token_id and p["target"] != target and p.get("shares"))
        return n

    def unsettled_buys_by_others(self, target: str, token_id: str) -> bool:
        """another target has a booked BUY of this token still being settled: its shares may not be in the wallet yet"""
        return any(u["side"] == "buy" and u["tokenId"] == token_id and u["target"] != target and not u.get("marketClosed") and not u.get("sharesSettled")
                   for u in self.data["unsettled"]) \
            or any(p["side"] == "buy" and p["tokenId"] == token_id and p["target"] != target for p in self.data["pendingOrders"])

    def unsettled_sells_by_others(self, target: str, token_id: str) -> int:
        """Shares of this token other targets sold at a match not CONFIRMED yet: they left those targets' books, but they
        may still be in the wallet until settlement — and they are not this target's to sell."""
        n = 0
        for u in self.data["unsettled"]:
            if u["side"] != "sell" or u["tokenId"] != token_id or u["target"] == target or u.get("sharesSettled"):
                continue
            n += max(int(u["shares"]) - int(u.get("confirmedShares") or 0), 0)
        return n

    def add_unsettled(self, u: dict[str, Any]) -> str:
        """a key a watch still open holds is never taken over (a retry after a crash can reuse an order's key): its own key"""
        taken = any(x["key"] == u["key"] and x.get("orderId") != u.get("orderId") for x in self.data["unsettled"])
        w = {**u, "key": f"{u['key']}#{u.get('orderId')}"} if taken else u
        self.data["unsettled"] = [x for x in self.data["unsettled"] if x["key"] != w["key"]] + [w]
        return w["key"]

    def update_unsettled(self, key: str, **patch: Any) -> None:
        self.data["unsettled"] = [{**x, **patch} if x["key"] == key else x for x in self.data["unsettled"]]

    def remove_unsettled(self, key: str) -> None:
        self.data["unsettled"] = [x for x in self.data["unsettled"] if x["key"] != key]

    # ── exits still to do
    def pending_exits(self) -> list[dict[str, Any]]:
        return self.data["pendingExits"]

    def add_pending_exit(self, e: dict[str, Any]) -> None:
        """one exit per (target, token) — a second SELL while one is queued changes nothing"""
        if any(x["target"] == e["target"] and x["tokenId"] == e["tokenId"] for x in self.data["pendingExits"]):
            return
        self.data["pendingExits"].append(e)

    def update_pending_exit(self, target: str, token_id: str, **patch: Any) -> None:
        self.data["pendingExits"] = [{**x, **patch} if x["target"] == target and x["tokenId"] == token_id else x for x in self.data["pendingExits"]]

    def remove_pending_exit(self, target: str, token_id: str) -> None:
        self.data["pendingExits"] = [x for x in self.data["pendingExits"] if not (x["target"] == target and x["tokenId"] == token_id)]

    def spent_today(self, now: Optional[datetime] = None) -> int:
        s = self.data["spend"]
        return int(s["usdc"]) if s["day"] == _day(now) else 0

    def add_spend(self, usdc: int, now: Optional[datetime] = None) -> None:
        day = _day(now)
        s = self.data["spend"]
        base = int(s["usdc"]) if s["day"] == day else 0
        self.data["spend"] = {"day": day, "usdc": str(base + usdc)}

    def log_decision(self, entry: dict[str, Any]) -> None:
        """Append-only audit trail: one line per decision, including every skip and its reason."""
        # `at` is the log's own timestamp: no field of an entry may overwrite it
        rest = {k: v for k, v in entry.items() if k != "at"}
        # reasons quote API and signer errors: no credential they might echo may land in the file
        # `v`: written redacted — a support bundle keeps the text of these lines, and only the structure of older ones
        self._decisions.append(json.dumps(redact({"at": _iso(), "v": __version__, **rest}), default=str) + "\n")


def _alive(pid: int) -> bool:
    """Is `pid` a running process on this machine? On Windows os.kill(pid, 0) would TERMINATE the process, so an
    existing lock is treated as held there (delete the file by hand after a crash)."""
    if sys.platform == "win32":
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


class InstanceLock:
    """One bot per data directory and mode. Two instances on the same state would each think a fill is new and each
    send an order; the lock makes the second refuse to start. A lock left by a crashed process on this machine is
    taken over; one held by a live process, or by another host, is not. Same file as the Node bot's lock."""

    def __init__(self, directory: str, mode: str) -> None:
        Path(directory).mkdir(parents=True, exist_ok=True)
        self.file = Path(directory) / f"lock.{mode}"
        self._held = False

    def acquire(self) -> None:
        for _ in range(2):
            try:
                fd = os.open(self.file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            except FileExistsError:
                pass
            else:
                with os.fdopen(fd, "w") as f:
                    f.write(json.dumps({"pid": os.getpid(), "host": socket.gethostname(), "startedAt": _iso()}))
                self._held = True
                return
            owner: dict[str, Any] = {}
            try:
                owner = json.loads(self.file.read_text("utf8"))
            except (OSError, ValueError):
                pass  # unreadable: treat as held
            pid = owner.get("pid")
            if owner.get("host") == socket.gethostname() and isinstance(pid, int) and not isinstance(pid, bool) and not _alive(pid):
                try:
                    self.file.unlink()
                except OSError:
                    pass  # raced with another starter; the retry decides
                continue
            raise RuntimeError(f"another pmwallets-copytrade is running on this data directory ({self.file}: pid {pid if pid is not None else '?'} "
                               f"on {owner.get('host') or '?'}). Stop it first; if it is really gone, delete the lock file.")
        raise RuntimeError(f"could not take {self.file}")

    def release(self) -> None:
        if not self._held:
            return
        self._held = False
        try:
            self.file.unlink()
        except OSError:
            pass
