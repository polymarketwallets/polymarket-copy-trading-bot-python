from __future__ import annotations

import asyncio
import os
import platform
import re
import shutil
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Callable, Optional

from . import __version__
from .config import check_trading_config, load_config
from .diagnose import diagnose
from .files import RotatingFile
from .secrets import add_config_secrets, add_raw_config_secrets, redact, redact_text
from .log import ConsoleLogger, TeeLogger
from .run import run
from .state import BotState, InstanceLock
from .units import fmt_usd, from_micro, js_num, shell_quote, to_micro

HELP = """pmwallets-copytrade — copy the Polymarket wallets you follow on PMWallets

  pmwallets-copytrade init [config.yaml]        write an example config
  pmwallets-copytrade run [--config config.yaml] [--json]
  pmwallets-copytrade check [--config config.yaml]    verify the trading setup (read-only; places no order)
  pmwallets-copytrade status [--config config.yaml]
  pmwallets-copytrade reconcile [<key> --none | <key> --filled <shares> --usdc <usdc> | <key> --release --settled <shares> [--usdc <usdc>] [--fee <usdc>]] [--config config.yaml]
      settle an order the bot could not verify by itself (see `status`); run it with the bot stopped
  pmwallets-copytrade diagnose [--config config.yaml]
      write pmw-diagnose-<time>.json.gz for support@pmwallets.com: logs, decisions, state and `check`, no keys
  pmwallets-copytrade --version

For AI agents and scripts (JSON out; the config's mode decides: dry-run simulates, live trades):
  pmwallets-copytrade market <tokenId>                       market, outcomes and order book of a token
  pmwallets-copytrade balance | positions | trades [--limit 50]   the Polymarket account
  pmwallets-copytrade order buy <tokenId> (--usdc <max> | --shares <n>) [--max-price <p>] [--key <id>]
  pmwallets-copytrade order sell <tokenId> (--shares <n> | --all) [--min-price <p>] [--key <id>]
      --key: an idempotency key (e.g. the fill's eventId) — the same key never sends a second order
  pmwallets-copytrade mcp [--config config.yaml]             the same as MCP tools, for agent apps

Starts in dry-run: nothing is traded until you set `mode: live`.
Docs: https://pmwallets.com/copy-trading"""


def _positional(argv: list[str], i: int, name: str) -> str:
    v = argv[i] if i < len(argv) else None
    if not v or v.startswith("--"):
        raise RuntimeError(f"{name} is required")
    return v


def _arg(argv: list[str], name: str, fallback: str) -> str:
    if name in argv:
        i = argv.index(name)
        if i + 1 < len(argv):
            return argv[i + 1]
    return fallback


class _RedactingStream:
    """A text stream that removes every known credential from what is written to it; everything else is the wrapped
    stream's."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def write(self, s: str) -> int:
        self._inner.write(redact_text(s) if isinstance(s, str) else s)
        return len(s)

    def writelines(self, lines: Any) -> None:
        for line in lines:
            self.write(line)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _guard_console(argv: list[str]) -> None:
    """Nothing this process prints may carry a credential — terminals are captured (pm2, systemd, CI logs): register
    what the environment and the raw config hold before anything can fail, and route stdout and stderr (our own
    lines, library logging, interpreter tracebacks) through the redactor."""
    add_config_secrets(None, os.environ)
    try:
        add_raw_config_secrets(Path(_arg(argv, "--config", "config.yaml")).read_bytes().decode("utf8", errors="replace"))
    except OSError:
        pass  # no config yet
    if not isinstance(sys.stdout, _RedactingStream):
        sys.stdout = _RedactingStream(sys.stdout)
    if not isinstance(sys.stderr, _RedactingStream):
        sys.stderr = _RedactingStream(sys.stderr)


def _iso_ms(ms: float) -> str:
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


async def _reconcile(cfg: Any, key: str, result: Any, release: Optional[int] = None, paid: Optional[int] = None, fee: Optional[int] = None) -> None:
    from .engine import CopyEngine
    from .polymarket import PolymarketGateway
    from dataclasses import replace

    log = ConsoleLogger()
    st = BotState(cfg.dataDir, cfg.mode)
    engine = CopyEngine(cfg, PolymarketGateway(replace(cfg.polymarket, privateKey=None), log), st, log, None)
    if release is not None:
        await engine.release_settlement(key, release, paid, fee)
    else:
        await engine.reconcile(key, result)


ACCOUNT_TYPES = ["0 · plain wallet (EOA)", "1 · Proxy Wallet (older email/Google account)", "2 · Safe Wallet (older browser-wallet account)",
                 "3 · Deposit Wallet (polymarket.com account since 2026-05-04)"]


class _Quiet:
    def __init__(self, out: Callable[[str], None]) -> None:
        self._out = out

    def info(self, *a: Any, **k: Any) -> None: ...
    def warn(self, *a: Any, **k: Any) -> None: ...

    def error(self, msg: str, *a: Any, **k: Any) -> None:
        self._out(msg)


async def _check(path: str, out: Callable[[str], None] = print) -> int:
    """Everything live trading depends on, checked without trading: the config, the PMWallets key and its
    subscriptions, the Polymarket credentials, and whether the account the orders would come from is the one holding
    the money. Exit 0 only when all of it is in order."""
    from pmwallets import Client

    from .polymarket import EXCHANGE_V3, MAX_ALLOWANCE_FROM, PolymarketGateway, approval_state, exchange_v3_approval
    from .run import _proxy_from_env, funder_mismatch
    from .geo import check_geo, describe_geo
    from .wallets import check_funder

    def ok(m: str) -> None:
        out(f"  ✓ {m}")

    def bad(m: str) -> None:
        out(f"  ✗ {m}")

    problems = 0
    cfg = load_config(path)
    proxy = _proxy_from_env()
    if proxy:
        ok(f"proxy {proxy}")

    out("PMWallets")
    try:
        with Client(api_key=cfg.pmwallets.apiKey, base_url=cfg.pmwallets.baseUrl) as client:
            subs = client.subscriptions()
        active = [s for s in subs if s.get("status") == "active"]
        paused = f", {len(subs) - len(active)} paused" if len(subs) > len(active) else ""
        ok(f"API key accepted; {len(active)} active subscription(s){paused}")
        if not active:
            bad("nothing to copy yet: subscribe to a trader on pmwallets.com")
            problems += 1
    except Exception as e:
        bad(f"API key: {e}")
        problems += 1

    out("Polymarket")
    try:
        check_trading_config(cfg)
    except Exception as e:
        bad(str(e))
        return problems + 1
    sig_type = cfg.polymarket.signatureType
    ok(f"account type {ACCOUNT_TYPES[sig_type]}")
    gw = PolymarketGateway(cfg.polymarket, _Quiet(out))
    try:
        await gw.connect()
    except Exception as e:
        bad(f"could not derive the trading credentials: {e}")
        return problems + 1
    ok(f"signer {gw.signer_address}")
    fc = check_funder(gw.signer_address, cfg.polymarket.funderAddress, sig_type)
    if fc["ok"]:
        ok(f"funds held by {cfg.polymarket.funderAddress if cfg.polymarket.funderAddress is not None else gw.signer_address} — this key's {ACCOUNT_TYPES[sig_type].split(' (')[0]}")
    else:
        bad(funder_mismatch(cfg.polymarket.funderAddress, sig_type, fc))
        problems += 1
    try:
        usdc, allowances = await gw.collateral()
        zero = [k for k, v in allowances.items() if v == 0]
        if not allowances:
            # no approval data at all is not "approved": it cannot be confirmed, so it does not pass
            bad("Polymarket returned no exchange approvals for this account, so they cannot be confirmed")
            problems += 1
        elif len(zero) == len(allowances):
            bad("no exchange contract may spend this wallet's USDC yet: approve them before the first trade (see the README)" if sig_type == 0
                else "no exchange contract may spend this account's USDC: finish setting up trading on polymarket.com (make one trade or deposit there) first")
            problems += 1
        else:
            # ExchangeV3 trades the Polymarket V2 markets; it gets its own line
            v3 = exchange_v3_approval(allowances)
            others = [k for k in zero if k.lower() != EXCHANGE_V3.lower()]
            if others:
                out(f"  ! no approval yet for {', '.join(others)} — orders routed through it will fail")
            if v3 in ("zero", "missing"):
                out(f"  ! {'no' if v3 == 'zero' else 'Polymarket reports no'} pUSD approval for ExchangeV3 ({EXCHANGE_V3}), which trades Polymarket V2 markets"
                    f" (every new market from 2026-11-02): BUYs there will be rejected — {'see the README' if sig_type == 0 else 'accept the approval prompt on polymarket.com'}")
                # once only the maximum is accepted, an ExchangeV3 approval that cannot be seen at all fails too (a zero one does below)
                if v3 == "missing" and time.time() * 1000 >= MAX_ALLOWANCE_FROM:
                    problems += 1
            # from 2026-12-29 only the maximum allowance is accepted: anything less (none included) rejects the orders through that spender
            partial = [k for k, v in allowances.items() if approval_state(v) != "approved"]
            if partial:
                msg = (f"pUSD approval below the maximum for {', '.join(partial)}: from 2026-12-29 Polymarket rejects orders from such a wallet"
                       f" even when the allowance covers them — {'approve the maximum amount (see the README)' if sig_type == 0 else 'accept the approval prompt on polymarket.com'}")
                # a warning until the rule takes effect, a failure from then on
                if time.time() * 1000 >= MAX_ALLOWANCE_FROM:
                    bad(msg)
                    problems += 1
                else:
                    out(f"  ! {msg}")
            if not others and v3 == "approved" and not partial:
                ok("exchange approvals in place, ExchangeV3 (Polymarket V2 markets) included")
        if usdc > 0:
            ok(f"balance {fmt_usd(usdc)} available to trade")
        else:
            bad("balance $0.00 — if polymarket.com shows money in this account, signatureType or funderAddress is wrong")
            problems += 1
        if 0 < usdc < to_micro(cfg.copy.orderSizeUsdc):
            bad(f"balance is below one order (copy.orderSizeUsdc = ${js_num(cfg.copy.orderSizeUsdc)})")
            problems += 1
    except Exception as e:
        # Polymarket's answer when the funder is not a Deposit Wallet owned by this key
        if re.search(r"no deposit wallet found", str(e), re.I):
            bad(f"this key's Deposit Wallet {cfg.polymarket.funderAddress} is not deployed yet: sign up on polymarket.com with this wallet and make a deposit first"
                if fc["ok"] else
                f"Polymarket finds no account wallet at {cfg.polymarket.funderAddress} owned by this key — funderAddress, privateKey or signatureType is wrong")
        else:
            bad(f"balance lookup failed: {e}")
        problems += 1
    try:
        g = await check_geo()
        if g.api == "ok":
            ok(describe_geo(g))
        else:
            bad(describe_geo(g))
            problems += 1
    except Exception as e:
        bad(f"region lookup failed: {e}")
        problems += 1
    try:
        if await gw.closed_only():
            bad("Polymarket lets this account only close positions (region or account restriction): BUYs will be rejected")
            problems += 1
        else:
            ok("account may open positions")
    except Exception as e:
        bad(f"restriction lookup failed: {e}")
        problems += 1

    out(f"\n{problems} problem(s): fix them before mode: live" if problems else f"\nready for mode: live (the bot is in {cfg.mode} mode now)")
    return 1 if problems else 0


def _example() -> Path:
    here = Path(__file__).resolve().parent
    for p in (here / "config.example.yaml", here.parent.parent / "config.example.yaml"):
        if p.exists():
            return p
    raise FileNotFoundError("config.example.yaml is missing from the installation")


def _agent_command(cmd: str, argv: list[str]) -> None:
    """market / balance / positions / trades / order: the answer as JSON on stdout"""
    from .agent import OrderRequest, js_json, positions, trades
    from .agent_cli import account_address, balance_of, flag_value, js_number, market_info, order, reject_unknown_flags

    def arg(name: str, fallback: str) -> str:
        return _arg(argv, name, fallback) or fallback  # an empty value is the fallback, as in the Node bot

    # strict: a --config with no value must not fall back to config.yaml — that may be another account, or live
    path = flag_value(argv, "--config")
    cfg = load_config("config.yaml" if path is None else path)

    def out(v: Any) -> None:
        # redact the value, then serialize: escaping could hide a secret from a match on the serialized text
        print(js_json(redact(v), 2))

    if cmd == "market":
        return out(asyncio.run(market_info(cfg, _positional(argv, 1, "tokenId"))))
    if cmd == "balance":
        return out(asyncio.run(balance_of(cfg)))
    if cmd == "positions":
        return out(asyncio.run(positions(account_address(cfg))))
    if cmd == "trades":
        return out(asyncio.run(trades(account_address(cfg), js_number(arg("--limit", "50")))))
    reject_unknown_flags(argv[1:], ["--usdc", "--shares", "--all", "--max-price", "--min-price", "--key", "--config"])
    side = argv[1] if len(argv) > 1 else None
    if side not in ("buy", "sell"):
        raise RuntimeError("order buy|sell <tokenId> …")

    def n(name: str) -> Optional[float]:
        v = flag_value(argv, name)
        return None if v is None else js_number(v)

    result = asyncio.run(order(cfg, OrderRequest(
        side=side, token_id=_positional(argv, 2, "tokenId"), usdc=n("--usdc"), shares=n("--shares"), all=True if "--all" in argv else None,
        max_price=n("--max-price"), min_price=n("--min-price"), key=flag_value(argv, "--key"),
    )))
    out(result)
    # a script must be able to tell "it traded" from "it did not" without parsing: 0 filled / dry_run, 2 otherwise, 3 maybe
    status = result.get("status")
    sys.exit(0 if status in ("filled", "dry_run") else 3 if status == "unknown" or result.get("verify") else 2)


def main(argv: list[str] | None = None) -> None:
    argv = sys.argv[1:] if argv is None else argv
    _guard_console(argv)
    cmd = argv[0] if argv else None
    try:
        if cmd == "init":
            dest = Path(argv[1] if len(argv) > 1 else "config.yaml")
            if dest.exists():
                raise RuntimeError(f"{dest} already exists")
            shutil.copyfile(_example(), dest)
            print(f"wrote {dest} — fill in PMW_API_KEY (and the Polymarket keys for live mode), then: pmwallets-copytrade run")
            return
        if cmd in ("--version", "version"):
            print(__version__)
            return
        if cmd == "run":
            cfg = load_config(_arg(argv, "--config", "config.yaml"))
            log = TeeLogger(ConsoleLogger("--json" in argv), RotatingFile(Path(cfg.dataDir) / f"bot.{cfg.mode}.log", 10 * 1024 * 1024, 5))
            log.info(f"pmwallets-copytrade {__version__}", {"python": platform.python_version(), "platform": sys.platform, "arch": platform.machine()})
            try:
                code = asyncio.run(run(cfg, log))
            except Exception as e:
                # what stopped the bot belongs in the file too: the terminal that showed it may be long gone
                log.error("stopped by an error", {"error": str(e), "stack": traceback.format_exc()})
                raise
            sys.exit(code)
        if cmd == "check":
            sys.exit(asyncio.run(_check(_arg(argv, "--config", "config.yaml"))))
        if cmd == "diagnose":
            file = asyncio.run(diagnose(_arg(argv, "--config", "config.yaml"), _check))
            print(f"wrote {file}\nSend it to support@pmwallets.com with a line about what went wrong. It holds no private key or API key,\n"
                  "but it does show your wallet addresses, the traders you copy, your trades and this machine's IP.")
            return
        if cmd == "status":
            cfg = load_config(_arg(argv, "--config", "config.yaml"))
            st = BotState(cfg.dataDir, cfg.mode)
            ps = st.positions()
            print(f"{cfg.mode}: {len(ps)} open position(s), spent today ${from_micro(st.spent_today()):.2f}")
            for p in ps:
                print(f"  {p['target'][:10]}…  {(p.get('question') or p['conditionId'])[:60]}  [{p.get('outcome') or '?'}]  "
                      f"{from_micro(int(p['shares'])):.2f} sh  cost ${from_micro(int(p['costUsdc'])):.2f}  buys {p['buyCount']}")
            po = st.pending_orders()
            if po:
                print(f"{len(po)} order(s) not yet confirmed:")
            for p in po:
                nr = p.get("needsReconcile")
                print(f"  {'NEEDS RECONCILE' if nr else 'checking'}  {p['side']}  {(p.get('question') or p['conditionId'])[:50]}  sent {_iso_ms(p['sentAt'])}  "
                      f"order {p.get('orderId') or '(no id)'}  key {p['key']}" + (f"\n      {nr}" if nr else ""))
            us = st.unsettled()
            if us:
                print(f"{len(us)} fill(s) booked, settlement on chain not CONFIRMED yet (or only their fee):")
            for u in us:
                print(f"  {u['side']}  {(u.get('question') or u['conditionId'])[:50]}  {from_micro(int(u['shares'])):.2f} sh booked"
                      f"{' (shares settled; only its taker fee is still to be read)' if u.get('sharesSettled') else ''}"
                      f"{' (EXPIRED: see `reconcile`)' if u.get('expired') else ' (NOT SETTLED AS BOOKED: see the log)' if u.get('alerted') and not u.get('sharesSettled') else ''}  order {u['orderId']}  since {_iso_ms(u['bookedAt'])}")
            if st.pending_exits():
                print(f"{len(st.pending_exits())} exit(s) being retried")
            return
        if cmd == "reconcile":
            cfg = load_config(_arg(argv, "--config", "config.yaml"))
            lock = InstanceLock(cfg.dataDir, cfg.mode)
            lock.acquire()  # the bot must not be running while its books are edited
            try:
                key = argv[1] if len(argv) > 1 and not argv[1].startswith("--") else None
                if not key:
                    st = BotState(cfg.dataDir, cfg.mode)
                    open_ = [p for p in st.pending_orders() if p.get("needsReconcile")]
                    expired = [u for u in st.unsettled() if u.get("expired")]
                    if not open_ and not expired:
                        print("nothing to reconcile")
                        return
                    for p in open_:
                        print(f"{p['key']}\n  {p['side']} {p.get('question') or p['conditionId']} [{p.get('outcome') or '?'}] sent {_iso_ms(p['sentAt'])} "
                              f"order {p.get('orderId') or '(no id)'}\n  {p['needsReconcile']}")
                    if open_:
                        print("\nCheck your trade history on polymarket.com, then: reconcile <key> --none  |  reconcile <key> --filled <shares> --usdc <usdc> (a BUY: all it cost, taker fee included)")
                    for u in expired:
                        if u.get("sharesSettled"):
                            # its shares settled already (they hold nothing up): only its taker fee could not be read
                            n = int(u.get("netShares") or u["shares"]) if u["side"] == "buy" else int(u["shares"])
                            print(f"{u['key']}\n  {u['side'].upper()} {u.get('question') or u['conditionId']} [{u.get('outcome') or '?'}] {from_micro(int(u['shares'])):.2f} sh settled; "
                                  f"its taker fee could not be read for a day, order {u['orderId']}\n  pmwallets-copytrade reconcile {shell_quote(u['key'])} --release --settled {js_num(from_micro(n))} "
                                  + ("--usdc <all it cost, fee included>" if u["side"] == "buy" else "--fee <the taker fee it paid>"))
                        else:
                            print(f"{u['key']}\n  {u['side'].upper()} {u.get('question') or u['conditionId']} [{u.get('outcome') or '?'}] {from_micro(int(u['shares'])):.2f} sh booked, "
                                  f"not settled as booked after a day, order {u['orderId']}")
                    if any(not u.get("sharesSettled") for u in expired):
                        print("\nThe rest: a SELL's shares are kept from every exit, a BUY keeps its reservation. Check on polymarket.com how many really settled. "
                              "A SELL that delivered fewer than it booked left those shares in the wallet with no position: sell only those by hand "
                              "(what is still on the books stays the bot's). Then: reconcile <key> --release --settled <shares> (a BUY: also --usdc <all it cost, taker fee included>, and --fee <the taker fee> when fewer shares came than were booked; a SELL the bot asks it of: --fee <the taker fee it paid>)")
                    return
                if "--release" in argv:
                    if "--settled" not in argv:
                        raise RuntimeError("say how many shares this order really settled: --release --settled <shares>")
                    settled = _arg(argv, "--settled", "")
                    if not re.fullmatch(r"\d+(\.\d{1,6})?", settled):
                        raise RuntimeError(f"--settled takes a plain number of shares (up to 6 decimals), not {settled!r}")
                    paid = None
                    if "--usdc" in argv:
                        usdc = _arg(argv, "--usdc", "")
                        if not re.fullmatch(r"\d+(\.\d{1,6})?", usdc):
                            raise RuntimeError(f"--usdc takes a plain amount (up to 6 decimals), not {usdc!r}")
                        paid = to_micro(usdc)
                    fee = None
                    if "--fee" in argv:
                        v = _arg(argv, "--fee", "")
                        if not re.fullmatch(r"\d+(\.\d{1,6})?", v):
                            raise RuntimeError(f"--fee takes a plain amount (up to 6 decimals), not {v!r}")
                        fee = to_micro(v)
                    asyncio.run(_reconcile(cfg, key, None, release=to_micro(settled), paid=paid, fee=fee))
                    print("released")
                    return
                if "--none" in argv:
                    result = None
                elif "--filled" in argv and "--usdc" in argv:
                    result = (to_micro(_arg(argv, "--filled", "")), to_micro(_arg(argv, "--usdc", "")))
                else:
                    raise RuntimeError("say what happened: --none, or --filled <shares> --usdc <usdc>")
                asyncio.run(_reconcile(cfg, key, result))
                print("reconciled")
            finally:
                lock.release()
            return
        if cmd == "mcp":
            from .agent_cli import serve_agent_mcp

            from .agent_cli import flag_value

            path = flag_value(argv, "--config")
            asyncio.run(serve_agent_mcp("config.yaml" if path is None else path))
            return
        if cmd in ("market", "balance", "positions", "trades", "order"):
            _agent_command(cmd, argv)
            return
    except SystemExit:
        raise
    except Exception as e:
        # the first line only: a YAML error goes on to quote the source line, cut short where no value match can see it
        print(f"error: {str(e).split(chr(10))[0]}", file=sys.stderr)
        sys.exit(1)
    print(HELP)
    if cmd and cmd not in ("help", "--help"):
        sys.exit(1)


if __name__ == "__main__":
    main()
