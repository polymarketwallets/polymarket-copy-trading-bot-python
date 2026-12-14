"""The agent-facing commands (`market`, `balance`, `positions`, `trades`, `order`, `mcp`): JSON out, logs to stderr
(port of the Node bot's src/agent-cli.ts). httpx and py-clob-client-v2 pick HTTPS_PROXY up from the environment
themselves, so there is no proxy to apply here."""
from __future__ import annotations

import json
import math
import re
import sys
from dataclasses import replace
from typing import Any, Awaitable, Callable, Optional

import httpx
from pmwallets import McpTool, serve_mcp

from . import __version__
from .agent import _JS_WS, OrderKeys, OrderRequest, describe_market, js_json, js_str, place_order, positions, trades
from .config import Config, check_trading_config, load_config
from .polymarket import EXCHANGE_V3, PolymarketGateway, exchange_v3_approval
from .run import funder_mismatch
from .secrets import redact, redact_text
from .units import from_micro
from .wallets import check_funder


class _StderrLog:
    """gateway logs go to stderr: stdout carries the answer (or, for `mcp`, the protocol)"""

    @staticmethod
    def _write(prefix: str, m: str, f: Optional[dict[str, Any]]) -> None:
        # fields are redacted BEFORE they are serialized: JSON escaping (a quote or backslash in a secret) would hide them
        extra = f" {json.dumps(redact(f), separators=(',', ':'), ensure_ascii=False, default=str)}" if f else ""
        sys.stderr.write(redact_text(f"{prefix}{m}") + extra + "\n")

    def info(self, msg: str, fields: Optional[dict[str, Any]] = None) -> None:
        self._write("", msg, fields)

    def warn(self, msg: str, fields: Optional[dict[str, Any]] = None) -> None:
        self._write("WARN ", msg, fields)

    def error(self, msg: str, fields: Optional[dict[str, Any]] = None) -> None:
        self._write("ERROR ", msg, fields)


STDERR_LOG = _StderrLog()


def _http() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=10.0)  # the gateway's own default; trust_env: honours HTTPS_PROXY


async def _exchange_for(cfg: Config, need_keys: bool, http: httpx.AsyncClient) -> PolymarketGateway:
    """The gateway, connected when the config has Polymarket keys (any mode: `balance` and the SELL size read the
    account even in dry-run). A funder that is not this key's account is refused before anything else happens."""
    if not cfg.polymarket.privateKey:
        if need_keys:
            raise RuntimeError("this needs the Polymarket keys in the config (polymarket.privateKey, signatureType, funderAddress)")
        return PolymarketGateway(replace(cfg.polymarket, privateKey=None), STDERR_LOG, http)
    check_trading_config(cfg)
    gw = PolymarketGateway(cfg.polymarket, STDERR_LOG, http)
    await gw.connect()
    fc = check_funder(gw.signer_address, cfg.polymarket.funderAddress, cfg.polymarket.signatureType)
    if not fc["ok"]:
        raise RuntimeError(funder_mismatch(cfg.polymarket.funderAddress, cfg.polymarket.signatureType, fc))
    return gw


def account_address(cfg: Config) -> str:
    """the address that holds the account's funds and positions, without any network call"""
    if cfg.polymarket.funderAddress:
        return cfg.polymarket.funderAddress
    if not cfg.polymarket.privateKey:
        raise ValueError("set polymarket.funderAddress (or privateKey) in the config")
    check_trading_config(cfg)
    from eth_account import Account  # py-clob-client-v2 signs with it

    return Account.from_key(cfg.polymarket.privateKey).address


async def balance_of(cfg: Config) -> dict[str, Any]:
    async with _http() as http:
        gw = await _exchange_for(cfg, True, http)
        balance, allowances = await gw.collateral()
    return {"account": account_address(cfg), "usdc": from_micro(balance), "exchangeV3Approval": exchange_v3_approval(allowances),
            "exchangeV3": EXCHANGE_V3, "mode": cfg.mode}


async def order(cfg: Config, req: OrderRequest) -> dict[str, Any]:
    async with _http() as http:
        gw = await _exchange_for(cfg, cfg.mode == "live", http)
        return dict(await place_order(cfg, gw, req, OrderKeys(cfg.dataDir, cfg.mode)))


async def market_info(cfg: Config, token_id: str) -> dict[str, Any]:
    async with _http() as http:
        return await describe_market(PolymarketGateway(replace(cfg.polymarket, privateKey=None), STDERR_LOG, http), token_id)


def reject_unknown_flags(argv: list[str], known: list[str]) -> None:
    """an option the command does not know is an error: a misspelt `--max_price` must not leave the order without its
    limit"""
    for a in argv:
        if a.startswith("--") and a not in known:
            raise ValueError(f"unknown option {a} (known: {' '.join(known)})")


def flag_value(argv: list[str], name: str) -> Optional[str]:
    """The value after `name` in argv; None when the flag is absent. A flag with no value — the end of the line, or
    another option right after it (`--key --all`) — is an error: taking `--all` as the key would trade under it."""
    if name not in argv:
        return None
    i = argv.index(name)
    v = argv[i + 1] if i + 1 < len(argv) else None
    if v is None or v.startswith("--"):
        raise ValueError(f"{name} needs a value")
    return v


def _finite(v: Any) -> bool:
    try:
        return math.isfinite(float(v))
    except OverflowError:  # an integer past the float range is Infinity in JavaScript
        return False


def check_args(schema: dict[str, Any], args: dict[str, Any]) -> None:
    """The arguments against the tool's schema, strictly: an MCP host does not have to validate them, and a field that is
    misspelt (`max_price`), null or of the wrong type must never be dropped quietly — that would remove a limit the
    caller meant to set and trade without it. A number may be a JSON number or a non-empty numeric string."""
    props: dict[str, Any] = schema.get("properties") or {}
    for k, v in args.items():
        p = props.get(k)
        if not p:
            raise ValueError(f"unknown argument {json.dumps(k, ensure_ascii=False)} (allowed: {', '.join(props) or 'none'})")
        t = p.get("type")
        if t == "number":
            ok = (isinstance(v, (int, float)) and not isinstance(v, bool) and _finite(v)) or \
                 (isinstance(v, str) and v.strip(_JS_WS) != "" and math.isfinite(js_number(v)))
        elif t == "string":
            ok = isinstance(v, str)
        elif t == "boolean":
            ok = isinstance(v, bool)
        else:
            ok = True
        if not ok:
            raise ValueError(f"{k} must be a {t}" + (' (null is not "not given": leave it out instead)' if v is None else ""))
    for r in schema.get("required") or []:
        if r not in args:
            raise ValueError(f"{r} is required")


_JS_DECIMAL = re.compile(r"[+-]?(Infinity|(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?)")
_JS_RADIX = re.compile(r"0([xX][0-9a-fA-F]+|[oO][0-7]+|[bB][01]+)")


def js_number(v: Any) -> float:
    """JavaScript's Number(v) for what arrives here (a CLI word, a JSON value): '' → 0, junk → NaN"""
    if v is None:
        return 0.0
    if isinstance(v, bool):
        return 1.0 if v else 0.0
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.strip(_JS_WS)
        if s == "":
            return 0.0
        if _JS_DECIMAL.fullmatch(s):
            return float(s)
        if _JS_RADIX.fullmatch(s):
            return float(int(s, 0))
    return math.nan


def _num(v: Any, name: str) -> Optional[float]:
    if v is None or v == "":
        return None
    n = js_number(v)
    if not math.isfinite(n):
        raise ValueError(f"{name} must be a number")
    return n


def _js_string(v: Any) -> str:
    """String(v ?? '') for a tool argument"""
    if v is None:
        return ""
    if isinstance(v, (bool, float)):
        return js_str(v)
    return str(v)


def _str_s(description: str) -> dict[str, Any]:
    return {"type": "string", "description": description}


def _num_s(description: str) -> dict[str, Any]:
    return {"type": "number", "description": description}


def _schema(properties: dict[str, Any], required: Optional[list[str]] = None) -> dict[str, Any]:
    return {"type": "object", "properties": properties, "required": required or [], "additionalProperties": False}


AGENT_MCP_INSTRUCTIONS = """pmwallets-copytrade: trade on Polymarket from the account in this config. The config's mode decides: dry-run simulates every order against the live book and sends nothing; live sends real orders with real money.
- Before an order: market (question, outcomes, order book) and balance / positions.
- order_buy spends at most usdc (or buys exact shares), fill-or-kill at maxPrice or better (default: the best ask now). order_sell sells shares (or all) fill-and-kill at minPrice or better.
- Always pass key (e.g. the eventId of the fill you are reacting to): the same key never sends a second order, so retrying is safe.
- status unknown, or verify: true, means the order may have filled: check trades before sending another.
- settlement: pending means it matched but not every trade is CONFIRMED on chain yet; a trade whose settlement fails moves nothing, the others did. Do not send it again with a new key: the original may still go through, and these tools cannot tell how one order settled — ask a human to check the order on polymarket.com first (retrying with the same key only returns its result)."""


_NULL_KEY: Any = object()  # `key: null` in a tool call: present, and not a string


def agent_tools(config_path: str) -> list[McpTool]:
    def cfg() -> Config:
        return load_config(config_path)

    def side_req(side: str, a: dict[str, Any]) -> OrderRequest:
        return OrderRequest(
            side=side, token_id=_js_string(a.get("tokenId")),
            usdc=_num(a.get("usdc"), "usdc"), shares=_num(a.get("shares"), "shares"), all=True if a.get("all") is True else None,
            max_price=_num(a.get("maxPrice"), "maxPrice"), min_price=_num(a.get("minPrice"), "minPrice"),
            # a key of the wrong type is an error, never dropped: a caller retrying would believe it is protected. Only a
            # MISSING key means "no key"; an explicit null becomes a non-string marker, which validate_order refuses
            key=(_NULL_KEY if a["key"] is None else a["key"]) if "key" in a else None,
        )

    async def market_h(a: dict[str, Any]) -> Any:
        return await market_info(cfg(), _js_string(a.get("tokenId")))

    async def balance_h(a: dict[str, Any]) -> Any:
        return await balance_of(cfg())

    async def positions_h(a: dict[str, Any]) -> Any:
        return await positions(account_address(cfg()))

    async def trades_h(a: dict[str, Any]) -> Any:
        n = _num(a.get("limit"), "limit")
        return await trades(account_address(cfg()), 50 if n is None else n)

    async def buy_h(a: dict[str, Any]) -> Any:
        return await order(cfg(), side_req("buy", a))

    async def sell_h(a: dict[str, Any]) -> Any:
        return await order(cfg(), side_req("sell", a))

    tools = [
        McpTool("market", "A Polymarket outcome token: its market question, all outcomes with prices, end date and the top of the order book.",
                _schema({"tokenId": _str_s("outcome token id (decimal), e.g. the tokenId of a fill")}, ["tokenId"]), market_h),
        McpTool("balance", "USDC available to trade in the Polymarket account, and whether its approvals are in place.", _schema({}), balance_h),
        McpTool("positions", "Open positions of the Polymarket account (shares, average price, current value, PnL).", _schema({}), positions_h),
        McpTool("trades", "Recent trades of the Polymarket account, newest first.", _schema({"limit": _num_s("default 50, max 500")}), trades_h),
        McpTool("order_buy", "BUY an outcome (fill-or-kill). Give usdc (the most to spend) or shares. In live mode this spends real money.",
                _schema({"tokenId": _str_s("outcome token id (decimal)"), "usdc": _num_s("most USDC to spend"), "shares": _num_s("exact shares to buy"),
                         "maxPrice": _num_s("pay at most this per share, 0–1 (default: best ask now)"),
                         "key": _str_s("idempotency key, e.g. the fill eventId: the same key never orders twice")}, ["tokenId"]),
                buy_h),
        McpTool("order_sell", "SELL an outcome the account holds (fill-and-kill). Give shares or all: true. In live mode this is a real trade.",
                _schema({"tokenId": _str_s("outcome token id (decimal)"), "shares": _num_s("shares to sell"),
                         "all": {"type": "boolean", "description": "sell everything held"},
                         "minPrice": _num_s("take at least this per share, 0–1 (default: best bid now)"),
                         "key": _str_s("idempotency key: the same key never orders twice")}, ["tokenId"]),
                sell_h),
    ]

    # nothing a tool returns or raises may carry a credential: the agent's transcript goes to its model provider
    def guarded(t: McpTool) -> Callable[[dict[str, Any]], Awaitable[str]]:
        async def run(a: dict[str, Any]) -> str:
            try:
                check_args(t.input_schema, a)
                # redacted BEFORE it is serialized: JSON escaping (a quote or backslash in a secret) would hide it from the match
                return js_json(redact(await t.handler(a)), 2)
            except Exception as e:
                # `from None`: the original (which may quote a credential) must not ride along in a traceback
                raise RuntimeError(redact_text(str(e))) from None
        return run

    return [replace(t, handler=guarded(t)) for t in tools]


async def serve_agent_mcp(config_path: str) -> None:
    load_config(config_path)  # a broken config fails at start, where the host shows it, not on the first call
    await serve_mcp(name="pmwallets-copytrade", version=__version__, tools=agent_tools(config_path), instructions=AGENT_MCP_INSTRUCTIONS)
