"""Configuration: the same YAML keys (camelCase) as the Node bot, so one config.yaml works for both."""
from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field, fields
from typing import Any, Mapping, Optional

import yaml


@dataclass
class TargetConfig:
    entity: str  # 0x address of the entity, or its 12-character handle (resolved at start-up)
    orderSizeUsdc: Optional[float] = None
    maxBuysPerOutcome: Optional[int] = None


@dataclass
class CopyConfig:
    orderSizeUsdc: float = 10  # USDC spent on each mirrored BUY
    roles: list[str] = field(default_factory=lambda: ["taker", "maker"])
    maxBuysPerOutcome: int = 3  # mirror the first N BUYs into the same outcome (DCA), skip the rest
    maxOpenPositions: int = 20
    maxOpenPositionsPerTarget: int = 5
    maxFillAgeSec: float = 60  # a replay after downtime must not trade history
    minTargetNotionalUsdc: float = 25  # bots trade $1-2 fills
    minPrice: float = 0.05
    maxPrice: float = 0.95
    maxSlippage: float = 0.03  # price units: 0.03 = 3 cents above what the target paid
    minBookDepthUsdc: float = 50
    minSecondsToEndDate: float = 60
    maxSecondsToEndDate: float = 0  # 0 = no limit
    sellMode: str = "all"  # all | none


@dataclass
class RiskConfig:
    maxDailySpendUsdc: float = 200  # 0 = no limit


@dataclass
class SignalsConfig:
    """Buying on PMWallets smart-money signals (Pro and Max plans). Off unless enabled; every risk limit still applies."""

    enabled: Any = False
    source: str = "official"  # official = the PMWallets list; mine = what your own rule fired
    pollSec: float = 5
    orderSizeUsdc: float = 10
    minWallets: int = 3
    minTotalUsdc: float = 5000
    maxAgeSec: float = 120  # a signal's time is rounded down to the minute
    maxSlippage: float = 0.05  # above the wallets' average entry
    maxOpenPositions: int = 5
    categories: Any = field(default_factory=list)  # empty = all
    exitOnFading: Any = False  # sell when the wallets have sold half of what they bought


@dataclass
class PolymarketConfig:
    clobUrl: str = "https://clob.polymarket.com"
    privateKey: Optional[str] = None
    # Which kind of Polymarket account signs the orders — no default, it must be stated for trading:
    # 3 = Deposit Wallet (every account created on polymarket.com since 2026-05-04), 1 = Proxy Wallet
    # (older email / Google sign-up), 2 = Safe Wallet (older browser-wallet sign-up), 0 = plain EOA.
    signatureType: Optional[int] = None
    funderAddress: Optional[str] = None  # the Polymarket account wallet that holds the funds (the address in the polymarket.com profile menu)
    apiKey: Optional[str] = None
    apiSecret: Optional[str] = None
    apiPassphrase: Optional[str] = None


@dataclass
class PmwConfig:
    apiKey: str
    baseUrl: str = "https://api.pmwallets.com"
    # replace whichever API client of this account holds the fill stream (default: refuse to start next to it)
    takeover: bool = False


@dataclass
class Config:
    mode: str
    pmwallets: PmwConfig
    polymarket: PolymarketConfig
    targets: list[TargetConfig]  # empty = every entity the account subscribes to
    copy: CopyConfig
    risk: RiskConfig
    signals: SignalsConfig = field(default_factory=SignalsConfig)
    dataDir: str = "./pmw-data"


DEFAULT_COPY = CopyConfig()

_ADDRESS = re.compile(r"^0x[0-9a-fA-F]{40}$")
_HANDLE = re.compile(r"^[0-9A-Z]{12}$")
_ENV = re.compile(r"\$\{([A-Z0-9_]+)\}")


def substitute_env(text: str, env: Optional[Mapping[str, str]] = None) -> str:
    """`${NAME}` → env NAME; a missing variable is an error, not an empty string."""
    env = os.environ if env is None else env

    def rep(m: re.Match[str]) -> str:
        v = env.get(m.group(1))
        if v is None or v == "":
            raise ValueError(f"config refers to ${{{m.group(1)}}} but it is not set")
        return v

    return _ENV.sub(rep, text)


def _js_num(x: float) -> str:
    """a number as JavaScript prints it (1000000, not 1e+06)"""
    return str(int(x)) if math.isfinite(x) and x == int(x) else repr(x)


def _js_json(v: Any) -> str:
    """JSON.stringify's output, so messages read the same as the Node bot's"""
    if isinstance(v, float) and math.isfinite(v):
        return _js_num(v)
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False, default=str)


def _shown(v: Any) -> str:
    """a value quoted back in an error: short ones only — a long one may be a key put in the wrong place"""
    j = _js_json(v)
    return j if len(j) <= 16 else f"a {len(j)}-character value"


def _num(v: Any, path: str, lo: float, hi: float) -> float:
    n = v
    if isinstance(v, str) and v.strip() != "":
        try:
            n = float(v)
        except ValueError:
            n = None
    if isinstance(n, bool) or not isinstance(n, (int, float)) or not math.isfinite(n) or n < lo or n > hi:
        raise ValueError(f"{path} must be a number in [{_js_num(lo)}, {_js_num(hi)}], got {_shown(v)}")
    return n


def _int(v: Any, path: str, lo: float, hi: float) -> int:
    n = _num(v, path, lo, hi)
    if n != int(n):
        raise ValueError(f"{path} must be a whole number, got {_shown(v)}")
    return int(n)


def _present(v: Any) -> Any:
    """An empty YAML value (the base loader reads `key:` as '') — used only where an empty value means "not set"
    (signatureType); everywhere else a present-but-empty field is refused, never replaced by its default."""
    return None if v is None or (isinstance(v, str) and v.strip() == "") else v


def _merge(cls: Any, raw: Any, **base: Any) -> Any:
    """Defaults, overlaid with every key the section sets. A section with nothing under it (`copy:`) is the defaults;
    a key that is present keeps its value even when empty, so validation refuses it instead of defaulting it."""
    obj = cls(**base)
    for k, v in (raw if isinstance(raw, Mapping) else {}).items():
        if hasattr(obj, k) and v is not None:  # unknown keys are ignored, as in the Node bot
            setattr(obj, k, v)
    return obj


def _bool(v: Any, path: str) -> bool:
    """the loader keeps every scalar a string, so `true` arrives as 'true'"""
    if v is True or v == "true":
        return True
    if v is False or v == "false":
        return False
    raise ValueError(f"{path} must be true or false")


def _list_of(v: Any, path: str) -> list[Any]:
    """A list option. Missing → empty list. Present but empty (`targets:` with nothing under it) is refused: an empty
    `targets` means "copy every subscription", which is not something to arrive at by accident."""
    if v is None:
        return []
    if isinstance(v, list):
        return v
    raise ValueError(f"{path} must be a list — write {path}: [] for none")


# every key the config may contain — anything else is a typo, and a typo must not silently become a default
ALLOWED = {
    "top": ["mode", "pmwallets", "polymarket", "targets", "copy", "risk", "signals", "dataDir"],
    "pmwallets": ["apiKey", "baseUrl", "takeover"],
    "polymarket": ["clobUrl", "privateKey", "signatureType", "funderAddress", "apiKey", "apiSecret", "apiPassphrase"],
    "copy": [f.name for f in fields(CopyConfig)],
    "risk": [f.name for f in fields(RiskConfig)],
    "signals": [f.name for f in fields(SignalsConfig)],
    "target": ["entity", "orderSizeUsdc", "maxBuysPerOutcome"],
}


def _only_known(obj: Mapping[str, Any], allowed: list[str], path: str) -> None:
    for k in obj:
        if k not in allowed:
            kl = str(k).lower()
            near = next((a for a in allowed if a.lower() == kl or a.lower().startswith(kl)), None)
            raise ValueError(f"unknown setting {path}{k}" + (f" — did you mean {path}{near}?" if near else ""))


def _section(v: Any, path: str, allowed: list[str]) -> Mapping[str, Any]:
    """a section: missing or left empty → {}; anything but a mapping (e.g. `risk: 10`) is refused"""
    if v is None or v == "":
        return {}
    if not isinstance(v, Mapping):
        raise ValueError(f"{path} must be a group of settings, not {_shown(v)}")
    _only_known(v, allowed, f"{path}.")
    return v


def build_config(raw: Any) -> Config:
    """Merge onto the defaults and validate. Fail loud on anything that would make the bot trade wrong."""
    if not isinstance(raw, Mapping):
        raise ValueError("the config must be a group of settings")
    _only_known(raw, ALLOWED["top"], "")
    copy_raw = _section(raw.get("copy"), "copy", ALLOWED["copy"])
    pmw = _section(raw.get("pmwallets"), "pmwallets", ALLOWED["pmwallets"])
    poly_raw = _section(raw.get("polymarket"), "polymarket", ALLOWED["polymarket"])
    risk_raw = _section(raw.get("risk"), "risk", ALLOWED["risk"])
    signals_raw = _section(raw.get("signals"), "signals", ALLOWED["signals"])
    targets_raw = _list_of(raw.get("targets"), "targets")
    targets: list[TargetConfig] = []
    for i, t in enumerate(targets_raw):
        t = {"entity": t} if isinstance(t, str) else t
        if isinstance(t, Mapping):
            _only_known(t, ALLOWED["target"], f"targets[{i}].")
        if not isinstance(t, Mapping) or not isinstance(t.get("entity"), str) or not (_ADDRESS.match(t["entity"]) or _HANDLE.match(t["entity"])):
            raise ValueError(f"targets[{i}].entity must be a 0x address or a 12-character handle")
        tc = TargetConfig(entity=t["entity"].lower() if _ADDRESS.match(t["entity"]) else t["entity"],
                          orderSizeUsdc=t.get("orderSizeUsdc"), maxBuysPerOutcome=t.get("maxBuysPerOutcome"))
        if tc.orderSizeUsdc is not None:
            tc.orderSizeUsdc = _num(tc.orderSizeUsdc, f"targets[{i}].orderSizeUsdc", 1, 1_000_000)
        if tc.maxBuysPerOutcome is not None:
            tc.maxBuysPerOutcome = _int(tc.maxBuysPerOutcome, f"targets[{i}].maxBuysPerOutcome", 1, 1000)
        targets.append(tc)

    c = Config(
        mode=raw["mode"] if raw.get("mode") is not None else "dry-run",
        pmwallets=PmwConfig(apiKey=pmw.get("apiKey"), baseUrl=pmw["baseUrl"] if pmw.get("baseUrl") is not None else "https://api.pmwallets.com",
                            takeover=pmw["takeover"] if "takeover" in pmw else False),
        polymarket=_merge(PolymarketConfig, poly_raw),
        targets=targets,
        copy=_merge(CopyConfig, copy_raw),
        risk=_merge(RiskConfig, risk_raw),
        signals=_merge(SignalsConfig, signals_raw),
        dataDir=raw["dataDir"] if raw.get("dataDir") is not None else "./pmw-data",
    )
    if not isinstance(c.dataDir, str) or not c.dataDir.strip():
        raise ValueError("dataDir is empty: remove the line to use ./pmw-data, or give a directory")
    if c.mode not in ("dry-run", "live"):
        raise ValueError(f"mode must be dry-run or live, got {_shown(c.mode)}")
    if not isinstance(c.pmwallets.apiKey, str) or not c.pmwallets.apiKey.startswith("pmw_"):
        raise ValueError("pmwallets.apiKey is required (pmw_…, from https://pmwallets.com/keys)")
    # the loader keeps every scalar a string, so `true` arrives as "true"
    tk = c.pmwallets.takeover
    if tk is True or tk == "true":
        c.pmwallets.takeover = True
    elif tk is False or tk == "false":
        c.pmwallets.takeover = False
    else:
        raise ValueError("pmwallets.takeover must be true or false")

    cp = c.copy
    # validated AND written back as numbers: YAML allows "60" and both implementations must compute with 60
    cp.orderSizeUsdc = _num(cp.orderSizeUsdc, "copy.orderSizeUsdc", 1, 1_000_000)
    cp.maxBuysPerOutcome = _int(cp.maxBuysPerOutcome, "copy.maxBuysPerOutcome", 1, 1000)
    cp.maxOpenPositions = _int(cp.maxOpenPositions, "copy.maxOpenPositions", 1, 100_000)
    cp.maxOpenPositionsPerTarget = _int(cp.maxOpenPositionsPerTarget, "copy.maxOpenPositionsPerTarget", 1, 100_000)
    cp.maxFillAgeSec = _num(cp.maxFillAgeSec, "copy.maxFillAgeSec", 1, 86_400)
    cp.minTargetNotionalUsdc = _num(cp.minTargetNotionalUsdc, "copy.minTargetNotionalUsdc", 0, 1_000_000_000)
    cp.minPrice = _num(cp.minPrice, "copy.minPrice", 0, 1)
    cp.maxPrice = _num(cp.maxPrice, "copy.maxPrice", 0, 1)
    cp.maxSlippage = _num(cp.maxSlippage, "copy.maxSlippage", 0, 1)
    cp.minBookDepthUsdc = _num(cp.minBookDepthUsdc, "copy.minBookDepthUsdc", 0, 1_000_000_000)
    cp.minSecondsToEndDate = _num(cp.minSecondsToEndDate, "copy.minSecondsToEndDate", 0, 1e9)
    cp.maxSecondsToEndDate = _num(cp.maxSecondsToEndDate, "copy.maxSecondsToEndDate", 0, 1e9)
    c.risk.maxDailySpendUsdc = _num(c.risk.maxDailySpendUsdc, "risk.maxDailySpendUsdc", 0, 1e12)
    if cp.minPrice >= cp.maxPrice:
        raise ValueError(f"copy.minPrice {cp.minPrice} >= copy.maxPrice {cp.maxPrice}: every BUY would be rejected")
    if cp.maxSecondsToEndDate > 0 and cp.maxSecondsToEndDate <= cp.minSecondsToEndDate:
        raise ValueError("copy.maxSecondsToEndDate must be above copy.minSecondsToEndDate (or 0 to disable)")
    if not isinstance(cp.roles, list) or not cp.roles or any(r not in ("taker", "maker") for r in cp.roles):
        raise ValueError("copy.roles must be a non-empty list of taker / maker")
    if cp.sellMode not in ("all", "none"):
        raise ValueError("copy.sellMode must be all or none")

    sg = c.signals
    sg.enabled = _bool(sg.enabled, "signals.enabled")
    sg.exitOnFading = _bool(sg.exitOnFading, "signals.exitOnFading")
    if sg.source not in ("official", "mine"):
        raise ValueError("signals.source must be official or mine")
    sg.pollSec = _num(sg.pollSec, "signals.pollSec", 3, 3600)
    sg.orderSizeUsdc = _num(sg.orderSizeUsdc, "signals.orderSizeUsdc", 1, 1_000_000)
    sg.minWallets = _int(sg.minWallets, "signals.minWallets", 2, 1000)
    sg.minTotalUsdc = _num(sg.minTotalUsdc, "signals.minTotalUsdc", 0, 1_000_000_000)
    sg.maxAgeSec = _num(sg.maxAgeSec, "signals.maxAgeSec", 60, 86_400)
    sg.maxSlippage = _num(sg.maxSlippage, "signals.maxSlippage", 0, 1)
    sg.maxOpenPositions = _int(sg.maxOpenPositions, "signals.maxOpenPositions", 1, 100_000)
    cats = _list_of(sg.categories, "signals.categories")
    if any(not isinstance(x, str) or not x.strip() for x in cats):
        raise ValueError("signals.categories must be a list of category names")
    sg.categories = [x.strip() for x in cats]

    pm = c.polymarket
    if _present(pm.signatureType) is not None:
        pm.signatureType = _int(pm.signatureType, "polymarket.signatureType", 0, 3)
    else:
        pm.signatureType = None
    if c.mode == "live":
        check_trading_config(c)
    return c


def check_trading_config(c: Config) -> None:
    """What trading needs, checked for live mode and for `check`. The account type has no default on purpose: signing
    with the wrong one gets every order rejected, and a default that changed under an existing user (Polymarket moved
    new accounts to Deposit Wallets in May 2026) would do exactly that."""
    pm = c.polymarket
    if not pm.privateKey or not re.match(r"^(0x)?[0-9a-fA-F]{64}$", str(pm.privateKey)):
        raise ValueError("trading needs polymarket.privateKey (64 hex characters)")
    if not pm.privateKey.startswith("0x"):
        pm.privateKey = "0x" + pm.privateKey
    if pm.signatureType is None:
        raise ValueError("set polymarket.signatureType: 3 for accounts created on polymarket.com since 2026-05-04 (Deposit Wallet), "
                         "1 for older email/Google accounts, 2 for older browser-wallet accounts, 0 for a plain wallet — see the README")
    if pm.signatureType != 0 and not (pm.funderAddress and _ADDRESS.match(pm.funderAddress)):
        raise ValueError("this signatureType needs polymarket.funderAddress: the account wallet address shown in the polymarket.com profile menu")


class _StrictLoader(yaml.BaseLoader):
    """BaseLoader (every scalar a string) that refuses a key given twice in one mapping.

    Plain BaseLoader keeps the last value, so two `orderSizeUsdc:` lines would silently trade the second
    amount; the Node bot's YAML parser refuses the document, and so must this one.
    """

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=deep)
            if key in seen:
                raise yaml.constructor.ConstructorError(None, None, f"duplicate key {key!r}", key_node.start_mark)
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def load_config(path: str, env: Optional[Mapping[str, str]] = None) -> Config:
    with open(path, encoding="utf8") as f:
        text = f.read()
    # substitute only in non-comment content so an unset variable named in a comment is not an error
    without_comments = "\n".join("" if re.match(r"^\s*#", line) else line for line in text.split("\n"))
    # base loader: every scalar stays a string. The default loader reads an unquoted 0x… value — a private key or an
    # address, typically substituted from the environment — as a hex NUMBER, which destroys it. Numbers are converted
    # by build_config's own validation, which accepts strings.
    try:
        doc = yaml.load(substitute_env(without_comments, env), Loader=_StrictLoader)
    except yaml.YAMLError as e:
        raise ValueError(f"{path} is not valid YAML: {str(e).splitlines()[0]}") from None
    cfg = build_config({} if doc is None else doc)
    from .secrets import add_config_secrets
    add_config_secrets(cfg, {})  # whatever the keys are called in the environment, nothing printed may show them
    return cfg
