# Polymarket 跟单机器人（Python）

[![PyPI](https://img.shields.io/pypi/v/pmwallets-copytrade.svg)](https://pypi.org/project/pmwallets-copytrade/) [![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE) [![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/Xy5uTTb3gN)

基于 [PMWallets](https://pmwallets.com/zh/copy-trading) 的**开箱即用 Polymarket 跟单机器人**：跟随你订阅的交易者，
用你自己的账户在 Polymarket CLOB 上按你设定的限制跟单。

[`pmwallets-copytrade` on PyPI](https://pypi.org/project/pmwallets-copytrade/) · [English](README.md) · Node.js 版：[polymarket-copy-trading-bot](https://github.com/polymarketwallets/polymarket-copy-trading-bot) ·
SDK：[pmwallets-python](https://github.com/polymarketwallets/pmwallets-python)

## 它做什么

1. **你来挑交易者**：在 [pmwallets.com](https://pmwallets.com/zh) 按胜率置信区间下限、去掉最赚一场后的盈利、
   活跃度与风格筛选，然后订阅。
2. **机器人接收他们的每一笔成交**：走 PMWallets 的 WebSocket，通常在出块后一秒内到达
   （[实测延迟](https://pmwallets.com/zh/latency)）。漏掉的帧通过 `session`/`seq` 发现，并从最后处理的那笔
   开始补发 —— 机器人停机期间发生的也会补上。
3. **在 Polymarket 上用你自己的账户跟单**，严格限制在你设定的范围内。私钥只在你本机，PMWallets 看不到，
   也从不代你下单。

## 快速开始

```bash
# Python ≥ 3.10
pip install pmwallets-copytrade
pmwallets-copytrade init            # 生成 config.yaml
export PMW_API_KEY=pmw_...          # 在 https://pmwallets.com/keys 创建
pmwallets-copytrade run             # 默认 dry-run：记录每个决策，不下任何单
```

dry-run 日志确认没问题后再切到实盘：

```yaml
mode: live
polymarket:
  privateKey: ${POLY_PRIVATE_KEY}        # 用来签名订单
  signatureType: 3                       # 见「为机器人准备一个 Polymarket 账户」
  funderAddress: ${POLY_FUNDER_ADDRESS}  # 你的 Polymarket 主页地址（USDC 在这里）
```

启动实盘前，在同一个 Bash 终端设置变量（输入私钥时不会显示）：

```bash
read -rs -p "Polymarket private key: " POLY_PRIVATE_KEY; echo
export POLY_PRIVATE_KEY
export POLY_FUNDER_ADDRESS='你的 Polymarket 个人资料地址'
pmwallets-copytrade run
```

出现提示时粘贴签名钱包的私钥。这些变量只在当前终端会话中有效；新开终端时需重新设置，或者安全地配置到
启动机器人的进程管理器中。机器人**不会自动加载** `.env` 文件。不要分享私钥，也不要把私钥提交到仓库。

也可以直接把私钥写进 `config.yaml`（`privateKey: 0x…`），机器人同样能读到。推荐用环境变量，是因为这样文件里不存任何
密钥；如果写进文件，请把文件设成只有自己可读（`chmod 600 config.yaml`），也不要放进仓库、备份或聊天里。

`pmwallets-copytrade status` 显示持仓、今日花费和仍在确认中的订单。如果机器人自己无法确认某笔订单是否成交，
它会保留这笔订单的额度预留（后续买入不会因此突破你的上限），并请你到 polymarket.com 核对后，在机器人停止时运行
`pmwallets-copytrade reconcile <key> --none` 或 `--filled <股数> --usdc <金额>`。每一个决策（包括每次跳过及原因）都追加写入
`pmw-data/decisions.<mode>.jsonl`，机器人打印的所有内容也会写入 `pmw-data/bot.<mode>.log`。

**出问题了？** 运行 `pmwallets-copytrade diagnose`，把生成的 `pmw-diagnose-<时间>.json.gz` 连同一句问题描述发到
support@pmwallets.com。文件里有机器人版本、`check` 结果、去掉密钥的配置、状态文件，以及最新的日志和决策记录。
其中**不含私钥和 API key**（先按字段删除，再按取值在整个文件里清除一遍），但会包含你的钱包地址、跟单的交易者、
你的成交记录和本机 IP。**不要直接发送 `config.yaml` 或 `.env`。**

## 决策规则

这些规则来自一个在 Polymarket 上实盘跑过的跟单机器人，每一条都对应一次丢单或一次被拒的订单。

**买入**（交易者买了）
- 跳过：超过 `maxFillAgeSec` 的旧成交（停机后的补发不能拿历史去买入）、低于 `minTargetNotionalUsdc` 的小单、
  你排除掉的角色（挂单/吃单）；
- 每笔交易者交易只跟一次；每个（交易者，结果）一个仓位，最多加仓 `maxBuysPerOutcome` 次；另有
  `maxOpenPositionsPerTarget` / `maxOpenPositions` / `maxDailySpendUsdc` 上限；
- 市场必须开放、接受订单，且不会在 `minSecondsToEndDate` 内结算；
- 最优卖价必须在 `[minPrice, maxPrice]` 内、比交易者成交价高出不超过 `maxSlippage`，盘口深度至少
  `minBookDepthUsdc`；
- 下单：在最优卖价按**固定股数 FOK**（`orderSizeUsdc` / 卖价），按 CLOB 的精度规则取整。故意按股数而不是按
  USDC 预算下单 —— 按预算的市价单会超额成交。

**卖出**（交易者卖了）
- `sellMode: all`：卖掉跟着**这位**交易者在该结果上买入的全部仓位。记在其他交易者名下的同一结果绝不动：
  最多卖「账户持有量 − 其他交易者的账面仓位」；如果算下来为零，就停下来提示你对账；
- 退出指令会落盘，按退避重试（重启后继续），直到仓位清掉。新鲜度限制不适用于卖出：交易者在机器人停机时
  退出了，机器人照样要退；
- 下单：在最优买价 **FAK**（能成交多少算多少）—— 部分退出好过完全退不出，剩下的继续重试。

**Polymarket V2 市场**（目前是灰度市场；2026-11-02 起所有新市场）
- 规则不变，只是走 Polymarket 的新交易所（ExchangeV3，份额存放在 PositionManager 而不是 Conditional Tokens）。
  市场走哪个交易所以 CLOB 市场信息里的 `version` 为准，并且必须与结果 id 的形状一致（V2 position id 不是哈希）。
  两者不一致 —— 或者 id 形如 V2 position、CLOB 却没说是 V2 —— 买入就跳过（`skipped_market_version`），
  退出则保留并重试：机器人绝不猜该向哪个交易所签名；
- **组合单**（多腿串关）通过 RFQ 报价，从不在订单簿上交易：一律跳过（`skipped_combo`）；
- 它们需要单独的授权 —— 见下面的账户一节。

**安全**
- **默认 dry-run**，实盘必须显式写 `mode: live`；
- **最多执行一次**：一笔成交在发出任何订单**之前**就写进状态文件标记为已决策，崩溃最多漏跟一次，绝不会重复下单。
  一个数据目录只能跑一个机器人，第二个实例会拒绝启动；
- **不漏记成交**：每笔订单发出前先落盘为「待确认」。交易所回报「被取消」的（这类回报曾带着真实的部分成交），
  会按订单号退避反复查询，直到确认成交或确认没有成交 —— 重启后也会继续。根本没收到回报的订单没有订单号可查：
  如果出现形状相符的成交，机器人不会去猜它属于谁（可能是你手动下的，也可能是跟另一位交易者的单），而是交给你
  `reconcile`；
- **核对链上结算**：Polymarket 先报撮合结果、再在链上结算，结算可能失败（FAILED 之后还可能变成 CONFIRMED）。
  机器人在撮合时就记账（跟单不等链），但从不记 FAILED 的成交：成交全部 FAILED 的订单保持待确认（预留额度不释放），
  之后有成交变成 CONFIRMED 就记上（一天后仍没有就交给 `reconcile`）。已记账的成交会一直核对到 CONFIRMED；记账 5 分钟后
  仍与账面不符的，日志里报 `settlement_mismatch` 错误并继续核对一天。CONFIRMED 比账面多的会立即补记（CONFIRMED 是终态）；
  比账面少的机器人不会自行改账（FAILED 还可能结算成功），
  请到 polymarket.com 核对：卖出失败没交出去的股数仍在钱包里。一天后仍未按账面结算的成交会继续保留它的保护
  （卖单的股数不会被任何退出卖掉，买单的预留额度和该标的不释放），直到你核对后运行
  `reconcile <key> --release --settled <实际结算的股数>`（买单填实际到账的股数；与账面不同时还要加 `--usdc <实际花费总额>`）。`status` 会列出仍在核对的成交。
  已知限制：结算更正发生在部分退出之后时，只修正持仓的平均成本，不回改已记录的那次卖出盈亏；没读到下单回包的部分成交，
  一天后交给人工（订单结束后 Polymarket 不再报告它的总成交量）。
  **降级到 1.1.0 以下之前**：先停掉机器人，用 1.1.0 对同一份配置运行 `status`，把所有待确认订单和仍在核对的成交
  （包括已过期的）都处理完 —— 旧版本会忽略并删掉这些记录，它们提供的保护也随之失效；
- 每 10 分钟清理一次已结算的市场，让它们不再占用仓位上限。

**部署在哪里。** PMWallets 的服务器在英国，但 Polymarket 不接受来自英国、美国、德国、法国等国家的新 API 订单
（[Polymarket：地区限制](https://docs.polymarket.com/api-reference/geoblock)）。**爱尔兰（AWS eu-west-1）**是离得最近、
又允许 API 下单的地区 —— 离我们的服务器和 Polymarket 在伦敦的服务器都近。`check` 会告诉你所在地区能不能下单。
实测延迟：https://pmwallets.com/zh/latency。

**每个账户只有一条推送流，机器人优先。** PMWallets 每个账户只保留一条 WebSocket。用 API key 建立的连接（机器人）
优先：pmwallets.com 上的实时推送页永远不会抢走机器人的流 —— 机器人在线时，推送页会提示并且不连接。两个 API 连接之间
**先连上的保留这条流**：同一个账户上的第二个机器人（另一把 key，或者同一个机器人启动了两次）会被拒绝，并报错退出。
要把流有意地换给新机器人，就在新的那个上设置 `pmwallets.takeover: true` —— 旧的会收到「被接管」并停止。机器人自己网络
闪断后的重连不需要这个设置。PMWallets 重启推送服务时，机器人会立刻重连，并补发断线期间漏掉的成交。

## 跟随聪明钱信号(可选,默认关闭)

Pro 或 Max 账户可以让机器人在 PMWallets 信号触发时买入:多个被跟踪的钱包在短时间内买入同一方向。在配置里打开 `signals`:

```yaml
signals:
  enabled: true
  source: official        # official = PMWallets 官方名单;mine = 你在 pmwallets.com 设置的规则
  orderSizeUsdc: 10       # 每个信号买入的金额
  minWallets: 3           # 至少几个钱包
  minTotalUsdc: 5000      # 这些钱包合计买入至少多少
  maxAgeSec: 120          # 超过这个时间的信号不买
  maxSlippage: 0.05       # 盘口比钱包平均入场价高出这么多就不买
  maxOpenPositions: 5     # 信号最多同时持有几个结果
  categories: []          # 例如 [sports, politics];空 = 全部
  exitOnFading: false     # true = 钱包卖出一半后退出(只在信号触发后 6 小时内判断);false = 持有到结算
```

**`live` 模式下会用真钱下单。** 先用 `dry-run` 看决策日志。`risk.maxDailySpendUsdc`、`copy.maxOpenPositions`、`copy.minPrice`/`maxPrice`、`copy.minBookDepthUsdc` 和结算时间限制都照常生效。同一个信号只处理一次,同一个结果只买一次。信号每 `pollSec` 秒读取一次,不是即时成交,价格可能已经变化。

## 给 AI agent 和脚本用

除了 `run`，机器人还有一组输出 JSON 的单次命令，让 AI agent（或脚本）自己判断、自己下单——比如处理
`pmwallets watch --exec` 交给它的成交。它们用同一份配置，由 `mode` 决定：`dry-run` 按实时盘口模拟、什么都不发，
`live` 真实下单。

```bash
pmwallets-copytrade market <tokenId>       # 市场问题、各 outcome、价格、盘口
pmwallets-copytrade balance                # 可用 USDC、授权
pmwallets-copytrade positions              # 持仓、市值、盈亏
pmwallets-copytrade trades --limit 20
pmwallets-copytrade order buy <tokenId> --usdc 5 --max-price 0.45 --key <eventId>
pmwallets-copytrade order sell <tokenId> --all --min-price 0.40 --key <eventId>:exit
pmwallets-copytrade mcp --config /绝对路径/config.yaml     # 同样的能力，作为 MCP 工具
```

- BUY 是全部成交否则取消（FOK）；`--usdc` 是上限（按限价算股数，花费不会超过它）。SELL 能成交多少成交多少，其余
  取消（FAK），不超过账户持有量。
- `--key` 让重试安全：下单前先把 key 写进 `dataDir`，同一个 key 永远不会下第二单。用成交的 `eventId` 即可。
- `status: unknown`（或 `verify: true`）表示可能已成交——再下单前先查 `trades`。退出码 0 = 已成交或 dry_run，
  2 = 没成交，3 = 不确定。
- 这些订单是你自己的交易，不计入机器人的账（持仓、每日上限）。不要用它卖掉正在运行的机器人替某个目标持有的仓位。

## 配置

`pmwallets-copytrade init` 会生成带注释的 `config.yaml`。文件里的 `${NAME}` 会被替换成环境变量 `NAME` 的值；
变量不存在时机器人拒绝启动。非法值在启动时就会报错，不会被悄悄忽略。

### 为机器人准备一个 Polymarket 账户（推荐做法）

给机器人**单独开一个账户**，里面只放你愿意让它去交易的钱。这是我们推荐并写成文档的做法，照着一步步来：

> **这种方式已经过真金白银的实测** —— 用 MetaMask(或其他浏览器钱包)连接 polymarket.com 注册的账户，用这个钱包自己的私钥签名。
> 邮箱或 Google 注册的账户、较早的 Safe / Proxy 账户以及普通钱包，代码上支持，但我们没有实盘跑过。能新建的话，请按下面的步骤新建，
> 不要复用那几类账户。

1. **新建一个钱包账户**：在 MetaMask（或 Rabby）里点账户菜单 → *添加账户*。这个账户只用来干这一件事。
2. **在 [polymarket.com](https://polymarket.com) 用这个钱包注册**：在登录弹窗里选择 MetaMask 连接。
   2026-05-04 之后在 polymarket.com 创建的账户都是 **Deposit Wallet**，也就是 `signatureType: 3`。
3. **充一小笔钱**：在 polymarket.com 点 *Deposit*。polymarket.com 上显示的余额就是机器人能用的余额。
4. **记下两个值：**
   - `funderAddress` —— polymarket.com **个人资料菜单**里显示的账户钱包地址（不是 MetaMask 地址）；
   - `privateKey` —— 第 1 步那个 MetaMask 账户的私钥（MetaMask → *账户详情* → *显示私钥*）。推荐设成环境变量
     `POLY_PRIVATE_KEY`（见上文），也可以直接写进 `config.yaml`。
     放在环境变量里，不要写进 `config.yaml`。
5. **填配置**：`signatureType: 3`、`privateKey: ${POLY_PRIVATE_KEY}`、`funderAddress: ${POLY_FUNDER_ADDRESS}`，然后运行
   **`pmwallets-copytrade check`**。它不会下单；必须显示出你的余额，并提示 *account may open positions*。
6. 先用 `mode: dry-run` 跑，决策日志看着没问题了，再改成 `mode: live`，`copy.orderSizeUsdc` 先设小一点。

为什么要单独开账户：机器人拿着的私钥能动这个账户里的所有钱，跟单不应该有机会碰到你没打算拿来冒险的资金。私钥只在你本机。

### 已经有账户？判断它是哪种类型（`polymarket.signatureType`）

第一行(用 MetaMask 等浏览器钱包连接注册的账户)已实盘测过。其余几行按 Polymarket 官方文档写成，但没有用这个机器人实测过：
请先跑 `check`,再跑 `dry-run`,再用很小的 `copy.orderSizeUsdc` 上实盘，遇到问题发邮件到 support@pmwallets.com。

类型决定用哪把私钥签名、钱放在哪个地址（[Polymarket 官方说明](https://docs.polymarket.com/trading/wallets-auth)）。
这一项**没有默认值** —— 不填机器人就拒绝实盘，因为按错误的类型签名，所有订单都会被拒。

| `signatureType` | 你的账户属于这种，如果…… | `privateKey` | `funderAddress` |
|---|---|---|---|
| **3** · Deposit Wallet ✅ 已实测 | 是 **2026-05-04 当天或之后**在 polymarket.com 用 MetaMask 等浏览器钱包连接创建的 | 这个浏览器钱包的私钥 | 个人资料菜单里的账户钱包地址（不是 MetaMask 地址） |
| **3** · Deposit Wallet（未实测） | 是 **2026-05-04 当天或之后**在 polymarket.com 用邮箱或 Google 创建的 | polymarket.com 允许你导出的该账户登录钱包的私钥 | 个人资料菜单里的账户钱包地址 |
| **2** · Safe Wallet | 是 **2026-05-04 之前**用 MetaMask、Rabby 等浏览器钱包连接注册的 | 这个浏览器钱包的私钥 | 个人资料菜单里的账户钱包地址（不是 MetaMask 地址） |
| **1** · Proxy Wallet | 是 **2026-05-04 之前**用邮箱或 Google（Magic）注册的 | polymarket.com 允许你导出的 Magic 私钥（在设置里找 *Export Private Key*） | 个人资料菜单里的账户钱包地址 |
| **0** · 普通钱包 | 你直接用自己的地址交易，钱就在这个地址上，不经过 polymarket.com 账户 | 这个地址的私钥 | 同一个地址（可不填） |

普通钱包（类型 0）在第一次交易前，还要自己在链上授权 Polymarket 的交易所合约 —— 机器人不会替你做（参考
Polymarket 的[授权示例](https://github.com/Polymarket/py-clob-client-v2/blob/main/examples/account/approve_allowances.py)）。
在 polymarket.com 上创建的账户（类型 1–3）由 Polymarket 设置好。

**Polymarket V2 市场还需要两项授权**：上面的授权不包括 ExchangeV3（`0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`）。
买入需要 pUSD（`0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB`）对 ExchangeV3 `approve`；卖出需要 PositionManager
（`0x006F54F7f9A22e0000CC2AB60031000000ae9fEF`）`setApprovalForAll(ExchangeV3, true)`
（[Polymarket：V2 迁移](https://docs.polymarket.com/migrate/polymarket-v2/api-integrations)）。普通钱包要自己发这两笔
（上面的授权示例目前还不包含它们）；polymarket.com 上创建的账户，在 polymarket.com 弹出授权提示时确认即可。
`check` 会单独一行报告 pUSD 对 ExchangeV3 的授权；它看不到 PositionManager 那一项：缺了它，V2 市场的卖出会被拒绝并重试。

**授权要给最大额度。** 2026-12-29 起 Polymarket 只认最大额度的 pUSD 授权（`2^256 − 1`，即
`approve(spender, type(uint256).max)` 设的值）：授权额度小于最大值的钱包，下单一律按授权不足拒绝，即使额度够这笔单。
`check` 遇到低于最大值的授权会报错并列出合约地址，对该合约重新授权最大额度即可。

不管哪种类型，改成 `mode: live` 之前都先运行 `pmwallets-copytrade check`。如果 polymarket.com 上有钱、`check` 却显示余额
$0，说明类型或地址填错了。Polymarket 还限制部分地区交易；账户只能平仓时，`check` 会提示。

### 全部配置项

| 配置项 | 默认值 | 作用 |
|---|---|---|
| `mode` | `dry-run` | `dry-run` 只记录每个决策，按盘口最优价模拟成交；`live` 真实下单。 |
| `pmwallets.apiKey` | —（必填） | PMWallets API key（`pmw_…`，在 [pmwallets.com/keys](https://pmwallets.com/keys) 创建）。 |
| `pmwallets.baseUrl` | `https://api.pmwallets.com` | PMWallets API 地址。 |
| `pmwallets.takeover` | `false` | 从当前占着这个账户推送流的客户端手里接管（对方会停止）。默认：对方在线时拒绝启动。 |
| `polymarket.signatureType` | — | 账户类型 0–3，见上文。没有默认值：`mode: live` 和 `check` 必填。 |
| `polymarket.privateKey` | — | 签名订单用的私钥。实盘必填。推荐写成 `${POLY_PRIVATE_KEY}` 并设置这个环境变量；直接写私钥也能用（文件要保管好）。 |
| `polymarket.funderAddress` | — | 存放资金的地址。实盘必填（`signatureType` 为 0 时可不填）。 |
| `polymarket.apiKey` / `apiSecret` / `apiPassphrase` | 自动派生 | Polymarket CLOB API 凭据；不填则启动时由 `privateKey` 派生。 |
| `polymarket.clobUrl` | `https://clob.polymarket.com` | Polymarket CLOB 地址。 |
| `targets` | `[]` | 要跟的实体（0x 地址；拥有地址后也可以写榜单代号）。留空 = 跟你账户订阅的所有实体。 |
| `targets[].orderSizeUsdc` | 同 `copy.orderSizeUsdc` | 单个目标的下单金额。 |
| `targets[].maxBuysPerOutcome` | 同 `copy.maxBuysPerOutcome` | 单个目标在同一结果上的最多买入次数。 |
| `copy.orderSizeUsdc` | `10` | 每次跟买花多少 USDC，按最优卖价折算成股数，并向下取整到 CLOB 接受的数量。 |
| `copy.roles` | `[taker, maker]` | 跟目标的吃单成交、挂单成交，或两者都跟。吃单更好跟。 |
| `copy.maxBuysPerOutcome` | `3` | 同一结果最多跟买几次（分批加仓），之后只持有。 |
| `copy.maxOpenPositions` | `20` | 所有目标合计同时持有的结果数（待确认的买单也算）。 |
| `copy.maxOpenPositionsPerTarget` | `5` | 每个目标同时持有的结果数。 |
| `copy.maxFillAgeSec` | `60` | 目标的买入到达机器人时超过这个秒数就不跟（停机后补发的旧成交不能拿来买入）。卖出不受此限制。 |
| `copy.minTargetNotionalUsdc` | `25` | 目标买入金额低于它就忽略。 |
| `copy.minPrice` / `copy.maxPrice` | `0.05` / `0.95` | 最优卖价在这个区间内才买。 |
| `copy.maxSlippage` | `0.03` | 最优卖价比目标成交价高出超过它就跳过（0.03 = 3 美分）。 |
| `copy.minBookDepthUsdc` | `50` | 我们要吃的那一侧盘口不足这么多 USDC 就跳过。 |
| `copy.minSecondsToEndDate` | `60` | 离结算不足这么多秒的市场不买。 |
| `copy.maxSecondsToEndDate` | `0` | 离结算超过这么多秒的市场不买；`0` = 不限。 |
| `copy.sellMode` | `all` | `all`：目标卖出时，卖掉跟随该目标在该结果上买入的仓位。`none`：持有到结算。 |
| `risk.maxDailySpendUsdc` | `200` | 每个 UTC 日跟买的总金额上限（含待确认订单）；`0` = 不限。 |
| `dataDir` | `./pmw-data` | 状态、推送游标、锁文件和决策日志的存放目录。 |

### 命令、环境变量与文件

| | |
|---|---|
| `pmwallets-copytrade init [file]` | 生成示例配置。 |
| `pmwallets-copytrade run [--config file] [--json]` | 启动机器人（`--json`：每个事件一行 JSON 日志）。 |
| `pmwallets-copytrade check [--config file]` | 不下单地检查实盘准备：key、订阅、账户类型、余额、限制。 |
| `pmwallets-copytrade status [--config file]` | 持仓、今日花费、待确认订单、正在重试的退出。 |
| `pmwallets-copytrade reconcile [<key> --none \| <key> --filled <股数> --usdc <金额> \| <key> --release --settled <股数> [--usdc <金额>]]` | 人工确认机器人自己无法核实的订单；`--release` 在你核对实际结算股数后，解除一天后仍未结算的成交的保护。需在机器人停止时运行。 |
| `pmwallets-copytrade diagnose [--config file]` | 生成给技术支持的 `pmw-diagnose-<时间>.json.gz`（不含密钥，见上文）。 |
| `pmwallets-copytrade --version` | 显示版本号。 |
| `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY` | PMWallets API、WebSocket 和 Polymarket CLOB 都会走代理。 |
| `<dataDir>/state.<mode>.json` | 持仓、已决策的成交、待确认订单、待退出任务、今日花费。 |
| `<dataDir>/stream.<mode>.json` | 推送流重启后从哪里继续。 |
| `<dataDir>/decisions.<mode>.jsonl` | 每一个决策，包括每次跳过及原因。满 20 MB 轮转，保留 5 份旧文件（`.1` … `.5`）。 |
| `<dataDir>/bot.<mode>.log` | `run` 打印的全部内容，每个事件一行 JSON，第一行是版本号。满 10 MB 轮转，保留 5 份旧文件。 |
| `<dataDir>/lock.<mode>` | 同一数据目录、同一模式只允许一个机器人。 |

## 开发

```bash
pip install -e '.[dev]'   # or: uv pip install -e . pytest pytest-asyncio
pytest
```

`config.yaml`、状态文件和锁文件与 Node.js 版通用。`testdata/` 是两个实现都必须通过的契约用例 —— 两个仓库里保持一致。

把 `PolymarketGateway` 当库用：`buy_fok`、`sell_fak`、`token_balance` 多了一个可选的最后参数 `v2`。`True` 表示经 ExchangeV3
交易 Polymarket V2 position；不传（`None`）或 `False` 仍走 CTF，所以 V2 之前写的代码对 CTF token 照常可用。V2 position id
不带 `True`、或者组合单 id（无论传什么），都会在签名和发送之前被拒绝（`token_balance` 抛错）。`Exchange` 协议的参数同样可选。
token id 必须是规范的十进制字符串（不能是十六进制、不能带符号、空白或前导零）：其他写法在查询或交给 SDK 之前就被网关的每个方法拒绝，
机器人对这类成交直接跳过（`skipped_invalid_token_id`）。

## 相关链接

- [Polymarket 聪明钱排行榜](https://pmwallets.com/zh) —— 从 Polygon 链上计算的 Polymarket 盈利交易者，胜率带置信区间
- [Polymarket 跟单指南](https://pmwallets.com/zh/copy-trading) —— 哪些钱包值得跟，以及怎样及时拿到他们的成交
- [怎样向 Polymarket 聪明钱学习](https://pmwallets.com/zh/learn) —— 读懂一份战绩：置信区间、挂单与吃单、擅长的市场
- [PMWallets API 文档](https://pmwallets.com/zh/docs) —— WebSocket 与 Webhook 成交推送、补发接口、交易历史导出
- [成交推送实测延迟](https://pmwallets.com/zh/latency) —— 出块到推送的 p50 / p95，实时公布
- [追踪 Polymarket 钱包的几种做法对比](https://pmwallets.com/zh/compare) —— 官方榜单、免费追踪器、SQL 看板
- [常见问题](https://pmwallets.com/zh/faq) · [English site](https://pmwallets.com)

## 代理

PMWallets API、WebSocket 与 Polymarket CLOB 都会读取 `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY`。

## 免责声明

`mode: live` 时本软件会用真金白银下真实订单。跟出去的单不是交易者的那一单：价格可能已经变了、有手续费、
流动性是共享的。过往结果不预示未来。PMWallets 提供的是交易者做了什么的数据，不是投资建议。风险自负；
许可证见 [LICENSE](LICENSE)（MIT）。
