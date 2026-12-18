# DD Strategy Bot

多平台永续合约（Perp）策略系统

## 📖 项目简介

DD Strategy Bot 是一个免费开源的多平台永续合约策略系统，支持多个交易所的统一接口，方便策略开发和部署。

## 👤 作者

**Twitter:** [@ddazmon](https://twitter.com/ddazmon)

## 📜 开源协议

本项目免费开源，欢迎使用和贡献。**使用本项目时，请务必标明作者 Twitter: @ddazmon**

## 🎯 功能特性

- ✅ 统一的适配器接口，支持多交易所
- ✅ 网格交易策略
- ✅ 自动撤单和下单
- ✅ 持仓管理和自动平仓
- ✅ 可配置的策略参数
- ✅ 支持 StandX、GRVT、VAR 等多个平台
- ✅ 技术指标计算（ADX 等）

## 🦀 Rust Perp-Perp 套利引擎骨架

仓库根部新增独立 Cargo Workspace，用于工业级跨交易所永续合约基差与资金费率对冲套利系统。架构与状态机设计见 [docs/perp-perp-spread-funding-arbitrage-architecture.md](docs/perp-perp-spread-funding-arbitrage-architecture.md)；SIMD/zero-copy、Transport、绑核、TCP 与 Colocation 调优路径见 [docs/latency-optimization-guide.md](docs/latency-optimization-guide.md)。

首发 venue adapters 覆盖 Binance USDT-M Futures 与 Bybit V5 Linear：WSS depth/mark-price/ticker 订阅、Binance REST snapshot + `pu/u` 连续性重构、Bybit snapshot/delta `u/seq` 校验、HMAC-SHA256 signed order transport、IOC/PostOnly/reduce-only market 映射、server-clock offset calibration、ping RTT 与 dry-run latency distribution。`config/engine.example.toml` 默认 `execution_mode = "dry_run"`；切真实发单时设为 `"live"` 并只通过环境变量注入 `BINANCE_API_KEY/BINANCE_API_SECRET` 与 `BYBIT_API_KEY/BYBIT_API_SECRET`，不要把密钥写入 TOML 或仓库。

```bash
cargo test --workspace
cargo bench -p perp-market-data --bench depth_decode --no-run
PERP_ENGINE_CONFIG=config/engine.example.toml cargo run -p perp-engine

# 公网主网 dry-run smoke：订阅真实 Binance/Bybit 行情，输出 VWAP 价差、
# 一次确定性 partial-fill -> chase-timeout -> reduce-only flatten 模拟，然后用 SIGINT 优雅退出。
./scripts/smoke-e2e.sh 12s
```

`engine.smoke.example.toml` 使用 Binance mainnet partial top-20 websocket snapshot fallback（仍不走 REST、不发真实订单），因为部分机房/地区会被 `fapi.binance.com` REST 返回 451；生产全量深度仍默认使用严格 REST snapshot + incremental `pu/u` 同步。终端 smoke 应出现 `QUOTE`、`SIGNAL`、`FILL`、`EXEC`、`SUMMARY`、`DECISION_LATENCY`、`PAIR_LATENCY` 与 `ORDER_LATENCY` 行；`dir=S:BIN/B:BYB` 表示做空 Binance、做多 Bybit，反向则相反。smoke 中的 `[instrument_filters."venue:symbol"]` 只是受限网络下的 dry-run fallback；live 模式不会使用这些静态覆盖值。

### 生产部署与实盘配置（Rust engine）

启动时 engine 会拉取并缓存权威 instrument metadata：

| Venue | Public metadata endpoint | 缓存字段 |
| --- | --- | --- |
| Binance USDT-M | `GET /fapi/v1/exchangeInfo` | `tick_size`、`step_size`、`min_qty`、`min_notional` |
| Bybit V5 Linear | `GET /v5/market/instruments-info` | `tick_size`、`step_size`、`min_qty`、`min_notional` |

所有订单在 gateway 编码与网络提交前都会经过统一 precision/notional normalizer：买单限价按 `tick_size` 向下截断、卖单限价向上截断；数量按 `step_size` 向下截断；跨所双腿数量先对齐到两边 step 的最小公倍数；随后校验 `min_qty` 与 `min_notional`（market reduce-only 使用本地 `reference_price` 估算）。不满足规则的订单会在本地拒绝，不会发送到交易所。

实盘只能通过环境变量注入密钥，严禁写入 TOML、命令行历史或仓库：

```bash
# 交互式输入，避免密钥进入 shell 命令行/历史；生产建议使用 secret manager 或 systemd EnvironmentFile。
read -r -s -p 'BINANCE_API_KEY: ' BINANCE_API_KEY; export BINANCE_API_KEY; echo
read -r -s -p 'BINANCE_API_SECRET: ' BINANCE_API_SECRET; export BINANCE_API_SECRET; echo
read -r -s -p 'BYBIT_API_KEY: ' BYBIT_API_KEY; export BYBIT_API_KEY; echo
read -r -s -p 'BYBIT_API_SECRET: ' BYBIT_API_SECRET; export BYBIT_API_SECRET; echo
```

生产 TOML 最小改动：

```toml
binance_symbols = ["BTCUSDT"]
bybit_symbols  = ["BTCUSDT"]

[binance]
execution_mode = "live"
rest_endpoint = "https://fapi.binance.com"
public_ws_endpoint = "wss://fstream.binance.com/public/ws"
market_ws_endpoint = "wss://fstream.binance.com/market/ws"
use_partial_book_snapshots = false  # 生产必须保持严格 REST snapshot + pu/u sync

[bybit]
execution_mode = "live"
rest_endpoint = "https://api.bybit.com"
category = "linear"
```

建议上线顺序：

1. 在目标机房执行 `cargo test --workspace` 与 `./scripts/smoke-e2e.sh 12s`，确认 metadata 拉取、WSS、RTT 与 SIGINT 摘要正常。
2. 先用 `dry_run` 对比生产行情的 `QUOTE/SIGNAL` 日志至少一个资金费周期；确认 `target_notional` 大于两腿 `min_notional` 且数量对齐后仍满足策略预期。
3. 使用仅开 Futures/合约交易权限、关闭提现权限、绑定 IP 白名单的独立子账号 API key；生产服务器必须具备稳定 NTP，engine 仍会重复校准 server-clock offset 并后台刷新。
4. 切 `"live"` 后先以最小可交易名义金额运行，并人工确认首笔双腿回报、持仓方向与 reduce-only flatten 行为。
5. 部署地域、VPC/direct-connect、内核/IRQ/绑核与 TCP 调优按 [docs/latency-optimization-guide.md](docs/latency-optimization-guide.md) 执行。

当前仍需在投入大资金前完成的运营防线：强平缓冲联动减仓、账户级 kill-switch 与报警通道。Ctrl+C 会清理本地状态并等待执行任务退出，但不会替你对已存在的交易所持仓做全账户 reconciliation。

### Ledger 与笔级盈亏追踪

`perp-ledger` 使用 dedicated worker thread + bounded non-blocking MPSC channel：执行热路径只复制 `ExecutionReport` 并 `try_send`，磁盘/SQLite I/O 全部在后台线程完成；通道满时丢弃事件并暴露 `dropped_events`，绝不阻塞下单状态机。

核心输出：

- `fills.jsonl`：笔级 fill journal，包含 action、双腿 venue/side/order id、目标/成交量、均价、手续费、滑点 bps、position-after 与 weighted-average realized gross PnL；重启时回放恢复最新仓位，容忍断电造成的最后一条 torn tail。
- `trades.jsonl`：每个原子执行生命周期完成后的 `ArbitrageRoundTrip` 快照，包含 Open/Chase/Flatten/Close 分段、双腿汇总、`gross_pnl_usd`、`total_fee_usd`、`net_pnl_usd`、`net_bps` 与 hedged spread capture。
- `ledger.sqlite3`（`sqlite_enabled=true` 时）：`fills`、`round_trips`、`daily_summary` 表，按 symbol/time 建索引；`query_aggregate_metrics` 可聚合累计净 PnL、胜率与成交量加权平均滑点。
- `state_summary.json`：atomic tmp+rename 导出 metrics、账户快照与最近 50 笔 fill，可直接供 Web/监控面板消费。
- Ctrl+C 退出时终端打印 ASCII round-trip reconciliation 表与汇总指标。

live 模式下后台 account snapshot loop 会周期性调用 Binance `GET /fapi/v2/account` 与 Bybit `GET /v5/account/wallet-balance` + `/v5/position/list`，填充 used margin、available balance、交易所权威净仓位和 unrealized PnL；首次快照还会作为启动前既有持仓的 weighted-average cost basis。dry-run 不发私有账户请求，margin/balance 字段保持 `null`。

配置示例：

```toml
[ledger]
enabled = true
directory = "state/ledger"
channel_capacity = 4096
jsonl_enabled = true
sqlite_enabled = true
sync_data = true
state_export_interval_ms = 5000
account_snapshot_interval_ms = 5000
recent_fill_limit = 50
```

注意：当前策略 runner 尚未实现“价差收敛后自动双腿平仓”的调度器；ledger 已支持 Close action 与完整 round-trip 核算，现有 Open/Chase/Flatten 会正确入账。只有在仓位实际被 reduce/close 时才会产生 realized gross PnL，单纯开仓的跨所价差会作为 `hedged_spread_capture_usd` 暴露而不会虚报为已实现利润。Binance USDT 手续费会精确入账；若账户启用 BNB 等非 USDT 手续费抵扣，相关金额会以 `unconverted_fee` 原币种暴露，不会用未知汇率伪装成 USDT。

## 🚀 快速开始

### 下载项目

#### 方法 1: 使用 Git（推荐）

```bash
# 首次下载
git clone https://github.com/Dazmon88/DD-strategy-bot.git
cd DD-strategy-bot

# 更新代码（后续更新时使用）
git pull origin main
```

#### 方法 2: 使用 wget（无需 Git）

```bash
# 下载项目压缩包
wget https://github.com/Dazmon88/DD-strategy-bot/archive/refs/heads/main.zip

# 解压
unzip main.zip

# 进入项目目录
cd DD-strategy-bot-main
```

#### 方法 3: 使用 curl（无需 Git）

```bash
# 下载项目压缩包
curl -L -o DD-strategy-bot.zip https://github.com/Dazmon88/DD-strategy-bot/archive/refs/heads/main.zip

# 解压
unzip DD-strategy-bot.zip

# 进入项目目录
cd DD-strategy-bot-main
```

**注意：** 如果系统没有 `unzip` 命令，可以使用以下命令安装：
- **Ubuntu/Debian:** `sudo apt-get install unzip`
- **CentOS/RHEL:** `sudo yum install unzip`
- **macOS:** `brew install unzip`（需要先安装 Homebrew）

**更新代码提示：** 如果使用 Git 下载的项目，后续更新时使用 `git pull origin main`。如果本地有修改，建议先备份配置文件。

## 📦 安装依赖

### 创建虚拟环境（推荐）

使用虚拟环境可以避免依赖冲突，推荐在安装依赖前先创建虚拟环境。

#### Linux/macOS:

```bash
# 创建虚拟环境
python3 -m venv venv

# 激活虚拟环境
source venv/bin/activate
```

#### Windows:

```bash
# 创建虚拟环境
python -m venv venv

# 激活虚拟环境
venv\Scripts\activate
```

激活虚拟环境后，命令行提示符前会显示 `(venv)` 标识。

**退出虚拟环境：** 在任何系统上，只需输入 `deactivate` 即可退出虚拟环境。

### 基础依赖

```bash
pip install -r requirements.txt
```

### TA-Lib 安装说明

**注意**：TA-Lib 需要先安装系统级依赖，然后才能通过 pip 安装 Python 包。

**Linux (Ubuntu/Debian):**
```bash
sudo apt-get update
sudo apt-get install ta-lib
pip install TA-Lib
```

**macOS:**
```bash
brew install ta-lib
pip install TA-Lib
```

**Windows:**
```bash
# 方法1: 下载预编译的 wheel 文件
# 访问 https://www.lfd.uci.edu/~gohlke/pythonlibs/#ta-lib
# 下载对应 Python 版本的 .whl 文件，然后安装：
pip install TA_Lib-0.4.28-cp39-cp39-win_amd64.whl

# 方法2: 使用 conda
conda install -c conda-forge ta-lib
```

如果遇到安装问题，请参考 [TA-Lib 官方文档](https://ta-lib.org/install/)。

## 🔗 交易所邀请链接

使用以下邀请链接注册，可获得返佣优惠：

### StandX
- **返佣比例：** 5%
- **邀请链接：** https://standx.com/referral?code=Dazmon88

### GRVT
- **返佣比例：** 35%
- **邀请链接：** https://grvt.io/?ref=Dazmon

### VAR
- **返佣优惠：** 点差全返
- **邀请链接：** https://omni.variational.io/?ref=OMNINU3G7KVK

## ⚠️ 风险提示

- 本策略仅供学习和研究使用
- 加密货币交易存在高风险，可能导致资金损失
- 使用前请充分了解策略逻辑和风险
- 建议在测试环境充分测试后再使用真实资金
- 作者不对使用本策略造成的任何损失负责

## 📝 许可证

本项目采用开源许可证，免费使用。使用本项目时，请标明作者 Twitter: **@ddazmon**

## 📧 联系方式

如有问题或建议，请通过 Twitter 联系：[@ddazmon](https://twitter.com/ddazmon)

---

**免责声明：** 本软件仅供学习和研究使用。使用本软件进行交易的所有风险由使用者自行承担。作者不对任何交易损失负责。
