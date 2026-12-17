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

`engine.smoke.example.toml` 使用 Binance mainnet partial top-20 websocket snapshot fallback（仍不走 REST、不发真实订单），因为部分机房/地区会被 `fapi.binance.com` REST 返回 451；生产全量深度仍默认使用严格 REST snapshot + incremental `pu/u` 同步。终端 smoke 应出现 `QUOTE`、`SIGNAL`、`FILL`、`EXEC`、`SUMMARY`、`DECISION_LATENCY`、`PAIR_LATENCY` 与 `ORDER_LATENCY` 行；`dir=S:BIN/B:BYB` 表示做空 Binance、做多 Bybit，反向则相反。当前 runner 面向 dry-run 串联验证；开启 live 前仍需接入两所 instrument filters（tickSize/stepSize/minQty）并统一量化订单价格与数量。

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
