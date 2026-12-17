# Perp-Perp Spread & Funding Carry Arbitrage Engine 架构设计

## 1. 目标与非目标

本系统用于跨交易所永续合约基差与资金费率对冲套利：在 Venue A 卖出高估永续、Venue B 买入低估永续（或反向），赚取真实盘口可成交价差与资金费差，同时把单腿敞口、保证金强平和 ADL 风险作为一等公民处理。

核心目标：

1. **真实可成交价格**：所有信号只使用目标名义金额下沿 L2 深度遍历得到的 taker VWAP，不使用买一卖一 mid-price。
2. **双腿原子化风险控制**：双腿并发 IOC；出现成交数量不齐时，在 50–100ms 级窗口内追平，失败后立刻 reduce-only 反向平掉过量腿并冷却。
3. **独立保证金强平防御**：按交易所独立监控保证金率、预估强平价缓冲和 ADL 分位；任何单腿接近强平都必须两腿对称减仓。
4. **确定性低延迟**：Rust + Tokio；行情、策略、执行、风控之间使用显式事件边界和无锁/少锁数据结构，关键路径不依赖 Python 或外部服务。

非目标（本骨架暂不实现）：

- 生产级交易所私有 WebSocket/REST 认证细节。
- 跨交易所合约乘数、最小下单量、tick size 的完整自动归一化。
- 撮合回放、实盘容量模型和资金费预测模型训练。

## 2. 总体架构

```mermaid
flowchart LR
    subgraph VenueA[Exchange Venue A]
        AWS[WS L2/Trades]
        AREST[REST Positions/Orders]
    end
    subgraph VenueB[Exchange Venue B]
        BWS[WS L2/Trades]
        BREST[REST Positions/Orders]
    end

    AWS --> MD[market-data<br/>Normalizer + L2 Book Builder]
    BWS --> MD
    MD --> ST[strategy<br/>VWAP Spread + Funding Carry]
    ST --> SM[Signal Monitor / throttler]
    SM --> EX[execution<br/>Atomic Spread Executor]
    EX --> AGW[Venue A Order Gateway]
    EX --> BGW[Venue B Order Gateway]
    AGW --> AREST
    BGW --> BREST

    AREST --> RK[risk<br/>Margin/Liquidation/ADL Guard]
    BREST --> RK
    EX --> RK
    RK -->|reject / deleverage / circuit-break| SM
    RK -->|reduce-only symmetric ladder| EX

    EX --> OBS[Audit/Event Log/Metrics]
    MD --> OBS
    RK --> OBS
```

### Cargo Workspace 模块边界

| Crate | 责任 | 关键类型 |
|---|---|---|
| `perp-core` | 跨模块共享类型、订单簿、VWAP | `LocalOrderBook`, `Signal`, `OrderRequest`, `ExecutionReport`, `RiskMetrics` |
| `perp-market-data` | WebSocket 规范化、心跳、sequence gap、L2 订单簿重建 | `MarketDataEvent`, `OrderBookAssembler`, `HeartbeatMonitor`, `MarketDataConnector` |
| `perp-strategy` | 目标名义金额 VWAP 信号、扣费扣滑点净期望、资金费边缘 | `SpreadSignalEngine`, `SpreadModelConfig` |
| `perp-execution` | 双腿并发 IOC、追单、止损平仓、冷却、状态机日志 | `AtomicSpreadExecutor`, `SpreadOrderState`, `LegDeviationLog` |
| `perp-risk` | 单腿敞口、独立保证金强平线、ADL、熔断、对称阶梯减仓 | `MarginGuard`, `RiskAssessment`, `CircuitBreaker` |
| `perp-engine` | 进程编排与事件总线骨架 | `Engine`, `EngineConfig` |

## 3. 行情与订单簿设计

### 3.1 数据路径

每个交易所 adapter 必须完成：

1. 建立私有/公共 WebSocket，订阅 L2 depth、trade、心跳。
2. 将交易所原始格式转换为 `MarketDataEvent`。
3. 首帧必须是 snapshot；delta 在 snapshot 前到达则缓存或丢弃并重订阅。
4. 维护 sequence：`expected = previous + 1` 不满足时触发 resubscribe，不得继续用脏簿计算信号。
5. 心跳超时后立即把该 venue 标记为 stale，策略层禁止用 stale book 开仓。

`OrderBookAssembler` 的行为：

- snapshot：清空并重建双边簿。
- delta：`quantity = 0` 删除价位，否则 upsert。
- bids 按价格降序遍历，asks 按价格升序遍历。
- sequence gap 返回错误，由上层触发重订阅和策略冷却。

### 3.2 禁止 Mid-Price 陷阱

错误示例：

```text
spread = mid_A - mid_B
```

该值无法回答“目标名义金额是否真的能成交”。尤其在高波动时，top-of-book 只有很小数量，mid-price 会系统性高估可套利空间。

正确方式：对目标名义金额 `target_notional` 沿真实 L2 深度逐档消耗：

```text
remaining = target_notional
for level in depth_side:
    take_notional = min(level.price * level.quantity, remaining)
    take_quantity = take_notional / level.price
    accumulate(take_quantity, take_notional)
vwap = accumulated_notional / accumulated_quantity
```

- 卖出开仓/平仓消耗 bids。
- 买入开仓/平仓消耗 asks。
- 如果可见深度不足，信号必须标记为 incomplete，不得下单。

## 4. 净利差与资金费 Carry 模型

对“Venue A 卖出、Venue B 买入”的方向：

```text
Gross_Spread = Sell_VWAP_VenueA - Buy_VWAP_VenueB
Fee_A = Sell_VWAP_VenueA * Taker_Fee_Rate_A
Fee_B = Buy_VWAP_VenueB  * Taker_Fee_Rate_B
Net_Spread = Gross_Spread - Fee_A - Fee_B - Slippage_Buffer
```

这对应需求中的公式：

```text
Net_Spread = (Sell_VWAP_VenueA - Buy_VWAP_VenueB) - Taker_Fee_A - Taker_Fee_B - Slippage_Buffer
```

其中 `Taker_Fee_A/B` 必须转换为**每 1 个 base contract 的价格成本**，不能直接扣除原始费率百分比。

可行动作条件：

```text
Net_Spread + Predicted_Funding_Edge >= Min_Net_Spread
```

`Predicted_Funding_Edge` 建议拆成：

```text
funding_edge = expected_funding_received - expected_funding_paid - borrow_or_transfer_cost - execution_cost_reserve
```

生产实现中还要加入：

- 资金费结算时间距离与不确定性折扣。
- 两腿 mark price 差异导致的 PnL/保证金偏移。
- 交易所最小下单量、tick size、contract multiplier 归一化误差。
- 充提/划转资金占用成本。

## 5. 双腿执行原子化状态机

### 5.1 状态机

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> SubmittingBoth: signal accepted
    SubmittingBoth --> AligningHedge: both IOC reports received
    SubmittingBoth --> Failed: gateway rejection / invalid pair

    AligningHedge --> Hedged: filled_qty_A == filled_qty_B and > 0
    AligningHedge --> Failed: both IOC missed and no exposure
    AligningHedge --> ChasingUnderfilledLeg: quantity mismatch

    ChasingUnderfilledLeg --> Hedged: chase fills residual within timeout
    ChasingUnderfilledLeg --> FlatteningExcessLeg: timeout / reject / partial residual

    FlatteningExcessLeg --> CoolingDown: reduce-only flatten submitted/fill reported
    FlatteningExcessLeg --> Failed: flatten gateway failure; manual intervention alert

    Hedged --> [*]
    CoolingDown --> [*]
    Failed --> [*]
```

### 5.2 执行策略

默认采用**双腿并发 IOC**，而不是串行 Leg1 -> Leg2：

- 并发可以降低首腿信息泄漏和第二腿价格漂移。
- IOC 保证不会留下被动挂单暴露。
- 如果交易所支持批量/原子多腿接口，可在 adapter 内部替换；策略状态机不变。

流程：

1. 按合约乘数把目标数量归一化；两腿数量不一致则拒绝执行。
2. `tokio::join!` 并发提交 leg1/leg2 IOC。
3. 对比绝对成交数量 `filled_qty_1` 与 `filled_qty_2`。
4. 若差异为 0 且大于 0：进入 `Hedged`。
5. 若某腿少成交：
   - 用少成交方向生成 `*-chase` IOC。
   - 买单追价：`limit * (1 + chase_slippage_bps / 10000)`。
   - 卖单追价：`limit * (1 - chase_slippage_bps / 10000)`。
   - 使用 50–100ms timeout（默认骨架为 75ms）。
6. 若追单后仍有 residual deviation：
   - 对**过量腿**发出反向 `reduce_only` market IOC，数量等于 residual deviation。
   - 写入 `LegDeviationLog`。
   - 策略进入 `CoolingDown`，禁止立即重复开仓。
7. 若止损平仓也失败：进入 `Failed`，必须触发高优先级告警和人工介入；不能静默重试到无限循环。

### 5.3 错误矩阵

| 场景 | 行为 |
|---|---|
| 两腿都未成交 | 无敞口，订单失败但无需平仓；计入信号质量统计 |
| 一腿全成、一腿未成交 | chase 少成交腿；失败则平掉过量腿并冷却 |
| 一腿部分成交 | 同上，按净差异数量追/平 |
| chase timeout | 不等待交易所最终回报，立即按已知残差平仓；回报回来后做对账 |
| chase 被拒绝 | 等同 timeout，立即平仓 |
| flatten 失败 | `Failed` + 高优先级告警；风控循环继续尝试 reduce-only 平仓 |
| 任一 gateway 返回顺序乱序 | 以 `client_order_id` 对账；无法归因则熔断 |

### 5.4 为什么不能只串行补 Leg2

传统 cross-exchange market making 常采用 Leg1 先成交再 Leg2 hedge，但在高波动 perp 市场，Leg1 成交通常意味着价格已朝不利方向移动（adverse selection）。并发 IOC 牺牲部分成交率，换取更小 legging window。串行模式只应在某交易所不支持高频并发/限速严重时作为 venue-specific fallback，并必须配置更严格 cooldown。

## 6. 独立保证金、强平和 ADL 防御

### 6.1 指标采集

定时（建议 1–5s，或交易所推送驱动）拉取每个 venue：

- isolated margin / margin ratio。
- position signed quantity。
- mark price。
- estimated liquidation price。
- ADL percentile/indicator（若交易所提供）。
- unrealized PnL、available balance、maintenance margin。

聚合成 `PositionSnapshot` / `RiskMetrics`。

### 6.2 强平缓冲

```text
liquidation_buffer = abs(mark_price - liquidation_price) / mark_price
```

规则：

| 缓冲 | 动作 |
|---|---|
| `< 15%` | `WARN`：禁止新增仓位，提高轮询频率，告警 |
| `< 8%` | `CRITICAL`：两腿对称阶梯减仓 |
| ADL percentile `>= 90%` | 熔断开仓，必要时提前减仓 |

### 6.3 对称阶梯减仓

即使只有 Venue A 的单腿接近强平，也不能只平 Venue A，因为这会留下 Venue B 的裸腿。默认阶梯：

1. 平掉两腿名义敞口的 25%。
2. 若缓冲未恢复，再平 25%。
3. 仍未恢复，再平剩余 50%。

所有订单均为 `reduce_only`，并按两腿同比例数量生成。骨架中的 `MarginGuard::assess` 输出 `symmetric_deleverage_plan`，生产系统应由 execution 层限速执行并在每个阶梯后重新评估。

### 6.4 熔断器

熔断条件建议包括：

- 单腿 chase/flatten 连续失败。
- websocket sequence gap 或心跳 stale 超过阈值。
- 任一交易所 REST/WS 错误率突增。
- ADL 分位过高。
- 保证金缓冲进入 critical。

熔断期间禁止新开仓，只允许 reduce-only 平仓和对账请求。

## 7. 开源项目参考映射

| 项目 | 借鉴点 | 本系统落地 |
|---|---|---|
| `barter-rs` | Rust 类型化事件流、交易所 adapter 边界、强类型 market data/normalized execution | `MarketDataEvent`, `ExecutionGateway`, crate 间只传规范化类型 |
| NautilusTrader | 事件驱动内核、订单生命周期和状态机显式建模、审计日志优先 | `SpreadOrderState`, `StateTransition`, `ExecutionReport`, append-only deviation log |
| Hummingbot | cross-exchange arbitrage 的错误恢复、重试预算、失败冷却和可配置滑点 | chase timeout、aggressive IOC、flatten+cooldown、circuit breaker |

不直接复制的原因：

- Hummingbot 主要 Python，关键路径延迟和类型安全不满足本系统目标。
- NautilusTrader 功能完整但重型；本系统先聚焦 perp-perp carry 的窄领域闭环。
- barter-rs 更偏通用 market data/execution 框架，保证金/ADL/跨所原子对冲需要领域定制。

## 8. 生产化落地路线

### Phase 0 — 当前骨架

- Cargo workspace。
- 核心类型。
- L2 本地订单簿与目标名义金额 VWAP。
- 净利差模型。
- 双腿 IOC + chase + flatten 状态机骨架。
- 强平缓冲、ADL、熔断与对称减仓评估。
- 单元测试。

### Phase 1 — 仿真和对账

1. 增加 replay harness：用历史 L2/trade 数据驱动订单簿。
2. 增加 paper execution gateway，模拟 IOC 部分成交、延迟、拒绝。
3. 对每笔 deviation 生成不可变审计记录，统计 chase 成功率、flatten 成本。
4. 引入合约规格 registry：tick size、step size、contract multiplier、fee tier。

### Phase 2 — 交易所 adapter

1. 每家交易所实现 `MarketDataConnector` 和 `ExecutionGateway`。
2. 处理认证、心跳、重连、sequence recovery、REST/WS 对账。
3. 私有订单回报必须以 `client_order_id` 幂等合并。
4. 关键请求做 monotonic latency histogram。

### Phase 3 — 风控闭环

1. 独立进程/线程周期性拉取 position/margin。
2. 实现对称阶梯减仓执行器，而不是只生成 intent。
3. flatten 失败时进入持续 reduce-only retry loop，并升级告警。
4. 按 venue 独立限速，避免 risk liquidation 被 API rate limit 卡死。

### Phase 4 — 实盘小流量

1. 单 symbol、双交易所、小目标名义金额。
2. 只开 IOC taker，不做 maker。
3. 每次 cooldown 需要人工或自动分析 deviation log 后解除。
4. 明确 kill switch：一键撤销、停止开仓、保留平仓能力。

## 9. 关键工程约束

- 价格、数量、费用使用 `rust_decimal::Decimal`，禁止 float 直接进入财务计算；后续如需要更低延迟，可在边界转换为定点整数。
- 所有跨任务事件带 `timestamp_ms` 和交易所 sequence。
- 不在热路径做日志格式化、网络请求或锁竞争；审计日志异步落盘。
- 每个交易所 adapter 必须有独立 rate limiter 与 circuit breaker，避免一个 venue 故障拖垮另一腿。
- 执行器收到旧信号必须拒绝：信号应包含 `created_at_ms`、book sequence 和最大允许年龄（建议 25–50ms）。
- 任何“自动恢复”都不能绕过 reduce-only 和 manual intervention 边界。
