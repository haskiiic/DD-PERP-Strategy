# Market Data & Network Latency Optimization Guide

本文档对应 PR #2 的 Data Ingestion & Network Acceleration 层，目标是把跨所永续套利引擎从“普通 WebSocket + serde_json + 通用 Tokio 任务”的普通架构，升级为可控、可测量、可扩展到 FIX/SBE/Colocation 的低延迟架构。

> 当前落地状态：SIMD/fixed-capacity depth decoder、preallocated frame arena、统一 `Transport` trait、fast TCP connector、TCP_NODELAY/缓冲区/SO_BUSY_POLL 配置入口、rustls/aws-lc `WssTransport`、FIX/SBE 解析骨架、CPU affinity 管理器和 Criterion benchmark 已实现。kernel-bypass、kTLS/hardware TLS offload、交易所私有二进制 adapter 仍属于后续 venue-specific 工程。

## 1. 延迟预算与热路径定义

跨所套利的关键路径不是“收到行情后平均多久能算完”，而是行情进入到双腿订单离开网卡的尾延迟：

```text
NIC interrupt/recv
 -> websocket frame reassembly
 -> JSON/SBE decode
 -> L2 book apply
 -> spread/funding signal
 -> risk check
 -> order encode
 -> TCP/TLS write
 -> exchange gateway
```

建议先以 99th / 99.9th latency 做预算，而不是只看 mean：

| 阶段 | 初始目标 | 生产目标 |
|---|---:|---:|
| depth JSON decode | `<10µs` | `1–3µs` 或更低 |
| book apply + sequence validation | `<3µs` | `<1µs` |
| signal evaluation | `<2µs` | `<1µs` |
| execution encode + write | `<10µs` | `<5µs` |
| user-space ingress→egress 总耗时 | `<50µs` | `<20µs` |

网络 WAN/IDC RTT 通常远大于 user-space 耗时，但不能因此忽略 user-space jitter：跨所套利经常输在 GC/分配、线程迁移、锁竞争、Nagle、内核唤醒和 TLS 偶发卡顿。

## 2. Zero-Copy / Fixed-Capacity 数据摄取

### 2.1 当前实现

`perp-market-data::fast_depth` 实现：

- `FastDepthUpdate<const N: usize>`：`bids/asks` 均为 `ArrayVec<PriceLevel, N>`，容量在类型级固定，不 spill 到 heap。
- `decode_depth_update_simd`：使用 `simd-json` 反序列化，输入必须是可变字节切片。
- `parse_decimal_fast`：对交易所常见的固定小数格式做无分配解析；科学计数法才走 fallback。
- `FrameArena`：启动时一次性分配连续字节池，运行时通过 `next_slot`/`copy_frame` 复用 slot，不分配新的 frame buffer。
- `FastDepthUpdate::apply_to_book`：解析结果直接应用到本地订单簿，不经过 `String`/`Vec` 型 intermediate event。

典型路径：

```text
preallocated FrameArena slot
 -> Transport::recv 直接写入 slot（或在协议边界无法直接写时 copy 一次）
 -> simd-json destructive decode in-place
 -> fixed-capacity ArrayVec<PriceLevel, N>
 -> LocalOrderBook::apply_delta
```

`FastDepthIngestor` 已把该路径串起来：`Transport::recv` 直接写 arena slot，随后在同一内存上执行 simd-json destructive decode。

### 2.2 为什么 simd-json 需要 mutable input

`simd-json` 的高性能模式会在输入 buffer 中原地处理字符串/结构字符，因此签名是：

```rust
fn decode_depth_update_simd<const N: usize>(
    input: &mut [u8],
) -> Result<FastDepthUpdate<N>, simd_json::Error>
```

这要求 ingress buffer 生命周期由我们控制，不能直接把只读 websocket message 交给它。`FrameArena` 正是为此存在：复制一次 ingress bytes 是可控且顺序内存写入，通常比为每个 message 分配新 `Vec<u8>` 更便宜、更稳定。

### 2.3 热路径禁止事项

在 ingress/book/strategy/execution 热路径中禁止：

- `String`、`Vec::push` 无界增长、`HashMap` 每消息插入。
- 每消息 `Box`/`Arc` 分配。
- 为忽略字段构造 DOM（`serde_json::Value`）。
- 在锁内做解析、日志格式化或网络调用。
- 使用浮点 `f64` 表示价格/数量进入策略计算。

允许：

- 启动时预分配 `Vec<u8>` arena。
- 固定容量 `ArrayVec`。
- caller-provided `&mut [u8]`。
- `smallvec` 仅在确定不会 spill 或 spill 已被显式拒绝时。
- 不可变借用和显式生命周期。

## 3. SIMD-Accelerated JSON Benchmark

Benchmark 位于：

```text
crates/perp-market-data/benches/depth_decode.rs
```

运行：

```bash
cargo bench -p perp-market-data --bench depth_decode
```

CI/编译验证：

```bash
cargo bench -p perp-market-data --bench depth_decode --no-run
```

Benchmark 使用 32 bid + 32 ask 的代表性 depth payload，对比：

- `serde_json_into_fixed_arrays`
- `simd_json_into_fixed_arrays`

在当前开发 VM 的小样本快速运行中，两者均已达到微秒级，simd-json 约快 20–30%（例如一次运行约 `8.0µs` vs `6.1µs`）。这不是生产承诺：真实提升取决于 payload 大小、CPU SIMD width、Decimal 解析占比、cache miss 和是否包含 websocket frame reassembly。生产调优必须在目标机型、目标内核、目标交易所真实 payload 上重新测量。

注意：Decimal 标量解析会成为 JSON tokenization 之后的瓶颈。若后续换成整数定点价格（exchange-scaled integer 或 exchange-native integer tick），性能还有一档提升空间。

## 4. 统一 Transport Trait 与协议升级路径

### 4.1 统一边界

`perp-transport::Transport`：

```rust
#[async_trait]
pub trait Transport: Send {
    async fn connect(&mut self) -> Result<(), TransportError>;
    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError>;
    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError>;
}
```

约束：`recv` 必须写进 caller-provided buffer，不能每次返回新分配的 `Vec<u8>`。

`perp-market-data` re-export 为 `MarketDataTransport`，`perp-execution` re-export 为 `ExecutionTransport`，避免行情和下单各自发明一套连接抽象。执行侧还实现了 `TransportExecutionGateway`：venue adapter 只需提供 `OrderCodec` 与具体 transport；TX/RX buffer 在 gateway 初始化时一次性分配并随互斥锁复用，热路径不再按订单分配缓冲区。

### 4.2 WsTransport / WssTransport

`WsTransport` 实现 plain `ws://` fast-path；`WssTransport` 实现生产公网 `wss://`：

1. 先通过 `connect_fast_tcp` 建立调优后的 TCP，确保 TLS 之前已设置 buffer/NODELAY。
2. 使用 rustls + aws-lc-rs 与 `webpki-roots` 完成 TLS handshake，再执行 websocket handshake。
3. 收包写入调用方提供的 buffer；protocol ping/pong RTT 记录纳秒/微秒级 `Duration`。
4. UTF-8 payload 以 websocket text frame 发送，非 UTF-8 以 binary frame 发送，兼容 Bybit JSON control messages 与二进制协议。

限制：

- rustls/aws-lc 已可用于真实 WSS，但 TLS handshake/write/read 仍会引入 jitter；Colo 阶段应实测 rustls vs OpenSSL vs kTLS/hardware offload 或交易所内网专线。
- tungstenite 的异步消息所有权模型意味着发送侧仍可能有一次 frame buffer copy；极致路径应转向 contiguous encode buffer + vectored write 或二进制/SBE 协议。

### 4.3 FixTransport

FIX 不是定长协议；它是 tag-value + SOH delimiter。本文档中的“流式解析”正确实现方式是扫描 checksum trailer `10=ddd<SOH>`，而不是按固定 message size 切割。

已实现：

- `scan_fix_message(&[u8]) -> Option<usize>`：无分配扫描完整 frame。
- `validate_fix_checksum`：直接对字节求 checksum，不构造 tag string。
- `FixStreamDecoder<const CAP>`：处理 TCP fragmentation，固定容量，不 spill heap。

后续生产化：

1. 只解析白名单 tag，不为每个 tag 创建字符串。
2. 对 repeating group 使用固定容量 array。
3. sequence reset/gap fill 与订单状态机分离。
4. TLS/TCP session 层保持独立，支持交易所要求的 logon heartbeat/test request。

### 4.4 BinaryTransport / SBE

已实现标准 8-byte little-endian SBE header decoder：

```text
blockLength u16
templateId  u16
schemaId    u16
version     u16
payload     &[u8] // zero-copy borrowed slice
```

生产升级路径：

- 用交易所 schema 生成 type-safe decoder。
- decoder 输出 fixed-capacity depth/trade struct，不输出 DOM/Vec。
- 对模板 ID 使用 compile-time dispatch 或 small jump table。
- schema version mismatch 直接拒绝并触发 reconnect/resync，不做隐式兼容猜测。

## 5. TCP / Socket 调优

### 5.1 已实现配置

`TcpTuning`：

```rust
pub struct TcpTuning {
    pub connect_timeout_ms: u64,
    pub tcp_nodelay: bool,
    pub recv_buffer_bytes: u32,
    pub send_buffer_bytes: u32,
    pub busy_poll_micros: Option<u32>,
}
```

`connect_fast_tcp`：

- connect 前设置 `SO_RCVBUF` / `SO_SNDBUF`。
- connect 后、应用写任何字节前设置 `TCP_NODELAY`。
- Linux 下可选设置 `SO_BUSY_POLL`。

### 5.2 TCP_NODELAY

Nagle 会把小 packet 暂时合并，降低吞吐开销但增加突发延迟。HFT 下单小消息必须：

```text
TCP_NODELAY = 1
```

否则一个几十字节的订单可能被等待 ACK 的算法推迟毫秒级。

### 5.3 SO_RCVBUF / SO_SNDBUF

建议初始值：

```text
recv_buffer_bytes = 4 MiB
send_buffer_bytes = 1 MiB
```

接收缓冲大是为了吸收 websocket burst 和 depth 高峰，不是为了提高稳态吞吐。发送缓冲通常不需要特别大；下单路径更重要的是立即 write 和避免 HoL blocking。

注意 Linux 实际生效值可能翻倍或受 sysctl 上限约束：

```bash
sysctl net.core.rmem_max
sysctl net.core.wmem_max
```

必要时：

```bash
sudo sysctl -w net.core.rmem_max=16777216
sudo sysctl -w net.core.wmem_max=16777216
```

### 5.4 SO_BUSY_POLL

`SO_BUSY_POLL` 让 socket 在轮询时短暂 busy-poll NIC receive queue，减少 interrupt→wake→schedule 的延迟。它适合独占 core 的 ingress thread，但会燃烧 CPU。

建议：

- 初始关闭，只在绑核 + IRQ affinity + NUMA 对齐后开启。
- 常见实验区间 `20–100µs`。
- 配合 `/sys/class/net/<iface>/napi_defer_hard_irqs` 和驱动/GRO/LRO 设置验证，不要盲目复制网上参数。
- 用 99.9th latency 和 packet drop 判断，不用 mean。

## 6. CPU Affinity / Core Pinning

### 6.1 线程角色划分

`perp-runtime` 当前定义：

```text
MarketDataIngress  -> 网络收包、frame copy、SIMD decode
OrderBookBuilder   -> sequence validation、L2 book apply
Strategy           -> VWAP/funding/net spread
Execution          -> order encode、risk gate、egress write
Risk               -> margin/ADL/circuit breaker
Observability      -> metrics/logging，不得抢延迟关键 core
```

`RuntimeAffinityConfig` 支持为每个角色指定独立 core；`config/engine.example.toml` 给出完整启动配置样例，二进制通过 `PERP_ENGINE_CONFIG=/path/to/engine.toml` 加载。`CoreAffinityManager` 会拒绝：

- offline core。
- latency-critical 角色重复绑定同一个 core。

### 6.2 推荐拓扑

在至少 8–16 个物理核的裸机/专用宿主机上：

```text
core 0-1: OS / irq / control plane
core 2:   Venue A market-data ingress
core 3:   Venue B market-data ingress
core 4:   orderbook builder
core 5:   strategy
core 6:   execution egress
core 7:   risk/reconciliation
其余:     observability、batch、SSH、agent
```

如果核心有限，优先级是：

1. execution egress 独占。
2. market-data ingress 与 observability 分离。
3. strategy 与 book builder 分离。
4. risk/reconciliation 不抢占 ingress。

### 6.3 Linux 系统层配套

应用内 `sched_setaffinity` 只是第一步。生产还应：

```bash
# 示例，实际 core 编号必须按机器拓扑调整
GRUB_CMDLINE_LINUX="isolcpus=2-7 nohz_full=2-7 rcu_nocbs=2-7 irqaffinity=0-1"
```

并检查：

```bash
lscpu -e
cat /sys/devices/system/cpu/isolated
cat /proc/interrupts
```

要点：

- IRQ affinity 把 NIC queue 绑定到 ingress core 或相邻 core。
- NUMA：网卡、内存、ingress core 尽量在同一 NUMA node。
- 禁用或控制 power saving：`performance` governor、关闭深度 C-state（按机房功耗/稳定性权衡）。
- 避免 `observability`、日志 flush、metrics aggregation 在关键 core 上运行。

## 7. Tokio 线程模型的注意事项

Tokio multi-thread runtime 默认 work stealing，任务可能跨 core 迁移。这适合普通服务，但会破坏 cache locality。

生产可选三种模式：

1. **专用 std thread + 单线程 Tokio runtime**：每个 ingress/egress 角色一个 runtime，最直接。
2. **multi-thread runtime 只做非关键后台任务**，关键链路不进 runtime。
3. **自研 executor / pinning-aware dispatcher**：复杂但最可控。

不能因为“用了 Tokio”就认为延迟确定。关键是：哪些 future 在哪些 OS thread 上 poll，跨线程 channel 是否导致 cacheline ping-pong。

## 8. Colocation / Direct Connect 备忘录

### 8.1 选址原则

跨所套利需要同时优化多个 venue 的网络路径，而不是只离一家最近。评估顺序：

1. 收集目标交易所撮合引擎/网关实际 Region、可用区和专线接入点；以交易所最新公告和实测 traceroute 为准，不能只信营销文档。
2. 对 AWS-hosted venue，常见优先候选是东京 `ap-northeast-1` 及周边 IDC/Equinix TY 系列，但必须实测。
3. 若两个交易所分别在不同云/城市，选择加权 RTT 最优，而不是单边绝对最低：
   ```text
   score = max(rtt_A, rtt_B) + jitter_penalty + egress_cost_penalty
   ```
   对双腿并发 IOC，`max` 往往比 `mean` 更接近真实 legging window。

### 8.2 AWS ap-northeast-1 部署建议

如果目标交易所确认在东京 AWS 或有东京边缘入口：

- 优先同 Region EC2 裸金属或专用主机；同 AZ 不一定总是更好，因为交易所具体撮合 AZ 不公开且可能跨 AZ。
- 使用 placement group 只对自家多实例有效，对交易所无效。
- 开启 enhanced networking / ENA，确认 instance type 支持足够 PPS。
- 检查 NUMA/ENA queue 数，绑定 IRQ 与 ingress core。
- 若需要固定出口 IP，使用 NAT/ENA/EIP 时确认额外 hop 和 MTU。
- 对交易所内网/VPC endpoint/PrivateLink 可行性直接询问交易所机构团队，不要假设存在。

### 8.3 Direct Connect / IDC

更高一档：

1. 在东京 IDC/Equinix 等机构接入点租用机柜或 bare-metal。
2. 通过 Direct Connect / dedicated cross-connect 到 AWS。
3. 对支持 FIX/binary 的交易所，询问是否有 cross-connect、extranet 或专线网关。
4. 对比路径时同时测：
   - TCP handshake RTT。
   - websocket first-byte latency。
   - order ack roundtrip。
   - packet loss / jitter / route flapping。
5. 保留至少两条独立 egress 路径，但主策略只在低延迟路径健康时开仓。

### 8.4 MTU 与路由

- 保持 MTU 1500 或按专线供应商要求一致；避免 tunnel 造成 fragmentation。
- 对 websocket depth burst，关注 PPS 而不是仅关注 Mbps。
- 用持续 `mtr`/tcping/order-ack histogram 评估，不用 ICMP mean 一次结果。
- BGP reroute 时 latency 可能突然增加；路由质量应作为 risk input，超过阈值停止新开仓。

## 9. 后续 kernel/user-space 加速路线

按投入产出排序：

1. **完成 benchmark harness 常态化**：同一 commit、同一 payload、同一 CPU 下记录 serde/simd/binary 曲线。
2. **去掉 Decimal 通用解析瓶颈**：交易所若提供 integer ticks/scaled integers，直接转换为内部 fixed-point integer。
3. **per-venue dedicated runtime**：ingress、book、execution 独立线程/runtime，消灭跨核任务迁移。
4. **io_uring**：Linux 下减少 syscall overhead；send/recv batching 与 provided buffer ring 很契合 `FrameArena`。
5. **kernel bypass / NIC acceleration**：DPDK、Onload、ef_vi、NVIDIA Rivermax 等仅在有机房/网卡/交易所专线条件后评估。
6. **TLS offload/kernel TLS**：如果必须 wss/TLS，测量 rustls vs OpenSSL vs kTLS 的尾延迟，不要只测吞吐。

## 10. 验收清单

工程侧：

- [x] depth decode 不生成 `serde_json::Value` DOM。
- [x] depth levels 使用 `ArrayVec` fixed capacity。
- [x] ingress byte frames 使用预分配 arena。
- [x] `Transport::recv` 写 caller-provided buffer。
- [x] TCP connect 前设置 socket buffer。
- [x] TCP 写前开启 `TCP_NODELAY`。
- [x] Linux `SO_BUSY_POLL` 有显式配置入口。
- [x] CPU affinity manager 拒绝重复/offline core。
- [x] FIX scanner/checksum 与 SBE header 骨架存在。
- [x] Criterion benchmark 可编译、可运行。

生产侧（仍需 venue integration 后验证）：

- [ ] 真实交易所 payload replay benchmark。
- [ ] 99.9th ingress→signal latency。
- [ ] 99.9th signal→wire order latency。
- [ ] IRQ/NUMA/CPU isolation 验证。
- [ ] rustls/aws-lc vs OpenSSL vs kTLS/专线/kernel bypass 实测对比。
- [ ] 路由劣化自动熔断。
