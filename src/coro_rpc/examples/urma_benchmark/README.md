# URMA RPC Benchmark

`coro_rpc_urma_benchmark` is a small benchmark tool for URMA-based coro_rpc.
It can run on the same node or across two nodes, and supports low-load latency
and throughput tests.

## Build

Configure with URMA enabled and examples enabled:

```bash
cmake -S . -B build -DYLT_ENABLE_URMA=ON -DBUILD_EXAMPLES=ON
```

Build only this benchmark target:

```bash
cmake --build build --target coro_rpc_urma_benchmark -j
```

The binary is generated at:

```bash
build/output/examples/coro_rpc/coro_rpc_urma_benchmark
```

If the target prints this message:

```text
coro_rpc_urma_benchmark requires -DYLT_ENABLE_URMA=ON. Re-run CMake configure with URMA enabled.
```

re-run the CMake configure command above. If CMake was already configured
before this example was added, reconfigure the build directory once.

## Same-Node Test

Start the server:

```bash
./build/output/examples/coro_rpc/coro_rpc_urma_benchmark server \
  --host 127.0.0.1 \
  --port 9001 \
  --device bonding_dev_0
```

Run both latency and throughput tests:

```bash
./build/output/examples/coro_rpc/coro_rpc_urma_benchmark client \
  --host 127.0.0.1 \
  --port 9001 \
  --device bonding_dev_0 \
  --mode both \
  --payload 64 \
  --latency-iters 10000 \
  --connections 64 \
  --duration 10
```

## Cross-Node Test

On the server node:

```bash
./build/output/examples/coro_rpc/coro_rpc_urma_benchmark server \
  --host 0.0.0.0 \
  --port 9001 \
  --device bonding_dev_0
```

On the client node:

```bash
./build/output/examples/coro_rpc/coro_rpc_urma_benchmark client \
  --host <server-ip> \
  --port 9001 \
  --device bonding_dev_0 \
  --mode both \
  --payload 64 \
  --latency-iters 10000 \
  --connections 128 \
  --duration 30
```

Replace `<server-ip>` with the server address reachable from the client.

## Test Modes

Latency only:

```bash
./build/output/examples/coro_rpc/coro_rpc_urma_benchmark client \
  --host <server-ip> \
  --port 9001 \
  --mode latency \
  --payload 64 \
  --latency-iters 10000
```

Throughput only:

```bash
./build/output/examples/coro_rpc/coro_rpc_urma_benchmark client \
  --host <server-ip> \
  --port 9001 \
  --mode throughput \
  --payload 4096 \
  --connections 128 \
  --duration 30
```

## Common Options

```text
--host <ip>              Server listen/connect host. Server default 0.0.0.0,
                         client default 127.0.0.1
--port <port>            Server port. Default 9001
--transport <rpc|raw>    rpc uses coro_rpc. raw uses urma_socket directly.
                         Default rpc
--device <name>          URMA device. Default bonding_dev_0
--eid-index <n>          URMA EID index. Default 0
--payload <bytes>        Echo payload size. Default 64
--buffer-size <bytes>    URMA SEND chunk size. Default 4096 for CTP
--queue-depth <n>        URMA send/recv queue depth. Default 64
--max-memory-mib <n>     URMA buffer pool memory per process. Default 256,
                         auto-raised when payload/connections need more
--shared-jfc <true|false> One JFC per io_context shared by all its
                         connections (MC_YLT_URMA_SHARED_JFC). Default true.
                         Poll mode only: it selects --event-mode false
                         unless --event-mode is given
--shared-jfc-idle-us <n> Microseconds without a completion before the shared
                         poll loop sleeps on the completion event
                         (MC_YLT_URMA_SHARED_JFC_IDLE_US). 0 = always spin.
                         Default 1000
--event-mode <true|false> URMA event-driven completion. Default true, or
                         false when --shared-jfc is true
--profile                Enable in-memory stage latency profiling. Default off.
--profile-sample-rate <n> Record one sample every n events per stage/thread.
                         Default 1.
--log <trace|debug|info|warn|error> Default info
```

Client-only options:

```text
--mode <latency|throughput|both>
--rpc <echo|sink|attach_sink> Echo returns the payload. Sink returns only
                             payload size. Attach_sink sends payload as a
                             request attachment and uses the URMA segmented
                             attachment fast path on the server.
--latency-iters <n>
--warmup-iters <n>
--connections <n>
--pipeline-depth <n> Outstanding RPC calls per connection in throughput mode.
                     Default 1.
--concurrency <n> Compatibility option; URMA throughput uses one worker per connection.
--duration <seconds>
--raw-report-interval <seconds> Raw server report interval. Default 0 disables
                                periodic server-side reports.
--client-threads <n>
```

Server-only option:

```text
--server-threads <n>
```

## Notes

- The default URMA transport type is CTP.
- Completion detection defaults to poll mode with a shared JFC per io_context
  (`--shared-jfc true`): one poll loop per server/client thread instead of
  one per connection, and the loop sleeps on the JFC's completion event after
  `MC_YLT_URMA_SHARED_JFC_IDLE_US` (default 1000) without completions, so idle
  threads do not keep a core busy. The benchmark prints the mode it runs at
  startup. Use `--shared-jfc false` for the previous one-JFC-per-connection
  behavior, and `--event-mode true` for event-driven completion.
- Server mode defaults to `--host 0.0.0.0`, so cross-node tests work without
  explicitly overriding the listen address. Client mode defaults to
  `127.0.0.1`.
- The default `--buffer-size` is `4096`, matching the documented 4KB max send
  packet size for `bonding_dev_0` CTP.
- The URMA buffer pool allocates one large contiguous memory block and registers
  it as one segment, then splits it into fixed-size buffers. This avoids doing
  one `urma_register_seg` call per 4KB buffer during startup.
- The benchmark sizes the pool from `--max-memory-mib`, `--connections`,
  `--queue-depth`, and `--payload`. If the explicit memory value is too small,
  it is raised automatically for the benchmark process.
- `--connections` controls the number of RPC client connections and throughput
  workers. Each throughput worker owns one `coro_rpc_client`.
- `--pipeline-depth` keeps multiple outstanding RPC calls on each connection in
  throughput mode. Use it with `--rpc attach_sink` to test whether one
  request/response at a time is limiting throughput.
- `--concurrency` is retained as a compatibility option. The URMA benchmark does
  not run multiple throughput coroutines on the same connection because that can
  overrun the current URMA send/recv credit model and produce `WR_FLUSH_ERR`.
- Latency output is in microseconds and includes avg/min/p50/p90/p95/p99/p999/max.
- Throughput output includes request rate and payload MiB/s.
- With `--profile`, the client prints one final `rpc_profile` block after the
  selected benchmark modes finish. Each stage is sampled in thread-local memory
  and reports avg/p50/p95/p99/p999/max in microseconds. Use
  `--profile-sample-rate` for long throughput runs to reduce memory and timing
  overhead.
- Use `--rpc sink` to remove the large echo response from the server side. If
  sink throughput is much higher than echo, the bottleneck is response
  serialization/sending. If sink is also low, focus on request read, RPC
  dispatch, and URMA receive/polling.
- Use `--rpc attach_sink` to test the URMA RPC fast path. The request payload is
  sent as attachment data, and the server handler reads segmented
  `owned_data_view`s instead of copying the attachment into a contiguous
  `std::string`.
- Use `--transport raw` to bypass coro_rpc and struct_pack. Raw mode sends the
  payload from client to server without a response, so it measures URMA ingress
  throughput more directly. The raw server does not print periodic throughput by
  default so stdout does not affect the measurement:

```bash
./coro_rpc_urma_benchmark server --transport raw --host 0.0.0.0 --port 9001
./coro_rpc_urma_benchmark client --transport raw --host <server-ip> \
  --payload 1048576 --connections 64 --queue-depth 128 --duration 30
```

Example RPC fast-path throughput test:

```bash
./coro_rpc_urma_benchmark client --host <server-ip> --mode throughput \
  --rpc attach_sink --payload 1048576 --connections 64 --pipeline-depth 8 \
  --queue-depth 128 --duration 30
```


## WR 保序 A/B/C 验证

以下步骤使用同一个二进制的 RPC 模式。两端分别设置相同的
`MC_YLT_URMA_ORDER_MODE`，每组更换模式后重启服务端和客户端。

| 组别 | 模式值 | 行为 |
| --- | --- | --- |
| A | `0` | 原始 SEND/RECV，默认值 |
| B | `1` | SEND_IMM 携带 WR 序号，接收端检查顺序，发现不连续时断开连接 |
| C | `2` | SEND_IMM 携带 WR 序号，接收端缓存乱序 WR 并按序交付 |

序号按逻辑 Socket 的发送方向独立维护，覆盖每条 SEND WR。它与
Shared JFC 的本地完成匹配 token 分开使用。当前跨端序号使用低 21 位，
兼顾已核对 UMDK 版本的 bonding 用户立即数编码，也可用于裸设备。
部署 SDK 与驱动的实际能力仍需真机验证。

模式 0 使用版本 2 握手。模式 1、2 使用版本 3 握手，并校验模式和
序号位宽。两端模式必须相同，模式 1 与模式 2 混用也会拒绝建连。

| 环境变量 | 默认值及含义 |
| --- | --- |
| `MC_YLT_URMA_ORDER_MODE` | `0`，允许 `0/1/2` |
| `MC_YLT_URMA_ORDER_WINDOW` | `64`，允许的前向距离为 `0..window-1`，模式 2 使用固定容量槽位 |
| `MC_YLT_URMA_ORDER_TIMEOUT_MS` | `1000`，缺口等待超时，使用独立定时器检查 |

窗口必须大于 0 且小于序号空间的一半，超时必须大于 0。缺口恢复并推进
期望序号后，新的缺口重新计时。窗口溢出、缺失超时或资源不足会关闭连接。
关闭标记也参与排序。发送投递失败时关闭连接，避免后续数据块复用失败
WR 的序号。已接纳或接纳结果不明确的缓冲区保留至资源排空。

### 固定实验参数

先固定一组参数，在 A/B/C 三组之间只改变保序模式。记录两端的 CPU、
NUMA、设备、SDK/驱动版本和二进制 commit，并保持 CPU 绑核、IO 线程数、
Polling/Event 设置、Shared JFC、发送窗口、缓冲区预算、payload、连接数、
pipeline depth、预热次数及测量时长一致。

建议覆盖下表的组合。每种组合分别完成 A/B/C 测量。

| payload 字节数 | 连接数 | 目的 |
| --- | --- | --- |
| `64` | `1`、`8` | 小报文及多连接 |
| `8192` | `1`、`8` | 多 WR 字节流 |
| `65536` | `1`、`8` | 更多 WR 在途时的行为 |

下面给出 `64` 字节、单连接的示例。替换设备名、对端 IP 和有效 CPU 核。
两端使用相同的 payload、连接数、队列深度和内存参数。示例的
`--queue-depth 8` 对应发送窗口上限 7，`--pipeline-depth 1` 固定每连接
同时发起的 RPC 数，`--client-threads 1` 和 `--server-threads 1`
固定双方 IO 线程数。

服务端终端执行以下命令，`urma_order_mode` 依次取 `0`、`1`、`2`。

```bash
urma_order_mode=0
export YLT_RPC_PROFILE_ENABLE=0
MC_YLT_URMA_ORDER_MODE="$urma_order_mode" \
MC_YLT_URMA_ORDER_WINDOW=64 MC_YLT_URMA_ORDER_TIMEOUT_MS=1000 \
taskset -c 4,5 ./build/output/examples/coro_rpc/coro_rpc_urma_benchmark server \
  --transport rpc --host 0.0.0.0 --port 9001 --device <server-device> \
  --event-mode false --shared-jfc true --shared-jfc-idle-us 0 \
  --server-threads 1 --payload 64 --connections 1 --pipeline-depth 1 \
  --buffer-size 4096 --queue-depth 8 --max-memory-mib 256 --log warn
```

客户端使用相同模式执行以下命令。

```bash
urma_order_mode=0
export YLT_RPC_PROFILE_ENABLE=0
MC_YLT_URMA_ORDER_MODE="$urma_order_mode" \
MC_YLT_URMA_ORDER_WINDOW=64 MC_YLT_URMA_ORDER_TIMEOUT_MS=1000 \
taskset -c 4,5 ./build/output/examples/coro_rpc/coro_rpc_urma_benchmark client \
  --transport rpc --host <server-ip> --port 9001 --device <client-device> \
  --event-mode false --shared-jfc true --shared-jfc-idle-us 0 \
  --client-threads 1 --payload 64 --connections 1 --pipeline-depth 1 \
  --buffer-size 4096 --queue-depth 8 --max-memory-mib 256 --mode both \
  --warmup-iters 1000 --latency-iters 10000 --duration 30 --log warn
```

首次联通时可使用 `--log info` 核对实际 URMA 连接及 `order_mode`，
再以固定日志级别测量。Event 模式和独立 JFC 可分别验证，切换后重新
完成三组实验。Shared JFC 当前使用 Polling。多 WR 验证应同时检查请求
是否成功及返回字节流是否完整。

`latency_us` 输出平均时延、P50、P95、P99 和 P99.9，来自单客户端顺序
请求。吞吐阶段输出成功请求速率 `rps`、`attempts`、`errors` 和
`failure_rate`。失败率是 `errors / attempts` 的比例，采用科学计数法，
不包含连接建立和预热失败。延迟阶段遇到首个错误就停止，分母只包含实际
发起的测量请求。没有有效样本、连接/预热失败或存在请求错误时，应标记
该组异常，不能只摘取成功请求的时延作为完整结果。

吞吐 worker 发现客户端关闭后停止发起新的请求，并保留已经完成的一批
请求结果。其他仍正常连接的 worker 继续运行到原截止时间。
输出中的 `closed_connections` 是各 worker 结束时已关闭的连接数，
非零时输出 `partial=1`，表示测量可能提前结束。此时 `duration_s`
是实际测量时长，`attempts` 只包含实际执行的测量请求。连接在没有
在途请求时关闭可能使 `errors=0`，因此分析时也必须检查
`closed_connections` 和 `partial`。这些部分结果应保留用于故障分析，
不能作为完整时长的有效吞吐测量。

断连回归可先用 `--no-urma` 验证 TCP 功能。在客户端输出
`throughput measurement start` 后停止本次启动的服务端，检查客户端
正常结束并输出 `closed_connections` 和 `partial=1`。多连接验证时
仅断开其中一条连接，检查其他连接仍持续收发到原截止时间。该功能验证
与 URMA 真机断连、重排及性能测量分别记录。


### 接收与乱序诊断

在双方命令中同时增加 `--profile --profile-sample-rate 100`，以相同设置
重新运行 A/B/C。诊断并发负载时将客户端的 `--mode both` 改为
`--mode throughput`，低负载诊断使用 `--mode latency` 单独运行。
服务端会周期输出，默认间隔 10 秒，可通过
`YLT_RPC_PROFILE_INTERVAL_S` 修改。客户端在测量结束后输出结果。
服务端采集包含预热，分析稳定负载时应选取预热后的固定窗口。

| 输出 | 统计口径 |
| --- | --- |
| `urma.recv_process` | RECV 完成处理耗时，包含该次处理内恢复的协程及回调工作，单位微秒 |
| `out_of_order_wr` | 模式 1 的序号不匹配次数，模式 2 的新乱序 WR 次数，含超出窗口的 WR，重复或过期 WR 不计入模式 2 的次数 |
| `max_buffered_wr` | 单个 Socket 实际缓存 WR 数的最大值，跨 Socket 取最大值，模式 1 为 0 |
| `urma.order_wait` | 已按序释放的缓存 WR 等待时间，关闭或超时丢弃的 WR 不产生交付等待样本 |

乱序计数和最大深度不按采样率抽样。延迟分布按 `--profile-sample-rate`
采样，释放缓存时发布等待样本，便于观察无后续 CQE 的低频场景。
统计为进程内汇总，活跃流量下计数与最大值为独立快照。
`YLT_RPC_PROFILE_RESET=1` 会在周期输出后重置汇总数据，默认累计输出。
周期边界的并发计数、最大值和工作线程尚未发布的普通时延样本可能跨窗口，
比较时应统一设置。

使用 `--mode throughput` 单独测量时，`rpc_call (total)` 分布可观察并发
负载下的 RPC 时延，它与 `latency_us` 的低负载顺序请求口径不同。
`--mode both` 的 profile 汇总包含两个阶段，不能当作纯吞吐阶段的分布。采样和统计会增加时钟读取、
内存采样及发布开销，诊断组应独立比较，不能与未启用 profile 的组混算
性能损失。正常按序且未启用 profile 时不记录采样数据，现有 SpDiag
接口继续保留。

CPU 使用率通过环境已有的系统工具，在两端相同测量窗口采集。例如已安装
`pidstat` 时可执行 `pidstat -u -p <process-pid> 1`。记录工具、采样间隔
及进程 CPU 口径。

重复实验并保存原始输出，记录请求错误与采样数量。延迟增幅可按
`(待测时延 / A 时延 - 1) * 100%` 计算，吞吐损失可按
`(1 - 待测 rps / A rps) * 100%` 计算。分别比较 A/B、B/C、A/C，
使用相同统计口径和相同参数的数据。

本节 A/B/C 入口覆盖 RPC 模式。raw benchmark 尚未读取保序环境变量，
应在后续接入后再用于这项对比。Mock 验证及 TCP 功能检查只验证本地逻辑，
不构成 URMA 真机、裸设备、bonding 或真实性能验证。
