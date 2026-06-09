# Swarm-ABR 类与测试说明

本文档面向后续接手 P2/P3/P4 的工程实现者，说明当前 P0-P3 代码中主要类的作用、关键接口、数据流，以及现有测试如何验证算法、指标、仿真行为和 loopback 真实传输闭环。

## 总览

`swarm_abr/` 是一个独立的顶层 Python 包，当前覆盖 `PLAN.md` 中的 P0 共享模型、P1 纯仿真算法核心、P2 本机 Tracker/TCP/Origin 传输基础、P3 Python 客户端集成，以及 P4 评估报告生成层。它不在运行期 import `fairness/abr_fairness`，只把 fairness 里的 BOLA/QoE 等口径作为参考后重新实现。

当前实现包含四个核心层次：

- 模型与配置：统一描述调度状态、决策、下载结果、实验参数。
- 策略与 MAB：实现 Swarm-BOLA 宏观决策和 UCB peer 选择。
- 纯仿真：构造错峰客户端、TTL 缓存、micro-chunk、DDL fallback 和 CDN/P2P 记账。
- 真实传输基础层：提供 P2 的 Tracker、TCP-Direct、上传服务、连接池和 origin。
- Python 客户端集成：把 P1 Scheduler/MAB 与 P2 Tracker/TCP/Origin 串成 loopback 上的真实 socket 下载流程。
- P4 评估层：消费 CDN-only 与 Swarm-P2P 输出，生成 summary CSV 与 Markdown 报告。
- 指标与输出：统计 QoE、offload、rebuffer、DDL fallback 和实验 CSV/图。

## 核心数据流

主要仿真链路如下：

```text
SwarmWorkload
  -> SwarmSimulator.run()
  -> SwarmAbrState
  -> SwarmBolaPolicy.select()
  -> Decision
  -> CDN 或 P2P micro-chunk 下载模型
  -> ChunkResult
  -> metrics.summarize_events()
```

在每个客户端的 chunk 决策点，`SwarmSimulator` 先从 `SwarmWorkload` 取当前 chunk 的码率阶梯大小和网络条件，再用客户端 MAB 估算 `eta_global`。随后它构造 `SwarmAbrState` 交给 `SwarmBolaPolicy`，策略返回 `Decision`。仿真器按 `Decision.source` 走 CDN 或 P2P，生成 `ChunkResult`，最后汇总成事件表和 summary 指标。

单位约定需要特别注意：

- `chunk_sizes_bytes` 使用 byte。
- BOLA 公式内部的 `S_m` 使用 bit，由 `SwarmAbrState.chunk_sizes_bits` 转换。
- buffer、chunk duration、download time、deadline 都使用秒。
- peer/CDN 吞吐使用 Mbps。

P3 Python 客户端链路如下：

```text
SwarmClient.run()
  -> tracker_api.register_client()
  -> 启动时: fetch_origin_manifest()
  -> 每个 chunk: manifest chunk sizes + tracker_api.get_swarm()
  -> PeerConnectionPool.set_members() + pool.have(chunk_id)
  -> UcbPeerSelector.eta_global()
  -> SwarmAbrState
  -> SwarmBolaPolicy.select()
  -> CDN: fetch_chunk()
     P2P: fetch_chunk_via_peers_with_size(..., pool=...)
     SLEEP: 消耗 buffer 并推进虚拟/真实时间
  -> ChunkStore.put()
  -> event DataFrame
  -> write_outputs() / plot_timeseries()
```

P3 的事件字段与 P1 仿真保持同一汇总口径，并额外保留 `client_label` 和 `measured_throughput_mbps`，便于排查真实下载过程。

## 主要类与接口

### 模型层

`Source`

- 枚举下载来源，取值为 `CDN`、`P2P`、`SLEEP`。
- `SLEEP` 表示 BOLA 所有路径分数均为负，当前决策点应等待一小段时间。

`SwarmAbrState`

- 传给 `SwarmBolaPolicy` 的不可变调度状态。
- 关键字段：
  - `client_id`, `chunk_id`, `timestamp_s`：定位当前客户端与决策时刻。
  - `q_buffer_s`：当前 buffer 秒数，即公式中的 `Q`。
  - `chunk_sizes_bytes`：当前 chunk 在每个质量档位的大小。
  - `eta_global`：由 MAB 聚合出的 P2P 风险膨胀系数。
  - `peer_rates_mbps`：当前 peer 速率估计快照。
  - `w_incentive`, `gamma`, `p_chunk_s`, `q_max_s`：Swarm-BOLA 公式参数。
  - `last_quality_idx`, `throughput_history_mbps`：供策略和后续扩展使用。
- 关键接口：
  - `chunk_sizes_bits`：把 byte 阶梯转换为 bit 阶梯。
  - `bitrate_mbps(quality_idx)`：按 chunk 大小和时长计算对应码率。

`ScoreBreakdown`

- 记录某个质量档位的 BOLA 中间值。
- 字段包括 `quality_idx`、`chunk_size_bits`、`utility`、`rho_cdn`、`rho_p2p`。
- 用于测试、调试和解释 `Decision` 为什么选择某个质量/来源。

`Decision`

- 策略输出结果。
- 关键字段：
  - `quality_idx`：选中的质量档位。
  - `source`：`CDN`、`P2P` 或 `SLEEP`。
  - `sleep_s`：当 `source=SLEEP` 时等待多久。
  - `score`：最终获胜的 rho 分数。
  - `scores`：所有档位的 `ScoreBreakdown`。
- 关键接口：
  - `should_sleep`：判断是否为 sleep 决策。

`MicroChunkResult`

- 描述一个 micro-chunk 的下载结果。
- 关键字段：
  - `micro_idx`：micro-chunk 下标。
  - `source`：实际来自 P2P 还是 fallback CDN。
  - `bytes`, `download_s`：下载字节数与耗时。
  - `peer_id`：参与服务的 peer。
  - `deadline_s`：本次 P2P 尝试的 DDL。
  - `success`, `ddl_fallback`：是否成功、是否触发 DDL 回退。

`ChunkResult`

- 描述一个完整 chunk 决策和下载后的结果。
- 关键字段：
  - `source`, `quality_idx`, `bytes`, `download_s`, `rebuffer_s`。
  - `cdn_bytes`, `p2p_bytes`：server 与 peer 侧字节记账。
  - `ddl_fallback`, `p2p_success`, `micro_breakdown`。
  - `timestamp_s`, `buffer_before_s`, `buffer_after_s`, `bitrate_kbps`, `qoe`。
- 关键接口：
  - `offload_ratio`：当前 chunk 的 P2P 字节占比。
- 校验规则：
  - 字节计数不能为负。
  - 若设置了 `cdn_bytes/p2p_bytes`，两者之和必须等于 `bytes`。

### 配置层

`SwarmAbrConfig`

- 全局可调参数 dataclass。
- 主要参数：
  - QoE/BOLA：`gamma`, `smooth_penalty`, `q_max_s`, `p_chunk_s`, `w_incentive`。
  - MAB/eta：`beta`, `eta_penalty`, `mab_exploration`, `mab_initial_rate_mbps`, `mab_failure_penalty`。
  - P2P 仿真：`base_deadline_s`, `micro_chunks`, `ttl_s`, `swarm_size`。
  - 开关：`transport_mode`, `p2p_enabled`, `cdn_enabled`, `sleep_interval_s`。
- 关键接口：
  - `to_dict()`：转成普通 dict，便于复制和改参数。
  - `from_mapping(values)`：从 dict 构造配置，并拒绝未知字段。
  - `from_yaml(path)`：从 YAML 文件加载配置。

CLI 注入接口：

- `add_config_args(parser)` 给 argparse parser 注册配置参数。
- `config_from_args(args)` 按 `--config` YAML 和命令行参数合成最终 `SwarmAbrConfig`。
- `--disable-p2p` 会设置 `p2p_enabled=False`，`--disable-cdn` 会设置 `cdn_enabled=False`。

### 策略层

`SwarmBolaPolicy`

- Swarm-BOLA 宏观调度器，负责在每个决策点选择质量档位和数据源。
- 关键接口：
  - `select(state: SwarmAbrState) -> Decision`
  - `compute_scores(state: SwarmAbrState) -> list[ScoreBreakdown]`
  - `utilities(sizes_bits: list[float]) -> list[float]`
  - `select_quality_idx(state)` 是只取质量档位的便捷接口。
- 公式实现：
  - `v_m = ln(S_m / S_1)`。
  - `V = (Q_max - 1) / (v_max + gamma * p)`。
  - `U_m = V * v_m + V * gamma * p`。
  - `rho_CDN = (U_m - Q) / S_m`。
  - `rho_P2P = (U_m + W - Q) / (S_m * (1 + eta_global))`。
- 决策规则：
  - 遍历所有质量档位和启用的数据源，取最大 rho。
  - 最大 rho 小于 0 时返回 `Source.SLEEP`。
  - 否则返回对应质量档位和 `CDN` 或 `P2P`。

`CdnOnlyBolaPolicy`

- `SwarmBolaPolicy` 的 CDN-only 基线封装。
- 构造时强制 `p2p_enabled=False`、`cdn_enabled=True`。
- 用于验证 P2P 关闭时 offload 为 0，以及作为 Swarm-BOLA 的对照组。

### MAB 层

`PeerEstimate`

- 保存单个 peer 的估计状态。
- 字段包括 `peer_id`、`mean_mbps`、`pulls`、`failures`。
- `failure_rate` 返回失败次数占请求次数比例。

`UcbPeerSelector`

- 维护 peer 吞吐估计，并用 UCB 选择 top-N peer。
- 关键接口：
  - `add_peer(peer_id, initial_rate_mbps=None)`：加入 peer。
  - `remove_peer(peer_id)`：移除 peer。
  - `observe(peer_id, throughput_mbps, success=True)`：用一次 micro-chunk 结果更新均值和失败数。
  - `select_top_n(n, candidates=None)`：按 UCB 分数选出 top-N peer。
  - `eta_global(cdn_bandwidth_mbps, top_n, beta, penalty, candidates=None)`：用 CDN 估计带宽和 top-N peer 的最慢并行能力计算 P2P 风险系数。
  - `means()`：返回 `{peer_id: mean_mbps}` 快照。
  - `ucb_score(peer_id)`：返回单个 peer 的 UCB 分数。
- `eta_global` 公式：
  - `C_p2p = K * min(mean_mbps of selected top-N peers)`，其中 `K` 是实际选中的 peer 数。
  - `eta = max(0, cdn_bandwidth_mbps / C_p2p - 1) * beta + penalty`。
  - 没有候选或并行能力为 0 时返回很大的 `empty_eta`，使策略自然倾向 CDN。

`CdnBandwidthEstimator`

- 维护最近 `cdn_estimator_window` 个 CDN 带宽样本，默认窗口为 5。
- `observe_transfer(bytes_count, duration_s)`：按单个 CDN 传输片段完成时间记录 Mbps。
- `estimate_mbps()`：返回最近样本的调和平均；没有样本时返回 `mab_initial_rate_mbps` 作为冷启动先验。

### 仿真层

`NetworkSegment`

- 表示 CDN 容量随时间变化的一段。
- 字段为 `start_s` 和 `cdn_capacity_mbps`。

`PeerProfile`

- 描述 peer 上传特征。
- 字段包括 `upload_mbps`、`latency_ms`、`loss_rate`、`jitter`。
- 关键接口：
  - `sample_upload_mbps(rng)`：采样带 jitter 的上传速率。
  - `sample_latency_s(rng)`：采样带 jitter 的延迟秒数。
  - `sample_lost(rng)`：按 `loss_rate` 判断本次是否丢失。

`SwarmWorkload`

- 描述一次仿真实验的客户端、视频和网络 workload。
- 关键字段：
  - `num_clients`, `num_chunks`, `start_times_s`。
  - `bitrates_kbps`, `chunk_duration_s`。
  - `cdn_segments`, `peer_profiles`。
  - `chunk_size_jitter`, `seed`。
- 关键接口：
  - `cdn_capacity_at(timestamp_s)`：查当前 CDN 总容量。
  - `chunk_sizes_bytes(chunk_id)`：生成当前 chunk 的多档位大小。
  - `peer_profile(peer_id)`：取 peer 网络特征，未配置则用默认上传能力。

`make_staggered_workload()`

- 快速构造错峰加入的 swarm workload。
- 常用参数包括 `num_clients`、`num_chunks`、`stagger_s`、`cdn_capacity_mbps`、`peer_upload_mbps`、`slow_peer_ids`、`seed`。
- 测试和 快速 study 当前都使用这个入口。

`SwarmSimulator`

- P1 纯仿真主类。
- 关键接口：
  - 构造：`SwarmSimulator(workload, config=None, p2p_enabled=None)`。
  - 执行：`run() -> SwarmSimulationResult`。
- 主要行为：
  - 用事件队列按客户端下一次动作时间推进。
  - 每个 chunk 决策时构造 `SwarmAbrState`。
  - 按策略结果走 CDN 或 P2P。
  - P2P 路径把 chunk 切成 `micro_chunks` 份，用 MAB 选 peer。
  - 任一 micro 超过 `DDL = base_deadline_s * (1 + ln(1 + buffer_s))` 或采样丢失时，回退 CDN 补齐。
  - 下载完成后更新 buffer、rebuffer、QoE、MAB 估计和 TTL cache。
  - TTL cache 只按 `chunk_id + quality_idx` 判断是否可从 peer 拉取。

`SwarmSimulationResult`

- `SwarmSimulator.run()` 的返回值。
- 字段包括：
  - `events`：每个 chunk 一行的 pandas DataFrame。
  - `client_metrics`：按客户端聚合的指标表。
  - `summary`：全局指标 dict。

### 指标与输出

`quality_reward(bitrate_kbps, previous_bitrate_kbps, rebuffer_s, gamma, smooth_penalty)`

- QoE 单 chunk reward。
- 公式：`bitrate Mbps - gamma * rebuffer_s - smooth_penalty * abs(delta bitrate Mbps)`。

`offload_ratio(cdn_bytes, p2p_bytes)`

- 计算 `p2p_bytes / (cdn_bytes + p2p_bytes)`。
- 总字节为 0 时返回 0。

`summarize_events(events)`

- 输入事件 DataFrame 或 dict iterable。
- 输出 `(client_metrics, summary)`。
- `summary` 包含全局 offload、QoE、rebuffer、DDL fallback、P2P success 等。
- 这是当前公开汇总入口；仿真端和真实客户端都先产出事件表，再复用该函数。

`write_outputs(events, out_dir)`

- 写出 `events.csv`、`metrics.csv` 和 `summary.json`。
- 返回 `(metrics, summary)`，供实验入口继续绘图或汇总。

### P2 网络层

P2 网络层位于 `swarm_abr/net/`，详细运行方法见 `docs/p2_runtime.md`。

主要类与接口：

- `Candidate`, `PeerInfo`, `ChunkKey`：Tracker 与 transport 共用的 peer/candidate/chunk 数据模型。
- `TrackerState`：内存态 Tracker，提供 `join()`、`register()`、`heartbeat()`、`register_chunk()`、`swarm()`、`chunk_peers()`、`expire()`、`start_expirer()`、`stop_expirer()`。`join()` 为播放器式客户端签发 `session_id/client_id/token`；运行入口会调用 `start_expirer()` 启动后台清理循环；`ttl_s` 控制 chunk 记录过期，`client_timeout_s` 控制没有 heartbeat 的客户端过期，客户端过期时会同步删除其拥有的 chunk 记录。
- `create_tracker_app(state)`：把 `TrackerState` 包装为 HTTP JSON handler。
- `ChunkStore`：TTL chunk 缓存，提供 `put()`、`get()`、`micro()`、`qualities_for()`、`manifest()`。
- `UploadService`：客户端侧 TCP 上传服务，提供 `start()`、`stop()`、`candidate()`、`candidate_for_host()`；真实 `SwarmClient` 会把 bind 地址和注册给 Tracker 的 candidate 地址分开处理。请求支持 `have` 与 `request_micro`，`have` 用于查询某个 chunk 当前可提供的 quality。
- `PeerConnectionPool`：长生命周期 TCP 连接池，维护 `/swarm` 近邻成员、per-peer lock、复用 socket、`have()` 查询和 `request()` 取数；同一 peer 上并发请求会串行复用单 socket，陈旧复用连接会重连重试一次。
- `upload_candidate_for_url()`：根据客户端到 Tracker/Origin URL 的本地出接口自动推导 peer 应该连接的 upload candidate 地址，避免把 `0.0.0.0` 这类 bind-only 地址注册给 Tracker。
- `TcpDirectTransport`：可靠 TCP 请求器，提供 `connect()`、`request()`。
- `OriginServer`、`build_origin_store()`、`m4s_origin_store()`、`load_origin_manifest()`、`fetch_origin_manifest()`、`fetch_chunk()`、`fetch_chunk_range()`、`fetch_chunk_sizes()`：轻量 CDN origin、按码率/manifest 构造 synthetic chunk bytes，或从 `Manifest.mpd`/`manifest.json` + `videoN/*.m4s` 目录读取真实分片；启动时缓存真实分片 size 表，并通过 `/manifest` 向客户端下发合法 bitrate ladder、chunk duration 和所有 chunk size；整 chunk/range 拉取仍走统一 `/chunk` 接口。`.m4s` 输入未指定 chunk 数时会暴露各质量目录共同可用的全部 numeric 分片。
- `fetch_chunk_via_peers()`：并发请求 micro-chunk，失败/超时部分从 origin 回退补齐并拼回完整 chunk。
- `fetch_chunk_via_peers_with_size()`：P3 使用的 micro-fetch 入口；调用方已经知道 chunk size 时，不需要先整块下载 origin，只在 fallback micro 范围内拉 CDN。
- `create_transport(config)`：按 `SwarmAbrConfig.transport_mode` 创建 TCP transport 或 UDP 预留 transport。
- `UdpPunchTransport`：预留接口，当前抛 `NotImplementedError`。

### P3 客户端层

P3 客户端位于 `swarm_abr/client/`，详细运行方法见 `docs/p3_client_runtime.md`。

`ClientConfig`

- 单个 Python 客户端的运行配置。
- 关键字段：
  - `session_id`, `client_id`, `token`：Tracker 会话、身份和鉴权 token；播放器式入口会先调 Tracker `/join` 自动生成这些字段。
  - `tracker_url`, `origin_url`：本次运行使用的 Tracker 与 synthetic origin。
  - `chunks`, `start_delay_s`：下载 chunk 数和错峰启动时间；`chunks=None` 表示使用 Origin manifest 暴露的全部 chunk。
  - `p2p_enabled`：关闭时使用 CDN-only policy，offload 应为 0。
  - `upload_host`, `upload_port`：本地 `UploadService` 监听地址；端口为 0 时自动分配。`upload_host` 可用 `0.0.0.0` 监听所有网卡；注册给 Tracker 的 candidate 地址由客户端自动推导，不暴露 `upload_advertise_host` 配置。
  - `chunk_duration_s`, `bitrates_kbps`：本地 fallback 默认值；真实运行时客户端会用 Origin `/manifest` 下发的 chunk duration 和 bitrate ladder 覆盖。
  - `realtime`：为真时 `_advance_time()` 会实际 sleep；默认测试和 loopback 运行使用虚拟时间以保持快速。
  - `stop_upload_on_finish`：默认单客户端运行结束即关闭上传服务；多人 runner 会临时关闭该行为，让已完成客户端继续服务后续 peer。

`SwarmClient`

- P3 主客户端，把 P1 策略/MAB 与 P2 Tracker/Origin/TCP 上传服务串起来。
- 运行期状态：
  - `buffer_s`, `chunk_id`, `last_quality_idx`。
  - `throughput_history_mbps`。
  - `mab: UcbPeerSelector`。
  - TTL `ChunkStore` 和本地 `UploadService`。
- 关键接口：
  - `run() -> pandas.DataFrame`：启动上传服务、注册 Tracker、逐 chunk 决策和下载，返回该客户端的 chunk event 表。
  - `close() -> None`：关闭本地上传服务；runner 在整组结束时统一调用。
  - `playhead_s`：按 Origin manifest 中的 `chunk_duration_s` 估计 `chunk_id * chunk_duration_s - buffer_s`。
- 每个 chunk 的关键行为：
  - 启动时 `fetch_origin_manifest()` 从 origin 获取合法 bitrate ladder、chunk duration 和所有 chunk size。
  - 注册 Tracker 后启动后台 heartbeat，按 `client_timeout_s` 自动续租，避免长时间下载或 sleep 导致 Tracker 主动 expire 当前 client。
  - 每个 chunk-step 同步刷新 pool membership：从 `/swarm` 获取近邻 peer，经 MAB 排序后保留 `pool_size` 个 members。
  - 决策阶段对 members 发 `have(chunk_id)`，由 peer 的本地 `ChunkStore` 返回可用 quality 列表。
  - 每个 chunk 决策时从已缓存的 Origin manifest 取质量阶梯大小。
  - 用最近 CDN 样本估计 `B_C`，再由 `UcbPeerSelector.eta_global()` 计算 P2P 风险膨胀系数。
  - 构造 `SwarmAbrState` 并调用 `SwarmBolaPolicy.select()`。
  - `Source.CDN` 用 `fetch_chunk()` 拉 origin。
  - `Source.P2P` 用 `fetch_chunk_via_peers_with_size(..., pool=...)` 复用长连接并发拉 micro-chunk，失败或 deadline 超时的片段走 CDN fallback；若连续 `cdn_probe_interval_chunks` 个 chunk 没有 CDN bytes，则下一次 P2P chunk 会让一个 micro 走 CDN probe。
  - `Source.SLEEP` 只推进时间并消耗 buffer，不产生下载 event。
  - 下载完成后写入本地 `ChunkStore`，记录 QoE/rebuffer/offload 事件；本地 store 同时服务其它 peer 的 `have` 与 `request_micro`。
- P2P deadline 公式为 `base_deadline_s * (1 + ln(1 + buffer_s))`。

`ClientRunResult`

- 多客户端 runner 的返回值。
- 字段包括 `events`、`metrics`、`summary` 和 `out_dir`。

`tracker_api.py`

- 小型 HTTP helper，复用 P2 的 wire shape 和数据模型。
- 关键接口：
  - `register_client(...) -> PeerInfo`
  - `join_session(...) -> dict[str, str]`：调用 Tracker `/join`，获取自动签发的 `session_id/client_id/token`。
  - `heartbeat(...) -> None`
  - `register_chunk(...) -> None`：保留的 Tracker chunk registry helper，当前真实 client 主链路不再调用。
  - `get_tracker_config(...) -> dict[str, float]`：读取 Tracker 下发的 `ttl_s` 和 `client_timeout_s`；真实客户端用它统一本地 `ChunkStore` TTL。
  - `get_swarm(...) -> list[PeerInfo]`：当前 client 主链路用于发现 pool 候选 peer。
  - `get_chunk_peers(...) -> list[PeerInfo]`：保留的 Tracker chunk owner 查询 helper，当前真实 client 主链路不再调用。

`run_loopback_clients()`

- 启动本地 `TrackerState` HTTP server 和 synthetic `OriginServer`，再运行 N 个 `SwarmClient`。
- 默认参数：loopback host `127.0.0.1`、`clients=4`、`stagger_s=4`；synthetic origin 默认 8 个 chunk，`.m4s` origin 未指定 `--chunks` 时使用全部可用分片。
- CLI 支持 `--micro-chunks`、`--ttl-s`、`--swarm-size`、`--pool-size`、`--pool-refresh-interval-chunks`、`--base-deadline-s`、`--w-incentive` 等 P3 运行参数；其中 `--ttl-s` 用于本地 Tracker，并通过 Tracker `/config` 下发给客户端。
- 写出 `events.csv`、`metrics.csv`、`summary.json` 和 `plots/`。
- CLI 入口：`swarm-client-loopback`。

`player.py`

- CLI 入口：`swarm-player`。
- 面向“像播放器一样”的单客户端入口，只读取一个 YAML 配置。
- 必填配置只有 `tracker_url` 和 `origin_url`；常用可选配置包括 `out_dir`、`session_id`、`p2p_enabled`、`upload_host`、`realtime`、`log_level` 和 `abr` 子映射。`upload_host` 只是 bind 地址，advertise/candidate 地址自动推导。
- 启动时调用 `join_session()` 获取身份，调用 Tracker `/config` 同步 TTL，调用 Origin `/manifest` 获取 ladder、chunk duration、chunk sizes 和默认 chunk 数。
- 关键接口：
  - `PlayerClientConfig.from_mapping(...)`
  - `PlayerConfig.from_yaml(path)`
  - `run_player(config) -> ClientRunResult`

`swarm_abr.net.run_services`

- CLI 入口：`swarm-services`。
- 同步启动 Tracker 与 Origin，打印两个 URL，并在 SIGINT/SIGTERM 时统一 shutdown。
- Tracker/Origin 事件日志直接打印到 stdout，支持 `--log-level debug|info|warning|error` 和终端高亮；netns runner 会照常捕获到 `tracker.stdout.log` 和 `origin.stdout.log`。
- Tracker 后台 expirer 在该入口中随 server 一起启动/停止；`--client-timeout-s` 和 `--expire-interval-s` 分别控制 heartbeat timeout 与主动清理频率。

`swarm_abr.client.compare`

- CLI 入口：`swarm-client-compare`。
- 同一 workload 顺序跑 CDN-only 与 Swarm-P2P。
- 每组各自写出完整输出，并在根目录写 `comparison_summary.csv` 和汇总图。

`runner_netns.py`

- netns/tc 手动实验命令计划生成器与子进程 supervisor。
- `build_netns_commands()` 构造 namespace/veth/bridge/tc 命令。
- `build_server_commands()` 构造 Tracker/Origin 长驻 server 命令。
- `build_client_commands()` 构造多个 `swarm-client-standalone` 命令，默认带 `--realtime`。
- `run_experiment()` 先 setup 网络，再并发托管 Tracker/Origin，随后启动所有 client；server 不会阻塞 client 启动。
- `build_cleanup_commands()` 构造清理命令。
- `build_cleanup_script()` / `--cleanup-only` 用于异常退出后的手动清理。
- 非 root 或缺少 `ip/tc` 时直接报错；自动化测试只验证检测/命令构造，不修改系统网络。
- 当前不再使用 `flock`。
- Tracker 命令会显式传入 `--ttl-s`、`--client-timeout-s` 和 `--expire-interval-s`，用于 netns 实验中的主动 peer/chunk 清理。

`standalone.py`

- CLI 入口：`swarm-client-standalone`。
- 连接已有 Tracker/Origin URL 运行单个 `SwarmClient`。
- 不接收本地 TTL 参数；启动时从 Tracker `/config` 同步 TTL。
- 支持 `--log-level`；默认输出初始化、ABR 决策、下载完成和 DDL miss，debug 输出 peer 查询等细节。
- 写出该客户端的 `events.csv`、`metrics.csv`、`summary.json`。

### P4 评估层

P4 评估层位于 `swarm_abr/eval/`，详细运行方法见 `docs/p4_evaluation.md`。

`EvaluationScenario`

- 描述一次评估场景。
- 字段包括 `name`、`clients`、`chunks`、`network`、`notes`。

`EvaluationComparison`

- 持有 CDN-only 与 Swarm-P2P 的 summary。
- 关键属性：
  - `offload_gain`
  - `qoe_ratio`
  - `server_byte_reduction`
  - `to_summary_row()`

`load_comparison(compare_dir, scenario)`

- 从 `compare_dir/cdn_only/summary.json` 与 `compare_dir/swarm_p2p/summary.json` 读取比较输入。

`write_evaluation_report(comparison, out_dir)`

- 写出 `evaluation_summary.csv`、`swarm_abr_eval.md` 和 `evaluation_inputs.json`。

`swarm-p4-eval`

- 可从已有 compare 输出生成报告。
- 也可用 `--run-loopback` 先跑 CDN-only 与 Swarm-P2P loopback，再生成报告。

## 当前测试如何进行

测试入口是：

```bash
python -m pytest -q
```

当前测试文件按层次覆盖：

`tests/test_metrics.py`

- 验证 `offload_ratio` 黄金值：
  - 全 CDN 为 0。
  - 全 P2P 为 1。
  - CDN/P2P 混合按字节比例计算。
- 验证 `summarize_events` 能正确累计 `cdn_bytes`、`p2p_bytes`、`ddl_fallback_rate`、QoE 和 rebuffer。
- 验证 P2P success rate 只统计 source 为 P2P 的尝试。

`tests/test_swarm_bola.py`

- 构造固定 `SwarmAbrState`，直接测试策略层。
- 覆盖内容：
  - `CdnOnlyBolaPolicy` 选择结果等于 CDN rho 最大档位。
  - `w_incentive` 足够大且 `eta_global` 低时会偏向 P2P。
  - `eta_global` 很高时会回到 CDN。
  - 所有 rho 为负时仍选择 argmax source/quality，由下载后的 sleep 处理 buffer cap。
  - P2P rho 对 `W` 单调上升，对 `eta` 单调下降。

`tests/test_mab.py`

- 使用 `exploration=0.0` 固定 UCB 排序，避免随机/探索项影响断言。
- 覆盖内容：
  - 已观测的高速 peer 会被 `select_top_n()` 选中。
  - `eta_global()` 使用 CDN 估计带宽与 `K * min(mu_j)` 的最慢并行 peer 能力计算风险。
  - `CdnBandwidthEstimator` 使用最近窗口的调和平均，并在无样本时返回冷启动先验。
  - 失败观测会通过 failure penalty 降低 peer 排名。

`tests/test_swarm_sim.py`

- 端到端跑 P1 纯仿真。
- 覆盖内容：
  - CDN-only 仿真 offload 必为 0，并产出预期事件数。
  - 错峰 workload + 高上传 peer + 高 `W` 能产生非零 P2P offload。
  - 慢 peer + 极短 deadline 会触发 DDL fallback。
- 同一 workload 下，提高 `W` 不应降低 policy-level offload。

`tests/test_net_tracker.py`

- 验证 Tracker 注册、swarm 聚类、chunk owner 查询和 token 鉴权。
- 验证 chunk 注册表会按 TTL 过期。

`tests/test_net_transport.py`

- 启动本地 `UploadService`，用 `TcpDirectTransport` 拉取 micro-chunk 并校验字节范围。
- 启动慢 TCP server，验证 deadline 过短时抛出 `DdlTimeout`。

`tests/test_net_origin.py`

- 启动本地 `OriginServer`，验证：
  - `fetch_chunk()` 拉到的 bytes 与 store 中一致。
  - `fetch_chunk_range()` 能按 byte range 拉取片段。
  - `fetch_origin_manifest()` 能返回服务端下发的 bitrate ladder、chunk duration 和 chunk size 表。
  - `fetch_chunk_sizes()` 仍能返回指定 chunk 的质量阶梯大小，作为兼容接口保留。

`tests/test_net_micro_fetch.py`

- 验证 `fetch_chunk_via_peers()` 能把 P2P micro 和 CDN fallback 片段拼回完整 chunk。
- 验证 peer 请求失败时对应 micro 会回退到 CDN。

`tests/test_net_candidates.py`

- 验证 host candidate 过滤规则。
- 验证 `UdpPunchTransport` 当前保持预留状态。

`tests/test_client_tracker_api.py`

- 启动本地 Tracker HTTP server。
- 验证 `register_client()`、`heartbeat()`、`get_swarm()`、`register_chunk()` 和 `get_chunk_peers()` 能按 P2 wire shape 工作。
- 验证 helper 返回的是 `PeerInfo`，而不是裸 dict。

`tests/test_client_runtime.py`

- 端到端跑 P3 Python 客户端 loopback 传输。
- 覆盖内容：
  - 单客户端 CDN-only：事件数等于 chunk 数，`offload_ratio=0`，`p2p_bytes=0`。
  - 多客户端错峰 P2P：后启动客户端能从已有 chunk owner 拉到 P2P bytes，summary `offload_ratio>0`。
  - 多客户端 CDN-only runner：输出文件存在且 offload 为 0。
  - `Source.SLEEP` 决策：只消耗 buffer，不产生下载 event。
  - chunk event 字段覆盖 P3 要求的 `client_id/timestamp_s/chunk_id/source/quality_idx/.../qoe` 等关键列。

`tests/test_client_netns.py`

- 验证 netns/tc runner 构造无锁的 namespace/veth/tc/client 命令计划。
- 验证 CDN/Origin server egress qdisc 与 client upload qdisc 分别挂在 `abr-srvp` 和 `abr-vXp`。
- 验证旧的 `--bottleneck-mbit/--delay-ms/--loss-pct` 仍作为 client egress 参数别名可用。
- 验证 runner 会并发托管长驻 server 与 client，不会把 Tracker/Origin 放进阻塞式顺序执行路径。
- 验证 cleanup script、`--cleanup-only` 和 KeyboardInterrupt 清理路径。
- 验证非 root 和缺少 `ip/tc` 时会报清晰错误。
- 不实际创建 network namespace，不调用 `tc` 修改链路。

`tests/test_eval_report.py`

- 构造 CDN-only 与 Swarm-P2P 的 `summary.json`。
- 验证 P4 报告层能计算 `offload_gain`、`qoe_ratio`、`server_byte_reduction`。
- 验证 `evaluation_summary.csv` 与 `swarm_abr_eval.md` 被写出。

## 运行命令

全量测试：

```bash
python -m pytest -q
```

快速 study：

```bash
swarm-offload-study --clients 2 --chunks 3 --w-values 0,5 --out-dir /tmp/swarm_abr_doc_study
```

P2 网络层测试：

```bash
python -m pytest tests/test_net_*.py -q
```

P3 单组 Python 客户端 loopback 运行：

```bash
swarm-client-loopback --clients 4 --chunks 8 --stagger-s 4 --out-dir /tmp/swarm_p3_loopback
```

P3 CDN-only 与 Swarm-P2P 对比：

```bash
swarm-client-compare --clients 4 --chunks 8 --out-dir /tmp/swarm_p3_compare
```

P3 netns/tc skeleton dry-run：

```bash
swarm-client-netns --dry-run --client-upload-mbit 5 --cdn-egress-mbit 80
```

P3 自定义真实码率 ladder：

```bash
swarm-client-netns --dry-run --clients 4 --chunks 8 --bitrates-kbps 500,1000,2500 --cdn-egress-mbit 30
swarm-client-netns --dry-run --clients 4 --chunks 8 --origin-manifest ./video_manifest.json --cdn-egress-mbit 30
swarm-client-netns --dry-run --clients 4 --origin-m4s-root /home/zhr1502/project/fairness/data/video_sizes --cdn-egress-mbit 30
```

P3 netns/tc CDN-only 对照：

```bash
swarm-client-netns --clients 4 --chunks 8 --disable-p2p --out-dir /tmp/swarm_p3_netns_cdn_only
```

P4 从 compare 输出生成报告：

```bash
swarm-p4-eval --compare-dir /tmp/swarm_p3_compare --out-dir /tmp/swarm_p4_eval --scenario-name loopback --network loopback --clients 4 --chunks 8
```

也可以直接用模块入口：

```bash
python -m swarm_abr.sim.run_offload_study --clients 4 --chunks 8 --stagger-s 4 --cdn-mbps 8 --peer-upload-mbps 5 --w-values 0,3,6 --out-dir /tmp/swarm_abr_study
```

实验入口会为每个配置写出：

- `events.csv`：chunk 级事件。
- `metrics.csv`：client 级聚合指标。
- `summary.json`：全局汇总。
- `plots/`：bitrate、buffer、QoE、offload 等图。
- `study_summary.csv`：多组 `W` 扫描的汇总。

## 当前测试边界

当前自动化测试覆盖 P0/P1 的纯 Python 模型、算法和仿真，也覆盖 P2/P3 在 loopback 上的 Tracker、TCP-Direct、Origin、micro-chunk fallback 和 Python 客户端闭环。

尚未覆盖的范围：

- P2/P3 没有实现完整 ICE-lite/UDP punching；`transport_mode=udp` 仍是预留错误。
- 自动化测试不创建真实 netns，不运行 `tc qdisc`，不需要 root 权限。
- 自动化测试只验证 netns/tc 命令计划；真实 CDN 出口限速和 client 上行抖动需要在 root 环境手动执行 `swarm-client-netns`。
- UDP punching 预留 transport。
- 多机 LAN/IPv6 真实测试床。
- 浏览器播放器、真实视频封装和真实 CDN 资源接入。

因此，当前测试能证明 Swarm-BOLA/MAB/TTL/DDL/offload 记账在仿真和本机真实 socket loopback 中工作，但不能替代有 root 权限环境下的 netns/tc 手动实验，也不能证明 NAT/公网穿透能力。
