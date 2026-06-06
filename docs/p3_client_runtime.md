# P3 Python 客户端运行说明

本文档说明 P3 的 Python 客户端集成层如何运行、输出什么、测试覆盖到哪里，以及 netns/tc 手动实验入口当前的边界。

## 总览

P3 新增 `swarm_abr/client/`，把 P1 的 `SwarmBolaPolicy`、`UcbPeerSelector` 与 P2 的 Tracker、TCP-Direct 上传服务、synthetic Origin 串成一个本机 loopback 上可运行的真实 socket 闭环。

当前实现不是浏览器播放器，也不接真实视频封装。Origin 使用 synthetic bytes，客户端按 chunk 推进，输出与 P1 仿真兼容的 `events.csv`、`metrics.csv`、`summary.json` 和 plots。

## 主要入口

安装 editable 包后，命令入口为：

```bash
python -m pip install -e '.[dev]'
```

单组多人 P2P smoke：

```bash
swarm-client-smoke --clients 4 --chunks 8 --stagger-s 4 --out-dir /tmp/swarm_p3_smoke
```

常用 P3 参数可直接从 CLI 注入：

```bash
swarm-client-smoke --clients 4 --chunks 8 --micro-chunks 4 --ttl-s 30 --swarm-size 12 --base-deadline-s 2 --out-dir /tmp/swarm_p3_smoke
```

默认 Origin 和客户端使用同一套真实码率 ladder：`300,750,1200,1850,2850,4300 kbps`，按 4s chunk 生成实际字节大小。可用自定义 ladder 或真实 manifest 驱动 synthetic origin：

```bash
swarm-client-smoke --clients 4 --chunks 8 --bitrates-kbps 500,1000,2500 --out-dir /tmp/swarm_p3_custom_ladder
swarm-client-smoke --clients 4 --chunks 8 --origin-manifest ./video_manifest.json --out-dir /tmp/swarm_p3_manifest
```

CDN-only 对照：

```bash
swarm-client-smoke --clients 4 --chunks 8 --disable-p2p --out-dir /tmp/swarm_p3_cdn
```

CDN-only 与 Swarm-P2P 对比：

```bash
swarm-client-compare --clients 4 --chunks 8 --out-dir /tmp/swarm_p3_compare
```

netns/tc skeleton dry-run：

```bash
swarm-client-netns --dry-run
```

连接已有 Tracker/Origin 的单客户端入口：

```bash
swarm-client-standalone --session-id s --client-id client-0 --token token-0 --tracker-url http://127.0.0.1:9000 --origin-url http://127.0.0.1:9100 --out-dir /tmp/swarm_client_0
```

## 客户端数据流

`SwarmClient.run()` 的每个 chunk 决策点执行：

1. 从 origin 调 `fetch_chunk_sizes()` 获取当前 chunk 的质量阶梯大小。
2. 从 Tracker 调 `get_chunk_peers()` 查询持有当前 chunk/quality 的 peer。
3. 用 `UcbPeerSelector.eta_global()` 估算 P2P 风险。
4. 构造 `SwarmAbrState` 并调用 `SwarmBolaPolicy.select()`。
5. 若选择 CDN，调用 `fetch_chunk()` 拉完整 chunk。
6. 若选择 P2P，调用 `fetch_chunk_via_peers_with_size()` 并发拉 micro-chunk；失败或超过 deadline 的 micro 从 origin range fallback。
7. 若选择 SLEEP，只推进虚拟/真实时间并消耗 buffer，不产生下载 event。
8. 下载完成后写入本地 TTL `ChunkStore`，调用 `register_chunk()`，生成 event 行。

P2P deadline 使用：

```text
base_deadline_s * (1 + ln(1 + buffer_s))
```

默认 smoke 使用虚拟时间推进，并按错峰顺序确定性执行客户端，避免测试和本机 smoke 被 `stagger_s` 拉长。`ClientConfig.realtime=True` 时 `_advance_time()` 会实际 sleep，runner 也会改用线程并发，可用于后续手动实验。

单个 `SwarmClient.run()` 默认结束后会关闭自己的上传服务。多人 `run_client_smoke()` 会让客户端下载完成后继续保留上传服务，直到整组运行结束再统一 `close()`，避免后续 peer 查询到刚下线的 chunk owner。

CLI 里可用 `--realtime` 打开真实 sleep：

```bash
swarm-client-smoke --clients 4 --chunks 8 --stagger-s 4 --realtime --out-dir /tmp/swarm_p3_realtime
```

## 输出文件

`swarm-client-smoke` 输出目录包含：

- `events.csv`：chunk 级事件。
- `metrics.csv`：client 级聚合指标。
- `summary.json`：全局 QoE、offload、rebuffer、公平性汇总。
- `plots/`：bitrate、buffer、QoE、offload、Jain 等时序图。

`swarm-client-compare` 会额外输出：

- `cdn_only/`：CDN-only 单组输出。
- `swarm_p2p/`：Swarm-P2P 单组输出。
- `comparison_summary.csv`：两组 summary 横向对照。
- `plots/`：summary 对比图。

## 事件字段

P3 event 至少包含：

- `client_id`, `client_label`, `timestamp_s`, `chunk_id`
- `source`, `quality_idx`, `bitrate_kbps`, `chunk_size_bytes`
- `cdn_bytes`, `p2p_bytes`, `download_duration_s`, `measured_throughput_mbps`
- `buffer_before_s`, `buffer_after_s`, `rebuffer_s`
- `ddl_fallback`, `p2p_success`, `qoe`

这些列能被现有 `write_outputs()`、`summarize_events()` 和 plotting 入口直接汇总。

## 自动化测试

全量测试命令：

```bash
python -m pytest -q
```

P3 相关测试包括：

- `tests/test_client_tracker_api.py`：验证 Tracker HTTP helper 的注册、心跳、swarm 查询和 chunk owner 查询。
- `tests/test_client_runtime.py`：验证 CDN-only offload 为 0、多客户端 loopback P2P offload 为正、输出文件存在、SLEEP 决策只消耗 buffer。
- `tests/test_client_netns.py`：验证 netns/tc 命令计划、权限检测和缺系统工具检测；不实际修改网络。

## netns/tc 边界

`swarm-client-netns` 当前会构造 netns/tc 实验命令计划。真实执行前会检查：

- 当前用户必须是 root。
- 系统存在 `ip`、`tc`。

当前非 root 开发环境只运行：

```bash
swarm-client-netns --dry-run --clients 4 --chunks 8 --out-dir /tmp/swarm_p3_netns
```

有 root 权限的手动环境后续应使用：

```bash
swarm-client-netns --clients 4 --chunks 8 --client-upload-mbit 5 --cdn-egress-mbit 80 --out-dir /tmp/swarm_p3_netns
```

如需在相同 netns/tc 拓扑下跑 CDN-only 对照，可关闭所有客户端 P2P：

```bash
swarm-client-netns --clients 4 --chunks 8 --disable-p2p --out-dir /tmp/swarm_p3_netns_cdn_only
```

当前实现不再使用 `flock` 锁。dry-run 会打印将要执行的 `ip netns`、`tc qdisc`、`swarm-tracker`、`swarm-origin` 和 `swarm-client-standalone` 命令，以及可复制的清理脚本。

真实执行时 runner 会先创建 namespace/veth/bridge/tc，再用子进程同时托管 `swarm-tracker` 与 `swarm-origin`。随后它会先在 `abr-server` 内探测 Tracker `/healthz` 与 Origin `/sizes`，再从第一个 client namespace 里探测同一组 URL，确认 `10.88.0.1` 对客户端可达后才启动所有 `swarm-client-standalone`。因此 Tracker/Origin 作为长驻 server 不会阻塞后续客户端启动，也不会在服务尚未 ready 时提前启动 client。client 命令默认带 `--realtime`，真实使用 `stagger_s` 错峰启动；如需只构造非实时命令，可加 `--no-client-realtime`。

如果 readiness 阶段报 `did not become reachable inside abr-server`，说明 Tracker/Origin 进程或 server namespace 内监听有问题，可以先看 `--out-dir/logs/tracker.stderr.log` 和 `origin.stderr.log`。

如果 readiness 阶段报 `reachable inside abr-server, but not from abr-client-0`，说明服务已在 server namespace 内可达，但 client 跨 bridge/veth 访问失败，通常应检查：

- `ip netns exec abr-client-0 ping 10.88.0.1` 是否可达。
- `ip netns exec abr-client-0 python -c 'from urllib.request import urlopen; print(urlopen("http://10.88.0.1:9000/healthz", timeout=1).read())'` 是否可达。
- 宿主机是否启用了会过滤 bridge 转发包的 netfilter/iptables/nftables 规则。
- 上一次实验是否残留了同名 namespace/veth/bridge，可先运行 `--cleanup-only`。

在启用了 `/proc/sys/net/bridge/bridge-nf-call-iptables`、`bridge-nf-call-ip6tables` 或 `bridge-nf-call-arptables` 的宿主机上，bridge 转发包会进入宿主 firewall 规则。NixOS、Docker 或 libvirt 环境里这很容易导致 `abr-server` 内服务可达，但 `abr-client-0` 跨 bridge HTTP 超时。runner 默认会在真实实验期间临时把存在的 `bridge-nf-call-*` sysctl 置为 `0`，退出、异常或 `Ctrl+C` 时恢复原值。

如果需要保留宿主 bridge netfilter 策略，可加：

```bash
swarm-client-netns --keep-bridge-netfilter ...
```

### netns/tc 清理

正常结束、异常退出、`Ctrl+C` 或 `SIGTERM` 时，runner 会终止已启动的 server/client 子进程，并执行清理命令删除 client namespace、server namespace、残留 veth 和 bridge。

每次真实执行也会在 `--out-dir` 写出 `cleanup_netns.sh`。如果进程被 `kill -9` 或宿主机异常导致 signal handler 无法运行，可以手动执行：

```bash
sudo /tmp/swarm_p3_netns/cleanup_netns.sh
```

也可以用同一组拓扑参数直接清理：

```bash
sudo swarm-client-netns --cleanup-only --clients 4 --out-dir /tmp/swarm_p3_netns
```

### netns/tc 带宽方向

`swarm-client-netns` 里所有 `tc qdisc replace dev ... root netem ... rate ...` 都是挂在目标 namespace 内设备的 egress 方向：

- `--client-upload-mbit` 挂在每个 client namespace 内的 `abr-vXp`，限制的是客户端向外发包，也就是 peer 上传能力；它不限制该客户端从 CDN/peer 接收数据的下行吞吐。
- `--client-delay-ms` 和 `--client-loss-pct` 同样作用在 client egress，适合模拟家用网络里较弱或不稳定的上行，进而限制 P2P upload。
- `--cdn-egress-mbit` 挂在 server namespace 内的 `abr-srvp`，限制 Tracker/Origin 所在 namespace 向外发包，也就是 CDN/Origin 出口带宽。
- `--cdn-delay-ms` 和 `--cdn-loss-pct` 同样作用在 server egress，适合模拟 CDN 侧链路延迟、丢包或出口瓶颈。

旧参数 `--bottleneck-mbit`、`--delay-ms`、`--loss-pct` 仍作为兼容别名保留，语义等同于新的 client egress 参数。

一个用于观察“上行不稳定时 P2P 自动回退 CDN”的 dry-run 示例：

```bash
swarm-client-netns --dry-run --clients 8 --chunks 20 --client-upload-mbit 3 --client-delay-ms 30 --client-loss-pct 2.0 --cdn-egress-mbit 80 --out-dir /tmp/swarm_p3_netns_unstable_upload
```

netns/tc 也支持相同的 ladder 参数，dry-run 会同时把 ladder 传给 `swarm-origin` 和每个 `swarm-client-standalone`：

```bash
swarm-client-netns --dry-run --clients 4 --chunks 8 --bitrates-kbps 500,1000,2500 --cdn-egress-mbit 30
swarm-client-netns --dry-run --clients 4 --chunks 8 --origin-manifest ./video_manifest.json --cdn-egress-mbit 30
```

P3 自动化验收不修改系统网络，不创建 netns，不调用 `tc qdisc`。

## 当前不覆盖

- 不实现浏览器播放器。
- 不实现 UDP punching；`transport_mode=udp` 仍保持预留错误。
- 不接真实视频封装或真实 CDN 资源。
- 不验证 NAT、公网、多机 LAN 或 IPv6 场景。
