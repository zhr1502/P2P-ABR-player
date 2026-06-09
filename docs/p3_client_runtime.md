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

单组多人 P2P loopback 运行：

```bash
swarm-client-loopback --clients 4 --chunks 8 --stagger-s 4 --out-dir /tmp/swarm_p3_loopback
```

常用 P3 参数可直接从 CLI 注入：

```bash
swarm-client-loopback --clients 4 --chunks 8 --micro-chunks 4 --ttl-s 30 --swarm-size 12 --base-deadline-s 2 --out-dir /tmp/swarm_p3_loopback
```

这里的 `--ttl-s` 是本地 runner 启动的 Tracker chunk TTL；客户端启动时会从 Tracker `/config` 拉取 TTL，并用它配置本地 `ChunkStore`，standalone client 不再自己指定 TTL。

默认 Origin 使用 `300,750,1200,1850,2850,4300 kbps` ladder 按 4s chunk 生成实际字节大小。可用自定义 ladder、真实 manifest 或 `.m4s` 目录配置 Origin；客户端不从本地目录或本地 CLI 推断 ladder，而是在启动时从 Origin `/manifest` 获取合法 bitrate ladder、chunk duration 和所有 chunk size。

```bash
swarm-client-loopback --clients 4 --chunks 8 --bitrates-kbps 500,1000,2500 --out-dir /tmp/swarm_p3_custom_ladder
swarm-client-loopback --clients 4 --chunks 8 --origin-manifest ./video_manifest.json --out-dir /tmp/swarm_p3_manifest
swarm-client-loopback --clients 4 --origin-m4s-root /home/zhr1502/project/fairness/pensieve/video_server --out-dir /tmp/swarm_p3_m4s
swarm-client-loopback --clients 4 --origin-m4s-root /home/zhr1502/project/fairness/data/video_sizes --out-dir /tmp/swarm_p3_m4s_sizes
```

`--origin-m4s-root` 会直接把 `videoN/1.m4s` 这类真实分片作为 Origin 字节源，并从 `Manifest.mpd` 或 `manifest.json` 推导 bitrate ladder、chunk duration 和 quality 目录顺序。Origin 启动时会缓存所有分片大小；客户端启动后拉取一次 `/manifest`，后续每个 chunk 决策直接使用服务端下发的 size 表。对 `.m4s` 目录不指定 `--chunks` 时，runner 会使用各质量目录共同可用的全部分片；显式指定 `--chunks N` 时才裁剪到 N 个。

CDN-only 对照：

```bash
swarm-client-loopback --clients 4 --chunks 8 --disable-p2p --out-dir /tmp/swarm_p3_cdn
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

更接近播放器的入口是 `swarm-player`：只需要一个 YAML 配置文件，身份由 Tracker `/join` 签发，TTL 由 Tracker `/config` 下发，bitrate ladder、chunk duration 和 chunk 数量由 Origin `/manifest` 下发。未写 `chunks` 时会播放 manifest 中全部 chunk。

```yaml
tracker_url: http://127.0.0.1:9000
origin_url: http://127.0.0.1:9100
out_dir: /tmp/swarm_player_0
session_id: movie-a
p2p_enabled: true
upload_host: 127.0.0.1
realtime: true
log_level: info
abr:
  w_incentive: 6.0
  base_deadline_s: 2.0
  micro_chunks: 4
  swarm_size: 12
```

```bash
swarm-player --config ./player.yaml
```

`session_id` 可省略，默认使用 `default`；`client_id/token/chunks/bitrates/chunk_duration/ttl` 都不需要手工指定。

`upload_host` 只表示本地上传服务的 bind 地址；可以设为 `0.0.0.0` 监听所有 IPv4 网卡。客户端注册到 Tracker 的 peer candidate 地址会自动根据到 Tracker 的本地出接口推导，不需要也不应该手工填写 `upload_advertise_host`。

保留的低层 standalone 入口仍可用于 netns runner 或手工注入身份：

```bash
swarm-client-standalone --session-id s --client-id client-0 --token token-0 --tracker-url http://127.0.0.1:9000 --origin-url http://127.0.0.1:9100 --out-dir /tmp/swarm_client_0
```

已有 Tracker/Origin 可以用 `swarm-services` 一起启动；Tracker/Origin 事件会直接打印到 stdout：

```bash
swarm-services --host 127.0.0.1 --tracker-port 9000 --origin-port 9100 --ttl-s 30 --m4s-root /home/zhr1502/project/fairness/data/video_sizes
```

所有 P3 入口都支持 `--log-level debug|info|warning|error`。默认 `info` 会输出初始化参数、manifest/TTL、每次 ABR 决策、下载完成和 DDL fallback；`debug` 会额外输出 peer 查询、HTTP/chunk range、下载开始等高频细节。终端下日志会按 level 高亮。

## 客户端数据流

`SwarmClient.run()` 的每个 chunk 决策点执行：

1. 启动时从 Tracker 调 `get_tracker_config()`，读取 Tracker TTL 并同步到本地 `ChunkStore`。
2. 启动时从 Origin 调 `fetch_origin_manifest()`，获取合法 bitrate ladder、chunk duration 和 `chunk_sizes_bytes`。
3. 启动本地 `UploadService`，自动推导可达 upload candidate，向 Tracker 注册。
4. 注册成功后启动后台 heartbeat 线程，下载或 sleep 很久时也会持续续租 Tracker client record。
5. 每个 chunk 决策时从本地缓存的 Origin manifest 取当前 chunk 的质量阶梯大小。
6. 每 `pool_refresh_interval_chunks` 个 chunk 从 Tracker 调 `/swarm` 获取近邻 peer，经 MAB 排序后保留前 `pool_size` 个长连接成员。
7. 决策时对 pool members 发 `have(chunk_id)`，得到每个 quality 当前有哪些成员可提供。
8. 用最近 CDN 样本的调和平均估计 `B_C`，再由 `UcbPeerSelector.eta_global()` 估算 P2P 风险。
9. 构造 `SwarmAbrState` 并调用 `SwarmBolaPolicy.select()`。
10. 若选择 CDN，调用 `fetch_chunk()` 拉完整 chunk。
11. 若选择 P2P，调用 `fetch_chunk_via_peers_with_size(..., pool=...)` 复用长连接并发拉 micro-chunk；失败或超过 deadline 的 micro 从 origin range fallback。若连续若干 chunk 没有 CDN bytes，则下一次 P2P chunk 会强制一个 micro 走 CDN probe，用该 micro 的完成时间刷新 `B_C`。
12. 若选择 SLEEP，只推进虚拟/真实时间并消耗 buffer，不产生下载 event。
13. 下载完成后写入本地 TTL `ChunkStore`，供其它 peer 的 `have` 和 `request_micro` 查询；客户端主链路不再向 Tracker 注册 chunk。

P2P deadline 使用：

```text
base_deadline_s * (1 + ln(1 + buffer_s))
```

默认 loopback 运行使用虚拟时间推进，并按错峰顺序确定性执行客户端，避免测试和本机 loopback 运行被 `stagger_s` 拉长。`ClientConfig.realtime=True` 时 `_advance_time()` 会实际 sleep，runner 也会改用线程并发，可用于后续手动实验。

单个 `SwarmClient.run()` 默认结束后会关闭自己的上传服务。多人 `run_loopback_clients()` 会让客户端下载完成后继续保留上传服务，直到整组运行结束再统一 `close()`，避免后续 peer 查询到刚下线的 chunk owner。

后台 heartbeat 间隔按 Tracker 下发的 `client_timeout_s` 自动计算：`max(0.1, min(client_timeout_s / 3, 10.0))` 秒。若 heartbeat 本身遇到 404，客户端会 re-register 后继续运行；403 等鉴权错误仍会作为真实错误暴露。

CLI 里可用 `--realtime` 打开真实 sleep：

```bash
swarm-client-loopback --clients 4 --chunks 8 --stagger-s 4 --realtime --out-dir /tmp/swarm_p3_realtime
```

## 输出文件

`swarm-client-loopback` 输出目录包含：

- `events.csv`：chunk 级事件。
- `metrics.csv`：client 级聚合指标。
- `summary.json`：全局 QoE、offload、rebuffer、DDL fallback 和 P2P success 汇总。
- `source_matrix.csv` / `source_matrix.png`：下载来源占比矩阵，行是下载客户端，列是每个 peer 加最后一列 CDN，单元格是该客户端从对应来源下载的字节占比。
- `plots/`：bitrate、buffer、QoE、offload 等时序图。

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
- `source_breakdown_json`：本 chunk 内按 peer id 和 CDN 汇总的来源字节数，供 `source_matrix.csv/png` 聚合使用。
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

真实执行时 runner 会先创建 namespace/veth/bridge/tc，再用子进程同时托管 `swarm-tracker` 与 `swarm-origin`。随后它会先在 `abr-server` 内探测 Tracker `/healthz` 与 Origin `/manifest`，再从第一个 client namespace 里探测同一组 URL，确认 `10.88.0.1` 对客户端可达后才启动所有 `swarm-client-standalone`。因此 Tracker/Origin 作为长驻 server 不会阻塞后续客户端启动，也不会在服务尚未 ready 时提前启动 client。client 命令默认带 `--realtime`，真实使用 `stagger_s` 错峰启动；如需只构造非实时命令，可加 `--no-client-realtime`。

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

netns/tc 支持内置 24-client 异构网络 mix：

```bash
# Mix A: 12 fast + 12 slow, recommended with video_sizes
swarm-client-netns --clients 24 --client-network-mix mix-a --cdn-egress-mbit 100 --cdn-delay-ms 0 --cdn-loss-pct 0 --origin-m4s-root /home/zhr1502/project/fairness/data/video_sizes --out-dir /tmp/swarm_mix_a

# Mix B: fiber/home/weak-mobile, recommended with video_sizes
swarm-client-netns --clients 24 --client-network-mix mix-b --cdn-egress-mbit 100 --cdn-delay-ms 0 --cdn-loss-pct 0 --origin-m4s-root /home/zhr1502/project/fairness/data/video_sizes --out-dir /tmp/swarm_mix_b

# Mix C: normal + stragglers, recommended with pensieve
swarm-client-netns --clients 24 --client-network-mix mix-c --cdn-egress-mbit 150 --cdn-delay-ms 20 --cdn-loss-pct 0 --origin-m4s-root /home/zhr1502/project/fairness/pensieve/video_server --out-dir /tmp/swarm_mix_c

# Mix D: pure delay gradient, recommended with pensieve
swarm-client-netns --clients 24 --client-network-mix mix-d --cdn-egress-mbit 150 --cdn-delay-ms 20 --cdn-loss-pct 0 --origin-m4s-root /home/zhr1502/project/fairness/pensieve/video_server --out-dir /tmp/swarm_mix_d
```

内置 mix 会在 `--out-dir/client_network_profiles.csv` 写出每个 client 的 upload/delay/loss。也可以用显式 profile 覆盖：

```bash
swarm-client-netns --clients 24 --client-network-profiles 'fast:12x20mbit/10ms/0%,slow:12x3mbit/40ms/1%'
```

默认 profile 按档位连续分配到 client id；如需把不同档位打散到到达序列里，可加 shuffle，并用 seed 固定结果：

```bash
swarm-client-netns --clients 24 --client-network-mix mix-a --client-network-order shuffle --client-network-seed 7 --cdn-egress-mbit 100 --cdn-delay-ms 0 --cdn-loss-pct 0
```

真实 netns run 完成且所有 client 成功退出后，runner 会在顶层 `--out-dir` 合并所有 `client-*/events.csv`，生成组级 `events.csv`、`metrics.csv`、`summary.json`、`plots/` 和 `source_matrix.csv/png`。

netns/tc 也支持相同的 Origin ladder 参数。dry-run 会把 ladder/manifest/m4s-root 传给 `swarm-origin`；客户端不会收到本地 ladder 参数，而是运行时从 Origin `/manifest` 获取：

```bash
swarm-client-netns --dry-run --clients 4 --chunks 8 --bitrates-kbps 500,1000,2500 --cdn-egress-mbit 30
swarm-client-netns --dry-run --clients 4 --chunks 8 --origin-manifest ./video_manifest.json --cdn-egress-mbit 30
swarm-client-netns --dry-run --clients 4 --origin-m4s-root /home/zhr1502/project/fairness/data/video_sizes --cdn-egress-mbit 30
```

P3 自动化验收不修改系统网络，不创建 netns，不调用 `tc qdisc`。

## 当前不覆盖

- 不实现浏览器播放器。
- 不实现 UDP punching；`transport_mode=udp` 仍保持预留错误。
- 不接真实视频封装或真实 CDN 资源。
- 不验证 NAT、公网、多机 LAN 或 IPv6 场景。
