# Swarm-ABR

Deadline-aware P2P assisted adaptive bitrate research prototype.

本项目实现了一个面向 P2P 辅助视频分发的 ABR 实验系统：在传统 CDN 下载之外，客户端可以从相邻 peer 拉取 micro-chunk，并用 deadline-aware 的 Swarm-BOLA 与 peer MAB 估计决定何时走 CDN、何时走 P2P、何时回退。当前代码覆盖纯仿真、loopback 真实 socket、netns/tc 测试床、播放器式 Python client，以及评估报告生成。

## 当前能力

- `swarm_abr` 是独立 Python 包，不运行期依赖 `fairness/abr_fairness`。
- ABR 策略使用 BOLA 风格效用 `log(S / S_min)`，支持 CDN/P2P 双源选择和 buffer 满后 sleep。
- P2P 数据面使用 TCP micro-chunk，客户端维护长生命周期 peer connection pool。
- Tracker 主动清理过期 client 和 chunk TTL；客户端通过 `/swarm` 发现 peer，再对 pool 成员发 `have` 查询。
- Origin 支持 synthetic ladder、manifest，以及 `videoN/1.m4s` 风格真实分片目录。
- Python client 可像播放器一样只读取 YAML 配置，从 Tracker/Origin 获取身份、TTL、manifest、chunk 数和 ladder。
- netns/tc runner 支持 CDN 出口限速、client 上传限速、delay/loss、CDN-only/P2P/naive P2P 三臂实验。

## 安装

推荐在仓库根目录创建虚拟环境后 editable 安装：

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
```

Nix 用户也可以先进入 flake 环境，再执行同样的 editable 安装。

```bash
nix develop
python -m pip install -e '.[dev]'
```

## 快速运行

纯仿真 offload study：

```bash
swarm-offload-study --clients 4 --chunks 8 --w-values 0,3,6 --out-dir results/offload_study
```

本机 loopback 多客户端真实 socket 运行：

```bash
swarm-client-loopback --clients 4 --chunks 8 --stagger-s 4 --out-dir results/loopback
```

CDN-only 对照：

```bash
swarm-client-loopback --clients 4 --chunks 8 --disable-p2p --out-dir results/loopback_cdn_only
```

CDN-only / Swarm-P2P 对比：

```bash
swarm-client-compare --clients 4 --chunks 8 --out-dir results/compare
```

输出通常包含：

- `events.csv`：chunk 级事件。
- `metrics.csv`：client 级聚合指标。
- `summary.json`：QoE、offload、rebuffer、DDL fallback 等 summary。
- `plots/`：bitrate、buffer、QoE、offload 时序图。

## 服务端与播放器式客户端

同步启动 Tracker 和 Origin：

```bash
swarm-services --host 127.0.0.1 --tracker-port 9000 --origin-port 9100 --ttl-s 30 --chunks 8
```

使用真实 `.m4s` 分片目录作为 Origin：

```bash
swarm-services \
  --host 127.0.0.1 \
  --tracker-port 9000 \
  --origin-port 9100 \
  --ttl-s 30 \
  --m4s-root /home/zhr1502/project/fairness/pensieve/video_server
```

`.m4s` 目录支持类似 `Manifest.mpd` 或 `manifest.json` 加 `videoN/1.m4s`、`videoN/2.m4s` 的结构。若指定 `--m4s-root` 但不指定 `--chunks`，Origin 会暴露各质量目录共同可用的全部 numeric `.m4s` 分片。

播放器式 client 只需要一个 YAML 配置文件：

```yaml
tracker_url: http://127.0.0.1:9000
origin_url: http://127.0.0.1:9100
out_dir: results/player_0
session_id: movie-a
p2p_enabled: true
upload_host: 0.0.0.0
realtime: true
log_level: info
abr:
  w_incentive: 3.0
  base_deadline_s: 0.8
  micro_chunks: 4
  swarm_size: 12
  pool_size: 8
```

运行：

```bash
swarm-player --config config/player.yaml
```

`client_id`、`token`、`ttl`、`chunks`、`bitrates` 和 `chunk_duration` 都会从 Tracker/Origin 获取。`upload_host` 是本地 bind 地址，注册给 Tracker 的可达 candidate 地址由客户端自动推导。

## netns/tc 实验

先 dry-run 检查命令计划：

```bash
swarm-client-netns --dry-run --clients 4 --chunks 8 --out-dir results/netns_plan
```

真实运行需要 root 权限和系统 `ip/tc` 工具：

```bash
sudo swarm-client-netns \
  --clients 24 \
  --chunks 60 \
  --stagger-s 2.5 \
  --client-upload-mbit 10 \
  --client-delay-ms 15 \
  --client-loss-pct 0.5 \
  --cdn-egress-mbit 50 \
  --cdn-delay-ms 25 \
  --cdn-loss-pct 0 \
  --out-dir results/netns_home_p2p
```

CDN-only：

```bash
sudo swarm-client-netns \
  --clients 24 \
  --chunks 60 \
  --stagger-s 2.5 \
  --disable-p2p \
  --client-upload-mbit 10 \
  --cdn-egress-mbit 50 \
  --out-dir results/netns_home_cdn
```

naive P2P 可通过关闭 eta 惩罚实现：

```bash
sudo swarm-client-netns \
  --clients 24 \
  --chunks 60 \
  --stagger-s 2.5 \
  --beta 0 \
  --eta-penalty 0 \
  --out-dir results/netns_naive_p2p
```

带宽方向：

- `--client-upload-mbit` 限制 client namespace 的 egress，即 peer 上传/P2P 服务能力。
- `--cdn-egress-mbit` 限制 server namespace 的 egress，即 Origin/CDN 出口。
- delay/loss 参数同样作用在对应 namespace 的 egress 方向。

正常退出、异常退出、`Ctrl+C` 或 `SIGTERM` 时 runner 会自动清理 namespace/veth/bridge。若进程被 `kill -9`，可执行输出目录里的 `cleanup_netns.sh`，或使用：

```bash
sudo swarm-client-netns --cleanup-only --clients 24 --out-dir results/netns_home_p2p
```

## 批量评估

固定 arrival/network condition 的批量 netns 评估入口：

```bash
python scripts/run_netns_arrival_eval.py \
  --out-dir results/arrival_eval \
  --clients 24 \
  --chunks 60 \
  --stagger-s 2.5 \
  --arrival-process stagger \
  --condition home \
  --mode all \
  --origin-m4s-root /home/zhr1502/project/fairness/data/video_sizes \
  --w-incentive 1.0
```

P4 报告层可以消费 compare/netns 输出：

```bash
swarm-p4-eval --compare-dir results/compare --out-dir results/eval --scenario-name loopback --network loopback --clients 4 --chunks 8
```

## 连通性检查

两台机器之间可以直接用 net 模块做 TCP micro-chunk 连通性检查。

服务端机器：

```bash
python scripts/net_connectivity_check.py serve --bind-host 0.0.0.0 --advertise-host <server-ip> --port 12000
```

客户端机器：

```bash
python scripts/net_connectivity_check.py probe --peer-host <server-ip> --port 12000
```

真实多机场景需要对方机器防火墙允许 peer 上传服务端口入站；UDP punching 当前仍是预留接口，未实现。

## 测试

全量测试：

```bash
python -m pytest -q
```

常用分组：

```bash
python -m pytest tests/test_swarm_bola.py tests/test_mab.py tests/test_metrics.py -q
python -m pytest tests/test_net_*.py -q
python -m pytest tests/test_client_runtime.py tests/test_client_netns.py -q
python -m pytest tests/test_eval_report.py -q
```

netns 相关单元测试只验证命令构造、权限检测和清理逻辑，不会在普通 pytest 中真实修改系统网络。

## 核心目录

```text
swarm_abr/
  model.py                 # 调度状态、决策、chunk/micro-chunk 结果模型
  config.py                # SwarmAbrConfig 与 CLI/YAML 注入
  policy/swarm_bola.py     # Swarm-BOLA 决策公式
  peers/mab.py             # UCB peer selector 与 CDN 带宽估计
  sim/                     # 纯仿真 workload 与 simulator
  net/                     # Tracker、Origin、TCP transport、UploadService、connection pool
  client/                  # loopback/netns/player/standalone client
  eval/                    # P4 评估报告
  metrics.py               # event schema 汇总与输出
  plotting.py              # 时序图
docs/
  swarm_abr_api_and_tests.md
  p2_runtime.md
  p3_client_runtime.md
  p4_evaluation.md
scripts/
  run_netns_arrival_eval.py
  net_connectivity_check.py
tests/
```

## 进一步文档

- `docs/swarm_abr_api_and_tests.md`：主要类、接口、核心数据流和测试覆盖。
- `docs/p2_runtime.md`：Tracker/Origin/TCP/micro-fetch 运行说明。
- `docs/p3_client_runtime.md`：Python client、播放器入口、netns/tc runner。
- `docs/p4_evaluation.md`：评估报告输入输出与指标解释。

## 当前边界

- 当前不是浏览器播放器；`swarm-player` 是播放器式 Python client。
- 真实视频封装播放、MSE/浏览器接入仍在后续阶段。
- UDP punching 尚未实现，`transport_mode=udp` 仍为预留错误。
- 自动化测试默认不创建真实 netns/tc；真实网络实验需要 root 权限和宿主网络环境配合。
