# P4 真实测试床与评估说明

P4 当前实现评估与报告生成层，能够消费 `swarm-client-compare` 或 netns/真实测试床生成的 CDN-only 与 Swarm-P2P 输出，并生成统一评估摘要。

## 入口

从已有 compare 输出生成报告：

```bash
swarm-p4-eval --compare-dir /tmp/swarm_p3_compare --out-dir /tmp/swarm_p4_eval --scenario-name loopback --network loopback --clients 4 --chunks 8
```

先跑 loopback CDN-only 与 Swarm-P2P，再生成报告：

```bash
swarm-p4-eval --run-loopback --clients 4 --chunks 8 --out-dir /tmp/swarm_p4_eval
```

输出文件：

- `evaluation_summary.csv`
- `swarm_abr_eval.md`
- `evaluation_inputs.json`

## 指标

报告会对比：

- CDN-only 与 Swarm-P2P 的 `offload_ratio`
- 总 QoE 与 `qoe_ratio`
- CDN/server 字节下降比例 `server_byte_reduction`
- Swarm-P2P 的 DDL fallback rate 与 P2P success rate

## 与真实测试床的关系

真实多机或 netns/tc 环境只要输出以下目录结构，就能直接复用 P4 报告：

```text
compare_dir/
  cdn_only/summary.json
  swarm_p2p/summary.json
```

P4 报告层不负责 NAT 穿透，不负责浏览器播放，也不强制真实网络执行。真实网络部署仍需先启动 Tracker、Origin 和多个 `swarm-client-standalone`。

netns/tc runner 的带宽参数分为两类：

- `--client-upload-mbit`：挂在每个 client namespace 内的 veth peer egress，限制客户端上行/P2P 上传。
- `--cdn-egress-mbit`：挂在 server namespace 内的 veth peer egress，限制 Origin/CDN 出口。

家用网络假设通常是下行大于上行，因此可用较小的 client upload 和较大的 CDN egress 观察 P2P 在上行不稳定时的 DDL fallback 与 CDN 回退：

```bash
swarm-client-netns --dry-run --clients 8 --chunks 20 --client-upload-mbit 3 --client-delay-ms 30 --client-loss-pct 2.0 --cdn-egress-mbit 80 --out-dir /tmp/swarm_p4_netns_unstable_upload
```

默认 ladder 已按 `300,750,1200,1850,2850,4300 kbps` 生成真实 chunk bytes；如需使用真实视频 manifest：

```bash
swarm-client-netns --dry-run --clients 8 --chunks 20 --origin-manifest ./video_manifest.json --cdn-egress-mbit 80
```

## 测试命令

```bash
python -m pytest tests/test_eval_report.py tests/test_client_netns.py -q
```

全量：

```bash
python -m pytest -q
```
