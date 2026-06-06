# P2 真实传输运行说明

本文档说明当前 P2 实现的能力、测试方式和手动运行方式。P2 代码位于 `swarm_abr/net/`，覆盖 Tracker、TCP-Direct 可靠传输、上传服务、连接池、micro-chunk 协议、DDL timeout 和 CDN origin 兜底。

## 当前能力

- Tracker：HTTP JSON 服务，支持客户端注册、heartbeat、swarm 查询、chunk TTL 注册表和 chunk owner 查询。
- Candidate：默认支持 host IPv4/IPv6；P2 主线使用直连 TCP，UDP punching 仅保留空实现。
- TCP-Direct：用可靠有序 TCP 连接传输 micro-chunk，消息使用 4-byte 长度前缀分帧。
- UploadService：客户端侧上传服务，按 TTL 缓存提供 chunk 的 micro 切片。
- PeerConnectionPool：维护 peer 信息和可复用 TCP 长连接，记录 RTT/吞吐/失败统计。
- Origin：轻量 HTTP origin server，作为 CDN fallback 字节来源。
- DDL：TCP request 使用 deadline timeout；超时抛出 `DdlTimeout`，上层可转 CDN 补齐。

## 本地自动化测试

全量测试：

```bash
python -m pytest -q
```

只跑 P2 网络层测试：

```bash
python -m pytest tests/test_net_*.py -q
```

本机 P2 smoke：

```bash
swarm-p2-smoke
```

等价模块入口：

```bash
python -m swarm_abr.net.run_p2_smoke
```

smoke 会在 loopback 上启动一个 origin、一个 tracker、两个 UploadService。客户端 A 从 origin 取得 chunk 并注册到 tracker，客户端 B 通过 tracker 找到 A，再用 TCP-Direct 拉取一个 micro-chunk，并校验 P2P micro bytes 与 origin bytes 一致。

成功输出示例：

```json
{
  "ok": true,
  "tracker": "http://127.0.0.1:33845",
  "origin": "http://127.0.0.1:46309",
  "p2p_peer": "A",
  "micro_bytes": 2048,
  "assembled_p2p_bytes": 2048,
  "assembled_cdn_bytes": 6144,
  "origin_bytes": 8192
}
```

## 手动启动组件

启动 Tracker：

```bash
swarm-tracker --host 127.0.0.1 --port 9000 --ttl-s 30
```

启动 synthetic origin：

```bash
swarm-origin --host 127.0.0.1 --port 9100 --chunks 8 --qualities 3
```

默认 synthetic origin 会按包内码率阶梯 `300,750,1200,1850,2850,4300 kbps` 和 4s chunk 生成真实字节大小；例如最高档约 `2.15 MB/chunk`。可用自定义 ladder 或 manifest 替换：

```bash
swarm-origin --host 127.0.0.1 --port 9100 --chunks 8 --bitrates-kbps 500,1000,2500 --chunk-duration-s 4
swarm-origin --host 127.0.0.1 --port 9100 --chunks 8 --manifest ./video_manifest.json
```

检查 Tracker 健康：

```bash
curl http://127.0.0.1:9000/healthz
```

获取 origin chunk：

```bash
curl 'http://127.0.0.1:9100/chunk?chunk_id=0&quality_idx=0' --output /tmp/chunk-0-q0.bin
```

当前没有完整交互式 Python client CLI；端到端真实客户端属于 P3。P2 的可运行端到端入口是 `swarm-p2-smoke`，它覆盖 Tracker + UploadService + TCP-Direct + Origin 的最小闭环。

## Tracker HTTP API

注册客户端：

```http
POST /register
{
  "session_id": "demo",
  "client_id": "A",
  "token": "secret-a",
  "playhead_s": 12.0,
  "candidates": [
    {"type": "host", "ip": "127.0.0.1", "port": 10001, "family": "ipv4"}
  ]
}
```

heartbeat：

```http
POST /heartbeat
{
  "session_id": "demo",
  "client_id": "A",
  "token": "secret-a",
  "playhead_s": 16.0
}
```

注册 chunk：

```http
POST /chunks
{
  "session_id": "demo",
  "client_id": "A",
  "token": "secret-a",
  "chunk_id": 3,
  "quality_idx": 1
}
```

查询播放进度接近的 swarm peers：

```http
GET /swarm?session_id=demo&client_id=A&token=secret-a&limit=20
```

查询持有某个 chunk 的 peers：

```http
GET /chunk_peers?session_id=demo&client_id=B&token=secret-b&chunk_id=3&quality_idx=1
```

## netns/tc 与真实多机说明

P2 当前测试默认只使用 loopback socket，不需要 root 权限，也不修改共享网络状态。

当前 P3/P4 netns/tc runner 不再使用 `flock` 网络锁；需要 root 权限和 `ip/tc` 系统工具。先用 dry-run 检查命令计划：

```bash
swarm-client-netns --dry-run
```

真实执行时 runner 会并发托管 Tracker、Origin 和多个客户端，不会因为 server 长驻阻塞后续 client 启动。正常退出、`Ctrl+C` 或 `SIGTERM` 会自动清理 namespace/veth/bridge；如果被 `kill -9` 中断，可执行 out-dir 中的 `cleanup_netns.sh`，或用同一拓扑参数运行：

```bash
sudo swarm-client-netns --cleanup-only --clients 4 --out-dir /tmp/swarm_p3_netns
```

真实 LAN/IPv6 测试时：

- 每个客户端启动 `UploadService` 后，把 host IPv4 或公网 IPv6 candidate 注册到 Tracker。
- 同 LAN IPv4 需要 peer candidate 可从对端机器直接访问。
- IPv6 需要防火墙允许 TCP 入站端口。
- UDP NAT punching 尚未实现；`UdpPunchTransport` 当前会抛 `NotImplementedError`。

## 当前边界

- P2 已实现可靠 TCP micro-chunk 数据面和最小 Tracker/Origin 闭环。
- P2 未实现完整 Python 播放客户端主循环；调度 + 真实传输端到端集成属于 P3。
- P2 未实现 UDP punching 数据面。
- 自动化测试未创建 netns/tc 拓扑；这类实验需要系统权限。
