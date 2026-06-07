# P2 真实传输运行说明

本文档说明当前 P2 实现的能力、测试方式和手动运行方式。P2 代码位于 `swarm_abr/net/`，覆盖 Tracker、TCP-Direct 可靠传输、上传服务、micro-chunk 协议、DDL timeout 和 CDN origin 兜底。

## 当前能力

- Tracker：HTTP JSON 服务，支持客户端注册、heartbeat、playhead swarm 查询、chunk TTL 注册表和 chunk owner 查询。当前真实客户端下载主链路使用 `/swarm` 发现近邻 peer，再通过 peer 侧 `have` 查询确认 chunk 可用性；Tracker 的 chunk owner 查询作为兼容 API 保留。运行入口会启动后台 expirer，按 `ttl_s` 清理过期 chunk，并按 `client_timeout_s` 主动清理没有 heartbeat 的客户端及其 chunk 记录。
- Candidate：默认支持 host IPv4/IPv6；P2 主线使用直连 TCP，UDP punching 仅保留空实现。
- TCP-Direct：用可靠有序 TCP 连接传输 micro-chunk，消息使用 4-byte 长度前缀分帧。
- UploadService：客户端侧上传服务，按 TTL 缓存提供 `have` 查询和 chunk 的 micro 切片。
- PeerConnectionPool：客户端侧长生命周期连接池，对 `/swarm` 近邻 peer 保持温连接，按 chunk-step 发 `have` 查询，并复用 socket 取 micro-chunk。
- Micro-fetch：对当前 chunk 的候选 peer 并发发起 TCP request；失败或 deadline 超时的 micro range 从 Origin 补齐。传入长连接 pool 时不会关闭连接，未传入时仍使用临时连接保持旧接口行为。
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

## 手动启动组件

启动 Tracker：

```bash
swarm-tracker --host 127.0.0.1 --port 9000 --ttl-s 30
```

Tracker/Origin 会把人类可读事件日志直接打印到 stdout，格式类似 `12:34:56 [INFO] tracker_start | port=9000`；终端下只会高亮 level 标签。如需更细的 HTTP/chunk 事件，可加 `--log-level debug`；如需落盘，可用 shell 重定向。

`swarm-tracker` 默认每 1 秒主动执行一次过期清理。可用 `--client-timeout-s` 调整没有 heartbeat 的客户端多久后下线，用 `--expire-interval-s` 调整后台清理频率：

```bash
swarm-tracker --host 127.0.0.1 --port 9000 --ttl-s 30 --client-timeout-s 15 --expire-interval-s 0.5
```

启动 synthetic origin：

```bash
swarm-origin --host 127.0.0.1 --port 9100 --chunks 8 --qualities 3
```

默认 synthetic origin 会按包内码率阶梯 `300,750,1200,1850,2850,4300 kbps` 和 4s chunk 生成真实字节大小；例如最高档约 `2.15 MB/chunk`。可用自定义 ladder、manifest 或真实 `.m4s` 分片目录替换：

```bash
swarm-origin --host 127.0.0.1 --port 9100 --chunks 8 --bitrates-kbps 500,1000,2500 --chunk-duration-s 4
swarm-origin --host 127.0.0.1 --port 9100 --chunks 8 --manifest ./video_manifest.json
swarm-origin --host 127.0.0.1 --port 9100 --m4s-root /home/zhr1502/project/fairness/pensieve/video_server
swarm-origin --host 127.0.0.1 --port 9100 --m4s-root /home/zhr1502/project/fairness/data/video_sizes
```

`.m4s` 目录需形如 `Manifest.mpd` 或 `manifest.json` 加 `videoN/1.m4s`、`videoN/2.m4s`。Origin 启动时会一次性扫描分片路径和大小，后续 `/sizes` 查询直接读取内存中的 size 表，不重复 `stat()`。使用 `--m4s-root` 且不指定 `--chunks` 时，Origin 会暴露各质量目录中共同可用的全部 numeric `.m4s` 分片；显式指定 `--chunks N` 时才裁剪到 N 个。

也可以用一个脚本同步启动和关闭 Tracker + Origin；Ctrl+C 会依次 shutdown 两个服务：

```bash
swarm-services --host 127.0.0.1 --tracker-port 9000 --origin-port 9100 --ttl-s 30 --chunks 8
swarm-services --host 127.0.0.1 --tracker-port 9000 --origin-port 9100 --ttl-s 30 --client-timeout-s 15 --expire-interval-s 0.5 --chunks 8 --log-level debug
```

检查 Tracker 健康：

```bash
curl http://127.0.0.1:9000/healthz
```

读取 Tracker 下发给客户端的运行配置：

```bash
curl http://127.0.0.1:9000/config
```

获取 origin chunk：

```bash
curl 'http://127.0.0.1:9100/chunk?chunk_id=0&quality_idx=0' --output /tmp/chunk-0-q0.bin
```

P2 的 Tracker + UploadService + TCP-Direct + Origin 最小闭环由自动化测试覆盖。端到端 Python 客户端入口在 P3，可连接上面的 `swarm-services`。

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

查询播放进度接近的 swarm peers。该接口保留为候选发现预留能力，当前 Python client 主链路不调用它：

```http
GET /swarm?session_id=demo&client_id=A&token=secret-a&limit=20
```

查询持有某个 chunk 的 peers。当前 Python client 通过该接口获得带 host candidates 的 `PeerInfo`，再直接发起 P2P micro-chunk 请求：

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
