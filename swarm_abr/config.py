from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any, Mapping

from swarm_abr.constants import BUFFER_CAP_S, CHUNK_DURATION_S, REBUF_PENALTY, SMOOTH_PENALTY


@dataclass(frozen=True)
class SwarmAbrConfig:
    gamma: float = REBUF_PENALTY
    smooth_penalty: float = SMOOTH_PENALTY
    q_max_s: float = BUFFER_CAP_S
    p_chunk_s: float = CHUNK_DURATION_S
    w_incentive: float = 3.0
    beta: float = 1.0
    eta_penalty: float = 3.0
    base_deadline_s: float = 0.8
    micro_chunks: int = 4
    ttl_s: float = 30.0
    swarm_size: int = 12
    pool_size: int = 8
    pool_refresh_interval_chunks: int = 1
    transport_mode: str = "tcp"
    sleep_interval_s: float = 0.5
    mab_exploration: float = 0.8
    mab_initial_rate_mbps: float = 1.0
    mab_failure_penalty: float = 1.0
    cdn_estimator_window: int = 5
    cdn_probe_interval_chunks: int = 5
    p2p_enabled: bool = True
    cdn_enabled: bool = True

    def __post_init__(self) -> None:
        if self.q_max_s <= 1:
            raise ValueError("q_max_s must be greater than 1")
        if self.p_chunk_s <= 0:
            raise ValueError("p_chunk_s must be positive")
        if self.micro_chunks <= 0:
            raise ValueError("micro_chunks must be positive")
        if self.ttl_s <= 0:
            raise ValueError("ttl_s must be positive")
        if self.pool_size <= 0:
            raise ValueError("pool_size must be positive")
        if self.pool_refresh_interval_chunks <= 0:
            raise ValueError("pool_refresh_interval_chunks must be positive")
        if self.cdn_estimator_window <= 0:
            raise ValueError("cdn_estimator_window must be positive")
        if self.cdn_probe_interval_chunks <= 0:
            raise ValueError("cdn_probe_interval_chunks must be positive")
        if self.transport_mode not in {"tcp", "udp"}:
            raise ValueError("transport_mode must be 'tcp' or 'udp'")
        if not self.p2p_enabled and not self.cdn_enabled:
            raise ValueError("at least one source must be enabled")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> SwarmAbrConfig:
        known = {field.name for field in fields(cls)}
        unknown = sorted(set(values) - known)
        if unknown:
            raise ValueError(f"unknown SwarmAbrConfig fields: {', '.join(unknown)}")
        return cls(**dict(values))

    @classmethod
    def from_yaml(cls, path: str | Path) -> SwarmAbrConfig:
        import yaml

        with Path(path).open() as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, Mapping):
            raise ValueError("YAML config must contain a mapping")
        return cls.from_mapping(loaded)


def add_config_args(parser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    parser.add_argument("--config", type=Path, help="Optional YAML config file.")
    parser.add_argument("--gamma", type=float)
    parser.add_argument("--smooth-penalty", type=float)
    parser.add_argument("--q-max-s", type=float)
    parser.add_argument("--p-chunk-s", type=float)
    parser.add_argument("--w-incentive", type=float)
    parser.add_argument("--beta", type=float)
    parser.add_argument("--eta-penalty", type=float)
    parser.add_argument("--base-deadline-s", type=float)
    parser.add_argument("--micro-chunks", type=int)
    parser.add_argument("--ttl-s", type=float)
    parser.add_argument("--swarm-size", type=int)
    parser.add_argument("--pool-size", type=int)
    parser.add_argument("--pool-refresh-interval-chunks", type=int)
    parser.add_argument("--transport-mode", choices=["tcp", "udp"])
    parser.add_argument("--sleep-interval-s", type=float)
    parser.add_argument("--mab-exploration", type=float)
    parser.add_argument("--mab-initial-rate-mbps", type=float)
    parser.add_argument("--mab-failure-penalty", type=float)
    parser.add_argument("--cdn-estimator-window", type=int)
    parser.add_argument("--cdn-probe-interval-chunks", type=int)
    parser.add_argument("--disable-p2p", action="store_true")
    parser.add_argument("--disable-cdn", action="store_true")
    return parser


def config_from_args(args: argparse.Namespace) -> SwarmAbrConfig:
    base = SwarmAbrConfig.from_yaml(args.config) if getattr(args, "config", None) else SwarmAbrConfig()
    values = base.to_dict()
    for key in list(values):
        arg_name = key
        if hasattr(args, arg_name) and getattr(args, arg_name) is not None:
            values[key] = getattr(args, arg_name)
    if getattr(args, "disable_p2p", False):
        values["p2p_enabled"] = False
    if getattr(args, "disable_cdn", False):
        values["cdn_enabled"] = False
    return SwarmAbrConfig.from_mapping(values)
