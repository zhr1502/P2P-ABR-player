from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import pandas as pd
import yaml

from swarm_abr.client.client import ClientConfig, ClientRunResult, SwarmClient
from swarm_abr.client.tracker_api import join_session
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.metrics import write_outputs


@dataclass(frozen=True)
class PlayerClientConfig:
    tracker_url: str
    origin_url: str
    out_dir: Path = Path("results/player")
    session_id: str | None = None
    client_id_prefix: str = "client"
    chunks: int | None = None
    start_delay_s: float = 0.0
    upload_host: str = "127.0.0.1"
    upload_port: int = 0
    realtime: bool = True
    stop_upload_on_finish: bool = True
    log_level: str = "info"

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> PlayerClientConfig:
        unknown = sorted(set(values) - _PLAYER_FIELDS - {"abr", "p2p_enabled"})
        if unknown:
            raise ValueError(f"unknown player config fields: {', '.join(unknown)}")
        if "tracker_url" not in values or "origin_url" not in values:
            raise ValueError("player config requires tracker_url and origin_url")
        chunks_value = values.get("chunks")
        chunks = None if chunks_value in (None, "all", "manifest") else int(chunks_value)
        return cls(
            tracker_url=str(values["tracker_url"]),
            origin_url=str(values["origin_url"]),
            out_dir=Path(values.get("out_dir", "results/player")),
            session_id=_optional_str(values.get("session_id")),
            client_id_prefix=str(values.get("client_id_prefix", "client")),
            chunks=chunks,
            start_delay_s=float(values.get("start_delay_s", 0.0)),
            upload_host=str(values.get("upload_host", "127.0.0.1")),
            upload_port=int(values.get("upload_port", 0)),
            realtime=bool(values.get("realtime", True)),
            stop_upload_on_finish=bool(values.get("stop_upload_on_finish", True)),
            log_level=str(values.get("log_level", "info")),
        )


@dataclass(frozen=True)
class PlayerConfig:
    client: PlayerClientConfig
    abr: SwarmAbrConfig

    @classmethod
    def from_yaml(cls, path: str | Path) -> PlayerConfig:
        loaded = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        if not isinstance(loaded, Mapping):
            raise ValueError("player config YAML must contain a mapping")
        client = PlayerClientConfig.from_mapping(loaded)
        abr_values = dict(loaded.get("abr", {}) or {})
        if "p2p_enabled" in loaded:
            abr_values["p2p_enabled"] = bool(loaded["p2p_enabled"])
        return cls(client=client, abr=SwarmAbrConfig.from_mapping(abr_values))


def run_player(config: PlayerConfig) -> ClientRunResult:
    identity = join_session(
        config.client.tracker_url,
        session_id=config.client.session_id,
        client_id_prefix=config.client.client_id_prefix,
    )
    client = SwarmClient(
        ClientConfig(
            session_id=identity["session_id"],
            client_id=identity["client_id"],
            token=identity["token"],
            tracker_url=config.client.tracker_url,
            origin_url=config.client.origin_url,
            chunks=config.client.chunks,
            start_delay_s=config.client.start_delay_s,
            p2p_enabled=config.abr.p2p_enabled,
            upload_host=config.client.upload_host,
            upload_port=config.client.upload_port,
            realtime=config.client.realtime,
            stop_upload_on_finish=config.client.stop_upload_on_finish,
            log_level=config.client.log_level,
        ),
        config.abr,
    )
    events = client.run()
    metrics, summary = write_outputs(events, config.client.out_dir)
    return ClientRunResult(events=events, metrics=metrics, summary=summary, out_dir=config.client.out_dir)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a player-like Swarm-ABR client from one YAML config.")
    parser.add_argument("--config", type=Path, required=True, help="YAML file with tracker_url, origin_url, and optional ABR/P2P settings")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    result = run_player(PlayerConfig.from_yaml(args.config))
    client_label = result.events["client_label"].iloc[0] if not result.events.empty else "none"
    print(
        pd.DataFrame(
            [
                {
                    "client_id": client_label,
                    "chunks": len(result.events),
                    "offload_ratio": result.summary.get("offload_ratio", 0.0),
                    "qoe": result.summary.get("qoe", 0.0),
                    "total_rebuffer_s": result.summary.get("total_rebuffer_s", 0.0),
                    "out_dir": str(result.out_dir),
                }
            ]
        ).to_string(index=False)
    )
    return 0


def _optional_str(value: object) -> str | None:
    if value in (None, ""):
        return None
    return str(value)


_PLAYER_FIELDS = {
    "tracker_url",
    "origin_url",
    "out_dir",
    "session_id",
    "client_id_prefix",
    "chunks",
    "start_delay_s",
    "upload_host",
    "upload_port",
    "realtime",
    "stop_upload_on_finish",
    "log_level",
}


if __name__ == "__main__":
    raise SystemExit(main())
