from __future__ import annotations

import json
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from swarm_abr.net.models import Candidate, PeerInfo


def register_client(
    tracker_url: str,
    session_id: str,
    client_id: str,
    token: str,
    playhead_s: float,
    candidates: list[dict] | tuple[Candidate, ...],
) -> PeerInfo:
    payload = {
        "session_id": session_id,
        "client_id": client_id,
        "token": token,
        "playhead_s": playhead_s,
        "candidates": [
            candidate.to_dict() if isinstance(candidate, Candidate) else candidate
            for candidate in candidates
        ],
    }
    response = _post_json(f"{tracker_url}/register", payload)
    return PeerInfo.from_mapping(response["self"])


def heartbeat(
    tracker_url: str,
    session_id: str,
    client_id: str,
    token: str,
    playhead_s: float,
) -> None:
    _post_json(
        f"{tracker_url}/heartbeat",
        {
            "session_id": session_id,
            "client_id": client_id,
            "token": token,
            "playhead_s": playhead_s,
        },
    )


def register_chunk(
    tracker_url: str,
    session_id: str,
    client_id: str,
    token: str,
    chunk_id: int,
    quality_idx: int,
) -> None:
    _post_json(
        f"{tracker_url}/chunks",
        {
            "session_id": session_id,
            "client_id": client_id,
            "token": token,
            "chunk_id": chunk_id,
            "quality_idx": quality_idx,
        },
    )


def get_swarm(
    tracker_url: str,
    session_id: str,
    client_id: str,
    token: str,
    limit: int = 20,
) -> list[PeerInfo]:
    query = urlencode(
        {
            "session_id": session_id,
            "client_id": client_id,
            "token": token,
            "limit": limit,
        }
    )
    response = _get_json(f"{tracker_url}/swarm?{query}")
    return [PeerInfo.from_mapping(peer) for peer in response.get("peers", [])]


def get_chunk_peers(
    tracker_url: str,
    session_id: str,
    client_id: str,
    token: str,
    chunk_id: int,
    quality_idx: int,
    limit: int = 20,
) -> list[PeerInfo]:
    query = urlencode(
        {
            "session_id": session_id,
            "client_id": client_id,
            "token": token,
            "chunk_id": chunk_id,
            "quality_idx": quality_idx,
            "limit": limit,
        }
    )
    response = _get_json(f"{tracker_url}/chunk_peers?{query}")
    return [PeerInfo.from_mapping(peer) for peer in response.get("peers", [])]


def _post_json(url: str, payload: dict) -> dict:
    body = json.dumps(payload).encode("utf-8")
    request = Request(url, data=body, headers={"content-type": "application/json"}, method="POST")
    with urlopen(request, timeout=5.0) as response:
        return json.loads(response.read().decode("utf-8"))


def _get_json(url: str) -> dict:
    with urlopen(url, timeout=5.0) as response:
        return json.loads(response.read().decode("utf-8"))
