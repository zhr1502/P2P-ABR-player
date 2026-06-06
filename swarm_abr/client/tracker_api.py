from __future__ import annotations

import json
from dataclasses import dataclass
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from swarm_abr.net.models import Candidate, PeerInfo


@dataclass
class TrackerApiError(RuntimeError):
    status: int
    message: str

    def __str__(self) -> str:
        return f"tracker API returned {self.status}: {self.message}"


def join_session(
    tracker_url: str,
    session_id: str | None = None,
    client_id_prefix: str = "client",
) -> dict[str, str]:
    payload: dict[str, str] = {"client_id_prefix": client_id_prefix}
    if session_id:
        payload["session_id"] = session_id
    response = _post_json(f"{tracker_url}/join", payload)
    identity = response["identity"]
    return {
        "session_id": str(identity["session_id"]),
        "client_id": str(identity["client_id"]),
        "token": str(identity["token"]),
    }


def get_tracker_config(tracker_url: str) -> dict[str, float]:
    response = _get_json(f"{tracker_url}/config")
    return {
        "ttl_s": float(response["ttl_s"]),
        "client_timeout_s": float(response["client_timeout_s"]),
    }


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
    try:
        with urlopen(request, timeout=5.0) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        raise _tracker_error(exc) from exc


def _get_json(url: str) -> dict:
    try:
        with urlopen(url, timeout=5.0) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        raise _tracker_error(exc) from exc


def _tracker_error(exc: HTTPError) -> TrackerApiError:
    message = exc.reason
    try:
        body = json.loads(exc.read().decode("utf-8") or "{}")
        message = str(body.get("error", message))
    except Exception:
        pass
    return TrackerApiError(status=exc.code, message=str(message))
