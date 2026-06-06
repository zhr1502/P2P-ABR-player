from __future__ import annotations

import ipaddress
import socket
from typing import Iterable
from urllib.parse import urlparse

from swarm_abr.net.models import Candidate


RFC1918_NETWORKS = tuple(
    ipaddress.ip_network(network)
    for network in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
)


def collect_host_candidates(port: int, include_loopback: bool = False) -> tuple[Candidate, ...]:
    candidates: list[Candidate] = []
    for info in socket.getaddrinfo(socket.gethostname(), port, type=socket.SOCK_STREAM):
        family, _, _, _, sockaddr = info
        ip = sockaddr[0]
        candidate = candidate_from_ip(ip, port, include_loopback=include_loopback)
        if candidate is not None:
            candidates.append(candidate)

    for ip in _local_probe_addresses():
        candidate = candidate_from_ip(ip, port, include_loopback=include_loopback)
        if candidate is not None:
            candidates.append(candidate)

    return _dedupe(candidates)


def upload_candidate_for_url(
    remote_url: str,
    port: int,
    bind_host: str = "0.0.0.0",
) -> Candidate:
    """Choose the local address peers should dial for a socket bound on bind_host."""
    discovered_ip = _route_local_ip(remote_url, bind_host)
    if discovered_ip is not None:
        candidate = candidate_from_ip(discovered_ip, port, include_loopback=True)
        if candidate is not None:
            return candidate

    bind_candidate = candidate_from_ip(bind_host, port, include_loopback=True)
    if bind_candidate is not None:
        return bind_candidate

    candidates = collect_host_candidates(port, include_loopback=True)
    if candidates:
        return candidates[0]
    raise ValueError("could not infer a directly reachable upload candidate address")


def candidate_from_ip(ip: str, port: int, include_loopback: bool = False) -> Candidate | None:
    try:
        address = ipaddress.ip_address(ip)
    except ValueError:
        return None
    if address.is_unspecified or address.is_multicast or address.is_link_local:
        return None
    if address.is_loopback and not include_loopback:
        return None
    if address.version == 4:
        family = "ipv4"
        if not (address.is_private or include_loopback):
            return None
    elif address.version == 6:
        family = "ipv6"
        if not (address.is_global or include_loopback):
            return None
    else:
        return None
    try:
        return Candidate(ip=str(address), port=port, family=family, type="host")
    except ValueError:
        return None


def _local_probe_addresses() -> Iterable[str]:
    results = set()
    for target in ("8.8.8.8", "2001:4860:4860::8888"):
        family = socket.AF_INET6 if ":" in target else socket.AF_INET
        sock = socket.socket(family, socket.SOCK_DGRAM)
        try:
            sock.connect((target, 80))
            results.add(sock.getsockname()[0])
        except OSError:
            pass
        finally:
            sock.close()
    return results


def _dedupe(candidates: Iterable[Candidate]) -> tuple[Candidate, ...]:
    result = []
    seen = set()
    for candidate in candidates:
        key = (candidate.ip, candidate.port, candidate.family)
        if key in seen:
            continue
        seen.add(key)
        result.append(candidate)
    return tuple(result)


def _route_local_ip(remote_url: str, bind_host: str) -> str | None:
    parsed = urlparse(remote_url)
    remote_host = parsed.hostname
    if not remote_host:
        return None
    remote_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    bind_address = _parse_ip(bind_host)
    for info in socket.getaddrinfo(remote_host, remote_port, type=socket.SOCK_DGRAM):
        family, _, _, _, sockaddr = info
        if bind_address is not None and _address_family(bind_address) != family:
            continue
        sock = socket.socket(family, socket.SOCK_DGRAM)
        try:
            if bind_address is not None:
                sock.bind((str(bind_address), 0))
            sock.connect(sockaddr)
            return str(ipaddress.ip_address(sock.getsockname()[0]))
        except OSError:
            continue
        finally:
            sock.close()
    return None


def _parse_ip(value: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(value)
    except ValueError:
        return None


def _address_family(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> socket.AddressFamily:
    return socket.AF_INET6 if address.version == 6 else socket.AF_INET
