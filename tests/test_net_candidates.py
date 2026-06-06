from swarm_abr.config import SwarmAbrConfig
from swarm_abr.net.candidates import candidate_from_ip
from swarm_abr.net.models import Candidate
from swarm_abr.net.transport import TcpDirectTransport, UdpPunchTransport, create_transport


def test_candidate_from_ip_accepts_loopback_only_when_enabled() -> None:
    assert candidate_from_ip("127.0.0.1", 12345, include_loopback=False) is None
    assert candidate_from_ip("127.0.0.1", 12345, include_loopback=True) == Candidate(
        ip="127.0.0.1",
        port=12345,
        family="ipv4",
        type="host",
    )


def test_candidate_from_ip_accepts_private_ipv4_host() -> None:
    assert candidate_from_ip("192.168.1.20", 12345) == Candidate(
        ip="192.168.1.20",
        port=12345,
        family="ipv4",
        type="host",
    )


def test_candidate_from_ip_rejects_srflx_and_unspecified_style_addresses() -> None:
    assert candidate_from_ip("0.0.0.0", 12345, include_loopback=True) is None
    assert candidate_from_ip("224.0.0.1", 12345, include_loopback=True) is None


def test_udp_punch_transport_is_reserved() -> None:
    transport = UdpPunchTransport()
    try:
        transport.connect(None)  # type: ignore[arg-type]
    except NotImplementedError as exc:
        assert "reserved" in str(exc)
    else:
        raise AssertionError("UdpPunchTransport.connect should be reserved")


def test_transport_factory_switches_tcp_and_udp_reserved_modes() -> None:
    assert isinstance(create_transport(SwarmAbrConfig(transport_mode="tcp")), TcpDirectTransport)
    assert isinstance(create_transport(SwarmAbrConfig(transport_mode="udp")), UdpPunchTransport)
