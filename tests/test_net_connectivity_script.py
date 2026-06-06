import importlib.util
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "net_connectivity_check.py"


def load_script():
    spec = importlib.util.spec_from_file_location("net_connectivity_check", SCRIPT)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_connectivity_script_uses_deterministic_payload() -> None:
    module = load_script()
    assert module.make_payload(1024, "a") == module.make_payload(1024, "a")
    assert module.make_payload(1024, "a") != module.make_payload(1024, "b")
    assert len(module.make_payload(7, "tiny")) == 7


def test_connectivity_script_default_advertise_host() -> None:
    module = load_script()
    assert module._default_advertise_host("127.0.0.1") == "127.0.0.1"
    assert module._default_advertise_host("0.0.0.0") == "<server-reachable-ip>"


def test_connectivity_script_parser_loads_serve_and_probe() -> None:
    module = load_script()
    serve = module.build_parser().parse_args(["serve", "--bind-host", "127.0.0.1", "--port", "12345"])
    probe = module.build_parser().parse_args(["probe", "--peer-host", "127.0.0.1", "--port", "12345"])
    assert serve.command == "serve"
    assert probe.command == "probe"
