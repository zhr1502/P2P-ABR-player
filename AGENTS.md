# Repository Guidelines

## Project Structure & Module Organization

`swarm_abr/` contains the Python package. Core ABR models live in `model.py`, configuration in `config.py`, BOLA policy code in `policy/`, peer MAB logic in `peers/`, simulation code in `sim/`, runtime networking in `net/`, and Python client/player entrypoints in `client/`. Evaluation helpers are in `eval/` and plotting/metrics helpers are in `plotting.py` and `metrics.py`.

`tests/` contains pytest coverage for policies, MAB, simulation, runtime clients, tracker/origin services, netns command construction, and player behavior. `docs/` holds engineering notes and phase-specific design docs. `scripts/` contains operational helpers such as netns arrival evaluations and connectivity checks. `config/` contains example YAML client/runtime configs. `results/` is generated experiment output; do not commit large generated artifacts unless explicitly requested.

## Build, Test, and Development Commands

Install the package in editable form from a prepared Python environment:

```bash
python -m pip install -e '.[dev]'
```

Run the full test suite:

```bash
python -m pytest -q
```

Run focused tests while developing:

```bash
python -m pytest tests/test_swarm_bola.py tests/test_client_runtime.py -q
```

Useful runtime entrypoints:

```bash
swarm-services --help
swarm-client-loopback --clients 4 --chunks 8 --out-dir /tmp/swarm_loopback
swarm-client-netns --help
python scripts/run_netns_arrival_eval.py --help
```

Netns/tc runs require Linux networking tools and usually root privileges. Keep generated output under `results/` or `/tmp`.

## Coding Style & Naming Conventions

Use Python 3.12+ idioms, 4-space indentation, type annotations for public interfaces, and dataclasses for structured state. Follow existing module style: concise functions, explicit names such as `SwarmClient`, `ClientConfig`, `PeerConnectionPool`, and snake_case for functions and fields. Keep networking wire shapes stable unless tests and docs are updated together.

## Testing Guidelines

Tests use pytest and are named `tests/test_*.py`. Add or update focused tests for behavior changes, especially scheduler decisions, MAB updates, tracker/origin APIs, socket transport, and netns command generation. Prefer deterministic seeds for simulations and arrival processes. For documentation-only changes, running `python -m pytest -q` is still the standard validation.

## Commit & Pull Request Guidelines

The current history uses short, imperative commit subjects such as `web player` and `swarm and naive p2p`; keep commits concise but descriptive. Pull requests should include the problem statement, key implementation changes, commands run, and any generated result directories needed to reproduce evaluation claims. Include screenshots only for player/UI changes.

## Security & Configuration Tips

Do not hard-code machine-specific paths in library code. Keep environment-specific paths in configs, scripts, or command arguments. Avoid committing tokens, large media outputs, or root-owned experiment logs. For services exposed beyond loopback, verify firewall rules and advertised upload addresses before running P2P tests.
