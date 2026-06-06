"""End-to-end Python client runtime for Swarm-ABR."""

__all__ = ["ClientConfig", "ClientRunResult", "SwarmClient"]


def __getattr__(name: str):
    if name in __all__:
        from swarm_abr.client.client import ClientConfig, ClientRunResult, SwarmClient

        values = {
            "ClientConfig": ClientConfig,
            "ClientRunResult": ClientRunResult,
            "SwarmClient": SwarmClient,
        }
        return values[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
