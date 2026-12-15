from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

# The shared error hierarchy is dependency-free, so load it up front: callers
# write `except cloudrift.core.exceptions.CacheError` after a bare
# `import cloudrift`, which the old eager category imports made work.
from cloudrift.core import exceptions as _exceptions  # noqa: F401

# Each factory is imported on first use, not here: some categories import their
# drivers at module level, so an eager import would make every extra need every
# other extra's dependencies (e.g. `cloudrift[identity]` failing on `motor`).
_FACTORIES = {
    "get_storage": "cloudrift.storage",
    "get_queue": "cloudrift.messaging",
    "get_mongodb": "cloudrift.document",
    "get_mongodb_sync": "cloudrift.document",
    "get_cache": "cloudrift.cache",
    "cache_broker_url": "cloudrift.cache",
    "get_secrets": "cloudrift.secrets",
    "get_sql": "cloudrift.sql",
    "get_crypto": "cloudrift.crypto",
    "get_pubsub": "cloudrift.pubsub",
    "get_email": "cloudrift.email",
    "get_sandbox": "cloudrift.sandbox",
    "get_workload_verifier": "cloudrift.identity",
    "get_functions": "cloudrift.functions",
}

if TYPE_CHECKING:
    from cloudrift.storage import get_storage
    from cloudrift.messaging import get_queue
    from cloudrift.document import get_mongodb, get_mongodb_sync
    from cloudrift.cache import get_cache, cache_broker_url
    from cloudrift.secrets import get_secrets
    from cloudrift.sql import get_sql
    from cloudrift.crypto import get_crypto
    from cloudrift.pubsub import get_pubsub
    from cloudrift.email import get_email
    from cloudrift.sandbox import get_sandbox
    from cloudrift.identity import get_workload_verifier
    from cloudrift.functions import get_functions


def __getattr__(name: str):
    module = _FACTORIES.get(name)
    if module is not None:
        value = getattr(import_module(module), name)
        globals()[name] = value  # cache: later lookups skip __getattr__
        return value
    if not name.startswith("_"):
        # A subpackage (`cloudrift.cache`, `cloudrift.core`, ...), imported on
        # first access: the eager imports used to make these reachable after a
        # bare `import cloudrift`. Importing it also sets it on this module.
        try:
            return import_module(f"{__name__}.{name}")
        except ModuleNotFoundError as exc:
            # Only "no such subpackage" becomes an AttributeError; a missing
            # dependency inside a real one (e.g. redis) still surfaces as is.
            if exc.name != f"{__name__}.{name}":
                raise
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__():
    return sorted(set(globals()) | set(_FACTORIES))


try:
    __version__ = version("lyzr-cloudrift")
except PackageNotFoundError:  # pragma: no cover - only when genuinely uninstalled
    __version__ = "0.0.0+unknown"
__all__ = [
    "get_storage",
    "get_queue",
    "get_mongodb",
    "get_mongodb_sync",
    "get_cache",
    "cache_broker_url",
    "get_secrets",
    "get_sql",
    "get_crypto",
    "get_pubsub",
    "get_email",
    "get_sandbox",
    "get_workload_verifier",
    "get_functions",
]
