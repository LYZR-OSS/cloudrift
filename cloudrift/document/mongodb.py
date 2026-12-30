"""Self-hosted MongoDB connection factory.

Returns a configured :class:`motor.motor_asyncio.AsyncIOMotorClient`. Unlike the
DocumentDB module, authentication and TLS are optional and replica sets are
supported. Lifecycle is caller-managed: call ``client.close()`` at shutdown.
"""

from motor.motor_asyncio import AsyncIOMotorClient

from cloudrift.core.exceptions import DocumentConnectionError
from cloudrift.document._mongodb_options import host_options, uri_options


def connect_uri(uri: str, **options) -> AsyncIOMotorClient:
    """Connect using a MongoDB URI (``mongodb://`` or ``mongodb+srv://``).

    Options are those of :func:`cloudrift.document._mongodb_options.uri_options`.
    """
    kwargs = uri_options(**options)
    try:
        return AsyncIOMotorClient(uri, **kwargs)
    except Exception as e:
        raise DocumentConnectionError(f"Failed to connect to MongoDB: {e}") from e


def connect_hosts(host: str, **options) -> AsyncIOMotorClient:
    """Connect using a host, or comma-separated ``host[:port]`` list.

    Options are those of :func:`cloudrift.document._mongodb_options.host_options`.
    """
    kwargs = host_options(**options)
    try:
        return AsyncIOMotorClient(host, **kwargs)
    except Exception as e:
        raise DocumentConnectionError(f"Failed to connect to MongoDB: {e}") from e
