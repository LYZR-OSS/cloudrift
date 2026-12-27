"""Driver options for self-hosted MongoDB, shared by the async and sync factories."""


def uri_options(
    *,
    tls_ca_file: str | None = None,
    tls_cert_key_file: str | None = None,
    max_pool_size: int = 100,
    min_pool_size: int = 0,
    **client_kwargs,
) -> dict:
    """Options that apply on top of a URI.

    Args:
        tls_ca_file: Path to the CA certificate bundle (PEM). Turns TLS on.
        tls_cert_key_file: Path to a PEM with the client key and certificate
            (mTLS). Turns TLS on.
        max_pool_size: Max connection pool size.
        min_pool_size: Min connection pool size.
        **client_kwargs: Any other PyMongo client option, under its own name.
    """
    kwargs: dict = {"maxPoolSize": max_pool_size, "minPoolSize": min_pool_size}
    if tls_ca_file:
        kwargs["tlsCAFile"] = tls_ca_file
    if tls_cert_key_file:
        kwargs["tlsCertificateKeyFile"] = tls_cert_key_file
    kwargs.update(client_kwargs)
    return kwargs


def host_options(
    *,
    port: int = 27017,
    username: str | None = None,
    password: str | None = None,
    replica_set: str | None = None,
    auth_source: str | None = None,
    tls: bool | None = None,
    **options,
) -> dict:
    """Options for connecting by host, in addition to :func:`uri_options`.

    Args:
        port: Port for hosts given without one.
        username: Omit, with ``password``, for a server without authentication.
        password: Password for ``username``; not URL-encoded.
        replica_set: Replica set name. Set it so the driver finds the primary.
        auth_source: Database holding the user (the driver defaults to ``admin``).
        tls: ``None`` leaves TLS off unless a certificate option is given.
    """
    if password and not username:
        raise ValueError("password was given without username")
    kwargs = {"port": port, **uri_options(**options)}
    for name, value in (
        ("username", username),
        ("password", password),
        ("replicaSet", replica_set),
        ("authSource", auth_source),
        ("tls", tls),
    ):
        if value is not None:
            kwargs[name] = value
    return kwargs
