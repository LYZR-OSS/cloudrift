from cloudrift.identity.base import (
    DecodedWorkloadToken,
    OIDCWorkloadVerifier,
    WorkloadIdentityVerifier,
    WorkloadPrincipal,
)


def get_workload_verifier(provider: str, **kwargs) -> WorkloadIdentityVerifier:
    """Factory to instantiate a workload identity token verifier.

    Verifies that a caller is a particular cloud-managed workload identity, so
    a service can authenticate another service with no shared secret. The
    workload obtains a token from its own cloud platform at runtime;
    ``decode`` checks it is genuine, and ``validate`` on the result checks it
    was issued for this service.

    Args:
        provider: ``"entra"`` (Microsoft Entra -- Azure managed identity and
            workload identity federation) or ``"eks"`` (Amazon EKS service
            account tokens, one verifier per cluster).
        **kwargs: Provider-specific config, passed to the verifier's
            constructor. ``"eks"`` requires ``issuer``, the cluster's OIDC
            issuer URL.

    Returns:
        A WorkloadIdentityVerifier instance. Construct once at startup and
        reuse: the signing-key cache lives on the instance. The verifier does
        not decide which tenants or principals are trusted -- match the
        decoded token against your own registrations.

    Raises:
        ValueError: unknown provider, or an ``issuer`` that is not an EKS
            issuer URL.

    Examples:
        verifier = get_workload_verifier("entra")
        decoded = await verifier.decode(token)
        principal = decoded.validate(
            audiences=["api://my-service"], required_roles=["Agents.Invoke"]
        )

        verifier = get_workload_verifier(
            "eks", issuer="https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE0123456789"
        )
        decoded = await verifier.decode(token)
        # A service account token carries no roles, so none can be required.
        principal = decoded.validate(audiences=["https://my-service"], required_roles=[])

    Note:
        GCP (GKE Workload Identity) issues comparable OIDC tokens and is not
        implemented yet. A provider is added here rather than by subclassing
        outside the package.
    """
    if provider == "entra":
        from cloudrift.identity.entra import EntraWorkloadVerifier

        return EntraWorkloadVerifier(**kwargs)

    if provider == "eks":
        from cloudrift.identity.eks import EKSWorkloadVerifier

        return EKSWorkloadVerifier(**kwargs)

    raise ValueError(f"Unsupported workload identity provider: {provider}")


__all__ = [
    "get_workload_verifier",
    "DecodedWorkloadToken",
    "OIDCWorkloadVerifier",
    "WorkloadIdentityVerifier",
    "WorkloadPrincipal",
]
