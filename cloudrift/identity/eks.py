"""Amazon EKS workload identity verification.

Covers a pod on an Amazon EKS cluster proving itself with its Kubernetes
service account token: the OIDC JWT that IAM roles for service accounts (IRSA)
is built on. The pod mounts a projected token minted for this service's
audience and presents it as a bearer token, so no secret is stored.

**One verifier per cluster.** Each cluster is its own issuer,
``https://oidc.eks.<region>.amazonaws.com/id/<id>``, with its own signing keys
at ``<issuer>/keys``. Entra signs every tenant with one key set, so its
verifier can read the tenant off the verified token. Here the keys depend on
the issuer, so the issuer has to be known before any key is fetched, and it is
configuration: taking it from the unverified token would let any caller choose
where the keys come from. Anyone can create a cluster and mint genuinely signed
tokens for it, so registering an issuer is the trust decision, the way
registering a tenant is for Entra. A caller serving several clusters holds one
verifier per registered issuer.

The issuer must be EKS-hosted. Its shape is checked at construction, which also
keeps a tenant-supplied issuer from becoming an arbitrary URL for this process
to fetch.

Checks beyond signature and expiry, each closing a hole the signature leaves:

* **issuer**: ``iss`` must be exactly the configured cluster.
* **subject**: ``sub`` must be ``system:serviceaccount:<namespace>:<name>``. It
  becomes ``principal_id``.
* **not an AWS credential**: a token whose ``aud`` holds ``sts.amazonaws.com``
  (IRSA) or ``pods.eks.amazonaws.com`` (EKS Pod Identity) is the one the pod
  exchanges for its IAM role. ``sts:AssumeRoleWithWebIdentity`` asks for nothing
  but that token and the role's ARN, so a workload must not hand it to another
  service, and this verifier refuses it whatever audiences the caller lists.
  The workload mounts a second projected token with this service's audience.

Audience is **not** checked here: ``DecodedWorkloadToken.validate`` checks it
against values only the caller knows. A service account token carries no roles,
so the result has ``roles_supported=False`` and ``validate`` takes
``required_roles=[]``. Nothing in the token says the workload was granted
access to this service: whoever can create a pod in the cluster can mint a
token for any audience. Authorization is therefore entirely the caller's match
of the service account against its own registrations.

``principal_id`` is unique within one cluster only: every cluster has a
``system:serviceaccount:default:default``. Key registrations on
``(issuer, principal_id)``. ``tenant_id``, ``client_id`` and ``version`` are
None. The pod, node and service account uids stay in ``claims`` for logging;
Kubernetes does not document that part of the token, so nothing here reads it.

Not checked, because it cannot be done offline: whether the pod or service
account a token is bound to still exists. A token stays valid until it expires,
so mint short ones (``expirationSeconds`` goes down to 600).

In a VPC with an interface endpoint for the EKS API and private DNS, the issuer
hostname stops resolving until an ``oidc-eks`` interface endpoint is added.
That surfaces here as ``IdentityProviderUnavailableError``, not as a bad token.

Not supported: clusters that are not EKS-hosted (EKS Anywhere, self-managed
IRSA), whose issuer and key path are whatever the operator chose, and
partitions whose issuer host ends in neither ``amazonaws.com`` nor
``amazonaws.com.cn``.
"""

from __future__ import annotations

import logging
import re

from cloudrift.core.exceptions import TokenVerificationError
from cloudrift.identity.base import (
    DecodedWorkloadToken,
    OIDCWorkloadVerifier,
    presented_audiences,
)

logger = logging.getLogger(__name__)

# What an EKS cluster's issuer looks like. Matched with `fullmatch`, as in the
# Entra module. The region label is held to a region's shape (letters, a number
# last) so the host can only be the EKS OIDC endpoint: S3's older `s3-<region>`
# hosts sit under the same domain, and `oidc.eks.s3-us-west-2.amazonaws.com`
# resolves for a bucket named `oidc.eks`.
_ISSUER = re.compile(
    r"https://oidc\.eks\.[a-z]{2,}(?:-[a-z]+)+-[0-9]+\.amazonaws\.com(?:\.cn)?/id/[A-Za-z0-9]+"
)
# Where a cluster publishes its signing keys, relative to its issuer.
JWKS_PATH = "/keys"

# A namespace is an RFC 1123 label and a service account name an RFC 1123
# subdomain. `principal_id` becomes a registration key, so it must be exactly
# what the Kubernetes API server writes.
_LABEL = r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?"
_SUBJECT = re.compile(rf"system:serviceaccount:{_LABEL}:{_LABEL}(?:\.{_LABEL})*")

# Audiences of the tokens a pod exchanges for IAM credentials: IRSA's default,
# and the one EKS Pod Identity mounts.
AWS_CREDENTIAL_AUDIENCES = frozenset({"sts.amazonaws.com", "pods.eks.amazonaws.com"})


class EKSWorkloadVerifier(OIDCWorkloadVerifier):
    """Decodes service account tokens issued by one Amazon EKS cluster.

    Constructed directly, like ``EntraWorkloadVerifier``: it holds no
    credentials, only the cluster's public signing keys.

    Args:
        issuer: the cluster's OIDC issuer URL, exactly as
            ``aws eks describe-cluster --query cluster.identity.oidc.issuer``
            prints it.

    Raises:
        ValueError: ``issuer`` is not an EKS issuer URL.
    """

    required_claims = ("exp", "iat", "iss", "aud", "sub")

    def __init__(self, issuer: str):
        super().__init__()
        if not isinstance(issuer, str) or not _ISSUER.fullmatch(issuer):
            raise ValueError(
                "issuer must be an EKS cluster's OIDC issuer URL, "
                "https://oidc.eks.<region>.amazonaws.com/id/<id> with no trailing slash, "
                f"got {issuer!r}"
            )
        self._issuer = issuer

    # ------------------------------------------------------------------

    @property
    def provider(self) -> str:
        return "eks"

    @property
    def issuer(self) -> str:
        """The cluster this verifier trusts."""
        return self._issuer

    def _expected_issuers(self, claims: dict) -> frozenset[str]:
        return frozenset({self._issuer})

    @property
    def jwks_url(self) -> str:
        return self._issuer + JWKS_PATH

    # ------------------------------------------------------------------

    def _decoded(self, claims: dict) -> DecodedWorkloadToken:
        subject = claims.get("sub")
        if not isinstance(subject, str) or not _SUBJECT.fullmatch(subject):
            logger.warning("EKS token has no usable sub (%r)", subject)
            raise TokenVerificationError("Token is not a service account token")

        audiences = frozenset(presented_audiences(claims))
        for_aws = audiences & AWS_CREDENTIAL_AUDIENCES
        if for_aws:
            logger.warning(
                "EKS token for %s has audience %s: it is the pod's AWS credential, "
                "and must not be sent to another service",
                subject,
                sorted(for_aws),
            )
            raise TokenVerificationError("Token is a credential for AWS, not for this service")

        return DecodedWorkloadToken(
            provider="eks",
            # Already held to the configured cluster by `_expected_issuers`.
            issuer=claims["iss"],
            principal_id=subject,
            audiences=audiences,
            roles_supported=False,
            claims=claims,
        )
