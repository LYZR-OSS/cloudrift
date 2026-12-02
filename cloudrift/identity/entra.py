"""Microsoft Entra workload identity verification.

Covers both ways an Azure workload proves itself without a stored secret:
an **Azure managed identity** (system- or user-assigned, token from IMDS) and
**workload identity federation** (an AKS pod's projected service account token
exchanged for an Entra token). Both arrive here as the same app-only OIDC JWT,
so one verifier serves both.

**Multi-tenant by construction.** The verifier is not pinned to a tenant. A
token's tenant is its own ``tid`` claim, which Entra signs, so a caller cannot
change it -- but anyone can create a tenant and obtain genuinely signed tokens
*for it*. Which tenants and principals are trusted is therefore the caller's
decision, made by matching the returned ``(tenant_id, principal_id)`` against
its own registrations. A caller that skips that lookup admits every tenant that
can obtain a token for its audience.

Checks beyond signature and expiry, each closing a hole the signature leaves:

* **issuer** -- ``iss`` must be the v1.0 or v2.0 issuer *of the token's own
  tid*. Entra signs every tenant with the same keys, so this binds the issuer
  to the tenant the principal is reported under, as Microsoft prescribes for
  multi-tenant apps.
* **audience** -- ``aud`` must be one this relying party accepts. Without it,
  any token the workload already holds (Graph, Key Vault, ...) would pass.
* **app-only** -- the token must represent an application, not a person acting
  through one. A delegated token carries ``scp``; an app-only token carries
  ``roles``/``idtyp=app`` and never ``scp``.

``oid`` is the durable object id of the managed identity or service principal
and becomes ``principal_id``. ``appid`` (v1.0) / ``azp`` (v2.0) is the
application id and becomes ``client_id``.
"""

from __future__ import annotations

import logging
import re
from typing import Iterable, Optional

from cloudrift.core.exceptions import TokenVerificationError
from cloudrift.identity.base import (
    OIDCWorkloadVerifier,
    WorkloadPrincipal,
    normalize_audiences,
    presented_audiences,
)

logger = logging.getLogger(__name__)

# Entra issues v1.0 and v2.0 access tokens from different issuer URLs. Which one
# a workload receives is decided by the app registration's
# `accessTokenAcceptedVersion`, not by the workload, so both are accepted --
# each filled in with the token's own tid.
V1_ISSUER = "https://sts.windows.net/{tenant_id}/"
V2_ISSUER = "https://login.microsoftonline.com/{tenant_id}/v2.0"
# The tenant-independent key set. Entra signs every tenant's tokens with these
# keys, which is why the issuer -- not the key -- carries the tenant.
DEFAULT_JWKS_URL = "https://login.microsoftonline.com/common/discovery/v2.0/keys"

# Entra tenant and object ids are GUIDs. Matched with `fullmatch`: `$` would
# also accept a trailing newline, and these values become registration keys.
_GUID = re.compile(r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}")


class EntraWorkloadVerifier(OIDCWorkloadVerifier):
    """Verifies app-only Entra tokens from any tenant, for given audiences.

    Constructed directly rather than through a ``from_*`` classmethod: those
    name a credential source, and a verifier holds no credentials -- it only
    fetches the issuer's public signing keys. Same as the local secrets
    backends.

    Args:
        accepted_audiences: Application ID URIs or client ids this relying
            party answers for. **Required** -- see ``configured``.
        require_app_only: reject user-delegated tokens. Leave on unless the
            caller genuinely wants to accept a human.
    """

    def __init__(
        self,
        accepted_audiences: Optional[Iterable[str]] = None,
        require_app_only: bool = True,
    ):
        super().__init__()
        self._accepted = normalize_audiences(accepted_audiences)
        self._require_app_only = require_app_only

    # ------------------------------------------------------------------

    @property
    def provider(self) -> str:
        return "entra"

    @property
    def configured(self) -> bool:
        # Audiences are mandatory, unlike some OIDC relying parties where they
        # are optional: an Entra token with no audience check is just "some
        # token from some tenant", issued for any application at all.
        return bool(self._accepted)

    def _expected_issuers(self, claims: dict) -> frozenset[str]:
        tid = claims.get("tid")
        if not isinstance(tid, str) or not _GUID.fullmatch(tid):
            logger.warning("Entra token has no usable tid (%r)", tid)
            return frozenset()
        return frozenset({V1_ISSUER.format(tenant_id=tid), V2_ISSUER.format(tenant_id=tid)})

    @property
    def jwks_url(self) -> str:
        return DEFAULT_JWKS_URL

    # ------------------------------------------------------------------

    def _principal(self, claims: dict) -> WorkloadPrincipal:
        self._check_audience(claims)
        if self._require_app_only:
            self._check_app_only(claims)

        object_id = claims.get("oid")
        if not isinstance(object_id, str) or not _GUID.fullmatch(object_id):
            # `principal_id` is what callers key their registrations on, so it
            # must be exactly the GUID Entra assigns -- not a number or a list.
            logger.warning("Entra token has no usable oid (%r)", object_id)
            raise TokenVerificationError("Token carries no object id")

        return WorkloadPrincipal(
            provider="entra",
            issuer=claims["iss"],
            principal_id=object_id,
            # Already bound to `iss` by `_expected_issuers`.
            tenant_id=claims["tid"],
            client_id=claims.get("appid") or claims.get("azp"),
            claims=claims,
        )

    def _check_audience(self, claims: dict) -> None:
        presented = presented_audiences(claims)
        if not presented & self._accepted:
            logger.warning(
                "Entra token audience %s matches none of the accepted %s",
                sorted(presented), sorted(self._accepted),
            )
            raise TokenVerificationError("Token was not issued for this audience")

    def _check_app_only(self, claims: dict) -> None:
        """Reject a token that carries a user.

        ``scp`` (delegated scopes) is present only when a human consented and is
        the clearest signal. ``idtyp`` is the explicit one when Entra emits it.
        Both are checked because ``idtyp`` is an optional claim that has to be
        enabled on the app registration, so it cannot be relied on alone.
        """
        if claims.get("scp"):
            logger.warning(
                "Entra token for oid=%s carries delegated scopes; "
                "workload identity requires an app-only token",
                claims.get("oid"),
            )
            raise TokenVerificationError("Token is user-delegated, not app-only")

        idtyp = claims.get("idtyp")
        if idtyp is not None and idtyp != "app":
            logger.warning("Entra token has idtyp=%s; expected 'app'", idtyp)
            raise TokenVerificationError("Token is not an application token")
