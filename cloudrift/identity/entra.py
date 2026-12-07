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

* **version and issuer** -- ``ver`` selects the format, and ``iss`` must be that
  format's issuer *of the token's own tid*: ``1.0`` from
  ``sts.windows.net/<tid>/``, ``2.0`` from ``login.microsoftonline.com/<tid>/v2.0``.
  The two are never mixed, and an unknown ``ver`` is refused. Entra signs every
  tenant with the same keys, so this binds the issuer to the tenant the
  principal is reported under, as Microsoft prescribes for multi-tenant apps.
* **app-only** -- the token must represent an application, not a person acting
  through one. A delegated token carries ``scp``; an app-only token carries
  ``roles``/``idtyp=app`` and never ``scp``.

Audience and roles are **not** checked here: ``DecodedWorkloadToken.validate``
checks them against values only the caller knows. A v1.0 token's ``aud`` is
whatever resource the caller requested (the Application ID URI or the client
id); a v2.0 token's is always the client id.

``oid`` is the durable object id of the managed identity or service principal
and becomes ``principal_id``. ``appid`` (v1.0) / ``azp`` (v2.0) is the
application id and becomes ``client_id``: read only from the claim of the
token's own ``ver``, None when absent, and rejected when not a GUID.

Not supported: apps with **custom signing keys** (e.g. a claims-mapping policy).
Entra publishes those keys only at ``.../discovery/v2.0/keys?appid=<client id>``,
not in the ``common`` key set, so such tokens fail as signed by an unknown key.
"""

from __future__ import annotations

import logging
import re

from cloudrift.core.exceptions import TokenVerificationError
from cloudrift.identity.base import (
    DecodedWorkloadToken,
    OIDCWorkloadVerifier,
    presented_audiences,
    presented_roles,
)

logger = logging.getLogger(__name__)

# Entra issues v1.0 and v2.0 access tokens from different issuer URLs. Which one
# a workload receives is decided by the resource app registration's
# `requestedAccessTokenVersion`, not by the workload, so both are accepted --
# each only with its own `ver`, filled in with the token's own tid.
V1_ISSUER = "https://sts.windows.net/{tenant_id}/"
V2_ISSUER = "https://login.microsoftonline.com/{tenant_id}/v2.0"
ISSUER_BY_VERSION = {"1.0": V1_ISSUER, "2.0": V2_ISSUER}
# The application id claim of each version.
CLIENT_ID_CLAIM_BY_VERSION = {"1.0": "appid", "2.0": "azp"}
# The tenant-independent key set. Entra signs every tenant's tokens with these
# keys, which is why the issuer -- not the key -- carries the tenant.
DEFAULT_JWKS_URL = "https://login.microsoftonline.com/common/discovery/v2.0/keys"

# Entra tenant and object ids are GUIDs. Matched with `fullmatch`: `$` would
# also accept a trailing newline, and these values become registration keys.
_GUID = re.compile(r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}")


class EntraWorkloadVerifier(OIDCWorkloadVerifier):
    """Decodes app-only Entra tokens from any tenant.

    Constructed directly rather than through a ``from_*`` classmethod: those
    name a credential source, and a verifier holds no credentials -- it only
    fetches the issuer's public signing keys. Same as the local secrets
    backends.

    Args:
        require_app_only: reject user-delegated tokens. Leave on unless the
            caller genuinely wants to accept a human.
    """

    required_claims = ("exp", "iat", "iss", "aud", "oid", "tid", "ver")

    def __init__(self, require_app_only: bool = True):
        super().__init__()
        self._require_app_only = require_app_only

    # ------------------------------------------------------------------

    @property
    def provider(self) -> str:
        return "entra"

    def _expected_issuers(self, claims: dict) -> frozenset[str]:
        tid = claims.get("tid")
        if not isinstance(tid, str) or not _GUID.fullmatch(tid):
            logger.warning("Entra token has no usable tid (%r)", tid)
            return frozenset()
        version = claims.get("ver")
        template = ISSUER_BY_VERSION.get(version) if isinstance(version, str) else None
        if template is None:
            logger.warning("Entra token has an unknown ver (%r)", version)
            return frozenset()
        return frozenset({template.format(tenant_id=tid)})

    @property
    def jwks_url(self) -> str:
        return DEFAULT_JWKS_URL

    # ------------------------------------------------------------------

    def _decoded(self, claims: dict) -> DecodedWorkloadToken:
        if self._require_app_only:
            self._check_app_only(claims)

        object_id = claims.get("oid")
        if not isinstance(object_id, str) or not _GUID.fullmatch(object_id):
            # `principal_id` is what callers key their registrations on, so it
            # must be exactly the GUID Entra assigns -- not a number or a list.
            logger.warning("Entra token has no usable oid (%r)", object_id)
            raise TokenVerificationError("Token carries no object id")

        client_id = claims.get(CLIENT_ID_CLAIM_BY_VERSION[claims["ver"]])
        well_formed = isinstance(client_id, str) and _GUID.fullmatch(client_id)
        if client_id is not None and not well_formed:
            logger.warning(
                "Entra token for oid=%s has a malformed client id (%r)", object_id, client_id
            )
            raise TokenVerificationError("Token carries a malformed client id")

        return DecodedWorkloadToken(
            provider="entra",
            issuer=claims["iss"],
            principal_id=object_id,
            # Already bound to `iss` by `_expected_issuers`.
            tenant_id=claims["tid"],
            client_id=client_id,
            version=claims["ver"],
            audiences=frozenset(presented_audiences(claims)),
            roles=presented_roles(claims),
            claims=claims,
        )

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
