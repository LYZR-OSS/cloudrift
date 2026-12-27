"""Provider-neutral verification of cloud-issued workload identity tokens.

The category answers one question: *which cloud-managed workload is calling?*
A service running on AKS, EKS or GKE can obtain a token from its platform
identity with no stored secret; this verifies such a token and reports the
principal behind it. What the caller then does with that principal -- map it to
a tenant, authorize it, issue its own credential -- is application logic and
deliberately stays outside this package.

All three clouds issue these as OIDC JWTs signed with keys published at a JWKS
endpoint, so the fetch/cache/rotate machinery is shared here and each provider
module supplies only its issuer URLs and its claim rules.

Unlike every other cloudrift category, a verifier holds no cloud SDK client --
it is an HTTP client plus a key cache. ``close()`` still exists so the lifecycle
matches the rest of the library.
"""

from __future__ import annotations

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

from cloudrift.core.exceptions import (
    IdentityNotConfiguredError,
    IdentityProviderUnavailableError,
    MissingRoleError,
    TokenVerificationError,
)

logger = logging.getLogger(__name__)

JWKS_CACHE_TTL_SEC = 3600
# An unknown kid triggers a refetch; this is the floor between attempts.
JWKS_MIN_REFETCH_INTERVAL_SEC = 30
JWKS_HTTP_TIMEOUT_SEC = 5
# Clock skew tolerance between this host and the issuer.
LEEWAY_SEC = 30

# Asymmetric only. Never include "none" or an HMAC algorithm: with HMAC an
# attacker can sign a token using the issuer's *public* key, which is published.
ALLOWED_ALGORITHMS = [
    "RS256", "RS384", "RS512",
    "PS256", "PS384", "PS512",
    "ES256", "ES384", "ES512",
]


@dataclass(frozen=True)
class _WorkloadTokenFields:
    """The fields every provider's token is normalized to.

    ``principal_id`` is the durable id of the workload -- Entra's ``oid``,
    GCP's ``sub``, the service account ``sub`` for EKS -- and is what an
    application should key its own registration on, together with whatever
    scopes it (Entra: ``tenant_id``; EKS: ``issuer``). ``client_id`` is the
    application id where the provider distinguishes the two, and is None where
    it does not. ``version`` is the provider's token format (Entra: ``1.0`` /
    ``2.0``), kept for logging. ``claims`` holds the raw claims, also for
    logging; it takes no part in equality or hashing, since a dict is
    unhashable. ``roles_supported`` is False for a provider whose tokens carry
    no roles at all (EKS), which changes what ``validate`` asks for.
    """

    provider: str
    issuer: str
    principal_id: str
    tenant_id: Optional[str] = None
    client_id: Optional[str] = None
    version: Optional[str] = None
    audiences: frozenset[str] = frozenset()
    roles: frozenset[str] = frozenset()
    claims: dict[str, Any] = field(default_factory=dict, repr=False, compare=False, hash=False)
    # Last, so every earlier field keeps its position.
    roles_supported: bool = True


@dataclass(frozen=True)
class WorkloadPrincipal(_WorkloadTokenFields):
    """A token that was decoded **and** validated for this relying party.

    Within cloudrift only ``DecodedWorkloadToken.validate`` returns one, so
    code that acts on a caller -- issues a credential, grants access -- should
    require this type. That guarantee is a convention, not enforcement: the
    class can still be constructed directly (tests do), so never build one
    from untrusted input.
    """


@dataclass(frozen=True)
class DecodedWorkloadToken(_WorkloadTokenFields):
    """A genuine token from the provider, **not yet authorized for anything**.

    Its signature, expiry and issuer have been checked, and the provider's own
    rules applied (Entra: app-only). Nothing has checked that it was issued for
    *this* service: a token the workload holds for another API (Graph, Key
    Vault, ...) decodes just as well. Call ``validate`` before trusting it.
    """

    def validate(
        self, *, audiences: Iterable[str], required_roles: Iterable[str]
    ) -> WorkloadPrincipal:
        """Check the token was issued for this relying party and holds its roles.

        Both arguments are required and must be non-empty: skipping either
        check would accept tokens minted for other applications, so leaving one
        out is a configuration error rather than a pass.

        The one exception is a provider whose tokens carry no roles at all
        (``roles_supported`` is False, e.g. EKS). There is no role check to
        skip, so ``required_roles`` must be passed empty, and a non-empty one
        is the configuration error: no token could ever satisfy it. The
        argument stays required either way, so the caller states it.

        Args:
            audiences: the audiences this relying party answers for; the token
                must carry at least one of them.
            required_roles: roles the token must carry, all of them.

        Raises:
            IdentityNotConfiguredError: ``audiences`` is empty, or
                ``required_roles`` is empty for a provider that has roles or
                non-empty for one that has none.
            TypeError: either argument is a bare string or holds a non-string.
            TokenVerificationError: the token was issued for another audience.
            MissingRoleError: the token lacks a required role.
        """
        accepted = normalize_audiences(audiences)
        required = normalize_audiences(required_roles)
        if not accepted:
            raise IdentityNotConfiguredError("validate() needs at least one accepted audience")
        if self.roles_supported and not required:
            raise IdentityNotConfiguredError("validate() needs at least one required role")
        if required and not self.roles_supported:
            raise IdentityNotConfiguredError(
                f"{self.provider} tokens carry no roles; pass required_roles=[]"
            )

        if not self.audiences & accepted:
            logger.warning(
                "%s token for principal %s has audience %s, none of the accepted %s",
                self.provider, self.principal_id, sorted(self.audiences), sorted(accepted),
            )
            raise TokenVerificationError("Token was not issued for this audience")

        missing = required - self.roles
        if missing:
            logger.warning(
                "%s token for principal %s lacks role(s) %s",
                self.provider, self.principal_id, sorted(missing),
            )
            raise MissingRoleError("Token lacks a required role")

        fields = {f: getattr(self, f) for f in self.__dataclass_fields__}
        return WorkloadPrincipal(**fields)


class WorkloadIdentityVerifier(ABC):
    """Abstract base for workload identity token verification."""

    @property
    @abstractmethod
    def provider(self) -> str:
        """Short provider name, as passed to ``get_workload_verifier``."""

    @abstractmethod
    async def decode(self, token: str) -> DecodedWorkloadToken:
        """Check ``token`` is genuine and return its normalized fields, or raise.

        Checks the signature, expiry and issuer and the provider's own rules,
        but **not** that the token was issued for this service: call
        ``validate`` on the result before trusting it.

        Raises:
            TokenVerificationError: the token is invalid, expired, or does not
                satisfy this provider's rules.
            IdentityProviderUnavailableError: the issuer's signing keys could
                not be fetched. This is an outage on our side, not a bad token,
                and callers should distinguish the two.
        """

    async def close(self) -> None:
        """A no-op by default: a verifier holds no long-lived client (each key
        fetch opens its own). It exists so the lifecycle matches every other
        category."""

    async def __aenter__(self) -> "WorkloadIdentityVerifier":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


class OIDCWorkloadVerifier(WorkloadIdentityVerifier):
    """Shared JWKS fetch/cache/verify for OIDC-issuing providers.

    Keys are cached by ``kid`` and refetched when a token presents an unknown
    one, which is how a signing-key rotation heals without a restart. That
    refetch is rate limited on purpose: an unknown ``kid`` is also exactly what
    a forged token looks like, and it must not turn into a fetch storm against
    the identity provider.

    Subclasses supply ``provider``, ``_expected_issuers`` and ``jwks_url``,
    may extend ``required_claims``, and implement ``_decoded`` to apply their
    own claim rules and normalize the token.
    """

    # Claims a token must carry to decode at all. Providers add their own.
    required_claims: tuple[str, ...] = ("exp", "iss")

    def __init__(self) -> None:
        self._keys: dict[str, dict] = {}
        self._fetched_at = 0.0
        # monotonic time of the last fetch attempt, successful or not; None
        # until the first one.
        self._last_attempt: Optional[float] = None
        # Whether that attempt failed. An unknown kid after a failed fetch may
        # be a key we could not load, so it is an outage rather than a bad token.
        self._last_fetch_failed = False
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Subclass contract
    # ------------------------------------------------------------------

    @abstractmethod
    def _expected_issuers(self, claims: dict) -> frozenset[str]:
        """Every ``iss`` value this token may carry, given its verified claims.

        Called only after the signature has been checked, so ``claims`` are
        trustworthy. Taking them lets a provider whose issuer URL embeds the
        token's own tenant (Entra: ``.../<tid>/v2.0``) derive the issuer from
        that tenant, so one verifier serves every tenant while each token is
        still held to its own tenant's issuer. Providers with a fixed issuer
        ignore the argument.

        A set rather than a string because a provider may legitimately use
        more than one -- Entra issues v1.0 and v2.0 tokens from different URLs
        for the same tenant, and which one a workload gets is decided by the
        app registration rather than by the caller. Return an empty set to
        reject the token (e.g. it lacks the claim the issuer is built from).
        """

    @property
    @abstractmethod
    def jwks_url(self) -> str:
        """Where this provider publishes its signing keys."""

    @abstractmethod
    def _decoded(self, claims: dict) -> DecodedWorkloadToken:
        """Apply provider claim rules and normalize the token.

        Raise ``TokenVerificationError`` for anything this provider requires
        that the token does not satisfy (app-only, a usable principal id, ...).
        Signature, expiry and issuer are already checked by the time this runs.
        Audience and roles are not checked here: that is ``validate``'s job,
        with values only the caller knows.
        """

    # ------------------------------------------------------------------
    # Verification
    # ------------------------------------------------------------------

    async def decode(self, token: str) -> DecodedWorkloadToken:
        import jwt
        from jwt.exceptions import PyJWTError

        try:
            kid = jwt.get_unverified_header(token).get("kid")
        except PyJWTError as exc:
            raise TokenVerificationError("Token is not a well-formed JWT") from exc

        jwk = await self._key_for(kid)

        try:
            # Kept as a PyJWK, not unwrapped to `.key`: decode then binds the
            # token to this key's algorithm and refuses a header `alg` that
            # does not match it, instead of letting the header pick.
            signing_key = jwt.PyJWK(jwk)
        except (PyJWTError, TypeError, ValueError) as exc:
            # PyJWK raises InvalidKeyError (not a PyJWKError) for a bad or
            # missing `kty`, `n`, `e`, ..., and a plain TypeError for a
            # non-string `alg`.
            logger.warning("Unusable signing key at %s for kid=%s: %s", self.jwks_url, kid, exc)
            raise TokenVerificationError("Token was signed by an unusable key") from exc

        try:
            claims = jwt.decode(
                token,
                signing_key,
                algorithms=ALLOWED_ALGORITHMS,
                leeway=LEEWAY_SEC,
                options={
                    # Audience is checked by `DecodedWorkloadToken.validate`,
                    # against values only the caller knows.
                    "verify_aud": False,
                    # Issuer is checked below against `_expected_issuers`, which
                    # may depend on the (now verified) claims themselves.
                    "require": list(self.required_claims),
                },
            )
        except PyJWTError as exc:
            logger.warning("%s token rejected: %s", self.provider, exc)
            raise TokenVerificationError("Token is invalid or expired") from exc

        issuer = claims.get("iss")
        if issuer not in self._expected_issuers(claims):
            logger.warning("%s token from unexpected issuer %s", self.provider, issuer)
            raise TokenVerificationError("Token was issued by an unexpected issuer")

        return self._decoded(claims)

    # ------------------------------------------------------------------
    # Key cache
    # ------------------------------------------------------------------

    def _expired(self, now: Optional[float] = None) -> bool:
        return (now or time.monotonic()) - self._fetched_at > JWKS_CACHE_TTL_SEC

    async def _key_for(self, kid: Optional[str]) -> dict:
        key = self._keys.get(kid) if kid else None
        # Past its TTL a cached key still verifies; while another caller is
        # refetching, use it instead of queueing behind that fetch.
        if key is not None and (not self._expired() or self._lock.locked()):
            return key

        await self._refresh_for(kid)

        key = self._keys.get(kid) if kid else None
        if key is None:
            logger.warning("No signing key at %s for kid=%s", self.jwks_url, kid)
            raise TokenVerificationError("Token was signed by an unknown key")
        return key

    async def _refresh_for(self, kid: Optional[str]) -> None:
        async with self._lock:
            # Another caller may have refreshed while we waited for the lock.
            if kid and kid in self._keys and not self._expired():
                return

            now = time.monotonic()
            recently_attempted = (
                self._last_attempt is not None
                and now - self._last_attempt < JWKS_MIN_REFETCH_INTERVAL_SEC
            )
            if recently_attempted:
                # Not refetched inside the interval. After a successful fetch an
                # unknown kid is refused by the caller as a bad token; after a
                # failed one -- or on a cold cache, which only a failure leaves
                # -- fail fast as an outage instead of waiting out another fetch.
                if self._keys and not self._missing_after_failure(kid):
                    return
                raise IdentityProviderUnavailableError(
                    f"Could not fetch signing keys from {self.jwks_url}"
                )

            try:
                keys = await self._fetch()
            except Exception:
                # Anything `_fetch` did not handle is still an unreachable
                # provider to the caller, never a raw exception.
                logger.exception("Could not fetch JWKS from %s", self.jwks_url)
                keys = None
            finally:
                # Stamped when the attempt ends -- however it ends -- so the
                # interval is measured from the failure that callers queued
                # behind it actually observed.
                self._last_attempt = time.monotonic()
            self._last_fetch_failed = keys is None
            if keys is None:
                # Serve the cached keys rather than failing every request while
                # the provider is briefly unreachable -- unless the token needs
                # a key we could not load (e.g. a rotation during the outage).
                if not self._keys or self._missing_after_failure(kid):
                    raise IdentityProviderUnavailableError(
                        f"Could not fetch signing keys from {self.jwks_url}"
                    )
                return

            self._keys = keys
            self._fetched_at = now

    def _missing_after_failure(self, kid: Optional[str]) -> bool:
        """The token names a key we lack, and the last fetch failed to load keys."""
        return self._last_fetch_failed and bool(kid) and kid not in self._keys

    async def _fetch(self) -> Optional[dict[str, dict]]:
        import httpx

        try:
            async with httpx.AsyncClient(timeout=JWKS_HTTP_TIMEOUT_SEC) as client:
                response = await client.get(self.jwks_url)
            response.raise_for_status()
            payload = response.json()
        except Exception:
            logger.exception("Could not fetch JWKS from %s", self.jwks_url)
            return None

        raw_keys = payload.get("keys") if isinstance(payload, dict) else None
        if not isinstance(raw_keys, list):
            # Valid JSON but not a JWKS -- e.g. a proxy or captive portal answer.
            logger.error("Response from %s is not a JWKS document", self.jwks_url)
            return None

        keys = {
            jwk["kid"]: jwk
            for jwk in raw_keys
            if isinstance(jwk, dict)
            # A non-string kid (list, object) is unusable as a cache key; skip
            # that entry rather than discard the valid keys beside it.
            and isinstance(jwk.get("kid"), str)
            and jwk["kid"]
            # Issuers publish encryption keys next to signing keys; only the
            # latter can verify a token.
            and jwk.get("use", "sig") == "sig"
        }
        if not keys:
            logger.error("JWKS at %s held no signing keys", self.jwks_url)
            return None

        logger.info("Loaded %d signing key(s) from %s", len(keys), self.jwks_url)
        return keys


def normalize_audiences(audiences: Optional[Iterable[str]]) -> set[str]:
    """Trim and drop empties from a caller-supplied list of audiences or roles.

    A bare string is refused: iterating it would yield its characters. So is a
    non-string entry: it is a configuration error, and must not surface as an
    ``AttributeError`` from ``.strip()``. ``None`` entries are skipped like
    empty ones.
    """
    if isinstance(audiences, str):
        raise TypeError("Pass a list of values, not a single string")
    values = set()
    for value in audiences or []:
        if value is None:
            continue
        if not isinstance(value, str):
            raise TypeError(f"Expected string values, got {type(value).__name__}")
        if value.strip():
            values.add(value.strip())
    return values


def presented_roles(claims: dict) -> frozenset[str]:
    """The `roles` on a token; any shape but a list of strings yields none."""
    raw = claims.get("roles")
    if isinstance(raw, list) and all(isinstance(r, str) for r in raw):
        return frozenset(raw)
    return frozenset()


def presented_audiences(claims: dict) -> set[str]:
    """The `aud` values on a token, whether it carried a string or a list.

    Any other shape -- a number, an object, a list holding non-strings -- yields
    no audiences, so the token fails the audience check with a
    ``TokenVerificationError`` instead of a raw ``TypeError``.
    """
    raw = claims.get("aud")
    if isinstance(raw, str):
        return {raw}
    if isinstance(raw, list) and all(isinstance(a, str) for a in raw):
        return set(raw)
    return set()
