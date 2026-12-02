"""Tests for the Entra workload identity verifier.

No network and no Azure credentials: a local RSA keypair stands in for Entra's
signing key and is injected into the verifier's cache, the same shape as the
other provider tests that mock their SDK client.

The three properties worth protecting, in order of blast radius if one
regressed:

  * a token's **issuer must match its own tid** -- Entra's signing keys are
    shared across tenants, so the signature alone proves nothing about which
    directory issued it, and the tenant reported must be the one that did;
  * a token for a **different audience** must not verify, or any application in
    the tenant could replay a token it already holds;
  * a **user-delegated** token must not verify, or a human ends up
    authenticating through a path built for workloads.
"""

import asyncio
import time

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
import jwt
from jwt.algorithms import ECAlgorithm, RSAAlgorithm

from cloudrift.core.exceptions import (
    IdentityNotConfiguredError,
    IdentityProviderUnavailableError,
    TokenVerificationError,
)
from cloudrift.identity import get_workload_verifier
from cloudrift.identity.base import JWKS_CACHE_TTL_SEC, JWKS_MIN_REFETCH_INTERVAL_SEC
from cloudrift.identity.entra import DEFAULT_JWKS_URL, EntraWorkloadVerifier

TENANT = "11111111-1111-1111-1111-111111111111"
OTHER_TENANT = "22222222-2222-2222-2222-222222222222"
AUDIENCE = "api://my-service"
OID = "33333333-3333-3333-3333-333333333333"
APPID = "44444444-4444-4444-4444-444444444444"

V1_ISS = f"https://sts.windows.net/{TENANT}/"
V2_ISS = f"https://login.microsoftonline.com/{TENANT}/v2.0"


def _keypair(kid):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    public_jwk = RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
    public_jwk.update(kid=kid, use="sig")
    return private_pem, public_jwk


PRIVATE, PUBLIC = _keypair("entra-key-1")
OTHER_PRIVATE, _ = _keypair("entra-key-1")


def _token(private_pem=PRIVATE, kid="entra-key-1", **overrides):
    """An app-only managed-identity token, v1.0 shaped (the IMDS default)."""
    claims = {
        "iss": V1_ISS,
        "tid": TENANT,
        "aud": AUDIENCE,
        "oid": OID,
        "appid": APPID,
        "sub": OID,
        "exp": int(time.time()) + 300,
        "iat": int(time.time()),
    }
    claims.update(overrides)
    claims = {k: v for k, v in claims.items() if v is not None}
    return jwt.encode(claims, private_pem, algorithm="RS256", headers={"kid": kid})


def _verifier(**kwargs):
    kwargs.setdefault("accepted_audiences", [AUDIENCE])
    v = get_workload_verifier("entra", **kwargs)
    v._keys = {"entra-key-1": PUBLIC}
    v._fetched_at = time.monotonic()
    return v


@pytest.fixture
def verifier():
    return _verifier()


def _serve_jwks(monkeypatch, handler):
    """Route the verifier's JWKS fetch to ``handler``; return the URLs requested.

    Patches ``httpx.AsyncClient`` so ``_fetch`` runs for real -- status handling,
    JSON parsing and key filtering included -- against an in-process transport.
    """
    requested = []
    real_client = httpx.AsyncClient

    def record(request):
        requested.append(str(request.url))
        return handler(request)

    def client(**kwargs):
        return real_client(transport=httpx.MockTransport(record), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", client)
    return requested


def _stale():
    """A `_fetched_at` older than the cache TTL.

    Relative to the clock rather than 0.0: `time.monotonic()` counts from boot
    on Linux, so on a freshly booted CI runner 0.0 is still within the TTL.
    """
    return time.monotonic() - JWKS_CACHE_TTL_SEC - 1


def _jwks(*keys):
    return lambda request: httpx.Response(200, json={"keys": list(keys)})


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------

def test_factory_returns_an_entra_verifier():
    v = get_workload_verifier("entra", accepted_audiences=[AUDIENCE])
    assert isinstance(v, EntraWorkloadVerifier)
    assert v.provider == "entra"


def test_unknown_provider_raises():
    with pytest.raises(ValueError, match="Unsupported workload identity provider"):
        get_workload_verifier("not-a-cloud", accepted_audiences=[AUDIENCE])


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------

async def test_managed_identity_token_yields_its_principal(verifier):
    principal = await verifier.verify(_token())

    assert principal.provider == "entra"
    assert principal.principal_id == OID
    assert principal.tenant_id == TENANT
    assert principal.client_id == APPID
    assert principal.issuer == V1_ISS


async def test_v2_token_is_accepted_and_reads_azp(verifier):
    principal = await verifier.verify(
        _token(iss=V2_ISS, appid=None, azp=APPID, idtyp="app")
    )
    assert principal.principal_id == OID
    assert principal.client_id == APPID


async def test_audience_may_be_a_list(verifier):
    principal = await verifier.verify(_token(aud=["something-else", AUDIENCE]))
    assert principal.principal_id == OID


async def test_claims_are_available_for_the_caller(verifier):
    principal = await verifier.verify(_token())
    assert principal.claims["tid"] == TENANT


# ---------------------------------------------------------------------------
# Tenants
# ---------------------------------------------------------------------------

async def test_any_tenant_verifies_and_is_reported(verifier):
    """No tenant is configured: trust is the caller's registration lookup."""
    principal = await verifier.verify(
        _token(tid=OTHER_TENANT, iss=f"https://sts.windows.net/{OTHER_TENANT}/")
    )
    assert principal.tenant_id == OTHER_TENANT


async def test_v2_issuer_of_another_tenant_verifies(verifier):
    principal = await verifier.verify(
        _token(
            tid=OTHER_TENANT,
            iss=f"https://login.microsoftonline.com/{OTHER_TENANT}/v2.0",
            idtyp="app",
        )
    )
    assert principal.tenant_id == OTHER_TENANT


async def test_issuer_of_another_tenant_than_tid_is_rejected(verifier):
    """The token must be issued by the tenant it claims to belong to.

    Entra signs every tenant with the same keys, so this is the check that
    stops a principal being reported under a tenant other than its issuer's.
    """
    token = _token(iss=f"https://sts.windows.net/{OTHER_TENANT}/")
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.verify(token)


async def test_tid_of_another_tenant_than_issuer_is_rejected(verifier):
    token = _token(tid=OTHER_TENANT)
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.verify(token)


async def test_non_entra_issuer_is_rejected(verifier):
    token = _token(iss="https://accounts.google.com")
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.verify(token)


async def test_missing_tid_is_rejected(verifier):
    token = _token(tid=None)
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.verify(token)


async def test_malformed_tid_is_rejected(verifier):
    tid = "common"
    token = _token(tid=tid, iss=f"https://sts.windows.net/{tid}/")
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.verify(token)


async def test_tid_with_trailing_newline_is_rejected(verifier):
    """`$` would accept this; the tid becomes a registration key, so it must not."""
    tid = TENANT + "\n"
    token = _token(tid=tid, iss=f"https://sts.windows.net/{tid}/")
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.verify(token)


async def test_missing_issuer_is_rejected(verifier):
    token = _token(iss=None)
    with pytest.raises(TokenVerificationError):
        await verifier.verify(token)


# ---------------------------------------------------------------------------
# Audience
# ---------------------------------------------------------------------------

async def test_token_for_another_resource_is_rejected(verifier):
    token = _token(aud="api://some-other-service")
    with pytest.raises(TokenVerificationError, match="not issued for this audience"):
        await verifier.verify(token)


async def test_graph_token_is_rejected(verifier):
    # The realistic mistake: a workload sends a token it already had.
    token = _token(aud="https://graph.microsoft.com")
    with pytest.raises(TokenVerificationError):
        await verifier.verify(token)


@pytest.mark.parametrize("aud", [123, [["x"]], {"aud": AUDIENCE}, [AUDIENCE, 5]])
async def test_malformed_audience_is_a_verification_error(verifier, aud):
    """A signed token with a non-string audience is a bad token, not a crash."""
    token = _token(aud=aud)
    with pytest.raises(TokenVerificationError, match="not issued for this audience"):
        await verifier.verify(token)


# ---------------------------------------------------------------------------
# App-only
# ---------------------------------------------------------------------------

async def test_delegated_token_is_rejected(verifier):
    token = _token(scp="user_impersonation")
    with pytest.raises(TokenVerificationError, match="user-delegated"):
        await verifier.verify(token)


async def test_user_identity_type_is_rejected(verifier):
    token = _token(idtyp="user")
    with pytest.raises(TokenVerificationError, match="not an application token"):
        await verifier.verify(token)


async def test_token_without_oid_is_rejected(verifier):
    token = _token(oid=None)
    with pytest.raises(TokenVerificationError, match="no object id"):
        await verifier.verify(token)


@pytest.mark.parametrize("oid", [123, ["a"], "not-a-guid", "", OID + "\n"])
async def test_malformed_oid_is_rejected(verifier, oid):
    """`principal_id` is the registration key; only a GUID string may become it."""
    token = _token(oid=oid)
    with pytest.raises(TokenVerificationError, match="no object id"):
        await verifier.verify(token)


async def test_app_only_can_be_relaxed_explicitly():
    v = _verifier(require_app_only=False)
    principal = await v.verify(_token(scp="user_impersonation"))
    assert principal.principal_id == OID


# ---------------------------------------------------------------------------
# Signature and expiry
# ---------------------------------------------------------------------------

async def test_forged_signature_is_rejected(verifier):
    token = _token(private_pem=OTHER_PRIVATE)
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.verify(token)


async def test_expired_token_is_rejected(verifier):
    token = _token(exp=int(time.time()) - 3600)
    with pytest.raises(TokenVerificationError):
        await verifier.verify(token)


async def test_malformed_token_is_rejected(verifier):
    with pytest.raises(TokenVerificationError, match="well-formed"):
        await verifier.verify("not-a-jwt")


def _ec_keypair(kid):
    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = ECAlgorithm.to_jwk(key.public_key(), as_dict=True)
    public_jwk.update(kid=kid, use="sig")
    return key, public_jwk


async def test_token_alg_must_match_the_keys_algorithm(verifier):
    """The header `alg` cannot pick an algorithm the referenced key doesn't use.

    ES256-signed, pointing at the published RSA kid: a bad token, not a crash.
    """
    ec_private, _ = _ec_keypair("ec-key")
    claims = jwt.decode(_token(), options={"verify_signature": False})
    token = jwt.encode(claims, ec_private, algorithm="ES256", headers={"kid": "entra-key-1"})
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.verify(token)


async def test_rsa_token_pointing_at_an_ec_key_is_rejected(verifier):
    _, ec_public = _ec_keypair("ec-key")
    verifier._keys["ec-key"] = ec_public
    token = _token(kid="ec-key")
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.verify(token)


async def test_other_rsa_algorithm_on_an_rs256_key_is_rejected(verifier):
    """Entra's RSA keys carry no `alg`, so they are RS256 keys; PS256 is refused."""
    claims = jwt.decode(_token(), options={"verify_signature": False})
    token = jwt.encode(claims, PRIVATE, algorithm="PS256", headers={"kid": "entra-key-1"})
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.verify(token)


async def test_unknown_kid_is_rejected_without_a_refetch_storm(verifier, monkeypatch):
    async def _never(self):
        raise AssertionError("rate limit should have suppressed the refetch")

    # Cache is warm and an attempt was just made, so an unknown kid must not
    # trigger another fetch — an unknown kid is what a forgery looks like.
    verifier._last_attempt = time.monotonic()
    monkeypatch.setattr(EntraWorkloadVerifier, "_fetch", _never)

    forged = jwt.encode(
        {"iss": V1_ISS, "tid": TENANT, "aud": AUDIENCE, "oid": OID,
         "exp": int(time.time()) + 300},
        PRIVATE, algorithm="RS256", headers={"kid": "unknown-kid"},
    )
    with pytest.raises(TokenVerificationError, match="unknown key"):
        await verifier.verify(forged)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

async def test_unconfigured_verifier_raises_its_own_error():
    v = EntraWorkloadVerifier(accepted_audiences=[])
    token = _token()
    with pytest.raises(IdentityNotConfiguredError):
        await v.verify(token)


def test_audiences_are_required_to_be_configured():
    assert not EntraWorkloadVerifier([]).configured
    assert EntraWorkloadVerifier([AUDIENCE]).configured


def test_jwks_is_the_tenant_independent_key_set():
    v = EntraWorkloadVerifier([AUDIENCE])
    assert v.jwks_url == "https://login.microsoftonline.com/common/discovery/v2.0/keys"


def test_issuers_are_derived_from_the_token_tid():
    v = EntraWorkloadVerifier([AUDIENCE])
    assert set(v._expected_issuers({"tid": TENANT})) == {V1_ISS, V2_ISS}


# ---------------------------------------------------------------------------
# JWKS fetch (runs the real HTTP path against an in-process transport)
# ---------------------------------------------------------------------------

async def test_cold_cache_fetches_the_common_jwks_and_verifies(monkeypatch):
    requested = _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = EntraWorkloadVerifier([AUDIENCE])

    principal = await v.verify(_token())

    assert principal.principal_id == OID
    assert requested == [DEFAULT_JWKS_URL]


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(503),
        httpx.Response(200, text="<html>sign in to the wifi</html>"),
        httpx.Response(200, json=[1, 2]),
        httpx.Response(200, json={"keys": "not-a-list"}),
        httpx.Response(200, json={"keys": []}),
        httpx.Response(200, json={"keys": [{**PUBLIC, "use": "enc"}]}),
        httpx.Response(200, json={"keys": [{k: v for k, v in PUBLIC.items() if k != "kid"}]}),
        httpx.Response(200, json={"keys": [{**PUBLIC, "kid": ["entra-key-1"]}]}),
    ],
    ids=[
        "non-2xx", "non-json", "non-object", "keys-not-list", "no-keys", "enc-only",
        "no-kid", "kid-not-string",
    ],
)
async def test_unusable_jwks_on_a_cold_cache_is_an_outage(monkeypatch, response):
    _serve_jwks(monkeypatch, lambda request: response)
    v = EntraWorkloadVerifier([AUDIENCE])

    token = _token()
    with pytest.raises(IdentityProviderUnavailableError):
        await v.verify(token)


async def test_encryption_keys_are_skipped_beside_signing_keys(monkeypatch):
    enc = {**PUBLIC, "kid": "enc-key", "use": "enc"}
    _serve_jwks(monkeypatch, _jwks(enc, PUBLIC))
    v = EntraWorkloadVerifier([AUDIENCE])

    await v.verify(_token())

    assert set(v._keys) == {"entra-key-1"}


@pytest.mark.parametrize("bad_kid", [["entra-key-1"], {"id": "entra-key-1"}, 7])
async def test_non_string_kid_is_skipped_beside_valid_keys(monkeypatch, bad_kid):
    """One malformed entry must not crash the fetch or discard the good keys."""
    requested = _serve_jwks(monkeypatch, _jwks({**PUBLIC, "kid": bad_kid}, PUBLIC))
    v = EntraWorkloadVerifier([AUDIENCE])

    principal = await v.verify(_token())

    assert principal.principal_id == OID
    assert set(v._keys) == {"entra-key-1"}
    assert len(requested) == 1


@pytest.mark.parametrize(
    "jwk",
    [
        {k: v for k, v in PUBLIC.items() if k != "kty"},
        {**PUBLIC, "kty": "XYZ"},
        {**PUBLIC, "n": "!!!"},
        {k: v for k, v in PUBLIC.items() if k != "n"},
        {**PUBLIC, "alg": ["RS256"]},
    ],
    ids=["no-kty", "unknown-kty", "bad-n", "no-n", "alg-list"],
)
async def test_malformed_key_data_is_a_verification_error(monkeypatch, jwk):
    """PyJWK raises InvalidKeyError here, which must not escape as a pyjwt error."""
    _serve_jwks(monkeypatch, _jwks(jwk))
    v = EntraWorkloadVerifier([AUDIENCE])

    token = _token()
    with pytest.raises(TokenVerificationError, match="unusable key"):
        await v.verify(token)


async def test_key_rotation_refetches_and_verifies(monkeypatch):
    """A token signed by a newly published key heals without a restart."""
    _, retired = _keypair("retired-key")
    requested = _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = _verifier()
    v._keys = {"retired-key": retired}  # warm, but only the old key

    principal = await v.verify(_token())

    assert principal.principal_id == OID
    assert len(requested) == 1
    assert "entra-key-1" in v._keys


async def test_expired_cache_is_refreshed(monkeypatch):
    requested = _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = _verifier()
    v._fetched_at = _stale()

    await v.verify(_token())

    assert len(requested) == 1
    assert v._fetched_at > 0.0


async def test_unknown_kid_on_a_cold_cache_is_a_bad_token(monkeypatch):
    requested = _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = EntraWorkloadVerifier([AUDIENCE])

    token = _token(kid="not-published")
    with pytest.raises(TokenVerificationError, match="unknown key"):
        await v.verify(token)
    assert len(requested) == 1


async def test_cold_cache_outage_does_not_become_a_fetch_storm(monkeypatch):
    """Callers queued behind a failed cold fetch fail fast instead of refetching."""
    requested = _serve_jwks(monkeypatch, lambda request: httpx.Response(503))
    v = EntraWorkloadVerifier([AUDIENCE])

    tokens = [_token() for _ in range(10)]
    results = await asyncio.gather(*(v.verify(t) for t in tokens), return_exceptions=True)

    assert all(isinstance(r, IdentityProviderUnavailableError) for r in results)
    assert len(requested) == 1


async def test_attempt_is_stamped_even_if_the_fetch_raises(monkeypatch):
    """The refetch interval must hold however the attempt ends."""
    attempts = 0

    async def _boom(self):
        nonlocal attempts
        attempts += 1
        raise RuntimeError("unexpected")

    monkeypatch.setattr(EntraWorkloadVerifier, "_fetch", _boom)
    v = EntraWorkloadVerifier([AUDIENCE])

    tokens = [_token() for _ in range(10)]
    results = await asyncio.gather(*(v.verify(t) for t in tokens), return_exceptions=True)

    assert attempts == 1
    assert sum(isinstance(r, IdentityProviderUnavailableError) for r in results) == 9


async def test_cold_cache_retries_once_the_interval_has_passed(monkeypatch):
    responses = [httpx.Response(503), httpx.Response(200, json={"keys": [PUBLIC]})]
    _serve_jwks(monkeypatch, lambda request: responses.pop(0))
    v = EntraWorkloadVerifier([AUDIENCE])

    token = _token()
    with pytest.raises(IdentityProviderUnavailableError):
        await v.verify(token)

    v._last_attempt -= JWKS_MIN_REFETCH_INTERVAL_SEC  # the interval elapses
    principal = await v.verify(token)
    assert principal.principal_id == OID


# ---------------------------------------------------------------------------
# Provider outage is not a bad token
# ---------------------------------------------------------------------------

async def test_unreachable_jwks_on_a_cold_cache_is_an_outage(monkeypatch):
    async def _fail(self):
        return None

    monkeypatch.setattr(EntraWorkloadVerifier, "_fetch", _fail)
    v = EntraWorkloadVerifier([AUDIENCE])

    token = _token()
    with pytest.raises(IdentityProviderUnavailableError):
        await v.verify(token)


async def test_cached_keys_survive_a_failed_refetch(verifier, monkeypatch):
    """A brief IdP outage must not fail requests we can already verify."""
    attempts = 0

    async def _fail(self):
        nonlocal attempts
        attempts += 1
        return None

    monkeypatch.setattr(EntraWorkloadVerifier, "_fetch", _fail)
    verifier._fetched_at = _stale()

    principal = await verifier.verify(_token())
    assert principal.principal_id == OID
    assert attempts == 1  # the refresh was tried, failed, and the cache served


async def test_close_is_safe(verifier):
    await verifier.close()
    async with verifier:
        pass
