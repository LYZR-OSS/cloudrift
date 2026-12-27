"""Tests for the EKS workload identity verifier.

No network and no AWS credentials: a local RSA keypair stands in for the
cluster's signing key and is injected into the verifier's cache, as in the
Entra tests. The key cache and outage handling live in the base class and are
covered there; the cases repeated here show the EKS wiring uses them.

The properties worth protecting, in order of blast radius if one regressed:

  * a token from **another cluster** must not decode. Anyone can create a
    cluster and mint signed tokens for it, so the configured issuer and the
    keys fetched for it are the whole trust decision;
  * the pod's **AWS credential** (the IRSA or Pod Identity token) must not
    decode, or workloads end up handing a service the token that assumes their
    IAM role;
  * ``validate`` must still refuse to run without audiences, and must take an
    empty ``required_roles`` only from a provider that has no roles.
"""

import copy
import dataclasses
import json
import pickle
import time

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from cloudrift.core.exceptions import (
    IdentityNotConfiguredError,
    IdentityProviderUnavailableError,
    TokenVerificationError,
)
from cloudrift.identity import DecodedWorkloadToken, WorkloadPrincipal, get_workload_verifier
from cloudrift.identity.eks import EKSWorkloadVerifier

ISSUER = "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE"
OTHER_ISSUER = "https://oidc.eks.us-west-2.amazonaws.com/id/0THERD539D4633E53DE1B71CLUSTER"
JWKS_URL = ISSUER + "/keys"
AUDIENCE = "https://agents.example.com"
NAMESPACE = "payments"
SERVICE_ACCOUNT = "invoice-agent"
SUBJECT = f"system:serviceaccount:{NAMESPACE}:{SERVICE_ACCOUNT}"
KID = "eks-key-1"


def _keypair(kid):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    public_jwk = RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
    # EKS publishes `alg` on its keys, unlike Entra.
    public_jwk.update(kid=kid, use="sig", alg="RS256")
    return private_pem, public_jwk


PRIVATE, PUBLIC = _keypair(KID)
OTHER_PRIVATE, OTHER_PUBLIC = _keypair("other-cluster-key")
SAME_KID_PRIVATE, _ = _keypair(KID)


def _token(private_pem=PRIVATE, kid=KID, **overrides):
    """A pod-bound projected service account token, as the kubelet mounts it."""
    now = int(time.time())
    claims = {
        "aud": [AUDIENCE],
        "exp": now + 600,
        "iat": now,
        "nbf": now,
        "iss": ISSUER,
        "jti": "aed34954-b33a-4142-b1ec-389d6bbb4936",
        "kubernetes.io": {
            "namespace": NAMESPACE,
            "node": {
                "name": "ip-10-0-1-23.us-west-2.compute.internal",
                "uid": "646e7c5e-32d6-4d42-9dbd-e504e6cbe6b1",
            },
            "pod": {
                "name": "invoice-agent-6f4dfff6cb-76cv9",
                "uid": "5e0bd49b-f040-43b0-99b7-22765a53f7f3",
            },
            "serviceaccount": {
                "name": SERVICE_ACCOUNT,
                "uid": "14ee3fa4-a7e2-420f-9f9a-dbc4507c3798",
            },
        },
        "sub": SUBJECT,
    }
    claims.update(overrides)
    claims = {k: v for k, v in claims.items() if v is not None}
    return jwt.encode(claims, private_pem, algorithm="RS256", headers={"kid": kid})


def _validate(decoded, audiences=(AUDIENCE,), roles=()):
    return decoded.validate(audiences=list(audiences), required_roles=list(roles))


def _verifier(issuer=ISSUER, keys=None):
    v = get_workload_verifier("eks", issuer=issuer)
    v._keys = {KID: PUBLIC} if keys is None else keys
    v._fetched_at = time.monotonic()
    return v


@pytest.fixture
def verifier():
    return _verifier()


def _serve_jwks(monkeypatch, handler):
    """Route the verifier's JWKS fetch to ``handler``; return the URLs requested."""
    requested = []
    real_client = httpx.AsyncClient

    def record(request):
        requested.append(str(request.url))
        return handler(request)

    def client(**kwargs):
        return real_client(transport=httpx.MockTransport(record), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", client)
    return requested


def _jwks(*keys):
    return lambda request: httpx.Response(200, json={"keys": list(keys)})


# ---------------------------------------------------------------------------
# Factory and configuration
# ---------------------------------------------------------------------------


def test_factory_returns_an_eks_verifier():
    v = get_workload_verifier("eks", issuer=ISSUER)
    assert isinstance(v, EKSWorkloadVerifier)
    assert v.provider == "eks"
    assert v.issuer == ISSUER


def test_factory_requires_an_issuer():
    """There is no default cluster: an unpinned verifier would trust them all."""
    with pytest.raises(TypeError):
        get_workload_verifier("eks")


@pytest.mark.parametrize(
    "issuer",
    [
        "https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE",
        "https://oidc.eks.ap-southeast-7.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE",
        "https://oidc.eks.us-gov-west-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE",
        "https://oidc.eks.cn-north-1.amazonaws.com.cn/id/EXAMPLED539D4633E53DE1B71EXAMPLE",
    ],
    ids=["commercial", "two-digit-region", "govcloud", "china"],
)
def test_eks_issuers_are_accepted(issuer):
    v = EKSWorkloadVerifier(issuer)
    assert v.jwks_url == issuer + "/keys"


@pytest.mark.parametrize(
    "issuer",
    [
        "",
        None,
        5,
        ["https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE"],
        "oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE",
        "http://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE",
        "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE/",
        "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE\n",
        "https://oidc.eks.us-west-2.amazonaws.com/id/",
        "https://oidc.eks.us-west-2.amazonaws.com",
        "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE/keys",
        "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE?x=1",
        "https://oidc.eks.us-west-2.amazonaws.com/id/../../other",
        "https://oidc.eks.us-west-2.amazonaws.com:8443/id/EXAMPLE",
        "https://OIDC.EKS.us-west-2.amazonaws.com/id/EXAMPLE",
        # Someone else's host.
        "https://oidc.eks.us-west-2.amazonaws.com.example.net/id/EXAMPLE",
        "https://oidc.eks.us-west-2.amazonaws.com@example.net/id/EXAMPLE",
        "https://example.net/oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE",
        "https://oidc.eks.us-west-2.example.net/id/EXAMPLE",
        # Under amazonaws.com, but not the EKS endpoint: S3 answers DNS for all
        # three, as hosts of a bucket named `oidc.eks`.
        "https://oidc.eks.s3-us-west-2.amazonaws.com/id/EXAMPLE",
        "https://oidc.eks.s3-website-us-east-1.amazonaws.com/id/EXAMPLE",
        "https://oidc.eks.s3.us-west-2.amazonaws.com/id/EXAMPLE",
        # The dual-stack name serves the keys but is never an issuer.
        "https://oidc-eks.us-west-2.api.aws/id/EXAMPLE",
        # Self-managed IRSA: not EKS-hosted, so not this provider.
        "https://s3.us-west-2.amazonaws.com/my-oidc-bucket",
    ],
)
def test_an_issuer_that_is_not_an_eks_cluster_is_refused(issuer):
    with pytest.raises(ValueError, match="EKS cluster's OIDC issuer URL"):
        EKSWorkloadVerifier(issuer)


def test_keys_come_from_the_configured_cluster():
    v = EKSWorkloadVerifier(ISSUER)
    assert v.jwks_url == JWKS_URL
    # Whatever the token claims, only the configured cluster is expected.
    assert v._expected_issuers({"iss": OTHER_ISSUER}) == {ISSUER}


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


async def test_pod_bound_token_decodes_to_normalized_fields(verifier):
    decoded = await verifier.decode(_token())

    assert isinstance(decoded, DecodedWorkloadToken)
    assert not isinstance(decoded, WorkloadPrincipal)
    assert decoded.provider == "eks"
    assert decoded.issuer == ISSUER
    assert decoded.principal_id == SUBJECT
    assert decoded.audiences == {AUDIENCE}
    assert decoded.roles == frozenset()
    assert decoded.roles_supported is False
    assert decoded.tenant_id is None
    assert decoded.client_id is None
    assert decoded.version is None


async def test_token_not_bound_to_a_pod_decodes(verifier):
    """`kubectl create token` output: bound to the service account only."""
    bound_to_account = {
        "namespace": NAMESPACE,
        "serviceaccount": {"name": SERVICE_ACCOUNT, "uid": "14ee3fa4"},
    }
    decoded = await verifier.decode(_token(**{"kubernetes.io": bound_to_account}))
    assert decoded.principal_id == SUBJECT


async def test_token_without_the_kubernetes_claim_decodes(verifier):
    """Kubernetes does not document that claim, so nothing may depend on it."""
    decoded = await verifier.decode(_token(**{"kubernetes.io": None}))
    assert decoded.principal_id == SUBJECT


async def test_every_audience_is_reported(verifier):
    decoded = await verifier.decode(_token(aud=["https://other.example.com", AUDIENCE]))
    assert decoded.audiences == {"https://other.example.com", AUDIENCE}


async def test_bound_object_claims_are_available_for_the_caller(verifier):
    decoded = await verifier.decode(_token())
    assert decoded.claims["kubernetes.io"]["pod"]["name"] == "invoice-agent-6f4dfff6cb-76cv9"


@pytest.mark.parametrize(
    "subject",
    [
        "system:serviceaccount:default:default",
        "system:serviceaccount:payments:invoice.agent.v2",
        "system:serviceaccount:a:b",
        f"system:serviceaccount:{'n' * 63}:sa",
    ],
)
async def test_well_formed_subjects_become_the_principal_id(verifier, subject):
    decoded = await verifier.decode(_token(sub=subject))
    assert decoded.principal_id == subject


async def test_principal_and_claims_stay_serializable(verifier):
    """Callers log claims as JSON and cache or queue principals."""
    principal = _validate(await verifier.decode(_token()))
    assert json.loads(json.dumps(principal.claims))["sub"] == SUBJECT
    assert copy.deepcopy(principal) == principal
    assert pickle.loads(pickle.dumps(principal)) == principal
    assert dataclasses.asdict(principal)["roles_supported"] is False


async def test_principal_is_hashable_and_claims_do_not_affect_equality(verifier):
    principal = _validate(await verifier.decode(_token()))
    later = _validate(await verifier.decode(_token(iat=int(time.time()) - 5)))
    assert principal.claims["iat"] != later.claims["iat"]
    assert principal == later
    assert {principal, later} == {principal}


# ---------------------------------------------------------------------------
# Issuer: one cluster, exactly
# ---------------------------------------------------------------------------


async def test_token_naming_another_cluster_is_rejected(verifier):
    token = _token(iss=OTHER_ISSUER)
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.decode(token)


@pytest.mark.parametrize(
    "iss",
    [
        ISSUER + "/",
        ISSUER.lower(),
        ISSUER.replace("https://", "http://"),
        ISSUER.replace("us-west-2", "us-east-1"),
        "https://kubernetes.default.svc",
        "kubernetes/serviceaccount",
    ],
    ids=["trailing-slash", "other-case", "http", "other-region", "in-cluster", "legacy"],
)
async def test_issuer_must_match_the_configured_one_exactly(verifier, iss):
    token = _token(iss=iss)
    with pytest.raises(TokenVerificationError, match="unexpected issuer"):
        await verifier.decode(token)


async def test_token_signed_by_another_cluster_is_rejected(monkeypatch):
    """Genuinely signed by its own cluster, and worth nothing to this one."""
    requested = _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = _verifier()
    v._last_attempt = None

    token = _token(private_pem=OTHER_PRIVATE, kid="other-cluster-key", iss=OTHER_ISSUER)
    with pytest.raises(TokenVerificationError, match="unknown key"):
        await v.decode(token)
    # The key was looked for at this cluster, never at the one the token names.
    assert requested == [JWKS_URL]


async def test_other_clusters_token_claiming_this_issuer_is_rejected(monkeypatch):
    _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = _verifier()

    token = _token(private_pem=OTHER_PRIVATE, kid="other-cluster-key")
    with pytest.raises(TokenVerificationError, match="unknown key"):
        await v.decode(token)


async def test_two_clusters_keep_separate_keys(monkeypatch):
    """One verifier per cluster: each fetches its own keys and refuses the other's tokens."""

    def by_cluster(request):
        keys = PUBLIC if str(request.url) == JWKS_URL else OTHER_PUBLIC
        return httpx.Response(200, json={"keys": [keys]})

    requested = _serve_jwks(monkeypatch, by_cluster)
    here = EKSWorkloadVerifier(ISSUER)
    there = EKSWorkloadVerifier(OTHER_ISSUER)
    from_here = _token()
    from_there = _token(private_pem=OTHER_PRIVATE, kid="other-cluster-key", iss=OTHER_ISSUER)

    assert (await here.decode(from_here)).issuer == ISSUER
    assert (await there.decode(from_there)).issuer == OTHER_ISSUER
    assert requested == [JWKS_URL, OTHER_ISSUER + "/keys"]

    with pytest.raises(TokenVerificationError):
        await here.decode(from_there)
    with pytest.raises(TokenVerificationError):
        await there.decode(from_here)


# ---------------------------------------------------------------------------
# Subject
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "subject",
    [
        "",
        "invoice-agent",
        "system:serviceaccount:payments",
        "system:serviceaccount::invoice-agent",
        "system:serviceaccount:payments:",
        "system:serviceaccount:payments:invoice-agent:extra",
        "system:serviceaccount:Payments:invoice-agent",
        "system:serviceaccount:payments:invoice_agent",
        "system:serviceaccount:-payments:invoice-agent",
        "system:serviceaccount:payments.eu:invoice-agent",
        "system:serviceaccount:payments:invoice-agent.",
        f"system:serviceaccount:{'n' * 64}:sa",
        SUBJECT + "\n",
        " " + SUBJECT,
        "system:node:ip-10-0-1-23.us-west-2.compute.internal",
        "system:serviceaccounts:payments",
        "arn:aws:sts::123456789012:assumed-role/invoice-agent/session",
    ],
)
async def test_subject_must_be_a_service_account(verifier, subject):
    token = _token(sub=subject)
    with pytest.raises(TokenVerificationError, match="not a service account token"):
        await verifier.decode(token)


@pytest.mark.parametrize("subject", [5, [SUBJECT], {"sub": SUBJECT}])
async def test_non_string_subject_is_rejected(verifier, subject):
    token = _token(sub=subject)
    with pytest.raises(TokenVerificationError):
        await verifier.decode(token)


@pytest.mark.parametrize("claim", ["exp", "iat", "iss", "aud", "sub"])
async def test_required_claims_must_be_present(verifier, claim):
    """A legacy secret-based token has no `exp` or `aud`; it must not decode."""
    token = _token(**{claim: None})
    with pytest.raises(TokenVerificationError):
        await verifier.decode(token)


# ---------------------------------------------------------------------------
# The pod's AWS credential is not a token for this service
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("audience", ["sts.amazonaws.com", "pods.eks.amazonaws.com"])
async def test_the_pods_aws_credential_is_refused(verifier, audience):
    """The realistic mistake: a workload sends the token it already has mounted."""
    token = _token(aud=[audience])
    with pytest.raises(TokenVerificationError, match="credential for AWS"):
        await verifier.decode(token)


async def test_a_token_that_is_also_valid_at_sts_is_refused(verifier):
    """Listing this service beside STS does not make the token safe to hand over."""
    token = _token(aud=[AUDIENCE, "sts.amazonaws.com"])
    with pytest.raises(TokenVerificationError, match="credential for AWS"):
        await verifier.decode(token)


async def test_aws_credential_audience_as_a_bare_string_is_refused(verifier):
    token = _token(aud="sts.amazonaws.com")
    with pytest.raises(TokenVerificationError, match="credential for AWS"):
        await verifier.decode(token)


async def test_only_the_exact_aws_audiences_are_refused_at_decode(verifier):
    """Anything else is an ordinary foreign audience, which `validate` refuses."""
    decoded = await verifier.decode(_token(aud=["https://sts.amazonaws.com.example.net"]))
    with pytest.raises(TokenVerificationError, match="not issued for this audience"):
        _validate(decoded)


# ---------------------------------------------------------------------------
# validate: audience, and no roles to check
# ---------------------------------------------------------------------------


async def test_token_for_this_service_validates(verifier):
    principal = _validate(await verifier.decode(_token()))
    assert isinstance(principal, WorkloadPrincipal)
    assert principal.provider == "eks"
    assert principal.issuer == ISSUER
    assert principal.principal_id == SUBJECT


async def test_validated_principal_keeps_every_decoded_field(verifier):
    decoded = await verifier.decode(_token())
    principal = _validate(decoded)
    for f in dataclasses.fields(decoded):
        assert getattr(principal, f.name) == getattr(decoded, f.name)


async def test_the_pods_default_token_is_rejected(verifier):
    # The other realistic mistake: the token every pod has for its own API server.
    decoded = await verifier.decode(_token(aud=["https://kubernetes.default.svc"]))
    with pytest.raises(TokenVerificationError, match="not issued for this audience"):
        _validate(decoded)


@pytest.mark.parametrize("aud", [123, [["x"]], {"aud": AUDIENCE}, [AUDIENCE, 5]])
async def test_malformed_audience_fails_validation(verifier, aud):
    decoded = await verifier.decode(_token(aud=aud))
    assert decoded.audiences == frozenset()
    with pytest.raises(TokenVerificationError, match="not issued for this audience"):
        _validate(decoded)


@pytest.mark.parametrize("roles", [[], (), [""], ["  "], [None]])
async def test_empty_required_roles_are_accepted_from_a_provider_without_roles(verifier, roles):
    decoded = await verifier.decode(_token())
    principal = decoded.validate(audiences=[AUDIENCE], required_roles=roles)
    assert principal.roles == frozenset()
    assert principal.roles_supported is False


async def test_required_roles_cannot_be_asked_of_a_provider_without_roles(verifier):
    """No token could satisfy it, so it is configuration, not a caller lacking a role."""
    decoded = await verifier.decode(_token())
    with pytest.raises(IdentityNotConfiguredError, match="eks tokens carry no roles"):
        _validate(decoded, roles=["Agents.Invoke"])


async def test_a_roles_claim_on_the_token_changes_nothing(verifier):
    """Roles are never read from a service account token, whatever it holds."""
    decoded = await verifier.decode(_token(roles=["Agents.Invoke"]))
    assert decoded.roles == frozenset()
    with pytest.raises(IdentityNotConfiguredError):
        _validate(decoded, roles=["Agents.Invoke"])


@pytest.mark.parametrize("audiences", [[], [""], ["  "]])
async def test_validate_still_refuses_to_run_without_audiences(verifier, audiences):
    decoded = await verifier.decode(_token())
    with pytest.raises(IdentityNotConfiguredError, match="accepted audience"):
        _validate(decoded, audiences=audiences)


async def test_validate_arguments_stay_required_and_keyword_only(verifier):
    """`required_roles` has no default, so passing it empty is a stated choice."""
    decoded = await verifier.decode(_token())
    with pytest.raises(TypeError):
        decoded.validate(audiences=[AUDIENCE])
    with pytest.raises(TypeError):
        decoded.validate(required_roles=[])
    with pytest.raises(TypeError):
        decoded.validate([AUDIENCE], [])


async def test_a_bare_string_is_still_not_taken_as_a_list(verifier):
    decoded = await verifier.decode(_token())
    with pytest.raises(TypeError):
        decoded.validate(audiences=AUDIENCE, required_roles=[])
    with pytest.raises(TypeError):
        decoded.validate(audiences=[AUDIENCE], required_roles="")


def test_roles_are_supported_unless_a_provider_says_otherwise():
    """The base default: an empty `required_roles` stays a configuration error."""
    decoded = DecodedWorkloadToken(
        provider="some-provider",
        issuer="https://issuer.example.com",
        principal_id="workload-1",
        audiences=frozenset({AUDIENCE}),
    )
    assert decoded.roles_supported is True
    with pytest.raises(IdentityNotConfiguredError, match="at least one required role"):
        decoded.validate(audiences=[AUDIENCE], required_roles=[])


# ---------------------------------------------------------------------------
# Signature and keys
# ---------------------------------------------------------------------------


async def test_token_signed_by_a_different_key_with_the_same_kid_is_rejected(verifier):
    token = _token(private_pem=SAME_KID_PRIVATE)
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.decode(token)


async def test_expired_token_is_rejected(verifier):
    token = _token(exp=int(time.time()) - 3600, iat=int(time.time()) - 7200, nbf=None)
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.decode(token)


async def test_other_rsa_algorithm_on_the_clusters_rs256_key_is_rejected(verifier):
    claims = jwt.decode(_token(), options={"verify_signature": False})
    token = jwt.encode(claims, PRIVATE, algorithm="PS256", headers={"kid": KID})
    with pytest.raises(TokenVerificationError, match="invalid or expired"):
        await verifier.decode(token)


async def test_malformed_token_is_rejected(verifier):
    with pytest.raises(TokenVerificationError, match="well-formed"):
        await verifier.decode("not-a-jwt")


async def test_cold_cache_fetches_the_clusters_keys_and_verifies(monkeypatch):
    requested = _serve_jwks(monkeypatch, _jwks(PUBLIC))
    v = EKSWorkloadVerifier(ISSUER)

    decoded = await v.decode(_token())

    assert decoded.principal_id == SUBJECT
    assert requested == [JWKS_URL]


async def test_weekly_key_rotation_refetches_and_verifies(monkeypatch):
    """EKS rotates its signing key every seven days; that heals without a restart."""
    _, retired = _keypair("retired-key")
    requested = _serve_jwks(monkeypatch, _jwks(retired, PUBLIC))
    v = _verifier(keys={"retired-key": retired})

    decoded = await v.decode(_token())

    assert decoded.principal_id == SUBJECT
    assert requested == [JWKS_URL]
    assert set(v._keys) == {"retired-key", KID}


async def test_unknown_kid_is_rejected_without_a_refetch_storm(verifier, monkeypatch):
    """EKS throttles the endpoint, and an unknown kid is what a forgery looks like."""

    async def _never(self):
        raise AssertionError("rate limit should have suppressed the refetch")

    verifier._last_attempt = time.monotonic()
    monkeypatch.setattr(EKSWorkloadVerifier, "_fetch", _never)

    token = _token(kid="unknown-kid")
    with pytest.raises(TokenVerificationError, match="unknown key"):
        await verifier.decode(token)


async def test_unreachable_keys_on_a_cold_cache_is_an_outage(monkeypatch):
    """E.g. the issuer host not resolving inside a VPC: a 503, not a bad token."""

    def unreachable(request):
        raise httpx.ConnectError("Name or service not known")

    _serve_jwks(monkeypatch, unreachable)
    v = EKSWorkloadVerifier(ISSUER)

    token = _token()
    with pytest.raises(IdentityProviderUnavailableError, match="/keys"):
        await v.decode(token)


async def test_close_is_safe(verifier):
    await verifier.close()
    async with verifier:
        pass
