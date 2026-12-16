class CloudRiftError(Exception):
    """Base exception for all cloudrift errors."""


# Storage exceptions
class StorageError(CloudRiftError):
    """Base exception for storage operations."""


class ObjectNotFoundError(StorageError):
    """Raised when the requested object does not exist."""


class StoragePermissionError(StorageError):
    """Raised on storage access permission failures."""


# Messaging exceptions
class MessagingError(CloudRiftError):
    """Base exception for messaging operations."""


class QueueNotFoundError(MessagingError):
    """Raised when the target queue does not exist."""


class MessageSendError(MessagingError):
    """Raised when a message fails to send."""


class FeatureNotSupportedError(MessagingError):
    """Raised when the backend or queue type does not support the requested
    feature (e.g. per-message delay on SQS FIFO, receive-by-group on SQS)."""


# Document DB exceptions
class DocumentConnectionError(CloudRiftError):
    """Raised when a document database connection cannot be established."""


class DocumentVersionConflictError(CloudRiftError):
    """Raised by ``cloudrift.document.stamping`` when a version-checked update
    finds the document at a different version than the caller read: another
    write landed in between, and applying this one would silently erase it."""


# Cache exceptions
class CacheError(CloudRiftError):
    """Base exception for cache operations."""


class CacheConnectionError(CacheError):
    """Raised when a cache connection cannot be established."""


class CacheKeyNotFoundError(CacheError):
    """Raised when the requested key does not exist."""


# Secret exceptions
class SecretError(CloudRiftError):
    """Base exception for secret operations."""


class SecretNotFoundError(SecretError):
    """Raised when the requested secret does not exist."""


class SecretPermissionError(SecretError):
    """Raised on secret access permission failures."""


# SQL database exceptions
class SQLError(CloudRiftError):
    """Base exception for SQL database operations."""


class SQLConnectionError(SQLError):
    """Raised when a SQL database connection cannot be established."""


class SQLAuthError(SQLError):
    """Raised when SQL authentication / credential acquisition fails (e.g. an
    Azure AD access token or RDS IAM token could not be obtained)."""


# Crypto (KMS / Key Vault keys) exceptions
class CryptoError(CloudRiftError):
    """Base exception for cryptographic (KMS / Key Vault) operations."""


class CryptoKeyNotFoundError(CryptoError):
    """Raised when the referenced key does not exist or is unavailable."""


class CryptoPermissionError(CryptoError):
    """Raised on key access / crypto-operation permission failures."""


# Pub/Sub exceptions
class PubSubError(CloudRiftError):
    """Base exception for pub/sub operations."""


class TopicNotFoundError(PubSubError):
    """Raised when the target topic does not exist."""


class PublishError(PubSubError):
    """Raised when a message fails to publish."""


# Workload identity exceptions
class IdentityError(CloudRiftError):
    """Base exception for workload identity verification."""


class IdentityNotConfiguredError(IdentityError):
    """Raised when a token is validated without the values needed to do it
    safely (no accepted audiences, or no required roles)."""


class TokenVerificationError(IdentityError):
    """Raised when a token is invalid, expired, or fails the provider's rules.

    This is always the caller's problem. Kept distinct from
    IdentityProviderUnavailableError so a service can answer 401 for one and
    503 for the other rather than conflating a forged token with an outage."""


class MissingRoleError(TokenVerificationError):
    """Raised when a genuine token, issued for this audience, lacks a required
    role. A TokenVerificationError, so callers that don't care can catch that;
    kept apart so a service can answer 403 rather than 401."""


class IdentityProviderUnavailableError(IdentityError):
    """Raised when the provider's signing keys could not be fetched."""


# Email exceptions
class EmailError(CloudRiftError):
    """Base exception for email operations."""


class EmailSendError(EmailError):
    """Raised when an email fails to send."""


class RecipientRejectedError(EmailError):
    """Raised when one or more recipients are rejected by the provider."""


class SenderUnverifiedError(EmailError):
    """Raised when the From address or domain is not verified with the provider."""


class EmailThrottledError(EmailError):
    """Raised when the provider rate-limits the send."""


# Sandbox exceptions
class SandboxError(CloudRiftError):
    """Base exception for sandbox operations."""


class SandboxSessionNotFoundError(SandboxError):
    """Raised when the referenced sandbox session does not exist or has expired."""


class SandboxPermissionError(SandboxError):
    """Raised on sandbox access permission failures."""


class SandboxTransferError(SandboxError):
    """Raised when a file transfer in or out of a sandbox is incomplete or corrupt."""


# Function (serverless invoke) exceptions
class FunctionError(CloudRiftError):
    """Base exception for function invocation operations."""


class FunctionInvokeError(FunctionError):
    """Raised when an invocation fails for a reason with no more specific subclass."""


class FunctionNotFoundError(FunctionError):
    """Raised when the referenced function (or version/alias) does not exist."""


class FunctionPermissionError(FunctionError):
    """Raised when the caller is not allowed to invoke the function."""


class FunctionThrottledError(FunctionError):
    """Raised when the provider rejects the invocation due to concurrency or rate limits."""


class FunctionTimeoutError(FunctionError):
    """Raised when no response arrives within the invocation timeout.

    Only the wait is abandoned: a remote invocation (e.g. Lambda) keeps running
    server-side until it finishes or hits its own timeout, so retrying on this
    error may execute the function twice.
    """
