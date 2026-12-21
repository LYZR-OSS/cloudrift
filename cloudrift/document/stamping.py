"""Opt-in timestamps and optimistic concurrency for Motor collections.

:func:`~cloudrift.document.get_mongodb` returns a raw Motor client and keeps
doing so. This module is a separate layer a service applies to its *own*
database handle when it wants every write to carry ``created_at`` /
``updated_at`` without each call site remembering to set them::

    from cloudrift.document.stamping import StampedDatabase

    db = StampedDatabase(client["factory"])

    await db["agents"].insert_one({"name": "a"})                   # created_at, updated_at
    await db["agents"].update_one({"_id": oid}, {"$set": {"name": "b"}})   # updated_at
    await db["sessions"].update_one(
        {"session_id": sid}, {"$set": {"agent_id": a}}, upsert=True
    )                                                              # + created_at on insert only

Everything that is not a write (``find``, ``aggregate``, ``delete_*``,
``create_index``, ...) passes straight through to the Motor collection.

What the layer writes
---------------------

* **Inserts** (``insert_one``, ``insert_many``, ``InsertOne``): ``created_at``
  if the document has none (so copies can keep their source's creation time),
  and ``updated_at`` set to now.
* **Updates** (``update_one``, ``update_many``, ``find_one_and_update``,
  ``UpdateOne``, ``UpdateMany``): ``$set: {updated_at: now}``. The layer owns
  this field: a stale ``updated_at`` copied into ``$set`` from an earlier read
  is overwritten. With ``upsert=True``, ``created_at`` goes in
  ``$setOnInsert``, so it is written once and never reset by a later upsert.
  Aggregation-pipeline updates get a trailing ``$set`` stage instead.
* **Replacements** (``replace_one``, ``find_one_and_replace``, ``ReplaceOne``):
  ``updated_at`` only. A replacement document replaces everything, and the
  layer cannot know the original ``created_at`` without a read, so **a
  replacement must carry ``created_at`` itself** or the document loses it.

A field the caller already writes through another operator (``$unset``,
``$currentDate``, ``$setOnInsert``, ...) is left alone, because adding a second
write to the same path is a server error.

Optimistic concurrency
----------------------

A read-modify-write (read a document, change it in Python, write it back) loses
updates when two requests interleave: the later write silently erases the
earlier one. :class:`StampPolicy` can name a ``version`` field. Every write
through the layer then increments it (a version copied into ``$set`` from an
earlier read is dropped in favour of the increment, so it cannot pin the
version in place), and
:meth:`StampedCollection.update_one_if_version` applies an update only if the
document is still at the version that was read, raising
:class:`~cloudrift.core.exceptions.DocumentVersionConflictError` otherwise::

    db = StampedDatabase(client["factory"], overrides={
        "agents": StampPolicy(version="version"),
    })
    agent = await db["agents"].find_one({"_id": oid})
    ...
    await db["agents"].update_one_if_version(
        {"_id": oid}, {"$set": changes}, expected_version=agent.get("version")
    )

Documents written before versioning was enabled have no ``version`` field;
``expected_version=None`` matches them (a ``null`` equality match includes a
missing field), and their first versioned write sets the field to 1.

Who made the change
-------------------

A policy can also name ``created_by`` / ``updated_by`` fields. They follow
``created_at`` / ``updated_at`` exactly (inserts and upserts set both, updates
and replacements set ``updated_by``), and their value is the *actor* for the
current request: whatever the service put in :func:`set_actor` /
:func:`acting_as` (a user id, an API key id, ``"system:scheduler"``). It is a
context variable, so a service sets it once per request, in middleware or an
async dependency, and every write in that request, including background tasks
it starts, is attributed. With no actor set the layer writes ``None``, so
``updated_by`` never credits an earlier writer with a change they did not make::

    db = StampedDatabase(client["factory"], policy=StampPolicy(
        created_by="created_by", updated_by="updated_by"))

    with acting_as(user_id):
        await db["agents"].update_one({"_id": oid}, {"$set": {"name": "b"}})

Duplicate documents
-------------------

Two concurrent upserts with the same filter can both find nothing and both
insert. Only a unique index on the filter fields prevents that; once it exists,
the losing upsert fails with ``DuplicateKeyError`` instead. The layer retries
such an upsert once, which then matches the winner's document and updates it,
so callers see the upsert they asked for rather than an error. (MongoDB 4.2+
does this retry itself for simple equality filters; Cosmos DB and DocumentDB do
not document it, so the layer does not rely on it.) :func:`find_duplicates` lists the groups that already exist, which have
to be merged before the index can be built.

Retrying and observing
----------------------

:func:`retry_on_conflict` re-runs a read-modify-write that hit a version
conflict. Each version conflict and each upsert retry is logged on this
module's logger and, if the database was given an ``observer``, reported to it
as ``(event, collection_name)``; :class:`StampCounter` is a ready-made observer
that counts them, to show how often lost updates and duplicates were stopped.

Opting out
----------

Per collection, map its name to ``None`` in ``overrides`` (the handle is then
the raw Motor collection) or to a policy with other field names, such as
``StampPolicy(created="createdAt", updated="updatedAt")``. Per call, pass
``stamp=False``. The underlying collection is always reachable as
``.unstamped``.

This layer is async-only: it wraps Motor collections, not ``pymongo`` ones.
Bulk upserts that hit a duplicate key are not retried; the ``BulkWriteError``
reaches the caller.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections import Counter
from collections.abc import (
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
    Sequence,
)
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, TypeVar

from pymongo import DeleteMany, DeleteOne, InsertOne, ReplaceOne, UpdateMany, UpdateOne
from pymongo.errors import DuplicateKeyError

from cloudrift.core.exceptions import DocumentVersionConflictError

__all__ = [
    "UPSERT_RETRY",
    "VERSION_CONFLICT",
    "DuplicateGroup",
    "StampCounter",
    "StampPolicy",
    "StampedCollection",
    "StampedDatabase",
    "acting_as",
    "current_actor",
    "find_duplicates",
    "reset_actor",
    "retry_on_conflict",
    "set_actor",
    "stamp_update",
    "utc_now",
]

logger = logging.getLogger(__name__)

Clock = Callable[[], datetime]
Observer = Callable[[str, str], None]
"""Called as ``observer(event, collection_name)``; see :data:`VERSION_CONFLICT`."""

T = TypeVar("T")

VERSION_CONFLICT = "version_conflict"
"""Event: a version-checked update was refused because another write landed first."""

UPSERT_RETRY = "upsert_retry"
"""Event: an upsert lost a race to insert the same key and was retried as an update."""


def utc_now() -> datetime:
    """The default clock: a timezone-aware UTC ``datetime``."""
    return datetime.now(timezone.utc)


# -- who is writing ----------------------------------------------------------

_actor: ContextVar[Any] = ContextVar("cloudrift_document_actor", default=None)


def current_actor() -> Any:
    """The actor writes are attributed to in this context, or ``None``."""
    return _actor.get()


def set_actor(actor: Any) -> Token[Any]:
    """Attribute writes in the current context to ``actor``.

    For middleware: keep the returned token and pass it to :func:`reset_actor`
    when the request ends. ``actor`` is stored as given, so it must be a value
    BSON can encode (a string, an ``ObjectId``, a small dict).
    """
    return _actor.set(actor)


def reset_actor(token: Token[Any]) -> None:
    """Undo the :func:`set_actor` call that returned ``token``."""
    _actor.reset(token)


@contextmanager
def acting_as(actor: Any) -> Iterator[None]:
    """Attribute writes inside the block to ``actor``."""
    token = _actor.set(actor)
    try:
        yield
    finally:
        _actor.reset(token)


class StampCounter:
    """An observer that counts events per collection.

    Pass one as ``StampedDatabase(..., observer=counter)`` and export
    :meth:`snapshot` from a health or metrics endpoint.
    """

    def __init__(self) -> None:
        self.counts: Counter[tuple[str, str]] = Counter()

    def __call__(self, event: str, collection: str) -> None:
        self.counts[(event, collection)] += 1

    def total(self, event: str, collection: str | None = None) -> int:
        return sum(
            n
            for (e, c), n in self.counts.items()
            if e == event and (collection is None or c == collection)
        )

    def snapshot(self) -> dict[str, dict[str, int]]:
        """``{event: {collection: count}}``."""
        out: dict[str, dict[str, int]] = {}
        for (event, collection), n in self.counts.items():
            out.setdefault(event, {})[collection] = n
        return out


@dataclass(frozen=True)
class StampPolicy:
    """Which fields the layer maintains on one collection.

    Set a field name to ``None`` to stop the layer writing that field.
    ``version``, ``created_by`` and ``updated_by`` are off by default: name a
    field to turn on optimistic concurrency, or attribution to the current
    actor (see :func:`set_actor`), for the collection.
    """

    created: str | None = "created_at"
    updated: str | None = "updated_at"
    version: str | None = None
    created_by: str | None = None
    updated_by: str | None = None


DEFAULT_POLICY = StampPolicy()


class StampedDatabase:
    """A database handle whose collections stamp every write.

    Wraps anything that hands out collections by item or attribute access: a
    Motor ``AsyncIOMotorDatabase``, or a proxy over one.

    Args:
        database: The database to wrap.
        policy: The policy for every collection not named in ``overrides``.
        overrides: Per-collection policy. ``None`` means "do not stamp this
            collection"; the raw collection is returned for it.
        clock: Returns "now". Defaults to :func:`utc_now`.
        observer: Called as ``observer(event, collection_name)`` on every
            version conflict and upsert retry, e.g. a :class:`StampCounter`.
            An observer that raises is logged and otherwise ignored.
        retry_duplicate_upserts: Retry, once, an upsert that fails with
            ``DuplicateKeyError`` (see the module docs). On by default.
    """

    def __init__(
        self,
        database: Any,
        *,
        policy: StampPolicy = DEFAULT_POLICY,
        overrides: Mapping[str, StampPolicy | None] | None = None,
        clock: Clock = utc_now,
        observer: Observer | None = None,
        retry_duplicate_upserts: bool = True,
    ) -> None:
        self._database = database
        self._policy = policy
        self._overrides = dict(overrides or {})
        self._clock = clock
        self._observer = observer
        self._retry_duplicate_upserts = retry_duplicate_upserts

    @property
    def unstamped(self) -> Any:
        """The wrapped database, without stamping."""
        return self._database

    def policy_for(self, name: str) -> StampPolicy | None:
        """The policy applied to collection ``name``, or ``None`` if unstamped."""
        return self._overrides.get(name, self._policy)

    def __getitem__(self, name: str) -> Any:
        return self._wrap(name, self._database[name])

    def get_collection(self, name: str, *args: Any, **kwargs: Any) -> Any:
        return self._wrap(name, self._database.get_collection(name, *args, **kwargs))

    def __getattr__(self, name: str) -> Any:
        # Only reached for names not set in __init__. Private names are never
        # collections, and refusing them avoids recursion before __init__ runs
        # (copy, pickle).
        if name.startswith("_"):
            raise AttributeError(name)
        attr = getattr(self._database, name)
        if _is_collection(attr):
            return self._wrap(name, attr)
        return attr

    def _wrap(self, name: str, collection: Any) -> Any:
        policy = self.policy_for(name)
        if policy is None:
            return collection
        return StampedCollection(
            collection,
            policy,
            clock=self._clock,
            observer=self._observer,
            retry_duplicate_upserts=self._retry_duplicate_upserts,
        )

    def __repr__(self) -> str:
        return f"StampedDatabase({self._database!r})"


class StampedCollection:
    """A Motor collection whose writes carry timestamps (and, optionally, a version).

    Write methods keep Motor's signatures and accept one extra keyword,
    ``stamp`` (default ``True``). Every other attribute is the wrapped
    collection's own.
    """

    def __init__(
        self,
        collection: Any,
        policy: StampPolicy = DEFAULT_POLICY,
        *,
        clock: Clock = utc_now,
        observer: Observer | None = None,
        retry_duplicate_upserts: bool = True,
    ) -> None:
        self._collection = collection
        self._policy = policy
        self._clock = clock
        self._observer = observer
        self._retry_duplicate_upserts = retry_duplicate_upserts

    @property
    def unstamped(self) -> Any:
        """The wrapped collection, without stamping."""
        return self._collection

    @property
    def policy(self) -> StampPolicy:
        return self._policy

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return getattr(self._collection, name)

    def __getitem__(self, name: str) -> StampedCollection:
        # Motor's sub-collection access (``coll["sub"]`` is "coll.sub").
        return self._like(self._collection[name])

    def with_options(self, *args: Any, **kwargs: Any) -> StampedCollection:
        return self._like(self._collection.with_options(*args, **kwargs))

    def _like(self, collection: Any) -> StampedCollection:
        return StampedCollection(
            collection,
            self._policy,
            clock=self._clock,
            observer=self._observer,
            retry_duplicate_upserts=self._retry_duplicate_upserts,
        )

    def __repr__(self) -> str:
        return f"StampedCollection({self._collection!r}, {self._policy!r})"

    # -- inserts ---------------------------------------------------------

    async def insert_one(self, document: Any, *args: Any, stamp: bool = True, **kwargs: Any):
        # Stamped in place, like Motor adding ``_id``: callers that read the
        # document back after inserting it see what was stored.
        if stamp:
            _stamp_new(document, self._policy, self._clock(), current_actor())
        return await self._collection.insert_one(document, *args, **kwargs)

    async def insert_many(
        self, documents: Iterable[Any], *args: Any, stamp: bool = True, **kwargs: Any
    ):
        if stamp:
            documents = list(documents)
            now, actor = self._clock(), current_actor()
            for document in documents:
                _stamp_new(document, self._policy, now, actor)
        return await self._collection.insert_many(documents, *args, **kwargs)

    # -- updates ---------------------------------------------------------

    async def update_one(
        self,
        filter: Any,
        update: Any,
        upsert: bool = False,
        *args: Any,
        stamp: bool = True,
        **kwargs: Any,
    ):
        if stamp:
            update = self._stamp_update(update, upsert=upsert)
        return await self._upsert_safely(
            upsert,
            kwargs,
            lambda: self._collection.update_one(filter, update, upsert, *args, **kwargs),
        )

    async def update_many(
        self,
        filter: Any,
        update: Any,
        upsert: bool = False,
        *args: Any,
        stamp: bool = True,
        **kwargs: Any,
    ):
        if stamp:
            update = self._stamp_update(update, upsert=upsert)
        return await self._upsert_safely(
            upsert,
            kwargs,
            lambda: self._collection.update_many(filter, update, upsert, *args, **kwargs),
        )

    async def find_one_and_update(
        self, filter: Any, update: Any, *args: Any, stamp: bool = True, **kwargs: Any
    ):
        # Motor's positional order after ``update`` is projection, sort, upsert.
        upsert = bool(kwargs.get("upsert", args[2] if len(args) > 2 else False))
        if stamp:
            update = self._stamp_update(update, upsert=upsert)
        return await self._upsert_safely(
            upsert,
            kwargs,
            lambda: self._collection.find_one_and_update(filter, update, *args, **kwargs),
        )

    async def update_one_if_version(
        self,
        filter: Mapping[str, Any],
        update: Any,
        expected_version: int | None,
        **kwargs: Any,
    ):
        """Apply ``update`` only if the document is still at ``expected_version``.

        Returns the ``UpdateResult``. If nothing matched because the document
        has moved on to another version, raises
        :class:`~cloudrift.core.exceptions.DocumentVersionConflictError`. If
        nothing matched because no document matches ``filter`` at all, returns
        the result (``matched_count == 0``) and leaves "not found" to the
        caller, as a plain ``update_one`` would.

        ``expected_version=None`` matches a document that has no version field
        yet, so documents written before versioning was enabled can be updated.
        Wrap the whole read-change-write in :func:`retry_on_conflict` to retry
        it against the newer document.
        """
        field = self._policy.version
        if not field:
            raise ValueError(
                "update_one_if_version needs a versioned collection: "
                "give it StampPolicy(version=...)"
            )
        if kwargs.get("upsert"):
            raise ValueError("a version-checked update cannot upsert")
        if any(_conflicts(key, field) for key in filter):
            raise ValueError(f"filter must not mention the version field {field!r}")

        result = await self.update_one({**filter, field: expected_version}, update, **kwargs)
        if result.matched_count == 0 and await self._collection.count_documents(filter, limit=1):
            self._emit(VERSION_CONFLICT)
            raise DocumentVersionConflictError(
                f"document matching {dict(filter)!r} is no longer at "
                f"{field}={expected_version!r}; re-read it and retry"
            )
        return result

    # -- replacements ----------------------------------------------------

    async def replace_one(
        self, filter: Any, replacement: Any, *args: Any, stamp: bool = True, **kwargs: Any
    ):
        # Motor's positional order after ``replacement`` starts with upsert.
        upsert = bool(kwargs.get("upsert", args[0] if args else False))
        if stamp:
            replacement = _stamp_replacement(
                replacement, self._policy, self._clock(), current_actor()
            )
        return await self._upsert_safely(
            upsert,
            kwargs,
            lambda: self._collection.replace_one(filter, replacement, *args, **kwargs),
        )

    async def find_one_and_replace(
        self, filter: Any, replacement: Any, *args: Any, stamp: bool = True, **kwargs: Any
    ):
        # Motor's positional order after ``replacement`` is projection, sort, upsert.
        upsert = bool(kwargs.get("upsert", args[2] if len(args) > 2 else False))
        if stamp:
            replacement = _stamp_replacement(
                replacement, self._policy, self._clock(), current_actor()
            )
        return await self._upsert_safely(
            upsert,
            kwargs,
            lambda: self._collection.find_one_and_replace(filter, replacement, *args, **kwargs),
        )

    # -- bulk ------------------------------------------------------------

    async def bulk_write(
        self, requests: Iterable[Any], *args: Any, stamp: bool = True, **kwargs: Any
    ):
        """Stamp each operation, then hand the batch to Motor.

        The operation objects are stamped in place: pymongo keeps their
        document in ``_doc``, and rebuilding them would mean tracking every
        constructor argument across pymongo versions. Upserts in a batch are
        not retried on a duplicate key.
        """
        if stamp:
            now, actor = self._clock(), current_actor()
            requests = [self._stamp_request(request, now, actor) for request in requests]
        return await self._collection.bulk_write(requests, *args, **kwargs)

    def _stamp_request(self, request: Any, now: datetime, actor: Any) -> Any:
        if isinstance(request, InsertOne):
            _stamp_new(request._doc, self._policy, now, actor)
        elif isinstance(request, (UpdateOne, UpdateMany)):
            request._doc = stamp_update(
                request._doc, self._policy, now, upsert=bool(request._upsert), actor=actor
            )
        elif isinstance(request, ReplaceOne):
            request._doc = _stamp_replacement(request._doc, self._policy, now, actor)
        elif not isinstance(request, (DeleteOne, DeleteMany)):
            raise TypeError(
                f"cannot stamp bulk operation {type(request).__name__}; "
                "pass stamp=False to send it unchanged"
            )
        return request

    # -- plumbing --------------------------------------------------------

    def _stamp_update(self, update: Any, *, upsert: bool) -> Any:
        return stamp_update(
            update, self._policy, self._clock(), upsert=upsert, actor=current_actor()
        )

    async def _upsert_safely(
        self, upsert: bool, kwargs: Mapping[str, Any], send: Callable[[], Awaitable[Any]]
    ) -> Any:
        """Send a write; retry it once if it is an upsert that lost an insert race.

        A duplicate key on an upsert means another writer inserted the same key
        between this upsert's match and its insert, so nothing was written and
        the retry matches that document instead. If the duplicate came from some
        other unique index the retry fails the same way and that error is raised.
        Inside a transaction the error has already aborted the transaction, so
        there is nothing to retry and it is raised as is.
        """
        try:
            return await send()
        except DuplicateKeyError:
            in_transaction = getattr(kwargs.get("session"), "in_transaction", False)
            if not (upsert and self._retry_duplicate_upserts) or in_transaction:
                raise
            self._emit(UPSERT_RETRY)
            return await send()

    def _emit(self, event: str) -> None:
        name = getattr(self._collection, "name", None)
        name = name if isinstance(name, str) else "?"
        logger.info("%s on collection %s", event, name)
        if self._observer is None:
            return
        try:
            self._observer(event, name)
        except Exception:
            logger.exception("stamping observer failed on %s", event)


# -- duplicates and retries ----------------------------------------------------


@dataclass(frozen=True)
class DuplicateGroup:
    """Documents that share one value of the key fields."""

    key: dict[str, Any]
    count: int
    ids: list[Any]


async def find_duplicates(
    collection: Any,
    keys: Sequence[str],
    *,
    filter: Mapping[str, Any] | None = None,
    limit: int = 100,
    max_ids: int = 20,
    **aggregate_kwargs: Any,
) -> list[DuplicateGroup]:
    """List groups of documents that a unique index on ``keys`` would reject.

    Run it before creating the index: the build fails on the first duplicate,
    and the groups have to be merged or removed first. Largest groups come
    first; each lists up to ``max_ids`` of its ``_id`` values.

    A missing field and an explicit ``null`` count as the same value, as they do
    in a unique index. To check a *partial* index, pass its
    ``partialFilterExpression`` as ``filter``. Array fields are compared as whole
    arrays, whereas a unique index compares their elements, so overlaps between
    different arrays are not reported. Extra keyword arguments (e.g.
    ``allowDiskUse=True`` for a large collection) go to ``aggregate``.
    """
    if not keys:
        raise ValueError("find_duplicates needs at least one key field")
    # Field names inside an expression object may not contain dots, so the
    # group key uses positional names and is mapped back afterwards.
    names = {f"k{i}": key for i, key in enumerate(keys)}
    pipeline: list[dict[str, Any]] = []
    if filter:
        pipeline.append({"$match": dict(filter)})
    pipeline += [
        {
            "$group": {
                "_id": {n: {"$ifNull": ["$" + k, None]} for n, k in names.items()},
                "count": {"$sum": 1},
                "ids": {"$push": "$_id"},
            }
        },
        {"$match": {"count": {"$gt": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": limit},
        {"$project": {"count": 1, "ids": {"$slice": ["$ids", max_ids]}}},
    ]
    # No getattr(collection, "unstamped", ...) here: on a raw Motor collection
    # an unknown attribute is a sub-collection, never the default.
    groups = []
    async for row in collection.aggregate(pipeline, **aggregate_kwargs):
        key = {names[n]: value for n, value in row["_id"].items()}
        groups.append(DuplicateGroup(key=key, count=row["count"], ids=list(row["ids"])))
    return groups


async def retry_on_conflict(
    operation: Callable[[], Awaitable[T]],
    *,
    attempts: int = 3,
    backoff: float = 0.02,
) -> T:
    """Run ``operation`` again when it hits a version conflict.

    ``operation`` must do the *whole* read-modify-write: read the document,
    apply the change to what it just read, and write with
    :meth:`StampedCollection.update_one_if_version`. Retrying only the write
    would re-send the old changes over the newer document, which is the lost
    update this exists to prevent::

        async def rename():
            agent = await db["agents"].find_one({"_id": oid})
            await db["agents"].update_one_if_version(
                {"_id": oid}, {"$set": {"name": new_name}}, agent.get("version"))

        await retry_on_conflict(rename)

    Tries up to ``attempts`` times in total, sleeping a random fraction of
    ``backoff * 2**n`` seconds between tries so that colliding writers spread
    out, then raises the last
    :class:`~cloudrift.core.exceptions.DocumentVersionConflictError`. Any
    other exception propagates immediately.
    """
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    for attempt in range(1, attempts + 1):
        try:
            return await operation()
        except DocumentVersionConflictError:
            if attempt == attempts:
                logger.warning("version conflict persisted after %d attempts", attempts)
                raise
            await asyncio.sleep(random.uniform(0, backoff * 2 ** (attempt - 1)))
    raise AssertionError("unreachable")  # pragma: no cover


# -- the stamping rules ------------------------------------------------------


def stamp_update(
    update: Any,
    policy: StampPolicy,
    now: datetime,
    *,
    upsert: bool = False,
    actor: Any = None,
) -> Any:
    """Return ``update`` with the policy's fields added. Never mutates ``update``.

    An operator document gets ``$set`` / ``$setOnInsert`` / ``$inc`` entries;
    an aggregation pipeline gets one trailing ``$set`` stage. Anything else
    (an empty or replacement-style document) is returned unchanged for the
    driver to reject exactly as it would have. ``actor`` is the value for the
    policy's ``created_by`` / ``updated_by`` fields, if it names them.
    """
    if isinstance(update, list):
        return _stamp_pipeline(update, policy, now, upsert=upsert, actor=actor)
    if not isinstance(update, Mapping) or not update:
        return update
    if not all(isinstance(key, str) and key.startswith("$") for key in update):
        return update

    stamped = {
        op: dict(value) if isinstance(value, Mapping) else value for op, value in update.items()
    }

    # Fields the layer owns are overwritten in $set (a stale copy from an
    # earlier read must not survive) unless another operator writes them.
    for owned, value in ((policy.updated, now), (policy.updated_by, actor)):
        if owned and not _written_elsewhere(stamped, owned, besides="$set"):
            stamped.setdefault("$set", {})[owned] = value
    if upsert:
        for once, value in ((policy.created, now), (policy.created_by, actor)):
            if once and not _written_anywhere(stamped, once):
                stamped.setdefault("$setOnInsert", {})[once] = value
    if policy.version:
        # The layer owns the version as it owns updated_at. A read-modify-write
        # that $sets the whole document it read carries the *old* version; left
        # in, it would pin the version so a second concurrent writer's check
        # still passes, which is exactly the lost update versioning prevents.
        set_fields = stamped.get("$set")
        if isinstance(set_fields, dict):
            set_fields.pop(policy.version, None)
            if not set_fields:
                del stamped["$set"]
        if not _written_anywhere(stamped, policy.version):
            stamped.setdefault("$inc", {})[policy.version] = 1
    return stamped


def _stamp_pipeline(
    pipeline: list[Any], policy: StampPolicy, now: datetime, *, upsert: bool, actor: Any
) -> list[Any]:
    stage: dict[str, Any] = {}
    if policy.updated:
        stage[policy.updated] = now
    if policy.updated_by:
        # $literal: a string actor starting with "$" would otherwise be read
        # as a field path.
        stage[policy.updated_by] = {"$literal": actor}
    if upsert and policy.created:
        stage[policy.created] = {"$ifNull": ["$" + policy.created, now]}
    if upsert and policy.created_by:
        stage[policy.created_by] = {"$ifNull": ["$" + policy.created_by, {"$literal": actor}]}
    if policy.version:
        stage[policy.version] = {"$add": [{"$ifNull": ["$" + policy.version, 0]}, 1]}
    return [*pipeline, {"$set": stage}] if stage else list(pipeline)


def _stamp_new(document: Any, policy: StampPolicy, now: datetime, actor: Any = None) -> None:
    if not isinstance(document, MutableMapping):
        raise TypeError(
            f"cannot stamp a {type(document).__name__}; pass stamp=False to insert it unchanged"
        )
    if policy.created:
        document.setdefault(policy.created, now)
    if policy.updated:
        document[policy.updated] = now
    if policy.created_by:
        document.setdefault(policy.created_by, actor)
    if policy.updated_by:
        document[policy.updated_by] = actor
    if policy.version:
        document.setdefault(policy.version, 1)


def _stamp_replacement(
    replacement: Any, policy: StampPolicy, now: datetime, actor: Any = None
) -> Any:
    if not isinstance(replacement, Mapping):
        raise TypeError(
            f"cannot stamp a {type(replacement).__name__}; pass stamp=False to send it unchanged"
        )
    stamped = dict(replacement)
    if policy.updated:
        stamped[policy.updated] = now
    if policy.updated_by:
        stamped[policy.updated_by] = actor
    if policy.version:
        stamped[policy.version] = (stamped.get(policy.version) or 0) + 1
    return stamped


def _conflicts(key: str, path: str) -> bool:
    """Whether writing ``key`` and writing ``path`` in one update collide."""
    return key == path or key.startswith(path + ".") or path.startswith(key + ".")


def _written_anywhere(update: Mapping[str, Any], path: str) -> bool:
    return _written_elsewhere(update, path, besides=None)


def _written_elsewhere(update: Mapping[str, Any], path: str, *, besides: str | None) -> bool:
    """Whether any operator other than ``besides`` already writes ``path``.

    For the operator named by ``besides`` only an *exact* key counts as safe
    to overwrite; a parent or child path there (``$set: {"updated_at.x": ..}``)
    still counts as written, since overwriting it would collide.
    """
    for op, fields in update.items():
        if not isinstance(fields, Mapping):
            continue
        for key in fields:
            if not isinstance(key, str) or not _conflicts(key, path):
                continue
            if op == besides and key == path:
                continue
            return True
    return False


def _is_collection(value: Any) -> bool:
    return callable(getattr(value, "insert_one", None)) and callable(getattr(value, "find", None))
