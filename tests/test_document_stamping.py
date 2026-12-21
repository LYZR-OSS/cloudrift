import asyncio
import logging
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from pymongo import DeleteOne, InsertOne, ReplaceOne, UpdateMany, UpdateOne
from pymongo.errors import DuplicateKeyError
from pymongo.operations import IndexModel

from cloudrift.core.exceptions import DocumentVersionConflictError
from cloudrift.document.stamping import (
    UPSERT_RETRY,
    VERSION_CONFLICT,
    DuplicateGroup,
    StampCounter,
    StampedCollection,
    StampedDatabase,
    StampPolicy,
    acting_as,
    current_actor,
    find_duplicates,
    reset_actor,
    retry_on_conflict,
    set_actor,
    stamp_update,
)

NOW = datetime(2026, 12, 16, 9, 30, tzinfo=timezone.utc)
EARLIER = datetime(2026, 1, 1, tzinfo=timezone.utc)


def clock():
    return NOW


class _RecordingCollection:
    """Stand-in for an AsyncIOMotorCollection that records every write."""

    def __init__(self, name="things", matched_count=1, exists=True):
        self.name = name
        self.calls = []
        self.matched_count = matched_count
        self.exists = exists

    def _record(self, method, *args, **kwargs):
        self.calls.append((method, args, kwargs))

    async def insert_one(self, document, *args, **kwargs):
        self._record("insert_one", document, *args, **kwargs)
        return SimpleNamespace(inserted_id="id-1")

    async def insert_many(self, documents, *args, **kwargs):
        self._record("insert_many", documents, *args, **kwargs)
        return SimpleNamespace(inserted_ids=["id-1"])

    async def update_one(self, filter, update, upsert=False, *args, **kwargs):
        self._record("update_one", filter, update, upsert, *args, **kwargs)
        return SimpleNamespace(matched_count=self.matched_count, modified_count=self.matched_count)

    async def update_many(self, filter, update, upsert=False, *args, **kwargs):
        self._record("update_many", filter, update, upsert, *args, **kwargs)
        return SimpleNamespace(matched_count=self.matched_count)

    async def find_one_and_update(self, filter, update, *args, **kwargs):
        self._record("find_one_and_update", filter, update, *args, **kwargs)
        return {"_id": "id-1"}

    async def replace_one(self, filter, replacement, *args, **kwargs):
        self._record("replace_one", filter, replacement, *args, **kwargs)
        return SimpleNamespace(matched_count=1)

    async def find_one_and_replace(self, filter, replacement, *args, **kwargs):
        self._record("find_one_and_replace", filter, replacement, *args, **kwargs)
        return {"_id": "id-1"}

    async def bulk_write(self, requests, *args, **kwargs):
        self._record("bulk_write", requests, *args, **kwargs)
        return SimpleNamespace(acknowledged=True)

    async def count_documents(self, filter, **kwargs):
        self._record("count_documents", filter, **kwargs)
        return 1 if self.exists else 0

    def find(self, *args, **kwargs):
        self._record("find", *args, **kwargs)
        return "cursor"

    def with_options(self, **kwargs):
        return _RecordingCollection(self.name)

    def __getitem__(self, name):
        return _RecordingCollection(f"{self.name}.{name}")

    @property
    def last(self):
        return self.calls[-1]


class _RecordingDatabase:
    """Stand-in for AsyncIOMotorDatabase: item and attribute access give collections."""

    def __init__(self):
        self.collections = {}

    def __getitem__(self, name):
        return self.collections.setdefault(name, _RecordingCollection(name))

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return self[name]

    def get_collection(self, name, **kwargs):
        return self[name]

    async def list_collection_names(self):
        return sorted(self.collections)


@pytest.fixture
def raw():
    return _RecordingCollection()


@pytest.fixture
def coll(raw):
    return StampedCollection(raw, clock=clock)


# -- inserts -------------------------------------------------------------------


async def test_insert_one_stamps_both_fields_in_place(coll, raw):
    doc = {"name": "a"}
    await coll.insert_one(doc)
    # In place, so a caller reading the document after insert sees what was stored.
    assert doc == {"name": "a", "created_at": NOW, "updated_at": NOW}
    assert raw.last[1][0] is doc


async def test_insert_keeps_a_supplied_created_at_but_owns_updated_at(coll):
    doc = {"created_at": EARLIER, "updated_at": EARLIER}
    await coll.insert_one(doc)
    assert doc["created_at"] == EARLIER
    assert doc["updated_at"] == NOW


async def test_insert_many_stamps_every_document_and_accepts_a_generator(coll, raw):
    await coll.insert_many({"n": i} for i in range(3))
    sent = raw.last[1][0]
    assert isinstance(sent, list)
    assert all(d["created_at"] == NOW and d["updated_at"] == NOW for d in sent)


async def test_insert_of_a_non_mapping_fails_loudly(coll):
    with pytest.raises(TypeError, match="stamp=False"):
        await coll.insert_one(("not", "a", "dict"))


# -- updates -------------------------------------------------------------------


async def test_update_sets_updated_at_and_does_not_touch_the_callers_dict(coll, raw):
    update = {"$set": {"name": "b"}}
    await coll.update_one({"_id": 1}, update)
    assert update == {"$set": {"name": "b"}}
    _, (_, sent, upsert), _ = raw.last
    assert sent == {"$set": {"name": "b", "updated_at": NOW}}
    assert upsert is False


async def test_plain_update_never_writes_created_at(coll, raw):
    await coll.update_one({"_id": 1}, {"$inc": {"n": 1}})
    sent = raw.last[1][1]
    assert sent == {"$inc": {"n": 1}, "$set": {"updated_at": NOW}}


async def test_upsert_puts_created_at_in_set_on_insert(coll, raw):
    await coll.update_one({"k": 1}, {"$set": {"v": 2}}, upsert=True)
    sent = raw.last[1][1]
    assert sent["$setOnInsert"] == {"created_at": NOW}
    assert sent["$set"] == {"v": 2, "updated_at": NOW}


async def test_upsert_passed_positionally_is_honoured(coll, raw):
    await coll.update_one({"k": 1}, {"$set": {"v": 2}}, True)
    assert raw.last[1][1]["$setOnInsert"] == {"created_at": NOW}
    assert raw.last[1][2] is True


async def test_stale_updated_at_copied_into_set_is_overwritten(coll, raw):
    # The read-modify-write pattern: the whole document, old updated_at and all.
    await coll.update_one({"_id": 1}, {"$set": {"name": "b", "updated_at": EARLIER}})
    assert raw.last[1][1]["$set"]["updated_at"] == NOW


async def test_field_written_by_another_operator_is_left_alone(coll, raw):
    await coll.update_one({"_id": 1}, {"$unset": {"updated_at": ""}})
    assert raw.last[1][1] == {"$unset": {"updated_at": ""}}

    await coll.update_one({"_id": 1}, {"$currentDate": {"updated_at": True}})
    assert raw.last[1][1] == {"$currentDate": {"updated_at": True}}


async def test_child_path_of_the_field_counts_as_written(coll, raw):
    # $set: {"updated_at": now} next to {"updated_at.by": ...} is a path conflict.
    await coll.update_one({"_id": 1}, {"$set": {"updated_at.by": "u"}})
    assert raw.last[1][1] == {"$set": {"updated_at.by": "u"}}


async def test_created_at_already_written_by_the_caller_is_not_duplicated(coll, raw):
    # Writing the same path in $set and $setOnInsert is a server error.
    await coll.update_one({"k": 1}, {"$set": {"created_at": EARLIER}}, upsert=True)
    sent = raw.last[1][1]
    assert "$setOnInsert" not in sent
    assert sent["$set"]["created_at"] == EARLIER


async def test_update_many_is_stamped(coll, raw):
    await coll.update_many({"org": "o"}, {"$set": {"flag": True}})
    assert raw.last[1][1]["$set"] == {"flag": True, "updated_at": NOW}


async def test_find_one_and_update_reads_upsert_from_kwargs_or_position(coll, raw):
    await coll.find_one_and_update({"k": 1}, {"$set": {"v": 1}}, upsert=True)
    assert raw.last[1][1]["$setOnInsert"] == {"created_at": NOW}

    await coll.find_one_and_update({"k": 1}, {"$set": {"v": 1}}, None, None, True)
    assert raw.last[1][1]["$setOnInsert"] == {"created_at": NOW}

    await coll.find_one_and_update({"k": 1}, {"$set": {"v": 1}})
    assert "$setOnInsert" not in raw.last[1][1]


async def test_pipeline_update_gets_a_trailing_set_stage(coll, raw):
    pipeline = [{"$set": {"n": {"$add": ["$n", 1]}}}]
    await coll.update_one({"_id": 1}, pipeline, upsert=True)
    sent = raw.last[1][1]
    assert sent[:-1] == pipeline
    assert sent[-1] == {
        "$set": {"updated_at": NOW, "created_at": {"$ifNull": ["$created_at", NOW]}}
    }
    assert len(pipeline) == 1  # caller's list untouched


def test_replacement_style_update_is_left_for_the_driver_to_reject():
    assert stamp_update({"name": "x"}, StampPolicy(), NOW) == {"name": "x"}
    assert stamp_update({}, StampPolicy(), NOW) == {}


async def test_stamp_false_sends_the_update_unchanged(coll, raw):
    update = {"$set": {"time_updated": EARLIER}}
    await coll.update_one({"_id": 1}, update, stamp=False)
    assert raw.last[1][1] is update


# -- replacements --------------------------------------------------------------


async def test_replace_sets_updated_at_only_and_copies(coll, raw):
    replacement = {"name": "r", "created_at": EARLIER}
    await coll.replace_one({"_id": 1}, replacement, upsert=True)
    sent = raw.last[1][1]
    assert sent == {"name": "r", "created_at": EARLIER, "updated_at": NOW}
    assert "updated_at" not in replacement


async def test_find_one_and_replace_is_stamped(coll, raw):
    await coll.find_one_and_replace({"_id": 1}, {"name": "r"})
    assert raw.last[1][1]["updated_at"] == NOW


# -- bulk ----------------------------------------------------------------------


async def test_bulk_write_stamps_each_operation_kind(coll, raw):
    ops = [
        InsertOne({"a": 1}),
        UpdateOne({"k": 1}, {"$set": {"v": 1}}, upsert=True),
        UpdateMany({"k": 2}, {"$set": {"v": 2}}),
        ReplaceOne({"k": 3}, {"v": 3}),
        DeleteOne({"k": 4}),
    ]
    await coll.bulk_write(ops)
    sent = raw.last[1][0]
    assert sent[0]._doc == {"a": 1, "created_at": NOW, "updated_at": NOW}
    assert sent[1]._doc == {
        "$set": {"v": 1, "updated_at": NOW},
        "$setOnInsert": {"created_at": NOW},
    }
    assert sent[2]._doc == {"$set": {"v": 2, "updated_at": NOW}}
    assert sent[3]._doc == {"v": 3, "updated_at": NOW}
    assert sent[4]._filter == {"k": 4}


async def test_bulk_write_rejects_an_operation_it_cannot_stamp(coll):
    with pytest.raises(TypeError, match="IndexModel"):
        await coll.bulk_write([IndexModel("k")])


def test_pymongo_still_keeps_bulk_documents_where_stamping_writes_them():
    # bulk_write stamps pymongo's private ``_doc`` / ``_upsert``; this pins them
    # so a pymongo upgrade that moves them fails here, not in a service.
    op = UpdateOne({"k": 1}, {"$set": {"v": 1}}, upsert=True)
    assert op._doc == {"$set": {"v": 1}} and op._upsert is True
    op._doc = {"$set": {}}
    assert InsertOne({"a": 1})._doc == {"a": 1}
    assert ReplaceOne({"k": 1}, {"v": 1})._doc == {"v": 1}


# -- policies ------------------------------------------------------------------


async def test_policy_can_rename_fields(raw):
    camel = StampedCollection(
        raw, StampPolicy(created="createdAt", updated="updatedAt"), clock=clock
    )
    doc = {}
    await camel.insert_one(doc)
    assert doc == {"createdAt": NOW, "updatedAt": NOW}


async def test_policy_can_drop_a_field(raw):
    no_created = StampedCollection(raw, StampPolicy(created=None), clock=clock)
    await no_created.update_one({"k": 1}, {"$set": {"v": 1}}, upsert=True)
    assert "$setOnInsert" not in raw.last[1][1]


# -- versioning ----------------------------------------------------------------


@pytest.fixture
def versioned(raw):
    return StampedCollection(raw, StampPolicy(version="version"), clock=clock)


async def test_versioned_insert_starts_at_one(versioned):
    doc = {}
    await versioned.insert_one(doc)
    assert doc["version"] == 1


async def test_every_versioned_update_increments(versioned, raw):
    await versioned.update_one({"_id": 1}, {"$set": {"v": 1}})
    assert raw.last[1][1]["$inc"] == {"version": 1}


async def test_stale_version_in_a_whole_document_set_is_replaced_by_an_increment(versioned, raw):
    # Read-modify-write: $set of the whole document read earlier, old version
    # included. Keeping it would pin the version and let a second writer through.
    update = {"$set": {"v": 1, "version": 3}}
    await versioned.update_one_if_version({"_id": 1}, update, 3)
    sent = raw.last[1][1]
    assert "version" not in sent["$set"]
    assert sent["$inc"] == {"version": 1}
    assert update == {"$set": {"v": 1, "version": 3}}  # caller's dict untouched


async def test_versioned_replace_moves_the_version_on(versioned, raw):
    await versioned.replace_one({"_id": 1}, {"v": 1, "version": 4})
    assert raw.last[1][1]["version"] == 5


async def test_update_if_version_adds_the_expected_version_to_the_filter(versioned, raw):
    result = await versioned.update_one_if_version({"_id": 1}, {"$set": {"v": 2}}, 3)
    assert result.matched_count == 1
    _, (filter, update, _), _ = raw.last
    assert filter == {"_id": 1, "version": 3}
    assert update["$inc"] == {"version": 1}


async def test_update_if_version_raises_when_another_write_got_there_first():
    raw = _RecordingCollection(matched_count=0, exists=True)
    versioned = StampedCollection(raw, StampPolicy(version="version"), clock=clock)
    with pytest.raises(DocumentVersionConflictError):
        await versioned.update_one_if_version({"_id": 1}, {"$set": {"v": 2}}, 3)


async def test_update_if_version_leaves_not_found_to_the_caller():
    raw = _RecordingCollection(matched_count=0, exists=False)
    versioned = StampedCollection(raw, StampPolicy(version="version"), clock=clock)
    result = await versioned.update_one_if_version({"_id": 1}, {"$set": {"v": 2}}, 3)
    assert result.matched_count == 0


async def test_update_if_version_none_matches_documents_without_a_version(versioned, raw):
    await versioned.update_one_if_version({"_id": 1}, {"$set": {"v": 2}}, None)
    assert raw.last[1][0] == {"_id": 1, "version": None}


async def test_update_if_version_refuses_misuse(coll, versioned):
    with pytest.raises(ValueError, match="versioned collection"):
        await coll.update_one_if_version({"_id": 1}, {"$set": {}}, 1)
    with pytest.raises(ValueError, match="cannot upsert"):
        await versioned.update_one_if_version({"_id": 1}, {"$set": {}}, 1, upsert=True)
    with pytest.raises(ValueError, match="must not mention"):
        await versioned.update_one_if_version({"version": 2}, {"$set": {}}, 1)


# -- database and pass-through -------------------------------------------------


async def test_database_wraps_collections_by_item_attribute_and_get_collection():
    db = StampedDatabase(_RecordingDatabase(), clock=clock)
    for handle in (db["a"], db.b, db.get_collection("c")):
        assert isinstance(handle, StampedCollection)
    doc = {}
    await db.agents.insert_one(doc)
    assert doc["created_at"] == NOW


async def test_database_overrides_rename_or_skip_per_collection():
    inner = _RecordingDatabase()
    db = StampedDatabase(
        inner,
        overrides={
            "credentials": StampPolicy(created="createdAt", updated="updatedAt"),
            "kb_parse_jobs": None,
        },
        clock=clock,
    )
    assert db["kb_parse_jobs"] is inner["kb_parse_jobs"]
    assert db.policy_for("credentials").created == "createdAt"
    assert db.policy_for("agents") == StampPolicy()


async def test_non_collection_database_attributes_pass_through():
    db = StampedDatabase(_RecordingDatabase(), clock=clock)
    db["x"]
    assert await db.list_collection_names() == ["x"]


def test_reads_and_other_methods_pass_straight_through(coll, raw):
    assert coll.find({"a": 1}) == "cursor"
    assert coll.name == "things"
    assert coll.unstamped is raw


def test_sub_collections_and_with_options_stay_stamped(coll):
    assert isinstance(coll["sub"], StampedCollection)
    assert isinstance(coll.with_options(), StampedCollection)


def test_private_attributes_are_not_forwarded(coll):
    with pytest.raises(AttributeError):
        coll._nope


# -- who made the change -------------------------------------------------------

BY = StampPolicy(created_by="created_by", updated_by="updated_by")


@pytest.fixture
def by_coll(raw):
    return StampedCollection(raw, BY, clock=clock)


async def test_actor_fields_are_off_by_default(coll, raw):
    with acting_as("user-1"):
        await coll.insert_one({"n": 1})
        await coll.update_one({"_id": 1}, {"$set": {"n": 2}}, upsert=True)
    assert "created_by" not in raw.calls[0][1][0]
    assert raw.last[1][1] == {
        "$set": {"n": 2, "updated_at": NOW},
        "$setOnInsert": {"created_at": NOW},
    }


async def test_insert_records_the_actor_and_keeps_a_supplied_creator(by_coll, raw):
    with acting_as("user-1"):
        fresh, copied = {"n": 1}, {"n": 2, "created_by": "user-0", "updated_by": "user-0"}
        await by_coll.insert_many([fresh, copied])
    assert fresh["created_by"] == fresh["updated_by"] == "user-1"
    assert copied["created_by"] == "user-0"
    assert copied["updated_by"] == "user-1"


async def test_upsert_sets_creator_once_and_update_overwrites_a_stale_updater(by_coll, raw):
    with acting_as("user-1"):
        await by_coll.update_one(
            {"k": 1}, {"$set": {"n": 1, "updated_by": "someone-earlier"}}, upsert=True
        )
    assert raw.last[1][1] == {
        "$set": {"n": 1, "updated_at": NOW, "updated_by": "user-1"},
        "$setOnInsert": {"created_at": NOW, "created_by": "user-1"},
    }


async def test_without_an_actor_updated_by_is_cleared_not_left_to_the_last_writer(by_coll, raw):
    assert current_actor() is None
    await by_coll.update_one({"k": 1}, {"$set": {"n": 1}})
    assert raw.last[1][1]["$set"]["updated_by"] is None


async def test_actor_field_written_by_another_operator_is_left_alone(by_coll, raw):
    with acting_as("user-1"):
        await by_coll.update_one({"k": 1}, {"$unset": {"updated_by": ""}})
    assert raw.last[1][1] == {"$unset": {"updated_by": ""}, "$set": {"updated_at": NOW}}


async def test_pipeline_update_writes_the_actor_as_a_literal(by_coll, raw):
    with acting_as("$not-a-field-path"):
        await by_coll.update_one({"k": 1}, [{"$set": {"n": 1}}], upsert=True)
    stage = raw.last[1][1][-1]["$set"]
    assert stage["updated_by"] == {"$literal": "$not-a-field-path"}
    assert stage["created_by"] == {"$ifNull": ["$created_by", {"$literal": "$not-a-field-path"}]}


async def test_replacement_and_bulk_record_the_actor(by_coll, raw):
    with acting_as("user-1"):
        await by_coll.replace_one({"k": 1}, {"k": 1})
        assert raw.last[1][1]["updated_by"] == "user-1"
        ops = [InsertOne({"k": 2}), UpdateOne({"k": 3}, {"$set": {"n": 1}}, upsert=True)]
        await by_coll.bulk_write(ops)
    assert ops[0]._doc["created_by"] == "user-1"
    assert ops[1]._doc["$setOnInsert"]["created_by"] == "user-1"


async def test_actor_is_per_task_so_concurrent_requests_do_not_mix(by_coll, raw):
    async def request(user):
        token = set_actor(user)  # what middleware does
        try:
            await asyncio.sleep(0)
            await by_coll.update_one({"user": user}, {"$set": {"n": 1}})
        finally:
            reset_actor(token)

    await asyncio.gather(*(request(f"user-{i}") for i in range(5)))
    written = {call[1][0]["user"]: call[1][1]["$set"]["updated_by"] for call in raw.calls}
    assert written == {f"user-{i}": f"user-{i}" for i in range(5)}
    assert current_actor() is None


# -- duplicate-key retries on upsert -------------------------------------------


class _RacingCollection(_RecordingCollection):
    """Fails the first ``failures`` writes with a duplicate key, like losing an insert race."""

    def __init__(self, failures=1, **kwargs):
        super().__init__(**kwargs)
        self.failures = failures

    def _record(self, method, *args, **kwargs):
        super()._record(method, *args, **kwargs)
        if self.failures:
            self.failures -= 1
            raise DuplicateKeyError("E11000 duplicate key error", 11000)


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.update_one({"k": 1}, {"$set": {"n": 1}}, upsert=True),
        lambda c: c.update_one({"k": 1}, {"$set": {"n": 1}}, True),
        lambda c: c.update_many({"k": 1}, {"$set": {"n": 1}}, upsert=True),
        lambda c: c.find_one_and_update({"k": 1}, {"$set": {"n": 1}}, upsert=True),
        lambda c: c.find_one_and_update({"k": 1}, {"$set": {"n": 1}}, None, None, True),
        lambda c: c.replace_one({"k": 1}, {"k": 1}, upsert=True),
        lambda c: c.replace_one({"k": 1}, {"k": 1}, True),
        lambda c: c.find_one_and_replace({"k": 1}, {"k": 1}, upsert=True),
    ],
)
async def test_an_upsert_that_loses_the_insert_race_is_retried_once(call):
    raw = _RacingCollection(failures=1)
    counter = StampCounter()
    coll = StampedCollection(raw, clock=clock, observer=counter)
    await call(coll)
    assert len(raw.calls) == 2
    first, second = raw.calls
    assert first == second  # same stamped write, sent again
    assert counter.snapshot() == {UPSERT_RETRY: {"things": 1}}


async def test_a_second_duplicate_key_is_raised():
    raw = _RacingCollection(failures=2)
    coll = StampedCollection(raw, clock=clock)
    with pytest.raises(DuplicateKeyError):
        await coll.update_one({"k": 1}, {"$set": {"n": 1}}, upsert=True)
    assert len(raw.calls) == 2


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.update_one({"k": 1}, {"$set": {"email": "taken"}}),
        lambda c: c.insert_one({"k": 1}),
        lambda c: c.replace_one({"k": 1}, {"k": 1}),
        lambda c: c.bulk_write([UpdateOne({"k": 1}, {"$set": {"n": 1}}, upsert=True)]),
    ],
)
async def test_duplicates_from_non_upserts_inserts_and_bulk_are_not_retried(call):
    raw = _RacingCollection(failures=1)
    with pytest.raises(DuplicateKeyError):
        await call(StampedCollection(raw, clock=clock))
    assert len(raw.calls) == 1


async def test_upsert_retry_can_be_turned_off():
    database = _RecordingDatabase()
    raw = database.collections["things"] = _RacingCollection(failures=1)
    db = StampedDatabase(database, clock=clock, retry_duplicate_upserts=False)
    with pytest.raises(DuplicateKeyError):
        await db.things.update_one({"k": 1}, {"$set": {"n": 1}}, upsert=True)
    assert len(raw.calls) == 1


async def test_upsert_inside_a_transaction_is_not_retried():
    raw = _RacingCollection(failures=1)
    session = SimpleNamespace(in_transaction=True)
    with pytest.raises(DuplicateKeyError):
        await StampedCollection(raw, clock=clock).update_one(
            {"k": 1}, {"$set": {"n": 1}}, upsert=True, session=session
        )
    assert len(raw.calls) == 1


# -- observing -----------------------------------------------------------------


async def test_version_conflicts_reach_the_observer_and_the_log(caplog):
    counter = StampCounter()
    raw = _RecordingCollection(matched_count=0, exists=True)
    coll = StampedCollection(raw, StampPolicy(version="v"), clock=clock, observer=counter)
    with caplog.at_level(logging.INFO, logger="cloudrift.document.stamping"):
        for _ in range(2):
            with pytest.raises(DocumentVersionConflictError):
                await coll.update_one_if_version({"_id": 1}, {"$set": {"n": 1}}, 3)
    assert counter.total(VERSION_CONFLICT) == 2
    assert counter.total(VERSION_CONFLICT, "things") == 2
    assert counter.total(VERSION_CONFLICT, "other") == 0
    assert "version_conflict on collection things" in caplog.text


async def test_an_observer_that_raises_does_not_break_the_write(caplog):
    def broken(event, collection):
        raise RuntimeError("metrics backend down")

    raw = _RacingCollection(failures=1)
    coll = StampedCollection(raw, clock=clock, observer=broken)
    result = await coll.update_one({"k": 1}, {"$set": {"n": 1}}, upsert=True)
    assert result.matched_count == 1
    assert "stamping observer failed" in caplog.text


async def test_observer_and_retry_setting_carry_to_derived_collections():
    counter = StampCounter()
    db = StampedDatabase(_RecordingDatabase(), clock=clock, observer=counter)
    derived = db["things"].with_options()["sub"]
    assert derived._observer is counter
    assert derived._retry_duplicate_upserts is True


# -- find_duplicates -----------------------------------------------------------


class _AggregatingCollection(_RecordingCollection):
    def __init__(self, rows, **kwargs):
        super().__init__(**kwargs)
        self.rows = rows

    def aggregate(self, pipeline, **kwargs):
        self._record("aggregate", pipeline, **kwargs)

        async def cursor():
            for row in self.rows:
                yield row

        return cursor()


async def test_find_duplicates_groups_like_a_unique_index_and_maps_keys_back():
    raw = _AggregatingCollection(
        rows=[{"_id": {"k0": "org-1", "k1": None}, "count": 3, "ids": ["a", "b", "c"]}]
    )
    groups = await find_duplicates(
        StampedCollection(raw, clock=clock),
        ["org_id", "meta.slug"],
        filter={"deleted": {"$ne": True}},
        max_ids=2,
        allowDiskUse=True,
    )
    assert groups == [
        DuplicateGroup(key={"org_id": "org-1", "meta.slug": None}, count=3, ids=["a", "b", "c"])
    ]
    _, (pipeline,), kwargs = raw.last
    assert kwargs == {"allowDiskUse": True}
    assert pipeline[0] == {"$match": {"deleted": {"$ne": True}}}
    # Missing and null are one value, as in a unique index; dotted paths are
    # renamed because expression field names may not contain dots.
    assert pipeline[1]["$group"]["_id"] == {
        "k0": {"$ifNull": ["$org_id", None]},
        "k1": {"$ifNull": ["$meta.slug", None]},
    }
    assert pipeline[-1] == {"$project": {"count": 1, "ids": {"$slice": ["$ids", 2]}}}


async def test_find_duplicates_needs_a_key():
    with pytest.raises(ValueError):
        await find_duplicates(_AggregatingCollection(rows=[]), [])


# -- retry_on_conflict ---------------------------------------------------------


def _conflicting(times, result="done"):
    calls = []

    async def operation():
        calls.append(1)
        if len(calls) <= times:
            raise DocumentVersionConflictError("moved on")
        return result

    return operation, calls


async def test_retry_on_conflict_reruns_until_the_write_lands():
    operation, calls = _conflicting(times=2)
    assert await retry_on_conflict(operation, attempts=3, backoff=0) == "done"
    assert len(calls) == 3


async def test_retry_on_conflict_gives_up_with_the_conflict(caplog):
    operation, calls = _conflicting(times=5)
    with pytest.raises(DocumentVersionConflictError):
        await retry_on_conflict(operation, attempts=3, backoff=0)
    assert len(calls) == 3
    assert "persisted after 3 attempts" in caplog.text


async def test_retry_on_conflict_does_not_retry_other_errors():
    calls = []

    async def operation():
        calls.append(1)
        raise KeyError("boom")

    with pytest.raises(KeyError):
        await retry_on_conflict(operation)
    assert len(calls) == 1


async def test_retry_on_conflict_needs_an_attempt():
    operation, _ = _conflicting(times=0)
    with pytest.raises(ValueError):
        await retry_on_conflict(operation, attempts=0)


async def test_find_duplicates_queries_a_raw_motor_collection_itself():
    # Motor answers any unknown attribute with a sub-collection, so probing a
    # raw collection for ``.unstamped`` would silently query "<name>.unstamped".
    class MotorLike(_AggregatingCollection):
        def __getattr__(self, name):
            return MotorLike(rows=[], name=f"{self.name}.{name}")

    raw = MotorLike(rows=[{"_id": {"k0": 1}, "count": 2, "ids": ["a", "b"]}])
    assert [g.count for g in await find_duplicates(raw, ["k"])] == [2]
