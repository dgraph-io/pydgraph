# SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for surfacing the transaction-abort reason on AbortedError.

The Dgraph server frames every abort as
``"<code>: Transaction has been aborted. Please retry. <detail>"`` on the gRPC ABORTED
status message, and drops the ``"<code>: "`` prefix when no published category fits. A
current server also names the category in a ``google.rpc.ErrorInfo`` detail on the status.
These tests verify that the detail is read when there is one, that the prefix is parsed
into an ``AbortReason`` otherwise, that the full message is preserved, and that aborts
from a server which reports no reason degrade gracefully to ``UNKNOWN``.
"""

from __future__ import annotations

import json
import pickle
import unittest
from collections.abc import Iterator
from concurrent import futures
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import any_pb2
from google.protobuf.message import Message
from google.rpc import error_details_pb2, status_pb2

import pydgraph
from pydgraph import errors, util
from pydgraph.async_txn import AsyncTxn
from pydgraph.proto import api_pb2, api_pb2_grpc
from pydgraph.txn import Txn

# The sentence a server without abort reasons sent for every abort. A current server still
# puts it in every abort message, so code that recognizes aborts by message text keeps working.
LEGACY_SENTENCE = "Transaction has been aborted. Please retry"

# Verbatim messages the server sends, as framed by abortReason() in
# dgraph/cmd/zero/oracle.go: "<category>: <legacy sentence>. <detail>". Kept literal rather
# than abbreviated so these fixtures stay a faithful record of the wire format: several
# contain colons of their own after the category prefix, which is exactly the case the
# parser has to get right. TestAbortVocabulary in dgraph/cmd/zero/oracle_reason_test.go pins
# the same set.
SERVER_CONFLICT = (
    "conflict: Transaction has been aborted. Please retry. Another transaction "
    "committed to one of the same keys. The conflicting key cannot be identified: it "
    "may be the data key written directly, or an index or count key derived from it. "
    "On an @upsert predicate the uid is excluded, so any two transactions writing the "
    "same value conflict"
)
SERVER_STALE_STARTTS = (
    "stale-startts: Transaction has been aborted. Please retry. Its start timestamp is "
    "older than the oldest timestamp Zero can still validate (Zero leader change, or its "
    "conflict map was trimmed at a snapshot)"
)
SERVER_MOVE_IN_FLIGHT = (
    "predicate-move: Transaction has been aborted. Please retry. Commits on predicate "
    "name are blocked due to predicate move"
)
SERVER_MOVE_COMPLETED = (
    "predicate-move: Transaction has been aborted. Please retry. Mutation done in group: "
    "1. Predicate name assigned to 2"
)

# Causes the server deliberately leaves uncategorized: it says what happened, but no
# published category fits, so it sends the legacy sentence and the detail with no prefix
# rather than implying a wrong remedy.
SERVER_PRE_ABORTED = (
    "Transaction has been aborted. Please retry. It was already aborted before this "
    "commit was decided, for example because a schema update or a drop-predicate "
    "cancelled pending transactions on a predicate it touched, the server aged it out "
    'after --limit "txn-abort-after" of idleness, or the client discarded it concurrently'
)
SERVER_TABLET_NIL = "Transaction has been aborted. Please retry. Tablet for name is nil"
SERVER_MALFORMED_KEY = (
    "Transaction has been aborted. Please retry. Unable to find group id in 1name"
)
SERVER_BAD_GROUP_ID = (
    "Transaction has been aborted. Please retry. unable to parse group id from x-0-name: "
    'strconv.ParseUint: parsing "x": invalid syntax'
)
SERVER_CTX_CANCELLED = "Transaction has been aborted. Please retry. context canceled"

SERVER_CATEGORIZED = (
    SERVER_CONFLICT,
    SERVER_STALE_STARTTS,
    SERVER_MOVE_IN_FLIGHT,
    SERVER_MOVE_COMPLETED,
)
SERVER_UNCATEGORIZED = (
    SERVER_PRE_ABORTED,
    SERVER_TABLET_NIL,
    SERVER_MALFORMED_KEY,
    SERVER_BAD_GROUP_ID,
    SERVER_CTX_CANCELLED,
)


class TestAbortReason(unittest.TestCase):
    # --- The three server-reported categories ---

    def test_conflict_reason(self) -> None:
        err = errors.AbortedError(SERVER_CONFLICT)
        assert err.reason == pydgraph.AbortReason.CONFLICT

    def test_predicate_move_reason(self) -> None:
        err = errors.AbortedError(SERVER_MOVE_IN_FLIGHT)
        assert err.reason == pydgraph.AbortReason.PREDICATE_MOVE

    def test_stale_startts_reason(self) -> None:
        err = errors.AbortedError(SERVER_STALE_STARTTS)
        assert err.reason == pydgraph.AbortReason.STALE_STARTTS

    # --- Only the first colon delimits the category ---

    def test_categories_parse_despite_embedded_colons(self) -> None:
        # The conflict detail contains "cannot be identified: it may be", and the
        # completed-move detail contains "group: 1". Splitting on the wrong colon would
        # misread both.
        assert SERVER_CONFLICT.count(":") > 1, "fixture must have >1 colon to be useful"
        assert SERVER_MOVE_COMPLETED.count(":") > 1

        assert (
            errors.AbortedError(SERVER_CONFLICT).reason == pydgraph.AbortReason.CONFLICT
        )
        assert (
            errors.AbortedError(SERVER_MOVE_COMPLETED).reason
            == pydgraph.AbortReason.PREDICATE_MOVE
        )

    # --- Full message preserved alongside the parsed reason ---

    def test_full_message_preserved(self) -> None:
        err = errors.AbortedError(SERVER_CONFLICT)
        # The complete human-readable message survives, including the detail explaining
        # which kinds of key could have collided.
        assert str(err) == SERVER_CONFLICT

    # --- Graceful degradation when no category is reported ---

    def test_legacy_message_degrades_to_unknown(self) -> None:
        # The default message (what pre-feature servers emit) has no category prefix.
        err = errors.AbortedError()
        assert err.reason == pydgraph.AbortReason.UNKNOWN

    def test_unrecognized_prefix_degrades_to_unknown(self) -> None:
        err = errors.AbortedError("something-else: not a known category")
        assert err.reason == pydgraph.AbortReason.UNKNOWN

    def test_uncategorized_server_causes_degrade_to_unknown(self) -> None:
        # A current server also sends aborts with no category, for causes no published
        # category fits. The message still explains what happened; only the
        # machine-readable code is absent. These are the real messages, not invented.
        for message in SERVER_UNCATEGORIZED:
            err = errors.AbortedError(message)
            assert err.reason == pydgraph.AbortReason.UNKNOWN, message
            assert str(err) == message, "the explanation must survive intact"

    def test_uncategorized_lookalikes_are_not_misparsed(self) -> None:
        # Every uncategorized abort opens with the exact sentence a pre-feature server sent
        # for every abort, and the malformed-group-id message carries a colon of its own.
        # Neither may be mistaken for a category: a false CONFLICT would tell a caller to
        # retry something that cannot succeed.
        for message in SERVER_UNCATEGORIZED:
            assert message.startswith(LEGACY_SENTENCE + ". "), message
            assert (
                errors.AbortedError(message).reason == pydgraph.AbortReason.UNKNOWN
            ), message

        assert ":" in SERVER_BAD_GROUP_ID
        assert (
            errors.AbortedError(SERVER_BAD_GROUP_ID).reason
            == pydgraph.AbortReason.UNKNOWN
        )

    def test_every_server_message_keeps_the_legacy_sentence(self) -> None:
        # The compatibility contract of the wire format: whatever the category, the
        # message still contains the sentence older servers sent, so code that recognizes
        # an abort by its text keeps recognizing it.
        for message in SERVER_CATEGORIZED:
            after_category = message.split(":", 1)[1].strip()
            assert after_category.startswith(LEGACY_SENTENCE + ". "), message
            assert LEGACY_SENTENCE in str(errors.AbortedError(message))
        for message in SERVER_UNCATEGORIZED:
            assert LEGACY_SENTENCE in str(errors.AbortedError(message))

    def test_default_message_is_the_legacy_sentence(self) -> None:
        # AbortedError() with no arguments must keep the message older code matches on.
        assert str(errors.AbortedError()) == LEGACY_SENTENCE

    # --- Parsing robustness ---

    def test_reason_is_case_insensitive_and_trimmed(self) -> None:
        assert (
            errors.AbortedError("CONFLICT: x").reason == pydgraph.AbortReason.CONFLICT
        )
        assert (
            errors.AbortedError("  predicate-move : y").reason
            == pydgraph.AbortReason.PREDICATE_MOVE
        )

    def test_reason_without_detail_still_parses(self) -> None:
        assert errors.AbortedError("conflict").reason == pydgraph.AbortReason.CONFLICT

    def test_parse_abort_reason_none_is_unknown(self) -> None:
        assert errors.parse_abort_reason(None) == pydgraph.AbortReason.UNKNOWN
        assert errors.parse_abort_reason("") == pydgraph.AbortReason.UNKNOWN

    # --- Explicit reason overrides parsing ---

    def test_explicit_reason_overrides_message(self) -> None:
        err = errors.AbortedError(
            "opaque message", reason=pydgraph.AbortReason.STALE_STARTTS
        )
        assert err.reason == pydgraph.AbortReason.STALE_STARTTS


# --- The category as an error detail ---


def category(reason: str, domain: str = errors.ABORT_ERROR_INFO_DOMAIN) -> Message:
    """The error detail a server with structured abort reasons attaches."""
    return error_details_pb2.ErrorInfo(reason=reason, domain=domain)


def status_details(code: grpc.StatusCode, message: str, *details: Message) -> bytes:
    """The serialized ``google.rpc.Status`` gRPC carries a call's error details in.

    A detail that is already an ``Any`` is added as it is, so a test can add one whose
    bytes do not decode.
    """
    status = status_pb2.Status(code=code.value[0], message=message)
    for detail in details:
        if isinstance(detail, any_pb2.Any):
            status.details.append(detail)
        else:
            status.details.add().Pack(detail)
    return status.SerializeToString()


# An Any that claims to be an ErrorInfo and is not one.
UNREADABLE_ERROR_INFO = any_pb2.Any(
    type_url="type.googleapis.com/google.rpc.ErrorInfo", value=b"\xff\xff\xff"
)


class FakeAbort(Exception):  # noqa: N818
    """Stands in for the gRPC error of an aborted call, sync or async.

    pydgraph reads a gRPC error by duck typing, so this needs only the three methods it
    calls. ``details`` are packed into a ``google.rpc.Status`` under the trailing-metadata
    key gRPC uses for it, which is how a real server's error details arrive.
    """

    def __init__(
        self,
        message: str,
        *details: Message,
        metadata: Any = None,
        code: grpc.StatusCode = grpc.StatusCode.ABORTED,
    ) -> None:
        super().__init__(message)
        self._message = message
        self._code = code
        self._metadata = metadata
        if details:
            self._metadata = (
                ("content-type", "application/grpc"),
                ("grpc-status-details-bin", status_details(code, message, *details)),
            )

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return self._message

    def trailing_metadata(self) -> Any:
        return self._metadata


CONFLICT = pydgraph.AbortReason.CONFLICT
PREDICATE_MOVE = pydgraph.AbortReason.PREDICATE_MOVE
STALE_STARTTS = pydgraph.AbortReason.STALE_STARTTS
UNKNOWN = pydgraph.AbortReason.UNKNOWN

# (name, the error the server returns, the reason pydgraph must report)
DETAIL_CASES = [
    ("detail, conflict", FakeAbort(SERVER_CONFLICT, category("conflict")), CONFLICT),
    (
        "detail, predicate move",
        FakeAbort(SERVER_MOVE_IN_FLIGHT, category("predicate-move")),
        PREDICATE_MOVE,
    ),
    (
        "detail, stale start ts",
        FakeAbort(SERVER_STALE_STARTTS, category("stale-startts")),
        STALE_STARTTS,
    ),
    (
        "detail, message without a prefix",
        FakeAbort(
            LEGACY_SENTENCE + ". Reworded by a later server", category("stale-startts")
        ),
        STALE_STARTTS,
    ),
    (
        "detail, message with another prefix",
        FakeAbort("predicate-move: " + LEGACY_SENTENCE, category("conflict")),
        CONFLICT,
    ),
    # A detail whose reason this client does not recognize: the prefix on the message decides.
    (
        "detail in a spelling this client does not know, known prefix",
        FakeAbort(SERVER_CONFLICT, category("CONFLICT")),
        CONFLICT,
    ),
    (
        "unrecognized reason before a recognized one",
        FakeAbort(
            "conflict: " + LEGACY_SENTENCE,
            category("LATER_SPELLING"),
            category("stale-startts"),
        ),
        STALE_STARTTS,
    ),
    # Neither the detail nor the prefix names a category this client knows.
    (
        "detail with a category this client does not know",
        FakeAbort(
            "predicate-unavailable: " + LEGACY_SENTENCE,
            category("predicate-unavailable"),
        ),
        UNKNOWN,
    ),
    (
        "detail from another domain is ignored",
        FakeAbort(
            "predicate-move: " + LEGACY_SENTENCE,
            category("conflict", domain="example.com"),
        ),
        PREDICATE_MOVE,
    ),
    (
        "detail after details of other kinds",
        FakeAbort(
            LEGACY_SENTENCE,
            error_details_pb2.RetryInfo(),
            category("QUOTA", domain="example.com"),
            category("conflict"),
        ),
        CONFLICT,
    ),
    (
        "details of other kinds only",
        FakeAbort(SERVER_STALE_STARTTS, error_details_pb2.RetryInfo()),
        STALE_STARTTS,
    ),
    # A server that predates the detail, or an error that carries no usable one.
    ("no trailing metadata", FakeAbort(SERVER_CONFLICT), CONFLICT),
    ("empty trailing metadata", FakeAbort(SERVER_CONFLICT, metadata=()), CONFLICT),
    (
        "other trailing metadata only",
        FakeAbort(SERVER_CONFLICT, metadata=(("x-request-id", "1"),)),
        CONFLICT,
    ),
    (
        "status details that do not decode",
        FakeAbort(
            SERVER_CONFLICT, metadata=(("grpc-status-details-bin", b"\xff\xff\xff"),)
        ),
        CONFLICT,
    ),
    (
        "status details that are not bytes",
        FakeAbort(SERVER_CONFLICT, metadata=(("grpc-status-details-bin", "text"),)),
        CONFLICT,
    ),
    (
        "an unreadable ErrorInfo only",
        FakeAbort(SERVER_STALE_STARTTS, UNREADABLE_ERROR_INFO),
        STALE_STARTTS,
    ),
    (
        "an unreadable ErrorInfo before a readable one",
        FakeAbort(
            "predicate-move: " + LEGACY_SENTENCE,
            UNREADABLE_ERROR_INFO,
            category("conflict"),
        ),
        CONFLICT,
    ),
    # FAILED_PRECONDITION is raised as AbortedError too, but the server attaches the
    # detail to ABORTED only, so the message keeps deciding.
    (
        "failed precondition ignores a detail",
        FakeAbort(
            "conflict: Transaction conflict",
            category("stale-startts"),
            code=grpc.StatusCode.FAILED_PRECONDITION,
        ),
        CONFLICT,
    ),
    ("uncategorized, no detail", FakeAbort(SERVER_TABLET_NIL), UNKNOWN),
    ("server without abort reasons", FakeAbort(LEGACY_SENTENCE), UNKNOWN),
]

# Every place pydgraph turns a gRPC error into an AbortedError.
RAISE_SITES = [
    ("Txn mutate", Txn._common_except_mutate),
    ("Txn commit", Txn._common_except_commit),
    ("AsyncTxn mutate", AsyncTxn._common_except_mutate),
    ("AsyncTxn commit", AsyncTxn._common_except_commit),
]


@pytest.mark.parametrize(
    ("error", "reason"),
    [pytest.param(error, reason, id=name) for name, error, reason in DETAIL_CASES],
)
@pytest.mark.parametrize(
    "site", [pytest.param(site, id=name) for name, site in RAISE_SITES]
)
def test_reason_at_every_raise_site(
    site: Any, error: FakeAbort, reason: pydgraph.AbortReason
) -> None:
    with pytest.raises(pydgraph.AbortedError) as caught:
        site(error)
    assert caught.value.reason == reason
    # The message is the server's, unchanged, whichever place the reason came from.
    assert str(caught.value) == error.details()


def test_primary_then_fallback() -> None:
    conflict_detail = FakeAbort(LEGACY_SENTENCE, category("conflict"))
    conflict_prefix = FakeAbort(SERVER_CONFLICT)
    later_reason = FakeAbort(SERVER_CONFLICT, category("later"))

    # The primary source alone: UNKNOWN whenever the detail does not name a known category.
    assert util.abort_reason_from_error_info(conflict_detail) == CONFLICT
    assert util.abort_reason_from_error_info(conflict_prefix) == UNKNOWN
    assert util.abort_reason_from_error_info(later_reason) == UNKNOWN
    assert util.abort_reason_from_error_info(ValueError("not a gRPC error")) == UNKNOWN
    assert util.abort_reason_from_error_info(None) == UNKNOWN

    # Both sources together: the prefix is used exactly when the primary source is UNKNOWN.
    assert util.abort_reason(conflict_detail) == CONFLICT
    assert util.abort_reason(conflict_prefix) == CONFLICT
    assert util.abort_reason(later_reason) == CONFLICT
    assert util.abort_reason(ValueError("not a gRPC error")) == UNKNOWN
    assert util.abort_reason(None) == UNKNOWN


# --- Real gRPC errors, not fakes ---

# The message has no prefix, so the reason can only come from the detail.
WIRE_MESSAGE = LEGACY_SENTENCE + ". Reworded by a later server"
WIRE_DETAILS = status_details(
    grpc.StatusCode.ABORTED, WIRE_MESSAGE, category("stale-startts")
)


def test_reason_from_a_real_async_error() -> None:
    error = grpc.aio.AioRpcError(
        grpc.StatusCode.ABORTED,
        grpc.aio.Metadata(),
        grpc.aio.Metadata(("grpc-status-details-bin", WIRE_DETAILS)),
        details=WIRE_MESSAGE,
        debug_error_string=None,
    )
    assert util.abort_reason(error) == STALE_STARTTS
    with pytest.raises(pydgraph.AbortedError) as caught:
        AsyncTxn._common_except_commit(error)
    assert caught.value.reason == STALE_STARTTS
    assert str(caught.value) == WIRE_MESSAGE


class AbortingDgraph(api_pb2_grpc.DgraphServicer):
    """An in-process server that accepts a mutation and aborts its commit as Dgraph does."""

    def Query(self, request: Any, context: Any) -> Any:  # noqa: ARG002
        return api_pb2.Response(txn=api_pb2.TxnContext(start_ts=1))

    def CommitOrAbort(self, request: Any, context: Any) -> Any:
        if request.aborted:  # a discard
            return request
        context.set_trailing_metadata((("grpc-status-details-bin", WIRE_DETAILS),))
        context.abort(grpc.StatusCode.ABORTED, WIRE_MESSAGE)
        return request


@pytest.fixture
def aborting_server() -> Iterator[str]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    # The type stubs mark every servicer method abstract, so a type checker rejects creating an
    # AbortingDgraph directly. At run time the generated base class answers UNIMPLEMENTED for the
    # methods this test does not override, which is all it needs.
    servicer_class: Any = AbortingDgraph
    api_pb2_grpc.add_DgraphServicer_to_server(servicer_class(), server)
    port = server.add_insecure_port("localhost:0")
    server.start()
    yield f"localhost:{port}"
    server.stop(grace=None)


def test_reason_crosses_the_wire_sync(aborting_server: str) -> None:
    stub = pydgraph.DgraphClientStub(aborting_server)
    try:
        txn = pydgraph.DgraphClient(stub).txn()
        txn.mutate(set_obj={"name": "a"})
        with pytest.raises(pydgraph.AbortedError) as caught:
            txn.commit()
    finally:
        stub.close()
    assert caught.value.reason == STALE_STARTTS
    assert str(caught.value) == WIRE_MESSAGE


async def test_reason_crosses_the_wire_async(aborting_server: str) -> None:
    stub = pydgraph.AsyncDgraphClientStub(aborting_server)
    try:
        txn = pydgraph.AsyncDgraphClient(stub).txn()
        await txn.mutate(set_obj={"name": "a"})
        with pytest.raises(pydgraph.AbortedError) as caught:
            await txn.commit()
    finally:
        await stub.close()
    assert caught.value.reason == STALE_STARTTS
    assert str(caught.value) == WIRE_MESSAGE


def test_reason_from_a_detail_survives_pickling() -> None:
    # Celery and multiprocessing pickle exceptions. The message here has no prefix, so
    # the reason can only have come from the detail.
    with pytest.raises(pydgraph.AbortedError) as caught:
        Txn._common_except_commit(FakeAbort(LEGACY_SENTENCE, category("stale-startts")))
    restored = pickle.loads(pickle.dumps(caught.value))  # noqa: S301
    assert isinstance(restored, pydgraph.AbortedError)
    assert restored.reason == STALE_STARTTS
    assert str(restored) == LEGACY_SENTENCE


def test_abort_reasons_match_the_server_table() -> None:
    """Checks this client's category strings against the server's.

    ``tests/abort_reasons.json`` is a copy of ``x/abort_reasons.json`` in dgraph-io/dgraph,
    which the server generates from its category table. Do not edit the copy: replace it
    with the server's file. This test then fails until every category in the file is an
    ``AbortReason`` value, and the other way round.

    The copy is refreshed by hand, so this test cannot notice that the server's file has
    moved on. A later upgrade is expected to close that gap: dgraph-io/dgraph#9867 moves
    the reason onto TxnContext in api.proto, and if it is an enum there, these values come
    from generated code.
    """
    table = json.loads(
        (Path(__file__).parent / "abort_reasons.json").read_text(encoding="utf-8")
    )
    categories = [row["category"] for row in table["categories"]]
    assert categories
    assert len(categories) == len(set(categories))

    for name in categories:
        # A category in the file is one this client names, in both places it reads it from.
        assert errors.abort_reason_from_category(name).value == name
        assert errors.parse_abort_reason(name + ": detail").value == name

    assert table["unknown"]["category"] == UNKNOWN.value
    assert table["unknown"]["category"] not in categories
    assert {*categories, table["unknown"]["category"]} == {
        reason.value for reason in pydgraph.AbortReason
    }
    assert table["domain"] == errors.ABORT_ERROR_INFO_DOMAIN


if __name__ == "__main__":
    unittest.main()
