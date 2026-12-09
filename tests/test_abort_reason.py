# SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for surfacing the transaction-abort reason on AbortedError.

The Dgraph server frames every abort as
``"<code>: Transaction has been aborted. Please retry. <detail>"`` on the gRPC ABORTED
status message, and drops the ``"<code>: "`` prefix when no published category fits. These
tests verify that the prefix is parsed into an ``AbortReason``, that the full message is
preserved, and that aborts from a server which reports no reason degrade gracefully to
``UNKNOWN``.
"""

from __future__ import annotations

import unittest

import pydgraph
from pydgraph import errors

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


if __name__ == "__main__":
    unittest.main()
