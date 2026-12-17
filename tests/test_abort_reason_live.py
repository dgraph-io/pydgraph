# SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Live cross-language end-to-end tests for the transaction-abort reason.

Unlike tests/test_abort_reason.py, which feeds synthetic messages into the parser, these
drive a real (locally patched) Dgraph cluster and prove that each abort category travels
all the way to AbortedError.reason:

- conflict        — two concurrent transactions write the same predicate/uid.
- stale-startts    — a transaction's start ts is invalidated by a Zero leader change; we
                     force that by restarting Zero (TEST_ZERO_CONTAINER) mid-transaction.
- predicate-move   — a predicate's tablet is moved to another group after a transaction
                     mutated it; the post-move commit is rejected. Requires a multi-group
                     cluster and the Zero admin HTTP endpoint (TEST_ZERO_HTTP).

These tests are opt-in. They run drop_all and, for the stale-startts case, restart Zero, so
they must only ever touch a cluster dedicated to them (tests/docker-compose.multigroup.yml),
never the ACL-enabled cluster the rest of the suite shares. They also need a server that
reports abort reasons (dgraph-io/dgraph#9747). Without TEST_ABORT_REASON_LIVE the whole
class is skipped, which is what happens in the default ``make test`` run. Once opted in, a
test whose own infrastructure is not configured is still skipped. Configure via env vars:

  TEST_ABORT_REASON_LIVE  set to "true" to run this file at all
  TEST_SERVER_ADDR   alpha gRPC (default localhost:9180)
  TEST_ZERO_HTTP     zero HTTP admin, e.g. localhost:6180 (enables predicate-move)
  TEST_ZERO_CONTAINER  docker/podman container name of Zero (enables stale-startts restart)
  TEST_ZERO_RESTART_CMD  shell command that restarts Zero (alternative to the container
                         name, e.g. for a manually-launched cluster)
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import unittest
import urllib.request

import grpc

import pydgraph

# The sentence every abort message carries, with or without a category in front of it.
LEGACY_SENTENCE = "Transaction has been aborted. Please retry"

ENABLED = os.getenv("TEST_ABORT_REASON_LIVE", "").strip().lower() == "true"
SERVER_ADDR = os.getenv("TEST_SERVER_ADDR", "localhost:9180")
ZERO_HTTP = os.getenv("TEST_ZERO_HTTP")
ZERO_CONTAINER = os.getenv("TEST_ZERO_CONTAINER")
ZERO_RESTART_CMD = os.getenv("TEST_ZERO_RESTART_CMD")
DOCKER = os.getenv("TEST_DOCKER_CMD", "docker")


def _restart_zero() -> None:
    if ZERO_RESTART_CMD:
        subprocess.run(ZERO_RESTART_CMD, shell=True, check=True, timeout=60)  # noqa: S602
    elif ZERO_CONTAINER:
        subprocess.run([DOCKER, "restart", ZERO_CONTAINER], check=True, timeout=60)  # noqa: S603
    else:
        raise RuntimeError(
            "set TEST_ZERO_CONTAINER or TEST_ZERO_RESTART_CMD to restart Zero"
        )


def _client() -> pydgraph.DgraphClient:
    return pydgraph.DgraphClient(pydgraph.DgraphClientStub(SERVER_ADDR))


def _is_starting_up(error: Exception) -> bool:
    """Whether error is what a cluster that is still starting returns.

    That is a connection that cannot be made yet, or an Alpha that answers but is not ready
    to serve. Anything else, such as a rejected login, is a real failure.
    """
    if isinstance(error, (pydgraph.RetriableError, pydgraph.ConnectionError)):
        return True
    code = getattr(error, "code", None)
    return callable(code) and code() == grpc.StatusCode.UNAVAILABLE


def _drop_all_when_ready(client: pydgraph.DgraphClient, timeout: float = 60.0) -> None:
    """Runs drop_all, waiting out a cluster that is still starting.

    ``docker compose up -d`` returns before the Alpha accepts requests, so the first call of
    a run can reach a cluster that is not up yet. Only that is retried, and only until the
    timeout; any other error is raised at once.
    """
    deadline = time.time() + timeout
    while True:
        # Bound the RPC by what is left of the budget, so a call the starting cluster never
        # answers cannot hang the test.
        rpc_timeout = max(deadline - time.time(), 1.0)
        try:
            client.alter(pydgraph.Operation(drop_all=True), timeout=rpc_timeout)
        except Exception as error:
            if not _is_starting_up(error) or time.time() >= deadline:
                raise
            time.sleep(1)
        else:
            return


def _await_commits_work(client: pydgraph.DgraphClient, timeout: float = 60.0) -> None:
    """Blocks until a brand-new transaction can mutate and commit.

    Used after restarting Zero. Zero having a leader again is not enough: until the
    Alpha's own membership view catches up it has no Zero connection, and a commit fails
    with a transport error rather than an abort. A transaction commits only once, so the
    stale one cannot be retried; a fresh transaction committing proves the Alpha can reach
    Zero again.
    """
    deadline = time.time() + timeout
    last_error: Exception | None = None
    while (remaining := deadline - time.time()) > 0:
        # Bound every RPC of an attempt, so one left pending by the restart fails the
        # attempt instead of hanging the test past its budget.
        rpc_timeout = min(remaining, 10.0)
        probe = client.txn()
        try:
            probe.mutate(set_obj={"probe": "after-zero-restart"}, timeout=rpc_timeout)
            probe.commit(timeout=rpc_timeout)
        except Exception as error:
            last_error = error
        else:
            return
        finally:
            try:
                probe.discard(timeout=rpc_timeout)
            except Exception:
                pass
        time.sleep(1)
    raise AssertionError(
        f"cluster did not accept commits within {timeout:.0f}s of restarting Zero"
    ) from last_error


def _zero_state() -> dict:
    with urllib.request.urlopen(f"http://{ZERO_HTTP}/state", timeout=5) as resp:
        return json.loads(resp.read().decode())


def _find_tablet(pred: str) -> tuple[str, str] | None:
    """Returns (group_id, tablet_key) for the given predicate, or None.

    Tablet keys are namespace-prefixed (e.g. "0-name"), so we match either the bare
    predicate or a "<ns>-<pred>" key.
    """
    for gid, group in _zero_state().get("groups", {}).items():
        for tablet in group.get("tablets") or {}:
            if tablet == pred or tablet.endswith("-" + pred):
                return gid, tablet
    return None


def _group_of(pred: str) -> str | None:
    found = _find_tablet(pred)
    return found[0] if found else None


def _move_tablet(pred: str, group: str) -> None:
    # moveTablet takes the bare predicate (namespace handled server-side), not the
    # namespace-prefixed tablet key that /state reports.
    url = f"http://{ZERO_HTTP}/moveTablet?tablet={pred}&group={group}"
    with urllib.request.urlopen(url, timeout=30) as resp:  # noqa: S310
        resp.read()


@unittest.skipUnless(
    ENABLED,
    "set TEST_ABORT_REASON_LIVE=true to run against a dedicated cluster "
    "(tests/docker-compose.multigroup.yml); these tests run drop_all",
)
class TestAbortReasonLive(unittest.TestCase):
    def setUp(self) -> None:
        self.client = _client()
        _drop_all_when_ready(self.client)

    def test_conflict_reports_conflict_reason(self) -> None:
        txn = self.client.txn()
        resp = txn.mutate(set_obj={"name": "Manish"})
        uid = next(iter(resp.uids.values()))

        txn2 = self.client.txn()
        txn2.mutate(set_obj={"uid": uid, "name": "Manish"})

        txn.commit()  # winner

        with self.assertRaises(pydgraph.AbortedError) as ctx:
            txn2.commit()
        assert ctx.exception.reason == pydgraph.AbortReason.CONFLICT
        assert f"conflict: {LEGACY_SENTENCE}" in str(ctx.exception)

    @unittest.skipUnless(
        ZERO_CONTAINER or ZERO_RESTART_CMD,
        "set TEST_ZERO_CONTAINER or TEST_ZERO_RESTART_CMD to restart Zero",
    )
    def test_stale_startts_reports_stale_reason(self) -> None:
        # Open a transaction so it gets a start ts that the restart will invalidate.
        txn = self.client.txn()
        txn.mutate(set_obj={"name": "Manish"})

        # Restart Zero; on coming back it renews its lease and advances startTxnTs past the
        # start ts above, making this transaction stale. Then wait until the cluster can
        # arbitrate commits again before committing the stale transaction, which can only
        # be attempted once.
        _restart_zero()
        _await_commits_work(self.client)

        with self.assertRaises(pydgraph.AbortedError) as ctx:
            txn.commit()
        assert ctx.exception.reason == pydgraph.AbortReason.STALE_STARTTS
        assert f"stale-startts: {LEGACY_SENTENCE}" in str(ctx.exception)

    @unittest.skipUnless(
        ZERO_HTTP, "set TEST_ZERO_HTTP and run a multi-group cluster for predicate-move"
    )
    def test_predicate_move_reports_predicate_move_reason(self) -> None:
        self.client.alter(pydgraph.Operation(schema="name: string @index(exact) ."))

        # Seed so the "name" tablet exists and settles on some group.
        seed = self.client.txn()
        seed.mutate(set_obj={"name": "seed"})
        seed.commit()
        time.sleep(1)

        src = _group_of("name")
        groups = sorted(_zero_state().get("groups", {}).keys())
        if src is None or len(groups) < 2:
            self.skipTest("need a multi-group cluster serving predicate 'name'")
        dst = next(g for g in groups if g != src)

        # Mutate "name" while it is on `src` (the txn's Preds will reference `src`), but
        # do not commit yet.
        txn = self.client.txn()
        txn.mutate(set_obj={"name": "Manish"})

        # Move the tablet to another group and wait for the move to complete.
        _move_tablet("name", dst)
        deadline = time.time() + 60
        while time.time() < deadline and _group_of("name") != dst:
            time.sleep(1)
        assert _group_of("name") == dst, "tablet move did not complete"

        # Committing now: the txn mutated on `src` but the tablet is on `dst`, so Zero's
        # checkPreds rejects the commit with the predicate-move category.
        with self.assertRaises(pydgraph.AbortedError) as ctx:
            txn.commit()
        assert ctx.exception.reason == pydgraph.AbortReason.PREDICATE_MOVE
        assert f"predicate-move: {LEGACY_SENTENCE}" in str(ctx.exception)


if __name__ == "__main__":
    unittest.main()
