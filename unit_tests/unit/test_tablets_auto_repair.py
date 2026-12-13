# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB

import json
from unittest.mock import MagicMock, call

import pytest
from cassandra import InvalidRequest

from sdcm.exceptions import KillNemesis
from sdcm.remote.libssh2_client import Result
from sdcm.utils.tablets.common import temporarily_disable_auto_repair

MODULE = "sdcm.utils.tablets.common"
DISABLE_STATEMENT = "ALTER CLUSTER WITH auto_repair_enabled = false"
RESTORE_STATEMENT = "ALTER CLUSTER WITH auto_repair_enabled = 'true'"
TASK_MANAGER_CURL = (
    'curl -v --retry 5 --retry-max-time 300 --connect-timeout 10 -X {} "http://localhost:10000/task_manager/{}"'
)
TABLET_TASKS = [
    {"task_id": "failed-auto-repair", "type": "auto_repair", "keyspace": "ks", "table": "t"},
    {"task_id": "manager-repair", "type": "user_repair", "keyspace": "ks", "table": "t"},
    {"task_id": "tablet-migration", "type": "migration", "keyspace": "ks", "table": "t"},
    {"task_id": "other-failed-auto-repair", "type": "auto_repair", "keyspace": "ks", "table": "t"},
]
# What the Scylla REST API answers: the listing of the tablets module, a successful abort, a refused abort
LISTED = Result(stdout=json.dumps(TABLET_TASKS), stderr="", exited=0)
ABORTED = Result(stdout="", stderr="", exited=0)
REFUSED = Result(stdout='{"message": "task with id failed-auto-repair not found", "code": 400}', stderr="", exited=0)
LIST_THEN_ABORT_BOTH_AUTO_REPAIRS = [
    call(TASK_MANAGER_CURL.format("GET", "list_module_tasks/tablets"), timeout=120, retry=0),
    call(TASK_MANAGER_CURL.format("POST", "abort_task/failed-auto-repair"), timeout=120, retry=0),
    call(TASK_MANAGER_CURL.format("POST", "abort_task/other-failed-auto-repair"), timeout=120, retry=0),
]


@pytest.fixture()
def cql_session():
    """CQL session that reads auto-repair as enabled at CLUSTER scope and records the statements sent."""
    session = MagicMock()
    session.execute.return_value.one.return_value = ("true",)
    return session


@pytest.fixture()
def node(cql_session, monkeypatch):
    """Node whose cluster hands out the CQL session; drain-wait is patched out (not under test here).

    Its Scylla REST API lists no tasks.
    """
    node = MagicMock()
    node.parent_cluster.cql_connection_patient.return_value.__enter__.return_value = cql_session
    node.remoter.run.return_value = Result(stdout="[]", stderr="", exited=0)
    monkeypatch.setattr(f"{MODULE}.wait_no_active_repair_tasks", lambda *args, **kwargs: True)
    return node


def test_temporarily_disable_auto_repair_disables_then_restores(node, cql_session):
    """Auto-repair must be off while the block runs and back on afterwards.

    A missed restore would leave the whole test running without auto-repair (SCT-905).
    """
    with temporarily_disable_auto_repair(node):
        cql_session.execute.assert_called_with(DISABLE_STATEMENT)
    cql_session.execute.assert_called_with(RESTORE_STATEMENT)


def test_temporarily_disable_auto_repair_restores_when_body_raises(node, cql_session):
    """A failing repair must not leave auto-repair disabled for the rest of the test."""
    with pytest.raises(ValueError, match="repair failed"), temporarily_disable_auto_repair(node):
        raise ValueError("repair failed")
    cql_session.execute.assert_called_with(RESTORE_STATEMENT)


def test_temporarily_disable_auto_repair_restores_when_killed_during_drain(node, cql_session, monkeypatch):
    """A nemesis killed while it waits for in-flight repairs must still restore auto-repair.

    The end of a test stops the nemesis thread with KillNemesis wherever it is, and the cluster
    would otherwise stay with auto-repair off.
    """
    monkeypatch.setattr(f"{MODULE}.wait_no_active_repair_tasks", MagicMock(side_effect=KillNemesis))
    with pytest.raises(KillNemesis):
        with temporarily_disable_auto_repair(node):
            pytest.fail("the repair must not start after a kill")
    cql_session.execute.assert_called_with(RESTORE_STATEMENT)


def test_temporarily_disable_auto_repair_aborts_leftover_auto_repair_requests(node):
    """Only the auto-repair requests left on tablets must be aborted, before the user repair starts.

    Scylla does not retry a failed auto repair while auto-repair is off, and refuses a user repair
    of its tablet (SCT-1952). A user repair request and a tablet migration must stay.
    """
    node.remoter.run.side_effect = [LISTED, ABORTED, ABORTED]
    with temporarily_disable_auto_repair(node):
        assert node.remoter.run.call_args_list == LIST_THEN_ABORT_BOTH_AUTO_REPAIRS


def test_temporarily_disable_auto_repair_goes_on_after_a_refused_abort(node, caplog):
    """A refused abort must be reported, and the next request must still be aborted.

    Scylla answers a refused abort with HTTP 400 and curl exits 0, so the refusal shows only in
    the body. A request that stays on its tablet makes the user repair fail (SCT-1952).
    """
    node.remoter.run.side_effect = [LISTED, REFUSED, ABORTED]
    with temporarily_disable_auto_repair(node):
        assert node.remoter.run.call_args_list == LIST_THEN_ABORT_BOTH_AUTO_REPAIRS
    assert (
        "Could not abort auto-repair request failed-auto-repair: Scylla refused to abort task"
        f" failed-auto-repair: {REFUSED.stdout}" in caplog.text
    )


def test_temporarily_disable_auto_repair_aborts_nothing_after_a_drain_timeout(node, monkeypatch):
    """A request whose repair may still run must stay.

    Its tablet is in a repair transition. The end of that transition removes the request that is
    on the tablet by then, so the user repair could end without running.
    """
    monkeypatch.setattr(f"{MODULE}.wait_no_active_repair_tasks", lambda *args, **kwargs: False)
    with temporarily_disable_auto_repair(node):
        node.remoter.run.assert_not_called()


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(None, id="nothing-stored"),
        pytest.param(("false",), id="already-disabled-or-nested-use"),
    ],
)
def test_temporarily_disable_auto_repair_noop(node, cql_session, row):
    """Nothing may be written or aborted when auto-repair is not enabled.

    A nested use would otherwise re-enable auto-repair on exit, under the outer repair. And an
    auto repair that SCT did not stop must not lose its requests.
    """
    cql_session.execute.return_value.one.return_value = row
    with temporarily_disable_auto_repair(node):
        pass
    cql_session.execute.assert_called_once()
    node.remoter.run.assert_not_called()


def test_temporarily_disable_auto_repair_noop_without_cluster_config(node, cql_session):
    """The repair must run with auto-repair left as is on releases without CQL cluster configuration.

    Master SCT still runs Manager jobs against such releases.
    """
    cql_session.execute.side_effect = InvalidRequest("unconfigured table scylla_clusters")
    with temporarily_disable_auto_repair(node):
        pass
    cql_session.execute.assert_called_once()
