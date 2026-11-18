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
from unittest.mock import MagicMock

import pytest

from sdcm.remote.libssh2_client import Result
from sdcm.rest.task_manager_client import TaskManagerClient

LISTED_TASKS = [
    {"task_id": "auto-repair", "state": "running"},
    {"task_id": "queued-repair", "state": "created"},
    {"task_id": "finished-repair", "state": "done"},
]


@pytest.fixture
def node():
    """Node whose Scylla REST API answers every request with LISTED_TASKS."""
    node = MagicMock()
    node.remoter.run.return_value = Result(stdout=json.dumps(LISTED_TASKS), stderr="", exited=0)
    return node


def test_get_active_repair_tasks_asks_for_internal_tasks(node):
    """An auto repair in flight must count as active.

    Its repair task is internal since scylladb/scylladb#32540. Without internal=true the wait for
    in-flight repairs ends while an auto repair still runs (SCT-1385).
    """
    active_tasks = TaskManagerClient(node).get_active_repair_tasks()

    node.remoter.run.assert_called_once_with(
        "curl -v --retry 5 --retry-max-time 300 --connect-timeout 10"
        ' -X GET "http://localhost:10000/task_manager/list_module_tasks/repair?internal=true"',
        timeout=120,
        retry=0,
    )
    assert active_tasks == LISTED_TASKS[:2]
