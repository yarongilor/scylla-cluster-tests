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

from sdcm.rest.remote_curl_client import RemoteCurlClient


class TaskManagerClient(RemoteCurlClient):
    def __init__(self, node: "BaseNode"):  # noqa: F821
        super().__init__(host="localhost:10000", endpoint="task_manager", node=node)

    def list_module_tasks(self, module: str, internal: bool = False) -> list[dict]:
        """List the tasks of a task manager module on the node. Internal tasks are listed only on request."""
        params = {"internal": "true"} if internal else {}
        result = self.run_remoter_curl(method="GET", path=f"list_module_tasks/{module}", params=params)
        return json.loads(result.stdout)

    def get_active_repair_tasks(self) -> list[dict]:
        """Return repair-module tasks in an active state on the node, internal ones included.

        Scylla Manager's "ensure no active repairs" guard checks the same listing without the internal
        tasks, so an empty result means that guard will pass. The repair task of an auto repair is
        internal since scylladb/scylladb#32540, and it is listed here so that a wait for in-flight
        repairs still sees it.
        """
        return [
            task
            for task in self.list_module_tasks("repair", internal=True)
            if task.get("state") in ("created", "running")
        ]
