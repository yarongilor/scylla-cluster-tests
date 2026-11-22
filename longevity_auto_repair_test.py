#!/usr/bin/env python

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

import re
from collections import Counter

from longevity_test import LongevityTest
from sdcm.utils.cluster_config import ConfigScope, get_cluster_config
from sdcm.utils.tablets.common import AUTO_REPAIR_OPTION

# The topology coordinator logs one such line for each tablet that auto repair finished
AUTO_REPAIR_LOG_LINE = re.compile(
    r"Finished tablet repair .* tablet=(?P<table_id>[0-9a-f-]+):\d+ .* request_type=auto_repair"
)


class AutoRepairScopesLongevityTest(LongevityTest):
    def test_auto_repair_scopes(self):
        self.test_custom_time()

        # A repair nemesis stores auto_repair_enabled = false at CLUSTER scope for the time of its repair
        if self.db_cluster.nemesis_threads:
            self.db_cluster.stop_nemesis(timeout=1800)
        self.validate_auto_repair_scopes()

    def validate_auto_repair_scopes(self):
        """Check that auto repair ran on every tablet table where the stored scopes turn it on, and on no other."""
        node = self.db_cluster.data_nodes[0]
        with self.db_cluster.cql_connection_patient(node) as session:
            rows = session.execute(
                "SELECT DISTINCT table_id, keyspace_name, table_name, base_table FROM system.tablets"
            )
            # A CDC log or an LWT state table shares the tablets of its base table and is repaired with them
            tablet_tables = {
                str(row.table_id): f"{row.keyspace_name}.{row.table_name}" for row in rows if not row.base_table
            }

        # The number of tablets that auto repair finished, per table id. The coordinator moves between the nodes
        auto_repairs = Counter(
            AUTO_REPAIR_LOG_LINE.search(line)["table_id"]
            for db_node in self.db_cluster.nodes
            for line in db_node.follow_system_log(patterns=[AUTO_REPAIR_LOG_LINE], start_from_beginning=True)
        )

        results = {
            table: (
                get_cluster_config(node, AUTO_REPAIR_OPTION, ConfigScope.TABLE, table) == "true",
                auto_repairs[table_id],
            )
            for table_id, table in tablet_tables.items()
        }
        self.log.info("Tablet tables, as (auto repair is on, tablets that auto repair finished): %s", results)
        assert {enabled for enabled, _ in results.values()} == {True, False}, (
            f"The test needs tablet tables with auto repair on and tablet tables with it off: {results}"
        )
        for table, (enabled, finished) in results.items():
            assert enabled == bool(finished), (
                f"{AUTO_REPAIR_OPTION} is {'on' if enabled else 'off'} for {table} in the stored scopes, "
                f"but auto repair finished {finished} of its tablets"
            )
