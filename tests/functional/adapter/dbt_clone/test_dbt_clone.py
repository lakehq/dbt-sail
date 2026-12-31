# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/dbt_clone/test_dbt_clone.py
# Modified by dbt-sail contributors.

import pytest
from dbt.tests.adapter.dbt_clone.test_dbt_clone import BaseClonePossible


@pytest.mark.require_file_format("delta")
class TestClonePossible(BaseClonePossible):
    @pytest.fixture(autouse=True)
    def clean_up(self, project, other_schema):
        yield
        with project.adapter.connection_named("__test"):
            for schema in (f"{project.test_schema}_seeds", other_schema):
                relation = project.adapter.Relation.create(
                    database=project.database, schema=schema
                )
                project.adapter.drop_schema(relation)
