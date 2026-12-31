# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/test_get_columns_in_relation.py
# Modified by dbt-sail contributors.

import pytest

from dbt.tests.util import run_dbt, relation_from_name, check_relations_equal_with_relations


_MODEL_CHILD = "select 1"


_MODEL_PARENT = """
{% set cols = adapter.get_columns_in_relation(ref('child')) %}

select
    {% for col in cols %}
        {{ adapter.quote(col.column) }}{%- if not loop.last %},{{ '\n ' }}{% endif %}
    {% endfor %}
from {{ ref('child') }}
"""


class TestColumnsInRelation:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "child.sql": _MODEL_CHILD,
            "parent.sql": _MODEL_PARENT,
        }

    def test_get_columns_in_relation(self, project):
        run_dbt(["run"])
        child = relation_from_name(project.adapter, "child")
        parent = relation_from_name(project.adapter, "parent")
        check_relations_equal_with_relations(project.adapter, [child, parent])
