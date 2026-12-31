# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/incremental_strategies/test_incremental_strategies.py
# SPDX-FileAttributionText: License: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/LICENSE
# SPDX-FileAttributionText: Notice: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/LICENSE#L189-L201
# SPDX-FileCopyrightText: Copyright 2024 dbt Labs, Inc.
# SPDX-FileCopyrightText: Portions Copyright 2026 LakeSail, Inc.
# SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

import pytest

from dbt.tests.adapter.simple_seed.test_seed import SeedConfigBase
from dbt.tests.util import check_relations_equal, run_dbt

from .fixtures import incremental_sql, merge_update_columns_sql
from .seeds import (
    expected_append_csv,
    expected_overwrite_csv,
    expected_partial_upsert_csv,
    expected_upsert_csv,
)


class TestIncrementalStrategies(SeedConfigBase):
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "expected_append.csv": expected_append_csv,
            "expected_overwrite.csv": expected_overwrite_csv,
            "expected_upsert.csv": expected_upsert_csv,
            "expected_partial_upsert.csv": expected_partial_upsert_csv,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "default_append.sql": "{{ config(materialized='incremental') }}" + incremental_sql,
            "append.sql": "{{ config(materialized='incremental', incremental_strategy='append') }}"
            + incremental_sql,
            "overwrite_all.sql": "{{ config(materialized='incremental', incremental_strategy='insert_overwrite') }}"
            + incremental_sql,
            "overwrite_partitions.sql": "{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by='id') }}"
            + incremental_sql,
            "merge_no_key.sql": "{{ config(materialized='incremental', incremental_strategy='merge') }}"
            + incremental_sql,
            "merge_unique_key.sql": "{{ config(materialized='incremental', incremental_strategy='merge', unique_key='id') }}"
            + incremental_sql,
            "merge_update_columns.sql": merge_update_columns_sql,
        }

    @pytest.mark.parametrize(
        "model,expected",
        [
            ("default_append", "expected_append"),
            ("append", "expected_append"),
            ("overwrite_all", "expected_overwrite"),
            ("overwrite_partitions", "expected_upsert"),
            pytest.param(
                "merge_no_key", "expected_append", marks=pytest.mark.skip_file_format("parquet")
            ),
            pytest.param(
                "merge_unique_key",
                "expected_upsert",
                marks=pytest.mark.skip_file_format("parquet"),
            ),
            pytest.param(
                "merge_update_columns",
                "expected_partial_upsert",
                marks=pytest.mark.skip_file_format("parquet"),
            ),
        ],
    )
    def test_incremental_strategy(self, project, model, expected):
        run_dbt(["seed", "-s", expected])
        run_dbt(["run", "-s", model])
        run_dbt(["run", "-s", model])
        check_relations_equal(project.adapter, [model, expected])


class TestOverwriteColumnOrder:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "reordered.sql": """
            {{ config(materialized='incremental', incremental_strategy='insert_overwrite') }}
            {% if is_incremental() %}
                select 200 as amount, 2 as id
            {% else %}
                select 1 as id, 100 as amount
            {% endif %}
        """
        }

    def test_overwrite_by_name(self, project):
        query = f"select id, amount from {project.test_schema}.reordered"
        run_dbt(["run"])
        assert project.run_sql(query, fetch="all") == [(1, 100)]
        run_dbt(["run"])
        assert project.run_sql(query, fetch="all") == [(2, 200)]


class TestBadStrategies:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "bad_file_format.sql": "{{ config(materialized='incremental', file_format='unknown') }} select 1",
            "bad_merge.sql": "{{ config(materialized='incremental', file_format='parquet', incremental_strategy='merge') }} select 1",
            "bad_strategy.sql": "{{ config(materialized='incremental', incremental_strategy='unknown') }} select 1",
        }

    def test_bad_strategies(self, project):
        results = run_dbt(["run"], expect_pass=False)
        assert len(results) == 3
        for result in results:
            assert result.status == "error"
            assert "Compilation Error in model" in result.message
