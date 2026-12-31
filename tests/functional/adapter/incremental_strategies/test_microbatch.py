# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/incremental_strategies/test_microbatch.py
# SPDX-FileAttributionText: License: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/LICENSE
# SPDX-FileAttributionText: Notice: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/LICENSE#L189-L201
# SPDX-FileCopyrightText: Copyright 2024 dbt Labs, Inc.
# SPDX-FileCopyrightText: Portions Copyright 2026 LakeSail, Inc.
# SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

import pytest

from dbt.tests.adapter.incremental.test_incremental_microbatch import (
    BaseMicrobatch,
)


class TestMicrobatch(BaseMicrobatch):
    @pytest.fixture(scope="class")
    def microbatch_model_sql(self):
        return """
            {{ config(
                materialized='incremental',
                incremental_strategy='microbatch',
                event_time='event_time',
                batch_size='day',
                begin=modules.datetime.datetime(2020, 1, 1),
                partition_by=['date_day'],
            ) }}
            select *, cast(event_time as date) as date_day
            from {{ ref('input_model') }}
        """

    @pytest.fixture(scope="class")
    def input_model_sql(self):
        return """
            {{ config(materialized='table', event_time='event_time') }}
            select * from values
                (1, timestamp '2020-01-01 00:00:00+00:00'),
                (2, timestamp '2020-01-02 00:00:00+00:00'),
                (3, timestamp '2020-01-03 00:00:00+00:00')
            as events(id, event_time)
        """

    @pytest.fixture(scope="class")
    def insert_two_rows_sql(self, project):
        return f"""
            insert into {project.test_schema}.input_model values
                (4, timestamp '2020-01-04 00:00:00+00:00'),
                (5, timestamp '2020-01-05 00:00:00+00:00')
        """
