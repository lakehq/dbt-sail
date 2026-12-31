# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/dbt_show/test_dbt_show.py
# Modified by dbt-sail contributors.

from dbt.tests.adapter.dbt_show.test_dbt_show import (
    BaseShowSqlHeader,
    BaseShowLimit,
    BaseShowDoesNotHandleDoubleLimit,
)


class TestSparkShowLimit(BaseShowLimit):
    pass


class TestSparkShowSqlHeader(BaseShowSqlHeader):
    pass


class TestSparkShowDoesNotHandleDoubleLimit(BaseShowDoesNotHandleDoubleLimit):
    DATABASE_ERROR_MESSAGE = "duplicated LIMIT clause"
