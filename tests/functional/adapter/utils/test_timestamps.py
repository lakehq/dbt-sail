# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/utils/test_timestamps.py
# SPDX-FileAttributionText: License: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/LICENSE
# SPDX-FileAttributionText: Notice: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/LICENSE#L189-L201
# SPDX-FileCopyrightText: Copyright 2024 dbt Labs, Inc.

import pytest
from dbt.tests.adapter.utils.test_timestamps import BaseCurrentTimestamps


class TestCurrentTimestampSpark(BaseCurrentTimestamps):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "get_current_timestamp.sql": "select {{ current_timestamp() }} as current_timestamp"
        }

    @pytest.fixture(scope="class")
    def expected_schema(self):
        return {"current_timestamp": "timestamp"}

    @pytest.fixture(scope="class")
    def expected_sql(self):
        return """select current_timestamp() as current_timestamp"""
