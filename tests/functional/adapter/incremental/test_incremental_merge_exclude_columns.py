# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/incremental/test_incremental_merge_exclude_columns.py
# Modified by dbt-sail contributors.

import pytest

from dbt.tests.adapter.incremental.test_incremental_merge_exclude_columns import (
    BaseMergeExcludeColumns,
)


@pytest.mark.skip_file_format("parquet")
class TestMergeExcludeColumns(BaseMergeExcludeColumns):
    pass
