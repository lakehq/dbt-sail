# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/incremental/test_incremental_predicates.py
# Modified by dbt-sail contributors.

import pytest
from dbt.tests.adapter.incremental.test_incremental_predicates import BaseIncrementalPredicates


@pytest.mark.skip_file_format("parquet")
class TestIncrementalPredicates(BaseIncrementalPredicates):
    predicate_config = "+incremental_predicates"

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "models": {
                self.predicate_config: ["dbt_internal_dest.id != 2"],
                "+incremental_strategy": "merge",
            }
        }


class TestPredicatesAlias(TestIncrementalPredicates):
    predicate_config = "+predicates"
