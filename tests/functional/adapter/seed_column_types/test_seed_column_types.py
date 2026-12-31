# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/seed_column_types/test_seed_column_types.py
# SPDX-FileAttributionText: License: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/LICENSE
# SPDX-FileAttributionText: Notice: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/LICENSE#L189-L201
# SPDX-FileCopyrightText: Copyright 2024 dbt Labs, Inc.
# SPDX-FileCopyrightText: Portions Copyright 2026 LakeSail, Inc.
# SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

import pytest
from dbt.tests.util import run_dbt

from .fixtures import _SEED_CSV, _SEED_YML


class TestSeedColumnTypesCast:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {"payments.csv": _SEED_CSV, "schema.yml": _SEED_YML}

    def test_column_seed_type(self, project):
        assert len(run_dbt(["seed"])) == 1
        columns = project.run_sql(f"describe {project.test_schema}.payments", fetch="all")
        assert [(name, dtype) for name, dtype, _ in columns] == [
            ("id", "string"),
            ("orderid", "string"),
            ("paymentmethod", "string"),
            ("status", "string"),
            ("amount", "int"),
            ("amount_usd", "decimal(20,2)"),
            ("created", "timestamp"),
        ]
