# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/tests/functional/adapter/incremental_strategies/seeds.py
# SPDX-FileAttributionText: License: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/dbt-spark/LICENSE
# SPDX-FileAttributionText: Notice: https://github.com/dbt-labs/dbt-adapters/blob/f353ce0c30820b7aa363b6a7b39d5ef3b4e910d9/LICENSE#L189-L201
# SPDX-FileCopyrightText: Copyright 2024 dbt Labs, Inc.

expected_append_csv = """
id,msg
1,hello
2,goodbye
2,yo
3,anyway
""".lstrip()

expected_overwrite_csv = """
id,msg
2,yo
3,anyway
""".lstrip()

expected_partial_upsert_csv = """
id,msg,color
1,hello,blue
2,yo,red
3,anyway,purple
""".lstrip()

expected_upsert_csv = """
id,msg
1,hello
2,yo
3,anyway
""".lstrip()
