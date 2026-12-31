import pytest

pytest_plugins = ["dbt.tests.fixtures.project"]


def pytest_addoption(parser):
    parser.addoption("--sail-connection-mode", choices=("embedded", "remote"), default="embedded")
    parser.addoption("--file-format", choices=("parquet", "delta", "iceberg"), default="delta")


def pytest_configure(config):
    config.addinivalue_line("markers", "skip_file_format(*formats): skip on these file formats")
    config.addinivalue_line("markers", "require_file_format(*formats): run only on these formats")


def pytest_runtest_setup(item):
    file_format = item.config.getoption("--file-format")
    for marker in item.iter_markers("skip_file_format"):
        if file_format in marker.args:
            pytest.skip(f"unsupported on {file_format}")
    for marker in item.iter_markers("require_file_format"):
        if file_format not in marker.args:
            pytest.skip(f"requires {' or '.join(marker.args)}")
