from inspect import signature

import pytest

from pyexasol import (
    ExaConnection,
    ExaLocalConfig,
)


def read_args(tmp_path, content: str) -> dict:
    path = tmp_path / "pyexasol.ini"
    path.write_text(f"[pyexasol]\n{content}\n", encoding="utf-8")
    return ExaLocalConfig(path).get_args("pyexasol")


@pytest.mark.parametrize(
    "line,expected",
    [
        ("resolve_hostnames = False", {"resolve_hostnames": False}),
        ("resolve_hostnames = yes", {"resolve_hostnames": True}),
        ("connection_timeout = 5", {"connection_timeout": 5}),
        ("protocol_version = 1", {"protocol_version": 1}),
        ("schema = 123", {"schema": "123"}),
    ],
)
def test_get_args_converts_value(tmp_path, line, expected):
    assert read_args(tmp_path, line) == expected


OPTIONS_WITH_TYPED_DEFAULT = {
    name: type(parameter.default)
    for name, parameter in signature(ExaConnection.__init__).parameters.items()
    if isinstance(parameter.default, (bool, int))
}


@pytest.mark.parametrize("option,expected", OPTIONS_WITH_TYPED_DEFAULT.items())
def test_type_matches_default_of_connection_option(option, expected):
    assert ExaLocalConfig.arg_types.get(option) is expected
