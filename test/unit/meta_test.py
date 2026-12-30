import re
from collections import namedtuple

import pytest

from pyexasol import (
    ExaConnection,
    ExaStatement,
    constant,
)

OBJECTS = [
    ("MYSCHEMA", "MYXTABLE", "TABLE"),
    ("MYSCHEMA", "USER_TABLE", "TABLE"),
    ("MYXSCHEMA", "USER_TABLE", "TABLE"),
    ("MYSCHEMA", "MYXVIEW", "VIEW"),
    ("MYSCHEMA", "USER_VIEW", "VIEW"),
    ("OTHER_SCHEMA", "USER_TABLE", "TABLE"),
]


def like(value, pattern):
    regexp = re.escape(pattern).replace("_", ".").replace("%", ".*")
    return re.fullmatch(regexp, value) is not None


def metadata_response(request):
    """Answer like the server, which treats the requested names as LIKE patterns."""
    if request["command"] == "getSchemas":
        names = ["NAME"]
        schemas = sorted({schema for schema, _, _ in OBJECTS})
        rows = [(schema,) for schema in schemas if like(schema, request["schema"])]
    else:
        names = ["SCHEMA", "NAME"]
        rows = [
            (schema, name)
            for schema, name, table_type in OBJECTS
            if like(schema, request["schema"])
            and like(name, request["table"])
            and table_type in request["tableTypes"]
        ]

    result_set = {
        "numColumns": len(names),
        "numRows": len(rows),
        "numRowsInMessage": len(rows),
        "columns": [{"name": n, "dataType": {"type": "VARCHAR"}} for n in names],
    }
    if rows:
        result_set["data"] = [list(column) for column in zip(*rows)]

    return {
        "status": "ok",
        "responseData": {
            "numResults": 1,
            "results": [{"resultType": "resultSet", "resultSet": result_set}],
        },
    }


def lower_mapper(value, data_type):
    return value.lower()


class NamedTupleStatement(ExaStatement):
    def __next__(self):
        return self.cls_row(*super().__next__())

    def _init_result_set(self, res):
        super()._init_result_set(res)
        self.cls_row = namedtuple("Row", self.col_names)


class NamedTupleConnection(ExaConnection):
    cls_statement = NamedTupleStatement


class ObjectStatement(ExaStatement):
    def __next__(self):
        super().__next__()
        return object()


class ObjectConnection(ExaConnection):
    cls_statement = ObjectStatement


@pytest.fixture(
    params=[
        {},
        {"lower_ident": True},
        {"fetch_mapper": lower_mapper},
        {"connection_class": NamedTupleConnection},
        {"connection_class": ObjectConnection},
    ],
    ids=["default", "lower_ident", "fetch_mapper", "namedtuple_rows", "object_rows"],
)
def meta(request, mock_exaconnection_factory, monkeypatch):
    connection = mock_exaconnection_factory(**request.param)
    monkeypatch.setattr(
        connection, "protocol_version", lambda: constant.PROTOCOL_V2, raising=False
    )
    monkeypatch.setattr(connection, "current_schema", lambda: "MYSCHEMA")
    monkeypatch.setattr(connection, "req", metadata_response)
    monkeypatch.setattr(connection, "ws_req_time", 0, raising=False)
    return connection.meta


@pytest.mark.parametrize(
    "name, expected",
    [
        ("myschema", True),
        ("other_schema", True),
        ("my_chema", False),
        ("my%", False),
        ("missing", False),
    ],
)
def test_schema_exists(meta, name, expected):
    assert meta.schema_exists(name) is expected


@pytest.mark.parametrize(
    "name, expected",
    [
        ("user_table", True),
        (("myschema", "user_table"), True),
        (("other_schema", "user_table"), True),
        ("my_table", False),
        ("my%", False),
        (("my_schema", "user_table"), False),
        ("user_view", False),
        ("missing", False),
    ],
)
def test_table_exists(meta, name, expected):
    assert meta.table_exists(name) is expected


@pytest.mark.parametrize(
    "name, expected",
    [
        ("user_view", True),
        (("myschema", "user_view"), True),
        ("my_view", False),
        ("my%", False),
        (("my_chema", "user_view"), False),
        ("user_table", False),
        ("missing", False),
    ],
)
def test_view_exists(meta, name, expected):
    assert meta.view_exists(name) is expected
