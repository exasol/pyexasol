from datetime import datetime
from io import BytesIO

import polars as pl
import pytest

from pyexasol.callback import import_from_polars


@pytest.mark.polars
@pytest.mark.parametrize("lazy", [False, True])
def test_import_temporal_columns(lazy):
    timestamp = datetime(2024, 7, 1, 1, 34, 56, 123456)
    frame = pl.DataFrame(
        {"day": [timestamp.date()], "local": [timestamp], "zoned": [timestamp]}
    ).with_columns(pl.col("zoned").dt.replace_time_zone("Europe/Berlin"))
    pipe = BytesIO()

    import_from_polars(pipe, frame.lazy() if lazy else frame)

    assert pipe.getvalue() == (
        b"2024-07-01,2024-07-01 01:34:56.123456,2024-06-30 23:34:56.123456\n"
    )


@pytest.mark.polars
def test_import_respects_custom_formats():
    timestamp = datetime(2024, 3, 1, 12, 34, 56)
    frame = pl.DataFrame({"day": [timestamp.date()], "ts": [timestamp]})
    pipe = BytesIO()

    import_from_polars(pipe, frame, date_format="%d/%m/%Y", datetime_format="%H:%M")

    assert pipe.getvalue() == b"01/03/2024,12:34\n"


@pytest.mark.polars
@pytest.mark.parametrize("lazy", [False, True])
def test_import_nanoseconds_in_session_zone(lazy):
    frame = pl.DataFrame({"ts": [123456789]}).with_columns(
        pl.col("ts").cast(pl.Datetime("ns", "UTC"))
    )
    pipe = BytesIO()

    import_from_polars(
        pipe, frame.lazy() if lazy else frame, target_time_zone="Europe/Berlin"
    )

    assert pipe.getvalue() == b"1970-01-01 01:00:00.123456789\n"
