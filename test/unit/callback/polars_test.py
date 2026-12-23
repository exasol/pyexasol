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


@pytest.mark.polars
@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("utc_hour", [0, 1])
def test_import_rejects_either_instant_in_session_zone_fold(lazy, utc_hour):
    timestamp = datetime(2024, 10, 27, utc_hour, 30)
    frame = pl.DataFrame({"ts": [None, timestamp]}).with_columns(
        pl.col("ts").dt.replace_time_zone("UTC")
    )
    pipe = BytesIO()

    with pytest.raises(ValueError, match="ambiguous.*Europe/Berlin"):
        import_from_polars(
            pipe, frame.lazy() if lazy else frame, target_time_zone="Europe/Berlin"
        )
    assert pipe.getvalue() == b""


@pytest.mark.polars
def test_import_preserves_distinct_instants_with_offset_format():
    frame = pl.DataFrame({"ts": [datetime(2024, 10, 27, hour, 30) for hour in (0, 1)]})
    frame = frame.with_columns(pl.col("ts").dt.replace_time_zone("UTC"))
    pipe = BytesIO()

    import_from_polars(
        pipe, frame, target_time_zone="Europe/Berlin", datetime_format="%F %T%:z"
    )

    assert pipe.getvalue().splitlines() == [
        b"2024-10-27 02:30:00+02:00",
        b"2024-10-27 02:30:00+01:00",
    ]
