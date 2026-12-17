"""
Use custom mapper to get Python objects out of Exasol fetch methods

The conversion is done by `pyexasol.data_types.convert_websocket_to_python`;
its docstring lists the mapping from each Exasol data type to its Python type.
"""

import pprint

from examples._config import connect
from pyexasol.data_types import convert_websocket_to_python

printer = pprint.PrettyPrinter(indent=4, width=180)

# fetch_mapper converts the raw websocket values to Python objects
with connect(fetch_mapper=convert_websocket_to_python) as C:
    # Fetch objects
    stmt = C.execute("SELECT * FROM users ORDER BY user_id LIMIT 5")
    printer.pprint(stmt.fetchall())

    # Test timestamp formats with different amount of decimal places
    # Please note: Exasol stores timestamps with millisecond precision (3 decimal places)
    # Lack of precision is not a bug, it's the documented feature

    for i in range(1, 10):
        C.execute(
            f"ALTER SESSION SET NLS_TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS.FF{i}'"
        )
        printer.pprint(
            C.execute("SELECT TIMESTAMP'2018-01-01 03:04:05.123456'").fetchval()
        )

    stmt = C.execute(
        "SELECT id, from_ts, to_ts, expected_timedelta, cast(to_ts - from_ts as varchar(100)) as expected_interval, to_ts - from_ts AS ts_diff FROM interval_test"
    )
    rows = stmt.fetchall()

# Test interval mapping
for row in rows:
    print(f"-------- Interval Test #{row[0]} --------")
    print(f"              FROM: {row[1]}")
    print(f"                TO: {row[2]}")

    print(f"EXPECTED TIMEDELTA: {row[3]}")
    actual_timedelta = printer.pformat(row[5])
    if actual_timedelta == row[3]:
        print(f"  \033[1;32mACTUAL TIMEDELTA: {actual_timedelta} ✓\033[0m")
    else:
        print(f"  \033[1;31mACTUAL TIMEDELTA: {actual_timedelta} ✗\033[0m")

    print(f" EXPECTED INTERVAL: {row[4]}")
    actual_interval = row[5].to_interval()
    if actual_interval == row[4]:
        print(f"   \033[1;32mACTUAL INTERVAL: {actual_interval} ✓\033[0m")
    else:
        print(f"   \033[1;31mACTUAL INTERVAL: {actual_interval} ✗\033[0m")
