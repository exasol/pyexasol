"""
INSERT multiple rows using prepared statements
"""

import pprint

import pyexasol
from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)


def users_generator():
    for i in range(10000):
        yield i, "abcabc", "2019-01-01 01:02:03", "2019-02-01", "PENDING", False


with connect() as C:
    C.execute("TRUNCATE TABLE users_copy")

    all_users = C.execute("SELECT * FROM users").fetchall()
    # Insert from list
    st = C.ext.insert_multi("users_copy", all_users)
    print(f"INSERTED {st.rowcount()} rows in {st.execution_time}s")

    # Insert from generator with shuffled order of columns
    C.execute("TRUNCATE TABLE users_copy")
    st = C.ext.insert_multi(
        "users_copy",
        users_generator(),
        columns=[
            "user_id",
            "user_name",
            "last_visit_ts",
            "register_dt",
            "status",
            "is_female",
        ],
    )
    print(f"INSERTED {st.rowcount()} rows in {st.execution_time}s")

    # Attempt to insert empty data leads to failure, unlike .import_from_iterable()
    try:
        C.ext.insert_multi("users_copy", [])
    except pyexasol.ExaRuntimeError as e:
        print(e)
