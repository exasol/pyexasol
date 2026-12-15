"""
Getting Started - Run basic queries

Use the context manager ("with" statement) for ExaConnection and ExaStatement objects.
It ensures that both are closed properly, even if an exception occurs.
"""

import pyexasol
from examples._config import connect

with connect() as C:
    with C.execute("SELECT * FROM EXA_ALL_USERS") as stmt:
        print(stmt.fetchone())  # fetch 1 row
        print(stmt.fetchmany(3))  # fetch 3 rows
        print(stmt.fetchall())  # fetch all remaining rows

# These checks are not needed for the code. They show the status post-context manager.
print(stmt.is_closed)
print(C.is_closed)

# You can also iterate through rows directly
with connect() as C:
    with C.execute("SELECT * FROM EXA_ALL_USERS") as stmt:
        for row in stmt:
            print(row)

# An exception causes the connection and statement to be closed as well
try:
    with connect() as C:
        with C.execute("SELECT * FROM unknown_table") as stmt:
            print(stmt.fetchall())
except pyexasol.ExaQueryError as e:
    print(e)
