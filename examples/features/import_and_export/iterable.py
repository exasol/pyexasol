"""
HTTP transport

EXPORT and IMPORT from Exasol to and from lists
"""

from examples._config import connect

# Export to list
with connect(compression=True) as C:
    users = C.export_to_list("users")
    statement = C.last_statement()

print(users[0])
print(users[1])
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Prepare empty table
with connect(compression=True) as C:
    C.execute("TRUNCATE TABLE users_copy")

# Import from list (or any other iterable)
with connect(compression=True) as C:
    C.import_from_iterable(users, "users_copy")
    statement = C.last_statement()

print(f"IMPORTED {statement.rowcount()} rows in {statement.execution_time}s")
