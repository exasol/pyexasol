"""
HTTP transport

EXPORT and IMPORT from Exasol to and from lists
"""

import examples._config as config
import pyexasol

# Connect with compression enabled
C = pyexasol.connect(
    dsn=config.dsn,
    user=config.user,
    password=config.password,
    schema=config.schema,
    compression=True,
    websocket_sslopt=config.websocket_sslopt,
)

# Prepare empty table
C.execute("TRUNCATE TABLE users_copy")

# Export to list
users = C.export_to_list("users")
print(users[0])
print(users[1])

stmt = C.last_statement()
print(f"EXPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")

# Import from list (or any other iterable)
C.import_from_iterable(users, "users_copy")

stmt = C.last_statement()
print(f"IMPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")
