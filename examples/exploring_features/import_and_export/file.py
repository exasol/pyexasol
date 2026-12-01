"""
HTTP transport

EXPORT and IMPORT from Exasol to and from files
"""

import tempfile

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

# Create temporary file
file = tempfile.TemporaryFile()

# Export to temporary file
C.export_to_file(
    file,
    "users",
    export_params={
        "with_column_names": True,
        "comment": "Exporting users to temp file",
    },
)

file.seek(0)
print(file.readline())
print(file.readline())
print(file.readline())
file.seek(0)

stmt = C.last_statement()
print(f"EXPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")

# Import from temporary file
C.import_from_file(file, "users_copy", import_params={"skip": 1})

stmt = C.last_statement()
print(f"IMPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")

file.close()
