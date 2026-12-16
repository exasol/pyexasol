"""
Connection with SSL encryption enabled
It works both for WebSocket communication (wss://) and HTTP(S) Transport
"""

import hashlib
import pprint

import examples._config as config
import pyexasol
from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)

# Connect with encryption
with connect(encryption=True) as C:
    # Basic query
    stmt = C.execute("SELECT * FROM users ORDER BY user_id LIMIT 5")
    printer.pprint(stmt.fetchall())

    # Export to list
    users = C.export_to_list("SELECT * FROM users ORDER BY user_id LIMIT 5")
    stmt = C.last_statement()
    print(f"EXPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")

    print(users[0])
    print(users[1])

    # Import from list
    C.import_from_iterable(users, "users_copy")
    stmt = C.last_statement()
    print(f"IMPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")

    # Connect with encryption AND certificate fingerprint check
    server_fingerprint = (
        hashlib.sha256(C._ws.sock.getpeercert(True)).hexdigest().upper()
    )
    print(f"Server certificate fingerprint: {server_fingerprint}")

if ":" in config.DSN:
    dsn_with_valid_fingerprint = config.DSN.replace(":", f"/{server_fingerprint}:")
    dsn_with_invalid_fingerprint = config.DSN.replace(":", f"/123abc:")
else:
    dsn_with_valid_fingerprint = f"{config.DSN}/{server_fingerprint}"
    dsn_with_invalid_fingerprint = f"{config.DSN}/123abc"

# The DSN carries the server certificate fingerprint, which is validated on connect
with connect(dsn=dsn_with_valid_fingerprint, encryption=True) as C:
    print(f"Encrypted connection with fingerprint validation was established")

# Invalid fingerprint causes exception
try:
    connect(
        dsn=dsn_with_invalid_fingerprint,
        encryption=True,
    )
except pyexasol.ExaConnectionFailedError as e:
    print(e)

# Valid fingerprint without encryption causes exception
try:
    connect(
        dsn=dsn_with_valid_fingerprint,
        encryption=False,
    )
except pyexasol.ExaConnectionDsnError as e:
    print(e)
