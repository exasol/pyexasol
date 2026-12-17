import os
import ssl

import pyexasol

DSN = os.environ.get("EXAHOST", "localhost:8563")
USER = os.environ.get("EXAUID", "SYS")
# NOTE: These values are meant for a local, disposable test database (the defaults
# match the Docker test setup). Do NOT use real credentials here or export them as
# environment variables. For real systems, use `getpass` for interactive use, or a
# secret store/vault for automated runs.
PASSWORD = os.environ.get("EXAPWD", "exasol")
SCHEMA = os.environ.get("EXASCHEMA", "TEST")
# For usage with a Docker test setup, we deactivate the requirement to use a strict
# certificate verification. However, users are strongly recommended to use the default
# with `{"cert_reqs": ssl.CERT_REQUIRED}` or other secure variants found
# in the `Security <https://exasol.github.io/pyexasol/master/user_guide/configuration/security.html>`__ page.
WEBSOCKET_SSLOPT = {"cert_reqs": ssl.CERT_NONE}


def connect(
    dsn: str = DSN,
    schema: str = SCHEMA,
    websocket_sslopt: dict = WEBSOCKET_SSLOPT,
    **kwargs,
) -> pyexasol.ExaConnection:
    """Connect to the example database.

    Any other `pyexasol.connect` parameter, not explicitly listed, needs to be passed
    through as a keyword argument.
    """
    return pyexasol.connect(
        dsn=dsn,
        user=USER,
        password=PASSWORD,
        schema=schema,
        websocket_sslopt=websocket_sslopt,
        **kwargs,
    )
