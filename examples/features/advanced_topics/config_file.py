"""
Local config file
"""

import configparser
import pathlib
import pprint
import tempfile
from typing import Any

import examples._config as config
import pyexasol

printer = pprint.PrettyPrinter(indent=4, width=140)

# Generate tmp file with sample config
with tempfile.TemporaryDirectory() as tempdir:
    tempdir_path = pathlib.Path(tempdir)

    parser = configparser.ConfigParser()

    # WARNING: Storing the password in plain text, as done here, is NOT proper
    # practice. It is only done to keep this example self-contained, as the file
    # is temporary. Do not do this with a real config file.
    # Instead, leave the password out of the file and provide it when connecting,
    # since extra arguments to `connect_local_config` override the file's values:
    #
    #   import getpass
    #   C = pyexasol.connect_local_config(
    #       "test1", password=getpass.getpass("Exasol password: ")
    #   )
    #
    # Another option includes reading from a secret store, e.g. the `keyring` package
    # or your platform's secret manager.
    local_config: dict[str, Any] = {
        "dsn": config.DSN,
        "user": config.USER,
        "password": config.PASSWORD,
        "schema": config.SCHEMA,
        "compression": True,
        "encryption": True,
        "socket_timeout": 20,
    }
    parser["test1"] = local_config

    config_path = tempdir_path / "test.ini"
    with open(config_path, "w+", encoding="utf-8") as handle:
        parser.write(handle)
        handle.seek(0)
        print(handle.read())

    # Open connection using config file
    with pyexasol.connect_local_config(
        "test1", config_path=config_path, websocket_sslopt=config.WEBSOCKET_SSLOPT
    ) as C:
        # Basic query
        stmt = C.execute("SELECT * FROM users ORDER BY user_id LIMIT 5")
        printer.pprint(stmt.fetchall())
