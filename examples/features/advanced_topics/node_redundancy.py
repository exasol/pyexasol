"""
Connection redundancy, attempts to connect to all hosts from DSN in random order
"""

import pprint

import examples._config as config
from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)

# Node range that is partly unreachable, with a short connection timeout, to show
# that pyexasol tries the nodes in random order until one responds
with connect(
    dsn="0.42.42.40..49," + config.DSN,
    connection_timeout=2,
    debug=True,
) as C:
    print(f"Connected, session id: {C.session_id()}")
