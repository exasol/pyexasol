"""
Open connection, run simple query, close connection
"""

import pprint

from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)

C = connect()

# Basic query
stmt = C.execute("SELECT * FROM users ORDER BY user_id LIMIT 5")
printer.pprint(stmt.fetchall())

# Disconnect
C.close()
