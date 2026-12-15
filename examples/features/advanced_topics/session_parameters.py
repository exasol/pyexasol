"""
Custom client name, client version, other session parameters
Useful for logging
"""

import pprint

from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)

# Normal session
C = connect(fetch_dict=True)

st = C.execute("SELECT * FROM EXA_DBA_SESSIONS WHERE session_id=CURRENT_SESSION")
printer.pprint(st.fetchall())

C.close()

# Modified session: custom client information shows up in EXA_DBA_SESSIONS
C = connect(
    fetch_dict=True,
    client_name="MyCustomClient",
    client_version="1.2.3",
    client_os_username="small_cat",
)

st = C.execute("SELECT * FROM EXA_DBA_SESSIONS WHERE session_id=CURRENT_SESSION")
printer.pprint(st.fetchall())

C.close()
