"""
Custom client name, client version, other session parameters
Useful for logging
"""

import pprint

from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)

# Normal session
with connect(fetch_dict=True) as C:
    st = C.execute("SELECT * FROM EXA_DBA_SESSIONS WHERE session_id=CURRENT_SESSION")
    printer.pprint(st.fetchall())


# Modified session: custom client information shows up in EXA_DBA_SESSIONS
with connect(
    fetch_dict=True,
    client_name="MyCustomClient",
    client_version="1.2.3",
    client_os_username="small_cat",
) as C:
    st = C.execute("SELECT * FROM EXA_DBA_SESSIONS WHERE session_id=CURRENT_SESSION")
    printer.pprint(st.fetchall())
