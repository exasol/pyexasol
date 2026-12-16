"""
Getting Started - Export data to pandas DataFrame
"""

# pip install pyexasol[pandas]
import examples._config as config
import pyexasol

with pyexasol.connect(
    dsn=config.DSN,
    user=config.USER,
    password=config.PASSWORD,
    compression=True,
    websocket_sslopt=config.WEBSOCKET_SSLOPT,
) as C:
    df = C.export_to_pandas("SELECT * FROM EXA_ALL_USERS")
print(df.head())
