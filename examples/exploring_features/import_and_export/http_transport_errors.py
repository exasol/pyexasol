"""
Parallel HTTP transport

Edge cases, killing & failing various components at different times

Each case uses its own connection, as some of them abort or close it.
"""

import os
import pprint
import shutil
import threading
import time

import examples._config as config
import pyexasol
from pyexasol.exceptions import (
    ExaExportError,
    ExaImportError,
)

printer = pprint.PrettyPrinter(indent=4, width=140)

dev_null = open(os.devnull, "wb")


def connect() -> pyexasol.ExaConnection:
    return pyexasol.connect(
        dsn=config.dsn,
        user=config.user,
        password=config.password,
        schema=config.schema,
        debug=False,
        websocket_sslopt=config.websocket_sslopt,
    )


###
# Normal execution
###


def observer_callback(pipe, dst, **kwargs) -> None:
    print(f"Threads running: {threading.active_count()}")
    shutil.copyfileobj(pipe, dev_null)


with connect() as C:
    C.export_to_callback(observer_callback, None, "SELECT * FROM users LIMIT 1000")

print("--- Finished Observer callback (normal execution) ---\n")

###
# SQL error
###


try:
    with connect() as C:
        C.export_to_callback(
            observer_callback, None, "SELECT * FROM usersaaa LIMIT 1000"
        )
except ExaExportError as ex:
    print(ex)

print("--- Finished Observer callback (SQL error) ---\n")


###
# Abort SQL query
###


def abort_query_callback(pipe, dst, **kwargs) -> None:
    C.abort_query()
    time.sleep(2)

    shutil.copyfileobj(pipe, dev_null)


try:
    with connect() as C:
        C.export_to_callback(
            abort_query_callback, None, "SELECT * FROM users LIMIT 1000"
        )
except ExaExportError as ex:
    print(ex)

print("--- Finished Abort Query ---\n")


###
# Error from callback EXPORT
###


def export_runtime_error_callback(pipe, dst, **kwargs):
    pipe.read(10)
    time.sleep(1)

    raise RuntimeError("Test error!")


try:
    with connect() as C:
        C.export_to_callback(
            export_runtime_error_callback, None, "SELECT * FROM users LIMIT 1000"
        )
except ExaExportError as ex:
    print(ex)

print("--- Finished Runtime Error EXPORT Callback ---\n")


###
# Error from callback IMPORT
###


def import_runtime_error_callback(pipe, src, **kwargs):
    pipe.write(b"a,b,c,d")
    time.sleep(1)

    raise RuntimeError("Test error!")


try:
    with connect() as C:
        C.import_from_callback(import_runtime_error_callback, None, "users_copy")
except ExaImportError as ex:
    print(ex)

print("--- Finished Runtime Error IMPORT Callback ---\n")


###
# Close WS connection
###


def close_connection_callback(pipe, dst, **kwargs) -> None:
    C.close(disconnect=False)
    time.sleep(1)

    shutil.copyfileobj(pipe, dev_null)


try:
    with connect() as C:
        C.export_to_callback(
            close_connection_callback, None, "SELECT * FROM users LIMIT 1000"
        )
except ExaExportError as e:
    print(e)

print("--- Finished Close Connection ---\n")
