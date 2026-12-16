.. _example_file:

File
====

Usage Notes
"""""""""""

Export
^^^^^^

See :meth:`pyexasol.ExaConnection.export_to_file`. This method exports data from an
Exasol database into a file, path object, or file-like object opened in binary mode.

Import
^^^^^^

See :meth:`pyexasol.ExaConnection.import_from_file`. This method imports data from a
file, path object, or file-like object opened in binary mode into an Exasol database.

Files opened in text mode are not supported and will raise an error.

.. _import_row_separator:

The ``IMPORT`` statement only carries a ``ROW SEPARATOR`` clause when you pass
``row_separator``, so by default the database uses ``LF``.

    A file with ``CRLF`` line endings, which is what Python's ``csv`` module, Excel and
    most RFC 4180 producers write, then keeps the carriage return in the last column of
    every row (silently for string columns, with an error for e.g. numeric columns), or
    fails with ``ETL-2105`` when the last column is quoted. Files that already use ``LF``
    need no ``row_separator``. Otherwise, say which separator the file uses:

    .. code-block:: python

        C.import_from_file('/test/my_file.csv', "users", import_params={"row_separator": "CRLF"})

    or write the file with ``LF`` line endings, for example with
    ``csv.writer(f, lineterminator="\n")``.

Example
"""""""

.. note::

   The example uses a temporary file, which is removed automatically, so that the export
   and the import can run one after the other without leaving anything behind. For your
   own use case, you may want a permanent file instead, for example a path such as
   ``"/data/users.csv"`` passed in place of ``file``.

.. literalinclude:: ../../../../examples/features/import_and_export/file.py
    :language: python
