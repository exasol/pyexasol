.. _importing_and_exporting:

Importing and Exporting
=======================

.. toctree::
    :maxdepth: 2

    csv/index


PyExasol provides many :ref:`variants` to import data to and export data from an Exasol
database. They are meant for bulk transfers of large data sets, where fetching or
inserting row by row through the connection would be too slow. Each variant is a
ready-made wrapper for a common source or target such as a file, a list, pandas, polars
or Parquet. For any other source or target, you can supply your own custom callback.

Under the hood, all variants except the :ref:`native Parquet import
<native_parquet_import>` stream CSV data between Python and Exasol over an HTTP
transport, see :ref:`csv_streaming`.

The examples on this page connect with a small helper, ``connect()``, which is
imported from ``examples/_config.py``. Replace the connection arguments with your own,
see :ref:`configuration`. The statements that need the connection are inside the
``with`` block.

.. literalinclude:: ../../../../examples/_config.py
    :language: python
    :start-at: def connect(

.. _variants:

Variants
--------
File
^^^^^

For a complete, runnable example, see :ref:`file.py <example_file>`.

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_file`. This method supports exporting data
from an Exasol database into a file, path object, or file-like object opened in binary
mode.

.. literalinclude:: ../../../../examples/features/import_and_export/file.py
    :language: python
    :start-at: # Export to temporary file
    :end-before: statement = C.last_statement()
    :dedent: 4


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_file`. This method supports importing
data from a file, path object, or file-like object opened in binary mode.

.. note::

     Files opened in text mode are not supported and will raise an error.

.. _import_row_separator:

.. note::

     The ``IMPORT`` statement only carries a ``ROW SEPARATOR`` clause when you pass
     ``row_separator``, so by default the database uses ``LF``. A file with ``CRLF``
     line endings, which is what Python's ``csv`` module, Excel and most RFC 4180
     producers write, then keeps the carriage return in the last column of every row
     (silently for string columns, with an error for e.g. numeric columns), or fails
     with ``ETL-2105`` when the last column is quoted. Files that already use ``LF``
     need no ``row_separator``. Otherwise, say which separator the file uses:

     .. code-block:: python

         C.import_from_file('/test/my_file.csv', "users", import_params={"row_separator": "CRLF"})

     or write the file with ``LF`` line endings, for example with
     ``csv.writer(f, lineterminator="\n")``.

.. literalinclude:: ../../../../examples/features/import_and_export/file.py
    :language: python
    :start-at: # Import from temporary file
    :end-before: statement = C.last_statement()
    :dedent: 4


Iterable
^^^^^^^^

For a complete, runnable example, see :ref:`list.py <example_list>`.

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_list`. The source can be a table or a SQL query.

.. literalinclude:: ../../../../examples/features/import_and_export/list.py
    :language: python
    :start-at: # Export to list
    :end-before: statement = C.last_statement()

Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_iterable`. Any iterable can be imported,
such as a list of tuples or a generator. A generator is suitable for very big imports,
as long as it returns rows one-by-one and does not run out of memory.

.. literalinclude:: ../../../../examples/features/import_and_export/list.py
    :language: python
    :start-at: # Import from list (or any other iterable)
    :end-before: statement = C.last_statement()

.. _pandas_export_import:

Pandas
^^^^^^

For a complete, runnable example, see :ref:`pandas_dataframe.py <example_pandas>`.

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_pandas`.

.. literalinclude:: ../../../../examples/features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Export from Exasol table into pandas.DataFrame
    :end-before: statement = C.last_statement()

.. literalinclude:: ../../../../examples/features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Export from SQL query
    :end-before: statement = C.last_statement()


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_pandas`.

.. literalinclude:: ../../../../examples/features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Import from pandas DataFrame into Exasol table
    :end-before: statement = C.last_statement()

.. _parquet_export_import:

Parquet
^^^^^^^

For a complete, runnable example, see :ref:`parquet_file.py <example_parquet>`.

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_parquet`. ``dst`` is the local directory
to write the parquet file(s) to, given as a ``str`` or a :class:`pathlib.Path`. By
default, it must not exist yet or must be empty. To export into a directory which
already contains files, set ``callback_params["existing_data_behavior"]`` to
``"overwrite_or_ignore"`` or ``"delete_matching"``. Otherwise, a ``ValueError`` is
raised before the export starts. Further ``callback_params`` are passed to
:func:`pyarrow.dataset.write_dataset`.

.. literalinclude:: ../../../../examples/features/import_and_export/parquet_file.py
    :language: python
    :start-at: # Export from Exasol table into the temporary directory
    :end-before: statement = C.last_statement()
    :dedent: 4

.. literalinclude:: ../../../../examples/features/import_and_export/parquet_file.py
    :language: python
    :start-at: # Export from SQL query
    :end-before: statement = C.last_statement()
    :dedent: 4

Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_parquet`. The ``source`` can be:

- a ``str`` representing a filepath which already contains a glob pattern, as in the
  example below,
- a ``list[pathlib.Path]`` of specific parquet files to load, or
- a :class:`pathlib.Path`, which can be either a file or a directory. If it is a
  directory, all files matching the pattern ``*.parquet`` are processed.

.. _native_parquet_import:

.. note::

   On Exasol 2026.1.0 and newer, the native Parquet import is the default. Pass
   ``native=False`` to use the callback-based import, which streams CSV instead. See
   :meth:`pyexasol.ExaConnection.import_from_parquet` for all differences.

.. literalinclude:: ../../../../examples/features/import_and_export/parquet_file.py
    :language: python
    :start-at: # import_from_parquet allows for users
    :end-at: C.import_from_parquet(source=filepath_glob, table="users_copy")
    :dedent: 4

.. _polars_export_import:

Polars
^^^^^^

For a complete, runnable example, see :ref:`polars_dataframe.py <example_polars>`.

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_polars`.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Export from Exasol table into polars.DataFrame
    :end-before: statement = C.last_statement()

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Export from SQL query
    :end-before: statement = C.last_statement()


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_polars`.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Import from polars DataFrame into Exasol table
    :end-before: statement = C.last_statement()

A ``LazyFrame`` can be imported the same way.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Alternatively use polars LazyFrame the same way
    :end-before: statement = C.last_statement()


Write a Custom Variant
^^^^^^^^^^^^^^^^^^^^^^

.. note::
    A full collection of pre-defined callback functions is available in the
    :py:mod:`pyexasol.callback` module. Their usage by the
    :class:`pyexasol.ExaConnection` class is documented in the :ref:`Variants` section.

For a complete, runnable example, see :ref:`customization.py <example_customization>`.

Export
""""""

Example of a callback that keeps the first two lines of the exported CSV stream and
discards the rest.

.. literalinclude:: ../../../../examples/features/import_and_export/customization.py
    :language: python
    :start-at: # Export to custom callback
    :end-before: statement = C.last_statement()

Import
""""""
Example of a callback that writes lines into the pipe for IMPORT.

.. literalinclude:: ../../../../examples/features/import_and_export/customization.py
    :language: python
    :start-at: # Import from custom callback
    :end-before: statement = C.last_statement()
