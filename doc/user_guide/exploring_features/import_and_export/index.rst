.. _importing_and_exporting_data:

Importing and Exporting Data
============================

.. toctree::
    :maxdepth: 2

    parameters
    http_transport


PyExasol provides many :ref:`variants` to import data to and export
data from an Exasol database. To provide a consistent API, these variant have simple
interfaces that follow the same pattern:

* utilize the same inputs for generating the ``IMPORT`` and ``EXPORT`` statements.
  See :ref:`parameters`.
* use the :ref:`http_transport` to reduce the fetching overhead associated with large
  data sets.
* when the functionality of an external API is used (e.g. pandas), the variant will have
  an argument ``callback_params`` so that a user can define custom parameters to the
  required transformation function.

For more advanced users, check out the documentation on :ref:`http_transport_parallel`
to parallelize importing or exporting data.

.. warning::

   The :ref:`variants` for importing and exporting data in Exasol are built on a
   shared callback pattern involving three concurrent Python threads:

    #. Main Thread: The caller of ``import_*`` or ``export_*``, which processes data from that pipe.
    #. HTTP Thread: Consumes the HTTP[S] stream from the database and writes it to a pipe.
    #. SQL Thread: Executes the actual SQL ``IMPORT`` or ``EXPORT`` statement against the DB.

    **Error Handling**
    Because these threads are interdependent, a failure in one typically triggers
    secondary exceptions in the others. Since PyExasol version 2.1.0, the library
    monitors all three sources for exceptions. Any caught exceptions are bundled into a
    custom exception (:class:`pyexasol.exceptions.ExaImportError` or
    :class:`pyexasol.exceptions.ExaExportError`), which also displays the tracebacks.

    :octicon:`alert`
    **Variable Error Messages**: Depending on the exact timing of the failure and the
    specific binary packages in use (which may introduce their own internal threading),
    the reported error messages may vary between executions of the same failing task.
    For instance, an error in the callback function may or may not propagate to the
    SQL thread when the exception was caught. Thus, between runs, you might
    catch between 1 to 2 sub-exceptions.

The examples on this page connect with a small helper, ``connect()``, which is defined at
the top of each example file. Replace the connection arguments with your own, see
:ref:`configuration`. The statements that need the connection are inside the ``with``
block.

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/file.py
    :language: python
    :start-at: def connect()
    :end-before: # Prepare empty table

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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/file.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/file.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/list.py
    :language: python
    :start-at: # Export to list
    :end-before: statement = C.last_statement()

Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_iterable`. Any iterable can be imported,
such as a list of tuples or a generator. A generator is suitable for very big imports,
as long as it returns rows one-by-one and does not run out of memory.

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/list.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Export from Exasol table into pandas.DataFrame
    :end-before: statement = C.last_statement()

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Export from SQL query
    :end-before: statement = C.last_statement()


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_pandas`.

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/pandas_dataframe.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/parquet_file.py
    :language: python
    :start-at: # Export from Exasol table into the temporary directory
    :end-before: statement = C.last_statement()
    :dedent: 4

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/parquet_file.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/parquet_file.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Export from Exasol table into polars.DataFrame
    :end-before: statement = C.last_statement()

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Export from SQL query
    :end-before: statement = C.last_statement()


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_polars`.

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Import from polars DataFrame into Exasol table
    :end-before: statement = C.last_statement()

A ``LazyFrame`` can be imported the same way.

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/polars_dataframe.py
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

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/customization.py
    :language: python
    :start-at: # Export to custom callback
    :end-before: statement = C.last_statement()

Import
""""""
Example of a callback that writes lines into the pipe for IMPORT.

.. literalinclude:: ../../../../examples/exploring_features/import_and_export/customization.py
    :language: python
    :start-at: # Import from custom callback
    :end-before: statement = C.last_statement()
