.. _parquet_serving:

Parquet File Serving
====================

.. toctree::
    :maxdepth: 1

    parameters
    http_transport

With ``native=True`` on Exasol 2026.1.0 or newer,
:meth:`pyexasol.ExaConnection.import_from_parquet` uses the native Parquet import, as
:ref:`detailed in this note <parquet_import_note>`. It **serves** your local Parquet
files to the database, which reads and loads them directly. For the differences to the CSV streaming import, see
:ref:`parquet_import_differences`.

To import local Parquet files, the native Parquet import:

* checks before any data is transferred that ``source`` matches files and that none of
  the columns to import are nested. A problem with either raises a ``ValueError``.
* uses its own inputs for generating the ``IMPORT INTO ... FROM PARQUET`` statement.
  See :ref:`parquet_parameters`.
* uses the :ref:`parquet_http_transport` to serve each file to Exasol.
* imports the files in batches of at most ``max_files_per_batch`` files, see
  :ref:`parquet_serving_batches`.

It requires:

* Parquet files that are readable from the machine running PyExasol. Only local files
  are supported.
* Parquet files without nested (hierarchical) columns.
* Parquet column types that match the types of the table columns, see
  :ref:`parquet_types`.

.. warning::

   The native Parquet import is built on concurrent Python threads, started and awaited
   by the main thread that called ``import_from_parquet``:

   #. HTTP Threads: One per file of the current batch, each serving its file to the
      database, see :ref:`parquet_http_transport`.
   #. SQL Thread: Executes the actual SQL ``IMPORT`` statement against the DB.

   **Error Handling**
   A failure in one thread typically triggers secondary exceptions in the others. The
   caught exceptions are bundled into
   :class:`pyexasol.exceptions.ExaNativeParquetImportError`. See
   :doc:`/developer_guide/native_parquet_threading` for details. Problems found before
   the transfer starts are raised directly.
