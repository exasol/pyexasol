.. _importing_and_exporting:

Importing and Exporting
=======================

.. toctree::
    :maxdepth: 2

    csv/index
    parquet/index


PyExasol provides many :ref:`variants` to import data to and export data from an Exasol
database. They are meant for bulk transfers of large data sets, where fetching or
inserting row by row through the connection would be too slow. Each variant is a
ready-made wrapper for a common source or target such as a file, a list, a pandas
DataFrame, a polars DataFrame, or a Parquet file or directory. For any other source or
target, you can supply your own custom callback.

.. _variants:

Variants
--------

The linked example pages show how to use each variant and give usage-specific notes.

.. note::

   To run the examples, first follow the :ref:`example preparation <example_preparation>`,
   which sets up the example data, and see :ref:`example_connect` for the connection.

Under the hood, all variants stream CSV data between Python and Exasol over an HTTP
transport, see :ref:`csv_streaming`. The one exception is ``import_from_parquet`` when it
uses :ref:`parquet_serving`, which depends on the database version and the ``native``
argument as described in :ref:`this note <parquet_import_note>`.

.. list-table::
   :header-rows: 1

   * - Variant
     - Methods
     - Example
   * - File
     - * :meth:`~pyexasol.ExaConnection.export_to_file`
       * :meth:`~pyexasol.ExaConnection.import_from_file`
     - :ref:`example_file`
   * - Iterable
     - * :meth:`~pyexasol.ExaConnection.export_to_list`
       * :meth:`~pyexasol.ExaConnection.import_from_iterable`
     - :ref:`example_iterable`
   * - Pandas
     - * :meth:`~pyexasol.ExaConnection.export_to_pandas`
       * :meth:`~pyexasol.ExaConnection.import_from_pandas`
     - :ref:`example_pandas`
   * - Parquet
     - * :meth:`~pyexasol.ExaConnection.export_to_parquet`
       * :meth:`~pyexasol.ExaConnection.import_from_parquet`

         * The import path depends on certain conditions, as described in :ref:`this note <parquet_import_note>`.
     - :ref:`example_parquet`
   * - Polars
     - * :meth:`~pyexasol.ExaConnection.export_to_polars`
       * :meth:`~pyexasol.ExaConnection.import_from_polars`
     - :ref:`example_polars`
   * - Custom
     - * :meth:`~pyexasol.ExaConnection.export_to_callback`
       * :meth:`~pyexasol.ExaConnection.import_from_callback`
     - :ref:`example_customization`

.. _parquet_import_note:

.. note::

   ``import_from_parquet`` chooses how to import, depending on the database version
   and the ``native`` argument:

   * **Exasol 2026.1.0 and newer:**

     * ``native=True`` (the default): uses :ref:`parquet_serving`.
     * ``native=False``: uses :ref:`csv_streaming`.

   * **Older Exasol versions:** always uses :ref:`csv_streaming`.

   The native Parquet import behaves differently from the CSV streaming import, so
   code that works with one can fail with the other. Check out
   :ref:`parquet_import_differences` for the details.
