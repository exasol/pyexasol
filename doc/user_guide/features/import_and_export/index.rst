.. _importing_and_exporting:

Importing and Exporting
=======================

.. toctree::
    :maxdepth: 2

    csv/index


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
uses the native Parquet import\*, which does not stream CSV.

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
       * :meth:`~pyexasol.ExaConnection.import_from_parquet`\*
     - :ref:`example_parquet`
   * - Polars
     - * :meth:`~pyexasol.ExaConnection.export_to_polars`
       * :meth:`~pyexasol.ExaConnection.import_from_polars`
     - :ref:`example_polars`
   * - Custom
     - * :meth:`~pyexasol.ExaConnection.export_to_callback`
       * :meth:`~pyexasol.ExaConnection.import_from_callback`
     - :ref:`example_customization`

.. note::

   \* On Exasol 2026.1.0 and newer, ``import_from_parquet`` uses the native Parquet import by
   default, which does not stream CSV and is therefore not covered by :ref:`csv_streaming`
   or its parameters.

   Pass ``native=False`` to use the callback-based import, which streams
   CSV. The behavior of ``import_from_parquet`` also differs subtly depending on whether
   ``native`` is true or not, see the import usage notes in
   :ref:`the Parquet example <native_parquet_import>`.
