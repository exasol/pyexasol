.. _csv_streaming:

CSV Streaming
=============

.. toctree::
    :maxdepth: 1

    parameters
    http_transport

All :ref:`variants` stream CSV data between Python and Exasol, except
``import_from_parquet`` when the native Parquet import is selected, see the
:ref:`note on the variants page <parquet_import_note>`.

PyExasol provides many :ref:`variants` to import data to and export
data from an Exasol database. To provide a consistent API, these variants have simple
interfaces that follow the same pattern:

* utilize the same inputs for generating the ``IMPORT`` and ``EXPORT`` statements.
  See :ref:`csv_parameters`.
* use the :ref:`csv_http_transport` to reduce the fetching overhead associated with large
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
