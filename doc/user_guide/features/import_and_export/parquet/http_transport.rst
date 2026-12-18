.. _parquet_http_transport:

HTTP Transport
==============

The main purpose of this transport is to avoid reading and converting Parquet data in
Python. It uses the native Exasol command ``IMPORT INTO ... FROM PARQUET``, which is
designed to move large amounts of data. PyExasol **serves Parquet files**: it acts like a
small object store which exposes your local Parquet files to Exasol. Exasol fetches what
it needs, and decodes and loads the data itself, which bypasses the creation of
intermediate Python objects altogether.

PyExasol offloads serving the files to separate threads using the `threading`_ module,
one per file.

.. _threading: https://docs.python.org/3/library/threading.html

.. _parquet_serving_batches:

Batches
-------

Each file is served by its own thread, as an Exasol tunnel accepts only one connection
per statement. The files are grouped into batches of at most ``max_files_per_batch``
files (default ``1``, see :ref:`parquet_callback_params`). The files of a batch are
served at the same time and imported by one ``IMPORT`` statement. The batches are
processed one after another.

For example, 10 files with ``max_files_per_batch=4`` give three batches of 4, 4 and 2
files, and therefore three ``IMPORT`` statements. A larger value means fewer statements,
but more files served at the same time.
