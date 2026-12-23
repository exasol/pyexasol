Native Parquet Threading
========================

For the public behavior and usage details, see the :doc:`Parquet File Serving
<../user_guide/features/import_and_export/parquet/index>` page in the user guide. This
page complements it with an implementation-oriented view of the threads and transport
components behind the native Parquet ``IMPORT``.

Each batch of files is handled by cooperating threads. The calling
thread orchestrates the batch, one HTTP thread per file serves that file, and one SQL
thread executes the database statement. All of them are created by
``ExaParquetImporter``, which :meth:`ExaConnection.import_from_parquet` uses when
called with ``native=True``, see :ref:`this note <parquet_import_note>`.

.. mermaid::

    flowchart TD
        subgraph caller_group["Calling thread"]
            importer["ExaParquetImporter"]
        end

        subgraph http_group["HTTP threads, one per file of the batch"]
            http["ExaParquetHttpThread"]
        end

        subgraph sql_group["SQL thread"]
            sql["ExaSQLThread with<br/>Parquet ImportBuilder"]
        end

        files[("Local Parquet files")]
        db[("Exasol database")]

        importer --> |"starts, then waits for"| http
        importer --> |"starts, then waits for"| sql
        http --> |"reads"| files
        http <--> |"HTTP(S) transport"| db
        sql --> |"executes IMPORT INTO ... FROM PARQUET"| db
        sql -.-> |"uses addresses of"| http

HTTP Thread Internals
---------------------

Each HTTP thread (``ExaParquetHttpThread``) owns and runs a tunnel server
(``ExaParquetTCPServer``). The server uses a request handler
(``ExaParquetHttpRequestHandler``) to answer Exasol's requests for the file.

.. mermaid::

    flowchart TD
        subgraph http_group["HTTP thread"]
            http["ExaParquetHttpThread"] --> |"owns and runs"| server["ExaParquetTCPServer"]
            server --> handler["ExaParquetHttpRequestHandler"]
        end

        handler --> |"reads byte ranges"| file[("Local Parquet file")]
        handler <--> |"HTTP(S) request"| db[("Exasol database")]

Responsibilities
----------------

* **Calling thread:** ``ExaParquetImporter`` validates the parameters, runs
  ``ensure_no_nested_columns`` before any thread starts, and splits the files into
  batches. For each batch, it starts the HTTP threads and the SQL thread, and waits for
  them. It also owns the transaction: it wraps multi-batch imports in
  ``transaction_if_autocommit`` (autocommit off, then ``COMMIT`` or ``ROLLBACK``, then
  autocommit back on), see :ref:`parquet_autocommit`.
* **HTTP thread:** Owns a tunnel server and runs its request loop until a client has
  connected. The server connects out to Exasol to establish the tunnel, which yields an
  Exasol-internal address, and, if encryption is enabled, wraps the tunnel in TLS with an
  ad-hoc certificate that is generated once per import and shared by all HTTP threads. The request handler then serves the file.
* **SQL thread:** Builds and executes the ``IMPORT INTO ... FROM PARQUET`` statement.
  The statement contains one clause per file with the address of its HTTP thread, so
  Exasol can connect to it.

An Exasol tunnel accepts only one connection per statement, so every file needs its own
tunnel and HTTP thread. The number of files per ``IMPORT`` is set by
``max_files_per_batch``, and the batches run one after another.

Data Flow
---------

Exasol treats the tunnel like an object store and reads the file with HTTP requests over
one keep-alive connection:

* A ``HEAD`` request returns the headers of the matching ``GET`` without a body, so
  Exasol learns the file size from ``Content-Length``.
* A ``GET`` request with a ``Range`` header returns ``206 Partial Content`` with the
  requested bytes. Exasol uses it to read the footer and then only the row groups it
  needs.
* A ``GET`` request without a ``Range`` header returns ``200 OK`` with the whole file.
* A valid range that cannot be satisfied returns ``416 Range Not Satisfiable``.

The handler follows RFC 9110 for ``Range`` requests and streams the requested bytes in
chunks. The calling thread waits for the SQL thread first, and then terminates and joins the HTTP
threads. This differs from the CSV streaming variants, as the HTTP threads do not
depend on a callback finishing. A failure of the SQL thread surfaces before cleanup
waits for the HTTP threads.

Understanding Failures
----------------------

An exception can originate in the SQL operation or in any of the HTTP threads. Since the
components depend on one another, one failure can cause a secondary failure elsewhere.
When a batch fails, the calling thread terminates all HTTP threads, aborts the statement if
it is still running, and collects the exceptions in ``ExaNativeParquetImportError``.

The HTTP side records its errors instead of printing them:

* ``ExaParquetTCPServer.handle_error()`` stores the first exception raised while
  handling a request, such as a missing file or a broken connection.
* If the file is shorter than announced (for example, because it was modified during the
  import), the handler closes the connection and stores an ``OSError``, so Exasol sees a
  failed transfer instead of a silently truncated file.
* ``ExaParquetHttpThread.run()`` stores the exception in ``http_thread.exc``, which
  ``join_with_exc()`` raises.

Conversely, a failure in the SQL thread, for example because the database rejects the
types of a file, can leave HTTP threads waiting for a request that never comes. This is
why the calling thread terminates them.

The order matters when debugging a hang in a join. The calling thread detects the SQL
thread's error via ``join_with_exc()`` before the normal HTTP cleanup. The error reaches
the caller as ``ExaNativeParquetImportError`` only after ``_abort_after_failure`` has
terminated and joined all HTTP threads, and aborted and joined the SQL thread. A hang in
one of these joins therefore delays the error instead of losing it.
