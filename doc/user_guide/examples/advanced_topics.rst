Advanced Topics
===============

Connection Redundancy
+++++++++++++++++++++

.. literalinclude:: ../../../examples/c01_redundancy.py
    :language: python
    :caption: connection redundancy, handling of missing nodes

Edge Cases
++++++++++

.. literalinclude:: ../../../examples/c02_edge_case.py
    :language: python
    :caption: storing and fetching biggest and smallest values for data types available in Exasol

.. _using_dbapi2_example:

Using DB-API 2.0
++++++++++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/use_dbapi2.py
    :language: python
    :caption: using the DB-API 2.0 facade

SSL Encryption
++++++++++++++

.. literalinclude:: ../../../examples/c04_encryption.py
    :language: python
    :caption: SSL-encrypted WebSocket connection and HTTP transport

Custom Session Parameters
+++++++++++++++++++++++++

.. literalinclude:: ../../../examples/c05_session_params.py
    :language: python
    :caption: passing custom session parameters client_name, client_version, etc.

Local Config File
+++++++++++++++++

.. literalinclude:: ../../../examples/c06_local_config.py
    :language: python
    :caption: connect using local config file

Profiling
+++++++++

.. literalinclude:: ../../../examples/c07_profiling.py
    :language: python
    :caption: last query profiling

Snapshot Transactions
+++++++++++++++++++++

.. literalinclude:: ../../../examples/c08_snapshot_transactions.py
    :language: python
    :caption: snapshot transactions mode, which may help with metadata locking problems

UDF Script Output
+++++++++++++++++

.. literalinclude:: ../../../examples/c09_script_output.py
    :language: python
    :caption: run query with UDF script and capture output (may not work on a local laptop)

Class Extension
+++++++++++++++

.. literalinclude:: ../../../examples/c10_overload.py
    :language: python
    :caption: extend core PyExasol classes to add custom logic

Quoted Identifiers
++++++++++++++++++

.. literalinclude:: ../../../examples/c11_quote_ident.py
    :language: python
    :caption: enable quoted identifiers for import_*, export_* and other relevant functions

Thread Safety
+++++++++++++

.. literalinclude:: ../../../examples/c12_thread_safety.py
    :language: python
    :caption: built-in protection from accessing connection object from multiple threads simultaneously

DSN Parsing
+++++++++++

.. literalinclude:: ../../../examples/c13_dsn_parsing.py
    :language: python
    :caption: parsing of complex connection strings and catching relevant exceptions

HTTP Proxy
++++++++++

.. literalinclude:: ../../../examples/c14_http_proxy.py
    :language: python
    :caption: connection via HTTP proxy

Garbage Collection
++++++++++++++++++

.. literalinclude:: ../../../examples/c15_garbage_collection.py
    :language: python
    :caption: detect potential garbage collection problems due to cross-references
