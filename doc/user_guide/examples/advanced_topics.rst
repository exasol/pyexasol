Advanced Topics
===============

Connection Redundancy
+++++++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/node_redundancy.py
    :language: python
    :caption: connection redundancy, handling of missing nodes

Edge Cases
++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/edge_cases.py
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

.. literalinclude:: ../../../examples/features/advanced_topics/ssl_encryption.py
    :language: python
    :caption: SSL-encrypted WebSocket connection and HTTP transport

Custom Session Parameters
+++++++++++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/session_parameters.py
    :language: python
    :caption: passing custom session parameters client_name, client_version, etc.

Local Config File
+++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/config_file.py
    :language: python
    :caption: connect using local config file

Profiling
+++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/profiling.py
    :language: python
    :caption: last query profiling

.. _snapshot_transactions_example:

Snapshot Transactions
+++++++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/snapshot_transactions.py
    :language: python
    :caption: snapshot transactions mode, which may help with metadata locking problems

UDF Script Output
+++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/udf_script_output.py
    :language: python
    :caption: run query with UDF script and capture output (may not work on a local laptop)

Class Extension
+++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/class_extension.py
    :language: python
    :caption: extend core PyExasol classes to add custom logic

Quoted Identifiers
++++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/quote_identifiers.py
    :language: python
    :caption: enable quoted identifiers for import_*, export_* and other relevant functions

Thread Safety
+++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/thread_safety.py
    :language: python
    :caption: built-in protection from accessing connection object from multiple threads simultaneously

DSN Parsing
+++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/dsn_parsing.py
    :language: python
    :caption: parsing of complex connection strings and catching relevant exceptions

HTTP Proxy
++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/http_proxy.py
    :language: python
    :caption: connection via HTTP proxy

Garbage Collection
++++++++++++++++++

.. literalinclude:: ../../../examples/features/advanced_topics/garbage_collection.py
    :language: python
    :caption: detect potential garbage collection problems due to cross-references
