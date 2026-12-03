Basic SQL Operations
====================

Basic Query
+++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/connect_and_query.py
    :language: python
    :caption: minimal code to create connection and run query

Fetching Tuples
+++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/fetch_tuple.py
    :language: python
    :caption: all methods of fetching result set returning tuples

Fetching Dictionaries
+++++++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/fetch_dict.py
    :language: python
    :caption: all methods of fetching result set returning dictionaries

Custom Data Type Mapper
+++++++++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/fetch_mapper.py
    :language: python
    :caption: apply custom data type mapper for fetching

Query Formatting
++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/query_formatting.py
    :language: python
    :caption: SQL query formatting

Transaction Management
++++++++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/transaction.py
    :language: python
    :caption: transaction management, autocommit

Error Handling
++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/exception_handling.py
    :language: python
    :caption: error handling for basic SQL queries

Extension Functions
+++++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/ext_functions.py
    :language: python
    :caption: extension functions to help with common problems outside the scope of the database driver

Abort Query
+++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/abort_query.py
    :language: python
    :caption: abort running query from a separate thread

Context Manager
+++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/context_manager.py
    :language: python
    :caption: use WITH clause for ExaConnection and ExaStatement objects

Insert Multiple Rows
++++++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/insert_multi.py
    :language: python
    :caption: INSERT a small number of rows using prepared statements instead of HTTP transport

Metadata Requests
+++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/metadata_lock_free.py
    :language: python
    :caption: lock-free metadata requests

No-SQL Metadata
+++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/metadata_nosql.py
    :language: python
    :caption: no-SQL metadata commands introduced in Exasol v7.0+

Prepared Statements
+++++++++++++++++++

.. literalinclude:: ../../../examples/features/basic_sql_operations/prepared_statement.py
    :language: python
    :caption: creation and single / bulk execution of prepared statement
