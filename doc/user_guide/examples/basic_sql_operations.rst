Basic SQL Operations
====================

Basic Query
+++++++++++

.. literalinclude:: ../../../examples/a01_basic.py
    :language: python
    :caption: minimal code to create connection and run query

Fetching Tuples
+++++++++++++++

.. literalinclude:: ../../../examples/a02_fetch_tuple.py
    :language: python
    :caption: all methods of fetching result set returning tuples

Fetching Dictionaries
+++++++++++++++++++++

.. literalinclude:: ../../../examples/a03_fetch_dict.py
    :language: python
    :caption: all methods of fetching result set returning dictionaries

Custom Data Type Mapper
+++++++++++++++++++++++

.. literalinclude:: ../../../examples/a04_fetch_mapper.py
    :language: python
    :caption: apply custom data type mapper for fetching

SQL Formatting
++++++++++++++

.. literalinclude:: ../../../examples/a05_formatting.py
    :language: python
    :caption: SQL text formatting

Transaction Management
++++++++++++++++++++++

.. literalinclude:: ../../../examples/a06_transaction.py
    :language: python
    :caption: transaction management, autocommit

Error Handling
++++++++++++++

.. literalinclude:: ../../../examples/a07_exceptions.py
    :language: python
    :caption: error handling for basic SQL queries

Extension Functions
+++++++++++++++++++

.. literalinclude:: ../../../examples/a08_ext.py
    :language: python
    :caption: extension functions to help with common problems outside the scope of the database driver

Abort Query
+++++++++++

.. literalinclude:: ../../../examples/a09_abort_query.py
    :language: python
    :caption: abort running query from a separate thread

Context Manager
+++++++++++++++

.. literalinclude:: ../../../examples/a10_context_manager.py
    :language: python
    :caption: use WITH clause for ExaConnection and ExaStatement objects

Insert Multiple Rows
++++++++++++++++++++

.. literalinclude:: ../../../examples/a11_insert_multi.py
    :language: python
    :caption: INSERT a small number of rows using prepared statements instead of HTTP transport

Metadata Requests
+++++++++++++++++

.. literalinclude:: ../../../examples/a12_meta.py
    :language: python
    :caption: lock-free metadata requests

No-SQL Metadata
+++++++++++++++

.. literalinclude:: ../../../examples/a13_meta_nosql.py
    :language: python
    :caption: no-SQL metadata commands introduced in Exasol v7.0+

Prepared Statements
+++++++++++++++++++

.. literalinclude:: ../../../examples/a14_prepared_statement.py
    :language: python
    :caption: creation and single / bulk execution of prepared statement
