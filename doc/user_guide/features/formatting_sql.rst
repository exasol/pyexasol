Formatting SQL Statements
=========================

PyExasol provides custom Exasol-specific formatter based on standard `Python 3 Formatter <https://docs.python.org/3/library/string.html#string.Formatter>`_.

You're not forced to use this formatter. You can always overload it using `cls_formatter` connection option or format raw SQL yourself.

Types of placeholders
----------------------

Formatter supports only `new-style named placeholders <https://peps.python.org/pep-3101/>`__ and optional "conversion" to specify placeholder type.

.. code-block:: python

    "foo {a}, {b}, {c!s}"

If type was not defined, formatter assumes it's a string value by default (`!s`).

.. list-table::
   :header-rows: 1

   * - Conversion
     - Function
     - Description
   * - `!s`
     - ``.quote()``
     - Escapes string value and wraps it with single quotes.
       It can also be used for dates, timestamps, numbers, etc.
   * - `!d`
     - ``.safe_decimal()``
     - Validates decimal value and puts it without quotes.
       Could be useful for `LIMIT`, `OFFSET`, math expressions.
   * - `!f`
     - ``.safe_float()``
     - Similar to `!d`, but allows expressions with exponent part commonly
       used in float values.
   * - `!i`
     - ``.safe_ident()``
     - Validates identifier and puts it without quotes.
       It allows you to pass lower-cased identifiers to query upper-cased named tables
       while keeping it "safe". It is the "convenient" version of identifier placeholder.
   * - `!q`
     - ``.quote_ident()``
     - Escapes string identifier and wraps it with double quotes.
       It allows you to pass lower-cased identifiers to query lower-cased table names.
       It is the "proper" version of identifier placeholder.
   * - `!r`
     - ``str()``
     - Converts value to string and puts it "as is" without any escaping or checks.
       Useful as "raw sql" placeholder to build complex queries
       and to pass query parts like `ASC`, `DESC`, `TRUE`, `FALSE` etc.

All value-oriented placeholders convert `None` values into `NULL` without quotes.
Please remember that Exasol empty string is converted to `NULL` by database itself.

All identifier-oriented placeholder also accept `tuples` for multi-level identifier scenarios. For example:

.. code-block:: python

    safe_ident('my_schema', 'my_table')
    >>> my_schema.my_table

    quote_ident('my_schema', 'my_table', 'my_column')
    >>> "my_schema"."my_table"."my_column"

For all `list`-typed values each element will be converted independently and joined into final string using `, ` (comma and space). You may use it to pass multiple values to `IN ()` and `NOT IN ()` expressions.

Complete example
----------------

A complete, runnable example that combines these placeholders is available in the
:ref:`query formatting example <query_formatting_example>`. To run it, first complete
the preparation steps in :ref:`examples`, which include creating the example data.

IntelliJ IDE User Parameters
----------------------------
It is possible to teach the IDE to recognize PyExasol placeholders in SQL strings.

1. Settings -> Tools -> Database -> User Parameters
2. Add a new pattern: `\\{\\w+(\\!\\w)?\\}`
