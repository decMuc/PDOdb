# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)  
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---
## [1.6.0] – 2026-12-07

Minor release: new optional connection options. Fully backward compatible – configurations without the new
options behave exactly as in 1.5.1. All 1.5.0/1.5.1 behaviour (decimal normalization, type-aware validation,
NULL handling, `ON DUPLICATE KEY UPDATE`, binding) is unchanged.

### Added
- **TLS** for connections: `ssl_mode` (`off` | `required` | `verify`), `ssl_ca`, `ssl_cert`, `ssl_key`, `ssl_verify`.
  - `verify` checks the server certificate against `ssl_ca` including the host name.
  - With `required`/`verify` the real state is checked via `Ssl_cipher` after connecting; an unencrypted connection
    is discarded and a `\PDOException` is thrown (no silent fallback).
  - If `ssl_mode` is not given it is derived: `ssl_ca` → `verify`, other `ssl_*` → `required`, nothing → `off`.
  - Uses `Pdo\Mysql::ATTR_*` on PHP ≥ 8.4, `PDO::MYSQL_ATTR_*` before.
- **`connect_timeout`** (seconds, `PDO::ATTR_TIMEOUT`): limit for establishing the TCP connection.
- **`read_timeout`** (seconds, `mysqlnd.net_read_timeout`): limit for waiting on server data, also during the handshake.
  Applies to all reads of that connection (also long queries); set only while connecting, the global ini value is restored.
- **`init_commands`**: SQL statements executed in order after every (re)connect. A failing command discards the
  connection and throws a `\PDOException` ("Init command #n failed: …").
- `reconnect(?string $connectionName = null)` – refused during an active transaction.
- `PDOdb::hasInstance(string $name)`, `PDOdb::closeInstance(string $name)`, `getTlsStatus()`.
- `PDOdb::CONNECTION_OPTION_KEYS`, `PDOdb::SSL_MODE_*` constants.
- Test suite `tests/` (PHPUnit): unit tests without database, integration tests against MariaDB/MySQL configured via
  environment variables (see `tests/README.md`).

### Changed
- Invalid or contradictory connection options throw an `\InvalidArgumentException` when the connection is configured
  (`addConnection()` / constructor), not on first use.
- Connection errors are rethrown as a new `\PDOException` (message prefixed with `Connection '<name>' failed: `,
  same driver message and code, no previous exception) so the stack trace of the driver exception – which may contain
  DSN and password as arguments – is not propagated.
- `var_dump()`/`print_r()` of a PDOdb object no longer show the password (`__debugInfo()`).
- `disconnect()` now releases all connection-bound state of the profile: the direct handle (`$this->pdo`, which
  could keep a server connection open), the column type cache and the transaction/lock flags (the server rolls
  back an open transaction on disconnect, so the flags were wrong afterwards).
- `closeInstance()` is refused while a transaction is active.
- `read_timeout` throws a `\PDOException` if `mysqlnd.net_read_timeout` cannot be changed (e.g. `php_admin_value`)
  instead of silently connecting without the timeout.
- Constructor and `addConnection()` mark credentials with `#[\SensitiveParameter]` (effective on PHP ≥ 8.2).

### Tests
- `examples/testrun.php`: 131/131 regression tests passed.
- PHPUnit: 43/43 unit and integration tests passed.
- **Total: 174/174 tests passed.**
- Tested with PHP 8.3, MariaDB 10.11 and mysqlnd.
- Verified TLS enforcement, certificate and hostname validation,
  TLS downgrade protection, per-connection timeouts,
  initialization commands and connection cleanup.
- PHP 8.1, MySQL 8 and libmysqlclient remain untested.

### Notes
- The instance registry already supported several servers with the same database name and different credentials for
  the same database (instances are identified by their `instance` name only); 1.6.0 only adds explicit close/replace.
- The public property `$autoReconnect` still has no effect (as before); use `reconnect()`.
- TLS over a Unix socket is not supported by mysqlnd and is rejected.
- Verified with mysqlnd: when TLS is required and the server does not offer TLS (no TLS support, or a
  man-in-the-middle stripping the capability), the driver aborts **before** sending the handshake response –
  user name and password hash are never transmitted. The `Ssl_cipher` check is an additional safeguard; for
  client libraries that might authenticate before it runs, it can only prevent further use, not undo the transfer.
- `read_timeout` is applied per connection: several instances with different values work side by side in one process.
- Clones created with `connection()` hold their own PDO handles; `closeInstance()` does not affect them.

---
## [1.5.1] – 2026-12-03

Patch release: bug fixes only, no new features. Both bugs also exist in 1.4.0.

### Fixed
- **`NULL` in `ON DUPLICATE KEY UPDATE` was stored as the string `"Array"`.**
  `$db->onDuplicate(['col'])->insert(…, ['col' => null])` bound the internal array `['value' => null, 'type' => …]`
  instead of `NULL`: VARCHAR/TEXT columns silently received `"Array"`, numeric columns failed (strict mode) or
  received `0` (non-strict). Cause: `isset($value['value'])` is `false` for `NULL` in `_bindParam()` and
  `_buildInsert()`; now `array_key_exists()`. Affects the column list form and the explicit value form of `onDuplicate()`.
- **A `NULL` as the first bound parameter of a subquery was dropped** (`getSubQuery()` removed it as a supposed
  mysqli "dummy entry", which PDOdb never adds) → "Invalid parameter number". Now all parameters are passed on.
- All other bind paths were reviewed for the same pattern (`_getBindValues()`, positional/named expansion,
  `rawQuery()`): they already use `array_key_exists()` / `??` correctly.
- **`rawQuery()` altered the SQL before executing it** (`rawAddPrefix()`): line breaks were removed without
  replacement (`"SELECT a\nFROM t"` → `SELECT aFROM t`), a `-- comment` therefore commented out the rest of the query,
  and all whitespace runs were collapsed – also inside string literals (`'a  b'` → `'a b'`). The prefix was also
  inserted into literals and comments (`'from users'` → `'from tst_users'`), after `ON DUPLICATE KEY UPDATE`
  (`UPDATE name` → `UPDATE tst_name`), after `FOR UPDATE`, inside `EXTRACT(YEAR FROM col)`, before `DUAL` and into
  the database part of qualified names (`FROM db.users` → `FROM tst_db.users`).
  `rawAddPrefix()` is now a small tokenizer: the query is returned **byte for byte** (line breaks, indentation,
  multiple spaces, string literals incl. escaped quotes, `--`/`#`/`/* */` comments, backtick identifiers); only
  table references directly after `FROM`, `JOIN`, `INTO`, `UPDATE`, `DESCRIBE` (comments/whitespace in between
  allowed) are prefixed – not qualified, system-schema or already prefixed names. Without a prefix the query is
  passed through unchanged. As before, only the first table after a keyword is prefixed (`FROM a, b`).

### Tests
- `examples/testrun.php`: new sections "1.5.1 – …" (14 tests): NULL, `''`, `0`, `false` and regular values through
  INSERT, UPDATE, ON DUPLICATE KEY UPDATE (column list and explicit values), `insertMulti()`, `insertBulk()`,
  `replace()`, verified through an independent PDO connection; NULL as first subquery parameter; `rawAddPrefix()`
  with line breaks, comments, literals, escaped quotes, backticks, all table keywords and non-table positions.
  131/131 on MariaDB 10.11.

### Known issues (unchanged)
- `having()` with an aggregate expression, see 1.5.0.
- `having()` rejects bound values that look like SQL (`O'Neil`, `a -- b`, `x or y`), see README "Security heuristics".

## [1.5.0] – 2026-12-02

Focus: automatic decimal normalization is now driven by the **actual column type**, and numeric
input is validated by PDOdb itself – independent of the SQL mode.
Up to 1.4.0 every bound string was normalized heuristically. This altered IP addresses
(`"178.248.243.197"` → `"178248243197"`, `"192.168.100.200"` → `"192168100200"`) and other texts.

### Changed (behaviour – see "Migration to 1.5.0" in the README)
- **Normalization only for known decimal columns**: `DECIMAL`, `NUMERIC`, `FLOAT`, `DOUBLE`, `REAL`
  (incl. `FIXED`/`DEC`). All other types (CHAR/VARCHAR, TEXT, JSON, BINARY/VARBINARY/BLOB, ENUM/SET,
  date/time, INET4/INET6 …) and columns of unknown type receive strings **unchanged**.
- **A single dot is always the decimal point** in the automatic path: `"1.234"` stays `1.234` (1.4.0: `1234`).
  Repeated dots with exact groups of three (`"1.234.567"`) are still thousands separators.
  For German input without decimals use `decimal('1.234', PDOdb::DECIMAL_DE)` → `"1234"`.
- **`rawQuery()` / `rawQueryOne()` / `rawQueryValue()` no longer normalize strings** (target type unknown).
  Use `$db->decimal()` explicitly. No SQL parsing is done to guess column types.
- **Numeric validation independent of the SQL mode** (INSERT, REPLACE, UPDATE, insertBulk, ON DUPLICATE KEY UPDATE,
  WHERE comparisons, joinWhere):
  - integer columns accept only integers (`"42"`, `" -7 "`, `"00123"`). `"19,90"`, `"1.234"`, `"abc"`, `"12abc"` and,
    in writes, `""` throw an `InvalidArgumentException` instead of being stored as `0`/`20`/`1234`/`12`.
  - decimal columns accept unambiguous decimals and numeric literals (`"1e2"`). `"1.4.0"`, `"abc"` and, in writes, `""`
    throw an `InvalidArgumentException` instead of being stored as `0.00` (1.4.0: `number_format((float)'abc')`).
  - In WHERE comparisons an empty string remains a valid comparison value (unchanged from 1.4.0).
    `LIKE`, `SOUNDS LIKE`, `HAVING`, `whereRaw()`, `rawQuery()` are not validated.
  - Range checks (e.g. negative values for UNSIGNED, overflow) are still left to the database.
- **DECIMAL without float conversion**: scaling to the column's scale is done exactly on the string
  (round half away from zero). High precision values such as `DECIMAL(30,10)` stay exact.
  Rounding happens **only on writes**; comparisons (WHERE, OR WHERE, joinWhere, IN/NOT IN, BETWEEN/NOT BETWEEN,
  incl. nested subqueries) normalize the format only and keep the exact value (`'19,999'` → `'19.999'`, not `20.00`).
- **Spaces as thousands separators** (` `, U+00A0, U+202F) are validated strictly in `DECIMAL_AUTO`, `DECIMAL_DE`
  and `DECIMAL_EN`: first group 1–3 digits, then exact groups of three, one space type per value, no combination
  with `.`/`,` thousands, no spaces in the fraction. Leading/trailing whitespace is trimmed.
  `"1 234,5"` → `1234.5`; `"12 34,5"`, `"1 2 3"`, `"1 234.567,8"` throw.
- **Floats** are bound in their shortest exact form (`19.9` instead of `"19.899999999999999"`, `1.0E-5` → `"0.00001"`).
- **Booleans** are bound as `"1"`/`"0"` (1.4.0 bound `false` as `""` in some paths → error for INT columns).
- No normalization at parameter-binding time (`_bindParam()`) anymore – no double normalization;
  values explicitly bound as strings stay untouched.
- Column types are read once per table and instance (`DESCRIBE`, cached per connection and table) as soon as a
  string is written to or compared with a column of that table.

### Added
- `decimal(string|int|float|null $value, string $format = PDOdb::DECIMAL_AUTO): ?string` – explicit, validated
  normalization. Formats: `DECIMAL_AUTO` (default, single dot = decimal point), `DECIMAL_DE` (dot = thousands,
  comma = decimal), `DECIMAL_EN` (comma = thousands, dot = decimal). Invalid/ambiguous input throws.
- Constants `PDOdb::DECIMAL_AUTO`, `PDOdb::DECIMAL_DE`, `PDOdb::DECIMAL_EN`.
- `ip(string $ip): string` – validates IPv4/IPv6 (`FILTER_VALIDATE_IP`, private, loopback and IPv4-mapped
  addresses allowed, no CIDR) and returns the address unchanged.
- `whereIP()` / `orWhereIP()` – WHERE for IPv4/IPv6 (auto-detected), arrays with `IN`/`NOT IN`.
  Works with VARCHAR/CHAR and MariaDB `INET4`/`INET6`.
- `clearColumnCache()` – drops cached column types of the connection; `rawQuery()` calls it automatically
  for `ALTER`/`CREATE`/`DROP`/`RENAME`/`TRUNCATE`.

### Fixed
- IP addresses and other texts containing dots/commas were altered in WHERE, UPDATE, ON DUPLICATE KEY UPDATE,
  JOIN conditions and `rawQuery()`.
- `insert()` / `replace()` / `insertBulk()`: the comma normalization introduced in 1.3.7 never applied here
  (column type was looked up without a table name) – `"19,90"` into DECIMAL failed. Now normalized.
- **Subqueries ignored the table prefix** (`subQuery()->get('users')` queried `users` instead of `tst_users`).
  The prefix is now applied; names that already start with the prefix or are database-qualified (`db.table`)
  are not prefixed twice, so code that passed fully prefixed names keeps working. Aliases and nested subqueries
  are supported.
- **Nested subqueries** failed with "Cannot access offset of type string on string" in `getSubQuery()`.
- Subqueries resolve column types through the creating instance (the type lookup could previously reset the
  subquery's state).
- `joinWhere()`: values are normalized/validated by the column type of the joined table.
- Comparison values were rounded to the column scale (`where('price', '19,999')` on `DECIMAL(10,2)` became
  `= 20.00`, shifting `<`, `>`, `BETWEEN` bounds). Found during 1.5.0 review, fixed before release.
- The decimal parser removed **all** spaces before parsing, so `"12 34,5"` became `1234.5` and `"1 2 3"` became
  `123`. Found during 1.5.0 review, fixed before release.

### Known issues (unchanged from 1.4.0)
- `having()` with an aggregate expression (`having('MAX(price)', …)`) quotes the expression as a column name
  and fails with a syntax error. Use a SELECT alias instead. Not related to 1.5.0 changes.
- Column cache keyed by connection **and** table (was table only); prefixes and table/JOIN aliases are resolved.

### Deprecated (unchanged, still available in 1.5.0)
- `escape()`, `map()`, `query()`, direct `$pageLimit` assignment and `$count` / `$totalCount` / `$totalPages`
  property access remain available; their removal is now scheduled for **v2.0.0** (was "v1.5.x").
- `_normalizeDecimalStringSimple()` (1.4.0 heuristic) is kept, marked deprecated and no longer used internally.

### Tests
- `examples/testrun.php`: new sections "1.5.0 – …" (50 tests). Every value is stored in MariaDB and read back,
  identical inputs against different column types, all binding paths, non-strict SQL mode, subqueries with prefix,
  aliases and nesting. All 67 existing tests still pass (117/117 on MariaDB 10.11).

## [1.4.0] – 2026-05-14

### Added
- `whereLike()` / `orWhereLike()` / `whereNotLike()` / `orWhereNotLike()`:
    - Adds LIKE-based WHERE conditions with configurable wildcard mode.
    - Mode options: `'both'` (default, `%value%`), `'left'` (`%value`), `'right'` (`value%`), `'none'` (no wildcards).
    - Example: `$db->whereLike('name', 'alice')` → `WHERE name LIKE '%alice%'`

- `whereSoundsLike()` / `orWhereSoundsLike()`:
    - Adds phonetic WHERE conditions using MySQL's `SOUNDS LIKE` operator (Soundex algorithm).
    - Useful for fuzzy name searches where spelling may vary.

- `openWhereGroup()` / `closeWhereGroup()` / `whereGroup()`:
    - Allows grouping WHERE conditions with parentheses for complex AND/OR logic.
    - `openWhereGroup()` and `closeWhereGroup()` provide manual control.
    - `whereGroup()` accepts a callback and closes the group automatically, preventing unclosed parentheses.
    - Supports unlimited nesting depth.
    - Inspired by and based on the work of [@xJuvi](https://github.com/xJuvi) (see [PR #14](https://github.com/decMuc/PDOdb/pull/14)).

- Named placeholders in `rawQuery()`, `rawQueryOne()` and `rawQueryValue()`:
    - Both `:name` and `name` (without colon) are now accepted as named placeholder keys.
    - Example: `$db->rawQuery("SELECT * FROM users WHERE role = :role", ['role' => 'admin'])`

### Fixed
- `join()`: Table prefix was not automatically applied to joined tables.
- `_buildInsert()`: Bind parameters from subquery objects were silently lost, causing SQL syntax errors.
- `rawAddPrefix()`: System databases (`information_schema`, `performance_schema`, `mysql`, `sys`) are no longer incorrectly prefixed.
- `copy()`: Replaced `serialize()`/`unserialize()` with `clone` to prevent fatal errors when an active PDO connection is present.
- `_secureSanitizeWhere()`: WHERE group markers (`__group_open` / `__group_close`) are now correctly skipped during sanitization.

## [1.3.9] – 2025-11-21
### Fixed
- Resolved PHP 8.4 deprecation warnings for implicitly nullable parameters:
    - `get()` and `query()` now declare `$numRows` as `int|array|null` (in line with the existing PHPDoc).
    - Optional array parameters in `rawQueryOne()`, `insertMulti()` and the internal `_buildQuery()` helper are now explicitly nullable (`?array`).
- No behavioural changes – this release only adjusts type declarations to keep PDOdb clean under PHP 8.4.

## [1.3.8] – 2025-11-10
### Fixed decimal normalization

## [1.3.7] – 2025-10-28
### Added
- `whereRaw()` and `orWhereRaw()`:
    - Allows injecting custom WHERE fragments (including complex grouped logic, nested AND/OR blocks, function calls, multi-column comparisons, etc.).
    - Supports `?` placeholders plus a value array for proper PDO prepared binding, e.g.  
      `$db->whereRaw("(base_name LIKE ? OR sku LIKE ?)", [$search, $search]);`
    - Can be combined with existing builder methods and will be included in `$db->get()`, `$db->update()`, `$db->delete()`, etc.

- Automatic decimal comma normalization for numeric columns:
    - When writing to `DECIMAL`, `FLOAT`, `DOUBLE`, etc., values like `"12,20"` are now automatically normalized to `"12.20"` internally.
    - Removes the need to manually replace commas with dots before insert/update.
    - Applies only to numeric column types; regular string/text fields are not touched.

### Changed
- Internal WHERE builder now supports raw segments alongside the typed helpers (`whereInt()`, `whereStr()`, …). Raw segments are appended without column/operator validation by design, but their parameters (if provided) are still bound via prepared statements.

### Notes
- Decimal normalization is considered non-breaking: existing code that already passes `"12.20"` continues to behave the same. The feature mainly removes repetitive pre-processing of localized numeric input.
## [1.3.6] – 2025-08-15
### Added
- Reuse of named scalar placeholders across multiple SQL occurrences.
- Deterministic expansion for named arrays: :name_{occIdx}_{elemIdx}.

### Changed
- Strict separation of named vs. positional placeholders.
- Clearer exceptions; guaranteed state reset on error.

### Fixed
- Accurate placeholder/parameter count validation for positional arrays.

### Breaking
- Empty arrays now throw InvalidArgumentException.
- Mixing named and positional placeholders throws InvalidArgumentException.
---
## [1.3.5] – 2025-07-20

### Added
- Internal query counter (`_queryCounter`) with automatic tracking via `countQuery()`
- Manual error registration via `setManualLastErrors()` with `_manualErrorSet` flag
- Batch mode flag (`_batchMode`) to suppress counter increments during multi-inserts
- Improved `getLastError()` and `getLastErrno()` to return error from latest counted query only

### Changed
- Refactored `handleException()` and all insert methods to unify error tracking
- `_buildInsert()` now handles counter increment internally (unless in batch mode)
- Reset logic now clears `_manualErrorSet` and `_batchMode` reliably (`reset(true)`)

### Fixed
- Prevented stale or incorrect query counter states after manual or multi-insert failures
- `paginate()` now resets state cleanly and no longer double-counts queries
---
## [1.3.4] – 2025-07-19

### Fixed
- Fixed `delete()` query bug causing `DELETE WHERE ...` without table name
- Resolved fatal exception when calling `where() + delete()`

### Added
- Full support for `[F]`, `[I]`, `[N]` placeholders in `insert()`, `update()`, `replace()`
- Subquery validation and alias extraction
- New central `_secureValidateInsertValues()` for value safety

### Changed
- `secureWhere()`: stronger validation (aggregates, suspicious input, function safety)
- Improved `setPageLimit()`, `getReturnKey()` – now instance-safe
- Query debug tracking (`_lastDebugQuery`) activated even on errors

### Internal
- Cleaned up `_buildQuery()` structure and reset behavior
- Improved logging via `logQuery()` and `logException()` in all query types

### ⚠️ Deprecated (to be removed in v1.5.0)

- `$db->pageLimit`  
  → use `setPageLimit()` instead (instance-safe)

- `$db->map`  
  → use `setReturnKey()` instead

- `$db->arrayBuilder()`, `$db->objectBuilder()`, `$db->jsonBuilder()`  
  → use `setOutputMode('array' | 'object' | 'json')` instead

- `$db->escape()`  
  → remains a non-functional dummy and may be removed in a future version

- Static global instance via `getInstance()`  
  → use named instances via `getInstance('your_name')` instead
---

## [1.3.3] – 2025-07-14

### Added

- **Heuristic WHERE condition checker** (enabled by default):  
  A new safeguard mechanism has been added to detect suspicious WHERE clause values based on simple heuristics.  
  This helps catch obvious SQL injection attempts (e.g. `1; DROP TABLE`, `SLEEP(1)`, etc.) even when using the base `where()` method.

### Config
- The heuristic check can be disabled globally via:

```php
  define('PDOdb_HEURISTIC_WHERE_CHECK', false);
```  
**Notes**
* This check adds a small performance cost (typically 1–3 ms per affected query), but significantly improves safety for legacy or user-controlled input.

## [1.3.2] – 2025-07-12
### Changed
- Reorganized method order across the entire class (grouped logically)
- secureHaving(): added support for alias/aggregate validation
- _buildCondition(): detects SQL functions and skips ticks accordingly
- HAVING clauses with invalid inputs now trigger exceptions, not fatal errors


[1.3.0] – 2025-07-08
### Added
Default instance name `$instance = 'default'` added to simplify multi-instance management.
This ensures consistent fallback behavior if no named instance is specified.

### Removed
Removed legacy methods `loadData()` and `loadXml()`.

These were inherited from the original MySQLi-based implementation (ThingEngineer),
but rely on `LOAD DATA INFILE` and `LOAD XML INFILE`, which are insecure, non-portable,
and fundamentally incompatible with a PDO-based database wrapper.

Developers should use native PHP CSV/XML parsing with prepared INSERT statements instead.

## [1.2.0] – 2025-07-03

### Added
- Full SQL expression validation for `groupBy()` and `orderBy()` methods
- Security filter: Blocks dangerous SQL constructs (e.g. `UNION`, `DROP`, `SLEEP`, etc.)
- Expression parser:
    - Nested function support (e.g. `ROUND(ABS(price), 2)`)
    - CASE WHEN validation with deep inspection
    - Literal and operator detection (e.g. `total > 100`)
- Extensive test coverage for allowed and blocked payloads

### Changed
- `validateSqlExpression()` is now used internally by `groupBy()` and `orderBy()` to enforce safe syntax
- Removed internal `$this->reset()` call to avoid silent data loss between method calls

### Fixed
- Fixed missing exception in CASE WHEN expressions with invalid inner content
- Proper handling of blocked `ORDER BY RAND()`, `SLEEP()`, `DROP TABLE`, and similar injection attempts


## [1.1.0] – 2025-07-03
### Added
- `whereInt()` / `orWhereInt()` for strict integer filtering
- `whereFloat()` / `orWhereFloat()` for safe float/decimal filtering
- `whereString()` / `orWhereString()` to block unsafe strings or injection attempts
- `whereBool()` / `orWhereBool()` with strict `true|false|1|0` validation
- `whereIsNull()` / `orWhereIsNull()` for `IS NULL` conditions
- `whereIsNotNull()` / `orWhereIsNotNull()` for `IS NOT NULL` conditions
- `whereIn()` / `orWhereIn()` using parameterized `IN (...)` clauses
- `whereNotIn()` / `orWhereNotIn()` using parameterized `NOT IN (...)` clauses

### Changed
- Bumped version from `v1.0.3` to `v1.1.0`
- Updated `README.md` with usage examples and behavior notes for all new methods