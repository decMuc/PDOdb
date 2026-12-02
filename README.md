# PDOdb – A Secure MySQL Query Builder for PHP 8+

PDOdb is a modern database wrapper built on top of PDO. It gives you a clean, expressive API for building queries without writing raw SQL by hand – while staying safe, strict and fast by default.

Inspired by [ThingEngineer/MySQLiDb](https://github.com/ThingEngineer/MysqliDb), but rewritten from scratch for PDO with full type-safe WHERE methods, strict injection protection and a fluent or step-by-step API – your choice.

📘 **Documentation:** https://DocsPDOdb.decmuc.dev

---

## Why PDOdb?

Because writing `$pdo->prepare("SELECT...")` for the hundredth time is boring – and forgetting to bind a parameter is how things go wrong.

PDOdb handles the boring parts. You write what you mean:

```php
$user = $db->whereInt('id', 42)->getOne('users');
// → SELECT * FROM users WHERE id = 42 LIMIT 1
```

No manual prepare, no manual bind, no white screen on error. Exceptions all the way.

---

## Installation

```bash
composer require decmuc/pdodb
```

Or [download manually](https://github.com/decMuc/PDOdb/releases/latest) – PDOdb is a single file.

---

## Quick Start

```php
require 'vendor/autoload.php';
use decMuc\PDOdb\PDOdb;

$db = new PDOdb([
    'host'     => 'localhost',
    'username' => 'root',
    'password' => 'secret',
    'db'       => 'my_database',
    'charset'  => 'utf8mb4',
]);
```

Both styles work – use whichever fits your code:

```php
// Step by step – easy to read and extend
$db->whereInt('active', 1);
$db->whereString('role', 'admin');
$db->orderBy('created_at', 'DESC');
$users = $db->get('users');

// Fluent – compact for experienced devs
$users = $db->whereInt('active', 1)
            ->whereString('role', 'admin')
            ->orderBy('created_at', 'DESC')
            ->get('users');

// → SELECT * FROM users WHERE active = 1 AND role = 'admin' ORDER BY created_at DESC
```

---

## Features

- ✅ **Type-safe WHERE methods** – `whereInt()`, `whereFloat()`, `whereString()`, `whereBool()`, `whereDate()`, `whereIP()`, `whereLike()`, `whereSoundsLike()` and more
- ✅ **Column-type aware decimal normalization** – `"19,90"` → `19.90` only for DECIMAL/FLOAT/DOUBLE columns, strings stay untouched (1.5.0)
- ✅ **Numeric validation independent of the SQL mode** – invalid numbers never end up as `0` (1.5.0)
- ✅ **IPv4 / IPv6 helpers** – `ip()`, `whereIP()`, `orWhereIP()` incl. MariaDB `INET4`/`INET6`
- ✅ **Prepared statements** – all values are bound automatically, never interpolated
- ✅ **Heuristic injection check** – blocks obvious attack patterns like `1 OR 1=1` before they even reach the DB
- ✅ **Fluent or step-by-step API** – both work, both produce the same SQL
- ✅ **WHERE grouping** – `whereGroup()` for parenthesized conditions
- ✅ **Joins & subqueries** – with prefix support and aliasing
- ✅ **Transactions** – `startTransaction()`, `commit()`, `rollback()`
- ✅ **Bulk insert & pagination** – `insertBulk()`, `paginate()`
- ✅ **Table prefix** – set once, applied everywhere automatically
- ✅ **Multiple instances** – connect to several databases side by side
- ✅ **Named placeholders** in `rawQuery()` – both `:name` and `name` style
- ✅ **Debug & trace** – `setTrace(true)`, `getLastDebugQuery()`, debug levels 0–3

---

## A Few More Examples

```php
// Boolean flags – the clean way
$db->whereBool('is_active', true)->get('users');
// → SELECT * FROM users WHERE is_active = 1

// Date range
$db->whereDateBetween('created_at', '2025-01-01', '2025-12-31')->get('orders');
// → SELECT * FROM orders WHERE created_at BETWEEN '2025-01-01' AND '2025-12-31'

// LIKE with wildcard modes
$db->whereLike('name', 'john', 'both')->get('users');
// → SELECT * FROM users WHERE name LIKE '%john%'

// WHERE groups with parentheses
$db->whereInt('active', 1)
   ->whereGroup(function($q) {
       $q->whereString('role', 'admin')
         ->orWhereString('role', 'editor');
   })
   ->get('users');
// → SELECT * FROM users WHERE active = 1 AND (role = 'admin' OR role = 'editor')

// Raw query with named placeholders
$db->rawQuery("SELECT * FROM users WHERE id = :id AND role = :role", [
    'id'   => 42,
    'role' => 'admin',
]);

// Raw SQL keeps its formatting – multi-line SQL and comments are fine (1.5.1).
// With a prefix, only table references after FROM/JOIN/INTO/UPDATE/DESCRIBE are prefixed,
// never literals, comments, qualified names (db.table) or already prefixed names.
$db->rawQuery("
    SELECT u.id, u.name   -- users with orders
      FROM users u
      JOIN orders o ON o.user_id = u.id
     WHERE o.status = ?
", ['shipped']);

// Insert & get ID
$id = $db->insert('users', [
    'name'  => 'Alice',
    'email' => 'alice@example.com',
    'active' => 1,
]);

// Transactions
$db->startTransaction();
try {
    $db->insert('orders', ['user_id' => 1, 'total' => 49.99]);
    $db->update('users', ['last_order' => date('Y-m-d')], $db->whereInt('id', 1));
    $db->commit();
} catch (\Throwable $e) {
    $db->rollback();
}
```

---

## Decimal normalization & numeric validation (1.5.0)

German decimal input (`"19,90"`, `"1.234,56"`) is converted automatically – **but only when the target column
is known to be `DECIMAL`, `NUMERIC`, `FLOAT`, `DOUBLE` or `REAL`**. Every other column type and every column
whose type cannot be determined receives the string unchanged.

| Path | Normalized / validated? |
|---|---|
| `insert()`, `replace()`, `insertBulk()`, `update()`, `onDuplicate()` | yes, by column type |
| `where()`, `orWhere()` with `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN` (base table, aliases, JOIN aliases) | yes, by column type |
| `joinWhere()` | yes, by the joined table's column type |
| Subqueries (incl. nested) | yes (column types via the parent instance) |
| `rawQuery()`, `whereRaw()`, `func()`, `expr()`, `HAVING`, `LIKE` | **no** – use `$db->decimal()` |

### Rules (automatic path and `decimal()` with the default `DECIMAL_AUTO`)

| Input | Result | Rule |
|---|---|---|
| `19,90` | `19.90` | a single comma is the decimal separator |
| `19.90`, `1.234` | `19.90`, `1.234` | a single dot is the decimal point |
| `1.234,56` / `1,234.56` | `1234.56` | both present: the last one is the decimal separator, the other must be a valid thousands separator |
| `1.234.567` / `1,234,567` | `1234567` | repeated separator with exact groups of three = thousands |
| `-1.234,56`, `+5` | `-1234.56`, `5` | sign is kept / `+` dropped |
| `1 234,50`, `1 234 567` | `1234.50`, `1234567` | spaces (` `, U+00A0, U+202F) are thousands separators only: first group 1–3 digits, then exact groups of three, one space type per value |
| `12 34,5`, `1 2 3`, `1 234.567,8`, `1 234,5 6` | – | invalid: wrong grouping, spaces combined with `.`/`,` thousands, spaces in the fraction |
| `00123456` | `00123456` | digits only → unchanged |
| ` 19,90 ` | `19.90` | leading/trailing whitespace is trimmed |
| `1.4.0`, `1.23,4`, `abc` | – | invalid: `decimal()` throws; for a decimal column the write/compare throws |

The space rules apply identically to `DECIMAL_AUTO`, `DECIMAL_DE` and `DECIMAL_EN`
(`decimal('1 234,5', PDOdb::DECIMAL_DE)` → `"1234.5"`, `decimal('1 234.5', PDOdb::DECIMAL_EN)` → `"1234.5"`).
Invalid input is never silently corrected.

### Rounding: writes only

Rounding to the column scale (round half away from zero, exact on the string) happens **only when writing**
(`insert`, `replace`, `update`, `insertMulti`/`insertBulk`, `onDuplicate`).
Comparisons (`where`, `orWhere`, `joinWhere`, `IN`/`NOT IN`, `BETWEEN`/`NOT BETWEEN`, also inside nested subqueries)
only normalize the **format**; the value stays exact and MariaDB compares it exactly:

```php
// v_dec DECIMAL(10,2) contains 19.99 and 20.00
$db->insert('t', ['v_dec' => '19,999']);   // stored as 20.00
$db->where('v_dec', '19,999')->get('t');   // WHERE v_dec = '19.999' → no match (not 20.00)
$db->where('v_dec', '19,999', '<=')->get('t'); // 19.99 only
```

`HAVING` values are bound as given (no normalization, no rounding) – use `$db->decimal()` for locale input.

### Explicit formats

`AUTO` cannot know whether `1.234` is German "one thousand two hundred thirty-four" or "1.234".
If you know the format, say so:

```php
use decMuc\PDOdb\PDOdb;

$db->decimal('1.234');                       // "1.234"  (AUTO: single dot = decimal point)
$db->decimal('1.234', PDOdb::DECIMAL_DE);    // "1234"   (DE: dot = thousands, comma = decimal)
$db->decimal('1.234,56', PDOdb::DECIMAL_DE); // "1234.56"
$db->decimal('1,234', PDOdb::DECIMAL_EN);    // "1234"   (EN: comma = thousands, dot = decimal)
$db->decimal('1,234.56', PDOdb::DECIMAL_DE); // InvalidArgumentException
```

### Validation independent of the SQL mode

A non-strict MariaDB/MySQL silently stores `0` (or a truncated number) for invalid numeric strings.
PDOdb 1.5.0 rejects such values itself, before the query is sent:

| Column | Accepted | Rejected with `InvalidArgumentException` |
|---|---|---|
| INT types | `"42"`, `" -7 "`, `"00123"`, PHP `int` | `"19,90"`, `"1.234"`, `"abc"`, `"12abc"`, `""` (writes) |
| DECIMAL/FLOAT types | unambiguous decimals, numeric literals (`"1e2"`), PHP `int`/`float` | `"1.4.0"`, `"abc"`, `""` (writes) |

In WHERE comparisons an empty string is still accepted. Range checks (UNSIGNED, overflow) remain the database's job.

### IP addresses

```php
$db->insert('servers', ['ipAddress' => $db->ip('178.248.243.197')]); // validated, unchanged
$db->whereIP('ipAddress', '2001:db8::1')->get('servers');
$db->whereIP('ipAddress', ['10.0.0.1', '::1'], 'IN')->get('servers');
```

`ip()`, `whereIP()` and `orWhereIP()` accept IPv4 and IPv6 (incl. private, loopback and IPv4-mapped addresses,
no CIDR) and work with VARCHAR/CHAR as well as MariaDB `INET4`/`INET6` columns.

### Migration to 1.5.0

1. **`rawQuery()` no longer converts strings.** Wrap user-entered decimals passed to `rawQuery()` / `rawQueryOne()` /
   `rawQueryValue()` with `$db->decimal()`.
2. **`"1.234"` (single dot) is now 1.234, not 1234.** If your forms send German thousands without decimals,
   use `$db->decimal($value, PDOdb::DECIMAL_DE)`.
3. **Invalid numbers throw** (`InvalidArgumentException`) for integer and decimal columns – including `""` in writes.
   Convert optional empty fields to `null` (or an integer) before saving.
4. **Subqueries now use the table prefix.** Fully prefixed names keep working; nothing to change unless you relied
   on subqueries reaching unprefixed tables while a prefix is configured – use the `db.table` form for those.
5. After schema changes outside `rawQuery()` within the same request call `$db->clearColumnCache()`.
6. Workarounds for the old heuristic (e.g. padding values to the column scale) keep working but are no longer needed.

---

## Security heuristics for bound values (status 1.5.1)

`where()`, `orWhere()` and `having()` check bound **values** with a keyword blacklist (`_secureLooksSuspicious()`:
`'`, `"`, `\`, `;`, `--`, `/*`, ` or `, ` and `, `select `, `union ` …). The values are bound as parameters, so
they cannot inject SQL – the check only decides whether a value is accepted:

| Path | `PDOdb_HEURISTIC_WHERE_CHECK = true` (default) | `= false` |
|---|---|---|
| `where()` / `orWhere()`, string column | accepted (deferred check, column type is a string) | **rejected** |
| `where()` on INT/DECIMAL/ENUM column | rejected if the value does not fit the type (correct) | **rejected** |
| `whereLike()` / `where(…, 'LIKE')` | accepted | **rejected** |
| `joinWhere()` | accepted (not checked) | accepted (not checked) |
| `having()` | **always rejected** | **always rejected** |

So `where('name', "O'Neil")` works with the default setting, but `having('name', "O'Neil")` and every `where()` with
the constant set to `false` reject legitimate values. This is documented here and will be addressed in a later
release; 1.5.1 does not change it.

## Error Handling

PDOdb throws real exceptions – no more white screens, no more silent failures.

```php
try {
    $db->whereInt('id', 'not-a-number');
    $user = $db->getOne('users');
} catch (\InvalidArgumentException $e) {
    echo $e->getMessage();
    // → Invalid integer value for column 'id'.
}
```

---

## Roadmap

**v1.5.1** *(current)*
- `onDuplicate()` binds `NULL` correctly (was stored as `"Array"`), a first `NULL` parameter in subqueries is kept
- `rawQuery()` keeps the SQL byte for byte (line breaks, comments, literals); the prefix is added only to table references

**v1.5.0**
- Column-type aware decimal normalization (no more altered IP addresses or texts)
- `decimal()` with explicit formats (`DECIMAL_AUTO`, `DECIMAL_DE`, `DECIMAL_EN`), `ip()`, `whereIP()`, `orWhereIP()`, `clearColumnCache()`
- Numeric validation independent of the SQL mode, exact DECIMAL scaling without float conversion
- Subqueries honour the table prefix; nested subqueries fixed

**v1.4.0**
- `whereLike()` / `whereNotLike()` with wildcard modes (`both`, `left`, `right`, `none`)
- `whereSoundsLike()` using MySQL `SOUNDS LIKE`
- `whereGroup()` / `openWhereGroup()` / `closeWhereGroup()` for parenthesized conditions
- Named placeholders in `rawQuery()`
- Several bug fixes (JOIN prefix, subquery bind params, `copy()` with PDO)

**v2.0.0** *(planned)*
- Multi-driver support: **PostgreSQL**, **SQLite** (and later MSSQL)
- Same API, different dialects internally – your code stays the same
- Compatibility table per method in the docs (✅ MySQL ✅ PostgreSQL ⚠️ SQLite)

---

## Documentation

Full documentation with examples for every method:
👉 **https://DocsPDOdb.decmuc.dev**

---

## License

MIT – see [LICENSE](LICENSE) for details.

---

*Built with ❤️ by [L. Fischer (decMuc)](https://github.com/decMuc)*
