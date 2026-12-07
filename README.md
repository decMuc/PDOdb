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

## Connection options: TLS, timeouts, init commands (1.6.0)

All options are optional. A configuration without them behaves exactly as in 1.5.x.

| Option | Type | Meaning |
|---|---|---|
| `ssl_mode` | `'off'` \| `'required'` \| `'verify'` \| `null` | TLS requirement (see below). `null` = derived from the other `ssl_*` options |
| `ssl_ca` | path | CA certificate (PEM). Required for `verify` |
| `ssl_cert`, `ssl_key` | path | client certificate and private key (PEM), only together |
| `ssl_verify` | `bool` \| `null` | explicit server certificate verification; must match `ssl_mode` |
| `connect_timeout` | int (s) | time limit for the TCP connection (`PDO::ATTR_TIMEOUT`) |
| `read_timeout` | int (s) | time the client waits for data from the server (`mysqlnd.net_read_timeout`) |
| `init_commands` | string \| string[] | SQL executed in order after every (re)connect |

### TLS modes

| Mode | Encrypted | Server certificate + host name checked | Typical use |
|---|---|---|---|
| `off` | not required | – | local socket, trusted local network |
| `required` | **yes, enforced** | no | private network without own CA (protects against eavesdropping, **not** against an active man-in-the-middle) |
| `verify` | **yes, enforced** | **yes** (CN/SAN must match `host`) | any connection over a network you do not fully control |

With `required` and `verify` PDOdb checks `Ssl_cipher` right after connecting. If the connection is not encrypted it is
discarded and a `\PDOException` is thrown – there is **no silent fallback** to plaintext. Contradictory options
(`ssl_mode => 'off'` with `ssl_ca`, `verify` without `ssl_ca`, `ssl_cert` without `ssl_key`, unreadable files …) throw an
`\InvalidArgumentException` when the connection is configured, not on first use.

```php
// Local database via Unix socket – unchanged
$db = new PDOdb([
    'socket'   => '/run/mysqld/mysqld.sock',
    'username' => 'app',
    'password' => $secret,
    'db'       => 'shop',
]);

// Database on another server, TLS with certificate verification
$db = new PDOdb([
    'host'            => 'db1.internal.example',   // must match CN/SAN of the server certificate
    'port'            => 3306,
    'username'        => 'app',
    'password'        => $secret,
    'db'              => 'shop',
    'instance'        => 'shop_db1',
    'ssl_mode'        => 'verify',
    'ssl_ca'          => '/etc/ssl/mariadb/ca.pem',
    // optional client certificate (users created with REQUIRE X509):
    // 'ssl_cert'     => '/etc/ssl/mariadb/client.pem',
    // 'ssl_key'      => '/etc/ssl/mariadb/client.key',
    'connect_timeout' => 3,
    'read_timeout'    => 60,
    'init_commands'   => [
        "SET SESSION time_zone = '+00:00'",
        "SET SESSION max_statement_time = 30",      // MariaDB; MySQL: max_execution_time (ms, SELECT only)
        "SET SESSION innodb_lock_wait_timeout = 10",
    ],
]);

$db->getTlsStatus();
// → ['encrypted' => true, 'cipher' => 'TLS_AES_256_GCM_SHA384', 'version' => 'TLSv1.3', 'mode' => 'verify']
```

### Four different time limits – what PDOdb can and cannot do

| Limit | How | Notes |
|---|---|---|
| **Connection** (TCP) | `connect_timeout` → `PDO::ATTR_TIMEOUT` | Covers an unreachable host (packets dropped). Does **not** cover a server that accepts the TCP connection but never answers the MySQL handshake. |
| **Network read** | `read_timeout` → `mysqlnd.net_read_timeout` | Covers a silent server during the handshake. mysqlnd copies the value when the connection is created and applies it to **every** later read on that connection – a query that runs longer than `read_timeout` is aborted on the client side with "MySQL server has gone away" (the server may keep running it). PDOdb sets the ini value only while connecting and restores it afterwards. |
| **SQL execution time** | `init_commands`: `max_statement_time` (MariaDB, seconds, all statements) / `max_execution_time` (MySQL, milliseconds, SELECT only) | Enforced by the server. PDOdb sets nothing by default. |
| **Lock wait** | `init_commands`: `innodb_lock_wait_timeout` (seconds) | Enforced by the server. |

Driver notes (pdo_mysql with mysqlnd, the default in PHP ≥ 8.0):

- mysqlnd only requests TLS when a certificate option is present. For `required` without `ssl_ca` PDOdb passes the
  OpenSSL default CA directory and switches verification off; the cipher check guarantees encryption.
- With `ssl_ca` set, mysqlnd verifies the certificate **and** the host name by default. PDOdb sets
  `MYSQL_ATTR_SSL_VERIFY_SERVER_CERT` explicitly in both directions so behaviour never depends on driver defaults.
- `MYSQL_ATTR_SSL_VERIFY_SERVER_CERT` alone does **not** enable TLS – the connection would silently be plaintext.
  This is one reason for the `Ssl_cipher` check.
- TLS over a Unix socket is not supported by mysqlnd; `socket` together with `required`/`verify` is rejected.
- PHP ≥ 8.4: the new `Pdo\Mysql::ATTR_*` constants are used when available (the `PDO::MYSQL_ATTR_*` aliases are
  deprecated as of PHP 8.5).
- libmysqlclient builds of pdo_mysql are not tested; the cipher check still prevents plaintext connections.

### Several connections and servers

Instances are identified only by their `instance` name. The same database name on different servers, or the same
database with different credentials, simply needs different instance names:

```php
$a = new PDOdb([... 'host' => '10.0.0.11', 'db' => 'shop', 'instance' => 'shop_dc']);
$b = new PDOdb([... 'host' => '10.0.1.20', 'db' => 'shop', 'instance' => 'shop_office']);

PDOdb::getInstance('shop_office');   // → $b
PDOdb::hasInstance('shop_dc');       // → true
PDOdb::closeInstance('shop_dc');     // closes all connections and removes the instance from the registry
$b->reconnect();                     // new server connection; TLS check and init commands run again
```

`reconnect()` and `closeInstance()` are refused while a transaction is active. `disconnect()`, `reconnect()` and
`closeInstance()` release all connection-bound state (PDO handles, column type cache, transaction/lock flags), so the
server connection is really closed. Clones created with `connection()` hold their own handles and are not affected.
Registering a new instance under an existing name replaces the registry entry; the old object keeps its own configuration.

`read_timeout` is bound to the individual connection: instances with different values work side by side in one
process. If `mysqlnd.net_read_timeout` cannot be changed (e.g. locked with `php_admin_value`), connecting with
`read_timeout` fails with a `\PDOException` instead of silently running without the timeout.

**Are credentials ever sent unencrypted when TLS is required?** Not with mysqlnd (verified with a fake server that
offers no TLS): the driver aborts before sending the handshake response, so neither user name nor password hash leave
the client. The `Ssl_cipher` check after connecting is an additional safeguard – with other client libraries it can
only prevent the connection from being used, not undo a transfer that already happened.

### Credentials

Passwords never appear in PDOdb exception messages or in `var_dump()`/`print_r()` output (`__debugInfo()` masks
them). Connection errors are rethrown as a new `\PDOException` with the driver's message and code but without the
original exception chain, whose stack trace could contain the DSN and the password as arguments. The constructor,
`addConnection()` and the internal connection methods mark their parameters with `#[\SensitiveParameter]` (PHP ≥ 8.2).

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

**v1.6.0** *(current)*
- Connection options: TLS (`ssl_mode` off/required/verify, CA, client certificate) without silent plaintext fallback,
  `connect_timeout`, `read_timeout`, `init_commands`
- `reconnect()`, `hasInstance()`, `closeInstance()`, `getTlsStatus()`; credentials masked in debug output

**v1.5.1**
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
