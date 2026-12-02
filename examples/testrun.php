<?php

/**
 * PDOdb Test Script – HTML Edition mit Zeitmessung
 */

$scriptStart = microtime(true);

// ============================================================
// == KONFIGURATION – bitte anpassen ==
// ============================================================

define('DB_HOST',     'localhost');
define('DB_USER',     'pdo');
define('DB_PASS',     '******************');
define('DB_NAME',     'pdo');
define('DB_PORT',     3306);
define('DB_CHARSET',  'utf8mb4');
define('DB_PREFIX',   'tst_');

// ============================================================
// == AUTOLOAD (ohne Composer) ==
// ============================================================

require_once __DIR__ . '/decMuc/PDOdb/PDOdb.php';

use decMuc\PDOdb\PDOdb;

// ============================================================
// == TEST FRAMEWORK ==
// ============================================================

$passed  = 0;
$failed  = 0;
$results = [];

function section(string $name): void
{
    global $results;
    $results[] = ['type' => 'section', 'name' => $name];
}

function test(string $name, callable $fn): void
{
    global $passed, $failed, $results;

    $start = microtime(true);
    try {
        $result = $fn();
        $ms = round((microtime(true) - $start) * 1000, 2);

        if ($result === true || $result === null) {
            $passed++;
            $results[] = ['type' => 'test', 'status' => 'PASS', 'name' => $name, 'info' => '', 'ms' => $ms];
        } else {
            $failed++;
            $results[] = ['type' => 'test', 'status' => 'FAIL', 'name' => $name, 'info' => 'Returned: ' . var_export($result, true), 'ms' => $ms];
        }
    } catch (\Throwable $e) {
        $ms = round((microtime(true) - $start) * 1000, 2);
        $failed++;
        $results[] = ['type' => 'test', 'status' => 'ERROR', 'name' => $name, 'info' => $e->getMessage(), 'ms' => $ms];
    }
}

// ============================================================
// == DATENBANK + TABELLEN ANLEGEN ==
// ============================================================

$setupError = null;
try {
    $setupPdo = new \PDO(
        "mysql:host=" . DB_HOST . ";port=" . DB_PORT . ";charset=" . DB_CHARSET,
        DB_USER,
        DB_PASS,
        [\PDO::ATTR_ERRMODE => \PDO::ERRMODE_EXCEPTION]
    );

    $setupPdo->exec("CREATE DATABASE IF NOT EXISTS `" . DB_NAME . "` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci");
    $setupPdo->exec("USE `" . DB_NAME . "`");

    $setupPdo->exec("DROP TABLE IF EXISTS `" . DB_PREFIX . "types`");
    $setupPdo->exec("DROP TABLE IF EXISTS `" . DB_PREFIX . "order_items`");
    $setupPdo->exec("DROP TABLE IF EXISTS `" . DB_PREFIX . "orders`");
    $setupPdo->exec("DROP TABLE IF EXISTS `" . DB_PREFIX . "users`");

    $setupPdo->exec("
        CREATE TABLE `" . DB_PREFIX . "users` (
            `id`         INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            `name`       VARCHAR(100) NOT NULL,
            `email`      VARCHAR(150) NOT NULL UNIQUE,
            `role`       ENUM('admin','editor','viewer') NOT NULL DEFAULT 'viewer',
            `active`     TINYINT(1) NOT NULL DEFAULT 1,
            `score`      DECIMAL(8,2) DEFAULT NULL,
            `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    ");

    $setupPdo->exec("
        CREATE TABLE `" . DB_PREFIX . "orders` (
            `id`         INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            `user_id`    INT UNSIGNED NOT NULL,
            `status`     ENUM('pending','processing','shipped','cancelled') NOT NULL DEFAULT 'pending',
            `total`      DECIMAL(10,2) NOT NULL DEFAULT 0.00,
            `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    ");

    $setupPdo->exec("
        CREATE TABLE `" . DB_PREFIX . "order_items` (
            `id`         INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            `order_id`   INT UNSIGNED NOT NULL,
            `product`    VARCHAR(100) NOT NULL,
            `qty`        INT NOT NULL DEFAULT 1,
            `price`      DECIMAL(8,2) NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    ");

    $setupPdo->exec("
        INSERT INTO `" . DB_PREFIX . "users` (`name`, `email`, `role`, `active`, `score`) VALUES
        ('Alice Admin',   'alice@example.com',   'admin',  1, 98.50),
        ('Bob Editor',    'bob@example.com',     'editor', 1, 74.00),
        ('Charlie View',  'charlie@example.com', 'viewer', 1, 55.25),
        ('Dana Inactive', 'dana@example.com',    'viewer', 0, 10.00),
        ('Eve Editor',    'eve@example.com',     'editor', 1, 88.75)
    ");

    $setupPdo->exec("
        INSERT INTO `" . DB_PREFIX . "orders` (`user_id`, `status`, `total`) VALUES
        (1, 'shipped',    120.00),
        (1, 'pending',     45.50),
        (2, 'processing',  89.99),
        (3, 'cancelled',   15.00),
        (5, 'shipped',    210.00),
        (5, 'pending',     33.00)
    ");

    $setupPdo->exec("
        INSERT INTO `" . DB_PREFIX . "order_items` (`order_id`, `product`, `qty`, `price`) VALUES
        (1, 'Laptop Stand',   1,  49.99),
        (1, 'USB Hub',        2,  19.99),
        (1, 'Mouse Pad',      1,  29.99),
        (2, 'Keyboard',       1,  45.50),
        (3, 'Monitor',        1,  89.99),
        (4, 'HDMI Cable',     1,  15.00),
        (5, 'Webcam',         1,  79.99),
        (5, 'Ring Light',     2,  64.99),
        (6, 'Phone Stand',    1,  33.00)
    ");

    $setupPdo = null;

} catch (\Throwable $e) {
    $setupError = $e->getMessage();
}

// ============================================================
// == PDOdb INSTANZ + TESTS ==
// ============================================================

if (!$setupError) {
    $db = new PDOdb([
        'host'     => DB_HOST,
        'username' => DB_USER,
        'password' => DB_PASS,
        'db'       => DB_NAME,
        'port'     => DB_PORT,
        'charset'  => DB_CHARSET,
        'prefix'   => DB_PREFIX,
    ]);

    section('BASIC SELECT');

    test('get() alle User', function () use ($db) {
        $rows = $db->get('users');
        return is_array($rows) && count($rows) === 5;
    });

    test('getOne() einzelner User', function () use ($db) {
        $row = $db->where('email', 'alice@example.com')->getOne('users');
        return is_array($row) && $row['name'] === 'Alice Admin';
    });

    test('getValue() einzelner Wert', function () use ($db) {
        $name = $db->where('id', 1)->getValue('users', 'name');
        return $name === 'Alice Admin';
    });

    test('getValue() mehrere Werte', function () use ($db) {
        $names = $db->getValue('users', 'name', null);
        return is_array($names) && count($names) === 5;
    });

    test('get() mit LIMIT', function () use ($db) {
        $rows = $db->get('users', 3);
        return is_array($rows) && count($rows) === 3;
    });

    test('get() mit OFFSET + LIMIT', function () use ($db) {
        $rows = $db->get('users', [2, 2]);
        return is_array($rows) && count($rows) === 2;
    });

    section('WHERE CLAUSES');

    test('where() mit Operator', function () use ($db) {
        $rows = $db->where('score', 80, '>')->get('users');
        return is_array($rows) && count($rows) === 2;
    });

    test('whereIn()', function () use ($db) {
        $rows = $db->whereIn('role', ['admin', 'editor'])->get('users');
        return is_array($rows) && count($rows) === 3;
    });

    test('whereNotIn()', function () use ($db) {
        $rows = $db->whereNotIn('role', ['admin'])->get('users');
        return is_array($rows) && count($rows) === 4;
    });

    test('whereIsNull()', function () use ($db) {
        $rows = $db->whereIsNull('score')->get('users');
        return is_array($rows) && count($rows) === 0;
    });

    test('whereIsNotNull()', function () use ($db) {
        $rows = $db->whereIsNotNull('score')->get('users');
        return is_array($rows) && count($rows) === 5;
    });

    test('whereBool() aktive User', function () use ($db) {
        $rows = $db->whereBool('active', true)->get('users');
        return is_array($rows) && count($rows) === 4;
    });

    test('whereInt()', function () use ($db) {
        $row = $db->whereInt('id', 2)->getOne('users');
        return is_array($row) && $row['email'] === 'bob@example.com';
    });

    test('whereString()', function () use ($db) {
        $row = $db->whereString('email', 'eve@example.com')->getOne('users');
        return is_array($row) && $row['name'] === 'Eve Editor';
    });

    test('orWhere()', function () use ($db) {
        $rows = $db->where('role', 'admin')->orWhere('role', 'editor')->get('users');
        return is_array($rows) && count($rows) === 3;
    });

    test('whereDate()', function () use ($db) {
        $today = date('Y-m-d');
        $rows  = $db->whereDate('created_at', $today, '>=')->get('users');
        return is_array($rows) && count($rows) === 5;
    });

    section('ORDER / GROUP / LIMIT');

    test('orderBy() ASC', function () use ($db) {
        $rows = $db->orderBy('score', 'ASC')->get('users');
        return is_array($rows) && $rows[0]['name'] === 'Dana Inactive';
    });

    test('orderBy() DESC', function () use ($db) {
        $rows = $db->orderBy('score', 'DESC')->get('users');
        return is_array($rows) && $rows[0]['name'] === 'Alice Admin';
    });

    test('groupBy() + COUNT', function () use ($db) {
        $rows = $db->groupBy('role')->get('users', null, ['role', 'COUNT(*) AS cnt']);
        return is_array($rows) && count($rows) === 3;
    });

    section('INSERT / UPDATE / DELETE');

    test('insert() neuer User', function () use ($db) {
        $id = $db->insert('users', [
            'name'  => 'Test User',
            'email' => 'test@example.com',
            'role'  => 'viewer',
            'score' => 42.00,
        ]);
        return is_int($id) && $id > 0;
    });

    test('insert() lastInsertId korrekt', function () use ($db) {
        $id  = $db->insert('users', ['name' => 'Test User 2', 'email' => 'test2@example.com', 'role' => 'viewer']);
        $row = $db->whereInt('id', $id)->getOne('users');
        return $row['email'] === 'test2@example.com';
    });

    test('update()', function () use ($db) {
        return $db->whereString('email', 'test@example.com')->update('users', ['score' => 99.99]) === true;
    });

    test('update() – Wert korrekt gespeichert', function () use ($db) {
        $row = $db->whereString('email', 'test@example.com')->getOne('users');
        return (float)$row['score'] === 99.99;
    });

    test('inc() / dec()', function () use ($db) {
        $db->whereString('email', 'test@example.com')->update('users', ['score' => $db->inc(0.01)]);
        $row = $db->whereString('email', 'test@example.com')->getOne('users');
        return (float)$row['score'] === 100.00;
    });

    test('delete()', function () use ($db) {
        return $db->whereString('email', 'test2@example.com')->delete('users') === true;
    });

    test('delete() – wirklich weg', function () use ($db) {
        return $db->whereString('email', 'test2@example.com')->getOne('users') === false;
    });

    section('BULK INSERT');

    test('insertBulk()', function () use ($db) {
        $count = $db->insertBulk('order_items', [
            ['order_id' => 1, 'product' => 'Bulk Item A', 'qty' => 1, 'price' => 9.99],
            ['order_id' => 1, 'product' => 'Bulk Item B', 'qty' => 2, 'price' => 4.99],
            ['order_id' => 1, 'product' => 'Bulk Item C', 'qty' => 3, 'price' => 2.99],
        ]);
        return $count === 3;
    });

    test('insertMulti()', function () use ($db) {
        $ids = $db->insertMulti('order_items', [
            ['order_id' => 2, 'product' => 'Multi Item A', 'qty' => 1, 'price' => 19.99],
            ['order_id' => 2, 'product' => 'Multi Item B', 'qty' => 1, 'price' => 29.99],
        ]);
        return is_array($ids) && count($ids) === 2;
    });

    section('JOINS');

    test('join() LEFT – User mit Orders', function () use ($db) {
        $rows = $db
            ->join('orders o', 'o.user_id = u.id', 'LEFT')
            ->whereInt('u.id', 1)
            ->get('users u', null, ['u.name', 'o.status', 'o.total']);
        return is_array($rows) && count($rows) === 2;
    });

    test('join() INNER – nur User mit Orders', function () use ($db) {
        $rows = $db
            ->join('orders o', 'o.user_id = u.id', 'INNER')
            ->get('users u', null, ['u.id', 'u.name', 'o.total']);
        return is_array($rows) && count($rows) >= 4;
    });

    test('join() mit joinWhere()', function () use ($db) {
        $rows = $db
            ->join('orders o', 'o.user_id = u.id', 'LEFT')
            ->joinWhere('orders o', 'o.status', 'shipped')
            ->whereInt('u.id', 1)
            ->get('users u', null, ['u.name', 'o.status']);
        return is_array($rows);
    });

    section('SUBQUERY');

    test('subQuery() in WHERE', function () use ($db) {
        $sub = $db->subQuery();
        $sub->where('status', 'shipped')->get('tst_orders', null, 'user_id');
        $rows = $db->where('id', $sub, 'IN')->get('users');
        return is_array($rows) && count($rows) >= 1;
    });

    test('subQuery() in INSERT', function () use ($db) {
        $sub = $db->subQuery();
        $sub->where('email', 'alice@example.com')->get('tst_users', 1, 'id');
        $id = $db->insert('orders', [
            'user_id' => $sub,
            'status'  => 'pending',
            'total'   => 55.00,
        ]);
        return is_int($id) && $id > 0;
    });

    section('RAW QUERIES');

    test('rawQuery() SELECT', function () use ($db) {
        $rows = $db->rawQuery("SELECT * FROM tst_users WHERE active = ?", [1]);
        return is_array($rows) && count($rows) >= 4;
    });

    test('rawQuery() INSERT', function () use ($db) {
        $id = $db->rawQuery("INSERT INTO tst_users (name, email, role) VALUES (?, ?, ?)", ['Raw User', 'raw@example.com', 'viewer']);
        return is_int($id) || is_string($id);
    });

    test('rawQueryOne()', function () use ($db) {
        $row = $db->rawQueryOne("SELECT * FROM tst_users WHERE email = ?", ['alice@example.com']);
        return is_array($row) && $row['name'] === 'Alice Admin';
    });

    test('rawQueryValue()', function () use ($db) {
        $name = $db->rawQueryValue("SELECT name FROM tst_users WHERE email = ? LIMIT 1", ['alice@example.com']);
        return $name === 'Alice Admin';
    });

    section('PAGINATION');

    test('paginate() Seite 1', function () use ($db) {
        $db->setPageLimit(2);
        $rows = $db->paginate('users', 1);
        return is_array($rows) && count($rows) === 2;
    });

    test('paginate() totalCount', function () use ($db) {
        $db->setPageLimit(2);
        $db->paginate('users', 1);
        return $db->getTotalCount() >= 5;
    });

    test('paginate() totalPages', function () use ($db) {
        $db->setPageLimit(2);
        $db->paginate('users', 1);
        return $db->getTotalPages() >= 3;
    });

    section('TRANSACTIONS');

    test('Transaction commit', function () use ($db) {
        $db->startTransaction();
        $db->insert('orders', ['user_id' => 1, 'status' => 'pending', 'total' => 1.00]);
        $db->commit();
        $rows = $db->where('total', 1.00)->get('orders');
        return is_array($rows) && count($rows) >= 1;
    });

    test('Transaction rollback', function () use ($db) {
        $before = count($db->get('orders'));
        $db->startTransaction();
        $db->insert('orders', ['user_id' => 1, 'status' => 'pending', 'total' => 999.99]);
        $db->rollback();
        $after = count($db->get('orders'));
        return $after === $before;
    });

    section('OUTPUT MODES');

    test('jsonBuilder()', function () use ($db) {
        $json    = $db->jsonBuilder()->where('id', 1)->get('users');
        $decoded = json_decode($json, true);
        return is_array($decoded) && count($decoded) === 1;
    });

    test('objectBuilder()', function () use ($db) {
        $rows = $db->objectBuilder()->where('id', 1)->get('users');
        return is_array($rows) && $rows[0] instanceof \stdClass;
    });

    test('map() / setReturnKey()', function () use ($db) {
        $rows = $db->map('id')->get('users');
        return is_array($rows) && array_key_exists(1, $rows);
    });

    section('SPECIAL HELPERS');

    test('has() – existiert', function () use ($db) {
        return $db->where('email', 'alice@example.com')->has('users') === true;
    });

    test('has() – existiert nicht', function () use ($db) {
        return $db->where('email', 'nobody@example.com')->has('users') === false;
    });

    test('tableExists() – existiert', function () use ($db) {
        return $db->tableExists('users') === true;
    });

    test('tableExists() – existiert nicht', function () use ($db) {
        return $db->tableExists('nonexistent_table') === false;
    });

    test('getEnumValues()', function () use ($db) {
        $vals = $db->getEnumValues('users', 'role');
        return in_array('admin', $vals) && in_array('editor', $vals) && in_array('viewer', $vals);
    });

    test('onDuplicate()', function () use ($db) {
        $db->insert('users', ['name' => 'Dup User', 'email' => 'dup@example.com', 'role' => 'viewer', 'score' => 10.00]);
        $db->onDuplicate(['score'])->insert('users', ['name' => 'Dup User', 'email' => 'dup@example.com', 'role' => 'viewer', 'score' => 50.00]);
        $row = $db->whereString('email', 'dup@example.com')->getOne('users');
        return (float)$row['score'] === 50.00;
    });

    section('COPY / CLONE');

    test('copy() – unabhängige Kopie', function () use ($db) {
        $db->where('active', 1);
        $copy = $db->copy();
        $copy->where('role', 'admin');

        $orig   = $db->get('users');
        $copied = $copy->get('users');

        // Copy hat extra role-Filter → muss weniger Ergebnisse haben
        return is_array($orig)
            && is_array($copied)
            && count($copied) < count($orig)
            && count($copied) === 1; // nur Alice ist admin
    });

    section('Placeholders');

    test('rawQuery() named Placeholders', function () use ($db) {
        $row = $db->rawQueryOne(
            "SELECT * FROM tst_users WHERE role = :role AND active = :active",
            ['role' => 'admin', 'active' => 1]
        );
        return is_array($row) && $row['name'] === 'Alice Admin';
    });

    test('rawQuery() named Placeholders mit Doppelpunkt', function () use ($db) {
        $row = $db->rawQueryOne(
            "SELECT * FROM tst_users WHERE role = :role AND active = :active",
            [':role' => 'admin', ':active' => 1]
        );
        return is_array($row) && $row['name'] === 'Alice Admin';
    });

    section('LIKE & SOUNDS LIKE');

    test('whereLike() both', function () use ($db) {
        $rows = $db->whereLike('name', 'ditor')->get('users');
        return is_array($rows) && count($rows) === 2; // Bob Editor, Eve Editor
    });

    test('whereLike() left', function () use ($db) {
        $rows = $db->whereLike('name', 'Editor', 'left')->get('users');
        return is_array($rows) && count($rows) === 2; // Bob Editor, Eve Editor
    });

    test('whereLike() right', function () use ($db) {
        $rows = $db->whereLike('name', 'Alice', 'right')->get('users');
        return is_array($rows) && count($rows) === 1; // Alice Admin
    });

    test('whereLike() none', function () use ($db) {
        $rows = $db->whereLike('name', '%ditor', 'none')->get('users');
        return is_array($rows) && count($rows) === 2; // Bob Editor, Eve Editor
    });

    test('whereNotLike()', function () use ($db) {
        $all  = count($db->get('users'));
        $like = count($db->whereLike('name', 'Editor')->get('users'));
        $rows = $db->whereNotLike('name', 'Editor')->get('users');
        return is_array($rows) && count($rows) === $all - $like;
    });

    test('orWhereLike()', function () use ($db) {
        $rows = $db->whereLike('name', 'Alice', 'right')
            ->orWhereLike('name', 'Eve', 'right')
            ->get('users');
        return is_array($rows) && count($rows) === 2;
    });

    test('whereSoundsLike()', function () use ($db) {
        $rows = $db->whereSoundsLike('name', 'Alice Admin')->get('users');
        return is_array($rows) && count($rows) >= 1;
    });

    test('orWhereSoundsLike()', function () use ($db) {
        $rows = $db->whereSoundsLike('name', 'Alice Admin')
            ->orWhereSoundsLike('name', 'Bob Editor')
            ->get('users');
        return is_array($rows) && count($rows) >= 2;
    });

    section('WHERE GROUPS');

    test('openWhereGroup() / closeWhereGroup() – AND', function () use ($db) {
        $rows = $db->whereInt('active', 1)
            ->openWhereGroup('AND')
            ->whereString('role', 'admin')
            ->orWhereString('role', 'editor')
            ->closeWhereGroup()
            ->get('users');
        // active=1 AND (role='admin' OR role='editor') → Alice, Bob, Eve
        return is_array($rows) && count($rows) === 3;
    });

    test('openWhereGroup() – beginnend mit Gruppe', function () use ($db) {
        $rows = $db->openWhereGroup('AND')
            ->whereString('role', 'admin')
            ->orWhereString('role', 'editor')
            ->closeWhereGroup()
            ->whereInt('active', 1)
            ->get('users');
        // (role='admin' OR role='editor') AND active=1 → Alice, Bob, Eve
        return is_array($rows) && count($rows) === 3;
    });

    test('whereGroup() – Callback', function () use ($db) {
        $rows = $db->whereInt('active', 1)
            ->whereGroup(function($q) {
                $q->whereString('role', 'admin')
                    ->orWhereString('role', 'editor');
            }, 'AND')
            ->get('users');
        return is_array($rows) && count($rows) === 3;
    });

    test('whereGroup() – nested', function () use ($db) {
        $rows = $db->whereInt('active', 1)
            ->whereGroup(function($q) {
                $q->whereString('role', 'editor')
                    ->whereGroup(function($q) {
                        $q->whereString('name', 'Bob Editor')
                            ->orWhereString('name', 'Eve Editor');
                    }, 'AND');
            }, 'AND')
            ->get('users');
        // active=1 AND (role='editor' AND (name='Bob Editor' OR name='Eve Editor'))
        return is_array($rows) && count($rows) === 2;
    });

    test('whereGroup() – OR Gruppe', function () use ($db) {
        $withoutGroup = count($db->whereString('role', 'viewer')->get('users'));

        $withGroup = count(
            $db->whereString('role', 'viewer')
                ->whereGroup(function($q) {
                    $q->whereString('name', 'Alice Admin')
                        ->orWhereString('name', 'Bob Editor');
                }, 'OR')
                ->get('users')
        );

        return $withGroup > $withoutGroup;
    });

    // ============================================================
    // == 1.5.0: DATENTYPABHÄNGIGE NORMALISIERUNG & IP ==
    // ============================================================
    // Jeder Wert wird nicht nur als SQL geprüft, sondern tatsächlich in MariaDB
    // gespeichert und wieder ausgelesen.

    $rawPdo = new \PDO(
        "mysql:host=" . DB_HOST . ";port=" . DB_PORT . ";dbname=" . DB_NAME . ";charset=" . DB_CHARSET,
        DB_USER,
        DB_PASS,
        [\PDO::ATTR_ERRMODE => \PDO::ERRMODE_EXCEPTION]
    );
    $T = DB_PREFIX . 'types';
    $rawPdo->exec("DROP TABLE IF EXISTS `{$T}`");
    $rawPdo->exec("
        CREATE TABLE `{$T}` (
            `id`         INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            `k`          VARCHAR(40) NULL UNIQUE,
            `v_char`     CHAR(40) NULL,
            `v_varchar`  VARCHAR(255) NULL,
            `v_text`     MEDIUMTEXT NULL,
            `v_json`     JSON NULL,
            `v_varbin`   VARBINARY(255) NULL,
            `v_blob`     BLOB NULL,
            `v_enum`     ENUM('1.234','19,90','a') NULL,
            `v_set`      SET('1.234','x') NULL,
            `v_date`     DATE NULL,
            `v_dec`      DECIMAL(10,2) NULL,
            `v_dec_hp`   DECIMAL(30,10) NULL,
            `v_num`      NUMERIC(12,3) NULL,
            `v_float`    FLOAT NULL,
            `v_double`   DOUBLE NULL,
            `v_int`      INT NULL,
            `v_bigint`   BIGINT NULL,
            `v_bool`     TINYINT(1) NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    ");
    $hasInet = true;
    try {
        $rawPdo->exec("ALTER TABLE `{$T}` ADD `v_inet4` INET4 NULL, ADD `v_inet6` INET6 NULL");
    } catch (\Throwable) {
        $hasInet = false; // MariaDB < 10.10 bzw. MySQL
    }
    $db->clearColumnCache();
    $db->rawQuery("SET SESSION sql_mode = 'STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'");

    $STRINGS = [
        '178.248.243.197', '192.168.100.200', '127.0.0.1', '2001:db8::1', '::1', '::ffff:192.168.1.1',
        '256.168.1.1', '1.4.0', '00123456', '123.456.789', '19,90', '1.234,56', '-1.234,56', '1.234', '19.90', '',
    ];
    $STRING_COLS = ['v_char', 'v_varchar', 'v_text', 'v_varbin', 'v_blob'];
    $readBack = static function (string $k, string $col) use ($rawPdo, $T) {
        $st = $rawPdo->prepare("SELECT `{$col}` FROM `{$T}` WHERE k = ?");
        $st->execute([$k]);
        return $st->fetchColumn();
    };

    section('1.5.0 – decimal()');

    test('decimal(): deutsche und englische Schreibweise', function () use ($db) {
        $cases = [
            '19,90' => '19.90', '1.234,56' => '1234.56', '-1.234,56' => '-1234.56', '19.90' => '19.90',
            '1.234' => '1.234', '1,234.56' => '1234.56', '1.234.567' => '1234567', '123.456.789' => '123456789',
            '1,234,567' => '1234567', '00123456' => '00123456', '+5' => '5', ' 1 234,50 ' => '1234.50',
            "1\u{00A0}234,50" => '1234.50', '-0,5' => '-0.5', '1.234.567,89' => '1234567.89',
        ];
        foreach ($cases as $in => $exp) {
            $got = $db->decimal((string)$in);
            if ($got !== $exp) return "decimal('$in') = " . var_export($got, true) . ", erwartet $exp";
        }
        return $db->decimal(19.9) === '19.9' && $db->decimal(5) === '5' && $db->decimal(null) === null
            && $db->decimal(0.1) === '0.1' && $db->decimal(1.0E-5) === '0.00001';
    });

    test('decimal(): mehrdeutige/ungültige Werte → Exception', function () use ($db) {
        foreach (['1.4.0', '256.168.1.1', '1.23,4', '1,2.3', '', 'abc', '1e5', '--1', '1,', ',5', '12.3456.789', '1.234,567.8'] as $in) {
            try {
                $db->decimal($in);
                return "keine Exception für '$in'";
            } catch (\InvalidArgumentException) {
            }
        }
        return true;
    });

    section('1.5.0 – ip(), whereIP()');

    test('ip(): gültige Adressen unverändert', function () use ($db) {
        foreach (['178.248.243.197', '192.168.100.200', '127.0.0.1', '2001:db8::1', '::1', '::ffff:192.168.1.1', '10.0.0.1', 'fe80::1'] as $ip) {
            if ($db->ip($ip) !== $ip) return "ip('$ip') verändert";
        }
        return true;
    });

    test('ip(): ungültige Adressen → Exception', function () use ($db) {
        foreach (['256.168.1.1', '1.4.0', '192.168.1.0/24', '', ' 127.0.0.1', '1.2.3', 'localhost', '::gg'] as $ip) {
            try {
                $db->ip($ip);
                return "keine Exception für '$ip'";
            } catch (\InvalidArgumentException) {
            }
        }
        return true;
    });

    section('1.5.0 – Strings bleiben unverändert (insert/update/insertBulk/onDuplicate/rawQuery)');

    test('insert(): Stringspalten speichern jeden Wert unverändert', function () use ($db, $STRINGS, $STRING_COLS, $readBack) {
        foreach ($STRINGS as $i => $v) {
            $row = ['k' => "ins$i"];
            foreach ($STRING_COLS as $c) $row[$c] = $v;
            $row['v_json'] = json_encode($v);
            $db->insert('types', $row);
            foreach ($STRING_COLS as $c) {
                $got = rtrim((string)$readBack("ins$i", $c), ' ');
                if ($c !== 'v_char' && $got !== $v) return "$c: '$v' → '$got'";
                if ($c === 'v_char' && $got !== rtrim($v, ' ')) return "$c: '$v' → '$got'";
            }
            if (json_decode((string)$readBack("ins$i", 'v_json'), true) !== $v) return "v_json: $v";
        }
        return true;
    });

    test('update(): Stringspalten unverändert (auch per WHERE gefunden)', function () use ($db, $STRINGS, $readBack) {
        foreach ($STRINGS as $i => $v) {
            $db->where('k', "ins$i")->update('types', ['v_varchar' => $v, 'v_text' => $v]);
            if ($readBack("ins$i", 'v_varchar') !== $v || $readBack("ins$i", 'v_text') !== $v) return "update '$v'";
            if ($v !== '') {
                $row = $db->where('v_varchar', $v)->getOne('types', 'k');
                if (($row['k'] ?? null) !== "ins$i") return "where('v_varchar', '$v') findet die Zeile nicht";
            }
        }
        return true;
    });

    test('insertBulk(): Strings unverändert, Dezimal normalisiert', function () use ($db, $STRINGS, $readBack) {
        $rows = [];
        foreach ($STRINGS as $i => $v) {
            $rows[] = ['k' => "bulk$i", 'v_varchar' => $v, 'v_dec' => '1.234,56'];
        }
        $db->insertBulk('types', $rows);
        foreach ($STRINGS as $i => $v) {
            if ($readBack("bulk$i", 'v_varchar') !== $v) return "bulk varchar '$v'";
            if ($readBack("bulk$i", 'v_dec') !== '1234.56') return "bulk v_dec " . $readBack("bulk$i", 'v_dec');
        }
        return true;
    });

    test('insertBulk(): höchstens eine Spaltentyp-Abfrage je Tabelle', function () use ($db, $rawPdo) {
        $db->clearColumnCache();
        $before = (int)$db->rawQuery("SHOW SESSION STATUS LIKE 'Com_show_fields'")[0]['Value'];
        $rows = [];
        for ($i = 0; $i < 200; $i++) $rows[] = ['k' => "perf$i", 'v_dec' => '19,90', 'v_varchar' => '1.234'];
        $db->insertBulk('types', $rows);
        $after = (int)$db->rawQuery("SHOW SESSION STATUS LIKE 'Com_show_fields'")[0]['Value'];
        $db->rawQuery("DELETE FROM `" . DB_PREFIX . "types` WHERE k LIKE 'perf%'");
        return ($after - $before) <= 1 ?: "DESCRIBE-Aufrufe: " . ($after - $before);
    });

    test('Column types: at most one DESCRIBE per table and instance', function () use ($db) {
        $count = fn() => (int)$db->rawQuery("SHOW SESSION STATUS LIKE 'Com_show_fields'")[0]['Value'];
        $db->clearColumnCache();
        $b0 = $count();
        $db->where('v_varchar', '2001:db8::1')->where('v_int', '00123456')->where('k', 'canon')->get('types');
        $db->insert('types', ['k' => 'canon', 'v_varchar' => 'example.com', 'v_int' => 5]);
        $db->where('v_varchar', '178.248.243.197')->where('v_dec', '19.90')->get('types');
        $db->where('k', 'canon')->update('types', ['v_dec' => '1.234,56', 'v_varchar' => '1.234']);
        $db->where('v_dec', ['1,00', '2,00'], 'BETWEEN')->get('types');
        $b1 = $count();
        return ($b1 - $b0) === 1 ?: 'DESCRIBE calls: ' . ($b1 - $b0);
    });

    test('onDuplicate(): Strings unverändert, Dezimal normalisiert', function () use ($db, $readBack) {
        $db->onDuplicate(['v_varchar', 'v_dec', 'v_text' => '192.168.100.200', 'v_num' => '1.234,5'])
           ->insert('types', ['k' => 'dup', 'v_varchar' => '1.234', 'v_dec' => '19,90']);
        $db->onDuplicate(['v_varchar', 'v_dec', 'v_text' => '192.168.100.200', 'v_num' => '1.234,5'])
           ->insert('types', ['k' => 'dup', 'v_varchar' => '178.248.243.197', 'v_dec' => '1.234,56']);
        return $readBack('dup', 'v_varchar') === '178.248.243.197'
            && $readBack('dup', 'v_dec') === '1234.56'
            && $readBack('dup', 'v_text') === '192.168.100.200'
            && $readBack('dup', 'v_num') === '1234.500'
            ?: 'varchar=' . $readBack('dup', 'v_varchar') . ' dec=' . $readBack('dup', 'v_dec') . ' text=' . $readBack('dup', 'v_text') . ' num=' . $readBack('dup', 'v_num');
    });

    test('rawQuery(): gebundene Strings unverändert', function () use ($db, $STRINGS, $readBack) {
        foreach ($STRINGS as $i => $v) {
            $db->rawQuery("INSERT INTO `" . DB_PREFIX . "types` (k, v_varchar, v_text) VALUES (?, ?, ?)", ["raw$i", $v, $v]);
            $db->rawQuery("UPDATE `" . DB_PREFIX . "types` SET v_char = :v WHERE k = :k", ['v' => $v, 'k' => "raw$i"]);
        }
        foreach ($STRINGS as $i => $v) {
            if ($readBack("raw$i", 'v_varchar') !== $v || $readBack("raw$i", 'v_text') !== $v || $readBack("raw$i", 'v_char') !== $v) return "raw '$v' → " . $readBack("raw$i", 'v_varchar');
        }
        return true;
    });

    test('rawQuery(): kein Komfort – "19,90" in DECIMAL scheitert, decimal() funktioniert', function () use ($db, $readBack) {
        try {
            $db->rawQuery("UPDATE `" . DB_PREFIX . "types` SET v_dec = ? WHERE k = 'raw0'", ['19,90']);
            return 'keine Exception (Wert: ' . $readBack('raw0', 'v_dec') . ')';
        } catch (\PDOException) {
        }
        $db->rawQuery("UPDATE `" . DB_PREFIX . "types` SET v_dec = ? WHERE k = 'raw0'", [$db->decimal('19,90')]);
        return $readBack('raw0', 'v_dec') === '19.90';
    });

    test('ENUM/SET/DATE/Binär: unverändert', function () use ($db, $readBack) {
        $bin = "\x00\xff1.234,56\x00" . random_bytes(16);
        $db->insert('types', ['k' => 'misc', 'v_enum' => '1.234', 'v_set' => '1.234,x', 'v_date' => '2026-12-02', 'v_varbin' => $bin, 'v_blob' => $bin]);
        $db->where('k', 'misc')->update('types', ['v_enum' => '19,90']);
        return $readBack('misc', 'v_enum') === '19,90' && $readBack('misc', 'v_set') === '1.234,x'
            && $readBack('misc', 'v_date') === '2026-12-02' && $readBack('misc', 'v_varbin') === $bin && $readBack('misc', 'v_blob') === $bin;
    });

    test('NULL, leere Strings, Boolean', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'nul', 'v_varchar' => null, 'v_dec' => null, 'v_text' => '', 'v_bool' => true]);
        $ok1 = $readBack('nul', 'v_varchar') === null && $readBack('nul', 'v_dec') === null && $readBack('nul', 'v_text') === ''
            && (string)$readBack('nul', 'v_bool') === '1';
        $db->where('k', 'nul')->update('types', ['v_bool' => false, 'v_varchar' => '']);
        $ok2 = (string)$readBack('nul', 'v_bool') === '0' && $readBack('nul', 'v_varchar') === '';
        $f = $db->whereBool('v_bool', false)->where('k', 'nul')->getOne('types', 'k');
        return $ok1 && $ok2 && ($f['k'] ?? '') === 'nul';
    });

    section('1.5.0 – Dezimal- und Ganzzahlspalten');

    test('DECIMAL/NUMERIC/FLOAT/DOUBLE: deutsche Schreibweise per insert()', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'dec1', 'v_dec' => '19,90', 'v_num' => '-1.234,56', 'v_float' => '19,5', 'v_double' => '1.234,5678']);
        return $readBack('dec1', 'v_dec') === '19.90' && $readBack('dec1', 'v_num') === '-1234.560'
            && (float)$readBack('dec1', 'v_float') === 19.5 && (float)$readBack('dec1', 'v_double') === 1234.5678
            ?: 'dec=' . $readBack('dec1', 'v_dec') . ' num=' . $readBack('dec1', 'v_num');
    });

    test('DECIMAL: "1.234" ist 1,234 (Dezimalpunkt), "19.90" bleibt', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'dec2', 'v_dec' => '1.234', 'v_num' => '1.234', 'v_dec_hp' => '19.90']);
        return $readBack('dec2', 'v_dec') === '1.23' && $readBack('dec2', 'v_num') === '1.234' && $readBack('dec2', 'v_dec_hp') === '19.9000000000'
            ?: 'dec=' . $readBack('dec2', 'v_dec') . ' num=' . $readBack('dec2', 'v_num');
    });

    test('DECIMAL(30,10): hohe Genauigkeit ohne Float-Verlust', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'hp', 'v_dec_hp' => '12.345.678.901.234.567.890,1234567891']);
        $ok1 = $readBack('hp', 'v_dec_hp') === '12345678901234567890.1234567891';
        $db->where('k', 'hp')->update('types', ['v_dec_hp' => '-98765432109876543210,98765432105']);
        $ok2 = $readBack('hp', 'v_dec_hp') === '-98765432109876543210.9876543211';
        return ($ok1 && $ok2) ?: 'Wert: ' . $readBack('hp', 'v_dec_hp');
    });

    test('DECIMAL: update() + where() mit deutscher Schreibweise', function () use ($db, $readBack) {
        $db->where('k', 'dec1')->update('types', ['v_dec' => '1.234,56']);
        $a = $db->where('v_dec', '1.234,56')->where('k', 'dec1')->getOne('types', 'k');
        $b = $db->where('v_dec', ['1.234,56', '0,01'], 'IN')->where('k', 'dec1')->getOne('types', 'k');
        $c = $db->where('v_dec', ['1.000,00', '2.000,00'], 'BETWEEN')->where('k', 'dec1')->getOne('types', 'k');
        $d = $db->where('t.v_dec', '1.234,56')->where('t.k', 'dec1')->getOne('types t', 'k');
        return $readBack('dec1', 'v_dec') === '1234.56' && ($a['k'] ?? '') === 'dec1' && ($b['k'] ?? '') === 'dec1'
            && ($c['k'] ?? '') === 'dec1' && ($d['k'] ?? '') === 'dec1';
    });

    test('Gleicher Wert, unterschiedliche Spaltentypen', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'same', 'v_varchar' => '1.234,56', 'v_text' => '1.234,56', 'v_dec' => '1.234,56', 'v_double' => '1.234,56', 'v_json' => json_encode('1.234,56')]);
        return $readBack('same', 'v_varchar') === '1.234,56' && $readBack('same', 'v_text') === '1.234,56'
            && $readBack('same', 'v_dec') === '1234.56' && (float)$readBack('same', 'v_double') === 1234.56
            && json_decode((string)$readBack('same', 'v_json')) === '1.234,56';
    });

    test('INT: gültige Ganzzahlen, "00123456" und PHP-int', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'int1', 'v_int' => '00123456', 'v_bigint' => '-9223372036854775808']);
        $db->where('k', 'int1')->update('types', ['v_int' => 42]);
        return (string)$readBack('int1', 'v_int') === '42' && (string)$readBack('int1', 'v_bigint') === '-9223372036854775808';
    });

    test('INT: "19,90" / "1.234" werden nicht still abgeschnitten (Strict-Mode → Fehler)', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'int2', 'v_int' => 7]);
        foreach (['19,90', '1.234', '1.234,56'] as $v) {
            try {
                $db->where('k', 'int2')->update('types', ['v_int' => $v]);
                return "keine Exception für '$v' (Wert: " . $readBack('int2', 'v_int') . ')';
            } catch (\InvalidArgumentException) {
            }
            try {
                $db->where('v_int', $v)->get('types');
                return "WHERE: keine Exception für '$v'";
            } catch (\InvalidArgumentException) {
            }
        }
        $rows = $db->where('v_int', '7')->where('k', 'int2')->get('types', null, 'k');
        return (string)$readBack('int2', 'v_int') === '7' && count($rows) === 1;
    });

    test('DECIMAL: ungültiger Wert wird nicht zu 0.00 verfälscht', function () use ($db, $readBack) {
        try {
            $db->insert('types', ['k' => 'bad', 'v_dec' => '1.4.0']);
            return 'keine Exception, Wert: ' . var_export($readBack('bad', 'v_dec'), true);
        } catch (\InvalidArgumentException) {
            return $readBack('bad', 'v_dec') === false;
        }
    });

    test('decimal(): explicit formats DE / EN', function () use ($db) {
        $D = \decMuc\PDOdb\PDOdb::class;
        $ok = [
            ['1.234', $D::DECIMAL_DE, '1234'], ['1.234,56', $D::DECIMAL_DE, '1234.56'], ['19,90', $D::DECIMAL_DE, '19.90'],
            ['1.234.567', $D::DECIMAL_DE, '1234567'], ['-0,5', $D::DECIMAL_DE, '-0.5'], ['1234', $D::DECIMAL_DE, '1234'],
            ['1,234', $D::DECIMAL_EN, '1234'], ['1,234.56', $D::DECIMAL_EN, '1234.56'], ['19.90', $D::DECIMAL_EN, '19.90'],
            ['1.234', $D::DECIMAL_AUTO, '1.234'], ['1.234', 'auto', '1.234'],
        ];
        foreach ($ok as [$in, $f, $exp]) {
            $got = $db->decimal($in, $f);
            if ($got !== $exp) return "decimal('$in', '$f') = " . var_export($got, true) . ", erwartet $exp";
        }
        foreach ([['1,234.56', $D::DECIMAL_DE], ['1.23', $D::DECIMAL_DE], ['1.234,56', $D::DECIMAL_EN], ['1,23', $D::DECIMAL_EN], ['19,9,0', $D::DECIMAL_DE], ['1', 'xx']] as [$in, $f]) {
            try {
                $db->decimal($in, $f);
                return "keine Exception für '$in' ($f)";
            } catch (\InvalidArgumentException) {
            }
        }
        return true;
    });

    section('1.5.0 – Validation independent of SQL mode (non-strict)');

    test('Non-strict mode: invalid numbers are rejected by PDOdb, nothing is stored', function () use ($db, $readBack) {
        $db->rawQuery("SET SESSION sql_mode = ''");
        try {
            $cases = [
                ['v_int', 'abc'], ['v_int', '12abc'], ['v_int', ''], ['v_int', '19,90'], ['v_int', '1.234'],
                ['v_bigint', '1e3x'], ['v_dec', 'abc'], ['v_dec', ''], ['v_dec', '1.4.0'], ['v_dec', '12,3,4'],
                ['v_double', 'x1'], ['v_num', '1.23,4'],
            ];
            foreach ($cases as $n => [$col, $v]) {
                foreach (['insert', 'update', 'bulk'] as $path) {
                    try {
                        if ($path === 'insert') $db->insert('types', ['k' => "ns$n", $col => $v]);
                        if ($path === 'update') $db->where('k', 'int2')->update('types', [$col => $v]);
                        if ($path === 'bulk')   $db->insertBulk('types', [['k' => "nsb$n", $col => $v]]);
                        return "$path: keine Exception für $col = '$v'";
                    } catch (\InvalidArgumentException) {
                    }
                }
                if ($readBack("ns$n", $col) !== false || $readBack("nsb$n", $col) !== false) return "gespeichert: $col '$v'";
            }
            // gültige Werte funktionieren auch ohne Strict-Mode
            $db->insert('types', ['k' => 'nsok', 'v_int' => ' 42 ', 'v_dec' => '1e2', 'v_num' => '1.234,5']);
            return (string)$readBack('nsok', 'v_int') === '42' && $readBack('nsok', 'v_dec') === '100.00' && $readBack('nsok', 'v_num') === '1234.500';
        } finally {
            $db->rawQuery("SET SESSION sql_mode = 'STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'");
        }
    });

    test('WHERE: invalid integers rejected, empty string stays a valid comparison value', function () use ($db) {
        foreach (['abc', '12abc', '19,90'] as $v) {
            try {
                $db->where('v_int', $v)->get('types');
                return "keine Exception für WHERE v_int = '$v'";
            } catch (\InvalidArgumentException) {
            }
        }
        $db->where('v_int', '')->get('types');
        $db->where('v_varchar', 'abc')->whereLike('v_int', '4', 'right')->get('types');
        return true;
    });

    section('1.5.0 – IP-Adressen');

    test('whereIP()/orWhereIP() auf VARCHAR', function () use ($db) {
        $db->insert('types', ['k' => 'ip4', 'v_varchar' => $db->ip('178.248.243.197')]);
        $db->insert('types', ['k' => 'ip6', 'v_varchar' => $db->ip('2001:db8::1')]);
        $a = $db->whereIP('v_varchar', '178.248.243.197')->get('types', null, 'k');
        $b = $db->whereIP('v_varchar', '10.0.0.1')->orWhereIP('v_varchar', '2001:db8::1')->get('types', null, 'k');
        $c = $db->whereIP('v_varchar', ['178.248.243.197', '2001:db8::1'], 'IN')->whereLike('k', 'ip', 'right')->get('types', null, 'k');
        return in_array('ip4', array_column($a, 'k'), true) && in_array('ip6', array_column($b, 'k'), true)
            && !in_array('ip4', array_column($b, 'k'), true) && count($c) === 2;
    });

    test('whereIP(): ungültige Adresse / falscher Operator → Exception', function () use ($db) {
        foreach ([['256.168.1.1', '='], ['1.4.0', '='], [['1.1.1.1'], '='], ['1.1.1.1', 'IN']] as [$ip, $op]) {
            try {
                $db->whereIP('v_varchar', $ip, $op);
                return 'keine Exception für ' . json_encode($ip) . " $op";
            } catch (\InvalidArgumentException) {
            }
        }
        return true;
    });

    test('INET4/INET6 (MariaDB ≥ 10.10)', function () use ($db, $readBack, $hasInet) {
        if (!$hasInet) return true;
        $db->insert('types', ['k' => 'inet', 'v_inet4' => $db->ip('192.168.100.200'), 'v_inet6' => $db->ip('::ffff:192.168.1.1')]);
        $db->insert('types', ['k' => 'inet2', 'v_inet4' => '127.0.0.1', 'v_inet6' => '2001:db8::1']);
        $a = $db->whereIP('v_inet4', '192.168.100.200')->getOne('types', 'k');
        $b = $db->whereIP('v_inet6', '2001:db8::1')->getOne('types', 'k');
        return $readBack('inet', 'v_inet4') === '192.168.100.200' && $readBack('inet', 'v_inet6') === '::ffff:192.168.1.1'
            && ($a['k'] ?? '') === 'inet' && ($b['k'] ?? '') === 'inet2';
    });

    section('1.5.0 – Sonderfälle');

    test('Subquery mit Dezimal-WHERE bleibt intakt', function () use ($db) {
        $sub = $db->subQuery();
        $sub->where('v_dec', '1.234,56')->get(DB_PREFIX . 'types', null, 'k');
        $rows = $db->where('k', $sub, 'IN')->get('types', null, 'k');
        return count($rows) >= 1 && in_array('dec1', array_column($rows, 'k'), true);
    });

    test('JOIN-Bedingung (joinWhere) mit deutscher Schreibweise', function () use ($db) {
        $rows = $db->join('types t2', 't2.k = t.k', 'INNER')
                   ->joinWhere('types t2', 't2.v_dec', '1.234,56')
                   ->get('types t', null, 't.k');
        return in_array('dec1', array_column($rows, 'k'), true);
    });

    section('1.5.0 – Subqueries and table prefix');

    $cnt = fn(string $sql) => (int)$db->rawQueryValue($sql . ' LIMIT 1');

    test('Subquery: prefix applied to unprefixed table name', function () use ($db, $cnt) {
        $exp = $cnt("SELECT COUNT(*) FROM " . DB_PREFIX . "orders WHERE user_id IN (SELECT id FROM " . DB_PREFIX . "users WHERE active = 1)");
        $sub = $db->subQuery();
        $sub->where('active', 1)->get('users', null, 'id');
        $rows = $db->where('user_id', $sub, 'IN')->get('orders', null, 'id');
        return (count($rows) === $exp && str_contains($db->getLastQuery(), 'FROM ' . DB_PREFIX . 'users')) ?: $db->getLastQuery();
    });

    test('Subquery: already prefixed name is not prefixed twice', function () use ($db, $cnt) {
        $exp = $cnt("SELECT COUNT(*) FROM " . DB_PREFIX . "orders WHERE user_id IN (SELECT id FROM " . DB_PREFIX . "users WHERE active = 1)");
        $sub = $db->subQuery();
        $sub->where('active', 1)->get(DB_PREFIX . 'users', null, 'id');
        $rows = $db->where('user_id', $sub, 'IN')->get('orders', null, 'id');
        return (count($rows) === $exp && !str_contains($db->getLastQuery(), DB_PREFIX . DB_PREFIX)) ?: $db->getLastQuery();
    });

    test('Subquery: table alias and qualified column', function () use ($db, $cnt) {
        $exp = $cnt("SELECT COUNT(*) FROM " . DB_PREFIX . "orders o WHERE o.user_id IN (SELECT u.id FROM " . DB_PREFIX . "users u WHERE u.role = 'editor')");
        $sub = $db->subQuery();
        $sub->where('u.role', 'editor')->get('users u', null, 'u.id');
        $rows = $db->where('o.user_id', $sub, 'IN')->get('orders o', null, 'o.id');
        return (count($rows) === $exp && str_contains($db->getLastQuery(), DB_PREFIX . 'users u')) ?: $db->getLastQuery();
    });

    test('Nested subqueries (2 levels) with prefix', function () use ($db, $cnt) {
        $exp = $cnt("SELECT COUNT(*) FROM " . DB_PREFIX . "orders WHERE user_id IN (SELECT id FROM " . DB_PREFIX . "users WHERE id IN (SELECT user_id FROM " . DB_PREFIX . "orders WHERE status = 'shipped'))");
        $inner = $db->subQuery();
        $inner->where('status', 'shipped')->get('orders', null, 'user_id');
        $outer = $db->subQuery();
        $outer->where('id', $inner, 'IN')->get('users', null, 'id');
        $rows = $db->where('user_id', $outer, 'IN')->get('orders', null, 'id');
        $q = $db->getLastQuery();
        return ($exp > 0 && count($rows) === $exp && substr_count($q, DB_PREFIX . 'orders') === 2 && !str_contains($q, DB_PREFIX . DB_PREFIX)) ?: $q;
    });

    test('Nested subquery: column types via parent (decimal normalization)', function () use ($db, $cnt) {
        $exp = $cnt("SELECT COUNT(*) FROM " . DB_PREFIX . "users WHERE id IN (SELECT id FROM " . DB_PREFIX . "users WHERE id IN (SELECT user_id FROM " . DB_PREFIX . "orders WHERE total < 1000.00 AND total > 100.00))");
        $inner = $db->subQuery();
        $inner->where('total', '1.000,00', '<')->where('total', '100,00', '>')->get('orders', null, 'user_id');
        $outer = $db->subQuery();
        $outer->where('id', $inner, 'IN')->get('users', null, 'id');
        $rows = $db->where('id', $outer, 'IN')->get('users', null, 'name');
        return ($exp > 0 && count($rows) === $exp && str_contains($db->getLastQuery(), "'1000.00'")) ?: $db->getLastQuery();
    });

    test('Subquery as JOIN table', function () use ($db, $cnt) {
        $exp = $cnt("SELECT COUNT(*) FROM " . DB_PREFIX . "users u INNER JOIN (SELECT user_id FROM " . DB_PREFIX . "orders WHERE status = 'pending') s ON s.user_id = u.id");
        $sub = $db->subQuery('s');
        $sub->where('status', 'pending')->get('orders', null, 'user_id');
        $rows = $db->join($sub, 's.user_id = u.id', 'INNER')->get('users u', null, 'u.name');
        return (count($rows) === $exp && str_contains($db->getLastQuery(), DB_PREFIX . 'orders')) ?: $db->getLastQuery();
    });

    section('1.5.0 – No rounding in comparisons (scale only on write)');

    $T2 = DB_PREFIX . 'types';
    $rawPdo->exec("DELETE FROM `{$T2}` WHERE k LIKE 'cmp%'");
    $rawPdo->exec("INSERT INTO `{$T2}` (k, v_dec) VALUES ('cmpA', 19.99), ('cmpB', 20.00)");
    $keys = static function (array $rows): string {
        $k = array_column($rows, 'k');
        sort($k);
        return implode(',', $k);
    };

    test('WHERE =: "19,999" does not match 20.00 on DECIMAL(10,2)', function () use ($db, $keys) {
        $r = $db->where('v_dec', '19,999')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        return $keys($r) === '' ?: 'matched: ' . $keys($r) . ' | ' . $db->getLastQuery();
    });

    test('WHERE <= / > : boundary "19,999" is not shifted', function () use ($db, $keys) {
        $a = $db->where('v_dec', '19,999', '<=')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        $b = $db->where('v_dec', '19,999', '>')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        $c = $db->where('v_dec', '19,999', '<')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        return ($keys($a) === 'cmpA' && $keys($b) === 'cmpB' && $keys($c) === 'cmpA')
            ?: "<= {$keys($a)} | > {$keys($b)} | < {$keys($c)}";
    });

    test('BETWEEN / NOT BETWEEN: bounds keep their value', function () use ($db, $keys) {
        $a = $db->where('v_dec', ['19,991', '19,999'], 'BETWEEN')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        $b = $db->where('v_dec', ['19,991', '19,999'], 'NOT BETWEEN')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        return ($keys($a) === '' && $keys($b) === 'cmpA,cmpB') ?: "BETWEEN {$keys($a)} | NOT BETWEEN {$keys($b)}";
    });

    test('IN / NOT IN: values are not rounded', function () use ($db, $keys) {
        $a = $db->where('v_dec', ['19,999', '19,994'], 'IN')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        $b = $db->where('v_dec', ['19,999', '19,994'], 'NOT IN')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        $c = $db->where('v_dec', ['1.999,0', '19,990'], 'IN')->where('k', 'cmp%', 'LIKE')->get('types', null, 'k');
        return ($keys($a) === '' && $keys($b) === 'cmpA,cmpB' && $keys($c) === 'cmpA') ?: "IN {$keys($a)} | NOT IN {$keys($b)} | IN2 {$keys($c)}";
    });

    test('orWhere: "19,999" is not rounded', function () use ($db, $keys) {
        $r = $db->where('k', 'none')->orWhere('v_dec', '19,999')->get('types', null, 'k');
        return $keys($r) === '' ?: 'matched: ' . $keys($r);
    });

    test('Alias column (t.v_dec) and joinWhere: no rounding', function () use ($db, $keys) {
        $a = $db->where('t.v_dec', '19,999', '>=')->where('t.k', 'cmp%', 'LIKE')->get('types t', null, 't.k');
        $db->join('types t2', 't2.id = t.id', 'LEFT');
        $db->joinWhere('types t2', 't2.v_dec', '19,999', '<=');
        $b = $db->where('t.k', 'cmp%', 'LIKE')->where('t2.id', null, 'IS NOT')->get('types t', null, 't.k');
        return ($keys($a) === 'cmpB' && $keys($b) === 'cmpA') ?: "alias {$keys($a)} | join {$keys($b)} | " . $db->getLastQuery();
    });

    test('Nested subqueries: no rounding in inner WHERE', function () use ($db, $keys) {
        $inner = $db->subQuery();
        $inner->where('v_dec', '19,999', '>')->where('k', 'cmp%', 'LIKE')->get('types', null, 'id');
        $outer = $db->subQuery();
        $outer->where('id', $inner, 'IN')->get('types', null, 'id');
        $r = $db->where('id', $outer, 'IN')->get('types', null, 'k');
        return ($keys($r) === 'cmpB' && str_contains($db->getLastQuery(), "'19.999'")) ?: $keys($r) . ' | ' . $db->getLastQuery();
    });

    test('HAVING: comparison value is not rounded', function () use ($db, $keys) {
        // HAVING values are bound as given (no column-type normalization, no rounding);
        // locale formats must be normalized explicitly with decimal()
        $r = $db->where('k', 'cmp%', 'LIKE')->groupBy('v_dec')->having('v_dec', $db->decimal('19,999'), '>')->get('types', null, 'v_dec');
        $s = $db->where('k', 'cmp%', 'LIKE')->groupBy('v_dec')->having('v_dec', '19.999', '<')->get('types', null, 'v_dec');
        return (array_column($r, 'v_dec') === ['20.00'] && array_column($s, 'v_dec') === ['19.99'])
            ?: json_encode([$r, $s]) . ' | ' . $db->getLastQuery();
    });

    test('Write path still rounds to column scale (insert/update/insertMulti/onDuplicate)', function () use ($db, $readBack) {
        $db->insert('types', ['k' => 'cmpW1', 'v_dec' => '19,999', 'v_num' => '1.234,5675']);
        $ok1 = $readBack('cmpW1', 'v_dec') === '20.00' && $readBack('cmpW1', 'v_num') === '1234.568';
        $db->where('k', 'cmpW1')->update('types', ['v_dec' => '-19,994']);
        $ok2 = $readBack('cmpW1', 'v_dec') === '-19.99';
        $db->insertMulti('types', [['k' => 'cmpW2', 'v_dec' => '0,005'], ['k' => 'cmpW3', 'v_dec' => '1 234,565']]);
        $ok3 = $readBack('cmpW2', 'v_dec') === '0.01' && $readBack('cmpW3', 'v_dec') === '1234.57';
        $db->onDuplicate(['v_dec'])->insert('types', ['k' => 'cmpW2', 'v_dec' => '9,995']);
        $ok4 = $readBack('cmpW2', 'v_dec') === '10.00';
        return ($ok1 && $ok2 && $ok3 && $ok4) ?: var_export([$ok1, $ok2, $ok3, $ok4, $readBack('cmpW2', 'v_dec')], true);
    });

    section('1.5.0 – Thousands separators with spaces');

    $NB  = "\u{00A0}";
    $NNB = "\u{202F}";

    test('Valid space groups (space, U+00A0, U+202F) in AUTO / DE / EN', function () use ($db, $NB, $NNB) {
        $cases = [
            ['1 234,5', 'auto', '1234.5'], ["1{$NB}234,5", 'auto', '1234.5'], ["1{$NNB}234,5", 'auto', '1234.5'],
            ['1 234', 'auto', '1234'], ['1 234 567,89', 'auto', '1234567.89'], ['1 234.5', 'auto', '1234.5'],
            ["-1{$NB}234{$NB}567", 'auto', '-1234567'], ['  12 345,67  ', 'auto', '12345.67'], ["{$NB}1 234,5{$NNB}", 'auto', '1234.5'],
            ['1 234,5', 'de', '1234.5'], ['1 234 567', 'de', '1234567'], ["1{$NNB}234,50", 'de', '1234.50'],
            ['1 234.5', 'en', '1234.5'], ['1 234 567', 'en', '1234567'], ["1{$NB}234.50", 'en', '1234.50'],
        ];
        foreach ($cases as [$in, $fmt, $exp]) {
            $got = $db->decimal($in, $fmt);
            if ($got !== $exp) return "decimal(" . json_encode($in) . ", $fmt) = " . var_export($got, true) . ", expected $exp";
        }
        return true;
    });

    test('Invalid space groups → exception in AUTO / DE / EN', function () use ($db, $NB, $NNB) {
        $bad = [
            '12 34,5', '1 2 3', '1 234.567,8', '1 234,567.8', '1.234 567', '1,234 567', '1 23', '1234 567', '1 2345',
            '1 234,5 6', '1,23 4', '1.23 4', '1  234', '- 1 234', '1 234 ', "12{$NB}34,5", "1{$NB}2{$NB}3",
            "1{$NB}234.567,8", "1{$NNB}234,5{$NNB}6", "1 234{$NB}567", "1{$NB}234{$NNB}567", ' 1 2 3 ',
        ];
        foreach (['auto', 'de', 'en'] as $fmt) {
            foreach ($bad as $in) {
                if ($in === '1 234 ') continue; // trailing whitespace is trimmed → valid
                try {
                    $got = $db->decimal($in, $fmt);
                    return "no exception for " . json_encode($in) . " ($fmt) → " . var_export($got, true);
                } catch (\InvalidArgumentException) {
                }
            }
        }
        return $db->decimal('1 234 ') === '1234' ?: 'trailing space';
    });

    test('Invalid space groups on write and in WHERE → exception, nothing stored', function () use ($db, $rawPdo, $T2, $NB) {
        foreach (['12 34,5', '1 2 3', "1{$NB}234.567,8"] as $in) {
            try {
                $db->insert('types', ['k' => 'cmpX', 'v_dec' => $in]);
                return 'insert accepted ' . json_encode($in);
            } catch (\InvalidArgumentException) {
            }
            try {
                $db->where('v_dec', $in)->get('types', null, 'k');
                return 'where accepted ' . json_encode($in);
            } catch (\InvalidArgumentException) {
            }
        }
        return (int)$rawPdo->query("SELECT COUNT(*) FROM `{$T2}` WHERE k = 'cmpX'")->fetchColumn() === 0;
    });

    test('Valid space groups on write and in WHERE', function () use ($db, $readBack, $keys, $NB) {
        $db->insert('types', ['k' => 'cmpS', 'v_dec' => "1{$NB}234,56"]);
        $r = $db->where('v_dec', '1 234,56')->where('k', 'cmpS')->get('types', null, 'k');
        return ($readBack('cmpS', 'v_dec') === '1234.56' && $keys($r) === 'cmpS') ?: $readBack('cmpS', 'v_dec');
    });

    // ============================================================
    // == 1.5.1: NULL BINDING & rawAddPrefix() ==
    // ============================================================

    section('1.5.1 – NULL and falsy values in INSERT / UPDATE / ON DUPLICATE KEY UPDATE');

    $N = DB_PREFIX . 'nulls';
    $rawPdo->exec("DROP TABLE IF EXISTS `{$N}`");
    $rawPdo->exec("CREATE TABLE `{$N}` (`id` INT PRIMARY KEY, `v_str` VARCHAR(40) NULL, `v_int` INT NULL, `v_bool` TINYINT(1) NULL, `v_dec` DECIMAL(10,2) NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
    $db->clearColumnCache();
    // read back through the independent PDO connection: [value, is_null]
    $nRow = static function (int $id) use ($rawPdo, $N): array {
        $st = $rawPdo->prepare("SELECT v_str, v_int, v_bool, v_dec FROM `{$N}` WHERE id = ?");
        $st->execute([$id]);
        return $st->fetch(\PDO::FETCH_ASSOC) ?: [];
    };
    $nCases = [
        'null'    => [['v_str' => null, 'v_int' => null, 'v_bool' => null, 'v_dec' => null], ['v_str' => null, 'v_int' => null, 'v_bool' => null, 'v_dec' => null]],
        'empty'   => [['v_str' => '', 'v_int' => 0, 'v_bool' => 0, 'v_dec' => 0], ['v_str' => '', 'v_int' => 0, 'v_bool' => 0, 'v_dec' => '0.00']],
        'zero'    => [['v_str' => 0, 'v_int' => 0, 'v_bool' => 0, 'v_dec' => '0'], ['v_str' => '0', 'v_int' => 0, 'v_bool' => 0, 'v_dec' => '0.00']],
        'false'   => [['v_str' => false, 'v_int' => false, 'v_bool' => false, 'v_dec' => false], ['v_str' => '0', 'v_int' => 0, 'v_bool' => 0, 'v_dec' => '0.00']],
        'regular' => [['v_str' => 'O\'Neil; --', 'v_int' => 42, 'v_bool' => true, 'v_dec' => '19,90'], ['v_str' => 'O\'Neil; --', 'v_int' => 42, 'v_bool' => 1, 'v_dec' => '19.90']],
    ];
    $nSeed = ['v_str' => 'seed', 'v_int' => 7, 'v_bool' => 1, 'v_dec' => '7.77'];

    test('INSERT: NULL, empty string, 0, false, regular values', function () use ($db, $nRow, $nCases) {
        $id = 100;
        foreach ($nCases as $name => [$in, $exp]) {
            $db->insert('nulls', ['id' => ++$id] + $in);
            if (($got = $nRow($id)) !== $exp) return "$name: " . json_encode($got);
        }
        return true;
    });

    test('UPDATE: NULL, empty string, 0, false, regular values', function () use ($db, $nRow, $nCases, $nSeed) {
        $id = 200;
        foreach ($nCases as $name => [$in, $exp]) {
            $db->insert('nulls', ['id' => ++$id] + $nSeed);
            $db->where('id', $id)->update('nulls', $in);
            if (($got = $nRow($id)) !== $exp) return "$name: " . json_encode($got);
        }
        return true;
    });

    test('ON DUPLICATE KEY UPDATE (column list): NULL, empty string, 0, false, regular values', function () use ($db, $nRow, $nCases, $nSeed) {
        $id = 300;
        foreach ($nCases as $name => [$in, $exp]) {
            $db->insert('nulls', ['id' => ++$id] + $nSeed);
            $db->onDuplicate(['v_str', 'v_int', 'v_bool', 'v_dec'])->insert('nulls', ['id' => $id] + $in);
            if (($got = $nRow($id)) !== $exp) return "$name: " . json_encode($got);
        }
        return true;
    });

    test('ON DUPLICATE KEY UPDATE (explicit values): NULL, empty string, 0, false, regular values', function () use ($db, $nRow, $nCases, $nSeed) {
        $id = 400;
        foreach ($nCases as $name => [$in, $exp]) {
            $db->insert('nulls', ['id' => ++$id] + $nSeed);
            $db->onDuplicate($in)->insert('nulls', ['id' => $id] + $nSeed);
            if (($got = $nRow($id)) !== $exp) return "$name: " . json_encode($got);
        }
        return true;
    });

    test('ON DUPLICATE KEY UPDATE: new row (no conflict) stores NULL as NULL', function () use ($db, $nRow) {
        $db->onDuplicate(['v_str', 'v_int'])->insert('nulls', ['id' => 500, 'v_str' => null, 'v_int' => null, 'v_bool' => false, 'v_dec' => null]);
        return $nRow(500) === ['v_str' => null, 'v_int' => null, 'v_bool' => 0, 'v_dec' => null] ?: json_encode($nRow(500));
    });

    test('insertMulti / insertBulk / replace with NULL and falsy values', function () use ($db, $nRow) {
        $db->insertMulti('nulls', [['id' => 601, 'v_str' => null, 'v_int' => 0], ['id' => 602, 'v_str' => '', 'v_int' => null]]);
        $db->insertBulk('nulls', [['id' => 603, 'v_str' => null, 'v_bool' => false], ['id' => 604, 'v_str' => '0', 'v_bool' => null]]);
        $db->replace('nulls', ['id' => 604, 'v_str' => null, 'v_bool' => false]);
        $ok = $nRow(601)['v_str'] === null && $nRow(601)['v_int'] === 0 && $nRow(602)['v_str'] === '' && $nRow(602)['v_int'] === null
            && $nRow(603)['v_str'] === null && $nRow(603)['v_bool'] === 0 && $nRow(604)['v_str'] === null && $nRow(604)['v_bool'] === 0;
        return $ok ?: json_encode([$nRow(601), $nRow(602), $nRow(603), $nRow(604)]);
    });

    test('Subquery: a bound NULL as first parameter is not dropped', function () use ($db) {
        $sub = $db->subQuery();
        $sub->whereRaw('COALESCE(v_str, ?) = ?', [null, ''])->get('nulls', null, 'id');
        $rows = $db->where('id', $sub, 'IN')->get('nulls', null, 'id');
        $exp  = array_map('intval', array_column($db->rawQuery("SELECT id FROM " . DB_PREFIX . "nulls WHERE id IN (SELECT id FROM " . DB_PREFIX . "nulls WHERE COALESCE(v_str, NULL) = '')"), 'id'));
        sort($exp);
        $got = array_map('intval', array_column($rows, 'id'));
        sort($got);
        return ($exp !== [] && $got === $exp) ?: json_encode([$got, $exp]) . ' | ' . $db->getLastQuery();
    });

    section('1.5.1 – rawQuery(): formatting preserved, prefix only on table references');

    $rp = (new \ReflectionClass($db))->getMethod('rawAddPrefix');
    $rp->setAccessible(true);
    $P = DB_PREFIX;
    $pfx = static fn(string $sql) => $rp->invoke($db, $sql);

    test('Line breaks, indentation and multiple spaces are kept; query executes', function () use ($db, $pfx, $P) {
        $sql = "SELECT  id,\n        name\n  FROM users\n WHERE  active = ?\n\tORDER BY id";
        $exp = "SELECT  id,\n        name\n  FROM {$P}users\n WHERE  active = ?\n\tORDER BY id";
        if (($got = $pfx($sql)) !== $exp) return json_encode($got);
        $rows = $db->rawQuery($sql, [1]);
        return (is_array($rows) && count($rows) > 0 && $db->getLastQuery() === $exp) ?: $db->getLastQuery();
    });

    test('Line comments (--, #) do not swallow the rest of the query', function () use ($db, $pfx, $P) {
        $sql = "SELECT id -- FROM orders\nFROM users # JOIN orders\nWHERE id > 0 /* FROM orders */ ORDER BY id";
        $exp = "SELECT id -- FROM orders\nFROM {$P}users # JOIN orders\nWHERE id > 0 /* FROM orders */ ORDER BY id";
        if (($got = $pfx($sql)) !== $exp) return json_encode($got);
        $n = count($db->rawQuery($sql));
        return $n === (int)$db->rawQueryValue("SELECT COUNT(*) FROM users LIMIT 1") ?: "rows=$n";
    });

    test('String literals incl. escaped quotes stay unchanged', function () use ($db, $pfx, $P) {
        $sql = "SELECT 'from users  join x', 'it\\'s FROM users', 'a''b INTO users', \"FROM  users\", 'x\\\\' AS bs FROM users LIMIT 1";
        $exp = "SELECT 'from users  join x', 'it\\'s FROM users', 'a''b INTO users', \"FROM  users\", 'x\\\\' AS bs FROM {$P}users LIMIT 1";
        if (($got = $pfx($sql)) !== $exp) return json_encode($got);
        $r = $db->rawQuery($sql)[0] ?? [];
        return array_values($r) === ['from users  join x', "it's FROM users", "a'b INTO users", 'FROM  users', 'x\\'] ?: json_encode($r);
    });

    test('Backtick identifiers: table prefixed inside backticks, other identifiers untouched', function () use ($pfx, $P) {
        $cases = [
            "SELECT `from users` FROM `users`"                => "SELECT `from users` FROM `{$P}users`",
            "SELECT * FROM `users` u JOIN `orders` o ON 1"     => "SELECT * FROM `{$P}users` u JOIN `{$P}orders` o ON 1",
            "SELECT `a``b` FROM users"                        => "SELECT `a``b` FROM {$P}users",
        ];
        foreach ($cases as $in => $exp) {
            if (($got = $pfx($in)) !== $exp) return json_encode([$in, $got]);
        }
        return true;
    });

    test('Table references: FROM, JOIN, INTO, UPDATE, DELETE, DESCRIBE, subqueries, comments between', function () use ($pfx, $P) {
        $cases = [
            "INSERT INTO users (name) VALUES ('x')"                        => "INSERT INTO {$P}users (name) VALUES ('x')",
            "UPDATE users SET name = 'from orders' WHERE id = 1"           => "UPDATE {$P}users SET name = 'from orders' WHERE id = 1",
            "DELETE FROM users WHERE id = 0"                               => "DELETE FROM {$P}users WHERE id = 0",
            "DESCRIBE users"                                               => "DESCRIBE {$P}users",
            "SELECT * FROM users WHERE id IN (SELECT user_id FROM orders)" => "SELECT * FROM {$P}users WHERE id IN (SELECT user_id FROM {$P}orders)",
            "SELECT * FROM\n  -- the table\n  users"                       => "SELECT * FROM\n  -- the table\n  {$P}users",
            "SELECT * FROM /* t */ users LEFT JOIN orders o ON 1"          => "SELECT * FROM /* t */ {$P}users LEFT JOIN {$P}orders o ON 1",
            "select * from users"                                          => "select * from {$P}users",
        ];
        foreach ($cases as $in => $exp) {
            if (($got = $pfx($in)) !== $exp) return json_encode([$in, $got]);
        }
        return true;
    });

    test('No prefix for non-table positions and qualified/already prefixed names', function () use ($pfx, $P) {
        $cases = [
            "INSERT INTO users (id, name) VALUES (1, 'a') ON DUPLICATE KEY UPDATE name = VALUES(name)"
                => "INSERT INTO {$P}users (id, name) VALUES (1, 'a') ON DUPLICATE KEY UPDATE name = VALUES(name)",
            "SELECT id FROM users WHERE id = 1 FOR UPDATE SKIP LOCKED" => "SELECT id FROM {$P}users WHERE id = 1 FOR UPDATE SKIP LOCKED",
            "SELECT EXTRACT(YEAR FROM created_at), TRIM(BOTH 'x' FROM name) FROM users"
                => "SELECT EXTRACT(YEAR FROM created_at), TRIM(BOTH 'x' FROM name) FROM {$P}users",
            "SELECT 1 FROM DUAL"                                      => "SELECT 1 FROM DUAL",
            "SELECT id INTO @x FROM users LIMIT 1"                    => "SELECT id INTO @x FROM {$P}users LIMIT 1",
            "SELECT * FROM {$P}users"                                 => "SELECT * FROM {$P}users",
            "SELECT * FROM otherdb.users"                             => "SELECT * FROM otherdb.users",
            "SELECT * FROM `otherdb`.`users`"                         => "SELECT * FROM `otherdb`.`users`",
            "SELECT * FROM information_schema.tables"                 => "SELECT * FROM information_schema.tables",
            "SELECT * FROM (SELECT id FROM users) AS t"               => "SELECT * FROM (SELECT id FROM {$P}users) AS t",
            "UPDATE LOW_PRIORITY users SET a = 1"                     => "UPDATE LOW_PRIORITY {$P}users SET a = 1",
        ];
        foreach ($cases as $in => $exp) {
            if (($got = $pfx($in)) !== $exp) return json_encode([$in, $got]);
        }
        return true;
    });

    test('Without a prefix the query is passed through byte for byte', function () {
        $plain = new PDOdb(['host' => DB_HOST, 'username' => DB_USER, 'password' => DB_PASS, 'db' => DB_NAME, 'port' => DB_PORT, 'charset' => DB_CHARSET, 'instance' => 'noprefix151']);
        $rp = (new \ReflectionClass($plain))->getMethod('rawAddPrefix');
        $rp->setAccessible(true);
        $sql = "SELECT 1 AS a\nFROM DUAL -- c\n";
        return ($rp->invoke($plain, $sql) === $sql && (int)($plain->rawQuery($sql)[0]['a'] ?? 0) === 1) ?: 'changed';
    });

    test('clearColumnCache() nach ALTER TABLE per rawQuery()', function () use ($db, $readBack) {
        $db->rawQuery("ALTER TABLE `" . DB_PREFIX . "types` ADD `v_alter` VARCHAR(40) NULL");
        $db->insert('types', ['k' => 'alter1', 'v_alter' => '1.234,56']);
        $ok1 = $readBack('alter1', 'v_alter') === '1.234,56';
        $db->rawQuery("UPDATE `" . DB_PREFIX . "types` SET v_alter = NULL");
        $db->rawQuery("ALTER TABLE `" . DB_PREFIX . "types` MODIFY `v_alter` DECIMAL(12,2) NULL");
        $db->insert('types', ['k' => 'alter2', 'v_alter' => '1.234,56']);
        $ok2 = $readBack('alter2', 'v_alter') === '1234.56';
        $db->rawQuery("ALTER TABLE `" . DB_PREFIX . "types` DROP `v_alter`");
        return ($ok1 && $ok2) ?: 'Werte: ' . var_export([$ok1, $ok2], true);
    });
}

// ============================================================
// == HTML AUSGABE ==
// ============================================================

$totalTime = round((microtime(true) - $scriptStart) * 1000, 2);
$total     = $passed + $failed;
$percent   = $total > 0 ? round($passed / $total * 100) : 0;

?>
<!DOCTYPE html>
<html lang="de">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>PDOdb Testresults</title>
    <style>
		* { box-sizing: border-box; margin: 0; padding: 0; }

		body {
			font-family: 'Segoe UI', system-ui, sans-serif;
			background: #0f1117;
			color: #e2e8f0;
			padding: 2rem;
			font-size: 14px;
		}

		h1 {
			font-size: 1.6rem;
			font-weight: 700;
			color: #f8fafc;
			margin-bottom: 0.25rem;
		}

		.meta {
			color: #64748b;
			font-size: 0.85rem;
			margin-bottom: 2rem;
		}

		.meta code {
			background: #1e2330;
			padding: 0.1rem 0.4rem;
			border-radius: 4px;
			color: #94a3b8;
		}

		/* Summary Cards */
		.summary {
			display: flex;
			gap: 1rem;
			margin-bottom: 1.5rem;
			flex-wrap: wrap;
		}

		.card {
			background: #1e2330;
			border: 1px solid #2d3548;
			border-radius: 10px;
			padding: 1rem 1.5rem;
			min-width: 120px;
			text-align: center;
		}

		.card .val {
			font-size: 2rem;
			font-weight: 800;
			line-height: 1;
		}

		.card .lbl {
			font-size: 0.72rem;
			color: #64748b;
			margin-top: 0.3rem;
			text-transform: uppercase;
			letter-spacing: 0.06em;
		}

		.card.green .val { color: #4ade80; }
		.card.red   .val { color: #f87171; }
		.card.blue  .val { color: #60a5fa; }
		.card.gray  .val { color: #94a3b8; }

		/* Progress Bar */
		.progress-wrap {
			background: #1e2330;
			border: 1px solid #2d3548;
			border-radius: 10px;
			padding: 1rem 1.5rem;
			margin-bottom: 2rem;
		}

		.progress-label {
			display: flex;
			justify-content: space-between;
			margin-bottom: 0.5rem;
			font-size: 0.8rem;
			color: #94a3b8;
		}

		.progress-bar {
			height: 10px;
			background: #2d3548;
			border-radius: 99px;
			overflow: hidden;
		}

		.progress-fill {
			height: 100%;
			border-radius: 99px;
			background: linear-gradient(90deg, #4ade80, #22c55e);
		}

		.progress-fill.warn { background: linear-gradient(90deg, #facc15, #f59e0b); }
		.progress-fill.bad  { background: linear-gradient(90deg, #f87171, #ef4444); }

		/* Sections */
		.section {
			margin-bottom: 1rem;
			background: #1e2330;
			border: 1px solid #2d3548;
			border-radius: 10px;
			overflow: hidden;
		}

		.section-header {
			display: flex;
			justify-content: space-between;
			align-items: center;
			padding: 0.7rem 1rem;
			background: #252b3b;
			border-bottom: 1px solid #2d3548;
			cursor: pointer;
			user-select: none;
		}

		.section-header:hover { background: #2d3548; }

		.section-title {
			font-weight: 600;
			font-size: 0.82rem;
			letter-spacing: 0.08em;
			text-transform: uppercase;
			color: #94a3b8;
			display: flex;
			align-items: center;
			gap: 0.5rem;
		}

		.arrow {
			font-size: 0.7rem;
			transition: transform 0.2s;
			display: inline-block;
			color: #64748b;
		}

		.section-badges {
			display: flex;
			gap: 0.4rem;
			align-items: center;
		}

		.badge {
			padding: 0.15rem 0.55rem;
			border-radius: 99px;
			font-size: 0.72rem;
			font-weight: 600;
		}

		.badge.pass { background: #14532d; color: #4ade80; }
		.badge.fail { background: #450a0a; color: #f87171; }
		.badge.time { background: #1e3a5f; color: #60a5fa; }

		/* Test Table */
		table { width: 100%; border-collapse: collapse; }

		tr:not(:last-child) td { border-bottom: 1px solid #1a2030; }

		td { padding: 0.5rem 1rem; vertical-align: middle; }

		.td-status { width: 24px; text-align: center; font-size: 0.9rem; }
		.td-name   { color: #cbd5e1; }
		.td-time   { width: 75px; text-align: right; font-family: monospace; font-size: 0.78rem; white-space: nowrap; }

		.td-info {
			color: #fca5a5;
			font-size: 0.78rem;
			font-family: monospace;
			word-break: break-all;
			margin-top: 0.2rem;
			padding: 0.3rem 0.5rem;
			background: #2a0a0a;
			border-radius: 4px;
			border-left: 3px solid #ef4444;
		}

		tr.fail, tr.error { background: #1a0808; }
		tr.pass:hover     { background: #1a2535; }
		tr.fail:hover,
		tr.error:hover    { background: #200d0d; }

		.time-fast   { color: #4ade80; }
		.time-medium { color: #facc15; }
		.time-slow   { color: #f87171; }

		/* Setup Error */
		.setup-error {
			background: #450a0a;
			border: 1px solid #7f1d1d;
			border-radius: 10px;
			padding: 1.5rem;
			color: #fca5a5;
			margin-bottom: 2rem;
		}

		.setup-error strong { display: block; margin-bottom: 0.5rem; font-size: 1rem; color: #f87171; }

		/* Collapsed state */
		.section-body.hidden { display: none; }
		.arrow.rotated { transform: rotate(-90deg); }
    </style>
</head>
<body>

<h1>PDOdb – Testresults</h1>
<p class="meta">
    <?= date('d.m.Y H:i:s') ?> &nbsp;·&nbsp;
    PHP <?= PHP_VERSION ?> &nbsp;·&nbsp;
    DB: <code><?= DB_NAME ?></code> &nbsp;·&nbsp;
    Prefix: <code><?= DB_PREFIX ?></code> &nbsp;·&nbsp;
    Gesamtzeit: <strong style="color:#60a5fa"><?= $totalTime ?> ms</strong>
</p>

<?php if ($setupError): ?>
    <div class="setup-error">
        <strong>⛔ Datenbankfehler beim Setup</strong>
        <?= htmlspecialchars($setupError) ?>
    </div>
<?php else: ?>

    <div class="summary">
        <div class="card <?= $percent === 100 ? 'green' : ($percent >= 80 ? 'blue' : 'red') ?>">
            <div class="val"><?= $percent ?>%</div>
            <div class="lbl">Erfolgsrate</div>
        </div>
        <div class="card green">
            <div class="val"><?= $passed ?></div>
            <div class="lbl">Passed</div>
        </div>
        <div class="card <?= $failed > 0 ? 'red' : 'gray' ?>">
            <div class="val"><?= $failed ?></div>
            <div class="lbl">Failed</div>
        </div>
        <div class="card blue">
            <div class="val"><?= $total ?></div>
            <div class="lbl">Gesamt</div>
        </div>
        <div class="card gray">
            <div class="val"><?= $totalTime ?></div>
            <div class="lbl">ms gesamt</div>
        </div>
    </div>

    <div class="progress-wrap">
        <div class="progress-label">
            <span>Fortschritt</span>
            <span><?= $passed ?> / <?= $total ?> Tests bestanden</span>
        </div>
        <div class="progress-bar">
            <div class="progress-fill <?= $percent < 60 ? 'bad' : ($percent < 90 ? 'warn' : '') ?>"
                 style="width:<?= $percent ?>%"></div>
        </div>
    </div>

    <?php
    $sections = [];
    $current  = null;

    foreach ($results as $r) {
        if ($r['type'] === 'section') {
            if ($current !== null) $sections[] = $current;
            $current = ['name' => $r['name'], 'tests' => []];
        } else {
            if ($current !== null) $current['tests'][] = $r;
        }
    }
    if ($current !== null) $sections[] = $current;

    foreach ($sections as $sec):
        $secPassed = count(array_filter($sec['tests'], fn($t) => $t['status'] === 'PASS'));
        $secFailed = count($sec['tests']) - $secPassed;
        $secTime   = round(array_sum(array_column($sec['tests'], 'ms')), 2);
        ?>
        <div class="section">
            <div class="section-header" onclick="toggle(this)">
    <span class="section-title">
      <span class="arrow">▼</span>
      <?= htmlspecialchars($sec['name']) ?>
    </span>
                <span class="section-badges">
      <span class="badge pass"><?= $secPassed ?> ✓</span>
      <?php if ($secFailed > 0): ?>
          <span class="badge fail"><?= $secFailed ?> ✗</span>
      <?php endif; ?>
      <span class="badge time"><?= $secTime ?> ms</span>
    </span>
            </div>
            <div class="section-body">
                <table>
                    <?php foreach ($sec['tests'] as $t):
                        $cls  = strtolower($t['status']);
                        $icon = match($t['status']) { 'PASS' => '✅', 'FAIL' => '❌', 'ERROR' => '💥' };
                        $timeCls = $t['ms'] < 5 ? 'time-fast' : ($t['ms'] < 30 ? 'time-medium' : 'time-slow');
                        ?>
                        <tr class="<?= $cls ?>">
                            <td class="td-status"><?= $icon ?></td>
                            <td class="td-name">
                                <?= htmlspecialchars($t['name']) ?>
                                <?php if ($t['info']): ?>
                                    <div class="td-info">→ <?= htmlspecialchars($t['info']) ?></div>
                                <?php endif; ?>
                            </td>
                            <td class="td-time <?= $timeCls ?>"><?= $t['ms'] ?> ms</td>
                        </tr>
                    <?php endforeach; ?>
                </table>
            </div>
        </div>
    <?php endforeach; ?>

<?php endif; ?>

<script>
    function toggle(header) {
        const body  = header.nextElementSibling;
        const arrow = header.querySelector('.arrow');
        body.classList.toggle('hidden');
        arrow.classList.toggle('rotated');
    }
</script>
</body>
</html>