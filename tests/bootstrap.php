<?php
declare(strict_types=1);

/**
 * PDOdb test bootstrap.
 *
 * Unit tests need no database.
 * Integration tests read their configuration from environment variables (see tests/README.md)
 * and are skipped when PDODB_TEST_HOST is not set.
 */

$autoload = __DIR__ . '/../vendor/autoload.php';
if (is_file($autoload)) {
    require_once $autoload;
}
if (!class_exists(\decMuc\PDOdb\PDOdb::class)) {
    require_once __DIR__ . '/../src/PDOdb.php';
}

require_once __DIR__ . '/Support/TestEnv.php';
