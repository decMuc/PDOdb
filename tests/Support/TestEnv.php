<?php
declare(strict_types=1);

namespace decMuc\PDOdb\Tests\Support;

use decMuc\PDOdb\PDOdb;

/**
 * Reads the integration test configuration from environment variables.
 */
final class TestEnv
{
    public static function get(string $key, ?string $default = null): ?string
    {
        $v = getenv($key);
        return ($v === false || $v === '') ? $default : $v;
    }

    /** Base configuration of the primary test server (TLS-capable). */
    public static function base(array $override = []): array
    {
        return array_merge([
            'host'     => self::get('PDODB_TEST_HOST'),
            'port'     => (int) self::get('PDODB_TEST_PORT', '3306'),
            'username' => self::get('PDODB_TEST_USER'),
            'password' => self::get('PDODB_TEST_PASS'),
            'db'       => self::get('PDODB_TEST_DB', 'pdo'),
            'charset'  => 'utf8mb4',
        ], $override);
    }

    public static function file(string $key): ?string
    {
        $path = self::get($key);
        return ($path !== null && is_file($path)) ? $path : null;
    }

    /** Removes all registered instances created by a test. */
    public static function closeAll(array $names): void
    {
        foreach ($names as $name) {
            PDOdb::closeInstance($name);
        }
    }
}
