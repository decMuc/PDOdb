<?php
declare(strict_types=1);

namespace decMuc\PDOdb\Tests\Unit;

use decMuc\PDOdb\PDOdb;
use PHPUnit\Framework\TestCase;

/**
 * Unit tests for the 1.6.0 connection options – no database required.
 * Connections are configured lazily; nothing here opens a socket.
 */
final class ConnectionConfigTest extends TestCase
{
    private static string $dir;
    private static string $ca;
    private static string $cert;
    private static string $key;

    public static function setUpBeforeClass(): void
    {
        self::$dir = sys_get_temp_dir() . '/pdodb-unit-' . getmypid();
        @mkdir(self::$dir);
        foreach (['ca', 'cert', 'key'] as $f) {
            file_put_contents(self::$dir . "/$f.pem", "-----BEGIN DUMMY-----\n");
        }
        self::$ca   = self::$dir . '/ca.pem';
        self::$cert = self::$dir . '/cert.pem';
        self::$key  = self::$dir . '/key.pem';
    }

    public static function tearDownAfterClass(): void
    {
        array_map('unlink', glob(self::$dir . '/*') ?: []);
        @rmdir(self::$dir);
    }

    protected function tearDown(): void
    {
        PDOdb::closeInstance('unit');
    }

    private function make(array $opts): PDOdb
    {
        return new PDOdb(array_merge([
            'host' => '127.0.0.1', 'username' => 'u', 'password' => 'S3cr3t-Pa55', 'db' => 'd', 'instance' => 'unit',
        ], $opts));
    }

    private function settings(PDOdb $db, string $name = 'unit'): array
    {
        $p = new \ReflectionProperty(PDOdb::class, 'connectionsSettings');
        $p->setAccessible(true);
        return $p->getValue($db)[$name];
    }

    private function options(PDOdb $db, string $name = 'unit'): array
    {
        $m = new \ReflectionMethod(PDOdb::class, 'buildPdoOptions');
        $m->setAccessible(true);
        return $m->invoke($db, $this->settings($db, $name));
    }

    private static function attr(string $n): int
    {
        return defined('Pdo\Mysql::ATTR_' . $n) ? constant('Pdo\Mysql::ATTR_' . $n) : constant('PDO::MYSQL_ATTR_' . $n);
    }

    private function expectInvalid(array $opts, string $fragment): void
    {
        try {
            $this->make($opts);
            $this->fail('InvalidArgumentException expected');
        } catch (\InvalidArgumentException $e) {
            $this->assertStringContainsString($fragment, $e->getMessage());
            $this->assertStringNotContainsString('S3cr3t-Pa55', $e->getMessage());
        }
    }

    // ---------------------------------------------------------------- backward compatibility

    public function testLegacyConfigurationIsUnchanged(): void
    {
        $db  = $this->make([]);
        $cfg = $this->settings($db);
        $this->assertSame('off', $cfg['ssl_mode']);
        $this->assertNull($cfg['connect_timeout']);
        $this->assertNull($cfg['read_timeout']);
        $this->assertSame([], $cfg['init_commands']);
        $this->assertSame([
            \PDO::ATTR_ERRMODE            => \PDO::ERRMODE_EXCEPTION,
            \PDO::ATTR_DEFAULT_FETCH_MODE => \PDO::FETCH_ASSOC,
            \PDO::ATTR_EMULATE_PREPARES   => false,
        ], $this->options($db));
    }

    public function testPositionalConstructorStillWorks(): void
    {
        $db = new PDOdb('127.0.0.1', 'u', 'p', 'd', 3306, 'utf8mb4', null, 'unit');
        $this->assertSame('off', $this->settings($db)['ssl_mode']);
        $this->assertSame(3306, $this->settings($db)['port']);
    }

    public function testAddConnectionWithoutNewKeys(): void
    {
        $db = $this->make([]);
        $db->addConnection('second', ['host' => 'h2', 'db' => 'd']);
        $this->assertSame('off', $this->settings($db, 'second')['ssl_mode']);
    }

    // ---------------------------------------------------------------- TLS mode derivation and options

    public function testCaDerivesVerify(): void
    {
        $db = $this->make(['ssl_ca' => self::$ca]);
        $this->assertSame('verify', $this->settings($db)['ssl_mode']);
        $o = $this->options($db);
        $this->assertSame(self::$ca, $o[self::attr('SSL_CA')]);
        $this->assertTrue($o[self::attr('SSL_VERIFY_SERVER_CERT')]);
    }

    public function testCaWithVerifyFalseDerivesRequired(): void
    {
        $db = $this->make(['ssl_ca' => self::$ca, 'ssl_verify' => false]);
        $this->assertSame('required', $this->settings($db)['ssl_mode']);
        $this->assertFalse($this->options($db)[self::attr('SSL_VERIFY_SERVER_CERT')]);
    }

    public function testRequiredWithoutCaRequestsTlsViaCaPath(): void
    {
        $o = $this->options($this->make(['ssl_mode' => 'required']));
        $this->assertArrayHasKey(self::attr('SSL_CAPATH'), $o);
        $this->assertArrayNotHasKey(self::attr('SSL_CA'), $o);
        $this->assertFalse($o[self::attr('SSL_VERIFY_SERVER_CERT')]);
    }

    public function testClientCertificateIsPassed(): void
    {
        $o = $this->options($this->make(['ssl_mode' => 'verify', 'ssl_ca' => self::$ca, 'ssl_cert' => self::$cert, 'ssl_key' => self::$key]));
        $this->assertSame(self::$cert, $o[self::attr('SSL_CERT')]);
        $this->assertSame(self::$key, $o[self::attr('SSL_KEY')]);
    }

    public function testModeIsCaseInsensitive(): void
    {
        $this->assertSame('verify', $this->settings($this->make(['ssl_mode' => ' VERIFY ', 'ssl_ca' => self::$ca]))['ssl_mode']);
    }

    // ---------------------------------------------------------------- early validation

    public function testUnknownMode(): void
    {
        $this->expectInvalid(['ssl_mode' => 'prefer'], "ssl_mode must be");
    }

    public function testVerifyWithoutCa(): void
    {
        $this->expectInvalid(['ssl_mode' => 'verify'], "requires ssl_ca");
    }

    public function testVerifyContradiction(): void
    {
        $this->expectInvalid(['ssl_mode' => 'verify', 'ssl_ca' => self::$ca, 'ssl_verify' => false], 'contradicts');
    }

    public function testRequiredWithVerifyTrue(): void
    {
        $this->expectInvalid(['ssl_mode' => 'required', 'ssl_verify' => true], "requires ssl_mode 'verify'");
    }

    public function testOffWithSslFiles(): void
    {
        $this->expectInvalid(['ssl_mode' => 'off', 'ssl_ca' => self::$ca], "contradicts");
    }

    public function testMissingCaFile(): void
    {
        $this->expectInvalid(['ssl_ca' => '/nonexistent/ca.pem'], 'ssl_ca file does not exist');
    }

    public function testCertWithoutKey(): void
    {
        $this->expectInvalid(['ssl_ca' => self::$ca, 'ssl_cert' => self::$cert], 'must be set together');
    }

    public function testSocketWithTls(): void
    {
        $this->expectInvalid(['socket' => '/run/mysqld/mysqld.sock', 'ssl_mode' => 'required'], 'Unix socket');
    }

    public function testInvalidTimeouts(): void
    {
        $this->expectInvalid(['connect_timeout' => 0], 'at least 1 second');
        $this->expectInvalid(['connect_timeout' => 1.5], 'whole number');
        $this->expectInvalid(['read_timeout' => 'abc'], 'whole number');
    }

    public function testTimeoutsAreApplied(): void
    {
        $db = $this->make(['connect_timeout' => '3', 'read_timeout' => 7]);
        $this->assertSame(3, $this->settings($db)['connect_timeout']);
        $this->assertSame(7, $this->settings($db)['read_timeout']);
        $this->assertSame(3, $this->options($db)[\PDO::ATTR_TIMEOUT]);
    }

    public function testInitCommandsNormalization(): void
    {
        $this->assertSame(["SET @a = 1"], $this->settings($this->make(['init_commands' => "SET @a = 1"]))['init_commands']);
        $this->expectInvalid(['init_commands' => ['SET @a=1', '']], 'init_commands[1]');
        $this->expectInvalid(['init_commands' => ['x' => 'SET @a=1']], 'list of strings');
    }

    // ---------------------------------------------------------------- no secrets in output

    public function testDebugInfoMasksPassword(): void
    {
        $dump = print_r($this->make([]), true);
        $this->assertStringNotContainsString('S3cr3t-Pa55', $dump);
        $this->assertStringContainsString('***', $dump);
    }

    public function testConnectionErrorHasNoSecrets(): void
    {
        // Unix socket that does not exist → immediate failure without network access
        $db = $this->make(['host' => null, 'socket' => sys_get_temp_dir() . '/pdodb-nonexistent.sock']);
        try {
            $db->rawQuery('SELECT 1');
            $this->fail('PDOException expected');
        } catch (\PDOException $e) {
            $this->assertStringContainsString("Connection 'unit' failed", $e->getMessage());
            $this->assertNull($e->getPrevious());
            $this->assertStringNotContainsString('S3cr3t-Pa55', $e->getMessage());
            $this->assertStringNotContainsString('S3cr3t-Pa55', $e->getTraceAsString());
            $this->assertStringNotContainsString('S3cr3t-Pa55', (string) $e);
        }
    }

    // ---------------------------------------------------------------- instance registry

    public function testInstanceRegistry(): void
    {
        $a = $this->make([]);
        $this->assertTrue(PDOdb::hasInstance('unit'));
        $this->assertSame($a, PDOdb::getInstance('unit'));
        $this->assertTrue(PDOdb::closeInstance('unit'));
        $this->assertFalse(PDOdb::hasInstance('unit'));
        $this->assertFalse(PDOdb::closeInstance('unit'));
    }
}
