<?php
declare(strict_types=1);

namespace decMuc\PDOdb\Tests\Integration;

use decMuc\PDOdb\PDOdb;
use decMuc\PDOdb\Tests\Support\TestEnv;
use PHPUnit\Framework\TestCase;

/**
 * Integration tests against real MariaDB/MySQL servers.
 * Configuration via environment variables – see tests/README.md. Tests whose prerequisites
 * are not configured are skipped, never silently passed.
 */
final class ConnectionIntegrationTest extends TestCase
{
    private array $instances = [];

    protected function setUp(): void
    {
        if (TestEnv::get('PDODB_TEST_HOST') === null) {
            $this->markTestSkipped('PDODB_TEST_HOST not set – integration tests skipped.');
        }
    }

    protected function tearDown(): void
    {
        TestEnv::closeAll($this->instances);
        $this->instances = [];
    }

    private function db(string $instance, array $cfg): PDOdb
    {
        $this->instances[] = $instance;
        return new PDOdb($cfg + ['instance' => $instance]);
    }

    private function requireEnv(string ...$keys): void
    {
        foreach ($keys as $k) {
            if (TestEnv::get($k) === null) {
                $this->markTestSkipped("$k not set.");
            }
        }
    }

    // ---------------------------------------------------------------- backward compatibility

    public function testExistingConfigurationWithoutNewOptions(): void
    {
        $db  = $this->db('it_legacy', TestEnv::base());
        $row = $db->rawQueryOne('SELECT 1 AS one');
        $this->assertSame(1, (int) $row['one']);
    }

    // ---------------------------------------------------------------- multiple instances

    public function testSameDatabaseNameOnTwoServers(): void
    {
        $this->requireEnv('PDODB_TEST_PLAIN_PORT');
        $a = $this->db('it_srv_a', TestEnv::base());
        $b = $this->db('it_srv_b', TestEnv::base(['port' => (int) TestEnv::get('PDODB_TEST_PLAIN_PORT')]));

        $idA = $a->rawQueryOne('SELECT @@server_id AS s, @@port AS p, DATABASE() AS d');
        $idB = $b->rawQueryOne('SELECT @@server_id AS s, @@port AS p, DATABASE() AS d');
        $this->assertSame($idA['d'], $idB['d'], 'same database name');
        $this->assertNotSame((int) $idA['p'], (int) $idB['p'], 'different servers');
        $this->assertSame($a, PDOdb::getInstance('it_srv_a'));
        $this->assertSame($b, PDOdb::getInstance('it_srv_b'));
    }

    public function testDifferentCredentialsSameDatabase(): void
    {
        $this->requireEnv('PDODB_TEST_USER2', 'PDODB_TEST_PASS2');
        $a = $this->db('it_cred_a', TestEnv::base());
        $b = $this->db('it_cred_b', TestEnv::base([
            'username' => TestEnv::get('PDODB_TEST_USER2'), 'password' => TestEnv::get('PDODB_TEST_PASS2'),
        ] + (TestEnv::file('PDODB_TEST_CA') ? ['ssl_ca' => TestEnv::file('PDODB_TEST_CA')] : [])));
        $ua = $a->rawQueryOne('SELECT CURRENT_USER() AS u')['u'];
        $ub = $b->rawQueryOne('SELECT CURRENT_USER() AS u')['u'];
        $this->assertNotSame($ua, $ub);
    }

    public function testCloseInstanceAndReplaceConfiguration(): void
    {
        $this->requireEnv('PDODB_TEST_PLAIN_PORT');
        $old = $this->db('it_swap', TestEnv::base());
        $p1  = (int) $old->rawQueryOne('SELECT @@port AS p')['p'];

        $this->assertTrue(PDOdb::closeInstance('it_swap'));
        $new = $this->db('it_swap', TestEnv::base(['port' => (int) TestEnv::get('PDODB_TEST_PLAIN_PORT')]));
        $p2  = (int) PDOdb::getInstance('it_swap')->rawQueryOne('SELECT @@port AS p')['p'];

        $this->assertNotSame($old, $new);
        $this->assertNotSame($p1, $p2);
    }

    // ---------------------------------------------------------------- init commands / reconnect

    public function testInitCommandsRunInOrder(): void
    {
        $db = $this->db('it_init', TestEnv::base(['init_commands' => [
            "SET SESSION time_zone = '+00:00'",
            "SET @pdodb_a = 1",
            "SET @pdodb_b = @pdodb_a + 1",
        ]]));
        $row = $db->rawQueryOne('SELECT @@session.time_zone AS tz, @pdodb_b AS b');
        $this->assertSame('+00:00', $row['tz']);
        $this->assertSame(2, (int) $row['b']);
    }

    public function testFailedInitCommandDiscardsConnection(): void
    {
        $db = $this->db('it_initfail', TestEnv::base(['init_commands' => [
            "SET @ok = 1",
            "SET SESSION pdodb_no_such_variable = 1",
        ]]));
        try {
            $db->rawQueryOne('SELECT 1');
            $this->fail('PDOException expected');
        } catch (\PDOException $e) {
            $this->assertStringContainsString('Init command #1 failed', $e->getMessage());
        }
        // no half-initialized connection was stored: the next call fails again instead of using it
        $this->expectException(\PDOException::class);
        $db->rawQueryOne('SELECT 1');
    }

    public function testReconnectRunsInitCommandsAgain(): void
    {
        $db = $this->db('it_reconnect', TestEnv::base(['init_commands' => ["SET @pdodb_init = 42"]]));
        $c1 = (int) $db->rawQueryOne('SELECT CONNECTION_ID() AS c')['c'];
        $db->rawQuery('SET @pdodb_init = 0');

        $db->reconnect();

        $row = $db->rawQueryOne('SELECT CONNECTION_ID() AS c, @pdodb_init AS v');
        $this->assertNotSame($c1, (int) $row['c'], 'new server connection');
        $this->assertSame(42, (int) $row['v'], 'init commands executed again');
    }

    public function testReconnectRefusedDuringTransaction(): void
    {
        $db = $this->db('it_reconnect_tx', TestEnv::base());
        $db->startTransaction();
        try {
            $this->expectException(\LogicException::class);
            $db->reconnect();
        } finally {
            $db->rollback();
        }
    }

    // ---------------------------------------------------------------- timeouts

    public function testReadTimeoutOnSilentServer(): void
    {
        // A listening socket that never accepts: the kernel completes the TCP handshake,
        // but the MySQL greeting never arrives – connect_timeout alone would not help here.
        $server = @stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
        if (!$server) {
            $this->markTestSkipped("cannot open local socket: $errstr");
        }
        $port = (int) substr(strrchr(stream_socket_get_name($server, false), ':'), 1);

        $db = $this->db('it_readtimeout', [
            'host' => '127.0.0.1', 'port' => $port, 'username' => 'x', 'password' => 'y', 'db' => 'x',
            'connect_timeout' => 2, 'read_timeout' => 2,
        ]);
        $before = ini_get('mysqlnd.net_read_timeout');
        $t = microtime(true);
        try {
            $db->rawQuery('SELECT 1');
            $this->fail('PDOException expected');
        } catch (\PDOException $e) {
            $elapsed = microtime(true) - $t;
            $this->assertLessThan(6, $elapsed, 'read_timeout must bound the handshake');
            $this->assertGreaterThanOrEqual(1.5, $elapsed);
        } finally {
            fclose($server);
        }
        $this->assertSame($before, ini_get('mysqlnd.net_read_timeout'), 'global ini value restored');
    }

    public function testConnectTimeoutOnUnreachableHost(): void
    {
        // needs a host:port whose packets are dropped (e.g. firewall DROP rule) – see README
        $this->requireEnv('PDODB_TEST_BLACKHOLE');
        [$host, $port] = explode(':', TestEnv::get('PDODB_TEST_BLACKHOLE')) + [1 => '3306'];
        $db = $this->db('it_connecttimeout', [
            'host' => $host, 'port' => (int) $port, 'username' => 'x', 'password' => 'y', 'db' => 'x',
            'connect_timeout' => 2,
        ]);
        $t = microtime(true);
        try {
            $db->rawQuery('SELECT 1');
            $this->fail('PDOException expected');
        } catch (\PDOException) {
            $this->assertLessThan(4, microtime(true) - $t);
        }
    }

    // ---------------------------------------------------------------- TLS

    public function testTlsVerify(): void
    {
        $this->requireEnv('PDODB_TEST_CA');
        $db = $this->db('it_tls_verify', TestEnv::base(['ssl_mode' => 'verify', 'ssl_ca' => TestEnv::file('PDODB_TEST_CA')]));
        $s  = $db->getTlsStatus();
        $this->assertTrue($s['encrypted']);
        $this->assertSame('verify', $s['mode']);
        $this->assertNotNull($s['cipher']);
    }

    public function testTlsRequiredWithoutCa(): void
    {
        $this->requireEnv('PDODB_TEST_CA'); // marks the primary server as TLS-capable
        $db = $this->db('it_tls_required', TestEnv::base(['ssl_mode' => 'required']));
        $this->assertTrue($db->getTlsStatus()['encrypted']);
    }

    public function testFailedCertificateVerification(): void
    {
        $this->requireEnv('PDODB_TEST_WRONG_CA');
        $db = $this->db('it_tls_wrongca', TestEnv::base(['ssl_mode' => 'verify', 'ssl_ca' => TestEnv::file('PDODB_TEST_WRONG_CA')]));
        $this->expectException(\PDOException::class);
        $db->rawQuery('SELECT 1');
    }

    public function testHostNameMismatchIsRejected(): void
    {
        // host alias that resolves to the server but is not in the certificate's CN/SAN
        $this->requireEnv('PDODB_TEST_CA', 'PDODB_TEST_MISMATCH_HOST');
        $db = $this->db('it_tls_mismatch', TestEnv::base([
            'host' => TestEnv::get('PDODB_TEST_MISMATCH_HOST'), 'ssl_mode' => 'verify', 'ssl_ca' => TestEnv::file('PDODB_TEST_CA'),
        ]));
        $this->expectException(\PDOException::class);
        $db->rawQuery('SELECT 1');
    }

    public function testUnencryptedConnectionRefusedWhenTlsRequired(): void
    {
        // PDODB_TEST_PLAIN_PORT: a server WITHOUT TLS support
        $this->requireEnv('PDODB_TEST_PLAIN_PORT');
        foreach (['required' => [], 'verify' => ['ssl_ca' => TestEnv::file('PDODB_TEST_CA')]] as $mode => $extra) {
            if ($mode === 'verify' && $extra['ssl_ca'] === null) {
                continue;
            }
            $db = $this->db("it_tls_plain_$mode", TestEnv::base([
                'port' => (int) TestEnv::get('PDODB_TEST_PLAIN_PORT'), 'ssl_mode' => $mode,
            ] + $extra));
            try {
                $db->rawQuery('SELECT 1');
                $this->fail("ssl_mode $mode must not connect without TLS");
            } catch (\PDOException $e) {
                $this->assertStringNotContainsString((string) TestEnv::get('PDODB_TEST_PASS'), $e->getMessage());
            }
        }
        // control: the same server is reachable without TLS requirement
        $plain = $this->db('it_tls_plain_off', TestEnv::base(['port' => (int) TestEnv::get('PDODB_TEST_PLAIN_PORT')]));
        $this->assertFalse($plain->getTlsStatus()['encrypted']);
    }

    public function testClientCertificate(): void
    {
        $this->requireEnv('PDODB_TEST_CA', 'PDODB_TEST_CLIENT_CERT', 'PDODB_TEST_CLIENT_KEY', 'PDODB_TEST_X509_USER', 'PDODB_TEST_X509_PASS');
        $cfg = TestEnv::base([
            'username' => TestEnv::get('PDODB_TEST_X509_USER'), 'password' => TestEnv::get('PDODB_TEST_X509_PASS'),
            'ssl_mode' => 'verify', 'ssl_ca' => TestEnv::file('PDODB_TEST_CA'),
        ]);
        $ok = $this->db('it_x509_ok', $cfg + [
            'ssl_cert' => TestEnv::file('PDODB_TEST_CLIENT_CERT'), 'ssl_key' => TestEnv::file('PDODB_TEST_CLIENT_KEY'),
        ]);
        $this->assertTrue($ok->getTlsStatus()['encrypted']);

        $without = $this->db('it_x509_missing', $cfg);
        $this->expectException(\PDOException::class);
        $without->rawQuery('SELECT 1');
    }

    public function testTlsCheckRunsAgainOnReconnect(): void
    {
        $this->requireEnv('PDODB_TEST_CA');
        $db = $this->db('it_tls_reconnect', TestEnv::base(['ssl_mode' => 'verify', 'ssl_ca' => TestEnv::file('PDODB_TEST_CA')]));
        $this->assertTrue($db->getTlsStatus()['encrypted']);
        $db->reconnect();
        $this->assertTrue($db->getTlsStatus()['encrypted']);
    }

    // ---------------------------------------------------------------- 1.6.0 review: isolation & release

    public function testReadTimeoutsAreIsolatedPerConnection(): void
    {
        $before = ini_get('mysqlnd.net_read_timeout');
        $short  = $this->db('it_rt_short', TestEnv::base(['read_timeout' => 2]));
        $long   = $this->db('it_rt_long', TestEnv::base(['read_timeout' => 10]));
        $none   = $this->db('it_rt_none', TestEnv::base());
        // connect in mixed order
        $long->rawQuery('SELECT 1');
        $short->rawQuery('SELECT 1');
        $none->rawQuery('SELECT 1');
        $this->assertSame($before, ini_get('mysqlnd.net_read_timeout'));

        $t = microtime(true);
        try {
            $short->rawQuery('SELECT SLEEP(4)');
            $this->fail('short read_timeout must abort');
        } catch (\PDOException) {
            $this->assertLessThan(3.5, microtime(true) - $t);
        }
        $this->assertSame(1, count($long->rawQuery('SELECT SLEEP(4) AS s')), 'long read_timeout unaffected');
        $this->assertSame(1, count($none->rawQuery('SELECT SLEEP(4) AS s')), 'default unaffected');
    }

    public function testNoCredentialsSentWhenServerOffersNoTls(): void
    {
        $dir     = sys_get_temp_dir() . '/pdodb-fake-' . getmypid();
        @mkdir($dir);
        $portF   = "$dir/port";
        $capture = "$dir/capture";
        @unlink($portF);
        $proc = proc_open(
            [PHP_BINARY, __DIR__ . '/../Support/fake_nossl_server.php', $portF, $capture, '3'],
            [1 => ['file', '/dev/null', 'w'], 2 => ['file', '/dev/null', 'w']],
            $pipes
        );
        for ($i = 0; $i < 50 && !is_file($portF); $i++) {
            usleep(100000);
        }
        if (!is_file($portF)) {
            proc_terminate($proc);
            $this->markTestSkipped('fake server did not start');
        }
        $port = (int) file_get_contents($portF);
        $cfg  = ['host' => '127.0.0.1', 'port' => $port, 'username' => 'MARKERUSER', 'password' => 'MARKERPASS', 'db' => 'x'];

        $modes = ['required' => []];
        if (TestEnv::file('PDODB_TEST_CA')) {
            $modes['verify'] = ['ssl_ca' => TestEnv::file('PDODB_TEST_CA')];
        }
        foreach ($modes as $mode => $extra) {
            try {
                $this->db("it_fake_$mode", $cfg + ['ssl_mode' => $mode] + $extra)->rawQuery('SELECT 1');
                $this->fail("$mode connected to a server without TLS");
            } catch (\PDOException) {
            }
        }
        // control: without TLS requirement the client DOES send the user name – proves the capture works
        try {
            $this->db('it_fake_off', ['username' => 'CONTROLUSER'] + $cfg)->rawQuery('SELECT 1');
        } catch (\PDOException) {
        }
        proc_close($proc);

        $bytes = (string) @file_get_contents($capture);
        $this->assertStringNotContainsString('MARKERUSER', $bytes, 'no handshake response sent with TLS required');
        $this->assertStringNotContainsString('MARKERPASS', $bytes);
        $this->assertStringContainsString('CONTROLUSER', $bytes, 'control: capture works');
        array_map('unlink', glob("$dir/*") ?: []);
        @rmdir($dir);
    }

    public function testCloseInstanceReleasesServerConnection(): void
    {
        $this->requireEnv('PDODB_TEST_USER2', 'PDODB_TEST_PASS2');
        $monitor = new \PDO(
            'mysql:host=' . TestEnv::get('PDODB_TEST_HOST') . ';port=' . TestEnv::get('PDODB_TEST_PORT'),
            TestEnv::get('PDODB_TEST_USER'), TestEnv::get('PDODB_TEST_PASS')
        );
        $user  = TestEnv::get('PDODB_TEST_USER2');
        $count = static function () use ($monitor, $user): int {
            usleep(200000);
            $st = $monitor->prepare('SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE USER = ?');
            $st->execute([$user]);
            return (int) $st->fetchColumn();
        };
        $cfg = TestEnv::base(['username' => $user, 'password' => TestEnv::get('PDODB_TEST_PASS2')]
            + (TestEnv::file('PDODB_TEST_CA') ? ['ssl_ca' => TestEnv::file('PDODB_TEST_CA')] : []));
        $start = $count();

        $db = $this->db('it_close', $cfg);
        $db->rawQuery('SELECT 1');
        $db->reconnect();                       // sets the direct handle as well
        $db->rawQuery('SELECT 1');
        $this->assertSame($start + 1, $count());

        $this->assertTrue(PDOdb::closeInstance('it_close'));
        $this->assertSame($start, $count(), 'server connection closed');

        $r = new \ReflectionClass(PDOdb::class);
        foreach (['_pdo' => [], 'pdo' => null] as $prop => $expected) {
            $p = $r->getProperty($prop);
            $p->setAccessible(true);
            $this->assertSame($expected, $p->getValue($db), "$prop released");
        }
        $cc = $r->getProperty('_columnCache');
        $cc->setAccessible(true);
        $this->assertSame([], array_filter(array_keys($cc->getValue($db)), fn($k) => str_starts_with($k, 'it_close|')));

        // a failed init must not leave a server connection behind either
        $bad = $this->db('it_close_bad', $cfg + ['init_commands' => ['SET SESSION pdodb_no_such_variable = 1']]);
        for ($i = 0; $i < 3; $i++) {
            try {
                $bad->rawQuery('SELECT 1');
            } catch (\PDOException) {
            }
        }
        $this->assertSame($start, $count(), 'discarded connections are closed');
    }

    public function testCloseInstanceRefusedDuringTransaction(): void
    {
        $db = $this->db('it_close_tx', TestEnv::base());
        $db->startTransaction();
        try {
            PDOdb::closeInstance('it_close_tx');
            $this->fail('LogicException expected');
        } catch (\LogicException) {
            $this->assertTrue(PDOdb::hasInstance('it_close_tx'));
        } finally {
            $db->rollback();
        }
    }
}
