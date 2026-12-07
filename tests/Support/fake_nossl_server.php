<?php
declare(strict_types=1);

/**
 * Minimal MySQL server stand-in for tests: sends a protocol-10 handshake WITHOUT the CLIENT_SSL capability
 * (like a server without TLS, or a man-in-the-middle stripping TLS), records every byte the client sends
 * and never authenticates anyone.
 *
 * Usage: php fake_nossl_server.php <port-file> <capture-file> <connections>
 * Writes the chosen port to <port-file> once it listens.
 */

[$_, $portFile, $captureFile, $connections] = $argv + [null, null, null, '1'];

$server = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
if (!$server) {
    fwrite(STDERR, "listen failed: $errstr\n");
    exit(1);
}
$port = (int) substr(strrchr(stream_socket_get_name($server, false), ':'), 1);
file_put_contents($portFile, (string) $port);

$capLow  = 0xF7FF & ~0x0800;          // all lower capabilities except CLIENT_SSL (0x0800)
$capHigh = 0x0008;                    // CLIENT_PLUGIN_AUTH
$payload = "\x0a" . "5.5.5-10.11.0-fake\0"
    . pack('V', 1)
    . "abcdefgh\0"
    . pack('v', $capLow)
    . "\x2d"
    . pack('v', 0x0002)
    . pack('v', $capHigh)
    . chr(21)
    . str_repeat("\0", 10)
    . "ijklmnopqrst\0"
    . "mysql_native_password\0";
$packet = substr(pack('V', strlen($payload)), 0, 3) . "\0" . $payload;

$out = fopen($captureFile, 'wb');
for ($i = 0; $i < (int) $connections; $i++) {
    $c = @stream_socket_accept($server, 15);
    if (!$c) {
        break;
    }
    fwrite($c, $packet);
    stream_set_timeout($c, 2);
    while (!feof($c)) {
        $d = fread($c, 8192);
        if ($d === '' || $d === false) {
            $meta = stream_get_meta_data($c);
            if ($meta['timed_out'] || feof($c)) {
                break;
            }
            continue;
        }
        fwrite($out, $d);
        fflush($out);
        // answer anything with an error packet so the client stops
        $err = "\xff" . pack('v', 1045) . "#28000" . "denied";
        fwrite($c, substr(pack('V', strlen($err)), 0, 3) . "\x02" . $err);
    }
    fclose($c);
}
fclose($out);
