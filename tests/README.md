# PDOdb tests

```
tests/
  bootstrap.php                          loads src/PDOdb.php (or vendor/autoload.php)
  Support/TestEnv.php                    reads the integration configuration from environment variables
  Unit/ConnectionConfigTest.php          no database: option validation, PDO options, masking, instance registry
  Integration/ConnectionIntegrationTest.php   real servers: TLS, timeouts, init commands, multiple instances
examples/testrun.php                     existing functional suite (HTML) for the query builder – run before every release
```

## Running

```bash
phpunit --testsuite unit          # no database needed
phpunit                           # unit + integration (integration is skipped without PDODB_TEST_HOST)
```

PHPUnit 9.6 or 10.x.

## Integration configuration (environment variables)

Each test checks its own prerequisites and is **skipped** (never silently passed) if they are missing.

| Variable | Used for |
|---|---|
| `PDODB_TEST_HOST`, `PDODB_TEST_PORT`, `PDODB_TEST_USER`, `PDODB_TEST_PASS`, `PDODB_TEST_DB` | primary server (TLS-capable) |
| `PDODB_TEST_CA` | CA of the primary server's certificate (enables the TLS tests) |
| `PDODB_TEST_WRONG_CA` | an unrelated CA → certificate verification must fail |
| `PDODB_TEST_MISMATCH_HOST` | host name that reaches the primary server but is not in its certificate (e.g. `/etc/hosts` alias) |
| `PDODB_TEST_CLIENT_CERT`, `PDODB_TEST_CLIENT_KEY`, `PDODB_TEST_X509_USER`, `PDODB_TEST_X509_PASS` | user created `REQUIRE X509` |
| `PDODB_TEST_USER2`, `PDODB_TEST_PASS2` | second user with access to the same database |
| `PDODB_TEST_PLAIN_PORT` | second server on the same host **without TLS** and with the same database name |
| `PDODB_TEST_BLACKHOLE` | `host:port` whose packets are dropped (e.g. `iptables -A INPUT -p tcp --dport 3398 -j DROP`) |

## Reference setup (MariaDB, used for the 1.6.0 release)

Two MariaDB instances on one machine: `3307` with TLS, `3308` without TLS (`skip-ssl`), both with database `pdo`.

```bash
# certificates: CA, server (CN=localhost, SAN DNS:localhost IP:127.0.0.1), client, unrelated CA
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=PDOdb Test CA" -keyout ca.key -out ca.pem
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=Wrong CA" -keyout wrong-ca.key -out wrong-ca.pem
printf "subjectAltName=DNS:localhost,IP:127.0.0.1\n" > san.ext
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 -extfile san.ext -out server.pem
openssl req -newkey rsa:2048 -nodes -subj "/CN=pdodb-client" -keyout client.key -out client.csr
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 -out client.pem

# server 3307: ssl-ca / ssl-cert / ssl-key in my.cnf;  server 3308: skip-ssl
# users (on 3307):
#   CREATE USER 'pdo'@'%' IDENTIFIED BY '…';       GRANT ALL ON pdo.* TO 'pdo'@'%';
#   CREATE USER 'pdo2'@'%' IDENTIFIED BY '…';      GRANT ALL ON pdo.* TO 'pdo2'@'%';
#   CREATE USER 'x509user'@'%' IDENTIFIED BY '…' REQUIRE X509;  GRANT ALL ON pdo.* TO 'x509user'@'%';
# remove anonymous users, otherwise ''@'localhost' shadows '%' accounts:
#   DELETE FROM mysql.global_priv WHERE User=''; FLUSH PRIVILEGES;
echo "127.0.0.1 db-wrongname" >> /etc/hosts

export PDODB_TEST_HOST=127.0.0.1 PDODB_TEST_PORT=3307 PDODB_TEST_USER=pdo PDODB_TEST_PASS=… PDODB_TEST_DB=pdo \
       PDODB_TEST_PLAIN_PORT=3308 PDODB_TEST_USER2=pdo2 PDODB_TEST_PASS2=… \
       PDODB_TEST_CA=$PWD/ca.pem PDODB_TEST_WRONG_CA=$PWD/wrong-ca.pem PDODB_TEST_MISMATCH_HOST=db-wrongname \
       PDODB_TEST_CLIENT_CERT=$PWD/client.pem PDODB_TEST_CLIENT_KEY=$PWD/client.key \
       PDODB_TEST_X509_USER=x509user PDODB_TEST_X509_PASS=… PDODB_TEST_BLACKHOLE=127.0.0.1:3398
phpunit
```

Never point the integration tests at a production server: they create connections with deliberately wrong settings
and set session variables, but they do not create or drop tables.
