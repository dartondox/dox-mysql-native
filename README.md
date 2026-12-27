# dox_mysql_native

MySQL and MariaDB client in pure Dart, on the sockets of `dox_io`. It is the default MySQL driver of the Dox ORM.

[![pub package](https://img.shields.io/pub/v/dox_mysql_native.svg)](https://pub.dev/packages/dox_mysql_native)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/dartondox/dox-mysql-native/blob/main/LICENSE)

Part of [Dox](https://dartondox.dev), a web backend framework for Dart.
Source code: [github.com/dartondox/dox-mysql-native](https://github.com/dartondox/dox-mysql-native).

## Install

You usually do not add this package. `dox_orm` depends on it and uses it by default.
Add it only to use the pool without the ORM:

```bash
dart pub add dox_mysql_native
```

To see what is ready and what may still change, read [Status and roadmap](https://dartondox.dev/latest/concepts/status-and-roadmap/).

## How it works

- All the code of the driver is Dart. The sockets are those of the `dox_io` package, which calls the operating system through `dart:ffi`.
- The driver has no native library of its own, and no build hook. You do not need Rust or a C compiler.
- The MySQL work of each isolate runs on the thread of that isolate. There is no extra thread in between.
- The pool is for the whole process. Isolates that open the same settings share it, and `maxConnections` counts for all of them. A connection that one isolate does not use goes to an isolate that waits, and busy isolates get a fair share each.
- One isolate of the process, the keeper, opens and closes the sockets.
- Many queries go down one connection at once (pipelining). The server answers them in order.
- Your models and queries stay in Dart. You do not change any config.
- Errors are `MysqlException`, with `message`, `code` and `sqlState`. For a server error, `code` is the MySQL error number (eg. 1062 for a duplicate key) and `sqlState` is the 5 character SQLSTATE. For other errors both are null.
- Works with MySQL 8.4 (`caching_sha2_password` login) and MariaDB 11.
- `JSON` columns come back decoded, and TEXT columns come back as a `String`. See [JSON on MariaDB](#json-on-mariadb).

## Use it

```dart
import 'package:dox_mysql_native/dox_mysql_native.dart';

void main() async {
  MysqlNativePool pool = MysqlNativePool.open(
    host: 'localhost',
    user: 'root',
    password: 'password',
    database: 'app',
  );
  MysqlNativeResult result = await pool.query(
    'SELECT id, name FROM users WHERE id = ?',
    parameters: <Object?>[1],
  );
  print(result.rows); // [{id: 1, name: Ada}]
}
```

### Faster rows

`queryRows` and `streamRows` are `query` and `stream` with faster rows. Use them when your code reads each row one time, for example to make an object from it. The Dox ORM makes its models with them. They are extension methods, and they do not call `query` or `stream`.

```dart
MysqlNativeRows result = await pool.queryRows('SELECT id, name FROM users');
for (MysqlNativeRow row in result.rows) {
  print(row['name']);
}
```

- A `MysqlNativeRow` is a `Map<String, dynamic>`. All rows of a query share one column index, so a row is faster to make and smaller than a plain map.
- It acts like a normal map. You can change it, and the other rows do not change.
- It is not a `LinkedHashMap`, so Dart cannot send it to an isolate of another isolate group (`Isolate.spawnUri`). `Map.of(row)` gives a plain map. The rows of `query` and `stream` are plain maps.

### JSON on MariaDB

MariaDB keeps a `JSON` column as LONGTEXT. MariaDB 10.5.2 and newer mark the JSON columns of a result, and the driver decodes only those columns. A plain TEXT column always gives a `String`, also when its text is `[]` or `{"a":1}`.

- The server marks columns of the type `JSON`, TEXT columns with a `JSON_VALID` check of their own, and the results of most JSON functions.
- The mark comes from the `json_valid` check of the column. A `JSON` column that a MariaDB before 10.4.3 made has no such check, also after an upgrade of the server. A `JSON` column with a different `CHECK` has none too. They give a `String`. To add the check, use `ALTER TABLE t MODIFY c JSON`. Write the `NULL`, `DEFAULT` and `COMMENT` parts of the column again in that statement.
- The server does not mark some expressions, for example `COALESCE(j, '{}')`, `JSON_UNQUOTE(...)` and `CAST(j AS CHAR)`. They give a `String`. Use `jsonDecode()` on it.
- In a marked column, the driver decodes objects and arrays. Other JSON values, for example `5` or `"a"`, stay text. MySQL gives them decoded.
- A marked VARCHAR stays text. An example is the result of `JSON_OBJECT('a', 1)`, which is short.
- MariaDB before 10.5.2 does not send the marks. Some proxies also do not send them. Then the driver decodes each TEXT value that is a JSON object or array, also in a plain TEXT column.

### Pool settings

All are optional. The defaults keep the old behavior.

- `requestTimeout` (default 300 s): the longest wait for one request (a free connection, the connect and the query). Over it the request fails, and its connection is closed. A transaction with no request for this long is rolled back.
- `maxConnectionAge` (default none): close a connection older than this, once it has no query.
- `idleTimeout` (default 12 hours): close a connection with no traffic for this long, once it has no query.

- `serverKill` (default true): stop a cancelled or timed out query on the server, with `KILL QUERY` or `KILL` sent on a new connection. URL option `server_kill`.

A connection that runs a query is never closed by these.

The KILL goes on a new connection. That connection goes only to the address of the query's connection. Before the KILL, the driver checks that it reached the same server (`@@server_uuid`, on MariaDB the hostname, port and server_id). If not, no KILL is sent and a warning is printed. Two servers with the same `server_uuid` (eg. a copied data folder), or on MariaDB the same hostname, port and server_id, still look like one server. Behind a proxy that has its own connection ids (eg. ProxySQL), set `serverKill: false`. Then a cancelled query fails at once in Dart but runs to its end on the server, and a timed out query only has its socket closed. The KILL connection also counts for `max_user_connections`. A KILL that fails (eg. no free connection) prints a warning on stderr.

### Cancel a query

```dart
MysqlCancelToken token = MysqlCancelToken();
Future<MysqlNativeResult> slow = pool.query('SELECT SLEEP(10)', cancelToken: token);
token.cancel(); // slow fails with MysqlQueryCancelledException
```

- `query`, `execute` and `stream` take `cancelToken`.
- Not started yet: it does not run. Running: the driver sends `KILL QUERY` on a new connection, so the server stops it (see `serverKill` above). Ended already: nothing changes.
- In a transaction, the next queries wait until the KILL has its answer, so it can only stop the cancelled query.
- When more queries wait on the same connection, the cancelled one runs to its end instead, and its rows are dropped. A late `KILL QUERY` could stop the next query, so it is not sent then.
- A connection that got a `KILL QUERY` takes no new query, and closes once it has none. Inside a transaction it stays, and the transaction goes on.

### Stream rows

```dart
await for (MysqlNativeResult chunk in pool.stream('SELECT * FROM logs', chunkSize: 1000)) {
  print(chunk.rows.length); // up to 1000
}
```

- Each event is a chunk of up to `chunkSize` rows, with the same columns and rows as `query`.
- Rows are read from the server as they come. At most 2 chunks are in memory: the chunk that your listener has, and the next one. A paused listener stops the reading, so a big result does not fill the memory.
- Cancel the subscription (eg. `break` in `await for`) to stop the query. It is stopped with `KILL QUERY`, the rows that are still on the way are dropped, and the connection is closed.
- Outside a transaction, a stream gets a connection of its own. Pass `transaction:` to stream inside a transaction.
- The server stops a connection whose client does not read for `net_write_timeout` (60 s by default). Do not pause a stream for longer.

## TLS

`secure: true` in `MysqlNativePool.open()` turns on TLS (`require_ssl=true` in a URL). The driver does a check of the server certificate and of the host name.

- `sslRootCert` (`ssl_ca` in a URL) is the path of a PEM file with more CA certificates to trust, eg. a private CA. The Mozilla roots stay trusted, unless `built_in_roots=false`.
- A file that is missing, or that is not a valid PEM file, throws an `ArgumentError` that names the file.
- `verifyCertificate: false` stops the check. Use it only for a self-signed certificate in development.

TLS uses the TLS library of `dox_io` (`libdox_tls`). The build hook of `dox_io` gets that library, with no step from you. Read the [dox_io README](https://pub.dev/packages/dox_io) for the sources that the hook uses.
The login with `caching_sha2_password` without TLS uses the same library, to encrypt the password with the RSA key of the server.

## Build your program

- `dart run` and `dart test` operate as usual.
- For a release, use `dart build cli`. It writes the program into `build/cli/<system>/bundle/bin/` and the native libraries (TLS, text and JSON) into `build/cli/<system>/bundle/lib/`. Keep the `bin` folder and the `lib` folder together.
- `dart compile exe` and `dart compile aot-snapshot` do not build a program that uses this package. `dox_io` and `dox_convert` have a build hook, and Dart stops with this message: `'dart compile' does not support build hooks, use 'dart build' instead.`

## Features

- Many queries go to the server in one write. The driver reads many results in one read.
- Each connection keeps a prepared statement cache (`statementCacheSize`, 32 by default). Over it, the statement used longest ago is closed. The same SQL with other param types (eg. a number, then a string) is a separate statement.
- TLS (`secure: true`), with a check of the certificate and of the host name. The login works with `caching_sha2_password` (also without TLS: the password goes RSA encrypted) and `mysql_native_password`.
- A request waits at most `requestTimeout` (300 s by default). A transaction that gets no request for that long is rolled back.
- `insertId` and `affectedRows` on each result.
- Transactions: `pool.begin()`, `pool.commit(tx)`, `pool.rollback(tx)`.
- Parameters as a list for `?`, or a map for `@name`.
- Not yet: the `sha256_password` login.

## URL options

`MysqlNativePool.fromUrl()` takes the URL options that mysql_async took, so old URLs still work.

These work like before: `pool_max`, `pool_min`, `stmt_cache_size`, `conn_ttl` (close a connection with no traffic for this many seconds), `wait_timeout` (the same, when `conn_ttl` is not set), `inactive_connection_ttl` (close idle connections over `pool_min`), `abs_conn_ttl` and `abs_conn_ttl_jitter` (close a connection after this age, once it has no query), `reset_connection` (on by default: reset the session when a connection has no query left), `tcp_keepalive` (milliseconds, rounded up to full seconds), `socket`, `require_ssl`, `verify_ca`, `verify_identity`, `built_in_roots`, `client_found_rows`, `tcp_nodelay` and `enable_cleartext_plugin`.
`server_kill` is new: `serverKill` (true by default).
`request_timeout_ms` is new: `requestTimeout` in milliseconds (300000 by default).
`ssl_ca` is new: the path of a PEM file with more CA certificates to trust, eg. a private CA. The Mozilla roots stay trusted, unless `built_in_roots=false`. In `MysqlNativePool.open()` it is `sslRootCert`.
`MysqlNativePool.open()` sets `reset_connection=false`, so the prepared statements stay.

These are accepted and do nothing:

- `compression`: the compressed protocol is not built. Queries work the same, only with more bytes on the network.
- `prefer_socket`: mysql_async switched a local TCP connection to the Unix socket of the server. Use `socket` to pick the socket yourself.
- `ttl_check_interval`: the ttl checks run at the exact time, so no interval is needed.
- `max_allowed_packet`: only a check on the client side. The server still checks its own limit.
- `secure_auth`: the old (pre 4.1) login is never used.

An unknown option is an error.

## Fuzzing

The code that reads bytes from the server has fuzz targets in `fuzz/`. One file is one target. CI runs each target for a pull request that changes `lib/` or `fuzz/`.

- `replies`: a server on a loopback port sends changed bytes as the answers to the requests of a connection. The input has some requests: queries, queries with fast rows, prepared statements, streams, `execute` calls and transactions. Each request must end with a result or with a `MysqlException`. No other error is permitted. The bytes all at once and the bytes in small pieces must give the same result. The values of the rows go through the decoders.
- `login`: the same server sends changed bytes from the first packet of a connection: the greeting, a switch of the login plugin, the two paths of `caching_sha2_password`, the RSA key, errors, and the name of the server. The checks are those of `replies`.
- `values`: the code that makes Dart values from columns and rows, in the text format and in the binary format, with the [covfuzz](https://pub.dev/packages/covfuzz) package. The target also reads the input as a column definition. A row gives values or a `MysqlException`. JSON and text values must be the same as from the Dart decoders. Values that the target writes as a server does must come back the same, and a row that is cut must be an error.
- `packets`: the code that finds the packets in the bytes, also with covfuzz. The bytes in pieces must give the same packets as the bytes all at once. Lengths never read after the end. A packet that the driver writes must come back the same, also when its payload is in parts.

To run one target locally:

```sh
dart run fuzz/replies.dart
dart run fuzz/login.dart
dart run --enable-vm-service=0 --no-pause-isolates-on-exit fuzz/values.dart
dart run --enable-vm-service=0 --no-pause-isolates-on-exit fuzz/packets.dart
```

- The first argument is the random seed. The default is the time. The second argument is the run time in seconds. The default is 60.
- The seeds are the files in `fuzz/corpus/<target>/`. The files with `real_` in their names are the bytes of a MySQL 8.4 server or of a MariaDB 11 server. Each target runs its seeds first. Commit a new seed there only when it is useful.
- Before a run, each target makes sure that a good seed gives its rows or its packets. Thus a target that reads nothing fails.
- The `replies` input is: one byte for the piece size, one byte for the request count (bit 7: the server is MariaDB, bits 6 and 7: it also marks its JSON columns), one byte for each request, then the server bytes. The `login` input is: one byte for the piece size, one byte for the count of queries, then the server bytes.
- In the `packets` target, a full part of a packet has 1024 bytes (the real size is 0xFFFFFF). Thus small inputs get to the code that joins the parts.
- A failure stops the run. The log shows the input, a smaller input and the random seed. The inputs are in `fuzz/artifacts/<target>/`.
- To log each new type of failure and then continue, set `FUZZ_KEEP_GOING=1` (`replies` and `login`).
- When a target fails, add its input to the unit tests with the fix (`test/bad_server_test.dart`).

## Documentation

- [MySQL driver](https://dartondox.dev/latest/database/mysql-native/)
- [API reference](https://pub.dev/documentation/dox_mysql_native/latest/)

## License

MIT. See [LICENSE](https://github.com/dartondox/dox-mysql-native/blob/main/LICENSE).
