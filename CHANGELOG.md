## 3.3.0-alpha.2

- Fix: after the error `Got a packet bigger than 'max_allowed_packet' bytes`, the next request could fail with `the server closed the connection`. The server closes the connection after this error. Now the pool does not give that connection to a new request. This applies to all errors with the SQL state `08S01`. A request that already waits on the same connection can still fail.
- Faster: a text of 64 bytes or more, and JSON that is not simple, use the code of `dox_convert`. This applies to results and to parameters. Text in a result that is not ASCII uses it from 32 bytes. Shorter text uses the same code as before.
- This package now depends on `dox_convert`.
- Changed: on MariaDB 10.5.2 or newer, a plain TEXT column always gives a `String`, as on MySQL. This applies also to raw queries.
  - Before, the driver decoded each TEXT value that was a JSON object or array. Thus a text like `[]` or `{"a":1}` gave a `List` or a `Map`. A model with a `String` field then failed.
  - Now the driver decodes only the columns that the server marks as JSON: columns of the type `JSON`, and TEXT columns with a `JSON_VALID` check of their own.
  - CAUTION: a `JSON` column that a MariaDB before 10.4.3 made has no such check, also after an upgrade of the server. It gives text now. A `JSON` column with a different `CHECK` also gives text. To find these columns, use `SHOW CREATE TABLE t`. If the column has no `json_valid` check, use `ALTER TABLE t MODIFY c JSON`. Write the `NULL`, `DEFAULT` and `COMMENT` parts of the column again in that statement.
  - The server also marks the result of most JSON functions, for example `JSON_EXTRACT` and `JSON_ARRAYAGG`. A `JSON` column in a view, a subquery or a `UNION` of JSON columns keeps its mark.
  - These results are now text: `CAST(j AS CHAR)`, `CONCAT(j)`, `GROUP_CONCAT(j)`, `JSON_UNQUOTE`, `JSON_VALUE` and `JSON_KEYS`. `COALESCE(j, '{}')`, `IFNULL(j, '[]')` and a `UNION` of a JSON column with a TEXT column are also text.
  - These results are also text now: user variables, `JSON` variables of a procedure, stored functions that return `JSON`, and `JSON` columns of `JSON_TABLE`.
  - `CREATE TABLE ... AS SELECT` does not always keep the `JSON` type. If the new column is LONGTEXT with no check, it gives text.
  - To get the old result, use `jsonDecode()` on the text, or change the column to the type `JSON`.
  - An older MariaDB server, or a proxy that does not send the marks, gives the same results as before.

## 3.3.0-alpha.1

- The engine is now Dart. Before, it was a Rust library. The sockets and the pool are those of the `dox_io` package. The API does not change.
- This package has no native library and no build hook. There is no download, and you do not need Rust. The user defines `lib_path` and `skip` of `dox_mysql_native` have no effect now. TLS uses the library of `dox_io`, which the build hook of `dox_io` gets.
- As before, build a program with `dart build cli`. `dart compile exe` does not build it, because `dox_io` has a build hook.
- Changed: an `ssl_ca` file (`sslRootCert`) that is not a valid PEM file gives the error `is not a valid PEM file: ` with the reason.
- Changed: a request in a transaction that is not open now gives the error `the transaction is closed`.
- Changed: if the driver cannot tell that a `KILL` stopped a cancelled query, it closes the connection of that query.
- Changed: a maximum of 4 `KILL` connections are open at one time for a pool. The other cancels wait.
- Changed: the driver rounds `tcp_keepalive` up to full seconds.
- Changed: a column name longer than 65535 bytes works. Before, it was an error.
- Changed: the driver closes the connection with the error `bad packet from the server` when the server asks for a local file. It does the same when a result has 0 columns or more than 65535 columns.
- Changed: a `PREPARE` does not go to the server before a command that waits on the same connection and that can change the schema.
- Changed: while the isolate that opened a pool lives, a `close` in another isolate does not close the shared pool. Before, it gave back the open of the first isolate. After the first isolate ended, a `close` in another isolate closes the pool.
- New dependency: `dox_io`. `code_assets`, `hooks` and `ffi` are not dependencies now.
- New: fuzz targets in Dart for the code that reads bytes from the server (`fuzz/`). They replace the `cargo fuzz` targets. CI runs them when `lib/` or `fuzz/` changes.
- A release has no libraries in the GitHub release now. CI runs the tests on Linux, macOS and Windows.

## 3.2.5

- Security: with `require_ssl=true`, the driver now stops the connection if the server sends data after the greeting and before the TLS handshake. Before, the driver read these plaintext bytes as packets. An attacker in the network path could send a false login OK and false rows for the first query on a new connection.

## 3.2.4

- Security: `url` 2.5.9 (was 2.5.8, RUSTSEC-2026-0592). The old version could overflow the stack in `Url::origin()`. The driver does not call `origin()`, so the risk was low.

## 3.2.3

- Faster query results. The numbers are from a test on Linux with MySQL 8.4 on 1 core (20 rows with a JSON column for each request).
  - Models of the Dox ORM: approximately 39% to 40% more requests for each second. This needs the next dox_orm release, which reads its models with `queryRows()`.
  - Plain rows of `query()` and `stream()`: approximately 7% to 8% more requests for each second.
  - No released method changes, and the class `MysqlNativePool` has no new member. `queryRows()` and `streamRows()` are new, in an extension.
- New: `queryRows()` and `streamRows()` on a `MysqlNativePool`. They are `query()` and `stream()` with faster rows. They give a `MysqlNativeRows` result, and each row is a `MysqlNativeRow`. The next dox_orm release makes its models from these rows.
  - They are in the extension `MysqlNativePoolRows`, so a class that implements `MysqlNativePool` needs no new member. They do not call `query()` or `stream()`. Thus they do not see an override of these methods in a subclass of the pool.
  - A `MysqlNativeRow` is a `Map<String, dynamic>`, but all rows of a query share one column index. A row keeps only a list of its values.
  - A `MysqlNativeRow` acts like a normal map. A new value for a column changes only that row. When you add or remove a key, the row first makes its own map. Thus the other rows do not change.
  - A `MysqlNativeRow` is not a `LinkedHashMap`, so Dart cannot send it to an isolate of another isolate group (`Isolate.spawnUri`). `Map.of(row)` gives a plain map.
  - Two columns with the same name give the same row as a plain map. The key has the place of the first column and the value of the last column.
  - If the key object is the same as in the last lookup, the driver finds the column without a hash or a text compare. An example is a constant key in generated code.
- `query()` and `stream()` give the same rows as before. Each row is a plain map (a `LinkedHashMap`), so Dart can send it to an isolate of another isolate group. As before, a row with a `DateTime` cannot go to another group.
- Faster JSON values. A small parser reads simple JSON of 4 KB or less: ASCII text with no escapes, integers, lists, maps, `true`, `false` and `null`. The Dart decoder reads other JSON, as before. The values are the same as before.
- Faster text values. ASCII text does not go through the UTF-8 decoder.
- A `Map` or `List` parameter now goes to UTF-8 JSON in one step, with no `String` between.

## 3.2.2

- The ready-built Linux libraries do not need `libgcc_s.so.1`. They need only glibc 2.34 or newer, as before. A `FROM scratch` Docker image with the Dart `/runtime/` files does not need a copy of `libgcc_s.so.1` for this package. The release build now links the Linux libraries with `cargo zigbuild`, and CI does a check of each library.

## 3.2.1

- Memory: the column cache holds up to 1024 queries, whatever their size. Now a query text longer than 4 KB is not cached. Short queries keep their cache.
- Change: the `sslRootCert` warning and the failed KILL warning now start with `[mysql] warning:` (was `dox_mysql_native: warning:`).

## 3.2.0

- Fix: the KILL for a timed out or cancelled query could reach another server. A thread id means something on one server only, so the KILL could stop another session there and roll back its transaction. This could happen with failover, a host name with many addresses, or a load balancer. Now the KILL connection goes only to the address of the query's connection. Each TCP connection also reads the server name once after its login (`@@server_uuid`, on MariaDB the hostname, port and server_id), in the same write as its first query. The KILL is only sent when both connections got the same name. Else no KILL is sent and a warning is printed.
  - With `serverKill` on (the default), every new TCP connection now runs one small query that names the server. It shows in the general log and the audit log of the server. A normal query does not wait for it.
  - When no KILL is sent, a cancelled query now fails in Dart at once with `MysqlQueryCancelledException`, like with `serverKill: false`. The query runs to its end on the server.
- New fuzz targets for the code that reads the server bytes (packets, rows, login packets, a whole connection, round trips), run by CI. They found these bugs, all fixed:
  - Fix: a server that sent an auth switch with no nonce, then asked for the RSA login, made the process abort (a divide by zero). Now the login fails with an error.
  - Fix: a DATETIME text with a multi-byte char in the fraction made the process abort. Now it stays text.
  - Fix: the hours of a binary TIME with a huge day count overflowed (wrong text in the result). Now it is exact.
  - Fix: a column name over 65535 bytes made a result record that Dart read wrong. Now the query fails with an error.
  - Fix: a text value that is not valid UTF-8 made Dart throw inside the result loop, so the request never finished. Now bad bytes become U+FFFD.
  - Fix: a JSON value that is not valid JSON made Dart throw the same way. Now it stays text, like a JSON column of MariaDB.
  - Fix: if Dart still can not read one result record, only that request fails (`bad result: ...`, a stream is stopped). Before, the request and the rest of the batch never finished.
  - Fix: a packet from the server of 65 or more full parts (about 1 GiB, the most `max_allowed_packet` allows) now fails the connection. Before, a broken server could make the read buffer grow without limit.
  - Fix: a result over 4 GiB is now an error. Before, its length field was cut.
- New pool settings in `MysqlNativePool.open()`. All are optional, and the defaults keep the old behavior:
  - `requestTimeout` (default 300 s): the longest wait for one request. Before, it was fixed at 300 s. URL option `request_timeout_ms`.
- Fix: a query over its timeout kept running on the server until it ended. Closing the socket does not stop it. Now its server thread gets a `KILL` from a new connection.
  - `serverKill` (default true, URL option `server_kill`) turns the KILL of a cancel or timeout off. Use it behind a proxy or load balancer, where the new connection may reach another server. A KILL that fails prints a warning on stderr.
  - `maxConnectionAge` (default none): close a connection older than this, once it has no query. URL option `abs_conn_ttl`.
  - `idleTimeout` (default 12 hours): close a connection with no traffic for this long, once it has no query. URL option `conn_ttl`.
- Fix: `maxConnectionAge` was used as the idle time (no traffic) of a connection, not its age. Now it is the age, like its name says, and `idleTimeout` is the idle time. Its type is now `Duration?`. Old code that passes a `Duration` still compiles.
- New `MysqlCancelToken`. `query`, `execute` and `stream` take `cancelToken:`. `cancel()` stops the query: one that did not start does not run, a running one is stopped on the server with `KILL QUERY`. The query then fails with the new `MysqlQueryCancelledException` (a `MysqlException`). A connection that got a `KILL QUERY` closes once it has no query, so the pool stays clean.
- New `stream()`: the rows of a query in chunks of `chunkSize` rows (1000 by default). Rows are read from the server as they come, and Rust reads at most 2 chunks ahead of the listener, so a big result does not fill the memory. Cancelling the subscription stops the query. Works inside a transaction.
- Native ABI 4. The FFI record layout has new ops and a new status.
- Fix: `--` with no space after it is not a comment in MySQL, and is no longer read as one when a schema change is looked for.
- Fix: a schema change in a multi-statement query (eg. `SELECT 1; ALTER TABLE t ...`) is now seen, so the statements are prepared again.
- Fix: with the sql_mode `NO_BACKSLASH_ESCAPES`, a backslash is a plain char, so `'a\'` is a whole string. The schema change check read it as an escape, so it could miss a `CREATE`, `ALTER`, `DROP` or `RENAME` after such a string. Now sql with a backslash is read both ways, and a schema change in either way counts. In rare cases this counts a change that is not one. Then the statements are only prepared again, which is safe.
- Fix: a `CREATE`, `ALTER`, `DROP` or `RENAME` that times out, or whose connection drops, now counts as a schema change when it ends too. Before, a statement that another connection prepared while it ran could keep the old param types.
- A failed connect now says the host and port, eg. `can not connect to host db.local, port 3306: Connection refused`. Before, it often said only `can not connect: Connection refused (os error 61)`, so a wrong host or port was hard to see. The password is never in the message.
- Fix: each download try of the native library now has one time limit of 60 s, from connect to the last byte. Before, there was no limit while waiting for the answer, and the 60 s limit for the body only counted the gap between two chunks. So a slow server could hang the build for a long time. Now 3 tries take about 3 minutes at most.

## 3.0.3

- New: the user define `skip: true` turns off the build hook. The library is not downloaded or built.
- Use `skip` in an app that does not use this database.
- Without `skip`, nothing changes.
- If the library is missing, the error now says so, and tells you to remove `skip`.
- Fix: the build hook now tries the download of the native library up to 3 times (waits 1 s, then 3 s). Before, one bad answer from GitHub (eg. 503 or 504) meant no native library, and the app stopped at start. It tries again on a 5xx or 429 status, a connection error or timeout, and a wrong sha256. A 404 is not tried again. If all 3 tries fail, nothing changes: the hook falls back to cargo or adds no library.

## 3.0.2

- Fix: on MySQL 8.4 a text param could be stored with the wrong type after a table was changed. Example: a column was `int`, the table was dropped and made again with a `varchar` column, then `'007'` was inserted with the same SQL. It was stored as `'7'`. MySQL keeps the param types of a prepared statement when the table changes under it. Now a `CREATE`, `ALTER`, `DROP` or `RENAME` sent on the pool makes every connection prepare its statements again. Normal queries do no extra round trip. Comments and spaces before the keyword (`/* */`, `-- `, `#`) are skipped, so a commented migration counts too. The change is counted again when the server says it is done, so a statement that another connection prepared while the change ran is prepared again too. A schema change from another process is not seen: MySQL gives no error for it, so there is nothing to catch. MariaDB was not affected.
- Fixed wrong rows on MySQL 8.4 when the same SQL ran with a number param first and a text param later. MySQL keeps the param types of the first run of a prepared statement, so the text was compared as a number (`'zzz'` became 0 and matched `'taken@dox.dev'`). Now the statement cache key is the SQL plus the param types, so each set of types gets its own prepared statement. MariaDB was not affected.
- Opening a pool is no longer a leaf FFI call. It looks up the host and connects, which can be slow. A leaf call blocks the safepoint of the isolate, so a GC in the other isolates had to wait.
- `sslRootCert` (URL option `ssl_ca`) without `secure` (`require_ssl=true`) still does nothing, but now prints one warning on stderr that it is ignored because TLS is off.
- A pool that can not open now says why. The `ArgumentError` still starts with `dox_mysql_native: bad connection config`, then the reason (eg. a bad URL option, or a TLS setup that can not work).
- New `sslRootCert` option of `MysqlNativePool.open()` (URL option `ssl_ca`): a PEM file with more CA certificates to trust, eg. a private CA. Before, only the Mozilla roots were trusted, so a private CA meant turning the check off. Without the option nothing changes.
- Opening a pool no longer looks up the host name while it holds the lock of all pools. A slow DNS lookup in one isolate no longer stops the other isolates.
- The native ABI version is now 3.

## 3.0.1

- The Rust client now runs on the thread of each isolate. Before, every query went to a tokio thread and back (mysql_async). Now a small MySQL client in Rust writes the query to the socket in the same call, and reads the answer when Dart runs next. An idle helper thread wakes Dart only when it is idle and an answer comes. `GET /db` on 2 cores went from 111k to 242k requests per second (Bun: 195k).
- Queries are pipelined: many go down one connection at once, and the server answers them in order. Each query still fails on its own.
- The pool is still one per process (same settings = same pool), and `maxConnections` still counts for the whole process. A connection that one isolate does not use goes to an isolate that waits. A busy isolate can not starve the others, and busy isolates share the connections fairly.
- An isolate that dies (eg. it ends without `close()`) gives its connections back at once. Its open transactions roll back.
- The prepared statement cache has an LRU limit (`statementCacheSize`). The statement used longest ago is closed on the server.
- `threads` of `MysqlNativePool.open()` and `fromUrl()` does nothing any more. There is no runtime thread to size.
- A transaction id still works in every isolate. A request from another isolate goes to the isolate that began the transaction, and the answer comes back.
- mysql_async and tokio are gone. TLS is rustls with ring, like before. The URL options of mysql_async still work (see the README). A few do nothing now; the README says which and why.
- The host is looked up when the pool opens. When a connect fails, it is looked up again on a helper thread, so a new address (eg. after a failover) is used. The isolate never waits for DNS.
- The native ABI version is now 2.
- New `tool/stress.dart`: many isolates, transactions (also across isolates), statement cache churn, errors and a killer that ends random connections. Any request over 2 s counts as a hang.

## 3.0.0

- The first stable release.

## 3.0.0-alpha.7

- The package moved to its own repository: https://github.com/dartondox/dox-mysql-native. The ready-built libraries are on its releases (tag `v<version>`).

- Each request now has a timeout of 300 s (pool slot, connect and query), like `dox_postgres_native`. Before, a request could wait for a free connection forever.
- A transaction that gets no request for 300 s (eg. its isolate is gone) is rolled back, and its connection goes back to the pool. Before, it held the connection forever.
- Fewer copies of the result bytes. The record head is written in front of the rows, so the record is not copied again. The first result of a batch is moved into the post buffer, not copied. A batch of 64 KiB or more goes to Dart without a copy (external typed data).
- The column names are kept per SQL text. The next result of the same query does not decode them again.
- New `verifyCertificate` on `MysqlNativePool.open()`. It is true by default, so TLS checks the server certificate. Set it to false only for a self-signed certificate in development.
- Fix: a finished transaction gives its connection back to the pool at once. Before, its connection stayed taken for 300 s after commit or rollback. So after 10 transactions in a row the pool was empty, and the next request waited forever.
- Breaking: the `mysql_dart` package is removed. There is no Dart driver fallback any more.
- Breaking: errors are now `MysqlException` (`message`, `code`, `sqlState`). Before, they were `MySQLServerException` and `MySQLClientException` from `mysql_dart`. For a server error, `code` is the MySQL error number (eg. 1062) and `sqlState` is the 5 character SQLSTATE. For other errors both are null.

## 3.0.0-alpha.6

- Unix sockets. In `MysqlNativePool.open()`, a `host` that starts with `/` is the socket file. `fromUrl()` takes `?socket=/path`.
- `close()` is safe with many isolates. Isolates that open the same settings share one pool. Each `open` now counts, and only the last `close()` disconnects the pool. Before, the first `close()` closed it for every isolate.

## 3.0.0-alpha.5

- The hook comment says how to fill the sha256 list from a release: `dart run bin/native_hashes.dart <tag>`. The list stays empty until the first release.

## 3.0.0-alpha.4

- Version bump only, to match the other packages.

## 3.0.0-alpha.3

- Breaking: this package no longer depends on `dox_orm`. `MysqlNativeDriver` moved into `dox_orm`, which now uses it as its default MySQL driver. This package keeps `MysqlNativePool`, with the same API.

## 3.0.0-alpha.2

- First release.
- Native MySQL and MariaDB driver: Rust (mysql_async, tokio) runs the pool
  and a prepared statement cache per connection. Dart gets typed rows.
- `MysqlNativeDriver` plugs into the Dox ORM. The ORM gets the same types
  as with the Dart driver (mysql_dart).
- Works with MySQL 8.4 (caching_sha2_password) and MariaDB 11.
- The build hook downloads a ready-built library. No Rust needed.
