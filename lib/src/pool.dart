import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_mysql_native/src/engine/connection.dart';
import 'package:dox_mysql_native/src/engine/driver.dart';
import 'package:dox_mysql_native/src/engine/json.dart';
import 'package:dox_mysql_native/src/engine/pool/connection.dart';
import 'package:dox_mysql_native/src/engine/pool/engine.dart';
import 'package:dox_mysql_native/src/engine/request.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:dox_mysql_native/src/rows.dart';

export 'package:dox_mysql_native/src/exceptions.dart';
export 'package:dox_mysql_native/src/rows.dart' hide RowList;

/// A pool of MySQL or MariaDB connections, in pure Dart on the
/// sockets of dox_io. Each connection keeps a cache of prepared statements.
///
/// ```
/// MysqlNativePool pool = MysqlNativePool.open(
///   host: 'localhost', user: 'root', password: 'secret', database: 'app',
/// );
/// MysqlNativeResult r = await pool.query(
///   'SELECT * FROM users WHERE id = ?',
///   parameters: <Object?>[1],
/// );
/// ```
///
/// Values come back typed: int, double (also DECIMAL), String, bool
/// (TINYINT(1)), DateTime in UTC (DATE, DATETIME, TIMESTAMP), decoded JSON,
/// Uint8List (BLOB, BINARY) and null. MariaDB keeps JSON in LONGTEXT, so
/// there TEXT that is a JSON object or array comes back decoded.
///
/// Connections open when they are needed. Isolates that open the same
/// settings share one pool. Or give [handle] to another isolate and use
/// [MysqlNativePool.fromHandle] there.
class MysqlNativePool {
  MysqlNativePool.fromHandle(this.handle);

  /// the id of the pool
  final int handle;

  /// true when the sockets of dox_io work on this system: Linux, macOS and
  /// Windows.
  static bool get isAvailable => c.isSupported;

  /// why [isAvailable] is false, or null.
  static String? get loadError =>
      isAvailable ? null : 'no sockets for ${Platform.operatingSystem}';

  /// Makes a pool of up to [maxConnections] connections.
  ///
  /// A [host] that starts with `/` is the path of a Unix socket file, eg.
  /// `/var/run/mysqld/mysqld.sock` or `/cloudsql/project:region:instance`.
  /// Then [port] is not used.
  ///
  /// [secure] turns on TLS. The server certificate is checked. Set
  /// [verifyCertificate] to false to skip the check, only for a self-signed
  /// certificate in development.
  ///
  /// [sslRootCert] is the path of a PEM file with more CA certificates to
  /// trust when [secure] is on, eg. a private CA or the CA bundle of a
  /// cloud database. The Mozilla roots stay trusted too. Use it instead of
  /// turning [verifyCertificate] off. A file that is missing or has no
  /// valid certificate throws an [ArgumentError] with the reason.
  ///
  /// [maxConnections] is for the whole process: isolates that open the
  /// same settings share it.
  ///
  /// [requestTimeout] is the longest wait for one request: a free
  /// connection, the connect and the query. Over it the request fails
  /// with a [MysqlException], and its connection is closed. With
  /// [serverKill] on, a `KILL` on a new connection also stops the query on
  /// the server. A transaction with no request for this long is rolled
  /// back. For a [stream], the time counts from the last chunk.
  ///
  /// [serverKill] (default true): a cancelled or timed out query is
  /// stopped on the server with `KILL QUERY` or `KILL`, sent on a new
  /// connection. The new connection goes only to the address of the
  /// query's connection, and the KILL is only sent when it reached the
  /// same server (same `@@server_uuid`, on MariaDB same hostname, port and
  /// server_id). Else no KILL is sent. Turn it off behind a proxy that
  /// has its own connection ids (eg. ProxySQL). Off: a cancelled query
  /// runs to its end on the server and only its result is dropped, and a
  /// timed out query only has its socket closed. The new connection also
  /// counts for `max_user_connections`. A KILL that fails prints a warning
  /// on stderr.
  ///
  /// [maxConnectionAge] closes a connection that is older than this, once
  /// it has no query (so a connection in use is never closed). null: no
  /// limit. Whole seconds.
  ///
  /// [idleTimeout] closes a connection that had no traffic for this long,
  /// once it has no query. null: 12 hours. Whole seconds.
  ///
  /// [threads] is not used any more: the client runs on the thread of the
  /// isolate. It stays so old code still compiles.
  factory MysqlNativePool.open({
    String host = 'localhost',
    int port = 3306,
    required String user,
    String password = '',
    required String database,
    int maxConnections = 10,
    bool secure = false,
    bool verifyCertificate = true,
    String? sslRootCert,
    int statementCacheSize = 32,
    Duration requestTimeout = const Duration(seconds: 300),
    Duration? maxConnectionAge,
    Duration? idleTimeout,
    bool serverKill = true,
    int threads = 1,
  }) {
    bool socket = host.startsWith('/');
    Uri url = Uri(
      scheme: 'mysql',
      userInfo: '${Uri.encodeComponent(user)}:${Uri.encodeComponent(password)}',
      host: socket ? 'localhost' : host,
      port: port,
      path: '/${Uri.encodeComponent(database)}',
      queryParameters: <String, String>{
        // reset_connection would reset each connection when it goes back to
        // the pool: one more round trip, and it drops the statement cache.
        'reset_connection': 'false',
        // do not switch to the unix socket of the server (eg. in docker)
        'prefer_socket': 'false',
        'pool_min': '$maxConnections',
        'pool_max': '$maxConnections',
        'stmt_cache_size': '$statementCacheSize',
        'conn_ttl': '${(idleTimeout ?? const Duration(hours: 12)).inSeconds}',
        if (maxConnectionAge != null)
          'abs_conn_ttl': '${maxConnectionAge.inSeconds}',
        'request_timeout_ms': '${requestTimeout.inMilliseconds}',
        if (!serverKill) 'server_kill': 'false',
        if (secure) 'require_ssl': 'true',
        // sent also without TLS, so fromUrl() can warn that it is ignored
        'ssl_ca': ?sslRootCert,
        // only for a self-signed certificate in development
        if (secure && !verifyCertificate) ...<String, String>{
          'verify_ca': 'false',
          'verify_identity': 'false',
        },
        if (socket) 'socket': host,
      },
    );
    return MysqlNativePool.fromUrl(url.toString(), threads: threads);
  }

  /// Makes a pool from a `mysql://user:password@host:port/database` URL.
  /// It takes the URL options of mysql_async (see the README), like
  /// `?pool_max=20`, or `?socket=/var/run/mysqld/mysqld.sock` for a Unix
  /// socket. [threads] is not used any more.
  ///
  /// Throws an [ArgumentError] with the reason when the pool can not open,
  /// eg. a bad URL or a TLS setup that can not work.
  factory MysqlNativePool.fromUrl(String url, {int threads = 1}) {
    if (!isAvailable) {
      throw UnsupportedError('dox_mysql_native is not available: $loadError');
    }
    _warnIfCaIgnored(url);
    MysqlSettings? settings = MysqlSettings.parse(url);
    if (settings == null) {
      throw _badConfig(
        'not a mysql:// URL, or an unknown option or a bad option value',
      );
    }
    try {
      return MysqlNativePool.fromHandle(
        Engine.instance.open(
          const MysqlDriver(),
          settings,
          MysqlConnection.new,
        ),
      );
    } on TlsException catch (e) {
      throw _badConfig(e.message);
    }
  }

  static ArgumentError _badConfig(String why) =>
      ArgumentError('dox_mysql_native: bad connection config: $why');

  static bool _warnedCaIgnored = false;

  /// `ssl_ca` does nothing without `require_ssl=true`. Says so on stderr,
  /// once per isolate, so the CA file is not silently ignored.
  static void _warnIfCaIgnored(String url) {
    if (_warnedCaIgnored) return;
    Map<String, String> query =
        Uri.tryParse(url)?.queryParameters ?? <String, String>{};
    if (query.containsKey('ssl_ca') && query['require_ssl'] != 'true') {
      _warnedCaIgnored = true;
      stderr.writeln(
        '[mysql] warning: sslRootCert (ssl_ca) is ignored '
        'because TLS is off (secure / require_ssl is not on).',
      );
    }
  }

  /// Runs [sql] and returns its rows.
  ///
  /// [parameters] is a list for `?` placeholders, or a map for `@name`
  /// placeholders (like the Dox ORM). Values can be null, int, double,
  /// bool, String, DateTime, Uint8List, or a Map or List (sent as JSON).
  /// [transaction] is an id from [begin].
  /// Throws [MysqlException]. For an error from the server it has the
  /// error `code` and the `sqlState`. For other errors they are null.
  ///
  /// [cancelToken] can stop the query: then it throws a
  /// [MysqlQueryCancelledException]. See [MysqlCancelToken].
  Future<MysqlNativeResult> query(
    String sql, {
    Object? parameters,
    int transaction = 0,
    MysqlCancelToken? cancelToken,
  }) => _query(sql, parameters, transaction, cancelToken);

  /// Like [query], but the rows are not sent back to Dart.
  Future<MysqlNativeResult> execute(
    String sql, {
    Object? parameters,
    int transaction = 0,
    MysqlCancelToken? cancelToken,
  }) => _query(sql, parameters, transaction, cancelToken, wantsRows: false);

  /// Runs [sql] and sends its rows in chunks of up to [chunkSize] rows.
  /// Each chunk has the same columns and row maps as [query]. The rows are
  /// read from the server as they come, and at most 2 chunks are read
  /// ahead of the listener. So a big result does not fill the memory.
  ///
  /// The query starts when the stream is listened to. A paused
  /// subscription stops the reading. Cancel the subscription to stop the
  /// query: the connection is cleaned up and goes back to the pool. An
  /// error is a stream error, and then the stream closes.
  ///
  /// A stream gets a connection of its own (outside a transaction), so no
  /// other query waits behind it. Inside a [transaction] it runs on the
  /// connection of the transaction like any query.
  ///
  /// Note: the MySQL server stops a connection whose client does not read
  /// for `net_write_timeout` seconds (60 by default). So do not pause a
  /// stream for longer than that.
  Stream<MysqlNativeResult> stream(
    String sql, {
    Object? parameters,
    int transaction = 0,
    int chunkSize = 1000,
    MysqlCancelToken? cancelToken,
  }) => _stream(sql, parameters, transaction, chunkSize, cancelToken, false);

  Stream<R> _stream<R extends MysqlNativeResult>(
    String sql,
    Object? parameters,
    int transaction,
    int chunkSize,
    MysqlCancelToken? cancelToken,
    bool fast,
  ) {
    if (chunkSize < 1) {
      throw ArgumentError.value(chunkSize, 'chunkSize', 'must be 1 or more');
    }
    // a bad parameter throws at once
    MysqlRequest.scratch.write(_params(sql, parameters).$2);
    return Stream<R>.error(_later('stream'));
  }

  // ponytail: streams, running cancels and other isolates come with the next
  // steps of the Dart engine
  static UnsupportedError _later(String what) =>
      UnsupportedError('dox_mysql_native: $what is not in the Dart engine yet');

  /// Starts a transaction on one connection. Use its id as `transaction`
  /// of [query], then [commit] or [rollback] it.
  Future<int> begin() async {
    Completer<MysqlNativeResult> done = Completer<MysqlNativeResult>();
    _send(MysqlRequest.begin(done), 0);
    return (await done.future).insertId;
  }

  /// Commits the transaction and gives its connection back to the pool.
  Future<void> commit(int transaction) => _end(transaction, 'COMMIT');

  /// Rolls the transaction back and gives its connection back to the pool.
  Future<void> rollback(int transaction) => _end(transaction, 'ROLLBACK');

  Future<void> _end(int transaction, String command) {
    Completer<MysqlNativeResult> done = Completer<MysqlNativeResult>();
    MysqlRequest request = MysqlRequest.end(done, command);
    Engine engine = Engine.instance;
    PoolConnection? conn = engine.inTx(transaction);
    if (conn == null) {
      request.fail(_noTransaction(transaction));
    } else {
      // new requests of it fail from now on
      engine.forget(conn);
      conn.ending = true;
      engine.send(conn.pool, conn, request);
    }
    return done.future;
  }

  /// Gives back this open of the pool. Isolates that open the same
  /// settings share one pool, and the last [close] disconnects it for
  /// all of them. Running queries finish. Call it once per
  /// [MysqlNativePool.open]; a pool from [MysqlNativePool.fromHandle] is
  /// closed by the isolate that opened it.
  void close() => Engine.instance.close(handle);

  /// [fast]: the result is a [MysqlNativeRows], so [R] must be that type.
  Future<R> _query<R extends MysqlNativeResult>(
    String sql,
    Object? parameters,
    int transaction,
    MysqlCancelToken? token, {
    bool wantsRows = true,
    bool fast = false,
  }) {
    List<Object?> params;
    (sql, params) = _params(sql, parameters);
    // a bad parameter throws at once
    MysqlRequest.scratch.write(params);
    if (token != null) {
      return Future<R>.error(
        token.isCancelled
            ? MysqlQueryCancelledException()
            : _later('a cancel token'),
      );
    }
    Completer<R> done = Completer<R>();
    _send(
      MysqlRequest(
        done,
        Sql.of(sql),
        count: params.length,
        wantsRows: wantsRows,
        fast: fast,
      ),
      transaction,
    );
    return done.future;
  }

  void _send(MysqlRequest request, int transaction) {
    Engine engine = Engine.instance;
    PoolConnection? conn;
    Pool? pool;
    if (transaction != 0) {
      conn = engine.inTx(transaction);
      if (conn == null) return request.fail(_noTransaction(transaction));
      pool = conn.pool; // it can be closed, the transaction goes on
    } else {
      pool = engine.find(handle);
      if (pool == null) {
        return request.fail(
          engine.owns(handle)
              ? MysqlException('the pool is closed')
              : _later('a pool of another isolate'),
        );
      }
    }
    engine.send(pool, conn, request);
  }

  static Object _noTransaction(int id) => id == 0 || Engine.instance.owns(id)
      ? MysqlException('transaction is closed')
      : _later('a transaction of another isolate');

  static (String, List<Object?>) _params(String sql, Object? parameters) {
    if (parameters is Map<String, dynamic>) {
      return _toPositional(sql, parameters);
    } else if (parameters is List<Object?>) {
      return (sql, parameters);
    } else if (parameters == null) {
      return (sql, const <Object?>[]);
    }
    throw ArgumentError.value(parameters, 'parameters', 'a List or a Map');
  }

  /// changes each known `@key` to `?` and lists its value in the same
  /// order. An unknown `@word` (eg. 'a@b.com' in a string) stays as it is.
  // ponytail: no cache of the converted sql. The Dox ORM driver sends
  // lists, so only direct pool users with maps pay for the regex.
  static (String, List<Object?>) _toPositional(
    String sql,
    Map<String, dynamic> values,
  ) {
    List<Object?> params = <Object?>[];
    String converted = sql.replaceAllMapped(_paramPattern, (Match m) {
      String key = m.group(1)!;
      if (!values.containsKey(key)) return m.group(0)!;
      params.add(values[key]);
      return '?';
    });
    return (converted, params);
  }

  static final RegExp _paramPattern = RegExp(r'@(\w+)');
}

/// The faster rows of a [MysqlNativePool]: `queryRows` and `streamRows`.
///
/// They are in an extension, so a class that implements [MysqlNativePool]
/// needs no new member. They do not call [MysqlNativePool.query] or
/// [MysqlNativePool.stream], so they do not see an override of these in a
/// subclass. They work only on a pool that this package made.
extension MysqlNativePoolRows on MysqlNativePool {
  /// Like [MysqlNativePool.query], but each row is a [MysqlNativeRow]: faster
  /// to make and smaller than a plain map. Code that reads each row once
  /// (like an ORM that makes a model of it) uses this. See [MysqlNativeRow]
  /// for what such a row can not do.
  Future<MysqlNativeRows> queryRows(
    String sql, {
    Object? parameters,
    int transaction = 0,
    MysqlCancelToken? cancelToken,
  }) => _query(sql, parameters, transaction, cancelToken, fast: true);

  /// Like [MysqlNativePool.stream], but each row is a [MysqlNativeRow], as in
  /// [queryRows].
  Stream<MysqlNativeRows> streamRows(
    String sql, {
    Object? parameters,
    int transaction = 0,
    int chunkSize = 1000,
    MysqlCancelToken? cancelToken,
  }) => _stream(sql, parameters, transaction, chunkSize, cancelToken, true);
}

/// Stops queries. Give it as `cancelToken` to [MysqlNativePool.query],
/// [MysqlNativePool.execute] or [MysqlNativePool.stream], then call
/// [cancel].
///
/// - A query that did not start yet does not run.
/// - A running query is stopped on the server with `KILL QUERY`, sent on a
///   new connection. When more queries wait on the same connection, it
///   runs to its end instead, and its rows are dropped.
/// - The KILL is only sent when the new connection reached the same
///   server. Behind a proxy with its own connection ids, turn the KILL off
///   with `serverKill: false` in [MysqlNativePool.open]. Then the query fails at once, but runs to its
///   end on the server. The KILL connection also counts for
///   `max_user_connections`. A KILL that fails prints a warning on stderr.
/// - A query that ended already is not changed.
///
/// The query then fails with a [MysqlQueryCancelledException]. One token
/// can stop many queries. After [cancel], new queries with it fail at
/// once.
class MysqlCancelToken {
  bool _cancelled = false;

  /// true after [cancel]
  bool get isCancelled => _cancelled;

  /// Stops the queries of this token.
  // no request runs with a token yet, see [MysqlNativePool._later]
  void cancel() => _cancelled = true;
}

/// For tests only (not exported by the package): the next result of [sql]
/// with these column definitions (one after the other, each ends at its place
/// in [ends]) can not be read: there are no names for its values.
void debugPoisonColumns(String sql, List<int> bytes, List<int> ends) {
  Sql.of(sql).columns = Columns(
    Uint8List.fromList(bytes),
    ends,
    const <String>[],
    Uint8List(ends.length),
    Uint8List(ends.length),
    false,
  );
}

/// For tests only (not exported by the package): true when the columns of
/// [sql] are in the cache.
bool debugColumnsCached(String sql) => Sql.isKnown(sql);

/// For tests only (not exported by the package): reads [b] like a JSON cell.
Object? debugJson(Uint8List b) => TextCell.json(b, 0, b.length);

/// For tests only (not exported by the package): reads [b] like a MariaDB
/// LONGTEXT cell.
Object? debugLongText(Uint8List b) => TextCell.maybeJson(b, 0, b.length);

/// For tests only (not exported by the package): reads [b] like a text cell.
String debugText(Uint8List b) => TextCell.text(b, 0, b.length);
