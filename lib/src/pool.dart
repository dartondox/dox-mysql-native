import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/bindings.dart';
import 'package:ffi/ffi.dart';

/// The result of one query.
class MysqlNativeResult {
  /// column names, empty when the query returns no rows (eg. INSERT)
  final List<String> columns;

  /// one map per row, column name to value
  final List<Map<String, dynamic>> rows;

  /// rows changed by INSERT, UPDATE or DELETE
  final int affectedRows;

  /// the AUTO_INCREMENT id of an INSERT, else 0
  final int insertId;

  const MysqlNativeResult(
    this.columns,
    this.rows,
    this.affectedRows,
    this.insertId,
  );
}

/// The result of [MysqlNativePoolRows.queryRows] and
/// [MysqlNativePoolRows.streamRows]. It is a [MysqlNativeResult], but
/// each of its [rows] is a [MysqlNativeRow], not a plain map.
final class MysqlNativeRows extends MysqlNativeResult {
  MysqlNativeRows._(
    super.columns,
    List<MysqlNativeRow> super.rows,
    super.affectedRows,
    super.insertId,
  );

  @override
  List<MysqlNativeRow> get rows => super.rows as List<MysqlNativeRow>;
}

/// A pool of MySQL or MariaDB connections, owned by Rust. The Rust client
/// runs on the thread of each isolate. Each connection keeps a cache of
/// prepared statements.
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

  /// the pool id in Rust. Works in every isolate of this process.
  final int handle;

  /// true when the native library is loaded and works.
  static bool get isAvailable => _Link.available;

  /// why [isAvailable] is false, or null.
  static String? get loadError => _Link.loadError;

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
  /// [threads] is not used any more. The Rust client runs on the thread of
  /// each isolate, so there is no runtime to size. It stays so old code
  /// still compiles.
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
    Uint8List bytes = utf8.encode(url);
    const int errorCapacity = 1024;
    // Native memory, not `.address`: the connect is not a leaf call (it
    // looks up the host), and only a leaf call can take a Dart list. Zeroed,
    // because the error text has no 0 at its end.
    Pointer<Uint8> memory = calloc<Uint8>(bytes.length + errorCapacity);
    int handle;
    Uint8List error;
    try {
      memory.asTypedList(bytes.length).setAll(0, bytes);
      Pointer<Uint8> errorPointer = memory + bytes.length;
      handle = doxMysqlConnect(
        memory,
        bytes.length,
        threads,
        errorPointer,
        errorCapacity,
      );
      error = Uint8List.fromList(errorPointer.asTypedList(errorCapacity));
    } finally {
      calloc.free(memory);
    }
    if (handle <= 0) {
      int end = error.indexOf(0);
      String why = utf8.decode(
        error.sublist(0, end < 0 ? null : end),
        allowMalformed: true,
      );
      throw ArgumentError(
        'dox_mysql_native: bad connection config${why.isEmpty ? '' : ': $why'}',
      );
    }
    return MysqlNativePool.fromHandle(handle);
  }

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
  }) => _send(_opQuery, sql, parameters, transaction, cancelToken);

  /// Like [query], but the rows are not sent back to Dart.
  Future<MysqlNativeResult> execute(
    String sql, {
    Object? parameters,
    int transaction = 0,
    MysqlCancelToken? cancelToken,
  }) => _send(_opExecute, sql, parameters, transaction, cancelToken);

  /// Runs [sql] and sends its rows in chunks of up to [chunkSize] rows.
  /// Each chunk has the same columns and row maps as [query]. The rows are
  /// read from the server as they come, and Rust reads at most 2 chunks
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
    List<Object?> params;
    (sql, params) = _params(sql, parameters);
    return _Link.instance.stream<R>(
      handle,
      transaction,
      sql,
      params,
      chunkSize,
      cancelToken,
      fast,
    );
  }

  /// Starts a transaction on one connection. Use its id as `transaction`
  /// of [query], then [commit] or [rollback] it.
  Future<int> begin() async {
    MysqlNativeResult r = await _send(_opBegin, '', null, 0);
    return r.insertId;
  }

  /// Commits the transaction and gives its connection back to the pool.
  Future<void> commit(int transaction) =>
      _send(_opCommit, '', null, transaction);

  /// Rolls the transaction back and gives its connection back to the pool.
  Future<void> rollback(int transaction) =>
      _send(_opRollback, '', null, transaction);

  /// Gives back this open of the pool. Isolates that open the same
  /// settings share one pool, and the last [close] disconnects it for
  /// all of them. Running queries finish. Call it once per
  /// [MysqlNativePool.open]; a pool from [MysqlNativePool.fromHandle] is
  /// closed by the isolate that opened it.
  void close() => doxMysqlClose(handle);

  Future<R> _send<R extends MysqlNativeResult>(
    int op,
    String sql,
    Object? parameters,
    int transaction, [
    MysqlCancelToken? token,
    bool fast = false,
  ]) {
    List<Object?> params;
    (sql, params) = _params(sql, parameters);
    return _Link.instance.send<R>(
      handle,
      transaction,
      op,
      sql,
      params,
      token,
      fast,
    );
  }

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

const int _opQuery = 0;
const int _opExecute = 1;
const int _opBegin = 2;
const int _opCommit = 3;
const int _opRollback = 4;
const int _opStream = 5;
const int _opCancel = 6;
const int _opMore = 7;

const int _tNull = 0;
const int _tInt = 1;
const int _tDouble = 2;
const int _tText = 3;
const int _tBytes = 4;
const int _tDate = 5;
const int _tBool = 6;
const int _tJson = 7;
const int _tLongText = 8;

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
  }) => _send(_opQuery, sql, parameters, transaction, cancelToken, true);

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

/// An error from the pool.
///
/// For an error from the MySQL server, [code] is the MySQL error number
/// (eg. 1062 for a duplicate key) and [sqlState] is the 5 character
/// SQLSTATE. For other errors (eg. no connection) both are null.
class MysqlException implements Exception {
  MysqlException(this.message, {this.code, this.sqlState});

  final String message;
  final int? code;
  final String? sqlState;

  @override
  String toString() {
    String extra = <String>[
      if (code != null) 'code $code',
      if (sqlState != null) 'sqlState $sqlState',
    ].join(', ');
    return extra.isEmpty
        ? 'MysqlException: $message'
        : 'MysqlException($extra): $message';
  }
}

/// The query was cancelled with a [MysqlCancelToken]. The server may have
/// run a part of it, or all of it when it ended at the same time.
class MysqlQueryCancelledException extends MysqlException {
  MysqlQueryCancelledException()
    : super('dox_mysql_native: the query was cancelled', sqlState: '70100');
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

  /// the ids of the running requests that use this token
  final Set<int> _ids = <int>{};

  /// true after [cancel]
  bool get isCancelled => _cancelled;

  /// Stops the queries of this token.
  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    for (int id in _ids.toList()) {
      _Link._instance?._control(_opCancel, id, 0);
    }
  }
}

/// One per isolate: the link in Rust, and the requests that wait for their
/// results. Requests of one microtask go to Rust in one call. Rust's idle
/// helper posts `[1]` to the port when results come: then [_run] reads
/// them. An empty message only checks that the isolate is alive.
class _Link {
  _Link._() {
    _port = RawReceivePort(_onMessage, 'dox_mysql_native');
    _port.keepIsolateAlive = false;
    _handle = doxMysqlClient(_port.sendPort.nativePort);
    if (_handle <= 0) {
      _port.close();
      throw MysqlException('dox_mysql_native: dox_mysql_client failed');
    }
  }

  static _Link? _instance;

  static _Link get instance {
    if (!available) {
      throw UnsupportedError('dox_mysql_native is not available: $loadError');
    }
    return _instance ??= _Link._();
  }

  static bool? _available;
  static String? _loadError;

  static bool get available => _available ??= _load();

  static String? get loadError {
    available;
    return _loadError;
  }

  static bool _load() {
    try {
      int version = doxMysqlVersion();
      if (version != abiVersion) {
        _loadError = 'native library ABI $version, expected $abiVersion';
        return false;
      }
      int rc = doxMysqlInit(NativeApi.initializeApiDLData);
      if (rc != 0) {
        _loadError = 'dox_mysql_init failed ($rc)';
        return false;
      }
      return true;
    } catch (error) {
      // the build hook found no library for this platform
      _loadError =
          'the native library is not in the build ($error). If `skip: true` '
          'is set for dox_mysql_native under `hooks: user_defines:` in the '
          "app's root pubspec.yaml, remove it.";
      return false;
    }
  }

  late final RawReceivePort _port;
  late final int _handle;
  int _nextId = 1;
  final Map<int, _Pending> _pending = <int, _Pending>{};

  Uint8List _out = Uint8List(1 << 14);
  late ByteData _outData = ByteData.sublistView(_out);
  int _len = 0;
  bool _flushQueued = false;

  /// [fast]: the result is a [MysqlNativeRows], so [R] must be that type.
  Future<R> send<R extends MysqlNativeResult>(
    int pool,
    int tx,
    int op,
    String sql,
    List<Object?> params, [
    MysqlCancelToken? token,
    bool fast = false,
  ]) {
    if (token != null && token.isCancelled) {
      return Future<R>.error(MysqlQueryCancelledException());
    }
    Completer<R> completer = Completer<R>();
    _Pending pending = _Pending(sql, pool, tx, token, fast)
      ..completer = completer;
    _start(pending, op, params);
    return completer.future;
  }

  /// Rows in chunks. The request goes when the stream is listened to.
  Stream<R> stream<R extends MysqlNativeResult>(
    int pool,
    int tx,
    String sql,
    List<Object?> params,
    int chunkSize,
    MysqlCancelToken? token,
    bool fast,
  ) {
    _Pending pending = _Pending(sql, pool, tx, token, fast);
    // sync: a listener that pauses in its handler (eg. `await for`) is
    // paused right after the add, so no more chunks are asked for
    StreamController<R> controller = StreamController<R>(sync: true);
    pending.controller = controller;
    controller.onListen = () {
      if (token != null && token.isCancelled) {
        controller
          ..addError(MysqlQueryCancelledException())
          ..close();
        return;
      }
      _start(pending, _opStream, <Object?>[...params, chunkSize]);
    };
    controller.onResume = () {
      int owed = pending.owed;
      pending.owed = 0;
      if (owed > 0 && _pending[pending.id] == pending) {
        _control(_opMore, pending.id, owed);
      }
    };
    controller.onCancel = () {
      if (_pending[pending.id] != pending) return;
      _control(_opCancel, pending.id, 0);
      _done(pending.id);
    };
    return controller.stream;
  }

  /// Writes the request of [pending] and queues the flush.
  void _start(_Pending pending, int op, List<Object?> params) {
    int id = pending.id = _nextId++;
    if (_pending.isEmpty) _port.keepIsolateAlive = true;
    _pending[id] = pending;
    int start = _len;
    try {
      _write(id, pending.pool, pending.tx, op, pending.sql, params);
    } catch (_) {
      _len = start;
      _done(id);
      rethrow;
    }
    pending.token?._ids.add(id);
    _queueFlush();
  }

  /// A cancel or more record for the request [id] (see lib.rs).
  void _control(int op, int id, int count) {
    _Pending? pending = _pending[id];
    if (pending == null) return;
    _write(0, pending.pool, pending.tx, op, '', <Object?>[
      id,
      if (op == _opMore) count,
    ]);
    _queueFlush();
  }

  void _queueFlush() {
    if (!_flushQueued) {
      _flushQueued = true;
      scheduleMicrotask(_flush);
    }
  }

  void _flush() {
    _flushQueued = false;
    if (_len == 0) return;
    // 1: some results are ready already (eg. the pool is closed)
    if (doxMysqlSubmit(_handle, _out.address, _len) == 1) {
      scheduleMicrotask(_run);
    }
    _len = 0;
    if (_out.length > 1 << 20) {
      _out = Uint8List(1 << 14); // do not keep a big buffer forever
      _outData = ByteData.sublistView(_out);
    }
  }

  void _done(int id) {
    _pending.remove(id)?.token?._ids.remove(id);
    if (_pending.isEmpty) _port.keepIsolateAlive = false;
  }

  // ---- requests ----

  void _ensure(int extra) {
    int need = _len + extra;
    if (need <= _out.length) return;
    int size = _out.length * 2;
    while (size < need) {
      size *= 2;
    }
    Uint8List grown = Uint8List(size)..setRange(0, _len, _out);
    _out = grown;
    _outData = ByteData.sublistView(grown);
  }

  void _write(
    int id,
    int pool,
    int tx,
    int op,
    String sql,
    List<Object?> params,
  ) {
    // head: u64 id, u64 pool, u64 tx, u8 op + 3 reserved, u32 sql_len,
    // u32 param count
    _ensure(36);
    int start = _len;
    _outData.setUint64(start, id, Endian.little);
    _outData.setUint64(start + 8, pool, Endian.little);
    _outData.setUint64(start + 16, tx, Endian.little);
    _outData.setUint32(start + 24, op, Endian.little);
    _outData.setUint32(start + 32, params.length, Endian.little);
    _len += 36;
    _string(sql);
    _outData.setUint32(start + 28, _len - start - 36, Endian.little);
    for (Object? value in params) {
      _param(value);
    }
  }

  /// writes utf8 bytes, ASCII without a copy
  void _string(String s) {
    _ensure(s.length);
    Uint8List o = _out;
    int at = _len;
    for (int i = 0; i < s.length; i++) {
      int c = s.codeUnitAt(i);
      if (c >= 128) {
        Uint8List bytes = utf8.encode(s);
        _ensure(bytes.length);
        _out.setRange(_len, _len + bytes.length, bytes);
        _len += bytes.length;
        return;
      }
      o[at++] = c;
    }
    _len = at;
  }

  void _param(Object? value) {
    if (value is bool) value = value ? 1 : 0;
    if (value == null) {
      _ensure(1);
      _out[_len++] = _tNull;
    } else if (value is int) {
      _ensure(9);
      _out[_len] = _tInt;
      _outData.setInt64(_len + 1, value, Endian.little);
      _len += 9;
    } else if (value is double) {
      _ensure(9);
      _out[_len] = _tDouble;
      _outData.setFloat64(_len + 1, value, Endian.little);
      _len += 9;
    } else if (value is Uint8List) {
      _ensure(5 + value.length);
      _out[_len] = _tBytes;
      _outData.setUint32(_len + 1, value.length, Endian.little);
      _out.setRange(_len + 5, _len + 5 + value.length, value);
      _len += 5 + value.length;
    } else if (value is Map || value is List) {
      // one pass to UTF-8, with no String between
      List<int> json = _jsonOut.convert(value);
      _ensure(5 + json.length);
      _out[_len] = _tText;
      _outData.setUint32(_len + 1, json.length, Endian.little);
      _out.setRange(_len + 5, _len + 5 + json.length, json);
      _len += 5 + json.length;
    } else {
      String text = value is DateTime ? _dateText(value) : value.toString();
      _ensure(5);
      int at = _len;
      _out[at] = _tText;
      _len += 5;
      _string(text);
      _outData.setUint32(at + 1, _len - at - 5, Endian.little);
    }
  }

  static final JsonUtf8Encoder _jsonOut = JsonUtf8Encoder();

  /// `2024-01-02 03:04:05.000006`, the time in UTC
  static String _dateText(DateTime d) {
    String s = d.toUtc().toIso8601String();
    return s.substring(0, s.length - 1).replaceFirst('T', ' ');
  }

  // ---- results ----

  /// the results, written by Rust
  Uint8List _in = Uint8List(1 << 16);

  void _onMessage(Object? message) {
    if ((message as Uint8List).isNotEmpty) _run();
  }

  /// Reads the results that are there. Never waits.
  void _run() {
    int n = doxMysqlRun(_handle, _in.address, _in.length);
    while (n < 0) {
      int size = _in.length * 2;
      while (size < -n) {
        size *= 2;
      }
      _in = Uint8List(size);
      n = doxMysqlRun(_handle, _in.address, _in.length);
    }
    // a view, no copy: _onBatch reads all it needs before it returns
    if (n > 0) _onBatch(Uint8List.sublistView(_in, 0, n));
    if (_in.length > 1 << 20) _in = Uint8List(1 << 16);
  }

  void _onBatch(Uint8List b) {
    ByteData d = ByteData.sublistView(b);
    int p = 0;
    while (p + 16 <= b.length) {
      int id = d.getUint64(p, Endian.little);
      int status = b[p + 8];
      int len = d.getUint32(p + 12, Endian.little);
      int body = p + 16;
      p = body + len;
      _Pending? pending = _pending[id];
      if (pending == null) continue;
      // one try for each record, not for each cell: no cost while nothing
      // throws
      try {
        _record(pending, id, status, len, b, d, body);
      } catch (e) {
        _bad(pending, id, status, e);
      }
    }
  }

  /// One result record of a request.
  void _record(
    _Pending pending,
    int id,
    int status,
    int len,
    Uint8List b,
    ByteData d,
    int body,
  ) {
    StreamController<MysqlNativeResult>? controller = pending.controller;
    if (controller == null) {
      _done(id);
      if (status == 0) {
        pending.completer!.complete(
          _rows(b, d, body, pending.sql, pending.fast),
        );
      } else {
        pending.completer!.completeError(_error(b, d, body, len));
      }
      return;
    }
    if (status == 1) {
      _done(id);
      controller
        ..addError(_error(b, d, body, len))
        ..close();
      return;
    }
    MysqlNativeResult chunk = _rows(b, d, body, pending.sql, pending.fast);
    if (status == 2) {
      pending.sent = true;
      controller.add(chunk);
      // the listener took it: Rust may read one more chunk. Else ask
      // when it resumes.
      if (_pending[id] != pending) return; // cancelled in the listener
      if (controller.isPaused) {
        pending.owed++;
      } else {
        _control(_opMore, id, 1);
      }
      return;
    }
    _done(id);
    // the last rows. No empty last chunk, but one result when there was
    // none (eg. the affected rows of an UPDATE).
    if (chunk.rows.isNotEmpty || !pending.sent) controller.add(chunk);
    controller.close();
  }

  /// A record could not be read (a broken server, or a bug). Only this
  /// request fails, the other records of the batch are still read. A
  /// stream is stopped on the Rust side too, so its connection is free.
  void _bad(_Pending pending, int id, int status, Object e) {
    MysqlException error = MysqlException('bad result: $e');
    StreamController<MysqlNativeResult>? controller = pending.controller;
    // a chunk (status 2): more may come, so stop the query. Before
    // `_done`, as in `onCancel`: `_control` needs the pending request.
    if (controller != null && status == 2 && _pending[id] == pending) {
      _control(_opCancel, id, 0);
    }
    _done(id);
    if (controller == null) {
      if (!pending.completer!.isCompleted) {
        pending.completer!.completeError(error);
      }
      return;
    }
    if (!controller.isClosed) {
      controller
        ..addError(error)
        ..close();
    }
  }

  static MysqlException _error(Uint8List b, ByteData d, int at, int len) {
    int code = d.getUint16(at, Endian.little);
    int kind = b[at + 2];
    String message = utf8.decode(
      Uint8List.sublistView(b, at + 8, at + len),
      allowMalformed: true,
    );
    if (kind == 2) return MysqlQueryCancelledException();
    if (kind != 0) return MysqlException(message);
    String sqlState = ascii.decode(
      Uint8List.sublistView(b, at + 3, at + 8),
      allowInvalid: true,
    );
    return MysqlException(message, code: code, sqlState: sqlState.trim());
  }

  /// the column names of the last result of each sql, and the bytes they
  /// came in. The same query gives the same columns, so most results skip
  /// the decode. The same name strings also keep their hash code for the
  /// row maps, and the rows of [MysqlNativeRows] share its column index.
  // ponytail: cleared when full, like the sql caches of the drivers
  static final Map<String, _Columns> _columns = <String, _Columns>{};

  /// longest sql text (in characters) that goes in [_columns]
  static const int _maxCachedSql = 4096;

  /// [fast]: a [MysqlNativeRows] with a [MysqlNativeRow] for each row, and
  /// no plain map is made.
  static MysqlNativeResult _rows(
    Uint8List b,
    ByteData d,
    int p,
    String sql,
    bool fast,
  ) {
    int affected = d.getUint64(p, Endian.little);
    int insertId = d.getUint64(p + 8, Endian.little);
    int ncols = d.getUint32(p + 16, Endian.little);
    int nrows = d.getUint32(p + 20, Endian.little);
    p += 24;
    int start = p;
    for (int i = 0; i < ncols; i++) {
      p += 2 + d.getUint16(p, Endian.little);
    }
    _Columns? known = _columns[sql];
    // the bytes are checked: the columns change after eg. ALTER TABLE
    if (known == null || !_same(known.head, b, start, p)) {
      List<String> names = List<String>.filled(ncols, '');
      int at = start;
      for (int i = 0; i < ncols; i++) {
        int len = d.getUint16(at, Endian.little);
        names[i] = _text(b, at + 2, len);
        at += 2 + len;
      }
      known = _Columns(
        Uint8List.fromList(Uint8List.sublistView(b, start, p)),
        List<String>.unmodifiable(names), // shared by results
      );
      // a long sql is not kept: the cap counts entries, not bytes
      if (sql.length <= _maxCachedSql) {
        if (_columns.length >= 1024) _columns.clear();
        _columns[sql] = known;
      }
    }
    List<String> names = known.names;
    // read once: no cost per row when no name repeats
    List<int> hidden = known.hidden;
    List<MysqlNativeRow>? fastRows = fast ? <MysqlNativeRow>[] : null;
    List<Map<String, dynamic>> rows = fastRows ?? <Map<String, dynamic>>[];
    for (int r = 0; r < nrows; r++) {
      List<Object?>? values;
      Map<String, dynamic>? row;
      if (fastRows == null) {
        rows.add(row = <String, dynamic>{});
      } else {
        values = List<Object?>.filled(names.length, null);
      }
      for (int c = 0; c < ncols; c++) {
        int tag = b[p++];
        dynamic value;
        switch (tag) {
          case _tNull:
            value = null;
          case _tInt:
            value = d.getInt64(p, Endian.little);
            p += 8;
          case _tDouble:
            value = d.getFloat64(p, Endian.little);
            p += 8;
          case _tDate:
            value = DateTime.fromMicrosecondsSinceEpoch(
              d.getInt64(p, Endian.little),
              isUtc: true,
            );
            p += 8;
          case _tBool:
            value = b[p++] != 0;
          default:
            int len = d.getUint32(p, Endian.little);
            p += 4;
            if (tag == _tBytes) {
              value = Uint8List.fromList(Uint8List.sublistView(b, p, p + len));
            } else {
              value = tag == _tJson
                  ? _json(b, p, p + len)
                  : tag == _tLongText
                  ? _maybeJson(b, p, p + len)
                  : _text(b, p, len);
            }
            p += len;
        }
        if (values == null) {
          row![names[c]] = value;
        } else {
          values[c] = value;
        }
      }
      if (values == null) continue;
      if (hidden.isNotEmpty) {
        for (int c in hidden) {
          values[c] = null;
        }
      }
      fastRows!.add(MysqlNativeRow._(known, values));
    }
    return fastRows == null
        ? MysqlNativeResult(names, rows, affected, insertId)
        : MysqlNativeRows._(names, fastRows, affected, insertId);
  }

  /// true when [b] from [start] to [end] has the bytes of [head]
  static bool _same(Uint8List head, Uint8List b, int start, int end) {
    if (head.length != end - start) return false;
    for (int i = 0; i < head.length; i++) {
      if (head[i] != b[start + i]) return false;
    }
    return true;
  }

  static String _text(Uint8List b, int at, int len) {
    // ASCII text skips the decoder object that each decode makes
    int end = at + len;
    int i = at;
    while (i < end && b[i] < 0x80) {
      i++;
    }
    if (i == end) return String.fromCharCodes(b, at, end);
    // a bad byte gives U+FFFD. A throw here would stop the whole batch of
    // results, and the request would never finish.
    return utf8.decode(
      Uint8List.sublistView(b, at, at + len),
      allowMalformed: true,
    );
  }

  /// Simple JSON goes through [_QuickJson]. [_QuickJson.no] for the rest,
  /// and for a big value: it gains little, and one that is not simple near
  /// its end would be read twice.
  static Object? _quick(Uint8List b, int at, int end) =>
      end - at <= _QuickJson.maxLength
      ? _QuickJson.parse(b, at, end)
      : _QuickJson.no;

  /// A JSON value. Text that is not valid JSON stays text, like in
  /// [_maybeJson], so bad data from the server does not throw.
  static Object? _json(Uint8List b, int at, int end) {
    Object? v = _quick(b, at, end);
    return identical(v, _QuickJson.no) ? _orText(_text(b, at, end - at)) : v;
  }

  /// MariaDB: text that is a JSON object or array is decoded
  static Object? _maybeJson(Uint8List b, int at, int end) {
    if (at < end && (b[at] == 0x7b || b[at] == 0x5b)) {
      return _json(b, at, end);
    }
    String text = _text(b, at, end - at);
    String t = text.trimLeft();
    if (!t.startsWith('{') && !t.startsWith('[')) return text;
    return _orText(text);
  }

  static Object? _orText(String text) {
    try {
      return jsonDecode(text);
    } on FormatException {
      return text;
    }
  }
}

/// The columns of one result: the bytes they came in and their names.
class _Columns {
  _Columns(this.head, this.names)
    : index = _indexOf(names),
      _seen = List<String?>.filled(names.length, null);

  final Uint8List head;
  final List<String> names;

  /// column name to the place of its value in a row, in the order of the
  /// columns. Shared by all rows of this sql, so it never changes.
  final Map<String, int> index;

  /// Two columns with the same name (eg. `select a.id, b.id`): the key
  /// keeps the place of the first one and gets the value of the last one,
  /// like a map that gets the columns one after the other.
  static Map<String, int> _indexOf(List<String> names) {
    Map<String, int> index = <String, int>{};
    for (int c = 0; c < names.length; c++) {
      index[names[c]] = c;
    }
    return index;
  }

  /// the places that a later column with the same name hides. No key
  /// finds them, so a row keeps no value there.
  late final List<int> hidden = <int>[
    for (int c = 0; c < names.length; c++)
      if (index[names[c]] != c) c,
  ];

  /// per place: the last key object that found it. Code reads a row
  /// with the same constant keys each time (like a generated
  /// `fromMap`), so the next read finds the place by `identical`, with
  /// no hash and no compare of the text.
  // ponytail: a scan of all places, so a key that is never identical
  // (made at run time) costs that scan too. Fine for normal tables.
  final List<String?> _seen;

  /// the place of the value of [key] in a row, or null
  int? place(Object? key) {
    if (key is! String) return null;
    List<String?> seen = _seen;
    for (int c = 0; c < seen.length; c++) {
      if (identical(seen[c], key)) return c;
    }
    int? i = index[key];
    if (i != null) seen[i] = key;
    return i;
  }
}

/// One row of [MysqlNativePoolRows.queryRows] and
/// [MysqlNativePoolRows.streamRows]: a map of column name to value. All
/// rows of one sql share the column [_index], so a row holds only a list
/// of its values. A plain row of [MysqlNativePool.query] is a new
/// `LinkedHashMap` that gets each column one by one (and grows on the
/// way).
///
/// It acts like a normal [Map]: a new value for a column changes the row
/// only. When a key is added or removed, the row first makes its own map,
/// so the shared index never changes.
///
/// It is not a `LinkedHashMap`, so Dart can not send it to an isolate of
/// another isolate group (`Isolate.spawnUri`). `Map.of(row)` gives a plain
/// map with the same keys and values.
final class MysqlNativeRow extends MapBase<String, dynamic> {
  MysqlNativeRow._(this._columns, this._values);

  final _Columns _columns;
  Map<String, int> get _index => _columns.index;
  List<Object?> _values;

  /// the row after a key was added or removed. Then it has all keys.
  Map<String, dynamic>? _own;

  Map<String, dynamic> _ownMap() {
    Map<String, dynamic>? own = _own;
    if (own != null) return own;
    own = <String, dynamic>{};
    for (MapEntry<String, int> e in _index.entries) {
      own[e.key] = _values[e.value];
    }
    // the map has the values now: a removed one must not stay in memory
    _values = const <Object?>[];
    return _own = own;
  }

  @override
  dynamic operator [](Object? key) {
    Map<String, dynamic>? own = _own;
    if (own != null) return own[key];
    int? i = _columns.place(key);
    return i == null ? null : _values[i];
  }

  @override
  void operator []=(String key, dynamic value) {
    Map<String, dynamic>? own = _own;
    if (own != null) {
      own[key] = value;
      return;
    }
    int? i = _columns.place(key);
    if (i == null) {
      _ownMap()[key] = value;
    } else {
      _values[i] = value;
    }
  }

  @override
  dynamic remove(Object? key) {
    // not a column: no change, so an open iterator goes on
    if (_own == null && !_index.containsKey(key)) return null;
    return _ownMap().remove(key);
  }

  @override
  void clear() {
    Map<String, dynamic>? own = _own;
    if (own == null) {
      _own = <String, dynamic>{};
      _values = const <Object?>[];
    } else {
      own.clear(); // so its open iterators see the change
    }
  }

  /// a live view, like the keys of a normal map
  @override
  Iterable<String> get keys => _RowKeys(this);

  /// straight over the shared index, with no lookup for each key. So
  /// `Map.of(row)` is cheap.
  @override
  void forEach(void Function(String key, dynamic value) action) {
    Map<String, dynamic>? own = _own;
    if (own != null) return own.forEach(action);
    for (MapEntry<String, int> e in _index.entries) {
      action(e.key, _values[e.value]);
      // a key was added or removed, as on a normal map
      if (_own != null) throw ConcurrentModificationError(this);
    }
  }

  @override
  int get length => _own?.length ?? _index.length;

  @override
  bool get isEmpty => length == 0;

  @override
  bool get isNotEmpty => length != 0;

  @override
  bool containsKey(Object? key) =>
      _own?.containsKey(key) ?? _index.containsKey(key);
}

/// A parser for the simple JSON that most JSON values are:
/// ASCII strings with no escapes, integers of up to 18 digits, lists,
/// maps, true, false and null. It gives the same values as the Dart
/// decoder. For other JSON (an escape, a non-ASCII byte, a decimal or
/// exponent, deep nesting, bad JSON) it gives [no], and the caller lets
/// the Dart decoder parse all of the value.
///
/// The Dart decoder makes several objects for each call. For a small
/// value like `["a", "b"]` that is most of the cost.
abstract final class _QuickJson {
  /// the JSON is not simple
  static const Object no = _QuickNo();

  /// the longest JSON text it tries, in bytes
  static const int maxLength = 4096;

  /// lists and maps in lists and maps, at most. The parser is recursive.
  static const int _maxDepth = 64;

  // ponytail: static state, as a parse is sync and does not call out
  static final Uint8List _none = Uint8List(0);
  static Uint8List _b = _none;
  static int _at = 0;
  static int _end = 0;

  static Object? parse(Uint8List b, int at, int end) {
    _b = b;
    _at = at;
    _end = end;
    Object? v = _value(0);
    if (!identical(v, no)) {
      _space();
      if (_at != _end) v = no;
    }
    _b = _none; // keep no row buffer alive
    return v;
  }

  // the loops below work on locals: a static field is a load (and a
  // store) for each byte
  static void _space() {
    Uint8List b = _b;
    int at = _at;
    int end = _end;
    while (at < end) {
      int c = b[at];
      if (c != 0x20 && c != 0x0a && c != 0x0d && c != 0x09) break;
      at++;
    }
    _at = at;
  }

  static Object? _value(int depth) {
    _space();
    if (_at >= _end) return no;
    int c = _b[_at];
    if (c == 0x22) return _string();
    if (c == 0x5b) return depth < _maxDepth ? _list(depth + 1) : no;
    if (c == 0x7b) return depth < _maxDepth ? _map(depth + 1) : no;
    if (c == 0x2d || (c >= 0x30 && c <= 0x39)) return _int();
    if (_word(c == 0x74 ? 'true' : (c == 0x66 ? 'false' : 'null'))) {
      return c == 0x74 ? true : (c == 0x66 ? false : null);
    }
    return no;
  }

  static bool _word(String w) {
    if (_end - _at < w.length) return false;
    for (int i = 0; i < w.length; i++) {
      if (_b[_at + i] != w.codeUnitAt(i)) return false;
    }
    _at += w.length;
    return true;
  }

  /// at the opening quote
  static Object? _string() {
    Uint8List b = _b;
    int end = _end;
    int start = _at + 1;
    for (int at = start; at < end; at++) {
      int c = b[at];
      if (c == 0x22) {
        _at = at + 1;
        return String.fromCharCodes(b, start, at);
      }
      // an escape, a control byte (bad JSON) or a non-ASCII byte
      if (c == 0x5c || c < 0x20 || c >= 0x80) return no;
    }
    return no;
  }

  static Object? _int() {
    Uint8List b = _b;
    int end = _end;
    int at = _at;
    bool minus = b[at] == 0x2d;
    if (minus) at++;
    int start = at;
    int v = 0;
    while (at < end) {
      int c = b[at];
      if (c < 0x30 || c > 0x39) break;
      v = v * 10 + (c - 0x30);
      at++;
    }
    _at = at;
    int digits = at - start;
    if (digits == 0 || digits > 18) return no;
    // a leading zero (bad JSON)
    if (digits > 1 && b[start] == 0x30) return no;
    // a decimal or an exponent
    if (at < end) {
      int c = b[at];
      if (c == 0x2e || c == 0x65 || c == 0x45) return no;
    }
    return minus ? -v : v;
  }

  /// at `[`
  static Object? _list(int depth) {
    _at++;
    List<dynamic> list = <dynamic>[];
    _space();
    if (_at < _end && _b[_at] == 0x5d) {
      _at++;
      return list;
    }
    while (true) {
      Object? v = _value(depth);
      if (identical(v, no)) return no;
      list.add(v);
      _space();
      if (_at >= _end) return no;
      int c = _b[_at++];
      if (c == 0x5d) return list;
      if (c != 0x2c) return no;
    }
  }

  /// at `{`
  static Object? _map(int depth) {
    _at++;
    Map<String, dynamic> map = <String, dynamic>{};
    _space();
    if (_at < _end && _b[_at] == 0x7d) {
      _at++;
      return map;
    }
    while (true) {
      _space();
      if (_at >= _end || _b[_at] != 0x22) return no;
      Object? key = _string();
      if (identical(key, no)) return no;
      _space();
      if (_at >= _end || _b[_at++] != 0x3a) return no;
      Object? v = _value(depth);
      if (identical(v, no)) return no;
      map[key as String] = v;
      _space();
      if (_at >= _end) return no;
      int c = _b[_at++];
      if (c == 0x7d) return map;
      if (c != 0x2c) return no;
    }
  }
}

final class _QuickNo {
  const _QuickNo();
}

/// The keys of a [MysqlNativeRow]. Like the keys of a normal map, it is a live
/// view, and an iterator throws when a key is added or removed.
final class _RowKeys extends Iterable<String> {
  _RowKeys(this._row);

  final MysqlNativeRow _row;

  @override
  Iterator<String> get iterator {
    Map<String, dynamic>? own = _row._own;
    if (own != null) return own.keys.iterator;
    return _IndexKeys(_row, _row._index.keys.iterator);
  }

  @override
  int get length => _row.length;

  @override
  bool get isEmpty => _row.isEmpty;

  @override
  bool contains(Object? element) => _row.containsKey(element);
}

/// The keys of a row with no map of its own. An add or a remove makes that
/// map, so the next step throws, as on a normal map.
final class _IndexKeys implements Iterator<String> {
  _IndexKeys(this._row, this._keys);

  final MysqlNativeRow _row;
  final Iterator<String> _keys;

  @override
  bool moveNext() {
    if (_row._own != null) throw ConcurrentModificationError(_row);
    return _keys.moveNext();
  }

  @override
  String get current => _keys.current;
}

class _Pending {
  _Pending(this.sql, this.pool, this.tx, this.token, this.fast);

  /// the sql of the request, to find the columns it had before
  final String sql;
  final int pool;
  final int tx;
  final MysqlCancelToken? token;

  /// the rows are [MysqlNativeRow]s, not plain maps
  final bool fast;
  int id = 0;

  /// a query or execute
  Completer<MysqlNativeResult>? completer;

  /// a stream
  StreamController<MysqlNativeResult>? controller;

  /// a stream: chunks the listener took while paused, to ask for on resume
  int owed = 0;

  /// a stream: a chunk was sent
  bool sent = false;
}

/// For tests only (not exported by the package): the next result of [sql]
/// with these column bytes (u16 length and name, for each column) can not be
/// read, so its record goes to `_Link._bad`.
void debugPoisonColumns(String sql, List<int> bytes) {
  _Link._columns[sql] = _Columns(Uint8List.fromList(bytes), const <String>[]);
}

/// For tests only (not exported by the package): true when the columns of
/// [sql] are in the cache.
bool debugColumnsCached(String sql) => _Link._columns.containsKey(sql);

/// For tests only (not exported by the package): reads [b] like a JSON cell.
Object? debugJson(Uint8List b) => _Link._json(b, 0, b.length);

/// For tests only (not exported by the package): reads [b] like a MariaDB
/// LONGTEXT cell.
Object? debugLongText(Uint8List b) => _Link._maybeJson(b, 0, b.length);

/// For tests only (not exported by the package): reads [b] like a text cell.
String debugText(Uint8List b) => _Link._text(b, 0, b.length);

/// For tests only (not exported by the package): the values that a row of a
/// result keeps.
List<Object?> debugRowValues(Map<String, dynamic> row) =>
    (row as MysqlNativeRow)._values;
