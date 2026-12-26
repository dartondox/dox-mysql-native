import 'dart:async';

import 'package:dox_io/pool.dart';
import 'package:dox_mysql_native/src/engine/driver.dart';
import 'package:dox_mysql_native/src/engine/request.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:dox_mysql_native/src/rows.dart';

/// Stops queries. Give it as `cancelToken` to `MysqlNativePool.query`,
/// `MysqlNativePool.execute` or `MysqlNativePool.stream`, then call
/// [cancel].
///
/// - A query that did not start yet does not run.
/// - A running query is stopped on the server with `KILL QUERY`, sent on a
///   new connection. When more queries wait on the same connection, it
///   runs to its end instead, and its rows are dropped.
/// - The KILL is only sent when the new connection reached the same
///   server. Behind a proxy with its own connection ids, turn the KILL off
///   with `serverKill: false` in `MysqlNativePool.open`. Then the query fails
///   at once, but runs to its end on the server. The KILL connection also
///   counts for `max_user_connections`. A KILL that fails prints a warning on
///   stderr.
/// - A query that ended already is not changed.
///
/// The query then fails with a [MysqlQueryCancelledException]. One token
/// can stop many queries. After [cancel], new queries with it fail at
/// once.
class MysqlCancelToken {
  bool _cancelled = false;

  /// the requests with no answer yet
  final Set<MysqlStop> _requests = <MysqlStop>{};

  /// true after [cancel]
  bool get isCancelled => _cancelled;

  /// Stops the queries of this token.
  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    // a copy: each one leaves the set
    for (MysqlStop request in _requests.toList()) {
      request.cancel();
    }
  }
}

/// A request that can be cancelled: a stream, or a query with a token.
///
/// The driver sends one `KILL QUERY` for it, when it is the only command of its
/// connection. After that KILL the server can still have it in mind for the
/// next command, so an empty one goes first.
base class MysqlStop extends MysqlRequest with StopRequest {
  MysqlStop(
    Completer<MysqlNativeResult>? done,
    Sql sql,
    this.pool, {
    this._token,
    this._stream,
    super.count,
    super.wantsRows,
    super.fast,
    super.chunk,
  }) : super(PoolRequest.isQuery, done, sql);

  /// For another isolate.
  MysqlStop.relayed(
    int kind,
    Sql sql, {
    super.count,
    super.wantsRows,
    super.chunk,
  }) : _token = null,
       _stream = null,
       super(kind, null, sql);

  @override
  late Pool pool;

  final MysqlCancelToken? _token;

  /// null: a query
  final MysqlStream<MysqlNativeResult>? _stream;

  /// the listener has some rows
  bool _isGiven = false;

  /// The app has its result or its error.
  bool isOver = false;

  @override
  bool get alone => chunk > 0;

  @override
  List<Object?> get extra => <Object?>[count, wantsRows, chunk];

  /// The engine sends no KILL again: see [MysqlStop].
  @override
  bool get wantsCancel => false;

  @override
  void enter() => _token?._requests.add(this);

  @override
  void takes(Columns columns) {
    if (!cancelled) super.takes(columns);
  }

  /// A stream has a whole chunk. False: the listener is behind.
  bool give() {
    MysqlNativeResult rows = result();
    _isGiven = true;
    // the timeout counts again from here
    at = mysql.now;
    return _stream!.give(rows);
  }

  /// A row can not be read: nobody waits for the others.
  void isBad(Object error) {
    _stream!.fail(error);
    cancel();
  }

  /// See [MysqlRelay].
  @override
  void part(List<Object?> part) {
    if (cancelled) return;
    MysqlException? bad = readRows(part);
    if (bad != null) return isBad(bad);
    if (give()) more();
  }

  @override
  void refuse(Object error) {
    MysqlStream<MysqlNativeResult>? stream = _stream;
    stream == null ? super.refuse(error) : stream.fail(error);
  }

  @override
  void fail(Object error, [StackTrace? stack]) {
    if (isOver) return;
    _end();
    // also when the server did not stop it, or said something else
    if (cancelled) error = MysqlQueryCancelledException();
    _stream?.fail(error, stack);
    super.fail(error, stack);
  }

  @override
  void complete() {
    if (isOver) return;
    if (cancelled) return fail(MysqlQueryCancelledException());
    _end();
    // no empty last chunk, but one result when there was none
    if (_stream != null && (!_isGiven || list!.length > 0)) {
      _stream.give(result());
    }
    _stream?.close();
    super.complete();
  }

  void _end() {
    isOver = true;
    _token?._requests.remove(this);
  }
}

/// One stream of the app. It reads on while the listener keeps up, so at most
/// two chunks are in memory: one that the listener has, and the next one.
final class MysqlStream<R extends MysqlNativeResult> {
  MysqlStream(this._onStart) {
    // sync: only then the pause of the listener is known before the next chunk
    controller = StreamController<R>(
      sync: true,
      onListen: _start,
      onResume: _resume,
      onCancel: _stop,
    );
  }

  /// Sends the request.
  final MysqlStop? Function(MysqlStream<R> stream) _onStart;
  late final StreamController<R> controller;

  /// null before the start
  MysqlStop? _request;

  /// the stream is closed (its request can still run)
  bool _isDone = false;

  /// a chunk came while the listener was paused: go on when it is ready
  bool _isBehind = false;

  void _start() {
    try {
      _request = _onStart(this);
    } on Object catch (e, stack) {
      fail(e, stack);
    }
  }

  void _resume() {
    if (!_isBehind || _isDone) return;
    _isBehind = false;
    _request?.more();
  }

  /// The listener left.
  void _stop() {
    if (_isDone) return;
    _isDone = true;
    _request?.cancel(soft: true);
  }

  /// False: the listener does not want more now.
  bool give(MysqlNativeResult rows) {
    if (_isDone) return true;
    _isBehind = controller.isPaused;
    // the listener runs in this call, and can cancel
    controller.add(rows as R);
    return !_isBehind;
  }

  void close() {
    if (_isDone) return;
    _isDone = true;
    controller.close();
  }

  void fail(Object error, [StackTrace? stack]) {
    if (_isDone) return;
    _isDone = true;
    controller
      ..addError(error, stack)
      ..close();
  }
}
