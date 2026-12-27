import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_mysql_native/dox_mysql_native.dart';

/// Plays a MySQL server on a loopback port, for the fuzz targets: each
/// connection gets the same bytes, [stream], in pieces of [piece] bytes.
/// Then the server closes its side, so a query with no answer ends too.
class FakeServer {
  /// [greets]: the server sends a greeting and takes the login, and [stream]
  /// is the answer to the first bytes after it. Else [stream] goes out when
  /// the connection opens: a MySQL server speaks first.
  FakeServer({required this.greets});

  final bool greets;
  late ServerSocket _server;
  Uint8List stream = Uint8List(0);
  int piece = 1;

  /// the greeting says that it is a MariaDB server
  bool maria = false;

  /// The MariaDB server offers the extra field of the columns, so the driver
  /// reads it in each one.
  bool marks = false;

  /// More options for the URL of the pool. With `server_kill=false` the
  /// connection does not ask the server for its name after the login.
  String options = '&server_kill=false';

  /// A greeting with all capabilities but TLS, for `mysql_native_password`.
  Uint8List get _greeting {
    List<int> payload = <int>[
      10,
      ...(maria ? '11.4.2-MariaDB' : '8.4.0').codeUnits,
      ...<int>[0, 7, 0, 0, 0],
      ...'abcdefgh'.codeUnits,
      // MariaDB has no LONG_PASSWORD: then its own bits are behind the filler
      ...<int>[0, marks ? 0xFE : 0xFF, 0xF7, 45, 2, 0, 0xFF, 0xFF, 21],
      ...<int>[0, 0, 0, 0, 0, 0, marks ? 8 : 0, 0, 0, 0],
      ...'ijklmnopqrst'.codeUnits,
      0,
      ...'mysql_native_password'.codeUnits,
      0,
    ];
    return Uint8List.fromList(<int>[payload.length, 0, 0, 0, ...payload]);
  }

  /// the OK packet for the login
  static const List<int> _welcome = <int>[7, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0];

  Future<void> start() async {
    _server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    _server.listen(_serve);
  }

  Future<void> stop() => _server.close();

  void _serve(Socket socket) {
    socket.setOption(SocketOption.tcpNoDelay, true);
    // a client that fails closes at once: a write after that is no error of
    // the target
    socket.done.ignore();
    int turn = 0;
    if (greets) {
      socket.add(_greeting);
    } else {
      unawaited(_send(socket, stream, piece));
    }
    // it reads to the end, so the client never gets a reset in place of
    // the bytes
    socket.listen(
      (Uint8List _) {
        if (!greets) return;
        if (turn == 0) socket.add(_welcome);
        if (turn == 1) unawaited(_send(socket, stream, piece));
        turn++;
      },
      onError: (_) {},
      onDone: socket.destroy,
    );
  }

  static Future<void> _send(Socket socket, Uint8List bytes, int piece) async {
    try {
      for (int at = 0; at < bytes.length; at += piece) {
        int end = at + piece < bytes.length ? at + piece : bytes.length;
        socket.add(Uint8List.sublistView(bytes, at, end));
        if (end < bytes.length) await socket.flush();
      }
      await socket.close();
    } on Object {
      // the client left
    }
  }

  /// Runs the requests of [setup] (one byte for each) on a new pool with one
  /// connection, with [stream] from the server in pieces of [piece] bytes.
  /// Gives what each request got, as text. The bits of a setup byte:
  /// - 1: fast rows (`queryRows`, `streamRows`).
  /// - 2: with a parameter, so it is a prepared statement.
  /// - 4: a stream, 2 rows at a time.
  /// - 8: `execute`, which wants no rows.
  /// - 16: the same SQL as the others with this bit (cached columns, a cached
  ///   statement).
  /// - 32: in a transaction of its own.
  // ponytail: no request is cancelled here, so no kill connection opens: the
  // server would have to play a second one. test/bad_server_test.dart and
  // test/engine_test.dart have the kill connection with bad bytes.
  Future<List<String>> run(List<int> setup, Uint8List stream, int piece) async {
    this.stream = stream;
    this.piece = piece;
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://u:pw@127.0.0.1:${_server.port}/d?pool_max=1&pool_min=0'
      '&reset_connection=false$options',
    );
    try {
      return await Future.wait(<Future<String>>[
        for (int i = 0; i < setup.length; i++) _one(pool, i, setup[i]),
      ]);
    } finally {
      pool.close();
    }
  }

  static Future<String> _one(MysqlNativePool pool, int i, int kind) async {
    bool fast = kind & 1 != 0;
    List<Object?>? values = kind & 2 != 0 ? <Object?>[i] : null;
    String sql =
        'select ${kind & 16 != 0 ? 1 : 100 + i}'
        '${values == null ? '' : ' + ?'}';
    List<Object?> rows = <Object?>[];
    int tx = 0;
    try {
      if (kind & 32 != 0) tx = await pool.begin();
      String got;
      if (kind & 4 != 0) {
        Stream<MysqlNativeResult> chunks = fast
            ? pool.streamRows(
                sql,
                parameters: values,
                transaction: tx,
                chunkSize: 2,
              )
            : pool.stream(
                sql,
                parameters: values,
                transaction: tx,
                chunkSize: 2,
              );
        await for (MysqlNativeResult r in chunks) {
          rows.addAll(r.rows);
        }
        got = 'stream: $rows';
      } else if (kind & 8 != 0) {
        MysqlNativeResult r = await pool.execute(
          sql,
          parameters: values,
          transaction: tx,
        );
        got = 'done: ${r.affectedRows} ${r.insertId}';
      } else {
        MysqlNativeResult r = fast
            ? await pool.queryRows(sql, parameters: values, transaction: tx)
            : await pool.query(sql, parameters: values, transaction: tx);
        got = 'rows: ${r.columns} ${r.rows}';
      }
      if (tx != 0) await pool.commit(tx);
      return got;
    } on MysqlException catch (e) {
      // every other type of error is a failure of the target
      if (tx != 0) await pool.rollback(tx).then(_ignore, onError: _failed);
      return '$rows ${e.runtimeType}: $e';
    }
  }

  static void _ignore(void _) {}

  /// A rollback that fails: only a [MysqlException] is fine.
  static void _failed(Object error, StackTrace stack) {
    if (error is! MysqlException) Error.throwWithStackTrace(error, stack);
  }
}
