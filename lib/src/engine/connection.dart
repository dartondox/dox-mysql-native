import 'dart:collection';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/login.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/pool/connection.dart';
import 'package:dox_mysql_native/src/engine/pool/driver.dart';
import 'package:dox_mysql_native/src/engine/pool/engine.dart';
import 'package:dox_mysql_native/src/engine/pool/request.dart';
import 'package:dox_mysql_native/src/engine/request.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:dox_mysql_native/src/rows.dart';

/// One MySQL connection.
///
/// Commands are pipelined: many can wait for their answers, which come in
/// order. A query with no parameters goes as text. One with parameters is a
/// prepared statement: the first time, its PREPARE goes out at once, and the
/// query waits in [_held] until the server gave the id. The commands after it
/// wait too, so the order stays.
final class MysqlConnection extends PoolConnection {
  MysqlConnection(super.pool)
    : _settings = pool.settings as MysqlSettings,
      super();

  final MysqlSettings _settings;
  late final Login _login = Login(
    user: _settings.user,
    password: _settings.password,
    database: _settings.database,
    foundRows: _settings.foundRows,
    clearText: _settings.clearText,
  );
  final Packets _packets = Packets();

  /// the server sent its first packet
  bool _greeted = false;

  /// the number of the last packet of the login
  int _seq = 0;

  // ---- requests ----

  /// the requests that wait for the id of a statement, or behind one that does
  final Queue<MysqlRequest> _held = Queue<MysqlRequest>();

  /// How many in [_held] can change what a PREPARE sees (eg. a CREATE TABLE, or
  /// a USE as text). No PREPARE goes out before them.
  int _heldChanges = 0;

  /// A request ran since the last COM_RESET_CONNECTION.
  bool _used = false;

  @override
  void write(covariant MysqlRequest request) {
    _used = true;
    if (request.sql.isDdl) {
      // Counted when it is sent: the commands after it on this connection run
      // after it too. And when it is done: another connection can prepare a
      // statement while it runs, and that one has the old types.
      pool.schema++;
    }
    if (request.count == 0) {
      return _held.isEmpty ? _send(request) : _hold(request);
    }
    Statement statement = _statementOf(request);
    if (!statement.isAsked && _heldChanges == 0) _prepare(statement);
    if (statement.id >= 0 && _held.isEmpty) {
      _send(request, statement);
    } else {
      request.statement = statement;
      statement.waiting++;
      _hold(request);
    }
    _evict();
  }

  void _hold(MysqlRequest request) {
    request.keep();
    _held.add(request);
    if (_changes(request)) _heldChanges++;
  }

  static bool _changes(MysqlRequest request) =>
      request.count == 0 || request.sql.isDdl;

  void _send(MysqlRequest request, [Statement? statement]) {
    if (statement == null) {
      command(Com.query, request.sql.bytes);
    } else if (statement.count != request.count) {
      left();
      return request.fail(
        pool.error(
          'the statement takes ${statement.count} parameters but '
          '${request.count} were given',
        ),
      );
    } else {
      Uint8List? tail = request.tail;
      if (tail != null) {
        execute(statement.id, tail, 0, tail.length);
        request.tail = null;
      } else {
        ParamWriter scratch = MysqlRequest.scratch;
        execute(statement.id, scratch.out, 0, scratch.len);
      }
    }
    expect(request);
  }

  /// Sends the requests of [_held] that can go now, in their order.
  void _release() {
    while (_held.isNotEmpty) {
      MysqlRequest request = _held.first;
      Statement? statement = request.statement;
      MysqlException? error = statement?.error;
      if (statement != null && error == null && statement.id < 0) {
        if (!statement.isAsked) _prepare(statement);
        return;
      }
      _held.removeFirst();
      if (_changes(request)) _heldChanges--;
      request.statement = null;
      statement?.waiting--;
      if (error == null) {
        _send(request, statement);
      } else {
        left();
        request.fail(error);
      }
    }
  }

  // ---- statements ----

  final Map<int, Statement> _statements = <int, Statement>{};
  int _uses = 0;

  /// The statement for [request], from the cache or a new one.
  ///
  // ponytail: a change of a table by another process is not seen. MySQL gives
  // no error for it: it prepares the statement again by itself, with the old
  // types of the parameters.
  Statement _statementOf(MysqlRequest request) {
    Sql sql = request.sql;
    int schema = pool.schema;
    Uint8List tail = request.tail ?? MysqlRequest.scratch.out;
    int at = ParamWriter.typesAt(request.count);
    int bytes = 2 * request.count;
    int key = Statement.keyOf(sql, schema, tail, at, bytes);
    Statement? statement;
    while ((statement = _statements[key]) != null) {
      if (statement!.isFor(sql, schema, tail, at, bytes)) break;
      key++; // another one with the same hash
    }
    statement ??= _statements[key] = Statement(
      key,
      sql,
      schema,
      tail.sublist(at, at + bytes),
    );
    statement.used = ++_uses;
    return statement;
  }

  void _prepare(Statement statement) {
    statement
      ..isAsked = true
      ..at = Engine.instance.now;
    command(Com.prepare, statement.sql.bytes);
    expect(statement);
  }

  /// Closes the statements used longest ago while there are too many. One that
  /// a request waits for stays.
  // ponytail: a scan of the cache (32 by default), only while it is over
  void _evict() {
    while (_statements.length > _settings.statements) {
      Statement? oldest;
      for (Statement s in _statements.values) {
        if (s.id < 0 || s.waiting > 0) continue;
        if (oldest == null || s.used < oldest.used) oldest = s;
      }
      if (oldest == null) return;
      _statements.remove(oldest.key);
      closeStatement(oldest.id);
    }
  }

  // ---- the end of a transaction, and of the work ----

  static final Sql _rollback = Sql.of('ROLLBACK');

  @override
  void rollback() {
    ending = true;
    command(Com.query, _rollback.bytes);
    expect(Internal(endsTx: true)..at = Engine.instance.now);
  }

  @override
  void freed() {
    if (!_used || !_settings.reset) return;
    _used = false;
    // the server forgets them
    _statements.clear();
    packet(0, Uint8List.fromList(const <int>[Com.reset]));
    expect(Internal()..at = Engine.instance.now);
  }

  @override
  Uint8List get goodbye =>
      Uint8List.fromList(const <int>[1, 0, 0, 0, Com.quit]);

  @override
  void dropped(Object error) {
    PoolRequest? request = first;
    while (request != null) {
      // it can have run: see [write]
      if (request is MysqlRequest && request.sql.isDdl) pool.schema++;
      request = request.next;
    }
    while (_held.isNotEmpty) {
      left();
      _held.removeFirst().fail(error);
    }
  }

  // ---- the login ----

  /// A packet of the login. [end]: the end of the bytes that came.
  void _greet(Uint8List b, int start, int stop, int end) {
    _seq = _packets.seq;
    Uint8List payload = Uint8List.sublistView(b, start, stop);
    if (_greeted) {
      Uint8List? answer = _login.answer(payload, safe: isSecure);
      if (answer != null) return _reply(answer);
      if (_login.ready) loggedIn();
      return;
    }
    _greeted = true;
    bool tls = _settings.usesTls;
    _login.greet(payload, tls: tls);
    if (!tls) return _reply(_login.response);
    // It can come from someone in the middle: never read it as a packet.
    if (_packets.next != end) {
      throw MysqlException(
        'dox_mysql_native: the server sent data before the TLS handshake',
      );
    }
    _seq = packet(_seq + 1, _login.sslRequest);
    startTls();
  }

  @override
  void secured() => _reply(_login.response);

  void _reply(Uint8List payload) {
    _seq = packet(_seq + 1, payload);
    Engine.instance.touch(this);
  }

  // ---- answers ----

  @override
  int needOf(Uint8List b, int at, int end) => _packets.need(b, at, end);

  @override
  int read(Uint8List b, ByteData d, int at, int end) {
    Packets packets = _packets;
    try {
      while (packets.read(b, at, end)) {
        int start = packets.start;
        int stop = packets.end;
        at = packets.next;
        if (state == PoolConnection.ready) {
          PoolRequest? request = first;
          if (request is MysqlRequest) {
            _answer(request, b, d, start, stop);
          } else {
            _answerOther(request, b, start, stop);
          }
        } else {
          _greet(b, start, stop, end);
          if (state == PoolConnection.shaking) break;
        }
      }
    } on MysqlException catch (e) {
      throw Broken(e);
    }
    return at;
  }

  // The steps of the answer to a query.
  static const int _head = 0;
  static const int _columns = 1;
  static const int _rows = 2;

  int _step = _head;

  /// Still in the first result: the one that the app gets.
  bool _isFirst = true;

  /// column definitions that are still to come
  int _left = 0;
  final ColumnReader _reader = ColumnReader();

  /// The rows of the first result. Null: they are dropped.
  RowList? _list;
  MysqlException? _error;
  int _affected = 0;
  int _insertId = 0;

  /// One packet of the answer to [request].
  void _answer(
    MysqlRequest request,
    Uint8List b,
    ByteData d,
    int start,
    int stop,
  ) {
    if (start == stop) throw badPacket();
    int first = b[start];
    if (_step == _rows) {
      if (first == 0xFE && stop - start < fullPacket) {
        return _ok(request, b, start, stop);
      }
      if (first == 0xFF) return _failed(request, b, start, stop);
      RowList? list = _list;
      if (list == null) return;
      bool binary = request.count > 0;
      if (binary && first != 0) throw badPacket();
      try {
        list.add(b, d, start, stop, binary);
      } on MysqlException {
        rethrow;
      } on Object catch (e) {
        // only this request fails, and its other rows are dropped
        _error ??= MysqlException('bad result: $e');
        _list = null;
      }
      return;
    }
    if (_step == _columns) {
      if (_isFirst && request.wantsRows) {
        Columns? columns = _reader.add(b, d, start, stop);
        if (columns != null) {
          request.sql.columns = columns;
          _list = RowList(columns, request.fast);
        }
      }
      if (--_left == 0) _step = _rows;
      return;
    }
    if (first == 0x00) return _ok(request, b, start, stop);
    if (first == 0xFF) return _failed(request, b, start, stop);
    // also 0xFB, a request for a file of this machine
    int count = Fields(b, start, stop).lenenc();
    if (count < 1 || count > 0xFFFF) throw badPacket();
    _left = count;
    _step = _columns;
    if (_isFirst && request.wantsRows) {
      _reader.start(count, request.sql.columns, _login.maria);
    }
  }

  /// The end of one result.
  void _ok(MysqlRequest request, Uint8List b, int start, int stop) {
    OkPacket ok = OkPacket(b, start, stop);
    if (_isFirst) {
      _isFirst = false;
      _affected = ok.affected;
      _insertId = ok.insertId;
    }
    _step = _head;
    if (!ok.more) return _done(request);
    // the next results are read and dropped
    if (_list != null) {
      _firstRows = _list;
      _list = null;
    }
  }

  /// [_list] while more results come
  RowList? _firstRows;

  void _failed(MysqlRequest request, Uint8List b, int start, int stop) {
    _error ??= errorOf(b, start, stop);
    _done(request);
  }

  /// The answer to [request] is all there.
  void _done(MysqlRequest request) {
    RowList? list = _list ?? _firstRows;
    MysqlException? error = _error;
    _list = _firstRows = null;
    _error = null;
    _isFirst = true;
    _step = _head;
    if (request.sql.isDdl) pool.schema++;
    answered();
    if (request.kind == MysqlRequest.isEnd) ending = false;
    if (error != null) {
      request.fail(error);
      if (request.kind == MysqlRequest.isBegin) Engine.instance.forget(this);
      // a failed COMMIT: nothing may stay open
      if (request.kind == MysqlRequest.isEnd) rollback();
      return;
    }
    if (request.kind == MysqlRequest.isBegin) _insertId = tx;
    request.complete(
      list?.take(_affected, _insertId) ??
          RowList.none(_affected, _insertId, request.fast),
    );
  }

  /// The answer to a PREPARE or to a command of the driver itself.
  void _answerOther(PoolRequest? request, Uint8List b, int start, int stop) {
    if (start == stop) throw badPacket();
    if (request == null) {
      // eg. the server closes a connection that nobody used
      if (b[start] == 0xFF) throw errorOf(b, start, stop);
      throw MysqlException('dox_mysql_native: an answer for no command');
    }
    if (request is Statement) return _prepared(request, b, start, stop);
    // OK or an error, which changes nothing here
    if (b[start] != 0x00 && b[start] != 0xFF) throw badPacket();
    answered();
    if (request is Internal && request.endsTx) ending = false;
  }

  void _prepared(Statement statement, Uint8List b, int start, int stop) {
    if (statement.skip > 0) {
      if (--statement.skip > 0) return;
    } else if (b[start] == 0xFF) {
      statement.error = errorOf(b, start, stop);
      _statements.remove(statement.key);
    } else {
      Fields f = Fields(b, start, stop);
      if (f.u8() != 0x00) throw badPacket();
      statement.id = f.u32();
      int columns = f.u16();
      statement.count = f.u16();
      statement.skip = columns + statement.count;
      if (statement.skip > 0) return;
    }
    answered();
    _release();
    _evict();
  }
}
