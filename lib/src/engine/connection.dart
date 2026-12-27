import 'dart:collection';
import 'dart:developer' show Timeline;
import 'dart:ffi' show Int64Pointer;
import 'dart:math' show max, min;
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/pool.dart';
import 'package:dox_mysql_native/src/engine/login.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/relay.dart';
import 'package:dox_mysql_native/src/engine/request.dart';
import 'package:dox_mysql_native/src/engine/server_name.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/engine/stop.dart';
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
final class MysqlConnection extends PoolConnection with PacketWriter {
  MysqlConnection(super.pool, super.slot, super.born, super.last);

  late final MysqlSettings _settings = pool.settings! as MysqlSettings;
  final Packets _packets = Packets();

  /// see [Login.jsonText]
  int _jsonText = JsonText.never;

  /// see [Login.eofs]
  bool _eofs = false;

  // ---- the commands with no whole answer yet ----

  /// In the order of the commands. The queue at [head] has only the requests of
  /// the app, and also the ones in [_held].
  Reply? _next;
  Reply? _newest;

  void _expect(Reply reply) {
    Reply? last = _newest;
    last == null ? _next = reply : last.after = reply;
    _newest = reply;
  }

  /// The first one has its whole answer.
  void _shift() {
    Reply first = _next!;
    _next = first.after;
    if (_next == null) _newest = null;
    first.after = null;
  }

  /// A command that no request of the app waits for.
  void _runInternal(
    int com,
    Uint8List text, {
    ServerName? name,
    bool isReset = false,
  }) {
    command(com, text);
    int now = Timeline.now;
    _expect(Internal(now, name: name, isReset: isReset));
    engine
      ..touch(this)
      ..dueAt(now + pool.timeout);
  }

  /// The base knows only the requests of the app. With no answer to a command
  /// of the driver, the connection would never be free, and never end.
  @override
  int expire() {
    int next = super.expire();
    Reply? first = _next;
    if (state != PoolConnection.ready || first is! Internal) return next;
    // the server works on it since the answer before it
    int at = max(first.at, last) + pool.timeout;
    if (engine.now < at) return min(next, at);
    lost(pool.timedOut());
    return next;
  }

  @override
  bool get isFree => _next == null && super.isFree;

  // ---- moves ----

  @override
  void restore(List<Object?> state) {
    _uses = state[0]! as int;
    _count = state[1]! as int;
    _jsonText = state[2]! as int;
    _eofs = state[3]! as bool;
    _canReset = state[4]! as bool;
  }

  @override
  List<Object?> save(BytesBuilder fresh) {
    for (Statement s in _statements.values) {
      s.at < 0 ? fresh.add(s.record) : moved!.use(s.at, s.used);
    }
    return <Object?>[_uses, _count, _jsonText, _eofs, _canReset];
  }

  // ---- the login ----

  late final Login _login = _settings.login();

  /// the server sent its first packet
  bool _isGreeted = false;

  /// the number of the last packet
  int _seq = 0;

  /// The server speaks first.
  @override
  void connected() =>
      state = hasTls ? PoolConnection.asking : PoolConnection.greeting;

  /// The greeting before TLS.
  Uint8List _hello = Uint8List(0);

  /// A real one has less than 200 bytes.
  static const int _longestHello = 1 << 12;

  @override
  void asked() {
    Uint8List part = Uint8List(_longestHello);
    int count = c.recv(fd, part, part.length);
    if (count < 0) {
      int error = c.errno();
      if (c.isWait(error)) return;
      return lost(engine.driver.talkError(error));
    }
    if (count == 0) return lost(engine.driver.hungUp());
    Uint8List hello = _hello = Uint8List.fromList(<int>[
      ..._hello,
      ...part.take(count),
    ]);
    try {
      if (!_packets.read(hello, 0, hello.length)) {
        if (hello.length > _longestHello) throw badPacket();
        return;
      }
      _login.greet(
        Uint8List.sublistView(hello, _packets.start, _packets.end),
        tls: true,
      );
      if (_packets.next != hello.length) throw Login.early();
    } on MysqlException catch (e) {
      return lost(e);
    }
    _isGreeted = true;
    _seq = packet(_packets.seq + 1, _login.sslRequest);
    flush();
    if (state == PoolConnection.closed) return;
    // what is left would go through TLS. A new socket always takes 36 bytes.
    if (len > 0) return lost(engine.driver.hungUp());
    startTls();
  }

  @override
  void secured() {
    state = PoolConnection.greeting;
    _reply(_login.response);
  }

  void _reply(Uint8List payload) {
    _seq = packet(_seq + 1, payload);
    engine.touch(this);
  }

  @override
  void greet(Uint8List b, ByteData d, int end) {
    Packets packets = _packets;
    try {
      while (state == PoolConnection.greeting && packets.read(b, at, end)) {
        at = packets.next;
        _seq = packets.seq;
        Uint8List payload = Uint8List.sublistView(
          b,
          packets.start,
          packets.end,
        );
        if (!_isGreeted) {
          _isGreeted = true;
          _login.greet(payload, tls: false);
          _reply(_login.response);
          continue;
        }
        // nobody can read a Unix socket
        bool safe = hasTls || _settings.unixPath != null;
        Uint8List? answer = _login.answer(payload, safe: safe);
        if (answer != null) _reply(answer);
        if (_login.ready) _enter();
      }
    } on MysqlException catch (e) {
      throw Broken(e);
    }
  }

  /// The login is done. The question for the name goes out with the first
  /// commands, so nobody waits for it.
  void _enter() {
    _jsonText = _login.jsonText;
    _eofs = _login.eofs;
    if (_settings.serverKill && _settings.unixPath == null) {
      Uint8List sql = ServerName.sql(maria: _login.maria);
      _runInternal(Com.query, sql, name: ServerName(eofs: _eofs));
    } else {
      tellKey(KillKey.of(_login.thread, Uint8List(0)));
    }
    opened();
  }

  // ---- requests ----

  /// the requests that wait for the id of a statement, or behind one that does
  final Queue<MysqlRequest> _held = Queue<MysqlRequest>();

  /// How many in [_held] can change what a PREPARE sees (eg. a CREATE TABLE, or
  /// a USE as text). No PREPARE goes out before them.
  int _heldChanges = 0;

  /// A request ran since the last COM_RESET_CONNECTION.
  bool _isUsed = false;

  /// The server took a COM_RESET_CONNECTION before.
  bool _canReset = false;

  @override
  void put(covariant MysqlRequest request, List<Object?> values) {
    int count = request.count;
    // first: a bad value throws
    if (count > 0 && request.tail == null) MysqlRequest.scratch.write(values);
    _isUsed = true;
    if (request.isEnd) {
      // until the server says that it worked, see [_done]
      reserve(true);
    } else if (request.sql.isDdl) {
      // Changed when it is sent: the commands after it on this connection run
      // after it too. And when it is done: another connection can prepare a
      // statement while it runs, and that one has the old types.
      pool.schemaChanged();
    }
    if (count == 0) {
      if (_held.isNotEmpty) return _hold(request);
      command(Com.query, request.sql.bytes);
      return _expect(request);
    }
    Statement statement = _statementOf(request);
    if (!statement.isAsked && _heldChanges == 0) _prepare(statement);
    if (statement.id < 0 || _held.isNotEmpty) {
      request.prepared = statement;
      statement.waiting++;
      _hold(request);
    } else {
      MysqlException? error = _wrongCount(statement, request);
      if (error != null) {
        MysqlRequest.scratch.reset();
        throw error;
      }
      _execute(request, statement);
      _expect(request);
    }
    _evict();
  }

  void _hold(MysqlRequest request) {
    if (request.count > 0) {
      request.tail ??= MysqlRequest.takeScratch();
    }
    request.isHeld = true;
    _held.add(request);
    if (_changes(request)) _heldChanges++;
  }

  static bool _changes(MysqlRequest request) =>
      request.count == 0 || request.sql.isDdl;

  void _execute(MysqlRequest request, Statement statement) {
    Uint8List? tail = request.tail;
    if (tail != null) {
      execute(statement.id, tail, tail.length);
      request.tail = null;
    } else {
      ParamWriter scratch = MysqlRequest.scratch;
      execute(statement.id, scratch.out, scratch.len);
      // a big one does not stay
      scratch.reset();
    }
  }

  static MysqlException? _wrongCount(Statement s, MysqlRequest request) =>
      s.count == request.count
      ? null
      : MysqlException(
          'dox_mysql_native: the statement takes ${s.count} parameters but '
          '${request.count} were given',
        );

  /// Sends the requests of [_held] that can go now, in their order.
  void _release() {
    while (_held.isNotEmpty) {
      MysqlRequest request = _held.first;
      Statement? statement = request.prepared;
      if (!request.isUnsent && statement != null) {
        request.error =
            statement.error ??
            (statement.id < 0 ? null : _wrongCount(statement, request));
        if (request.error != null) {
          request.isUnsent = true;
        } else if (statement.id < 0) {
          if (!statement.isAsked) _prepareHeld();
          return;
        }
      }
      _held.removeFirst();
      if (_changes(request)) _heldChanges--;
      request
        ..isHeld = false
        ..prepared = null;
      if (statement != null && --statement.waiting == 0 && !statement.isAsked) {
        // its only request was cancelled
        _statements.remove(statement.key);
        _count--;
      }
      if (!request.isUnsent) {
        statement == null
            ? command(Com.query, request.sql.bytes)
            : _execute(request, statement);
        engine.touch(this);
      }
      _expect(request);
    }
  }

  /// Asks for all statements of [_held] up to the next command that can change
  /// what a PREPARE sees, so they take one round trip.
  void _prepareHeld() {
    for (MysqlRequest request in _held) {
      if (request.count == 0) return;
      Statement? statement = request.prepared;
      if (!request.isUnsent && statement != null && !statement.isAsked) {
        _prepare(statement);
      }
      if (_changes(request)) return;
    }
  }

  /// After an answer: what can go on now.
  void _goOn() {
    while (true) {
      Reply? first = _next;
      if (first is! MysqlRequest || !first.isUnsent) break;
      _shift();
      pop(first);
      first.fail(first.error ?? engine.driver.cancelled());
    }
    if (holds && head == null) proceed();
    _tryStop();
  }

  // ---- statements ----

  /// the ones that this isolate used
  final Map<int, Statement> _statements = <int, Statement>{};

  /// how many the server has, also the ones that are only in [moved]
  int _count = 0;
  int _uses = 0;

  /// The statement for [request], from the cache or a new one.
  ///
  // ponytail: a change of a table by another process is not seen. MySQL gives
  // no error for it: it prepares the statement again by itself, with the old
  // types of the parameters.
  Statement _statementOf(MysqlRequest request) {
    Uint8List sql = request.sql.bytes;
    Uint8List tail = request.tail ?? MysqlRequest.scratch.out;
    int from = ParamWriter.typesAt(request.count);
    int bytes = 2 * request.count;
    int key = Statement.keyOf(
      request.sql,
      pool.schema.value,
      tail,
      from,
      bytes,
    );
    Statement? statement;
    while ((statement = _statements[key]) != null) {
      if (statement!.isFor(sql, tail, from, bytes)) break;
      key++; // another one with the same hash
    }
    if (statement == null) {
      Uint8List types = tail.sublist(from, from + bytes);
      statement = _fromMoved(key, sql, types);
      if (statement == null) {
        // not one that is only in [moved]
        while (_statements.containsKey(key) || (moved?.find(key) ?? -1) >= 0) {
          key++;
        }
        statement = Statement(key, sql, types);
        _count++;
      }
      _statements[statement.key] = statement;
    }
    statement.used = ++_uses;
    return statement;
  }

  /// One that another isolate prepared.
  Statement? _fromMoved(int key, Uint8List sql, Uint8List types) {
    MovedStatements? moved = this.moved;
    if (moved == null) return null;
    for (int at; (at = moved.find(key)) >= 0; key++) {
      if (moved.isFor(at, sql, types)) {
        return Statement.moved(key, sql, types, at, moved.name(at));
      }
    }
    return null;
  }

  void _prepare(Statement statement) {
    statement.isAsked = true;
    command(Com.prepare, statement.sql);
    _expect(statement);
    // it can come after the answer to another one
    engine.touch(this);
  }

  /// Closes the statements used longest ago while there are too many. One that
  /// a request waits for stays.
  // ponytail: a scan of the cache (32 by default), only while it is over
  void _evict() {
    while (_count > _settings.statements) {
      Statement? oldest;
      for (Statement s in _statements.values) {
        if (s.id < 0 || s.waiting > 0) continue;
        if (oldest == null || s.used < oldest.used) oldest = s;
      }
      int least = oldest?.used ?? _uses + 1;
      int found = oldest?.at ?? -1;
      MovedStatements? moved = this.moved;
      if (moved != null) {
        for (int at = 0; at < moved.end; at = moved.next(at)) {
          if (!moved.isLive(at) || moved.used(at) >= least) continue;
          // it has a newer time here
          if (_statements.containsKey(moved.key(at))) continue;
          least = moved.used(at);
          found = at;
          oldest = Statement.moved(-1, _none, _none, at, moved.name(at));
        }
      }
      if (oldest == null) return;
      closeStatement(oldest.id);
      if (found >= 0) moved!.remove(found);
      if (identical(_statements[oldest.key], oldest)) {
        _statements.remove(oldest.key);
      }
      _count--;
    }
  }

  static final Uint8List _none = Uint8List(0);

  // ---- streams and cancels ----

  @override
  void more(StopRequest request) => resume();

  /// Ends [request] for the app, now or with the answer of the server. Also with
  /// a KILL when [StopRequest.quiet]: in a transaction it ends only the query.
  @override
  void stopping(covariant MysqlStop request) {
    request.list = null;
    if (request.isHeld) {
      request.isUnsent = true;
      request.fail(engine.driver.cancelled());
      return;
    }
    // the rest of its rows must go
    resume();
    if (_settings.serverKill) {
      _tryStop();
    } else {
      request.fail(engine.driver.cancelled());
    }
  }

  static final Sql _nothing = Sql.of('DO 0');

  /// Stops the first request when it is cancelled, and nothing else is on the
  /// way: a KILL can come late, and would hit the next one. Else it runs to its
  /// end.
  void _tryStop() {
    PoolRequest? first = head;
    if (first is! MysqlStop || !first.cancelled || first.isOver) return;
    if (first.next != null || first.after != null) return;
    if (identical(_next, first)) sendCancel();
  }

  @override
  Future<void> stop() async {
    bool isSent = await stopByKeeper();
    if (state != PoolConnection.ready) return;
    if (isSent) {
      // The query can be over before the KILL: then the server keeps it for the
      // next command, which is this one. All others wait until here.
      _runInternal(Com.query, _nothing.bytes);
      if (tx == 0) retire();
      return;
    }
    // it runs on, and only its connection waits for it
    PoolRequest? first = head;
    if (first is MysqlStop && first.cancelled) {
      first.fail(engine.driver.cancelled());
    }
  }

  // ---- answers ----

  @override
  int needOf(ByteData d, int rest) => _packets.need(d, rest);

  @override
  void replies(Uint8List b, ByteData d, int end) {
    Packets packets = _packets;
    try {
      while (packets.read(b, at, end)) {
        int start = packets.start;
        int stop = packets.end;
        // before the work: after a bad value the loop goes on behind it
        at = packets.next;
        Reply? reply = _next;
        if (reply is MysqlRequest) {
          _answer(reply, b, d, start, stop);
        } else {
          _answerOther(reply, b, start, stop);
        }
        // the listener of a stream can do anything
        if (paused || state != PoolConnection.ready) return;
      }
    } on MysqlException catch (e) {
      throw Broken(e);
    }
    if (_isUsed && _next == null && load == 0 && tx == 0) _reset();
  }

  /// It is free: the next user gets a new session.
  void _reset() {
    _isUsed = false;
    if (!_settings.reset) return;
    // the server forgets them
    _statements.clear();
    _count = 0;
    MovedStatements? moved = this.moved;
    if (moved != null) {
      for (int at = 0; at < moved.end; at = moved.next(at)) {
        moved.remove(at);
      }
    }
    // An old server or a proxy can refuse it, so nothing goes out behind the
    // first one: that would run in the old session.
    if (!_canReset) reserve(true);
    _runInternal(Com.reset, _none, isReset: true);
  }

  // The steps of the answer to a query.
  static const int _head = 0;
  static const int _columns = 1;
  static const int _rows = 2;

  /// The EOF packet behind the columns, see [Login.eofs].
  static const int _eof = 3;

  int _step = _head;

  /// Still in the first result: the one that the app gets.
  bool _isFirst = true;

  /// column definitions that are still to come
  int _left = 0;
  final ColumnReader _reader = ColumnReader();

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
      // the next results are read and dropped
      if (_isFirst) _row(request, b, d, start, stop);
      return;
    }
    if (_step == _columns) {
      if (_isFirst && request.wantsRows) {
        Columns? columns = _reader.add(b, d, start, stop);
        if (columns != null) request.takes(request.sql.columns = columns);
      }
      if (--_left == 0) _step = _eofs ? _eof : _rows;
      return;
    }
    if (_step == _eof) {
      if (first == 0xFF) return _failed(request, b, start, stop);
      if (first != 0xFE || stop - start != 5) throw badPacket();
      _step = _rows;
      return;
    }
    if (first == 0x00) return _ok(request, b, start, stop);
    if (first == 0xFF) return _failed(request, b, start, stop);
    // also 0xFB, a request for a file of this machine
    int count = first < 0xFB ? first : Fields(b, start, stop).lenenc();
    if (count < 1 || count > 0xFFFF) throw badPacket();
    _left = count;
    _step = _columns;
    if (_isFirst && request.wantsRows) {
      _reader.start(count, request.sql.columns, _jsonText);
    }
  }

  void _row(
    MysqlRequest request,
    Uint8List b,
    ByteData d,
    int start,
    int stop,
  ) {
    RowList? list = request.list;
    if (list == null) {
      if (request is MysqlRelay && !request.keep(b, start, stop)) pause();
      return;
    }
    bool binary = request.count > 0;
    if (binary && b[start] != 0) throw badPacket();
    try {
      list.add(b, d, start, stop, binary);
    } on MysqlException {
      rethrow;
    } on Object catch (e) {
      // only this request fails, and its other rows are dropped
      MysqlException error = MysqlException('bad result: $e');
      request
        ..error = error
        ..list = null;
      if (request.chunk > 0) (request as MysqlStop).isBad(error);
      return;
    }
    if (list.length == request.chunk && !(request as MysqlStop).give()) {
      pause();
    }
  }

  /// The end of one result.
  void _ok(MysqlRequest request, Uint8List b, int start, int stop) {
    OkPacket ok = _step == _rows && _eofs
        ? OkPacket.eof(b, start, stop)
        : OkPacket(b, start, stop);
    if (_isFirst) {
      _isFirst = false;
      request
        ..affected = ok.affected
        ..insertId = ok.insertId;
    }
    _step = _head;
    if (!ok.more) _done(request);
  }

  void _failed(MysqlRequest request, Uint8List b, int start, int stop) {
    MysqlException error = _errorOf(b, start, stop);
    request.error ??= error;
    _done(request);
  }

  /// SQL state 08S01: the server can close the connection after this error, eg.
  /// a packet over `max_allowed_packet`. The close can come later than the next
  /// request, so the pool gives this connection to nobody else.
  MysqlException _errorOf(Uint8List b, int start, int stop) {
    MysqlException error = errorOf(b, start, stop);
    if (error.sqlState == '08S01') retire();
    return error;
  }

  static final Uint8List _rollback = MysqlRequest.sqlOf(PoolRequest.isRollback)
      .bytes;

  /// The answer to [request] is all there.
  void _done(MysqlRequest request) {
    _isFirst = true;
    _step = _head;
    _shift();
    pop(request);
    Object? error = request.error;
    if (request.isEnd) {
      // a failed COMMIT: nothing may stay open
      if (error != null) _runInternal(Com.query, _rollback);
      reserve(false);
    } else if (request.sql.isDdl) {
      pool.schemaChanged();
    }
    if (error == null) {
      request.complete();
    } else {
      // a failed begin: no transaction on this connection
      if (request.kind == PoolRequest.isBegin && tx == request.tx) {
        engine.forget(this);
      }
      request.fail(error, request.stack);
    }
    _goOn();
  }

  /// The answer to a PREPARE or to a command of the driver itself.
  void _answerOther(Reply? reply, Uint8List b, int start, int stop) {
    if (start == stop) throw badPacket();
    if (reply is Statement) return _prepared(reply, b, start, stop);
    if (reply is! Internal) {
      // eg. the server closes a connection that nobody used
      if (b[start] == 0xFF) throw errorOf(b, start, stop);
      throw MysqlException('dox_mysql_native: an answer for no command');
    }
    ServerName? name = reply.name;
    if (name != null) {
      if (!name.read(b, start, stop)) return;
      tellKey(KillKey.of(_login.thread, name.value));
    } else if (b[start] == 0xFF) {
      // The old session is still there, eg. an old server does not know the
      // command. So the next user gets another connection.
      // ponytail: COM_CHANGE_USER does it on an old server with no new login
      if (reply.isReset) retire();
      _errorOf(b, start, stop);
    } else if (b[start] != 0x00) {
      throw badPacket();
    }
    if (reply.isReset && !_canReset) {
      _canReset = b[start] == 0x00;
      reserve(false);
    }
    _shift();
    _goOn();
  }

  void _prepared(Statement statement, Uint8List b, int start, int stop) {
    if (statement.skip > 0) {
      if (--statement.skip > 0) return;
    } else if (b[start] == 0xFF) {
      statement.error = _errorOf(b, start, stop);
      _statements.remove(statement.key);
      _count--;
    } else {
      Fields f = Fields(b, start, stop);
      if (f.u8() != 0x00) throw badPacket();
      int id = f.u32();
      int columns = f.u16();
      statement
        ..id = id
        ..count = f.u16()
        ..skip = columns + statement.count;
      if (_eofs) {
        // one behind each list
        if (columns > 0) statement.skip++;
        if (statement.count > 0) statement.skip++;
      }
      if (statement.skip > 0) return;
    }
    _shift();
    _release();
    _evict();
    _goOn();
  }
}
