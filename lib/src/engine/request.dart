import 'dart:async';
import 'dart:typed_data';

import 'package:dox_io/pool.dart';
import 'package:dox_mysql_native/src/engine/driver.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/server_name.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:dox_mysql_native/src/rows.dart';

/// What waits for an answer of the server. A connection has a list of them, in
/// the order of its commands.
mixin Reply {
  /// the one behind it
  Reply? after;
}

/// A command of the driver itself: nobody waits for its answer.
final class Internal with Reply {
  Internal(this.at, {this.name, this.isReset = false});

  /// when it was sent
  final int at;

  /// It asks for the name of the server.
  final ServerName? name;

  /// a COM_RESET_CONNECTION
  final bool isReset;
}

/// One request of the app, from the call to its answer.
base class MysqlRequest extends PoolRequest with Reply {
  MysqlRequest(
    super.kind,
    this.done,
    this.sql, {
    this.count = 0,
    this.wantsRows = false,
    this.fast = false,
    this.chunk = 0,
  });

  /// A begin, a commit or a rollback. [done]: null when nobody waits for it.
  MysqlRequest.step(int kind, Completer<MysqlNativeResult>? done)
    : this(kind, done, sqlOf(kind));

  static Sql sqlOf(int kind) => Sql.of(switch (kind) {
    PoolRequest.isBegin => 'START TRANSACTION',
    PoolRequest.isCommit => 'COMMIT',
    _ => 'ROLLBACK',
  });

  final Completer<MysqlNativeResult>? done;
  final Sql sql;

  /// How many parameters it has. None: it goes as text, not as a statement.
  final int count;

  /// else the rows are read and dropped
  final bool wantsRows;

  /// the rows are [MysqlNativeRow]s, not plain maps
  final bool fast;

  /// a stream: how many rows go to the listener at once. Else 0.
  final int chunk;

  /// while it waits for the id
  Statement? prepared;

  /// it waits for the id of a statement, or behind one that does
  bool isHeld = false;

  /// The server never gets it: it only waits for its turn to end.
  bool isUnsent = false;

  /// The rows of the first result. Null: they are dropped.
  RowList? list;
  int affected = 0;
  int insertId = 0;

  /// The parameters of the request that is sent now, until it has a [tail].
  static final ParamWriter scratch = ParamWriter();

  /// Throws when one of [values] can not be sent.
  static void check(List<Object?> values) {
    scratch
      ..write(values)
      ..reset();
  }

  /// A copy of [scratch]. A big buffer does not stay.
  static Uint8List takeScratch() {
    Uint8List tail = scratch.out.sublist(0, scratch.len);
    scratch.reset();
    return tail;
  }

  @override
  Uint8List get statement => sql.bytes;

  @override
  bool get changesSchema => sql.isDdl;

  @override
  List<Object?> get extra => <Object?>[count, wantsRows];

  @override
  void encode(List<Object?> values) {
    // without parameters it is empty, and that is not null
    scratch.write(values);
    tail = takeScratch();
  }

  /// The columns of its rows, which come next.
  void takes(Columns columns) => list = RowList(columns, fast);

  /// The rows up to now.
  MysqlNativeResult result() =>
      list?.take(affected, insertId) ?? RowList.none(affected, insertId, fast);

  @override
  void refuse(Object error) => done?.completeError(error);

  @override
  void fail(Object error, [StackTrace? stack]) {
    done?.completeError(error, stack);
    mysql.less();
  }

  @override
  void complete() {
    if (kind == PoolRequest.isBegin) insertId = tx;
    done?.complete(result());
    mysql.less();
  }

  // ---- when another isolate ran it, see [MysqlRelay] ----

  @override
  void answered(List<Object?> answer) {
    if (answer case [
      List<Object?> rows,
      int affected,
      int insertId,
      List<Object?>? error,
    ]) {
      if (error case [int? code, String? state, String text]) {
        return fail(MysqlException(text, code: code, sqlState: state));
      }
      this
        ..affected = affected
        ..insertId = insertId;
      MysqlException? bad = readRows(rows);
      return bad == null ? complete() : fail(bad);
    }
    fail(MysqlException('dox_mysql_native: bad answer of another isolate'));
  }

  /// Reads the rows as the server sent them: the column definitions (null: the
  /// ones of before), where each ends, if it is a MariaDB server, and the rows.
  /// Gives an error, or null.
  MysqlException? readRows(List<Object?> packets) {
    try {
      if (packets case [
        Uint8List? head,
        List<Object?> ends,
        bool maria,
        Uint8List rows,
      ]) {
        if (head != null) {
          ColumnReader reader = ColumnReader()
            ..start(ends.length, sql.columns, maria);
          ByteData d = ByteData.sublistView(head);
          int from = 0;
          for (Object? end in ends) {
            Columns? columns = reader.add(head, d, from, end! as int);
            if (columns != null) takes(sql.columns = columns);
            from = end as int;
          }
        }
        RowList? list = this.list;
        if (list == null) return null;
        ByteData d = ByteData.sublistView(rows);
        for (int at = 0; at < rows.length;) {
          int from = at + 4;
          at = from + d.getUint32(at, Endian.little);
          list.add(rows, d, from, at, count > 0);
        }
      }
      return null;
    } on MysqlException catch (e) {
      return e;
    } on Object catch (e) {
      return MysqlException('bad result: $e');
    }
  }
}
