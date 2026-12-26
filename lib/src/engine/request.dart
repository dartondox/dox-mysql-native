import 'dart:async';

import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/pool/request.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/rows.dart';

/// One request of the app, from the call to its answer.
final class MysqlRequest extends PoolRequest {
  MysqlRequest(
    this._done,
    this.sql, {
    this.count = 0,
    this.wantsRows = false,
    this.fast = false,
  }) : kind = isQuery;

  MysqlRequest.begin(this._done)
    : kind = isBegin,
      sql = Sql.of('START TRANSACTION'),
      count = 0,
      wantsRows = false,
      fast = false;

  /// COMMIT or ROLLBACK
  MysqlRequest.end(this._done, String command)
    : kind = isEnd,
      sql = Sql.of(command),
      count = 0,
      wantsRows = false,
      fast = false;

  static const int isQuery = 0;
  static const int isBegin = 1;
  static const int isEnd = 2;

  final int kind;
  final Completer<MysqlNativeResult> _done;
  final Sql sql;

  /// How many parameters it has. None: it goes as text, not as a statement.
  final int count;

  /// else the rows are read and dropped
  final bool wantsRows;

  /// the rows are [MysqlNativeRow]s, not plain maps
  final bool fast;

  /// while it waits for the id
  Statement? statement;

  /// The parameters of the request that is sent now, until it has a [tail].
  static final ParamWriter scratch = ParamWriter();

  @override
  bool get alone => kind == isBegin;

  @override
  void keep() => tail ??= scratch.out.sublist(0, scratch.len);

  void complete(MysqlNativeResult result) => _done.complete(result);

  @override
  void fail(Object error) => _done.completeError(error);
}

/// A command of the driver itself: nobody waits for its answer.
final class Internal extends PoolRequest {
  Internal({this.endsTx = false});

  /// The connection is free after it.
  final bool endsTx;

  @override
  bool get isInternal => true;

  @override
  void fail(Object error) {}
}
