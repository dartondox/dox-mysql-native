import 'dart:typed_data';

import 'package:dox_io/pool.dart';
import 'package:dox_mysql_native/src/engine/driver.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/stop.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

/// A request of another isolate for a transaction of this one. It keeps the
/// packets of the server, and the other isolate reads them, see
/// [MysqlRequest.answered]. So a value that can not go to another isolate group
/// (eg. a `DateTime`) never has to.
final class MysqlRelay extends MysqlStop {
  /// [chunk]: null for a request that nobody can cancel there.
  MysqlRelay(
    this._asker,
    super.kind,
    super.sql, {
    super.count,
    super.wantsRows,
    int? chunk,
  }) : _canStop = chunk != null,
       super.relayed(chunk: chunk ?? 0);

  final Asker _asker;
  final bool _canStop;

  Columns? _columns;

  /// The other isolate has the columns.
  bool _isTold = false;

  /// The rows, each with its length in front.
  // ponytail: all rows of a query in one block, and a copy on the way. The
  // other isolate makes all rows at once too.
  PacketBuffer? _rows;
  int _count = 0;

  /// Its isolate ended: a plain query of its transaction goes on.
  @override
  void cancel({bool soft = false}) {
    if (_canStop) super.cancel(soft: soft);
  }

  @override
  void takes(Columns columns) => _columns = columns;

  /// The row in `b[at..end]`. False: the next one only after a [more].
  bool keep(Uint8List b, int at, int end) {
    if (_columns == null || cancelled) return true;
    (_rows ??= PacketBuffer(1 << 10))
      ..u32(end - at)
      ..bytes(Uint8List.sublistView(b, at, end));
    if (++_count != chunk) return true;
    this.at = mysql.now;
    _asker.part(_take());
    return false;
  }

  /// See [MysqlRequest.readRows].
  List<Object?> _take() {
    Columns? columns = _isTold ? null : _columns;
    Uint8List rows = _rows?.take() ?? _none;
    _rows = null;
    _count = 0;
    _isTold = true;
    return <Object?>[
      columns?.head,
      columns?.ends ?? const <int>[],
      columns?.jsonText ?? JsonText.never,
      rows,
    ];
  }

  static final Uint8List _none = Uint8List(0);

  @override
  void refuse(Object error) => _answer(error);

  @override
  void fail(Object error, [StackTrace? stack]) {
    if (isOver) return;
    isOver = true;
    _answer(error);
    mysql.less();
  }

  @override
  void complete() {
    if (isOver) return;
    isOver = true;
    _answer(null);
    mysql.less();
  }

  void _answer(Object? error) {
    if (error != null) _columns = _rows = null;
    _asker.answer(<Object?>[
      _take(),
      affected,
      insertId,
      switch (error) {
        null => null,
        MysqlException e => <Object?>[e.code, e.sqlState, e.message],
        _ => <Object?>[null, null, '$error'],
      },
    ]);
  }
}
