import 'dart:collection';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/values.dart';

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

  final Columns _columns;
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

/// Collects the rows of one result while its packets come. The rows are plain
/// maps, or [MysqlNativeRow]s when [fast].
final class RowList {
  RowList(this.columns, this.fast);

  final Columns columns;
  final bool fast;

  /// how many rows it has
  int length = 0;

  // one list each: only one of them is filled
  late List<MysqlNativeRow> _rows = <MysqlNativeRow>[];
  late List<Map<String, dynamic>> _maps = <Map<String, dynamic>>[];

  /// A row from the packet at [at]. [binary]: of a prepared statement.
  void add(Uint8List b, ByteData d, int at, int end, bool binary) {
    List<Object?>? values;
    Map<String, dynamic>? row;
    length++;
    if (fast) {
      values = List<Object?>.filled(columns.length, null);
    } else {
      row = <String, dynamic>{};
    }
    if (binary) {
      Row.binary(columns, b, d, at, end, values, row);
    } else {
      Row.text(columns, b, d, at, end, values, row);
    }
    if (row != null) {
      _maps.add(row);
      return;
    }
    List<int> hidden = columns.hidden;
    if (hidden.isNotEmpty) {
      for (int c in hidden) {
        values![c] = null;
      }
    }
    _rows.add(MysqlNativeRow._(columns, values!));
  }

  /// The rows up to now as a result. The next rows go to a new list.
  MysqlNativeResult take(int affected, int insertId) {
    MysqlNativeResult result;
    length = 0;
    if (fast) {
      result = MysqlNativeRows._(columns.names, _rows, affected, insertId);
      _rows = <MysqlNativeRow>[];
    } else {
      result = MysqlNativeResult(columns.names, _maps, affected, insertId);
      _maps = <Map<String, dynamic>>[];
    }
    return result;
  }

  /// A result with no columns, eg. of an INSERT.
  static MysqlNativeResult none(int affected, int insertId, bool fast) => fast
      ? MysqlNativeRows._(
          const <String>[],
          <MysqlNativeRow>[],
          affected,
          insertId,
        )
      : MysqlNativeResult(
          const <String>[],
          <Map<String, dynamic>>[],
          affected,
          insertId,
        );
}

/// For tests only (not exported by the package): the values that a row of a
/// result keeps.
List<Object?> debugRowValues(Map<String, dynamic> row) =>
    (row as MysqlNativeRow)._values;
