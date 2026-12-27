import 'dart:typed_data';

import 'package:dox_convert/dox_convert.dart';
import 'package:dox_io/pool.dart' show MovedStatements;
import 'package:dox_mysql_native/src/engine/ddl.dart';
import 'package:dox_mysql_native/src/engine/request.dart' show Reply;
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

/// The text of a query, and what is known of it. An app sends the same texts
/// again and again, so this isolate keeps them.
final class Sql {
  Sql._(String text) : bytes = utf8.encode(text);

  final Uint8List bytes;

  late final int hash = hashOf(bytes, 0, bytes.length, 0xcbf29ce484222325);

  /// see [Ddl]
  late final bool isDdl = Ddl.isIn(bytes);

  /// of the last result, see [ColumnReader]
  Columns? columns;

  static final Map<String, Sql> _known = <String, Sql>{};

  /// A longer text is not kept: the limit counts texts, not bytes.
  static const int _longest = 4096;

  static Sql of(String text) {
    Sql? known = _known[text];
    if (known != null) return known;
    if (text.length > _longest) return Sql._(text);
    // ponytail: a simple clear, an LRU if apps send many different queries
    if (_known.length >= 1024) _known.clear();
    return _known[text] = Sql._(text);
  }

  static bool isKnown(String text) => _known[text]?.columns != null;

  static int hashOf(Uint8List b, int from, int to, int start) {
    int h = start;
    for (int i = from; i < to; i++) {
      h = (h ^ b[i]) * 0x100000001b3;
    }
    return h;
  }
}

/// A prepared statement of one connection. It is also what waits for the answer
/// of its COM_STMT_PREPARE.
final class Statement with Reply {
  Statement(this.key, this.sql, this.types);

  /// One that another isolate prepared: its place in the [MovedStatements],
  /// and the [name] of the record there.
  Statement.moved(this.key, this.sql, this.types, this.at, Uint8List name)
    : isAsked = true,
      id = _data(name).getUint32(0),
      count = _data(name).getUint16(4);

  static ByteData _data(Uint8List b) => ByteData.sublistView(b);

  final int key;

  /// in UTF-8
  Uint8List sql;

  /// The types of its parameters, 2 bytes each. The server keeps the types of
  /// the first EXECUTE: a later text for a parameter that was a number is
  /// compared as a number ('zzz' = 0). So each set of types has its own
  /// statement.
  final Uint8List types;

  /// see [Statement.moved], -1 for one of this isolate
  int at = -1;

  /// its PREPARE was sent
  bool isAsked = false;

  /// the id on the server, or -1 while it is not known
  int id = -1;

  /// how many parameters the server wants
  int count = 0;

  /// definitions of its answer that are still to come, not used here
  int skip = 0;

  /// The server refused it.
  MysqlException? error;

  /// requests that wait for [id]
  int waiting = 0;

  /// when it was used last (a counter)
  int used = 0;

  /// It fits a request for [sql] with these bytes of types in [tail] at [at].
  bool isFor(Uint8List sql, Uint8List tail, int at, int bytes) {
    if (bytes != types.length) return false;
    if (!identical(sql, this.sql)) {
      if (!_same(sql, this.sql)) return false;
      // the next check needs no bytes
      this.sql = sql;
    }
    for (int i = 0; i < bytes; i++) {
      if (tail[at + i] != types[i]) return false;
    }
    return true;
  }

  static bool _same(Uint8List a, Uint8List b) {
    if (a.length != b.length) return false;
    for (int i = 0; i < a.length; i++) {
      if (a[i] != b[i]) return false;
    }
    return true;
  }

  /// For the next isolate, see [MovedStatements.record].
  Uint8List get record {
    ByteData name = ByteData(6)
      ..setUint32(0, id)
      ..setUint16(4, count);
    return MovedStatements.record(
      key,
      used,
      sql,
      types,
      Uint8List.sublistView(name),
      Uint8List(0),
    );
  }

  /// The place in the cache of a connection. After a change of [schema] it is
  /// another one, so the statement is prepared again. 62 bits: a larger int is
  /// an object of its own in a map.
  static int keyOf(Sql sql, int schema, Uint8List tail, int at, int bytes) =>
      Sql.hashOf(tail, at, at + bytes, sql.hash ^ schema * 0x9e3779b97f4a7c15) &
      0x3fffffffffffffff;
}
