import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:covfuzz/covfuzz.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:dox_mysql_native/src/pool.dart'
    show debugJson, debugLongText, debugRowValues, debugText;
import 'package:dox_mysql_native/src/rows.dart';

import 'src/fuzz_target.dart';
import 'src/wire.dart';

/// The code that makes Dart values of the columns and the rows of a result,
/// with no connection. An input has four uses:
/// - Columns and a row: byte 0 is the number of columns (0 to 8), then 4
///   bytes for each (type, 2 bytes of flags, charset and length), and the
///   rest is one row. The row is read in the text and in the binary format,
///   for each [JsonText]: values, or a `MysqlException`. The fast rows and the
///   plain maps must give the same values. With [JsonText.marked], each column
///   has the extra field of MariaDB: `json` when bit 7 of its flags is set.
/// - All of it as one column definition: a column, or a `MysqlException`.
/// - The rest as one cell: JSON, LONGTEXT and text must give what the Dart
///   decoders give.
/// - Values made of the bytes are written like a server writes them, in both
///   formats, and must come back the same. Each shorter row is an error.
class ValuesTarget extends FuzzTarget<Uint8List> {
  const ValuesTarget();

  @override
  String get name => 'values';

  @override
  String get library => 'package:dox_mysql_native/src/engine/values.dart';

  @override
  List<Uint8List> get seeds => seedFiles(name);

  @override
  Uint8List mutate(Uint8List seed, Random random) => mutateBytes(seed, random);

  /// Throws when the seed `text_row_values` does not give its values: then the
  /// target reads nothing.
  void prove() {
    Uint8List seed = File('fuzz/corpus/values/text_row_values')
        .readAsBytesSync();
    String got = '${_rows(seed, binary: false, json: JsonText.never)}';
    if (got != _proof) throw StateError('the target is broken: $got');
  }

  static const List<int> _all = <int>[
    JsonText.never,
    JsonText.guessed,
    JsonText.marked,
  ];

  static const String _proof = '[42, hello, 3.5]';

  @override
  void check(Uint8List input) {
    if (input.isEmpty) return;
    for (int json in _all) {
      for (bool binary in <bool>[false, true]) {
        try {
          _rows(input, binary: binary, json: json);
        } on MysqlException {
          // a row that does not fit to its columns
        }
      }
      try {
        _columns(<Uint8List>[input], json);
      } on MysqlException {
        // no column definition
      }
    }
    _cell(
      Uint8List.sublistView(input, min(input.length, 1 + input[0] % 9 * 4)),
    );
    _roundTrip(input);
  }

  /// a length and the bytes
  static void _string(PacketBuffer out, List<int> b) => out
    ..lenenc(b.length)
    ..bytes(b);

  /// A column definition with the name `c[i]`. [extra]: the extra field of
  /// MariaDB.
  static Uint8List _column(
    int i,
    int type,
    int flags,
    int charset,
    int size, [
    List<int>? extra,
  ]) {
    PacketBuffer out = PacketBuffer();
    for (String part in <String>['def', 'db', 't', 't', 'c$i', 'c$i']) {
      _string(out, part.codeUnits);
    }
    if (extra != null) _string(out, extra);
    out
      ..u8(0x0c)
      ..u8(charset)
      ..u8(0)
      ..u32(size)
      ..u8(type)
      ..u8(flags & 0xFF)
      ..u8(flags >> 8)
      ..bytes(const <int>[0, 0, 0]);
    return out.take();
  }

  static Columns _columns(List<Uint8List> definitions, int json) {
    ColumnReader reader = ColumnReader()..start(definitions.length, null, json);
    Columns? columns;
    for (Uint8List b in definitions) {
      columns = reader.add(b, ByteData.sublistView(b), 0, b.length);
    }
    return columns!;
  }

  /// The values of the row in `b[at..end]`, read as fast rows and as maps.
  static List<Object?> _read(
    Columns columns,
    Uint8List b,
    int at,
    int end,
    bool binary,
  ) {
    ByteData d = ByteData.sublistView(b);
    RowList fast = RowList(columns, true)..add(b, d, at, end, binary);
    List<Object?> values = debugRowValues(fast.take(0, 0).rows.single);
    RowList maps = RowList(columns, false)..add(b, d, at, end, binary);
    List<Object?> plain = maps.take(0, 0).rows.single.values.toList();
    if (_shapes(values) != _shapes(plain)) {
      throw StateError(
        'fast rows and maps give other values:\n$values\n$plain',
      );
    }
    return values;
  }

  /// The row of [input] with the columns of [input], see the class.
  static List<Object?> _rows(
    Uint8List input, {
    required bool binary,
    required int json,
  }) {
    int count = input[0] % 9;
    // a result has one column or more
    if (count == 0 || input.length < 1 + count * 4) return const <Object?>[];
    Columns columns = _columns(<Uint8List>[
      for (int i = 0; i < count; i++)
        _column(
          i,
          input[1 + i * 4],
          input[2 + i * 4] | input[3 + i * 4] << 8,
          input[4 + i * 4] & 1 == 0 ? 45 : 63,
          input[4 + i * 4] >> 1,
          json != JsonText.marked
              ? null
              : input[2 + i * 4] & 0x80 != 0
              ? _json
              : const <int>[],
        ),
    ], json);
    int at = 1 + count * 4;
    // the connection refuses another first byte before the row is read
    if (binary && (at == input.length || input[at] != 0)) {
      return const <Object?>[];
    }
    return _read(columns, input, at, input.length, binary);
  }

  static const List<int> _json = <int>[1, 4, 0x6a, 0x73, 0x6f, 0x6e];

  static void _cell(Uint8List b) {
    String text = utf8.decode(b, allowMalformed: true);
    Object? plain;
    try {
      plain = jsonDecode(text);
    } on FormatException {
      plain = text;
    }
    String trimmed = text.trimLeft();
    Object? long = trimmed.startsWith('{') || trimmed.startsWith('[')
        ? plain
        : text;
    if (debugText(b) != text ||
        _shape(debugJson(b)) != _shape(plain) ||
        _shape(debugLongText(b)) != _shape(long)) {
      throw StateError('other text or JSON than the Dart decoders: $b');
    }
  }

  /// a value with the type of each part, as text
  static String _shape(Object? v) => switch (v) {
    Uint8List() => 'bytes$v',
    List<dynamic>() => '${v.runtimeType}[${v.map(_shape).join(',')}]',
    Map<String, dynamic>() =>
      '${v.runtimeType}{${v.entries.map(_entry).join(',')}}',
    String() => 'String:${jsonEncode(v)}',
    // not jsonEncode: 1e999 is Infinity
    _ => '${v.runtimeType}:$v',
  };

  /// [_shape] of each value: the type of the list itself can be another one.
  static String _shapes(List<Object?> values) => values.map(_shape).join(',');

  static String _entry(MapEntry<String, dynamic> e) =>
      '${jsonEncode(e.key)}:${_shape(e.value)}';

  static void _roundTrip(Uint8List input) {
    _Bytes take = _Bytes(input);
    int count = 1 + take.byte() % 6;
    List<Uint8List> definitions = <Uint8List>[];
    List<Object?> want = <Object?>[];
    List<bool> nulls = <bool>[];
    PacketBuffer text = PacketBuffer();
    PacketBuffer values = PacketBuffer();
    for (int i = 0; i < count; i++) {
      int kind = take.byte() % 10;
      bool isNull = take.byte() & 1 == 1;
      nulls.add(isNull);
      // what the column is, its value in Dart, as text and in a binary row
      (int, int, int, int) column;
      Object? value;
      List<int> asText;
      List<int>? asBinary;
      ByteData number = ByteData.sublistView(take.bytes(8));
      switch (kind) {
        case 0: // TINYINT
          int v = number.getInt8(0);
          (column, value, asText) = ((1, 0, 63, 4), v, '$v'.codeUnits);
          asBinary = <int>[v & 0xFF];
        case 1: // SMALLINT UNSIGNED
          int v = number.getUint16(0, Endian.little);
          (column, value, asText) = ((2, 32, 63, 5), v, '$v'.codeUnits);
          asBinary = Uint8List.sublistView(number, 0, 2);
        case 2: // INT
          int v = number.getInt32(0, Endian.little);
          (column, value, asText) = ((3, 0, 63, 11), v, '$v'.codeUnits);
          asBinary = Uint8List.sublistView(number, 0, 4);
        case 3: // BIGINT
          int v = number.getInt64(0, Endian.little);
          (column, value, asText) = ((8, 0, 63, 20), v, '$v'.codeUnits);
          asBinary = Uint8List.sublistView(number);
        case 4: // BIGINT UNSIGNED: over the largest int it is its text
          int v = number.getInt64(0, Endian.little);
          String digits = BigInt.from(v).toUnsigned(64).toString();
          value = v >= 0 ? v : digits;
          (column, asText) = ((8, 32, 63, 20), digits.codeUnits);
          asBinary = Uint8List.sublistView(number);
        case 5: // DOUBLE
          double v = number.getFloat64(0, Endian.little);
          (column, value, asText) = ((5, 0, 63, 22), v, '$v'.codeUnits);
          asBinary = Uint8List.sublistView(number);
        case 6: // VARCHAR
          Uint8List b = take.bytes(number.getUint16(0) % 300);
          value = utf8.decode(b, allowMalformed: true);
          (column, asText) = ((253, 0, 45, 0), b);
        case 7: // BLOB
          Uint8List b = take.bytes(number.getUint16(0) % 300);
          (column, value, asText) = ((252, 0, 63, 0), b, b);
        case 8: // DATETIME(6)
          int year = 1 + number.getUint16(0) % 9999;
          int micros = number.getUint32(4) % 1000000;
          DateTime v = DateTime.utc(
            year,
            1 + number.getUint8(2) % 12,
            1 + number.getUint8(3) % 28,
            micros % 24,
            micros % 60,
            micros % 59,
            0,
            micros,
          );
          String two(int v) => '$v'.padLeft(2, '0');
          (column, value) = ((12, 0, 63, 26), v);
          asText =
              '${'$year'.padLeft(4, '0')}-${two(v.month)}-${two(v.day)} '
                      '${two(v.hour)}:${two(v.minute)}:${two(v.second)}.'
                      '${'$micros'.padLeft(6, '0')}'
                  .codeUnits;
          asBinary = <int>[
            ...<int>[11, year & 0xFF, year >> 8, v.month, v.day],
            ...<int>[v.hour, v.minute, v.second],
            ...<int>[micros & 0xFF, micros >> 8 & 0xFF, micros >> 16, 0],
          ];
        default: // TINYINT(1)
          int v = number.getUint8(0) & 1;
          (column, value, asText) = ((1, 0, 63, 1), v == 1, '$v'.codeUnits);
          asBinary = <int>[v];
      }
      definitions.add(_column(i, column.$1, column.$2, column.$3, column.$4));
      want.add(isNull ? null : value);
      if (isNull) {
        text.u8(0xFB);
      } else {
        _string(text, asText);
        asBinary == null ? _string(values, asText) : values.bytes(asBinary);
      }
    }
    // a binary row: 0, the NULL bits from bit 2, the values
    PacketBuffer binary = PacketBuffer()..u8(0);
    Uint8List bits = Uint8List((count + 9) ~/ 8);
    for (int i = 0; i < count; i++) {
      if (nulls[i]) bits[(i + 2) >> 3] |= 1 << ((i + 2) & 7);
    }
    binary
      ..bytes(bits)
      ..bytes(values.take());
    for (int json in <int>[JsonText.never, JsonText.guessed]) {
      Columns columns = _columns(definitions, json);
      for (PacketBuffer row in <PacketBuffer>[text, binary]) {
        // not at the start of the buffer, and the bytes after it are of the
        // next packet
        Uint8List b = Uint8List.fromList(<int>[
          7,
          ...row.take(),
          ...<int>[1, 1, 1, 1, 1, 1, 1, 1],
        ]);
        int end = b.length - 8;
        bool isBinary = identical(row, binary);
        List<Object?> got = _read(columns, b, 1, end, isBinary);
        if (_shapes(got) != _shapes(want)) {
          throw StateError(
            'binary: $isBinary, JsonText: $json, the values come back as '
            'other ones:\n$got\n$want',
          );
        }
        for (int cut = 1; cut < end; cut++) {
          try {
            _read(columns, b, 1, cut, isBinary);
          } on MysqlException {
            continue;
          }
          throw StateError('binary: $isBinary, a row cut at $cut is read');
        }
      }
    }
  }
}

/// The bytes of an input one after the other, then 0 bytes.
final class _Bytes {
  _Bytes(this._input);

  final Uint8List _input;
  int _at = 0;

  Uint8List bytes(int n) {
    Uint8List out = Uint8List(n);
    int have = min(n, _input.length - _at);
    if (have > 0) out.setRange(0, have, _input, _at);
    _at += n;
    return out;
  }

  int byte() => bytes(1)[0];
}

Future<void> main(List<String> args) {
  const ValuesTarget target = ValuesTarget();
  target.prove();
  return target.run(args);
}
