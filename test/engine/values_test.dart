import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/values.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:dox_mysql_native/src/rows.dart';
import 'package:test/test.dart';

const int _unsigned = 32;
const int _enum = 256;

/// a length and the bytes
List<int> _str(List<int> b) {
  PacketBuffer out = PacketBuffer()..lenenc(b.length);
  return <int>[...out.out.sublist(0, out.len), ...b];
}

/// a column definition
List<int> _column(
  String name,
  int type, {
  int flags = 0,
  int charset = 45,
  int length = 0,
  List<int>? extra,
}) => <int>[
  for (String part in <String>['def', 'db', 't', 't', name, name])
    ..._str(part.codeUnits),
  if (extra != null) ..._str(extra),
  ...<int>[0x0c, charset, 0, length, 0, 0, 0, type],
  ...<int>[flags & 0xFF, flags >> 8, 0, 0, 0],
];

/// what MariaDB 10.5.2 and newer say of a JSON column in the extra field
const List<int> _json = <int>[1, 4, 0x6a, 0x73, 0x6f, 0x6e];

Columns _columns(
  List<List<int>> definitions, {
  Columns? known,
  int jsonText = JsonText.never,
  ColumnReader? reader,
}) {
  reader ??= ColumnReader();
  reader.start(definitions.length, known, jsonText);
  Columns? columns;
  for (List<int> definition in definitions) {
    expect(columns, isNull);
    // not at the start of the buffer, as in a real one
    Uint8List b = Uint8List.fromList(<int>[1, 2, 3, ...definition, 9]);
    columns = reader.add(b, ByteData.sublistView(b), 3, b.length - 1);
  }
  return columns!;
}

/// The values of one row. It must also fail for each shorter packet, or give
/// the same.
List<Object?> _row(Columns columns, List<int> row, {bool binary = true}) {
  // the bytes after the packet are of the next one
  Uint8List b = Uint8List.fromList(<int>[7, ...row, 1, 1, 1, 1, 1, 1, 1, 1]);
  ByteData d = ByteData.sublistView(b);
  List<Object?> read(int end) {
    RowList rows = RowList(columns, true)..add(b, d, 1, end, binary);
    return debugRowValues(rows.take(0, 0).rows.single);
  }

  for (int end = 1; end < 1 + row.length; end++) {
    expect(() => read(end), throwsA(isA<MysqlException>()), reason: '$end');
  }
  List<Object?> values = read(1 + row.length);
  MysqlNativeResult maps = (RowList(
    columns,
    false,
  )..add(b, d, 1, 1 + row.length, binary)).take(0, 0);
  expect(maps.rows.single.values, values);
  return values;
}

Object? _text(int type, String value, {int length = 0, int charset = 45}) =>
    _row(
      _columns(<List<int>>[
        _column('c', type, length: length, charset: charset),
      ]),
      _str(value.codeUnits),
      binary: false,
    ).single;

/// One binary value with its NULL byte in front.
Object? _binary(int type, List<int> value, {int flags = 0, int length = 0}) =>
    _row(
      _columns(<List<int>>[
        _column('c', type, flags: flags, length: length, charset: 63),
      ]),
      <int>[0, 0, ...value],
    ).single;

void main() {
  test('the kinds of columns', () {
    int of(int type, int charset, int length, int flags, [bool json = true]) =>
        Kind.of(type, charset, length, flags, json);
    expect(of(1, 63, 1, 0), Kind.bool_);
    expect(of(1, 63, 4, 0), Kind.int_);
    expect(of(246, 63, 10, 0), Kind.double_);
    expect(of(252, 45, 0, 0), Kind.longText);
    expect(of(252, 45, 0, 0, false), Kind.text);
    expect(of(252, 63, 0, 0), Kind.bytes);
    expect(of(254, 63, 0, 0), Kind.bytes);
    expect(of(254, 63, 0, _enum), Kind.text);
    expect(of(253, 45, 0, 0), Kind.text);
    expect(of(16, 63, 1, 0), Kind.bytes);
    expect(of(11, 63, 10, 0), Kind.text);
    expect(of(245, 63, 10, 0), Kind.json);
  });

  test('a binary row with a NULL', () {
    Columns columns = _columns(<List<int>>[
      _column('a', 8),
      _column('b', 253),
      _column('c', 12),
    ]);
    expect(
      _row(columns, <int>[
        ...<int>[0, 0x08], // b is NULL: bit 1 + 2
        ...<int>[0xFB, 255, 255, 255, 255, 255, 255, 255],
        ...<int>[4, 0xE8, 0x07, 2, 29],
      ]),
      <Object?>[-5, null, DateTime.utc(2024, 2, 29)],
    );
  });

  test('more NULL bits than one byte', () {
    Columns columns = _columns(<List<int>>[
      for (int i = 0; i < 9; i++) _column('c$i', 1),
    ]);
    // columns 0, 5 and 6 are NULL: bits 2, 7 and 8
    expect(_row(columns, <int>[0, 0x84, 0x01, 1, 2, 3, 4, 7, 8]), <Object?>[
      ...<Object?>[null, 1, 2, 3, 4],
      ...<Object?>[null, null, 7, 8],
    ]);
  });

  test('binary numbers', () {
    const List<int> ones = <int>[255, 255, 255, 255, 255, 255, 255, 255];
    expect(_binary(1, <int>[255]), -1);
    expect(_binary(1, <int>[255], flags: _unsigned), 255);
    expect(_binary(1, <int>[2], length: 1), true);
    expect(_binary(1, <int>[0], length: 1), false);
    expect(_binary(2, <int>[255, 255]), -1);
    expect(_binary(2, <int>[255, 255], flags: _unsigned), 65535);
    expect(_binary(13, <int>[0xE8, 7]), 2024);
    expect(_binary(3, ones.sublist(4)), -1);
    expect(_binary(9, ones.sublist(4), flags: _unsigned), 4294967295);
    expect(_binary(8, ones), -1);
    expect(_binary(8, ones, flags: _unsigned), '18446744073709551615');
    expect(
      _binary(8, <int>[...ones.sublist(1), 127], flags: _unsigned),
      isA<int>(),
    );
    expect(_binary(4, <int>[0, 0, 0xC0, 0x3F]), 1.5);
    expect(_binary(5, <int>[0, 0, 0, 0, 0, 0, 0xF8, 0x3F]), 1.5);
    expect(_binary(246, _str('-12.50'.codeUnits)), -12.5);
  });

  test('binary dates and times', () {
    const List<int> day = <int>[0xE8, 7, 2, 29];
    expect(_binary(10, <int>[4, ...day]), DateTime.utc(2024, 2, 29));
    expect(
      _binary(12, <int>[7, ...day, 13, 14, 15]),
      DateTime.utc(2024, 2, 29, 13, 14, 15),
    );
    expect(
      _binary(7, <int>[11, ...day, 13, 14, 15, 5, 0, 0, 0]),
      DateTime.utc(2024, 2, 29, 13, 14, 15, 0, 5),
    );
    expect(_binary(12, <int>[0]), '0000-00-00 00:00:00');
    expect(_binary(12, <int>[4, 0xE8, 7, 0, 1]), '2024-00-01 00:00:00');
    expect(_binary(11, <int>[0]), '00:00:00');
    expect(_binary(11, <int>[8, 1, 1, 0, 0, 0, 2, 3, 4]), '-26:03:04');
    expect(
      _binary(11, <int>[12, 0, 255, 255, 255, 255, 5, 6, 7, 8, 0, 0, 0]),
      '103079215085:06:07.000008',
    );
  });

  test('numbers as text', () {
    expect(_text(3, '-12'), -12);
    expect(_text(8, '9223372036854775807'), 9223372036854775807);
    expect(_text(8, '-9223372036854775808'), -9223372036854775808);
    expect(_text(8, '9223372036854775808'), '9223372036854775808');
    expect(_text(8, '-'), '-');
    expect(_text(8, '1a'), '1a');
    expect(_text(1, '1', length: 1), true);
    expect(_text(1, '0', length: 1), false);
    expect(_text(5, 'x'), 'x');
    expect(_text(5, '.'), '.');
    expect((_text(246, '-0.00') as double).isNegative, isTrue);
  });

  test('a decimal gives the same double as the parser of Dart', () {
    for (String s in <String>[
      ...<String>['0', '0.1', '0.3', '1.10', '123456.789', '-0.000001'],
      ...<String>['999999999999999', '9.99999999999999', '0.123456789012345'],
      ...<String>['9999999999999999', '0.1234567890123456', '1e10', '1.5e-7'],
      ...<String>['123456789012345678901234567890.123456789', '.5'],
    ]) {
      expect(_text(246, s), double.parse(s), reason: s);
    }
  });

  test('dates as text', () {
    expect(_text(10, '2024-02-29'), DateTime.utc(2024, 2, 29));
    expect(
      _text(12, '2024-02-29 13:14:15.5'),
      DateTime.utc(2024, 2, 29, 13, 14, 15, 500),
    );
    expect(
      _text(12, '1000-01-01 00:00:00.000001'),
      DateTime.utc(1000, 1, 1, 0, 0, 0, 0, 1),
    );
    expect(_text(10, '0000-00-00'), '0000-00-00 00:00:00');
    for (String s in <String>['nope', '', '2024-02-2x', '2024-02-29 13:14']) {
      expect(_text(12, s), s);
    }
  });

  test('the days since 1970 of each month', () {
    expect(Row.daysOf(1970, 1, 1), 0);
    expect(Row.daysOf(2000, 3, 1), 11017);
    expect(Row.daysOf(1969, 12, 31), -1);
    for (int y = 0; y < 10000; y += 7) {
      for (int m = 1; m <= 12; m++) {
        int days =
            DateTime.utc(y, m, 28).millisecondsSinceEpoch ~/
            Duration.millisecondsPerDay;
        expect(Row.daysOf(y, m, 28), days, reason: '$y-$m');
      }
    }
  });

  test('text, bytes and NULL in a text row', () {
    Columns columns = _columns(<List<int>>[
      _column('t', 253),
      _column('n', 253),
      _column('b', 252, charset: 63),
      _column('j', 245, charset: 63),
      _column('l', 252),
    ], jsonText: JsonText.guessed);
    String long = 'x' * 70000;
    List<Object?> values = _rowOnce(columns, <int>[
      ..._str(long.codeUnits),
      0xFB,
      ..._str(<int>[0, 255]),
      ..._str('{"a":1}'.codeUnits),
      ..._str('[1]'.codeUnits),
    ]);
    expect(values, <Object?>[
      long,
      null,
      <int>[0, 255],
      <String, Object?>{'a': 1},
      <int>[1],
    ]);
    expect(values[2], isA<Uint8List>());
  });

  group('the extra field of MariaDB', () {
    int kindOf(List<int> extra, {int type = 252, int charset = 45}) => _columns(
      <List<int>>[_column('c', type, charset: charset, extra: extra)],
      jsonText: JsonText.marked,
    ).kinds.single;

    test('only a TEXT column with the format json is JSON', () {
      expect(kindOf(_json), Kind.longText);
      // with a data type in front, and one that is not known behind
      expect(kindOf(<int>[0, 1, 0x78, ..._json, 9, 2, 1, 1]), Kind.longText);
      expect(kindOf(const <int>[]), Kind.text);
      // the data type json, and other formats
      expect(kindOf(<int>[0, ..._json.skip(1)]), Kind.text);
      expect(kindOf(<int>[1, 3, 0x6a, 0x73, 0x6f]), Kind.text);
      expect(kindOf(<int>[1, 0]), Kind.text);
      expect(kindOf(_json, charset: 63), Kind.bytes);
      // a VARCHAR, eg. JSON_OBJECT('a', 1): text, as before
      expect(kindOf(_json, type: 253), Kind.text);
    });

    test('the fields behind it are read from their place', () {
      Columns columns = _columns(<List<int>>[
        _column('j', 252, extra: _json),
        _column('t', 252, extra: const <int>[]),
        _column('n', 8, extra: const <int>[], flags: _unsigned),
      ], jsonText: JsonText.marked);
      expect(columns.names, <String>['j', 't', 'n']);
      expect(
        _rowOnce(columns, <int>[
          for (String s in <String>['[1]', '[1]', '5']) ..._str(s.codeUnits),
        ]),
        <Object?>[
          <int>[1],
          '[1]',
          5,
        ],
      );
    });

    test('bad pairs, and a cut definition, are an error', () {
      Matcher fails = throwsA(isA<MysqlException>());
      for (List<int> extra in <List<int>>[
        <int>[1],
        <int>[1, 5, ..._json.skip(2)],
        <int>[..._json, 1],
        <int>[1, 0xFF],
        <int>[1, 0xFB],
        <int>[1, 0xFE, 255, 255, 255, 255, 255, 255, 255, 0x7F],
        <int>[1, 0xFE, 255, 255, 255, 255, 255, 255, 255, 255],
      ]) {
        expect(() => kindOf(extra), fails, reason: '$extra');
      }
      Uint8List b = Uint8List.fromList(_column('c', 252, extra: _json));
      for (int n = 0; n < b.length - 3; n++) {
        ColumnReader reader = ColumnReader()..start(1, null, JsonText.marked);
        expect(
          () => reader.add(b, ByteData.sublistView(b), 0, n),
          fails,
          reason: '$n',
        );
      }
    });
  });

  test('a length over the packet is an error', () {
    Columns columns = _columns(<List<int>>[_column('t', 253)]);
    for (List<int> row in <List<int>>[
      <int>[0xFE, 5, 0, 0, 0, 0, 0, 0, 0x80, 1],
      <int>[0xFE, 255, 255, 255, 255, 255, 255, 255, 0x7F, 1],
      <int>[0xFC, 1],
      <int>[0xFF, 1, 1, 1, 1, 1, 1, 1, 1],
      <int>[9, 1],
    ]) {
      expect(
        () => _rowOnce(columns, row),
        throwsA(isA<MysqlException>()),
        reason: '$row',
      );
    }
  });

  group('the columns of the last time', () {
    List<List<int>> three = <List<int>>[
      _column('one', 8),
      _column('two', 253),
      _column('three', 12),
    ];

    test('are used when the bytes are the same', () {
      Columns first = _columns(three);
      expect(first.names, <String>['one', 'two', 'three']);
      expect(_columns(three, known: first), same(first));
      // another server, or fewer columns
      expect(
        _columns(three, known: first, jsonText: JsonText.guessed),
        isNot(same(first)),
      );
      expect(_columns(three.sublist(0, 2), known: first).names, <String>[
        'one',
        'two',
      ]);
    });

    test('are not used after a change of any column', () {
      Columns first = _columns(three);
      for (int i = 0; i < 3; i++) {
        List<List<int>> changed = <List<int>>[...three];
        changed[i] = _column('new', 8, length: 1);
        ColumnReader reader = ColumnReader();
        Columns next = _columns(changed, known: first, reader: reader);
        Columns fresh = _columns(changed);
        expect(next.names, fresh.names);
        expect(next.kinds, fresh.kinds);
        expect(next.wires, fresh.wires);
        expect(next.head, fresh.head);
        expect(next.ends, fresh.ends);
        // the reader starts clean for the next result
        expect(_columns(three, reader: reader).names, first.names);
      }
    });

    test('a long name', () {
      String name = 'a' * 70000;
      expect(_columns(<List<int>>[_column(name, 8)]).names, <String>[name]);
    });

    test('a short definition is an error', () {
      List<int> whole = _column('one', 8);
      for (int n = 0; n < whole.length - 3; n++) {
        Uint8List b = Uint8List.fromList(whole);
        ColumnReader reader = ColumnReader()..start(1, null, JsonText.never);
        expect(
          () => reader.add(b, ByteData.sublistView(b), 0, n),
          throwsA(isA<MysqlException>()),
          reason: '$n',
        );
      }
    });
  });

  test('two columns with one name: the last one wins', () {
    Columns columns = _columns(<List<int>>[_column('id', 8), _column('id', 8)]);
    Uint8List b = Uint8List.fromList(<int>[1, 0x31, 1, 0x32]);
    for (bool fast in <bool>[true, false]) {
      RowList rows = RowList(columns, fast)
        ..add(b, ByteData.sublistView(b), 0, 4, false);
      MysqlNativeResult result = rows.take(3, 4);
      expect(result.rows.single, <String, Object?>{'id': 2});
      expect((result.affectedRows, result.insertId), (3, 4));
      expect(rows.take(0, 0).rows, isEmpty);
    }
  });
}

/// The values of one text row, without the check of each cut.
List<Object?> _rowOnce(Columns columns, List<int> row) {
  Uint8List b = Uint8List.fromList(row);
  RowList rows = RowList(columns, true)
    ..add(b, ByteData.sublistView(b), 0, b.length, false);
  return debugRowValues(rows.take(0, 0).rows.single);
}
