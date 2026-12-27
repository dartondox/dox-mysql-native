import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/pool.dart'
    show debugJson, debugLongText, debugText;
import 'package:test/test.dart';

/// The decode before the quick paths. The quick paths must give the same.
String plainText(Uint8List b) => utf8.decode(b, allowMalformed: true);

Object? plainJson(Uint8List b) {
  String text = plainText(b);
  try {
    return jsonDecode(text);
  } on FormatException {
    return text;
  }
}

Object? plainLongText(Uint8List b) {
  String text = plainText(b);
  String t = text.trimLeft();
  if (!t.startsWith('{') && !t.startsWith('[')) return text;
  return plainJson(b);
}

void main() {
  test('JSON, LONGTEXT and text cells are the same as the Dart decoder', () {
    List<String> docs = <String>[
      '["fast", "new"]',
      '[]',
      '{}',
      '[ ]',
      ' { } ',
      '"x"',
      '""',
      '0',
      '-0',
      '12',
      '-12',
      '123456789012345678',
      '1234567890123456789',
      '9223372036854775808',
      '1.5',
      '-0.0',
      '1e3',
      '1E3',
      '2.50',
      'true',
      'false',
      'null',
      '[true,false,null]',
      '{"a": 1, "b": [1, 2, {"c": "d"}], "e": null}',
      '{"b":1,"a":2,"b":3}',
      '{"k": "a\\"b"}',
      '"café"',
      '"\\u00e9"',
      '[1,\n\t2\r]',
      '[[[[[[[[[[1]]]]]]]]]]',
      '[' * 100 + ']' * 100,
      '"a\\nb"',
      '{"emoji": "\u{1F600}"}',
    ];
    Random r = Random(7);
    for (int i = 0; i < 2000; i++) {
      docs.add(jsonEncode(_randomJson(r, 0)));
    }
    docs.addAll(<String>[
      // not valid JSON: it stays text
      '',
      ' ',
      '[1,]',
      '{"a":1,}',
      '{"a"}',
      '01',
      '[1',
      'nul',
      '"a',
      '-',
      '[1] x',
      // space before JSON: each kind that trimLeft removes
      ' [1]', '\n{"a":1}', '\u000b[1]', '\u00a0[1]', '\ufeff[1]', '\ufeffplain',
      'plain', '42', 'true', 'a\u0000b',
      // over the size limit of the quick parser
      jsonEncode(List<int>.generate(3000, (int i) => i)),
    ]);
    List<Uint8List> cells = docs.map(utf8.encode).toList();
    for (int i = 0; i < 2000; i++) {
      // cut or damaged JSON, so most of it is bad
      Uint8List b = Uint8List.fromList(
        utf8.encode(docs[r.nextInt(docs.length)]),
      );
      if (b.isEmpty) continue;
      if (r.nextBool()) {
        b = Uint8List.sublistView(b, 0, r.nextInt(b.length));
      } else {
        b[r.nextInt(b.length)] = r.nextInt(256);
      }
      cells.add(b);
    }
    for (Uint8List b in cells) {
      String why = '$b';
      expect(_shape(debugJson(b)), _shape(plainJson(b)), reason: why);
      expect(_shape(debugLongText(b)), _shape(plainLongText(b)), reason: why);
      expect(debugText(b), plainText(b), reason: why);
    }
  });

  test('text and JSON on both sides of the length for dox_convert', () {
    for (String unit in <String>['a', 'é', '高', '🎉', 'ab é高🎉', '\ufeff']) {
      for (int n in <int>[1, 31, 32, 62, 63, 64, 65, 66, 5000]) {
        String t = 'a' * n + unit;
        for (String s in <String>[unit * n, t, t.substring(1)]) {
          String doc = jsonEncode(<String, Object?>{
            s: <Object?>[s, 1.5, <Object?>[]],
          });
          for (String text in <String>[s, doc]) {
            Uint8List b = utf8.encode(text);
            // the second one ends with a bad byte
            for (Uint8List cell in <Uint8List>[
              b,
              Uint8List.fromList(b)..[b.length - 1] = 0xFF,
              Uint8List.fromList(b)..[b.length ~/ 2] = 0xFF,
            ]) {
              String why = '$unit $n';
              expect(debugText(cell), plainText(cell), reason: why);
              expect(_shape(debugJson(cell)), _shape(plainJson(cell)));
              expect(_shape(debugLongText(cell)), _shape(plainLongText(cell)));
            }
          }
        }
      }
    }
  });

  test('bad UTF-8 becomes U+FFFD', () {
    Uint8List b = Uint8List.fromList(<int>[0x61, 0xff, 0x62]);
    expect(debugText(b), 'a\ufffdb');
    expect(debugJson(b), 'a\ufffdb');
  });
}

/// a value with the type of each part, as text
String _shape(Object? v) => switch (v) {
  List<dynamic>() => '${v.runtimeType}[${v.map(_shape).join(',')}]',
  Map<String, dynamic>() =>
    '${v.runtimeType}{${v.entries.map((MapEntry<String, dynamic> e) => '${jsonEncode(e.key)}:${_shape(e.value)}').join(',')}}',
  String() => 'String:${jsonEncode(v)}',
  // not jsonEncode: 1e999 is Infinity
  _ => '${v.runtimeType}:$v',
};

Object? _randomJson(Random r, int depth) {
  int kind = r.nextInt(depth > 3 ? 5 : 7);
  switch (kind) {
    case 0:
      return null;
    case 1:
      return r.nextBool();
    case 2:
      return r.nextInt(1 << 32) - (1 << 31);
    case 3:
      return r.nextDouble() * 1000;
    case 4:
      // half plain ASCII (the quick path), half with escapes and non-ASCII
      List<int> chars = (r.nextBool() ? 'abc XYZ09_-/' : 'ab"\\\né\u{1F600}')
          .runes
          .toList();
      return String.fromCharCodes(<int>[
        for (int i = r.nextInt(8); i > 0; i--) chars[r.nextInt(chars.length)],
      ]);
    case 5:
      return <Object?>[
        for (int i = r.nextInt(5); i > 0; i--) _randomJson(r, depth + 1),
      ];
    default:
      return <String, Object?>{
        for (int i = r.nextInt(5); i > 0; i--)
          'k${r.nextInt(6)}': _randomJson(r, depth + 1),
      };
  }
}
