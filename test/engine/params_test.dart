import 'dart:convert';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:test/test.dart';

List<int> _tail(List<Object?> values) {
  ParamWriter w = ParamWriter()..write(values);
  return w.out.sublist(0, w.len);
}

void main() {
  test('no parameters: no bytes', () {
    expect(_tail(<Object?>[]), isEmpty);
  });

  test('the NULL bits, the types and the values', () {
    expect(
      _tail(<Object?>[null, 1, 1.5, 'ab', null, true, null, 'é', null]),
      <int>[
        ...<int>[0x51, 0x01], // parameters 0, 4, 6 and 8
        1,
        ...<int>[6, 0, 8, 0, 5, 0, 253, 0, 6, 0, 8, 0, 6, 0, 253, 0, 6, 0],
        ...<int>[1, 0, 0, 0, 0, 0, 0, 0],
        ...<int>[0, 0, 0, 0, 0, 0, 0xF8, 0x3F],
        ...<int>[2, 0x61, 0x62],
        ...<int>[1, 0, 0, 0, 0, 0, 0, 0],
        ...<int>[2, 0xC3, 0xA9],
      ],
    );
  });

  test('dates, bytes and JSON', () {
    // 1 NULL byte, the 1 and 2 bytes of type, then the value
    String text(Object value) =>
        utf8.decode(_tail(<Object?>[value]).sublist(5));
    expect(
      text(DateTime.utc(2024, 1, 2, 3, 4, 5, 0, 6)),
      '2024-01-02 03:04:05.000006',
    );
    expect(
      text(<String, Object?>{
        'a': <int>[1],
      }),
      '{"a":[1]}',
    );
    expect(
      _tail(<Object?>[
        Uint8List.fromList(<int>[0, 255]),
      ]).sublist(4),
      <int>[2, 0, 255],
    );
  });

  test('long texts have a long length, ASCII or not', () {
    for (String s in <String>['a' * 250, 'a' * 251, 'a' * 70000, 'é' * 200]) {
      Uint8List bytes = utf8.encode(s);
      List<int> tail = _tail(<Object?>[s]).sublist(4);
      int head = bytes.length < 251 ? 1 : (bytes.length < 65536 ? 3 : 4);
      expect(tail.length, head + bytes.length);
      expect(tail.sublist(head), bytes);
    }
  });

  test('text and JSON have the bytes of dart:convert', () {
    List<int> value(Object v) {
      List<int> tail = _tail(<Object?>[v]).sublist(4);
      return tail.sublist(tail[0] < 251 ? 1 : (tail[0] == 0xFC ? 3 : 4));
    }

    for (String unit in <String>['a', 'é', '高', '🎉', 'ab é高🎉', '\uD800']) {
      for (int n in <int>[1, 62, 63, 64, 65, 66, 5000]) {
        for (String s in <String>[(unit * n).substring(0, n), 'a' * n + unit]) {
          expect(value(s), utf8.encode(s), reason: '$unit $n');
          Object doc = <String, Object?>{
            s: <Object?>[s, 1.5, null, <Object?>[]],
          };
          expect(value(doc), utf8.encode(jsonEncode(doc)));
        }
      }
    }
  });

  test('a value that throws leaves the writer usable', () {
    ParamWriter w = ParamWriter();
    expect(
      () => w.write(<Object?>[
        'x',
        <Object>[Object()],
      ]),
      throwsA(anything),
    );
    w.write(<Object?>['y']);
    expect(w.out.sublist(0, w.len), <int>[0, 1, 253, 0, 1, 0x79]);
  });

  test('EXECUTE', () {
    ParamWriter w = ParamWriter()..write(<Object?>['y']);
    PacketBuffer out = PacketBuffer(8)..execute(258, w.out, w.len);
    expect(out.out.sublist(0, out.len), <int>[
      ...<int>[16, 0, 0, 0],
      ...<int>[0x17, 2, 1, 0, 0, 0, 1, 0, 0, 0],
      ...<int>[0, 1, 253, 0, 1, 0x79],
    ]);
  });

  test('a big empty buffer is freed', () {
    PacketBuffer out = PacketBuffer()
      ..ensure(1 << 20)
      ..reset();
    expect(out.out.length, 1 << 14);
  });
}
