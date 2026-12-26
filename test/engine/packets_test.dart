import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:test/test.dart';

Uint8List _bytes(List<int> b) => Uint8List.fromList(b);

/// One packet with parts of [full] bytes.
Uint8List _packet(int seq, List<int> payload, int full) {
  PacketBuffer out = PacketBuffer(4);
  int at = out.startPacket();
  out
    ..bytes(_bytes(payload))
    ..endPacket(at, seq, full: full);
  return out.out.sublist(0, out.len);
}

void main() {
  group('packets', () {
    test('a small one', () {
      Uint8List b = _packet(3, 'abc'.codeUnits, fullPacket);
      expect(b, <int>[3, 0, 0, 3, 97, 98, 99]);
      Packets p = Packets();
      expect(p.read(b, 0, 7), isTrue);
      expect(<int>[p.start, p.end, p.next, p.seq], <int>[4, 7, 7, 3]);
      for (int to = 0; to < 7; to++) {
        expect(p.read(b, 0, to), isFalse, reason: '$to bytes');
      }
      expect(p.need(ByteData.sublistView(b), 2), 4);
      expect(p.need(ByteData.sublistView(b), 5), 7);
    });

    test('split and joined, with other bytes around, for each length', () {
      const int full = 8;
      for (int length = 0; length < 40; length++) {
        List<int> payload = <int>[for (int i = 0; i < length; i++) i + 1];
        Uint8List wire = _packet(254, payload, full);
        int parts = length ~/ full;
        expect(wire.length, length + 4 * (parts + 1));
        Uint8List b = _bytes(<int>[9, 9, ...wire, 7, 7]);
        Packets p = Packets(full: full);
        // each cut: not all there, and nothing is changed
        for (int to = 2; to < 2 + wire.length; to++) {
          expect(p.read(b, 2, to), isFalse);
        }
        expect(b, <int>[9, 9, ...wire, 7, 7]);
        expect(p.need(ByteData.sublistView(b, 2), wire.length), wire.length);
        expect(p.read(b, 2, b.length), isTrue);
        expect(b.sublist(p.start, p.end), payload);
        expect(p.next, 2 + wire.length);
        expect(p.seq, (254 + parts) & 0xFF);
        expect(b.sublist(p.next), <int>[7, 7]);
      }
    });

    test('a real full part', () {
      Uint8List payload = Uint8List(fullPacket + 10)
        ..fillRange(0, fullPacket, 7)
        ..fillRange(fullPacket, fullPacket + 10, 8);
      Uint8List b = _packet(0, payload, fullPacket);
      expect(b.length, payload.length + 8);
      Packets p = Packets();
      expect(p.read(b, 0, b.length), isTrue);
      expect(p.end - p.start, payload.length);
      expect(b[p.start + fullPacket - 1], 7);
      expect(b[p.start + fullPacket], 8);
    });

    test('too many parts are an error', () {
      List<int> part(int seq, int n) => <int>[
        ...<int>[n, 0, 0, seq],
        ...Uint8List(n),
      ];
      // 4 full parts and a short one are the most
      List<int> four = <int>[for (int i = 0; i < 4; i++) ...part(i, 8)];
      Uint8List good = _bytes(<int>[...four, ...part(4, 3)]);
      Packets p = Packets(full: 8, maxParts: 5);
      expect(p.read(good, 0, good.length), isTrue);
      expect(p.end - p.start, 35);
      // the head of the 5th full part is enough
      Uint8List bad = _bytes(<int>[...four, 8, 0, 0, 4]);
      expect(
        () => p.read(bad, 0, bad.length),
        throwsA(
          isA<MysqlException>().having(
            (MysqlException e) => e.message,
            'message',
            contains('over 1 GiB'),
          ),
        ),
      );
    });
  });

  test('length-encoded numbers', () {
    for (int v in <int>[0, 250, 251, 65535, 65536, 0xFFFFFF, 1 << 24, -1]) {
      PacketBuffer out = PacketBuffer()..lenenc(v);
      Fields f = Fields(out.out, 0, out.len);
      expect(f.lenenc(), v);
      expect(f.left, 0);
      for (int to = 0; to < out.len; to++) {
        expect(
          () => Fields(out.out, 0, to).lenenc(),
          throwsA(isA<MysqlException>()),
        );
      }
    }
  });

  test('a length of the server never reads over the end', () {
    // 2^63 + 5 and 2^62: no sum of them may overflow
    for (List<int> b in <List<int>>[
      <int>[0xFE, 5, 0, 0, 0, 0, 0, 0, 0x80, 1],
      <int>[0xFE, 0, 0, 0, 0, 0, 0, 0, 0x40, 1],
      <int>[3, 1, 2],
      <int>[0xFB, 1],
      <int>[0xFF, 1],
    ]) {
      expect(
        () => Fields.of(_bytes(b)).string(),
        throwsA(isA<MysqlException>()),
      );
    }
  });

  test('OK packets', () {
    Uint8List b = _bytes(<int>[0, 3, 0xFC, 0x10, 0x27, 8, 0, 0, 0]);
    OkPacket ok = OkPacket(b, 0, b.length);
    expect((ok.affected, ok.insertId, ok.more), (3, 10000, true));
    ok = OkPacket(b, 0, 1);
    expect((ok.affected, ok.insertId, ok.more), (0, 0, false));
  });

  test('ERR packets', () {
    MysqlException of(String text) {
      Uint8List b = _bytes(text.codeUnits);
      return errorOf(b, 0, b.length);
    }

    MysqlException e = of("\xff\x7a\x04#42S02Table 'x' doesn't exist");
    expect((e.code, e.sqlState), (1146, '42S02'));
    expect(e.message, "Table 'x' doesn't exist");
    // with no state, as before the login
    e = of('\xff\x10\x04Too many connections');
    expect((e.code, e.sqlState), (1040, 'HY000'));
    expect(e.message, 'Too many connections');
    e = of('\xff\x10');
    expect((e.code, e.message), (0, ''));
  });
}
