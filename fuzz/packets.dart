import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:covfuzz/covfuzz.dart';
import 'package:dox_mysql_native/src/engine/login.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

import 'src/fuzz_target.dart';
import 'src/wire.dart';

/// The code that finds the packets in the bytes of a server, and the readers
/// of the packets that come once. Byte 0 of an input sets the sizes of the
/// pieces, the rest are the bytes of the server.
/// - The packets and the error are the same for the bytes all at once and in
///   pieces, like socket reads.
/// - The readers of the login, of an OK and of an error end, with a value or
///   a `MysqlException`. A length never reads over the end.
/// - What the writer writes, the reader reads back: lengths, and packets with
///   a payload in parts.
/// A full part has 1024 bytes here (not 0xFFFFFF) and a payload has at most 5
/// of them, so small inputs reach the code that joins the parts.
class PacketsTarget extends FuzzTarget<Uint8List> {
  const PacketsTarget();

  static const int _full = 0x400;
  static const int _maxParts = 6;

  @override
  String get name => 'packets';

  @override
  String get library => 'package:dox_mysql_native/src/engine/packets.dart';

  @override
  List<Uint8List> get seeds => seedFiles(name);

  @override
  Uint8List mutate(Uint8List seed, Random random) => mutateBytes(seed, random);

  /// Throws when the packet of the seed `joined_three` is not found (3 parts,
  /// 2050 bytes): then the target reads nothing.
  void prove() {
    Uint8List seed = File('fuzz/corpus/packets/joined_three').readAsBytesSync();
    var (List<String> packets, String? error) = _all(
      Uint8List.sublistView(seed, 1),
      0,
    );
    if (error != null ||
        packets.length != 1 ||
        !packets[0].startsWith('2050 3 ')) {
      throw StateError('the target is broken: $packets $error');
    }
  }

  @override
  void check(Uint8List input) {
    if (input.isEmpty) return;
    Uint8List data = Uint8List.sublistView(input, 1);
    var (List<String> whole, String? error) = _all(data, 0);
    var (List<String> parts, String? partsError) = _all(data, input[0] | 1);
    if ('$whole' != '$parts' || error != partsError) {
      throw StateError(
        'all at once and in pieces give other packets:\n'
        '$whole $error\n$parts $partsError',
      );
    }
    _readers(data);
    _roundTrip(input);
  }

  /// The packets of [data] (the size, the number and a sum of each), and the
  /// text of the error that ended them. [seed] 0: all bytes are there at once.
  /// Else they come in pieces of 1 to 700 bytes.
  static (List<String>, String?) _all(Uint8List data, int seed) {
    // a payload in parts is joined in the buffer itself
    Uint8List b = Uint8List.fromList(data);
    ByteData d = ByteData.sublistView(b);
    Packets packets = Packets(full: _full, maxParts: _maxParts);
    List<String> found = <String>[];
    int at = 0;
    int to = seed == 0 ? b.length : 0;
    int random = seed;
    while (true) {
      try {
        while (packets.read(b, at, to)) {
          if (packets.start < at + 4 ||
              packets.end < packets.start ||
              packets.next < packets.end ||
              packets.next > to) {
            throw StateError('a packet outside of the bytes');
          }
          int sum = 0;
          for (int i = packets.start; i < packets.end; i++) {
            sum = (sum * 31 + b[i]) & 0xFFFFFF;
          }
          found.add('${packets.end - packets.start} ${packets.seq} $sum');
          at = packets.next;
        }
      } on MysqlException catch (e) {
        return (found, e.message);
      }
      // how many bytes are known to come is never more than the packet
      if (to - at >= 4) {
        int need = packets.need(ByteData.sublistView(d, at), to - at);
        if (need < 4) throw StateError('a packet of $need bytes');
      }
      if (to == b.length) return (found, null);
      random ^= (random << 13) & 0xFFFFFFFF;
      random ^= random >> 17;
      random ^= (random << 5) & 0xFFFFFFFF;
      to = min(to + 1 + random % 700, b.length);
    }
  }

  /// The readers of single packets, on raw bytes.
  static void _readers(Uint8List data) {
    int end = data.length;
    for (int start = 0; start < min(end, 32); start++) {
      for (int kind = 0; kind < 3; kind++) {
        Fields f = Fields(data, start, end);
        try {
          switch (kind) {
            case 0:
              f.lenenc();
            case 1:
              f.string();
            default:
              f.nulString();
              f.rest();
          }
        } on MysqlException {
          // a length over the end
        }
        if (f.at < start || f.at > end) throw StateError('a read over the end');
      }
    }
    OkPacket ok;
    try {
      ok = OkPacket(data, 0, end);
      ok.more;
    } on MysqlException {
      // a short one
    }
    MysqlException error = errorOf(data, 0, end);
    if (error.message.length > end) throw StateError('a text over the end');
    // as a greeting, and as each packet after it
    for (bool safe in <bool>[true, false]) {
      Login login = Login(user: 'u', password: 'pw', clearText: safe);
      try {
        login.greet(data, tls: false);
        login.response;
      } on MysqlException {
        // not a greeting
      }
      try {
        // not the RSA key: the login target has it, with the TLS library
        if (data.isNotEmpty && data[0] != 1) login.answer(data, safe: safe);
      } on MysqlException {
        // not a packet of the login
      }
    }
  }

  /// The bytes of [input], then 0 bytes.
  static Uint8List _take(Uint8List input, int at, int n) {
    Uint8List out = Uint8List(n);
    if (at < input.length) {
      out.setRange(0, min(n, input.length - at), input, at);
    }
    return out;
  }

  static void _roundTrip(Uint8List input) {
    // a length: the shortest form, and back
    ByteData number = ByteData.sublistView(_take(input, 0, 9));
    int v = number.getUint64(0, Endian.little) >>> (number.getUint8(8) % 64);
    PacketBuffer out = PacketBuffer()..lenenc(v);
    int size = v < 0
        ? 9
        : v < 0xFB
        ? 1
        : v < 1 << 16
        ? 3
        : v < 1 << 24
        ? 4
        : 9;
    Fields f = Fields(out.out, 0, out.len);
    if (out.len != size || f.lenenc() != v || f.left != 0) {
      throw StateError('the length $v comes back as another one');
    }
    // packets: after other bytes, and with a payload over a full part
    int seq = input[0];
    Uint8List short = Uint8List.sublistView(
      input,
      1,
      min(input.length, 4 * _full - 1),
    );
    for (Uint8List payload in <Uint8List>[
      short,
      Uint8List.fromList(<int>[
        for (int i = 0; i < _full ~/ max(short.length, 1) * 2 + 1; i++)
          ...short,
      ]),
      Uint8List(_full * (1 + seq % 3))..fillRange(0, _full, seq),
    ]) {
      if (payload.length >= (_maxParts - 1) * _full) continue;
      PacketBuffer out = PacketBuffer(8)
        ..u8(0xAA)
        ..u8(0xBB);
      int at = out.startPacket();
      out.bytes(payload);
      int last = out.endPacket(at, seq, full: _full);
      Uint8List b = out.take();
      Packets packets = Packets(full: _full, maxParts: _maxParts);
      // one byte less is not a whole packet
      if (packets.read(Uint8List.fromList(b), 2, b.length - 1)) {
        throw StateError('a packet with a byte less is whole');
      }
      bool same =
          packets.read(b, 2, b.length) &&
          packets.next == b.length &&
          packets.end - packets.start == payload.length &&
          packets.seq == last &&
          last == (seq + payload.length ~/ _full) & 0xFF;
      for (int i = 0; same && i < payload.length; i++) {
        same = b[packets.start + i] == payload[i];
      }
      if (!same || b[0] != 0xAA || b[1] != 0xBB) {
        throw StateError(
          'a packet of ${payload.length} bytes comes back as another one',
        );
      }
    }
  }
}

Future<void> main(List<String> args) {
  const PacketsTarget target = PacketsTarget();
  target.prove();
  return target.run(args);
}
