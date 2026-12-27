import 'dart:typed_data';

import 'package:dox_convert/dox_convert.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

/// The most bytes in one packet. A payload of this size or more comes in
/// parts: each full, and the last one shorter (maybe empty).
const int fullPacket = 0xFFFFFF;

/// The capability bits of the login that this client knows.
abstract final class Caps {
  static const int longPassword = 1;
  static const int foundRows = 1 << 1;
  static const int connectWithDb = 1 << 3;
  static const int protocol41 = 1 << 9;
  static const int ssl = 1 << 11;
  static const int transactions = 1 << 13;
  static const int secureConnection = 1 << 15;
  static const int multiStatements = 1 << 16;
  static const int multiResults = 1 << 17;
  static const int psMultiResults = 1 << 18;
  static const int pluginAuth = 1 << 19;
  static const int pluginAuthLenenc = 1 << 21;
  static const int deprecateEof = 1 << 24;

  // no LOCAL_FILES: a server can then ask for no file of this machine
  static const int client =
      longPassword |
      protocol41 |
      transactions |
      secureConnection |
      multiStatements |
      multiResults |
      psMultiResults |
      pluginAuth |
      pluginAuthLenenc |
      deprecateEof;
}

/// The capability bits that only MariaDB has. They go in 4 bytes of their own.
abstract final class MariaCaps {
  /// Each column definition has one more field, eg. that its text is JSON:
  /// MariaDB 10.5.2 or newer.
  static const int extendedMetadata = 1 << 3;
}

/// The commands that this client sends.
abstract final class Com {
  static const int quit = 0x01;
  static const int query = 0x03;
  static const int prepare = 0x16;
  static const int execute = 0x17;
  static const int close = 0x19;
  static const int reset = 0x1F;
}

/// Finds the packets in a buffer. The fields are the last payload that [read]
/// found, so a packet makes no object.
final class Packets {
  /// [full] and [maxParts] are small in tests only.
  Packets({this.full = fullPacket, this.maxParts = 65});

  final int full;

  /// A payload has fewer full parts than this: 65 is a payload over 1 GiB.
  final int maxParts;

  /// where the payload starts and ends
  int start = 0;
  int end = 0;

  /// the place after the packet, and the number of its last part
  int next = 0;
  int seq = 0;

  /// Finds the payload that starts at [at] in the bytes up to [to]. False:
  /// it is not all there yet. A payload in parts is joined in [b] itself, once
  /// it is all there.
  bool read(Uint8List b, int at, int to) {
    if (to - at < 4) return false;
    int len = b[at] | b[at + 1] << 8 | b[at + 2] << 16;
    if (len >= full) return _join(b, at, to);
    start = at + 4;
    end = next = start + len;
    seq = b[at + 3];
    return end <= to;
  }

  bool _join(Uint8List b, int at, int to) {
    int p = at;
    int parts = 0;
    int len;
    do {
      if (to - p < 4) return false;
      len = b[p] | b[p + 1] << 8 | b[p + 2] << 16;
      if (len >= full && ++parts >= maxParts) {
        throw MysqlException(
          'dox_mysql_native: a packet from the server is over 1 GiB',
        );
      }
      p += 4 + len;
      if (p > to) return false;
    } while (len >= full);
    // all there: move each part over the head in front of it
    int from = at;
    start = end = at + 4;
    do {
      len = b[from] | b[from + 1] << 8 | b[from + 2] << 16;
      seq = b[from + 3];
      from += 4;
      if (from != end) b.setRange(end, end + len, b, from);
      end += len;
      from += len;
    } while (len >= full);
    next = p;
    return true;
  }

  /// The bytes of the packet at the start of [d] that are known to come: up to
  /// the end of its last part with a head in the first [rest] bytes.
  int need(ByteData d, int rest) {
    int p = 0;
    while (rest - p >= 4) {
      int len = d.getUint32(p, Endian.little) & 0xFFFFFF;
      p += 4 + len;
      if (len < full) return p;
    }
    return p + 4;
  }
}

/// Reads the fields of a packet. A read over the end throws [badPacket], so
/// no length of the server is used before it is checked. For the packets
/// that come once (login, OK, a column), not for the values of rows.
final class Fields {
  Fields(this.b, this.at, this.end);

  Fields.of(Uint8List b) : this(b, 0, b.length);

  final Uint8List b;
  int at;
  final int end;

  int get left => end - at;

  int _take(int n) {
    // not `at + n > end`: it can overflow
    if (n < 0 || n > end - at) throw badPacket();
    int p = at;
    at += n;
    return p;
  }

  void skip(int n) => _take(n);

  int u8() => b[_take(1)];

  int u16() {
    int p = _take(2);
    return b[p] | b[p + 1] << 8;
  }

  int u24() {
    int p = _take(3);
    return b[p] | b[p + 1] << 8 | b[p + 2] << 16;
  }

  int u32() => u16() | u16() << 16;

  /// A length-encoded number. Over 2^63 it is negative.
  int lenenc() {
    int first = u8();
    return switch (first) {
      < 0xFB => first,
      0xFC => u16(),
      0xFD => u24(),
      0xFE => u32() | u32() << 32,
      _ => throw badPacket(),
    };
  }

  /// A length-encoded string: its bytes, not copied.
  Uint8List string() {
    int n = lenenc();
    int p = _take(n);
    return Uint8List.sublistView(b, p, p + n);
  }

  void skipString() => _take(lenenc());

  /// The bytes up to the next 0 (or the end).
  Uint8List nulString() {
    int from = at;
    int p = from;
    while (p < end && b[p] != 0) {
      p++;
    }
    at = p < end ? p + 1 : p;
    return Uint8List.sublistView(b, from, p);
  }

  /// All that is left, without the 0 at its end.
  Uint8List rest() {
    int from = at;
    at = end;
    int to = end > from && b[end - 1] == 0 ? end - 1 : end;
    return Uint8List.sublistView(b, from, to);
  }
}

MysqlException badPacket() =>
    MysqlException('dox_mysql_native: bad packet from the server');

/// An OK packet: 0x00, or 0xFE at the end of rows.
final class OkPacket {
  OkPacket(Uint8List b, int at, int end) {
    if (end - at >= 5 && b[at + 1] < 0xFB && b[at + 2] < 0xFB) {
      // small numbers, as in most
      affected = b[at + 1];
      insertId = b[at + 2];
      _status = b[at + 3];
      return;
    }
    Fields f = Fields(b, at + 1, end);
    // a short packet has fewer fields: they are 0 then
    if (f.left == 0) return;
    affected = f.lenenc();
    if (f.left == 0) return;
    insertId = f.lenenc();
    if (f.left >= 2) _status = f.u8();
  }

  /// An EOF packet: 0xFE, the count of the warnings, the status. It ends the
  /// rows of a server with no [Caps.deprecateEof].
  OkPacket.eof(Uint8List b, int at, int end) {
    if (end - at != 5) throw badPacket();
    _status = b[at + 3];
  }

  int affected = 0;
  int insertId = 0;

  /// its low byte
  int _status = 0;

  /// one more result comes for the same command
  bool get more => _status & 0x0008 != 0;
}

/// An ERR packet: 0xFF, the code, the SQLSTATE and the text.
MysqlException errorOf(Uint8List b, int at, int end) {
  int code = 0;
  String state = 'HY000';
  int text = end;
  if (end - at >= 3) {
    code = b[at + 1] | b[at + 2] << 8;
    text = at + 3;
    if (end - at >= 9 && b[text] == 0x23 /* # */ ) {
      state = String.fromCharCodes(b, text + 1, text + 6).trim();
      text += 6;
    }
  }
  return MysqlException(
    utf8.decode(Uint8List.sublistView(b, text, end), allowMalformed: true),
    code: code,
    sqlState: state,
  );
}
