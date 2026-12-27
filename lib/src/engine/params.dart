import 'dart:convert' as sdk show utf8;
import 'dart:typed_data';

import 'package:dox_convert/dox_convert.dart';
import 'package:dox_io/pool.dart' show OutBuffer;
import 'package:dox_mysql_native/src/engine/packets.dart';

/// Writes packets to a buffer.
base mixin PacketWriter on OutBuffer {
  void u8(int v) {
    ensure(1);
    out[len++] = v;
  }

  void u32(int v) {
    ensure(4);
    outData.setUint32(len, v, Endian.little);
    len += 4;
  }

  /// A length-encoded number.
  void lenenc(int v) {
    ensure(9);
    if (v >= 0 && v < 0xFB) {
      out[len++] = v;
    } else if (v >= 0 && v < 1 << 16) {
      out[len] = 0xFC;
      outData.setUint16(len + 1, v, Endian.little);
      len += 3;
    } else if (v >= 0 && v < 1 << 24) {
      outData.setUint32(len, 0xFD | v << 8, Endian.little);
      len += 4;
    } else {
      out[len] = 0xFE;
      outData.setUint64(len + 1, v, Endian.little);
      len += 9;
    }
  }

  /// Starts a packet. Give the returned place to [endPacket].
  int startPacket() {
    ensure(4);
    len += 4;
    return len - 4;
  }

  /// Writes the head of the packet that starts at [at]. A big payload is split
  /// into parts, with a last one that is not full (maybe empty). Returns the
  /// number of the last part. [full] is small in tests only.
  int endPacket(int at, int seq, {int full = fullPacket}) {
    int size = len - at - 4;
    int parts = size ~/ full;
    if (parts > 0) {
      // make room for the heads: the last part moves first
      ensure(4 * parts);
      for (int i = parts; i > 0; i--) {
        int from = at + 4 + i * full;
        int n = i == parts ? size - i * full : full;
        out.setRange(from + 4 * i, from + 4 * i + n, out, from);
      }
      len += 4 * parts;
    }
    for (int i = 0; i <= parts; i++) {
      int n = i == parts ? size - i * full : full;
      outData.setUint32(
        at + i * (full + 4),
        n | ((seq + i) & 0xFF) << 24,
        Endian.little,
      );
    }
    return (seq + parts) & 0xFF;
  }

  /// A whole packet with [payload]. Returns the number of its last part.
  int packet(int seq, Uint8List payload) {
    int at = startPacket();
    bytes(payload);
    return endPacket(at, seq);
  }

  /// A command with only a text, eg. COM_QUERY.
  void command(int com, Uint8List text) {
    int at = startPacket();
    u8(com);
    bytes(text);
    endPacket(at, 0);
  }

  /// COM_STMT_CLOSE. The server sends no answer.
  void closeStatement(int id) {
    int at = startPacket();
    u8(Com.close);
    u32(id);
    endPacket(at, 0);
  }

  /// COM_STMT_EXECUTE. The first [size] bytes of [tail] are of a [ParamWriter].
  void execute(int id, Uint8List tail, int size) {
    int at = startPacket();
    ensure(10 + size);
    out[len] = Com.execute;
    outData.setUint32(len + 1, id, Endian.little);
    out[len + 5] = 0; // no cursor
    outData.setUint32(len + 6, 1, Endian.little); // iteration count
    len += 10;
    out.setRange(len, len + size, tail);
    len += size;
    endPacket(at, 0);
  }
}

/// A buffer for packets that belong to no connection of a pool.
final class PacketBuffer extends OutBuffer with PacketWriter {
  PacketBuffer([super.size]);

  /// a copy of the bytes
  Uint8List take() => out.sublist(0, len);
}

/// Writes the parameters of a query as the end of its COM_STMT_EXECUTE: the
/// NULL bits, a 1, the types and the values. No parameters: no bytes.
final class ParamWriter extends OutBuffer with PacketWriter {
  /// the wire types that it sends
  static const int _null = 6;
  static const int _long = 8;
  static const int _double = 5;
  static const int _string = 253;

  /// Where the types are (2 bytes for each parameter) in what [write] wrote.
  static int typesAt(int count) => (count + 7) ~/ 8 + 1;

  /// Starts again with these [values]. A value that can not be sent throws.
  void write(List<Object?> values) {
    reset();
    int count = values.length;
    if (count == 0) return;
    int types = typesAt(count);
    int head = types + 2 * count;
    ensure(head);
    out.fillRange(0, head, 0);
    out[types - 1] = 1; // the types follow
    len = head;
    for (int i = 0; i < count; i++) {
      Object? v = values[i];
      int type;
      if (v == null) {
        out[i >> 3] |= 1 << (i & 7);
        type = _null;
      } else if (v is int) {
        _int(v);
        type = _long;
      } else if (v is String) {
        _text(v);
        type = _string;
      } else if (v is bool) {
        _int(v ? 1 : 0);
        type = _long;
      } else if (v is double) {
        ensure(8);
        outData.setFloat64(len, v, Endian.little);
        len += 8;
        type = _double;
      } else {
        if (v is Uint8List) {
          _bytes(v);
        } else if (v is Map || v is List) {
          // one pass to UTF-8, with no String between
          List<int> json = _jsonOut.convert(v);
          _bytes(json is Uint8List ? json : Uint8List.fromList(json));
        } else {
          _text(v is DateTime ? _date(v) : v.toString());
        }
        type = _string;
      }
      out[types + 2 * i] = type;
    }
  }

  void _int(int v) {
    ensure(8);
    outData.setInt64(len, v, Endian.little);
    len += 8;
  }

  void _bytes(Uint8List b) {
    lenenc(b.length);
    bytes(b);
  }

  /// UTF-8 with its length in front. Short ASCII is written at once. From 64
  /// characters, dox_convert is faster, also with the copy.
  void _text(String s) {
    int start = len;
    int n = s.length;
    if (n >= 64) return _bytes(utf8.encode(s));
    lenenc(n);
    ensure(n);
    Uint8List o = out;
    int at = len;
    for (int i = 0; i < n; i++) {
      int c = s.codeUnitAt(i);
      if (c >= 0x80) {
        len = start;
        return _bytes(sdk.utf8.encode(s));
      }
      o[at + i] = c;
    }
    len = at + n;
  }

  /// `2024-01-02 03:04:05.000006`, the time in UTC
  static String _date(DateTime d) {
    String s = d.toUtc().toIso8601String();
    return s.substring(0, s.length - 1).replaceFirst('T', ' ');
  }

  static final JsonUtf8Encoder _jsonOut = JsonUtf8Encoder();
}
