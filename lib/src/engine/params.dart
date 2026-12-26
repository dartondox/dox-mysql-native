import 'dart:convert';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/packets.dart';

/// A buffer that grows, for the packets to the server.
base class OutBuffer {
  OutBuffer([int size = _size]) : out = Uint8List(size);

  static const int _size = 1 << 14;

  /// An empty buffer that is bigger than this is freed.
  static const int _big = 1 << 18;

  Uint8List out;
  late ByteData data = ByteData.sublistView(out);

  /// The bytes in [out] that are used.
  int len = 0;

  /// Empty again.
  void reset() {
    len = 0;
    if (out.length > _big) {
      out = Uint8List(_size);
      data = ByteData.sublistView(out);
    }
  }

  /// Makes room for [extra] more bytes.
  void room(int extra) {
    int need = len + extra;
    if (need <= out.length) return;
    int size = out.length * 2;
    while (size < need) {
      size *= 2;
    }
    out = Uint8List(size)..setRange(0, len, out);
    data = ByteData.sublistView(out);
  }

  void u8(int v) {
    room(1);
    out[len++] = v;
  }

  void u32(int v) {
    room(4);
    data.setUint32(len, v, Endian.little);
    len += 4;
  }

  void bytes(Uint8List b, [int from = 0, int? to]) {
    int n = (to ?? b.length) - from;
    room(n);
    out.setRange(len, len + n, b, from);
    len += n;
  }

  /// A length-encoded number.
  void lenenc(int v) {
    room(9);
    if (v >= 0 && v < 0xFB) {
      out[len++] = v;
    } else if (v >= 0 && v < 1 << 16) {
      out[len] = 0xFC;
      data.setUint16(len + 1, v, Endian.little);
      len += 3;
    } else if (v >= 0 && v < 1 << 24) {
      data.setUint32(len, 0xFD | v << 8, Endian.little);
      len += 4;
    } else {
      out[len] = 0xFE;
      data.setUint64(len + 1, v, Endian.little);
      len += 9;
    }
  }

  /// Starts a packet. Give the returned place to [endPacket].
  int startPacket() {
    room(4);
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
      room(4 * parts);
      for (int i = parts; i > 0; i--) {
        int from = at + 4 + i * full;
        int n = i == parts ? size - i * full : full;
        out.setRange(from + 4 * i, from + 4 * i + n, out, from);
      }
      len += 4 * parts;
    }
    for (int i = 0; i <= parts; i++) {
      int n = i == parts ? size - i * full : full;
      data.setUint32(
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

  /// COM_STMT_EXECUTE. [tail] from [from] to [to] is from a [ParamWriter].
  void execute(int id, Uint8List tail, int from, int to) {
    int at = startPacket();
    room(10 + to - from);
    out[len] = Com.execute;
    data.setUint32(len + 1, id, Endian.little);
    out[len + 5] = 0; // no cursor
    data.setUint32(len + 6, 1, Endian.little); // iteration count
    len += 10;
    bytes(tail, from, to);
    endPacket(at, 0);
  }
}

/// Writes the parameters of a query as the end of its COM_STMT_EXECUTE: the
/// NULL bits, a 1, the types and the values. No parameters: no bytes.
final class ParamWriter extends OutBuffer {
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
    room(head);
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
        room(8);
        data.setFloat64(len, v, Endian.little);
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
    room(8);
    data.setInt64(len, v, Endian.little);
    len += 8;
  }

  void _bytes(Uint8List b) {
    lenenc(b.length);
    bytes(b);
  }

  /// UTF-8 with its length in front. ASCII is written at once.
  void _text(String s) {
    int start = len;
    int n = s.length;
    lenenc(n);
    room(n);
    Uint8List o = out;
    int at = len;
    for (int i = 0; i < n; i++) {
      int c = s.codeUnitAt(i);
      if (c >= 0x80) {
        len = start;
        return _bytes(utf8.encode(s));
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
