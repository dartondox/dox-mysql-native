import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/json.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';

/// How a server says that a TEXT column is JSON.
abstract final class JsonText {
  /// MySQL: JSON has a type of its own, so TEXT is only text
  static const int never = 0;

  /// MariaDB before 10.5.2, or behind some proxies: it does not say it, so
  /// each value that is a JSON object or array is taken as JSON
  static const int guessed = 1;

  /// MariaDB: the column definition has a field for it, see
  /// [MariaCaps.extendedMetadata]
  static const int marked = 2;
}

/// What a column gives in Dart.
abstract final class Kind {
  static const int text = 0;
  static const int bool_ = 1;
  static const int int_ = 2;
  static const int double_ = 3;
  static const int date = 4;
  static const int json = 5;

  /// MariaDB keeps JSON in LONGTEXT: an object or array is decoded
  static const int longText = 6;
  static const int bytes = 7;

  /// The kind from a column definition. [isJson]: a TEXT column can
  /// have JSON.
  static int of(int type, int charset, int length, int flags, bool isJson) {
    bool binary = charset == 63;
    return switch (type) {
      1 when length == 1 => bool_, // TINYINT(1)
      // TINY, SHORT, LONG, LONGLONG, INT24, YEAR
      1 || 2 || 3 || 8 || 9 || 13 => int_,
      // FLOAT, DOUBLE, DECIMAL, NEWDECIMAL
      4 || 5 || 0 || 246 => double_,
      // DATE, NEWDATE, DATETIME, DATETIME2, TIMESTAMP, TIMESTAMP2
      10 || 14 || 12 || 18 || 7 || 17 => date,
      11 || 19 => text, // TIME, TIME2
      245 => json,
      // the BLOB and TEXT types
      >= 249 && <= 252 =>
        binary
            ? bytes
            : isJson
            ? longText
            : text,
      16 || 255 => bytes, // BIT, GEOMETRY
      _ => binary && flags & _enum == 0 ? bytes : text,
    };
  }

  static const int _enum = 256;
}

/// How a value is in a binary row.
abstract final class Wire {
  /// a length and bytes, read by the [Kind] of the column
  static const int bytes = 0;
  static const int none = 1;
  static const int i8 = 2;
  static const int u8 = 3;
  static const int i16 = 4;
  static const int u16 = 5;
  static const int i32 = 6;
  static const int u32 = 7;
  static const int i64 = 8;
  static const int u64 = 9;
  static const int f32 = 10;
  static const int f64 = 11;
  static const int date = 12;
  static const int time = 13;

  /// a TINY that is a bool
  static const int flag = 14;

  static int of(int type, int kind, bool unsigned) => switch (type) {
    1 when kind == Kind.bool_ => flag,
    1 => unsigned ? u8 : i8,
    2 => unsigned ? u16 : i16,
    13 => u16,
    3 || 9 => unsigned ? u32 : i32,
    8 => unsigned ? u64 : i64,
    4 => f32,
    5 => f64,
    7 || 10 || 12 || 14 => date,
    11 => time,
    6 => none,
    _ => bytes,
  };
}

/// The columns of one result: the bytes they came in, and what they say.
final class Columns {
  Columns(
    this.head,
    this.ends,
    this.names,
    this.kinds,
    this.wires,
    this.jsonText,
  ) : _data = ByteData.sublistView(head),
      index = _indexOf(names),
      _seen = List<String?>.filled(names.length, null);

  /// the column definitions one after the other, and where each ends
  final Uint8List head;
  final ByteData _data;
  final List<int> ends;

  /// shared by the results, so it can not be changed
  final List<String> names;

  /// per column: its [Kind], and its [Wire] in a binary row
  final Uint8List kinds;
  final Uint8List wires;

  /// the [JsonText] of the server: with another one, the same bytes can mean
  /// other kinds
  final int jsonText;

  int get length => kinds.length;

  /// column name to the place of its value in a row, in the order of the
  /// columns. Shared by all rows of this sql, so it never changes.
  final Map<String, int> index;

  /// Two columns with the same name (eg. `select a.id, b.id`): the key
  /// keeps the place of the first one and gets the value of the last one,
  /// like a map that gets the columns one after the other.
  static Map<String, int> _indexOf(List<String> names) {
    Map<String, int> index = <String, int>{};
    for (int c = 0; c < names.length; c++) {
      index[names[c]] = c;
    }
    return index;
  }

  /// the places that a later column with the same name hides. No key
  /// finds them, so a row keeps no value there.
  late final List<int> hidden = <int>[
    for (int c = 0; c < names.length; c++)
      if (index[names[c]] != c) c,
  ];

  /// per place: the last key object that found it. Code reads a row
  /// with the same constant keys each time (like a generated
  /// `fromMap`), so the next read finds the place by `identical`, with
  /// no hash and no compare of the text.
  // ponytail: a scan of all places, so a key that is never identical
  // (made at run time) costs that scan too. Fine for normal tables.
  final List<String?> _seen;

  /// the place of the value of [key] in a row, or null
  int? place(Object? key) {
    if (key is! String) return null;
    List<String?> seen = _seen;
    for (int c = 0; c < seen.length; c++) {
      if (identical(seen[c], key)) return c;
    }
    int? i = index[key];
    if (i != null) seen[i] = key;
    return i;
  }
}

/// Reads the column definitions of one result. The same query gives the same
/// columns, so most results only compare the bytes with the ones of the last
/// time. They can change, eg. after ALTER TABLE.
final class ColumnReader {
  /// null: the columns differ from the known ones
  Columns? _known;
  int _jsonText = JsonText.never;
  int _count = 0;
  int _at = 0;

  final BytesBuilder _head = BytesBuilder();
  List<int> _ends = <int>[];
  List<String> _names = <String>[];
  List<int> _kinds = <int>[];
  List<int> _wires = <int>[];

  /// [count] definitions come. [known]: the columns of the last time.
  void start(int count, Columns? known, int jsonText) {
    _count = count;
    _jsonText = jsonText;
    _at = 0;
    bool same =
        known != null && known.length == count && known.jsonText == jsonText;
    _known = same ? known : null;
  }

  /// One definition. Returns the columns after the last one.
  Columns? add(Uint8List b, ByteData d, int at, int end) {
    Columns? known = _known;
    int i = _at++;
    if (known != null) {
      int from = i == 0 ? 0 : known.ends[i - 1];
      if (_same(known, from, known.ends[i], b, d, at, end)) {
        return _at == _count ? known : null;
      }
      _keep(known, i);
      _known = null;
    }
    _parse(b, at, end);
    if (_at < _count) return null;
    Columns columns = Columns(
      _head.takeBytes(),
      _ends,
      List<String>.unmodifiable(_names),
      Uint8List.fromList(_kinds),
      Uint8List.fromList(_wires),
      _jsonText,
    );
    _ends = <int>[];
    _names = <String>[];
    _kinds = <int>[];
    _wires = <int>[];
    return columns;
  }

  /// The first [n] columns are the known ones.
  void _keep(Columns known, int n) {
    if (n == 0) return;
    _head.add(Uint8List.sublistView(known.head, 0, known.ends[n - 1]));
    _ends.addAll(known.ends.take(n));
    _names.addAll(known.names.take(n));
    _kinds.addAll(known.kinds.take(n));
    _wires.addAll(known.wires.take(n));
  }

  void _parse(Uint8List b, int at, int end) {
    Fields f = Fields(b, at, end);
    for (int i = 0; i < 4; i++) {
      f.skipString(); // catalog, schema, table, org_table
    }
    Uint8List name = f.string();
    f.skipString(); // org_name
    bool isJson = _jsonText == JsonText.marked
        ? _isJson(f)
        : _jsonText == JsonText.guessed;
    f.lenenc(); // the length of the fields after it
    int charset = f.u16();
    int length = f.u32();
    int type = f.u8();
    int flags = f.u16();
    int kind = Kind.of(type, charset, length, flags, isJson);
    _names.add(TextCell.text(name, 0, name.length));
    _kinds.add(kind);
    _wires.add(Wire.of(type, kind, flags & 32 != 0));
    _head.add(Uint8List.sublistView(b, at, end));
    _ends.add(_head.length);
  }

  /// Reads the extra field of MariaDB: pairs of a number and a text. True: it
  /// has the format (1) `json`.
  static bool _isJson(Fields f) {
    int size = f.lenenc();
    int at = f.at;
    f.skip(size);
    Fields pairs = Fields(f.b, at, f.at);
    bool isJson = false;
    while (pairs.left > 0) {
      int key = pairs.u8();
      Uint8List value = pairs.string();
      if (key == 1 && String.fromCharCodes(value) == 'json') {
        isJson = true;
      }
    }
    return isJson;
  }

  /// True when the head of [known] has from [from] to [to] the bytes of [b]
  /// from [at] to [end]. 8 bytes at a time: this runs for each column of each result.
  static bool _same(
    Columns known,
    int from,
    int to,
    Uint8List b,
    ByteData d,
    int at,
    int end,
  ) {
    if (to - from != end - at) return false;
    Uint8List head = known.head;
    ByteData h = known._data;
    while (to - from >= 8) {
      if (h.getInt64(from) != d.getInt64(at)) return false;
      from += 8;
      at += 8;
    }
    while (from < to) {
      if (head[from++] != b[at++]) return false;
    }
    return true;
  }
}

/// Makes the Dart values of a row from the bytes of the server. A value goes
/// into [values] by its place, or into [row] by its name.
abstract final class Row {
  /// A row of the text protocol: each value is text, or 0xFB for NULL.
  static void text(
    Columns columns,
    Uint8List b,
    ByteData d,
    int p,
    int end,
    List<Object?>? values,
    Map<String, dynamic>? row,
  ) {
    Uint8List kinds = columns.kinds;
    List<String> names = columns.names;
    for (int c = 0; c < kinds.length; c++) {
      if (p >= end) throw badPacket();
      int n = b[p++];
      Object? value;
      if (n != 0xFB) {
        if (n > 0xFB) {
          n = _long(b, d, p, end);
          p += _longSize(b[p - 1]);
        }
        if (n < 0 || n > end - p) throw badPacket();
        value = of(kinds[c], b, p, p + n);
        p += n;
      }
      if (values == null) {
        row![names[c]] = value;
      } else {
        values[c] = value;
      }
    }
  }

  /// A row of the binary protocol: 0x00, the NULL bits (the first is bit 2),
  /// then the values.
  static void binary(
    Columns columns,
    Uint8List b,
    ByteData d,
    int p,
    int end,
    List<Object?>? values,
    Map<String, dynamic>? row,
  ) {
    Uint8List wires = columns.wires;
    List<String> names = columns.names;
    int count = wires.length;
    int nulls = p + 1;
    p = nulls + (count + 9) ~/ 8;
    if (p > end) throw badPacket();
    for (int c = 0; c < count; c++) {
      Object? value;
      int bit = c + 2;
      if (b[nulls + (bit >> 3)] & (1 << (bit & 7)) == 0) {
        // no value starts at the end, only a column with no bytes can
        if (p >= end && wires[c] != Wire.none) throw badPacket();
        switch (wires[c]) {
          case Wire.i64:
            if (end - p < 8) throw badPacket();
            value = d.getInt64(p, Endian.little);
            p += 8;
          case Wire.i32:
            if (end - p < 4) throw badPacket();
            value = d.getInt32(p, Endian.little);
            p += 4;
          case Wire.u32:
            if (end - p < 4) throw badPacket();
            value = d.getUint32(p, Endian.little);
            p += 4;
          case Wire.u64:
            if (end - p < 8) throw badPacket();
            int v = d.getInt64(p, Endian.little);
            // over the largest int: its text
            value = v >= 0 ? v : BigInt.from(v).toUnsigned(64).toString();
            p += 8;
          case Wire.bytes:
            int n = b[p++];
            if (n >= 0xFB) {
              n = _long(b, d, p, end);
              p += _longSize(b[p - 1]);
            }
            if (n < 0 || n > end - p) throw badPacket();
            value = of(columns.kinds[c], b, p, p + n);
            p += n;
          case Wire.date:
            int n = b[p++];
            if (n > end - p) throw badPacket();
            value = _date(b, d, p, n);
            p += n;
          case Wire.flag:
            value = b[p++] != 0;
          case Wire.f64:
            if (end - p < 8) throw badPacket();
            value = d.getFloat64(p, Endian.little);
            p += 8;
          case Wire.f32:
            if (end - p < 4) throw badPacket();
            value = d.getFloat32(p, Endian.little);
            p += 4;
          case Wire.i8:
            value = d.getInt8(p++);
          case Wire.u8:
            value = b[p++];
          case Wire.i16:
            if (end - p < 2) throw badPacket();
            value = d.getInt16(p, Endian.little);
            p += 2;
          case Wire.u16:
            if (end - p < 2) throw badPacket();
            value = d.getUint16(p, Endian.little);
            p += 2;
          case Wire.time:
            int n = b[p++];
            if (n > end - p) throw badPacket();
            value = _time(b, d, p, n);
            p += n;
        }
      }
      if (values == null) {
        row![names[c]] = value;
      } else {
        values[c] = value;
      }
    }
  }

  /// A length whose first byte (at [p] - 1) is over 0xFB. -1: not all of it
  /// is there, or a byte that starts no length.
  static int _long(Uint8List b, ByteData d, int p, int end) {
    switch (b[p - 1]) {
      case 0xFC when end - p >= 2:
        return d.getUint16(p, Endian.little);
      case 0xFD when end - p >= 3:
        return b[p] | b[p + 1] << 8 | b[p + 2] << 16;
      case 0xFE when end - p >= 8:
        return d.getInt64(p, Endian.little);
    }
    return -1;
  }

  /// The bytes of the length after its [first] byte.
  static int _longSize(int first) => first == 0xFC
      ? 2
      : first == 0xFD
      ? 3
      : 8;

  /// The value of the bytes from [p] to [end].
  static Object? of(int kind, Uint8List b, int p, int end) => switch (kind) {
    Kind.int_ => _int(b, p, end) ?? TextCell.text(b, p, end),
    Kind.bool_ => end - p != 1 || b[p] != 0x30,
    Kind.double_ => _double(b, p, end) ?? TextCell.text(b, p, end),
    Kind.date => _textDate(b, p, end) ?? TextCell.text(b, p, end),
    Kind.json => TextCell.json(b, p, end),
    Kind.longText => TextCell.maybeJson(b, p, end),
    Kind.bytes => b.sublist(p, end),
    _ => TextCell.text(b, p, end),
  };

  /// Null: not a number, or over 64 bits.
  static int? _int(Uint8List b, int p, int end) {
    // 18 digits always fit
    if (end - p > 18 || p == end) return int.tryParse(_ascii(b, p, end));
    bool minus = b[p] == 0x2d;
    if (minus && ++p == end) return null;
    int v = 0;
    for (; p < end; p++) {
      int digit = b[p] ^ 0x30;
      if (digit > 9) return null;
      v = v * 10 + digit;
    }
    return minus ? -v : v;
  }

  /// Null: not a number.
  static double? _double(Uint8List b, int p, int end) {
    int start = p;
    bool minus = p < end && b[p] == 0x2d;
    if (minus) p++;
    // Up to 15 digits and up to 10^22 are exact in a double, so one division
    // gives the right rounding. This is most DECIMAL values.
    int v = 0;
    int digits = 0;
    int point = -1;
    for (; p < end; p++) {
      int digit = b[p] ^ 0x30;
      if (digit <= 9) {
        v = v * 10 + digit;
        if (++digits > 15) break;
      } else if (b[p] == 0x2e && point < 0) {
        point = digits;
      } else {
        break;
      }
    }
    if (p < end || digits == 0) return double.tryParse(_ascii(b, start, end));
    double value = v.toDouble();
    if (point >= 0) value /= _powers[digits - point];
    return minus ? -value : value;
  }

  static final Float64List _powers = Float64List.fromList(<double>[
    1,
    1e1,
    1e2,
    1e3,
    1e4,
    1e5,
    1e6,
    1e7,
    1e8,
    1e9,
    1e10,
    1e11,
    1e12,
    1e13,
    1e14,
    1e15,
  ]);

  static String _ascii(Uint8List b, int p, int end) =>
      String.fromCharCodes(b, p, end);

  /// `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS` and `YYYY-MM-DD HH:MM:SS.ffffff`.
  /// Null: another text.
  static Object? _textDate(Uint8List b, int p, int end) {
    int n = end - p;
    if (n != 10 && n < 19) return null;
    int year = _digits(b, p, 4);
    int month = _digits(b, p + 5, 2);
    int day = _digits(b, p + 8, 2);
    int hour = 0;
    int minute = 0;
    int second = 0;
    int micros = 0;
    if (n > 10) {
      hour = _digits(b, p + 11, 2);
      minute = _digits(b, p + 14, 2);
      second = _digits(b, p + 17, 2);
      if (n > 20) {
        int digits = n - 20 < 6 ? n - 20 : 6;
        micros = _digits(b, p + 20, digits);
        for (int i = digits; i < 6; i++) {
          micros *= 10;
        }
      }
    }
    if (year | month | day | hour | minute | second | micros < 0) return null;
    return _dateOf(year, month, day, hour, minute, second, micros);
  }

  /// The number of [n] digits at [p], or a negative number.
  static int _digits(Uint8List b, int p, int n) {
    int v = 0;
    for (int i = p; i < p + n; i++) {
      int digit = b[i] ^ 0x30;
      if (digit > 9) return -1;
      v = v * 10 + digit;
    }
    return v;
  }

  /// A binary date of [n] bytes: the parts after them are 0.
  static Object _date(Uint8List b, ByteData d, int p, int n) => _dateOf(
    n >= 2 ? d.getUint16(p, Endian.little) : 0,
    n >= 3 ? b[p + 2] : 0,
    n >= 4 ? b[p + 3] : 0,
    n >= 5 ? b[p + 4] : 0,
    n >= 6 ? b[p + 5] : 0,
    n >= 7 ? b[p + 6] : 0,
    n >= 11 ? d.getUint32(p + 7, Endian.little) : 0,
  );

  static Object _dateOf(int y, int mo, int d, int h, int mi, int s, int us) {
    if (mo == 0 || d == 0) {
      // a zero date like 0000-00-00 is not a DateTime, keep the text
      return '${y.toString().padLeft(4, '0')}-${_two(mo)}-${_two(d)} '
          '${_two(h)}:${_two(mi)}:${_two(s)}';
    }
    int seconds = daysOf(y, mo, d) * 86400 + h * 3600 + mi * 60 + s;
    return DateTime.fromMicrosecondsSinceEpoch(
      seconds * 1000000 + us,
      isUtc: true,
    );
  }

  static String _two(int v) => v < 10 ? '0$v' : '$v';

  /// The days since 1970-01-01. The years start in March here, so the leap day
  /// is the last day of a year.
  static int daysOf(int y, int m, int d) {
    if (m <= 2) y--;
    // the years come from 16 bits, so y is -1 or more
    int era = (y >= 0 ? y : y - 399) ~/ 400;
    int yearOfEra = y - era * 400;
    int dayOfYear = (153 * ((m + 9) % 12) + 2) ~/ 5 + d - 1;
    int dayOfEra =
        yearOfEra * 365 + yearOfEra ~/ 4 - yearOfEra ~/ 100 + dayOfYear;
    return era * 146097 + dayOfEra - 719468;
  }

  /// A binary TIME of [n] bytes as text, eg. `-26:03:04.000005`.
  static String _time(Uint8List b, ByteData d, int p, int n) {
    if (n < 8) return '00:00:00';
    int hours = d.getUint32(p + 1, Endian.little) * 24 + b[p + 5];
    String text =
        '${b[p] == 1 ? '-' : ''}${_two(hours)}:${_two(b[p + 6])}:'
        '${_two(b[p + 7])}';
    int micros = n >= 12 ? d.getUint32(p + 8, Endian.little) : 0;
    return micros == 0 ? text : '$text.${'$micros'.padLeft(6, '0')}';
  }
}
