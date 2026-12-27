import 'dart:typed_data';

import 'package:dox_convert/dox_convert.dart';

/// The text and JSON values of a row, from the bytes of the server.
abstract final class TextCell {
  /// UTF-8 text
  static String text(Uint8List b, int at, int end) {
    if (end - at >= _long) return _utf8(b, at, end);
    // ASCII text skips the decoder object that each decode makes
    int i = at;
    while (i < end && b[i] < 0x80) {
      i++;
    }
    if (i == end) return String.fromCharCodes(b, at, end);
    return _utf8(b, at, end);
  }

  /// From this length, dox_convert is faster than the loop of [text].
  static const int _long = 64;

  /// A bad byte gives U+FFFD. A throw here would fail the whole result.
  static String _utf8(Uint8List b, int at, int end) =>
      utf8.decode(Uint8List.sublistView(b, at, end), allowMalformed: true);

  /// Simple JSON goes through [_QuickJson]. [_QuickJson.no] for the rest,
  /// and for a big value: it gains little, and one that is not simple near
  /// its end would be read twice.
  static Object? _quick(Uint8List b, int at, int end) =>
      end - at <= _QuickJson.maxLength
      ? _QuickJson.parse(b, at, end)
      : _QuickJson.no;

  /// A JSON value. Text that is not valid JSON stays text, like in
  /// [maybeJson], so bad data from the server does not throw.
  static Object? json(Uint8List b, int at, int end) {
    Object? v = _quick(b, at, end);
    if (!identical(v, _QuickJson.no)) return v;
    try {
      return _json.convert(Uint8List.sublistView(b, at, end));
    } on FormatException {
      return text(b, at, end);
    }
  }

  /// JSON from the bytes, with no text in between. A bad byte in a string
  /// gives U+FFFD, like in [text].
  static final Converter<List<int>, Object?> _json = const Utf8Decoder(
    allowMalformed: true,
  ).fuse(const JsonDecoder());

  /// MariaDB: text that is a JSON object or array is decoded
  static Object? maybeJson(Uint8List b, int at, int end) {
    if (at < end && (b[at] == 0x7b || b[at] == 0x5b)) {
      return json(b, at, end);
    }
    String s = text(b, at, end);
    String t = s.trimLeft();
    if (!t.startsWith('{') && !t.startsWith('[')) return s;
    return _orText(s);
  }

  static Object? _orText(String s) {
    try {
      return jsonDecode(s);
    } on FormatException {
      return s;
    }
  }
}

/// A parser for the simple JSON that most JSON values are:
/// ASCII strings with no escapes, integers of up to 18 digits, lists,
/// maps, true, false and null. It gives the same values as the Dart
/// decoder. For other JSON (an escape, a non-ASCII byte, a decimal or
/// exponent, deep nesting, bad JSON) it gives [no], and the caller lets
/// the Dart decoder parse all of the value.
///
/// The Dart decoder makes several objects for each call. For a small
/// value like `["a", "b"]` that is most of the cost.
abstract final class _QuickJson {
  /// the JSON is not simple
  static const Object no = _QuickNo();

  /// the longest JSON text it tries, in bytes
  static const int maxLength = 4096;

  /// lists and maps in lists and maps, at most. The parser is recursive.
  static const int _maxDepth = 64;

  // ponytail: static state, as a parse is sync and does not call out
  static final Uint8List _none = Uint8List(0);
  static Uint8List _b = _none;
  static int _at = 0;
  static int _end = 0;

  static Object? parse(Uint8List b, int at, int end) {
    _b = b;
    _at = at;
    _end = end;
    Object? v = _value(0);
    if (!identical(v, no)) {
      _space();
      if (_at != _end) v = no;
    }
    _b = _none; // keep no row buffer alive
    return v;
  }

  // the loops below work on locals: a static field is a load (and a
  // store) for each byte
  static void _space() {
    Uint8List b = _b;
    int at = _at;
    int end = _end;
    while (at < end) {
      int c = b[at];
      if (c != 0x20 && c != 0x0a && c != 0x0d && c != 0x09) break;
      at++;
    }
    _at = at;
  }

  static Object? _value(int depth) {
    _space();
    if (_at >= _end) return no;
    int c = _b[_at];
    if (c == 0x22) return _string();
    if (c == 0x5b) return depth < _maxDepth ? _list(depth + 1) : no;
    if (c == 0x7b) return depth < _maxDepth ? _map(depth + 1) : no;
    if (c == 0x2d || (c >= 0x30 && c <= 0x39)) return _int();
    if (_word(c == 0x74 ? 'true' : (c == 0x66 ? 'false' : 'null'))) {
      return c == 0x74 ? true : (c == 0x66 ? false : null);
    }
    return no;
  }

  static bool _word(String w) {
    if (_end - _at < w.length) return false;
    for (int i = 0; i < w.length; i++) {
      if (_b[_at + i] != w.codeUnitAt(i)) return false;
    }
    _at += w.length;
    return true;
  }

  /// at the opening quote
  static Object? _string() {
    Uint8List b = _b;
    int end = _end;
    int start = _at + 1;
    for (int at = start; at < end; at++) {
      int c = b[at];
      if (c == 0x22) {
        _at = at + 1;
        return String.fromCharCodes(b, start, at);
      }
      // an escape, a control byte (bad JSON) or a non-ASCII byte
      if (c == 0x5c || c < 0x20 || c >= 0x80) return no;
    }
    return no;
  }

  static Object? _int() {
    Uint8List b = _b;
    int end = _end;
    int at = _at;
    bool minus = b[at] == 0x2d;
    if (minus) at++;
    int start = at;
    int v = 0;
    while (at < end) {
      int c = b[at];
      if (c < 0x30 || c > 0x39) break;
      v = v * 10 + (c - 0x30);
      at++;
    }
    _at = at;
    int digits = at - start;
    if (digits == 0 || digits > 18) return no;
    // a leading zero (bad JSON)
    if (digits > 1 && b[start] == 0x30) return no;
    // a decimal or an exponent
    if (at < end) {
      int c = b[at];
      if (c == 0x2e || c == 0x65 || c == 0x45) return no;
    }
    return minus ? -v : v;
  }

  /// at `[`
  static Object? _list(int depth) {
    _at++;
    List<dynamic> list = <dynamic>[];
    _space();
    if (_at < _end && _b[_at] == 0x5d) {
      _at++;
      return list;
    }
    while (true) {
      Object? v = _value(depth);
      if (identical(v, no)) return no;
      list.add(v);
      _space();
      if (_at >= _end) return no;
      int c = _b[_at++];
      if (c == 0x5d) return list;
      if (c != 0x2c) return no;
    }
  }

  /// at `{`
  static Object? _map(int depth) {
    _at++;
    Map<String, dynamic> map = <String, dynamic>{};
    _space();
    if (_at < _end && _b[_at] == 0x7d) {
      _at++;
      return map;
    }
    while (true) {
      _space();
      if (_at >= _end || _b[_at] != 0x22) return no;
      Object? key = _string();
      if (identical(key, no)) return no;
      _space();
      if (_at >= _end || _b[_at++] != 0x3a) return no;
      Object? v = _value(depth);
      if (identical(v, no)) return no;
      map[key as String] = v;
      _space();
      if (_at >= _end) return no;
      int c = _b[_at++];
      if (c == 0x7d) return map;
      if (c != 0x2c) return no;
    }
  }
}

final class _QuickNo {
  const _QuickNo();
}
