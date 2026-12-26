import 'dart:typed_data';

/// Finds the statements that change a table: a prepared statement from before
/// such a change has the old columns.
abstract final class Ddl {
  static final List<Uint8List> _words = <Uint8List>[
    for (String word in <String>['create', 'alter', 'drop', 'rename'])
      Uint8List.fromList(word.codeUnits),
  ];

  /// True when a statement of [sql] starts with CREATE, ALTER, DROP or RENAME.
  /// The server can have backslash escapes on or off: a true for either counts
  /// (that costs one more PREPARE, never a wrong result).
  static bool isIn(Uint8List sql) =>
      _scan(sql, true) || (sql.contains(0x5c) && _scan(sql, false));

  static bool _scan(Uint8List s, bool escapes) {
    int i = 0;
    bool start = true; // at the start of a statement
    while (i < s.length) {
      int c = s[i];
      if (_isSpace(c)) {
        i++;
        continue;
      }
      if (c == 0x2f && _at(s, i + 1) == 0x2a) {
        i += 2;
        while (_at(s, i) != 0x2a || _at(s, i + 1) != 0x2f) {
          // not closed: a comment to the end
          if (++i >= s.length) return false;
        }
        i += 2;
        continue;
      }
      // MySQL needs a space or a control character after `--`
      if (c == 0x23 ||
          c == 0x2d &&
              _at(s, i + 1) == 0x2d &&
              (_at(s, i + 2) <= 0x20 || _at(s, i + 2) == 0x7f)) {
        i = s.indexOf(0x0a, i) + 1;
        if (i == 0) return false;
        continue;
      }
      if (start && _isWord(s, i)) return true;
      start = c == 0x3b;
      i++;
      if (c == 0x27 || c == 0x22 || c == 0x60) {
        // a string or a quoted name. A doubled quote is two in a row.
        while (_at(s, i) != c) {
          if (i >= s.length) return false;
          i += escapes && c != 0x60 && s[i] == 0x5c ? 2 : 1;
        }
        i++;
      }
    }
    return false;
  }

  /// The byte at [i], or -1 after the end.
  static int _at(Uint8List s, int i) => i < s.length ? s[i] : -1;

  static bool _isSpace(int c) => c == 0x20 || (c >= 0x09 && c <= 0x0d);

  static bool _isWord(Uint8List s, int i) {
    for (Uint8List word in _words) {
      int n = 0;
      while (n < word.length && (_at(s, i + n) | 0x20) == word[n]) {
        n++;
      }
      if (n == word.length) return true;
    }
    return false;
  }
}
