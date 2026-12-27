import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'fake_server.dart';

/// The files of `fuzz/corpus/[name]`, in the order of their names.
List<Uint8List> seedFiles(String name) {
  List<File> files = Directory('fuzz/corpus/$name')
      .listSync()
      .whereType<File>()
      .toList();
  files.sort((File a, File b) => a.path.compareTo(b.path));
  return <Uint8List>[for (File f in files) f.readAsBytesSync()];
}

/// Throws when the seed [file] does not give [want] in the result of its first
/// request. [head]: the bytes before those of the server, and the byte before
/// them is the first request. A target that only compares two runs is also
/// clean when each request fails, eg. with no login: this check runs first.
Future<void> mustGive(
  FakeServer server,
  String file,
  int head,
  String want,
) async {
  Uint8List input = File('fuzz/corpus/$file').readAsBytesSync();
  Uint8List stream = Uint8List.sublistView(input, head);
  List<int> setup = <int>[head > 2 ? input[2] : 0];
  for (int piece in <int>[stream.length, 7]) {
    String got = (await server.run(setup, stream, piece)).single;
    if (!got.contains(want)) {
      throw StateError(
        'the target is broken: $file in pieces of $piece bytes gives\n$got\n'
        'and not\n$want',
      );
    }
  }
}

/// A part of the row of the seeds with `types` and `rows` in their names.
const String typesRow =
    'rows: [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t, u, v, '
    'w, x, y, z] [{a: -1, b: -2, c: 3, d: -4, e: 18446744073709551615, '
    'f: true, g: 1.5, h: -2.25, i: -10.2, j: hé, k: text \u{1F600}, '
    'l: [0, 1, 255], m: 2024-05-06 00:00:00.000Z, '
    'n: 2024-05-06 07:08:09.123456Z, o: 2024-05-06 07:08:09.000Z, '
    'p: -26:03:04.500';

/// Another part of it, from a MariaDB that marks its JSON columns: `r` is a
/// JSON column, `y` is a LONGTEXT, so it stays text.
const String markedRow =
    'r: {x: [1, 2.5, é], y: {z: null}}, s: [5], t: y, u: null, v: 16777215, '
    'w: [97, 255], x: abc, y: [1, {"a": true}], z: 255}';

/// The rows of the seeds with `stream_5_rows` in their names.
const String streamRows =
    'stream: [{g: 1, t: r1}, {g: 2, t: r2}, {g: 3, t: r3}, {g: 4, t: r4}, '
    '{g: 5, t: r5}]';

/// The size of the pieces that byte 0 asks for: 1 to 64 bytes, but at most
/// 64 pieces, so a long input does not take long.
int pieceOf(Uint8List input) => max(input[0] % 64 + 1, input.length ~/ 64);

/// Throws when the first [count] requests got other results with the bytes
/// all at once ([whole]) than in pieces ([parts]).
void same(List<String> whole, List<String> parts, int count) {
  for (int i = 0; i < count; i++) {
    if (whole[i] != parts[i]) {
      throw StateError(
        'request $i: all at once and in pieces give other results:\n'
        '${whole[i]}\n${parts[i]}',
      );
    }
  }
}

/// Whole packets and the heads of values that a change can insert.
const List<String> protocolWords = <String>[
  // OK, with one more result, the end of rows, an old EOF
  '\x07\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00',
  '\x07\x00\x00\x01\x00\x01\x05\x0a\x00\x00\x00',
  '\x07\x00\x00\x04\xfe\x00\x00\x02\x00\x00\x00',
  '\x07\x00\x00\x04\xfe\x00\x00\x0a\x00\x00\x00',
  '\x05\x00\x00\x03\xfe\x00\x00\x02\x00',
  // errors: a syntax error, a killed query, a lost statement
  '\x0c\x00\x00\x01\xff\x28\x04#42000bad',
  '\x0c\x00\x00\x01\xff\x25\x05#70100int',
  '\x0b\x00\x00\x01\xff\xdb\x04#HY000no',
  // the number of columns: 1, 2, a request for a file, too many
  '\x01\x00\x00\x01\x01',
  '\x01\x00\x00\x01\x02',
  '\x02\x00\x00\x01\xfb\x2f',
  '\x03\x00\x00\x01\xfc\xff\xff',
  // a column definition: text, a number, a date, JSON
  '\x17\x00\x00\x02\x03def\x00\x00\x00\x01c\x00\x0c\x2d\x00\x04\x00\x00\x00'
      '\xfd\x00\x00\x00\x00\x00',
  '\x17\x00\x00\x02\x03def\x00\x00\x00\x01c\x00\x0c\x3f\x00\x14\x00\x00\x00'
      '\x08\x20\x00\x00\x00\x00',
  '\x17\x00\x00\x02\x03def\x00\x00\x00\x01c\x00\x0c\x3f\x00\x13\x00\x00\x00'
      '\x0c\x80\x00\x00\x00\x00',
  '\x17\x00\x00\x02\x03def\x00\x00\x00\x01c\x00\x0c\x2d\x00\x04\x00\x00\x00'
      '\xf5\x90\x00\x00\x00\x00',
  // the same with the extra field of MariaDB: none, and JSON
  '\x18\x00\x00\x02\x03def\x00\x00\x00\x01c\x00\x00\x0c\x2d\x00\x04\x00\x00\x00'
      '\xfc\x00\x00\x00\x00\x00',
  '\x1e\x00\x00\x02\x03def\x00\x00\x00\x01c\x00\x06\x01\x04json\x0c\x2d\x00'
      '\x04\x00\x00\x00\xfc\x00\x00\x00\x00\x00',
  '\x06\x01\x04json',
  // rows: a text, a NULL, a binary row with an int
  '\x02\x00\x00\x03\x01x',
  '\x01\x00\x00\x03\xfb',
  '\x0a\x00\x00\x03\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00',
  // the answer to a PREPARE: id 1, 1 column, 1 parameter
  '\x0c\x00\x00\x01\x00\x01\x00\x00\x00\x01\x00\x01\x00\x00\x00\x00',
  '\x0c\x00\x00\x01\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00',
  // the login: a switch of the plugin, more data, the fast and the full way
  '\x16\x00\x00\x02\xfemysql_native_password\x00',
  '\x2c\x00\x00\x02\xfecaching_sha2_password\x00abcdefghijklmnopqrst\x00',
  '\x16\x00\x00\x02\xfemysql_clear_password\x00',
  '\x02\x00\x00\x02\x01\x03',
  '\x02\x00\x00\x02\x01\x04',
  '\x1c\x00\x00\x04\x01-----BEGIN PUBLIC KEY-----\n',
  'MariaDB',
  // a full part of a packet, and lengths
  '\xff\xff\xff',
  '\x00\x00\x00',
  '\xfc\xff\xff',
  '\xfd\xff\xff\xff',
  '\xfe\xff\xff\xff\xff\xff\xff\xff\x7f',
  '\xfe\x00\x00\x00\x00\x00\x00\x00\x80',
  '\xfb',
  '\x00',
];
