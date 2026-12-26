@TestOn('linux || mac-os')
library;

import 'dart:async';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:test/test.dart';

import 'fake_server.dart';

/// A server that does not know CLIENT_DEPRECATE_EOF (before MySQL 5.7.5 and
/// MariaDB 10.2, and some proxies): it sends an EOF packet behind the column
/// definitions, and another one at the end of the rows.

const Duration _soon = Duration(seconds: 10);

/// a value of a text column in a row, as text or in the binary form
List<int> _row(String text, bool binary) => <int>[
  if (binary) ...<int>[0, 0],
  ...lenenc(text.codeUnits),
];

void main() {
  late FakeServer server;

  /// `0 ...` has no rows, `3 ...` has three
  List<List<int>> answer(int command, Uint8List payload) {
    String text = String.fromCharCodes(payload, 1);
    if (command == Com.prepare) {
      int count = '?'.allMatches(text).length;
      int columns = text.startsWith('DO') ? 0 : 1;
      return <List<int>>[
        // the first letter is the id
        <int>[0, payload[1], 0, 0, 0, columns, 0, count, 0, 0, 0, 0],
        for (int i = 0; i < count; i++) column('?', 253),
        if (count > 0) eof,
        if (columns > 0) ...<List<int>>[column('t', 253), eof],
      ];
    }
    bool binary = command == Com.execute;
    int rows = command == Com.reset ? -1 : payload[1] - 0x30;
    // also DO, which has the id 0x44
    if (rows < 0 || rows > 9) return <List<int>>[ok];
    return <List<int>>[
      <int>[1],
      column('t', 253),
      eof,
      for (int i = 0; i < rows; i++) _row('row $i', binary),
      eof,
    ];
  }

  setUp(() async {
    server = await FakeServer.start();
    server
      ..caps &= ~Caps.deprecateEof
      ..onCommand = answer;
  });
  tearDown(() => server.close());

  MysqlNativePool open([String options = '']) {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://u:pw@127.0.0.1:${server.port}/db?pool_min=0&pool_max=1&$options',
    );
    addTearDown(pool.close);
    return pool;
  }

  List<Object?> texts(MysqlNativeResult r) => <Object?>[
    for (Map<String, dynamic> row in r.rows) row['t'],
  ];

  test('rows as text and of a statement, also none', () async {
    MysqlNativePool pool = open();
    List<MysqlNativeResult> all = await Future.wait(<Future<MysqlNativeResult>>[
      for (int turn = 0; turn < 2; turn++)
        for (String sql in <String>['3 a', '0 a', '3 ?', '0 ? ?', 'DO ?'])
          pool.query(
            sql,
            parameters: <Object?>[
              for (int i in '?'.allMatches(sql).map(_one)) i,
            ],
          ),
    ]).timeout(_soon);
    const List<String> three = <String>['row 0', 'row 1', 'row 2'];
    for (int i = 0; i < all.length; i++) {
      expect(texts(all[i]), i % 5 == 0 || i % 5 == 2 ? three : isEmpty);
      if (i % 5 != 4) expect(all[i].columns, <String>['t']);
    }
    expect(server.clients, hasLength(1));
  });

  test('a stream', () async {
    List<int> sizes = <int>[];
    await for (MysqlNativeResult r
        in open()
            .stream('9 ?', parameters: <Object?>[1], chunkSize: 4)
            .timeout(_soon)) {
      sizes.add(r.rows.length);
    }
    expect(sizes, <int>[4, 4, 1]);
  });

  test('many results: the first one, and the next command is right', () async {
    const List<int> more = <int>[0xFE, 0, 0, 0x0A, 0];
    server.onCommand = (int command, Uint8List payload) {
      List<List<int>> one = answer(command, payload);
      if (payload.last != 0x2B) return one;
      return <List<int>>[...one.take(one.length - 1), more, ...one];
    };
    MysqlNativePool pool = open('reset_connection=false');
    List<MysqlNativeResult> all = await Future.wait(<Future<MysqlNativeResult>>[
      pool.query('2 +'),
      pool.query('0 +'),
      pool.query('1'),
    ]).timeout(_soon);
    expect(all.map(texts), <List<String>>[
      <String>['row 0', 'row 1'],
      <String>[],
      <String>['row 0'],
    ]);
  });

  test('errors at each place', () async {
    List<int> no = error(1, 'no');
    List<List<int>> head = <List<int>>[
      <int>[1],
      column('t', 253),
    ];
    for (List<List<int>> bad in <List<List<int>>>[
      <List<int>>[no],
      <List<int>>[...head, no],
      <List<int>>[...head, eof, no],
      <List<int>>[...head, eof, _row('a', false), no],
    ]) {
      server.onCommand = (int command, Uint8List payload) =>
          payload.last == 0x21 ? bad : answer(command, payload);
      MysqlNativePool pool = open();
      Future<MysqlNativeResult> next = pool.query('1');
      await expectLater(
        pool.query('!').timeout(_soon),
        throwsA(
          isA<MysqlException>().having(
            (MysqlException e) => (e.code, e.message),
            'error',
            (1, 'no'),
          ),
        ),
      );
      expect(texts(await next.timeout(_soon)), <String>['row 0']);
      pool.close();
    }
  });

  test('a packet that is not an EOF is an error, not no rows', () async {
    for (List<List<int>> bad in <List<List<int>>>[
      // the ones of a server that knows the flag
      <List<int>>[
        <int>[1],
        column('t', 253),
        _row('a', false),
        endOfRows,
      ],
      <List<int>>[
        <int>[1],
        column('t', 253),
        eof,
        endOfRows,
      ],
    ]) {
      server.onCommand = (int command, Uint8List payload) => bad;
      await expectLater(
        open().query('x').timeout(_soon),
        throwsA(isA<MysqlException>()),
      );
    }
  });

  test('nothing runs in the old session when it knows no reset', () async {
    server.onCommand = (int command, Uint8List payload) => command == Com.reset
        ? <List<int>>[error(1047, 'Unknown command')]
        : answer(command, payload);
    MysqlNativePool pool = open();
    for (int i = 0; i < 3; i++) {
      // right after the answer: the reset is on its way
      expect(texts(await pool.query('1').timeout(_soon)), <String>['row 0']);
    }
    expect(server.clients, hasLength(3));
  });

  test('a KILL asks for the name, and the connection moves', () async {
    server.onCommand = (int command, Uint8List payload) {
      String text = String.fromCharCodes(payload, 1);
      if (text == 'H') return null;
      if (text.startsWith('KILL')) {
        for (FakeClient client in server.clients) {
          if (client.isHeld) client.answer(<List<int>>[error(1317, 'stopped')]);
          client.isHeld = false;
        }
        return <List<int>>[ok];
      }
      return answer(command, payload);
    };
    MysqlNativePool pool = open();
    int tx = await pool.begin();
    MysqlCancelToken token = MysqlCancelToken();
    Timer(const Duration(milliseconds: 100), token.cancel);
    await expectLater(
      pool.query('H', transaction: tx, cancelToken: token).timeout(_soon),
      throwsA(isA<MysqlQueryCancelledException>()),
    );
    // the end of the cancel
    await Future<void>.delayed(const Duration(milliseconds: 200));
    expect(server.commands, contains('\x03KILL QUERY 7'));
    await pool.commit(tx);
    expect(await Isolate.run(_rowsThere(pool.handle)), 3);
    // the pool, and the one with the KILL
    expect(server.clients, hasLength(2));
  });
}

int _one(Match m) => 1;

Future<int> Function() _rowsThere(int handle) => () async {
  MysqlNativeResult r = await MysqlNativePool.fromHandle(handle)
      .query('3 ?', parameters: <Object?>[1])
      .timeout(_soon);
  return r.rows.length;
};
