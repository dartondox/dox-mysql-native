@TestOn('linux || mac-os')
library;

import 'dart:async';
import 'dart:typed_data';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:test/test.dart';

import 'fake_server.dart';

/// What a server sends, through a whole connection: the cases that had a test
/// only on one part of the engine.

const Duration _soon = Duration(seconds: 10);

void main() {
  late FakeServer server;

  setUp(() async => server = await FakeServer.start());
  tearDown(() => server.close());

  MysqlNativePool open([String options = '']) {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://u:pw@127.0.0.1:${server.port}/db'
      '?reset_connection=false&pool_min=0&$options',
    );
    addTearDown(pool.close);
    return pool;
  }

  // The server closes the connection after such an error. Here it stays open:
  // the next request must not depend on when the close comes.
  for (bool prepare in <bool>[false, true]) {
    String what = prepare ? 'a prepare' : 'a query';
    test(
      '$what with a link error: the next one is on a new connection',
      () async {
        server.onCommand = (int command, Uint8List payload) =>
            String.fromCharCodes(payload, 1).startsWith('BIG')
            ? <List<int>>[
                <int>[
                  0xFF,
                  1153 & 0xFF,
                  1153 >> 8,
                  ...'#08S01too big'.codeUnits,
                ],
              ]
            : <List<int>>[ok];
        MysqlNativePool pool = open('pool_max=1');
        await expectLater(
          pool
              .query('BIG', parameters: prepare ? <Object?>[1] : null)
              .timeout(_soon),
          throwsA(
            isA<MysqlException>()
                .having((MysqlException e) => e.code, 'code', 1153)
                .having((MysqlException e) => e.sqlState, 'sqlState', '08S01'),
          ),
        );
        await pool.query('SELECT 1').timeout(_soon);
        expect(server.clients, hasLength(2));
      },
    );
  }

  test('a link error of the ROLLBACK after a failed COMMIT', () async {
    server.onCommand = (int command, Uint8List payload) =>
        switch (String.fromCharCodes(payload, 1)) {
          'COMMIT' => <List<int>>[error(1180, 'no commit')],
          'ROLLBACK' => <List<int>>[
            <int>[0xFF, 1053 & 0xFF, 1053 >> 8, ...'#08S01shutdown'.codeUnits],
          ],
          _ => <List<int>>[ok],
        };
    MysqlNativePool pool = open('pool_max=1');
    int tx = await pool.begin().timeout(_soon);
    await expectLater(
      pool.commit(tx).timeout(_soon),
      throwsA(
        isA<MysqlException>().having(
          (MysqlException e) => e.code,
          'code',
          1180,
        ),
      ),
    );
    // after the answer to the ROLLBACK: a request before it is sent behind it
    await Future<void>.delayed(const Duration(milliseconds: 200));
    await pool.query('SELECT 1').timeout(_soon);
    expect(server.commands, contains('\x03ROLLBACK'));
    expect(server.clients, hasLength(2));
  });

  test('a column name over 65535 bytes', () async {
    String name = 'a' * 70000;
    server.onCommand = (int command, Uint8List payload) => <List<int>>[
      <int>[2],
      column(name, 253),
      column('b', 253),
      <int>[...lenenc('x'.codeUnits), ...lenenc('y'.codeUnits)],
      endOfRows,
    ];
    MysqlNativePool pool = open('pool_max=1');
    for (int i = 0; i < 2; i++) {
      MysqlNativeResult r = await pool.query('SELECT $i').timeout(_soon);
      expect(r.columns, <String>[name, 'b']);
      expect(r.rows.single, <String, Object?>{name: 'x', 'b': 'y'});
    }
    expect(server.clients, hasLength(1));
  });

  test('a bad extra field of a MariaDB column is an error', () async {
    const List<int> json = <int>[1, 4, 0x6a, 0x73, 0x6f, 0x6e];
    List<int> extra = json;
    server
      ..version = '11.8.2-MariaDB'
      ..caps &= ~Caps.longPassword
      ..mariaCaps = MariaCaps.extendedMetadata
      ..onCommand = (int command, Uint8List payload) => <List<int>>[
        <int>[2],
        column('j', 252, extra: extra),
        column('t', 252, extra: const <int>[]),
        <int>[...lenenc('[1]'.codeUnits), ...lenenc('[1]'.codeUnits)],
        endOfRows,
      ];
    MysqlNativePool pool = open('pool_max=1');
    const Map<String, Object?> row = <String, Object?>{
      'j': <Object?>[1],
      't': '[1]',
    };
    expect((await pool.query('SELECT 1').timeout(_soon)).rows.single, row);
    for (List<int> bad in <List<int>>[
      <int>[1],
      <int>[1, 200, 0x6a],
      <int>[1, 0xFE, 255, 255, 255, 255, 255, 255, 255, 255],
    ]) {
      extra = bad;
      await expectLater(
        pool.query('SELECT 1').timeout(_soon),
        throwsA(
          isA<MysqlException>().having(
            (MysqlException e) => e.message,
            'message',
            contains('bad packet from the server'),
          ),
        ),
      );
    }
    // the next one gets a new connection
    extra = json;
    expect((await pool.query('SELECT 1').timeout(_soon)).rows.single, row);
  });

  test('a date that is no date comes as its text', () async {
    // the last character has 2 bytes: a cut in it must not throw
    List<int> odd = <int>[...'2024-02-29 13:14:15.12345'.codeUnits, 0xCA, 0xBF];
    server.onCommand = (int command, Uint8List payload) => <List<int>>[
      <int>[2],
      column('d', 12),
      column('e', 12),
      <int>[...lenenc(odd), ...lenenc('2024-02-29 13:14:15.5'.codeUnits)],
      endOfRows,
    ];
    MysqlNativeResult r = await open().query('SELECT 1').timeout(_soon);
    expect(r.rows.single, <String, Object?>{
      'd': '2024-02-29 13:14:15.12345\u02bf',
      'e': DateTime.utc(2024, 2, 29, 13, 14, 15, 500),
    });
  });

  test('the name of the server is asked first, before a request', () async {
    List<String> first = <String>[];
    server.onLogin = (FakeClient client, Uint8List login) async {
      client.send(ok);
      first.add(String.fromCharCodes(await client.next(), 1));
      client.answer(oneText('one'.codeUnits));
      return true;
    };
    await open('pool_max=1').query('SELECT 1').timeout(_soon);
    expect(first, <String>['SELECT @@server_uuid']);
    expect(server.commands.map((String c) => c.substring(1)), <String>[
      'SELECT 1',
    ]);
  });

  test(
    'a server with no name gets no KILL, and no connection for it',
    () async {
      server
        ..name = (() => '')
        ..onCommand = (int command, Uint8List payload) => null;
      MysqlNativePool pool = open('pool_max=1');
      MysqlCancelToken token = MysqlCancelToken();
      Future<MysqlNativeResult> slow = pool.query('H', cancelToken: token);
      for (int i = 0; i < 500 && server.commands.isEmpty; i++) {
        await Future<void>.delayed(const Duration(milliseconds: 10));
      }
      token.cancel();
      await expectLater(
        slow.timeout(const Duration(seconds: 3)),
        throwsA(isA<MysqlQueryCancelledException>()),
      );
      // the keeper had the time to open one
      await Future<void>.delayed(const Duration(milliseconds: 300));
      expect(server.clients, hasLength(1));
      expect(server.commands.where((String c) => c.contains('KILL')), isEmpty);
    },
  );

  test('a failed connect names the host and the port, not the password', () {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://u:secret@127.0.0.1:1/db?pool_min=0',
    );
    addTearDown(pool.close);
    expect(
      pool.query('SELECT 1').timeout(_soon),
      throwsA(
        isA<MysqlException>().having(
          (MysqlException e) => e.message,
          'message',
          allOf(
            startsWith(
              'dox_mysql_native: can not connect to host 127.0.0.1, port 1: ',
            ),
            isNot(contains('secret')),
          ),
        ),
      ),
    );
  });
}
