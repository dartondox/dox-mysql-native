import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:dox_mysql_native/src/pool.dart' show debugRowValues;
import 'package:test/test.dart';

late MysqlNativePool pool;

Future<List<Map<String, dynamic>>> rows(
  String sql, [
  Object? parameters,
]) async => (await pool.query(sql, parameters: parameters)).rows;

void main() {
  // DB_PORT and DB_USER like in pool_test.dart
  setUpAll(
    () => pool = MysqlNativePool.open(
      host: Platform.environment['DB_HOST'] ?? '127.0.0.1',
      port: int.parse(Platform.environment['DB_PORT'] ?? '3306'),
      user: Platform.environment['DB_USER'] ?? 'root',
      password: 'password',
      database: 'dox-framework',
      maxConnections: 1,
    ),
  );
  tearDownAll(() => pool.close());

  // a row shares its column index with the other rows of the sql, but it
  // must act like a map of its own
  group('a row is a normal map', () {
    const String sql =
        "SELECT 1 AS a, 'x1' AS b, NULL AS c UNION ALL SELECT 2, 'x2', NULL";

    test('keys, values and lookups', () async {
      Map<String, dynamic> row = (await rows(sql)).first;
      expect(row.keys, <String>['a', 'b', 'c']);
      expect(row.values, <Object?>[1, 'x1', null]);
      expect(row.length, 3);
      expect(row.isEmpty, isFalse);
      expect(row['b'], 'x1');
      expect(row.containsKey('c'), isTrue);
      expect(row['c'], isNull);
      expect(row.containsKey('zz'), isFalse);
      expect(row['zz'], isNull);
      expect(row.toString(), '{a: 1, b: x1, c: null}');
      expect(Map<String, dynamic>.of(row), <String, dynamic>{
        'a': 1,
        'b': 'x1',
        'c': null,
      });
    });

    test('a key made at run time finds the same value', () async {
      Map<String, dynamic> row = (await rows(sql)).first;
      String made = String.fromCharCodes('b'.codeUnits);
      expect(identical(made, 'b'), isFalse);
      expect(row[made], 'x1');
      expect(row['b'], 'x1');
      Object notText = 1;
      expect(row[notText], isNull);
    });

    test('a write changes that row only', () async {
      List<Map<String, dynamic>> list = await rows(sql);
      list[0]['b'] = 'changed';
      expect(list[0]['b'], 'changed');
      expect(list[1]['b'], 'x2');
      // the same sql again: the shared index did not change
      expect((await rows(sql))[0]['b'], 'x1');
    });

    test('add, remove and clear', () async {
      List<Map<String, dynamic>> list = await rows(sql);
      Map<String, dynamic> row = list[0];
      row['d'] = 4;
      expect(row.keys, <String>['a', 'b', 'c', 'd']);
      expect(row['d'], 4);
      row['a'] = 9; // after the add, the row has its own map
      expect(row['a'], 9);
      expect(row.remove('b'), 'x1');
      expect(row.keys, <String>['a', 'c', 'd']);
      expect(row.containsKey('b'), isFalse);
      row.clear();
      expect(row.isEmpty, isTrue);
      expect(row.keys, isEmpty);
      // the other rows and a new query keep all columns
      expect(list[1].keys, <String>['a', 'b', 'c']);
      expect((await rows(sql))[0].keys, <String>['a', 'b', 'c']);
    });
  });

  test('keys is a live view, and a change while iterating throws', () async {
    const String sql = 'SELECT 1 AS a, 2 AS b, 3 AS c';
    Map<String, dynamic> row = (await rows(sql)).single;
    Iterable<String> keys = row.keys;
    Iterable<MapEntry<String, dynamic>> entries = row.entries;
    row.remove('b');
    expect(keys.toList(), <String>['a', 'c']);
    expect(entries.map((MapEntry<String, dynamic> e) => e.key), <String>[
      'a',
      'c',
    ]);
    row.clear();
    expect(keys.length, 0);
    expect(keys, isEmpty);

    Map<String, dynamic> fresh = (await rows(sql)).single;
    expect(() {
      for (String k in fresh.keys) {
        fresh['new_$k'] = 1;
      }
    }, throwsConcurrentModificationError);
    Map<String, dynamic> other = (await rows(sql)).single;
    expect(
      () => other.forEach((String k, dynamic v) => other.remove('c')),
      throwsConcurrentModificationError,
    );
    // a new value for a column is not a change of the keys
    Map<String, dynamic> third = (await rows(sql)).single;
    for (String k in third.keys) {
      third[k] = 0;
    }
    expect(third, <String, dynamic>{'a': 0, 'b': 0, 'c': 0});
  });

  test('new columns of the same sql: old rows keep theirs', () async {
    await pool.query('DROP TABLE IF EXISTS mn_rows');
    await pool.query('CREATE TABLE mn_rows (id int)');
    await pool.query('INSERT INTO mn_rows VALUES (1)');
    const String sql = 'SELECT * FROM mn_rows';
    Map<String, dynamic> before = (await rows(sql)).single;
    await pool.query(
      "ALTER TABLE mn_rows ADD COLUMN name varchar(9) DEFAULT 'x'",
    );
    Map<String, dynamic> after = (await rows(sql)).single;
    expect(before, <String, dynamic>{'id': 1});
    expect(after, <String, dynamic>{'id': 1, 'name': 'x'});
    await pool.query('DROP TABLE mn_rows');
  });

  test(
    'two columns with the same name: the first place, the last value',
    () async {
      // like a map that gets the columns one after the other
      Map<String, dynamic> row = (await rows('SELECT 1 AS id, 2 AS x, 3 AS id'))
          .single;
      expect(row.keys, <String>['id', 'x']);
      expect(row['id'], 3);
      expect(row.length, 2);
    },
  );

  // a Dart rule: only core types can go to another isolate group. A row in
  // the same group works, a row to another group needs a copy.
  for (bool groups in <bool>[true, false]) {
    test('a row to an isolate, other group: $groups', () async {
      ReceivePort hello = ReceivePort();
      ReceivePort got = ReceivePort();
      addTearDown(hello.close);
      addTearDown(got.close);
      if (groups) {
        await Isolate.spawnUri(
          Uri.dataFromString(
            "import 'dart:isolate';"
            'void main(List<String> a, SendPort out) {'
            ' ReceivePort port = ReceivePort(); out.send(port.sendPort);'
            ' port.listen((dynamic m) {'
            ' (m[0] as SendPort).send(m[1]); port.close(); }); }',
            mimeType: 'application/dart',
          ),
          <String>[],
          hello.sendPort,
        );
      } else {
        await Isolate.spawn(_echo, hello.sendPort);
      }
      SendPort worker = await hello.first as SendPort;
      Map<String, dynamic> row = (await rows('SELECT 1 AS a, 2 AS b')).single;
      if (groups) {
        expect(
          () => worker.send(<Object>[got.sendPort, row]),
          throwsArgumentError,
        );
        worker.send(<Object>[got.sendPort, Map<String, dynamic>.of(row)]);
      } else {
        worker.send(<Object>[got.sendPort, row]);
      }
      expect(await got.first, <String, dynamic>{'a': 1, 'b': 2});
    });
  }

  test('a row keeps no value of a column that a later one hides', () async {
    Map<String, dynamic> row = (await rows("SELECT 'big' AS a, 1 AS a")).single;
    expect(row, <String, dynamic>{'a': 1});
    expect(debugRowValues(row), <Object?>[null, 1]);
  });

  test('clear of a row with its own map: an open iterator sees it', () async {
    Map<String, dynamic> row = (await rows('SELECT 1 AS a, 2 AS b')).single;
    row['c'] = 3;
    Iterator<String> keys = row.keys.iterator..moveNext();
    row.clear();
    expect(keys.moveNext, throwsConcurrentModificationError);
  });

  test('a remove of a key that is not there changes nothing', () async {
    Map<String, dynamic> row = (await rows('SELECT 1 AS a, 2 AS b')).single;
    for (String _ in row.keys) {
      expect(row.remove('zz'), isNull);
    }
    expect(row, <String, dynamic>{'a': 1, 'b': 2});
  });

  // the row may be kept (eg. in a cache) after a big or secret value left it
  test('a removed value does not stay in memory', () async {
    for (void Function(Map<String, dynamic>) drop
        in <void Function(Map<String, dynamic>)>[
          (Map<String, dynamic> r) => r.remove('b'),
          (Map<String, dynamic> r) => r.clear(),
          (Map<String, dynamic> r) {
            r['z'] = 1;
            r['b'] = null;
          },
        ]) {
      (Map<String, dynamic>, WeakReference<Object>) made =
          await Future<(Map<String, dynamic>, WeakReference<Object>)>(() async {
            Map<String, dynamic> row = (await rows(
              "SELECT 1 AS a, CAST(REPEAT('x', 100) AS BINARY) AS b",
            )).single;
            Object value = row['b'] as Object;
            drop(row);
            return (row, WeakReference<Object>(value));
          });
      await _collect(made.$2);
      expect(made.$2.target, isNull);
      expect(made.$1.containsKey('b') && made.$1['b'] != null, isFalse);
    }
  });

  test('a parameter that does not encode fails only its own query', () async {
    Future<List<Map<String, dynamic>>> first = rows('SELECT ? AS v', <Object?>[
      1,
    ]);
    Future<List<Map<String, dynamic>>> bad =
        Future<List<Map<String, dynamic>>>.sync(
          () => rows('SELECT ? AS v, ? AS w', <Object?>[
            'x' * 200000,
            <Object?>[Object()],
          ]),
        );
    Future<void> failed = expectLater(
      bad,
      throwsA(isA<JsonUnsupportedObjectError>()),
    );
    Future<List<Map<String, dynamic>>> last = rows('SELECT ? AS v', <Object?>[
      2,
    ]);
    await failed;
    expect((await first).single['v'], 1);
    expect((await last).single['v'], 2);
  });

  test('the rows list can grow', () async {
    List<Map<String, dynamic>> list = await rows('SELECT 1 AS a');
    list.add(<String, dynamic>{'a': 2});
    list.removeAt(0);
    expect(list.single['a'], 2);
  });

  test('the rows of a stream are normal maps too', () async {
    List<MysqlNativeResult> chunks = await pool
        .stream('SELECT 1 AS a UNION ALL SELECT 2')
        .toList();
    List<Map<String, dynamic>> list = <Map<String, dynamic>>[
      for (MysqlNativeResult c in chunks) ...c.rows,
    ];
    list[0]['b'] = 1;
    expect(list[0], <String, dynamic>{'a': 1, 'b': 1});
    expect(list[1], <String, dynamic>{'a': 2});
  });

  // a Map or List parameter is written as JSON in one pass to UTF-8
  test('map and list parameters as JSON', () async {
    Map<String, dynamic> map = <String, dynamic>{
      'plain': 'text',
      'escape': 'a"b\\c\nd',
      'unicode': 'café \u{1F600}',
      'list': <Object?>[1, 2.5, true, null],
    };
    // longer than the first output buffer
    List<Object?> big = List<Object?>.filled(20000, 'é-text');
    await pool.execute('DROP TABLE IF EXISTS mn_rows');
    await pool.execute('CREATE TABLE mn_rows (j JSON, k JSON, n INT)');
    await pool.execute(
      'INSERT INTO mn_rows VALUES (?, ?, ?)',
      parameters: <Object?>[map, big, 7],
    );
    Map<String, dynamic> row = (await rows('SELECT * FROM mn_rows')).single;
    expect(row, <String, dynamic>{'j': map, 'k': big, 'n': 7});
    await pool.execute('DROP TABLE mn_rows');
  });
}

/// waits until the GC took the target of [ref], for some time at most
Future<void> _collect(WeakReference<Object> ref) async {
  List<Uint8List> fill = <Uint8List>[];
  for (int i = 0; i < 300 && ref.target != null; i++) {
    fill.add(Uint8List(4 << 20));
    if (fill.length > 8) fill.clear();
    await Future<void>.delayed(const Duration(milliseconds: 2));
  }
}

/// sends one message back to the port in it
void _echo(SendPort out) {
  ReceivePort port = ReceivePort();
  out.send(port.sendPort);
  port.listen((dynamic m) {
    List<Object?> message = m as List<Object?>;
    (message[0] as SendPort).send(message[1]);
    port.close();
  });
}
