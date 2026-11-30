import 'dart:io';

import 'package:dox_mysql_native/dox_mysql_native.dart';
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
