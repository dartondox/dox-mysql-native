import 'dart:io';
import 'dart:isolate';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:test/test.dart';

/// JSON columns, and TEXT columns with a text that looks like JSON: the same
/// on MySQL and on MariaDB 10.5.2 or newer (an older one sends no marks).
/// Same env vars as pool_test.dart.
void main() {
  String host = Platform.environment['DB_HOST'] ?? '127.0.0.1';
  int port = int.parse(Platform.environment['DB_PORT'] ?? '3306');
  String user = Platform.environment['DB_USER'] ?? 'root';
  late MysqlNativePool pool;

  MysqlNativePool open([String options = '']) {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://$user:password@$host:$port/dox-framework?pool_min=1&pool_max=2$options',
    );
    addTearDown(pool.close);
    return pool;
  }

  const List<String> texts = <String>['[]', '{"a":1}', ' [1]', 'x', '7'];
  const Map<String, Object?> doc = <String, Object?>{
    'a': <Object?>[1, 'é'],
  };

  setUpAll(() async {
    pool = MysqlNativePool.fromUrl(
      'mysql://$user:password@$host:$port/dox-framework?pool_min=1&pool_max=1',
    );
    await pool.execute('DROP VIEW IF EXISTS mn_json_view');
    await pool.execute('DROP PROCEDURE IF EXISTS mn_json_rows');
    await pool.execute('DROP TABLE IF EXISTS mn_json');
    await pool.execute(
      'CREATE TABLE mn_json (id INT PRIMARY KEY AUTO_INCREMENT, '
      'j JSON, t TEXT, l LONGTEXT)',
    );
    for (String text in texts) {
      await pool.execute(
        'INSERT INTO mn_json (j, t, l) VALUES (?, ?, ?)',
        parameters: <Object?>[doc, text, text],
      );
    }
    await pool.execute('CREATE VIEW mn_json_view AS SELECT * FROM mn_json');
    await pool.execute(
      'CREATE PROCEDURE mn_json_rows() SELECT j, t FROM mn_json ORDER BY id',
    );
  });

  tearDownAll(() async {
    await pool.execute('DROP VIEW IF EXISTS mn_json_view');
    await pool.execute('DROP PROCEDURE IF EXISTS mn_json_rows');
    await pool.execute('DROP TABLE IF EXISTS mn_json');
    pool.close();
  });

  void check(List<Map<String, dynamic>> rows) {
    expect(rows.map((Map<String, dynamic> r) => r['j']), <Object?>[
      for (String _ in texts) doc,
    ]);
    expect(rows.map((Map<String, dynamic> r) => r['t']), texts);
    expect(rows.map((Map<String, dynamic> r) => r['l']), texts);
  }

  const String all = 'SELECT * FROM mn_json ORDER BY id';
  const String some = 'SELECT * FROM mn_json WHERE id > ? ORDER BY id';

  for (String options in <String>[
    '',
    '&require_ssl=true&verify_ca=false',
    '&reset_connection=false',
  ]) {
    test('TEXT is a String and JSON is decoded $options', () async {
      MysqlNativePool pool = open(options);
      // the second time with the known columns and the cached statement
      for (int i = 0; i < 2; i++) {
        check((await pool.query(all)).rows);
        check((await pool.query(some, parameters: <Object?>[0])).rows);
        check((await pool.queryRows(all)).rows);
        check((await pool.queryRows(some, parameters: <Object?>[0])).rows);
        for (Object? values in <Object?>[
          null,
          <Object?>[0],
        ]) {
          check(<Map<String, dynamic>>[
            await for (MysqlNativeResult r in pool.stream(
              values == null ? all : some,
              parameters: values,
              chunkSize: 2,
            ))
              ...r.rows,
          ]);
        }
      }
    });
  }

  test('in a transaction of another isolate', () async {
    MysqlNativePool pool = open();
    int handle = pool.handle;
    int tx = await pool.begin();
    // also after a failure: else the DROP TABLE waits for it
    addTearDown(() => pool.rollback(tx));
    check(await Isolate.run(() => _rowsOf(handle, all, tx)));
  });

  // What MariaDB 10.5, 11.4 and 11.8 mark as JSON, and MySQL gives as JSON.
  // {}: the value of j. []: a text.
  const Map<String, bool> isDecoded = <String, bool>{
    'SELECT j AS x FROM mn_json': true,
    'SELECT j AS x FROM mn_json_view': true,
    'SELECT x FROM (SELECT j AS x FROM mn_json) q': true,
    'SELECT (SELECT j FROM mn_json WHERE id = 1) AS x': true,
    'SELECT j AS x FROM mn_json UNION ALL SELECT j FROM mn_json': true,
    'SELECT MAX(j) AS x FROM mn_json': true,
    "SELECT JSON_EXTRACT(j, '\$') AS x FROM mn_json": true,
    "SELECT JSON_EXTRACT(JSON_ARRAYAGG(j), '\$[0]') AS x FROM mn_json": true,
    'SELECT j AS x FROM mn_json UNION ALL SELECT l FROM mn_json': false,
    'SELECT CAST(j AS CHAR) AS x FROM mn_json': false,
    'SELECT CONCAT(j) AS x FROM mn_json': false,
    "SELECT JSON_UNQUOTE(JSON_EXTRACT(j, '\$')) AS x FROM mn_json": false,
    'SELECT t AS x FROM mn_json_view': false,
    'SELECT GROUP_CONCAT(t) AS x FROM mn_json WHERE id = 1': false,
  };
  isDecoded.forEach((String sql, bool decoded) {
    test(sql, () async {
      Object? x = (await pool.query(sql)).rows.first['x'];
      expect(x, decoded ? doc : isA<String>());
    });
  });

  test('the rows of a procedure', () async {
    MysqlNativeResult r = await pool.query('CALL mn_json_rows()');
    expect(r.rows.first, <String, Object?>{'j': doc, 't': '[]'});
  });
}

Future<List<Map<String, dynamic>>> _rowsOf(int handle, String sql, int tx) =>
    MysqlNativePool.fromHandle(handle)
        .query(sql, transaction: tx)
        .then((MysqlNativeResult r) => r.rows);
