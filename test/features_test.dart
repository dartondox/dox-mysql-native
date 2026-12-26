import 'dart:io';
import 'dart:typed_data';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:test/test.dart';

/// Things of a real server that the other tests do not use. Same env vars as
/// pool_test.dart.
void main() {
  String host = Platform.environment['DB_HOST'] ?? '127.0.0.1';
  int port = int.parse(Platform.environment['DB_PORT'] ?? '3306');
  String user = Platform.environment['DB_USER'] ?? 'root';
  late MysqlNativePool pool;

  MysqlNativePool open([String options = '']) {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://$user:password@$host:$port/dox-framework'
      '?pool_min=1&pool_max=1$options',
    );
    addTearDown(pool.close);
    return pool;
  }

  setUp(() async {
    pool = open();
    await pool.execute('DROP TABLE IF EXISTS mn_features');
    await pool.execute(
      'CREATE TABLE mn_features (id INT PRIMARY KEY AUTO_INCREMENT, v INT, '
      'b LONGBLOB)',
    );
    // before the close of open(): the last one runs first
    addTearDown(() => pool.execute('DROP TABLE IF EXISTS mn_features'));
  });

  test('client_found_rows counts the rows that did not change', () async {
    const String update = 'UPDATE mn_features SET v = 1 WHERE v = 1';
    await pool.execute('INSERT INTO mn_features (v) VALUES (1), (1)');
    expect((await pool.execute(update)).affectedRows, 0);
    MysqlNativePool found = open('&client_found_rows=true');
    expect((await found.execute(update)).affectedRows, 2);
  });

  test('many statements in one text give the first result', () async {
    MysqlNativeResult r = await pool.query(
      'INSERT INTO mn_features (v) VALUES (5), (6); SELECT v FROM mn_features; '
      'DELETE FROM mn_features WHERE v = 5',
    );
    expect((r.rows.length, r.affectedRows, r.insertId), (0, 2, 1));
    r = await pool.query('SELECT v FROM mn_features; SELECT 1');
    expect(r.rows.single['v'], 6);
    // an error of a later one is the error of the text
    await expectLater(
      pool.query('SELECT 1; SELECT * FROM mn_no_such_table; SELECT 2'),
      throwsA(
        isA<MysqlException>().having(
          (MysqlException e) => e.code,
          'code',
          1146,
        ),
      ),
    );
    expect((await pool.query('SELECT 3 AS n')).rows.single['n'], 3);
  });

  test('a big value goes there and back', () async {
    Uint8List big = Uint8List(5000000);
    for (int i = 0; i < big.length; i++) {
      big[i] = i * 31 >> 3 & 0xFF;
    }
    await pool.execute(
      'INSERT INTO mn_features (b) VALUES (?)',
      parameters: <Object?>[big],
    );
    MysqlNativeResult text = await pool.query('SELECT b FROM mn_features');
    MysqlNativeResult binary = await pool.query(
      'SELECT b FROM mn_features WHERE id = ?',
      parameters: <Object?>[1],
    );
    expect(text.rows.single['b'], big);
    expect(binary.rows.single['b'], big);
  });

  test('LOAD DATA LOCAL reads no file of this machine', () async {
    await expectLater(
      pool.execute(
        "LOAD DATA LOCAL INFILE '/etc/hosts' INTO TABLE mn_features (v)",
      ),
      throwsA(isA<MysqlException>()),
    );
    MysqlNativeResult r = await pool.query(
      'SELECT COUNT(*) AS n FROM mn_features',
    );
    expect(r.rows.single['n'], 0);
  });
}
