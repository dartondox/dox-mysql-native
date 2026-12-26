import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:dox_mysql_native/src/pool.dart' show debugColumnsCached;
import 'package:test/test.dart';

/// DB_PORT and DB_USER like the dox_orm tests. MySQL 8.4 or MariaDB 11.
MysqlNativePool open({String? password}) {
  return MysqlNativePool.open(
    host: Platform.environment['DB_HOST'] ?? '127.0.0.1',
    port: int.parse(Platform.environment['DB_PORT'] ?? '3306'),
    user: Platform.environment['DB_USER'] ?? 'root',
    password: password ?? 'password',
    database: 'dox-framework',
  );
}

void main() {
  late MysqlNativePool pool;

  setUpAll(() async {
    pool = open();
    await pool.execute('DROP TABLE IF EXISTS mn_types');
    await pool.execute('''
      CREATE TABLE mn_types (
        id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
        i INT, big BIGINT, small SMALLINT, tiny TINYINT,
        flag TINYINT(1), price DECIMAL(10,2), f FLOAT, d DOUBLE,
        name VARCHAR(50), body TEXT, info JSON, data BLOB,
        day DATE, at DATETIME(6), ts TIMESTAMP NULL, t TIME, y YEAR
      )''');
  });

  tearDownAll(() async {
    await pool.execute('DROP TABLE IF EXISTS mn_types');
    pool.close();
  });

  setUp(() => pool.execute('DELETE FROM mn_types'));

  Future<Map<String, dynamic>> insertAndRead(bool prepared) async {
    MysqlNativeResult insert = await pool.query(
      'INSERT INTO mn_types (i, big, small, tiny, flag, price, f, d, name, '
      'body, info, data, day, at, ts, t, y) '
      'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      parameters: <Object?>[
        -7,
        9007199254740993,
        300,
        -5,
        true,
        '12.34',
        1.5,
        2.25,
        'héllo',
        'long text',
        '{"a":[1,2]}',
        Uint8List.fromList(<int>[0, 1, 255]),
        '2024-02-29',
        DateTime.utc(2024, 2, 29, 13, 14, 15, 123, 456),
        '2024-03-01 01:02:03',
        '12:34:56',
        2024,
      ],
    );
    expect(insert.columns, isEmpty);
    expect(insert.affectedRows, 1);
    expect(insert.insertId, greaterThan(0));
    String sql = 'SELECT * FROM mn_types WHERE id = ${insert.insertId}';
    MysqlNativeResult r = prepared
        ? await pool.query(
            'SELECT * FROM mn_types WHERE id = @id',
            parameters: <String, dynamic>{'id': insert.insertId},
          )
        : await pool.query(sql);
    expect(r.rows, hasLength(1));
    return r.rows.first;
  }

  for (bool prepared in <bool>[true, false]) {
    test('types (${prepared ? 'binary' : 'text'} protocol)', () async {
      Map<String, dynamic> row = await insertAndRead(prepared);
      expect(row['i'], -7);
      expect(row['big'], 9007199254740993);
      expect(row['small'], 300);
      expect(row['tiny'], -5);
      expect(row['flag'], true);
      expect(row['price'], 12.34);
      expect(row['f'], 1.5);
      expect(row['d'], 2.25);
      expect(row['name'], 'héllo');
      expect(row['body'], 'long text');
      expect(row['data'], Uint8List.fromList(<int>[0, 1, 255]));
      expect(row['day'], DateTime.utc(2024, 2, 29));
      expect(row['at'], DateTime.utc(2024, 2, 29, 13, 14, 15, 123, 456));
      expect(row['ts'], DateTime.utc(2024, 3, 1, 1, 2, 3));
      expect(row['t'], '12:34:56');
      expect(row['y'], 2024);
      // mysql: a JSON column. mariadb: LONGTEXT, decoded too.
      expect(row['info'], <String, dynamic>{
        'a': <int>[1, 2],
      });
    });
  }

  test('a big result (sent without a copy)', () async {
    // over 64 KiB: more than one read of the socket.
    // 1000 rows: MariaDB stops a recursive CTE after 1000 steps by default.
    MysqlNativeResult r = await pool.query(
      "SELECT n, REPEAT('x', 100) AS t FROM (WITH RECURSIVE s(n) AS "
      '(SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000) '
      'SELECT n FROM s) q',
    );
    expect(r.rows, hasLength(1000));
    expect(r.rows.last, <String, dynamic>{'n': 1000, 't': 'x' * 100});
  });

  test('the same sql gets the new columns after ALTER TABLE', () async {
    await pool.execute('DROP TABLE IF EXISTS mn_alter');
    await pool.execute('CREATE TABLE mn_alter (a INT)');
    await pool.execute('INSERT INTO mn_alter VALUES (1)');
    String sql = 'SELECT * FROM mn_alter';
    expect((await pool.query(sql)).rows.single, <String, dynamic>{'a': 1});
    await pool.execute(
      "ALTER TABLE mn_alter ADD COLUMN b VARCHAR(5) DEFAULT 'x'",
    );
    expect((await pool.query(sql)).rows.single, <String, dynamic>{
      'a': 1,
      'b': 'x',
    });
    await pool.execute('DROP TABLE mn_alter');
  });

  // MySQL 8.4 keeps the param types of the first EXECUTE of a statement.
  // Without the fix, 'zzz' was compared as a number (0) and found the row.
  test('a cached statement run with an int, then with a string', () async {
    await pool.execute(
      'INSERT INTO mn_types (name) VALUES (?)',
      parameters: <Object?>['taken@dox.dev'],
    );
    String sql = 'SELECT name FROM mn_types WHERE name IN (?)';
    expect((await pool.query(sql, parameters: <Object?>[1])).rows, isEmpty);
    expect((await pool.query(sql, parameters: <Object?>['zzz'])).rows, isEmpty);
    expect((await pool.query(sql, parameters: <Object?>[1])).rows, isEmpty);
    expect(
      (await pool.query(sql, parameters: <Object?>['taken@dox.dev'])).rows,
      hasLength(1),
    );
  });

  test('null values', () async {
    await pool.execute(
      'INSERT INTO mn_types (i) VALUES (?)',
      parameters: <Object?>[null],
    );
    MysqlNativeResult r = await pool.query('SELECT i, name, at FROM mn_types');
    expect(r.rows.single, <String, dynamic>{
      'i': null,
      'name': null,
      'at': null,
    });
  });

  test('many queries at once', () async {
    List<MysqlNativeResult> all = await Future.wait(<Future<MysqlNativeResult>>[
      for (int i = 0; i < 200; i++)
        pool.query('SELECT ? AS n', parameters: <Object?>[i]),
    ]);
    for (int i = 0; i < 200; i++) {
      expect(all[i].rows.single['n'], i);
    }
  });

  test('transaction commit and rollback', () async {
    int tx = await pool.begin();
    await pool.execute('INSERT INTO mn_types (i) VALUES (1)', transaction: tx);
    await pool.commit(tx);

    tx = await pool.begin();
    await pool.execute('INSERT INTO mn_types (i) VALUES (2)', transaction: tx);
    MysqlNativeResult inside = await pool.query(
      'SELECT COUNT(*) AS c FROM mn_types',
      transaction: tx,
    );
    expect(inside.rows.single['c'], 2);
    // other connections do not see it yet
    MysqlNativeResult outside = await pool.query(
      'SELECT COUNT(*) AS c FROM mn_types',
    );
    expect(outside.rows.single['c'], 1);
    await pool.rollback(tx);
    await expectLater(pool.commit(tx), throwsA(isA<MysqlException>()));

    MysqlNativeResult r = await pool.query('SELECT i FROM mn_types');
    expect(r.rows, <Map<String, dynamic>>[
      <String, dynamic>{'i': 1},
    ]);
  });

  // a finished transaction gives its connection back at once. Before, it
  // held it for 300 s, so the 11th transaction waited forever.
  test('more transactions in a row than the pool has connections', () async {
    MysqlNativePool small = MysqlNativePool.open(
      host: Platform.environment['DB_HOST'] ?? '127.0.0.1',
      port: int.parse(Platform.environment['DB_PORT'] ?? '3306'),
      user: Platform.environment['DB_USER'] ?? 'root',
      password: 'password',
      database: 'dox-framework',
      maxConnections: 2,
    );
    for (int i = 0; i < 6; i++) {
      int tx = await small.begin();
      await small.execute('SELECT 1', transaction: tx);
      if (i.isEven) {
        await small.commit(tx);
      } else {
        await small.rollback(tx);
      }
    }
    small.close();
  }, timeout: const Timeout(Duration(seconds: 20)));

  test('server error has code and sqlState', () async {
    await expectLater(
      pool.query('SELECT * FROM no_such_table'),
      throwsA(
        isA<MysqlException>()
            .having((MysqlException e) => e.code, 'code', 1146)
            .having((MysqlException e) => e.sqlState, 'sqlState', '42S02')
            .having(
              (MysqlException e) => e.message,
              'message',
              contains('no_such_table'),
            ),
      ),
    );
    // the pool still works after an error
    MysqlNativeResult r = await pool.query('SELECT 1 AS one');
    expect(r.rows.single['one'], 1);
  });

  test('duplicate key gives code 1062 and a sqlState', () async {
    await pool.execute('DROP TABLE IF EXISTS mn_dup');
    await pool.execute('CREATE TABLE mn_dup (id INT PRIMARY KEY)');
    await pool.execute('INSERT INTO mn_dup (id) VALUES (1)');
    await expectLater(
      pool.execute('INSERT INTO mn_dup (id) VALUES (1)'),
      throwsA(
        isA<MysqlException>()
            .having((MysqlException e) => e.code, 'code', 1062)
            .having((MysqlException e) => e.sqlState, 'sqlState', '23000'),
      ),
    );
    await pool.execute('DROP TABLE mn_dup');
  });

  test('wrong password is a server error', () async {
    MysqlNativePool bad = open(password: 'wrong');
    await expectLater(
      bad.query('SELECT 1'),
      throwsA(
        isA<MysqlException>().having(
          (MysqlException e) => e.code,
          'code',
          1045,
        ),
      ),
    );
    bad.close();
  });

  test('connection error has no code and no sqlState', () async {
    MysqlNativePool bad = MysqlNativePool.open(
      port: 1,
      user: 'root',
      database: 'x',
    );
    await expectLater(
      bad.query('SELECT 1'),
      throwsA(
        isA<MysqlException>()
            .having((MysqlException e) => e.code, 'code', isNull)
            .having((MysqlException e) => e.sqlState, 'sqlState', isNull),
      ),
    );
    bad.close();
  });

  test('a pool that can not open says why', () {
    expect(
      () => MysqlNativePool.fromUrl('mysql://u@h/d?nope=1'),
      throwsA(
        isA<ArgumentError>().having(
          (ArgumentError e) => '${e.message}',
          'message',
          contains('unknown option'),
        ),
      ),
    );
  });

  test('a missing sslRootCert file says why', () {
    expect(
      () => MysqlNativePool.open(
        user: 'u',
        database: 'd',
        secure: true,
        sslRootCert: '/no/such/ca.pem',
      ),
      throwsA(
        isA<ArgumentError>().having(
          (ArgumentError e) => '${e.message}',
          'message',
          contains('can not read ssl_ca /no/such/ca.pem'),
        ),
      ),
    );
  });

  test('sslRootCert without secure warns once on stderr', () {
    _Capture err = _Capture();
    IOOverrides.runZoned(() {
      for (int i = 0; i < 2; i++) {
        MysqlNativePool.open(
          host: Platform.environment['DB_HOST'] ?? '127.0.0.1',
          port: int.parse(Platform.environment['DB_PORT'] ?? '3306'),
          user: Platform.environment['DB_USER'] ?? 'root',
          password: 'password',
          database: 'dox-framework',
          sslRootCert: '/no/such/ca.pem',
        ).close();
      }
    }, stderr: () => err);
    expect(
      err.text.toString(),
      '[mysql] warning: sslRootCert (ssl_ca) is ignored '
      'because TLS is off (secure / require_ssl is not on).\n',
    );
  });

  test('bad params', () {
    expect(() => pool.query('SELECT 1', parameters: 1), throwsArgumentError);
  });

  test('one pool used by many isolates', () async {
    int handle = pool.handle;
    List<int> sums = await Future.wait(<Future<int>>[
      // the same settings give the same pool
      for (int i = 0; i < 4; i++) Isolate.run(() => _isolateWork(0)),
      // or pass the handle
      for (int i = 0; i < 4; i++) Isolate.run(() => _isolateWork(handle)),
    ]);
    expect(sums, everyElement(_isolateSum));
  });

  group('column cache', () {
    test('a short sql is cached, a long sql is not', () async {
      String short = 'SELECT 1 AS one /* cache short */';
      String long = 'SELECT 2 AS two /* ${'x' * 5000} */';
      expect((await pool.query(short)).rows.single['one'], 1);
      expect((await pool.query(long)).rows.single['two'], 2);
      expect(debugColumnsCached(short), isTrue);
      expect(debugColumnsCached(long), isFalse);
      // the long one still works a second time
      expect((await pool.query(long)).rows.single['two'], 2);
    });
  });
}

const int _isolateSum = 50 * 49 ~/ 2;

Future<int> _isolateWork(int handle) async {
  MysqlNativePool pool = handle == 0
      ? open()
      : MysqlNativePool.fromHandle(handle);
  List<MysqlNativeResult> all = await Future.wait(<Future<MysqlNativeResult>>[
    for (int i = 0; i < 50; i++)
      pool.query('SELECT ? AS n', parameters: <Object?>[i]),
  ]);
  int sum = 0;
  for (MysqlNativeResult r in all) {
    sum += r.rows.single['n'] as int;
  }
  return sum;
}

/// Catches what is written to stderr.
class _Capture implements Stdout {
  final StringBuffer text = StringBuffer();

  @override
  Future<void> get done => Future<void>.value();

  @override
  void writeln([Object? object = '']) => text.writeln(object);

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}
