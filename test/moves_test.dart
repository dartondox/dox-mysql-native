import 'dart:async';
import 'dart:io';
import 'dart:isolate';
import 'dart:math';

import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:dox_mysql_native/src/engine/driver.dart' show mysql;
import 'package:test/test.dart';

import 'fake_server.dart';

/// Tests of connections and transactions that more than one isolate uses. Same
/// env vars as pool_test.dart.
String host = Platform.environment['DB_HOST'] ?? '127.0.0.1';
int port = int.parse(Platform.environment['DB_PORT'] ?? '3306');
String user = Platform.environment['DB_USER'] ?? 'root';

/// [cache] also makes the settings (and so the pool) unique per test.
MysqlNativePool open({
  required int cache,
  int max = 1,
  CountingProxy? proxy,
  Duration timeout = const Duration(seconds: 300),
}) => MysqlNativePool.open(
  host: proxy == null ? host : '127.0.0.1',
  port: proxy?.port ?? port,
  user: user,
  password: 'password',
  database: 'dox-framework',
  maxConnections: max,
  statementCacheSize: cache,
  requestTimeout: timeout,
);

const String connection = 'SELECT CONNECTION_ID() AS id';

/// how many PREPAREs this connection had
const String prepares = "SHOW SESSION STATUS LIKE 'Com_stmt_prepare'";

/// The values of all rows.
Future<List<Object?>> valuesOf(
  MysqlNativePool pool,
  String sql,
  Object? parameters,
) async => (await pool.query(
  sql,
  parameters: parameters,
)).rows.expand((Map<String, dynamic> row) => row.values).toList();

/// Another isolate that runs queries on the pool with one handle.
final class Other {
  Other._(this._messages, this._to);

  final StreamIterator<Object?> _messages;
  final SendPort _to;

  static Future<Other> start(int handle) async {
    ReceivePort port = ReceivePort();
    StreamIterator<Object?> messages = StreamIterator<Object?>(port);
    await Isolate.spawn(_runner, <Object>[handle, port.sendPort]);
    await messages.moveNext();
    return Other._(messages, messages.current! as SendPort);
  }

  Future<List<Object?>> query(String sql, [List<Object?>? parameters]) async {
    _to.send(<Object?>[sql, parameters]);
    await _messages.moveNext().timeout(const Duration(seconds: 10));
    return _messages.current! as List<Object?>;
  }

  Future<void> stop() {
    _to.send(null);
    return _messages.cancel();
  }
}

Future<void> _runner(List<Object> args) async {
  MysqlNativePool pool = MysqlNativePool.fromHandle(args[0] as int);
  SendPort out = args[1] as SendPort;
  ReceivePort inbox = ReceivePort();
  out.send(inbox.sendPort);
  await for (Object? message in inbox) {
    if (message == null) return inbox.close();
    List<Object?> told = message as List<Object?>;
    out.send(await valuesOf(pool, told[0]! as String, told[1]));
  }
}

/// Starts [main] of a small program in an isolate group of its own.
Future<Isolate> spawnGroup(String main, Object? message) async =>
    Isolate.spawnUri(
      Uri.dataFromString(
        "import 'dart:async'; import 'dart:isolate';"
        "import 'package:dox_mysql_native/dox_mysql_native.dart';"
        'Future<void> main(List<String> a, Object? message) async {'
        'List<Object?> m = message as List<Object?>; $main }',
        mimeType: 'application/dart',
      ),
      const <String>[],
      message,
      packageConfig: await Isolate.packageConfig,
    );

/// 10^6 rows
const String _ten =
    '(SELECT 0 AS d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 '
    'UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL '
    'SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)';
const String million =
    'SELECT a.d AS n FROM $_ten a, $_ten b, $_ten c, $_ten d, $_ten e, $_ten f';

void main() {
  test('statements move with a connection, also after a DDL', () async {
    MysqlNativePool pool = open(cache: 71);
    Future<List<Object?>> here(String sql, [List<Object?>? values]) =>
        valuesOf(pool, sql, values);
    Other other = await Other.start(pool.handle);
    await here('DROP TABLE IF EXISTS mn_move');
    await here('CREATE TABLE mn_move (id int, v int)');
    const String insert = 'INSERT INTO mn_move VALUES (?, ?)';
    const String select = 'SELECT id, v FROM mn_move WHERE id = ?';
    List<Object?> id = await here(connection);
    await here(insert, <Object?>[1, '7']);
    expect(await here(select, <Object?>[1]), <Object?>[1, 7]);
    List<Object?> before = await here(prepares);
    // the same connection, and it prepares none of them again
    expect(await other.query(connection), id);
    await other.query(insert, <Object?>[2, '8']);
    expect(await other.query(select, <Object?>[2]), <Object?>[2, 8]);
    expect(await other.query(prepares), before);
    // other types are another statement, and the first isolate gets it too
    await other.query(insert, <Object?>[3, 9]);
    List<Object?> more = await other.query(prepares);
    expect(more, isNot(before));
    await here(insert, <Object?>[4, 10]);
    expect(await here(select, <Object?>[4]), <Object?>[4, 10]);
    expect(await here(prepares), more);
    // The DDL in this isolate: the old statement would store '7'.
    await here('ALTER TABLE mn_move MODIFY v varchar(10)');
    await other.query(insert, <Object?>[5, '007']);
    expect(await other.query(select, <Object?>[5]), <Object?>[5, '007']);
    expect(await here(select, <Object?>[5]), <Object?>[5, '007']);
    // and one in the other isolate
    await other.query('ALTER TABLE mn_move ADD w int DEFAULT 5');
    expect(
      await here('SELECT * FROM mn_move WHERE id = ?', <Object?>[5]),
      <Object?>[5, '007', 5],
    );
    expect(await here(connection), id);
    await here('DROP TABLE mn_move');
    await other.stop();
    pool.close();
  });

  test('more statements than a connection keeps, from two isolates', () async {
    MysqlNativePool pool = open(cache: 8);
    Other other = await Other.start(pool.handle);
    Future<List<Object?>> run(bool here, String sql, [List<Object?>? values]) =>
        here ? valuesOf(pool, sql, values) : other.query(sql, values);
    List<Object?> id = await run(true, connection);
    for (int i = 0; i < 100; i++) {
      expect(await run(i % 3 == 0, 'SELECT ? + $i AS n', <Object?>[i]), <int>[
        2 * i,
      ]);
      if (i % 7 != 0) continue;
      // one from before that is still there, or not
      int k = max(0, i - 5);
      expect(await run(i.isOdd, 'SELECT ? + $k AS n', <Object?>[1]), <int>[
        1 + k,
      ]);
    }
    // the last ones are there, in both isolates
    List<Object?> before = await run(true, prepares);
    for (int i = 94; i < 100; i++) {
      expect(await run(i % 3 != 0, 'SELECT ? + $i AS n', <Object?>[i]), <int>[
        2 * i,
      ]);
    }
    expect(await run(false, prepares), before);
    List<Object?> closed = await run(
      true,
      "SHOW SESSION STATUS LIKE 'Com_stmt_close'",
    );
    expect(
      int.parse('${before[1]}') - int.parse('${closed[1]}'),
      lessThanOrEqualTo(8),
    );
    expect(await run(true, connection), id);
    await other.stop();
    pool.close();
  });

  test('reset_connection resets before a connection moves', () async {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://${Uri.encodeComponent(user)}:password@$host:$port/dox-framework'
      '?pool_min=0&pool_max=1&stmt_cache_size=72',
    );
    Other other = await Other.start(pool.handle);
    List<Object?> id = await valuesOf(pool, connection, null);
    for (int i = 0; i < 5; i++) {
      await pool.execute('SET @mn_moved = $i');
      expect(await valuesOf(pool, 'SELECT ? AS n', <Object?>[i]), <int>[i]);
      expect(await other.query('SELECT @mn_moved AS x'), <Object?>[null]);
      expect(await other.query('SELECT ? AS n', <Object?>[i]), <int>[i]);
      expect(await other.query(connection), id);
    }
    await other.stop();
    pool.close();
  });

  test('a transaction of this isolate in another isolate group', () async {
    MysqlNativePool pool = open(cache: 73, max: 2);
    await pool.execute('DROP TABLE IF EXISTS mn_group');
    await pool.execute('CREATE TABLE mn_group (id int PRIMARY KEY, t date)');
    int tx = await pool.begin();
    await pool.execute(
      'INSERT INTO mn_group VALUES (?, ?)',
      parameters: <Object?>[1, DateTime.utc(2024, 2, 29)],
      transaction: tx,
    );
    ReceivePort answers = ReceivePort();
    await spawnGroup(
      '''
      MysqlNativePool p = MysqlNativePool.fromHandle(m[1] as int);
      int tx = m[2] as int;
      List<Object?> out = <Object?>[];
      const String insert = 'INSERT INTO mn_group VALUES (?, ?)';
      DateTime day = DateTime.utc(2024, 3, 1);
      out.add((await p.execute(insert, parameters: <Object?>[2, day],
          transaction: tx)).affectedRows);
      for (int i = 0; i < 2; i++) {
        MysqlNativeRows r = await p.queryRows(
            'SELECT id, t FROM mn_group WHERE id >= ? ORDER BY id',
            parameters: <Object?>[1], transaction: tx);
        out.add(r.rows.map((MysqlNativeRow row) =>
            '\${row['id']} \${row['t'] is DateTime} \${row['t']}').join(', '));
      }
      // no rows, and a big one
      out.add((await p.query('SELECT 1 AS a, 2 AS b FROM mn_group WHERE false',
          transaction: tx)).columns.join(','));
      out.add((await p.query("SELECT REPEAT('x', 300000) AS x",
          transaction: tx)).rows.single['x'].length);
      try {
        await p.query(insert, parameters: <Object?>[2, day], transaction: tx);
      } on MysqlException catch (e) {
        out.add('\${e.code} \${e.sqlState}');
      }
      // a stream, one that the listener leaves, and a token
      List<int> sizes = <int>[];
      await for (MysqlNativeResult r in p.stream('$_ten',
          transaction: tx, chunkSize: 4)) {
        sizes.add(r.rows.length);
      }
      out.add(sizes.join(','));
      out.add((await p.stream('$million', transaction: tx, chunkSize: 10)
          .first).rows.length);
      MysqlCancelToken token = MysqlCancelToken();
      Timer(const Duration(milliseconds: 200), token.cancel);
      try {
        await p.query('SELECT SLEEP(20)', transaction: tx, cancelToken: token);
      } on MysqlQueryCancelledException catch (e) {
        out.add('cancelled');
      }
      out.add((await p.query('SELECT COUNT(*) AS n FROM mn_group',
          transaction: tx)).rows.single['n']);
      await p.rollback(tx);
      try {
        await p.query('SELECT 1', transaction: tx);
      } on MysqlException catch (e) {
        out.add(e.message);
      }
      (m[0] as SendPort).send(out);''',
      <Object>[answers.sendPort, pool.handle, tx],
    );
    const String rows =
        '1 true 2024-02-29 00:00:00.000Z, 2 true 2024-03-01 00:00:00.000Z';
    expect(await answers.first.timeout(const Duration(seconds: 15)), <Object?>[
      ...<Object?>[1, rows, rows, 'a,b', 300000, '1062 23000'],
      ...<Object?>['4,4,2', 10, 'cancelled', 2, 'the transaction is closed'],
    ]);
    await expectLater(pool.commit(tx), throwsA(isA<MysqlException>()));
    expect(
      await valuesOf(pool, 'SELECT COUNT(*) AS n FROM mn_group', null),
      <int>[0],
    );
    await pool.execute('DROP TABLE mn_group');
    pool.close();
  });

  test('an isolate ends in a stream of a transaction of this one', () async {
    MysqlNativePool pool = open(cache: 74);
    int tx = await pool.begin();
    ReceivePort first = ReceivePort();
    Isolate child = await Isolate.spawn(_streamer, <Object>[
      pool.handle,
      tx,
      first.sendPort,
    ]);
    expect(await first.first, 100);
    child.kill(priority: Isolate.immediate);
    MysqlNativeResult r = await pool
        .query('SELECT 4 AS n', transaction: tx)
        .timeout(const Duration(seconds: 5));
    expect(r.rows.single['n'], 4);
    await pool.commit(tx);
    pool.close();
  });

  test('a transaction whose isolate is dead fails at once', () async {
    MysqlNativePool pool = open(cache: 75);
    ReceivePort fromOwner = ReceivePort();
    Isolate owner = await Isolate.spawn(_owner, <Object>[
      pool.handle,
      fromOwner.sendPort,
    ]);
    int tx = await fromOwner.first as int;
    expect((await pool.query('SELECT 1 AS n', transaction: tx)).rows, <Object>[
      <String, dynamic>{'n': 1},
    ]);
    Future<void> running = expectLater(
      pool.query('SELECT SLEEP(20)', transaction: tx),
      throwsA(isA<MysqlException>()),
    );
    await Future<void>.delayed(const Duration(milliseconds: 100));
    owner.kill(priority: Isolate.immediate);
    await running.timeout(const Duration(seconds: 3));
    // its connection is free for others, also with a query on it
    int next = await pool.begin().timeout(const Duration(seconds: 3));
    await pool.rollback(next);
    pool.close();
  });

  test('the queries of a killed isolate stop on the server', () async {
    CountingProxy proxy = await CountingProxy.start(host, port);
    MysqlNativePool pool = open(cache: 76, max: 3, proxy: proxy);
    ReceivePort sleeping = ReceivePort();
    Isolate child = await Isolate.spawn(_sleeper, <Object>[
      pool.handle,
      sleeping.sendPort,
    ]);
    await sleeping.first;
    await Future<void>.delayed(const Duration(milliseconds: 500));
    expect(proxy.open, 3);
    child.kill(priority: Isolate.immediate);
    // they would run for 30 s, and each connection has one more
    MysqlNativeResult next = await pool
        .query('SELECT 1 AS n')
        .timeout(const Duration(seconds: 3));
    expect(next.rows.single['n'], 1);
    // MariaDB can need 2 s for a KILL of a SLEEP
    Stopwatch time = Stopwatch()..start();
    List<Object?> left;
    do {
      left = await valuesOf(
        pool,
        'SELECT ID FROM information_schema.PROCESSLIST WHERE INFO LIKE ?',
        <Object?>['/* mn_killed */%'],
      );
    } while (left.isNotEmpty && time.elapsed.inSeconds < 10);
    expect(left, isEmpty);
    expect((proxy.most, proxy.kills), (3, 3));
    pool.close();
    await proxy.stop();
  });

  test('a query over its time gives its place back at once', () async {
    CountingProxy proxy = await CountingProxy.start(host, port);
    MysqlNativePool pool = open(
      cache: 77,
      proxy: proxy,
      // the next query also waits for the KILL, on a new connection: slow on
      // a busy machine
      timeout: const Duration(seconds: 2),
    );
    for (int i = 0; i < 3; i++) {
      await expectLater(
        pool.query('SELECT SLEEP(30)'),
        throwsA(isA<MysqlException>()),
      );
      // in time, so the server stopped the other one
      expect(await valuesOf(pool, 'SELECT $i AS n', null), <int>[i]);
    }
    expect((proxy.most, proxy.kills), (1, 3));
    pool.close();
    await proxy.stop();
  });

  test('queries send no message to the keeper after the warm-up', () async {
    Future<void> run(MysqlNativePool pool, int queries, int width) async {
      for (int i = 0; i < queries; i += width) {
        await Future.wait(<Future<MysqlNativeResult>>[
          for (int k = 0; k < width; k++) pool.query('SELECT 1'),
        ]);
      }
    }

    // more queries at once than connections, and an idle connection always
    for (int width in <int>[50, 1]) {
      MysqlNativePool pool = open(cache: 80 + width, max: 4);
      await run(pool, 200, width);
      int before = mysql.sent;
      await run(pool, 2000, width);
      expect(mysql.sent, before);
      pool.close();
    }
  });

  test('500 kills at any time: no leak, no wrong answer', () async {
    CountingProxy proxy = await CountingProxy.start(host, port);
    MysqlNativePool pool = open(cache: 78, max: 3, proxy: proxy);
    await pool.query('SELECT 1');
    Random random = Random(7);
    ReceivePort wrong = ReceivePort();
    List<Object?> bad = <Object?>[];
    wrong.listen(bad.add);
    bool running = true;
    int own = 0;

    // Not by the clock: a slow machine needs more kills until enough of them
    // hit a connection, and until this isolate had its turns.
    bool enough() => own > 10 && proxy.all > 50 && proxy.kills > 10;

    Future<void> lane(int kills) async {
      for (int i = 0; running && (i < kills || !enough()); i++) {
        Isolate child = await Isolate.spawn(_checker, <Object>[
          pool.handle,
          wrong.sendPort,
          random.nextInt(1 << 30),
        ]);
        await Future<void>.delayed(
          Duration(microseconds: random.nextInt(60000)),
        );
        child.kill(priority: Isolate.immediate);
      }
    }

    // this isolate wants connections too
    Future<void> mine() async {
      while (running) {
        int n = own++;
        List<Object?> got = await valuesOf(pool, 'SELECT ? AS n', <Object?>[n]);
        if (got.single != n) bad.add('here: $n got $got');
        await Future<void>.delayed(const Duration(milliseconds: 1));
      }
    }

    Future<void> asking = mine();
    await Future.wait(<Future<void>>[for (int i = 0; i < 4; i++) lane(125)])
        .timeout(
          const Duration(seconds: 80),
          onTimeout: () {
            running = false;
            fail(
              'only $own queries here, ${proxy.all} connections '
              'and ${proxy.kills} kills',
            );
          },
        );
    running = false;
    await asking.timeout(const Duration(seconds: 10));
    // all places are there
    List<int> txs = await Future.wait(<Future<int>>[
      for (int i = 0; i < 3; i++) pool.begin(),
    ]).timeout(const Duration(seconds: 5));
    for (int tx in txs) {
      await pool.query('SELECT 1', transaction: tx);
      await pool.rollback(tx);
    }
    wrong.close();
    expect(bad, isEmpty);
    expect(own, greaterThan(10));
    expect(proxy.most, 3);
    // Many kills ended a connection. The others hit an isolate that still
    // waited for one.
    expect(proxy.all, greaterThan(50));
    expect(proxy.kills, greaterThan(10));
    pool.close();
    for (int i = 0; i < 100 && proxy.open > 0; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 50));
    }
    expect(proxy.open, 0);
    await proxy.stop();
  }, timeout: const Timeout(Duration(seconds: 120)));
}

Future<void> _streamer(List<Object> args) async {
  MysqlNativePool pool = MysqlNativePool.fromHandle(args[0] as int);
  Stream<MysqlNativeResult> rows = pool.stream(
    million,
    transaction: args[1] as int,
    chunkSize: 100,
  );
  await for (MysqlNativeResult chunk in rows) {
    (args[2] as SendPort).send(chunk.rows.length);
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
}

Future<void> _owner(List<Object> args) async {
  (args[1] as SendPort).send(
    await MysqlNativePool.fromHandle(args[0] as int).begin(),
  );
  await ReceivePort().first; // never comes
}

void _sleeper(List<Object> args) {
  MysqlNativePool pool = MysqlNativePool.fromHandle(args[0] as int);
  for (int i = 0; i < 6; i++) {
    pool.query('/* mn_killed */ SELECT SLEEP(30)').ignore();
  }
  (args[1] as SendPort).send(0);
}

/// Selects its own numbers until somebody kills it: plain queries at once,
/// transactions, and pauses in which others take its connections.
Future<void> _checker(List<Object> args) async {
  MysqlNativePool pool = MysqlNativePool.fromHandle(args[0] as int);
  SendPort wrong = args[1] as SendPort;
  Random random = Random(args[2] as int);

  Future<void> check(int tx) async {
    int n = random.nextInt(1 << 30);
    // the few long ones still run at the end, so the keeper stops them
    String sleep = switch (random.nextInt(20)) {
      0 => '0.5',
      < 10 => '0.0005',
      _ => '0',
    };
    try {
      MysqlNativeResult r = await pool.query(
        'SELECT ? AS n, SLEEP($sleep)',
        parameters: <Object?>[n],
        transaction: tx,
      );
      if (r.rows.single['n'] != n) wrong.send('$n got ${r.rows}');
    } on Object catch (e) {
      wrong.send('$n: $e');
    }
  }

  while (true) {
    await Future.wait(<Future<void>>[
      for (int i = random.nextInt(6); i >= 0; i--) check(0),
    ]);
    if (random.nextInt(3) == 0) {
      int tx = await pool.begin();
      await check(tx);
      await pool.rollback(tx);
    }
    await Future<void>.delayed(Duration(microseconds: random.nextInt(2000)));
  }
}
