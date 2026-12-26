@TestOn('linux || mac-os')
library;

import 'dart:async';
import 'dart:io';
import 'dart:isolate';
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_mysql_native/dox_mysql_native.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/request.dart';
import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:test/test.dart';

import 'fake_server.dart';

const Duration _soon = Duration(seconds: 10);

Matcher _fails(String text, {int? code}) => throwsA(
  isA<MysqlException>()
      .having((MysqlException e) => e.message, 'message', contains(text))
      .having((MysqlException e) => e.code, 'code', code),
);

/// The certificates: a CA, one of it for `localhost`, and another CA.
final class _Certificates {
  _Certificates() {
    _authority('ca');
    _authority('other');
    _openssl(<String>[
      ...<String>['req', '-newkey', 'rsa:2048', '-nodes', '-subj'],
      ...<String>['/CN=localhost', '-keyout', 'server.key'],
      ...<String>['-out', 'server.csr'],
    ]);
    File(file('ext')).writeAsStringSync('subjectAltName=DNS:localhost\n');
    _openssl(<String>[
      ...<String>['x509', '-req', '-in', 'server.csr', '-CA', 'ca.crt'],
      ...<String>['-CAkey', 'ca.key', '-CAcreateserial', '-days', '2'],
      ...<String>['-out', 'server.crt', '-extfile', 'ext'],
    ]);
  }

  final Directory _dir = Directory.systemTemp.createTempSync('dox_mysql_tls');

  String file(String name) => '${_dir.path}/$name';

  SecurityContext get server => SecurityContext()
    ..useCertificateChain(file('server.crt'))
    ..usePrivateKey(file('server.key'));

  void _authority(String name) => _openssl(<String>[
    ...<String>['req', '-x509', '-newkey', 'rsa:2048', '-nodes'],
    ...<String>['-subj', '/CN=$name', '-days', '2'],
    ...<String>['-keyout', '$name.key', '-out', '$name.crt'],
    ...<String>['-addext', 'basicConstraints=critical,CA:TRUE'],
  ]);

  void _openssl(List<String> arguments) {
    ProcessResult r = Process.runSync(
      'openssl',
      arguments,
      workingDirectory: _dir.path,
    );
    if (r.exitCode != 0) throw StateError('openssl: ${r.stderr}');
  }

  void delete() => _dir.deleteSync(recursive: true);
}

void main() {
  late FakeServer server;

  setUp(() async => server = await FakeServer.start());
  tearDown(() => server.close());

  MysqlNativePool open([String options = '', String host = '127.0.0.1']) {
    MysqlNativePool pool = MysqlNativePool.fromUrl(
      'mysql://u:pw@$host:${server.port}/db'
      '?reset_connection=false&pool_min=0&$options',
    );
    addTearDown(pool.close);
    return pool;
  }

  /// each query gives its own text
  List<List<int>>? echo(int command, Uint8List payload) =>
      oneText(payload.sublist(1));

  /// A server for prepared statements: each EXECUTE gives the id.
  List<List<int>>? statements(int command, Uint8List payload) {
    if (command == Com.prepare) {
      int count = '?'.allMatches(String.fromCharCodes(payload)).length;
      return <List<int>>[
        <int>[0, server.commands.length, 0, 0, 0, 1, 0, count, 0, 0, 0, 0],
        for (int i = 0; i <= count; i++) column('c', 253),
      ];
    }
    if (command != Com.execute) return echo(command, payload);
    return <List<int>>[
      <int>[1],
      column('id', 253),
      <int>[0, 0, ...lenenc('${payload[1]}'.codeUnits)],
      endOfRows,
    ];
  }

  group('login', () {
    test('an auth switch to another plugin', () async {
      server
        ..plugin = 'caching_sha2_password'
        ..onLogin = (FakeClient client, Uint8List login) async {
          client.send(<int>[
            0xFE,
            ...'mysql_native_password'.codeUnits,
            0,
            ...'12345678901234567890'.codeUnits,
            0,
          ]);
          if ((await client.next()).length != 20) return false;
          client.send(ok);
          return true;
        };
      await open().query('SELECT 1').timeout(_soon);
    });

    test('mysql_clear_password only with enable_cleartext_plugin', () async {
      List<String> passwords = <String>[];
      server.onLogin = (FakeClient client, Uint8List login) async {
        client.send(<int>[0xFE, ...'mysql_clear_password'.codeUnits, 0]);
        passwords.add(String.fromCharCodes(await client.next()));
        client.send(ok);
        return true;
      };
      await expectLater(
        open().query('SELECT 1').timeout(_soon),
        _fails('the auth plugin mysql_clear_password is not supported'),
      );
      expect(passwords, isEmpty);
      await open('enable_cleartext_plugin=true')
          .query('SELECT 1')
          .timeout(_soon);
      expect(passwords, <String>['pw\u0000']);
    });

    test('the password in clear only on a Unix socket or TLS', () async {
      List<String> answers = <String>[];
      Future<bool> full(FakeClient client, Uint8List login) async {
        client.send(<int>[1, 4]);
        answers.add(String.fromCharCodes(await client.next()));
        client.send(ok);
        return true;
      }

      Directory dir = Directory.systemTemp.createTempSync('dox_mysql');
      addTearDown(() => dir.deleteSync(recursive: true));
      String path = '${dir.path}/s';
      FakeServer unix = await FakeServer.start(
        InternetAddress(path, type: InternetAddressType.unix),
      );
      addTearDown(unix.close);
      for (FakeServer s in <FakeServer>[server, unix]) {
        s
          ..plugin = 'caching_sha2_password'
          ..onLogin = full;
      }
      await open().query('SELECT 1').timeout(_soon);
      expect(answers, <String>['\u0002'], reason: 'it asks for the RSA key');
      await open('socket=$path').query('SELECT 1').timeout(_soon);
      expect(answers.last, 'pw\u0000');
    });

    test('too many connections', () async {
      server.onLogin = (FakeClient client, Uint8List login) async {
        client.send(error(1040, 'Too many connections'));
        return false;
      };
      await expectLater(
        open().query('SELECT 1').timeout(_soon),
        _fails('Too many connections', code: 1040),
      );
    });

    test('a server that hangs up', () async {
      server.onLogin = (FakeClient client, Uint8List login) async {
        client.close();
        return false;
      };
      await expectLater(
        open().query('SELECT 1').timeout(_soon),
        _fails('dox_mysql_native: '),
      );
    });

    test('a server that says nothing: the request ends in time', () async {
      server.onLogin = (FakeClient client, Uint8List login) async => false;
      await expectLater(
        open('request_timeout_ms=300').query('SELECT 1').timeout(_soon),
        _fails('timeout, no answer in 300 ms'),
      );
    });

    test('a host that is not there', () async {
      await expectLater(
        open('', 'no-such-host.invalid').query('SELECT 1').timeout(_soon),
        _fails('can not find the host no-such-host.invalid'),
      );
      await expectLater(
        open('socket=/no/such.sock').query('SELECT 1').timeout(_soon),
        _fails('can not connect to /no/such.sock: '),
      );
    });
  });

  group('TLS', () {
    late _Certificates certificates;

    setUpAll(() => certificates = _Certificates());
    tearDownAll(() => certificates.delete());
    setUp(() {
      server
        ..tls = certificates.server
        ..onCommand = echo;
    });

    Future<Object?> ask(String options, [String host = 'localhost']) async {
      MysqlNativePool pool = open('require_ssl=true&$options', host);
      return (await pool.query('hi').timeout(_soon)).rows.single['t'];
    }

    test('the CA of ssl_ca, and the name', () async {
      String ca = 'ssl_ca=${certificates.file('ca.crt')}';
      expect(await ask(ca), 'hi');
      expect(await ask('$ca&built_in_roots=false'), 'hi');
      await expectLater(ask(ca, '127.0.0.1'), _fails('NotValidForName'));
      expect(await ask('$ca&verify_identity=false', '127.0.0.1'), 'hi');
    });

    test('an unknown CA', () async {
      String other = 'ssl_ca=${certificates.file('other.crt')}';
      for (String options in <String>[
        '',
        other,
        '$other&verify_identity=false',
        'built_in_roots=false',
      ]) {
        await expectLater(ask(options), _fails('UnknownIssuer'));
      }
      expect(await ask('verify_ca=false', '127.0.0.1'), 'hi');
    });

    test('the password in clear is inside of TLS', () async {
      String? password;
      server
        ..plugin = 'caching_sha2_password'
        ..onLogin = (FakeClient client, Uint8List login) async {
          client.send(<int>[1, 4]);
          password = String.fromCharCodes(await client.next());
          client.send(ok);
          return true;
        };
      expect(await ask('verify_ca=false'), 'hi');
      expect(password, 'pw\u0000');
    });

    test('big texts in both directions, many at once', () async {
      MysqlNativePool pool = open('require_ssl=true&verify_ca=false');
      List<String> texts = <String>[
        for (int i = 0; i < 20; i++) '$i' * (1 + i * 20000),
      ];
      List<MysqlNativeResult> results = await Future.wait(
        texts.map((String text) => pool.query(text)),
      ).timeout(_soon);
      for (int i = 0; i < texts.length; i++) {
        expect(results[i].rows.single['t'] == texts[i], isTrue);
      }
    });

    test('a server with no TLS', () async {
      server.tls = null;
      await expectLater(
        ask('verify_ca=false'),
        _fails('the server does not support TLS'),
      );
    });

    test('bytes before the handshake are never read as packets', () async {
      server.behindGreeting = <int>[
        ...frame(2, ok),
        for (List<int> p in oneText('FORGED'.codeUnits)) ...frame(1, p),
      ];
      await expectLater(
        ask('verify_ca=false'),
        _fails('the server sent data before the TLS handshake'),
      );
    });

    test('a bad ssl_ca says why', () {
      Matcher says(String text) => throwsA(
        isA<ArgumentError>().having(
          (ArgumentError e) => '${e.message}',
          'message',
          contains(text),
        ),
      );
      String file(String name, String text) {
        String path = certificates.file(name);
        File(path).writeAsStringSync(text);
        return path;
      }

      void check(String path, String text) {
        // also when nothing is checked with it
        for (String more in <String>['', '&verify_ca=false']) {
          expect(
            () => open('require_ssl=true&ssl_ca=$path$more'),
            says(text.replaceAll('PATH', path)),
            reason: more,
          );
        }
      }

      const String begin = '-----BEGIN CERTIFICATE-----\n';
      const String end = '\n-----END CERTIFICATE-----\n';
      check('/no/such.pem', 'TLS: can not read ssl_ca PATH: ');
      check(file('empty', ''), 'TLS: ssl_ca PATH has no certificate');
      check(
        file('broken', '${begin}nope\n'),
        'TLS: ssl_ca PATH is not a valid PEM file',
      );
      check(
        file('no_der', '${begin}AAAA$end'),
        'TLS: ssl_ca PATH is not a valid PEM file: ',
      );
      expect(
        () =>
            open('require_ssl=true&built_in_roots=false&verify_identity=false'),
        says('TLS: no root certificate to trust'),
      );
      // a key in the file does no harm
      String both = file(
        'both',
        File(certificates.file('ca.key')).readAsStringSync() +
            File(certificates.file('ca.crt')).readAsStringSync(),
      );
      expect(ask('ssl_ca=$both'), completion('hi'));
    });
  });

  group('answers', () {
    test('each cut of an answer is an error, not a hang', () async {
      Uint8List whole = Uint8List(0);
      server.onCommand = echo;
      server.onWire = (Uint8List wire) => whole = wire;
      await open().query('abc').timeout(_soon);
      int cut = 0;
      server.onWire = (Uint8List wire) => wire.sublist(0, cut);
      MysqlNativePool pool = open('pool_max=1&request_timeout_ms=5000');
      // A timer can fire after this test: it must not close the clients of
      // the server of the next test.
      FakeServer mine = server;
      for (; cut < whole.length; cut++) {
        Future<MysqlNativeResult> result = pool.query('abc');
        // the server closes after the cut
        Timer(const Duration(milliseconds: 5), () {
          for (FakeClient client in mine.clients) {
            client.close();
          }
        });
        await expectLater(
          result.timeout(_soon),
          _fails('dox_mysql_native: '),
          reason: '$cut bytes',
        );
      }
    });

    test('an answer in pieces of one byte', () async {
      server
        ..onCommand = echo
        ..onLogin = (FakeClient client, Uint8List login) async {
          client.send(ok);
          client.socket.setOption(SocketOption.tcpNoDelay, true);
          // first the question for the name of the server
          await client.next();
          client.answer(oneText('one'.codeUnits));
          await client.next();
          BytesBuilder wire = BytesBuilder();
          List<List<int>> answer = oneText('slow'.codeUnits);
          for (int i = 0; i < answer.length; i++) {
            wire.add(frame(i + 1, answer[i]));
          }
          for (int byte in wire.takeBytes()) {
            client.socket.add(<int>[byte]);
            await client.socket.flush();
            await Future<void>.delayed(Duration.zero);
          }
          return true;
        };
      MysqlNativeResult r = await open().query('x').timeout(_soon);
      expect(r.rows.single['t'], 'slow');
    });

    test('changed bytes give a value or an error, never a hang', () async {
      Random random = Random(7);
      server
        ..onCommand = (int command, Uint8List payload) {
          return <List<int>>[
            <int>[3],
            column('a', 253),
            column('b', 8),
            column('c', 12),
            for (int i = 0; i < 3; i++)
              <int>[
                ...lenenc('text'.codeUnits),
                ...lenenc('123'.codeUnits),
                ...lenenc('2024-02-29 01:02:03'.codeUnits),
              ],
            endOfRows,
          ];
        }
        ..onWire = (Uint8List wire) {
          for (int i = 0; i < 1 + random.nextInt(4); i++) {
            wire[random.nextInt(wire.length)] = random.nextInt(256);
          }
          return wire;
        };
      MysqlNativePool pool = open('pool_max=8&request_timeout_ms=300');
      int good = 0;
      int bad = 0;
      await Future.wait(<Future<void>>[
        for (int i = 0; i < 8; i++)
          Future<void>(() async {
            for (int j = 0; j < 40; j++) {
              try {
                await pool.query('SELECT $i');
                good++;
              } on MysqlException {
                bad++;
              }
            }
          }),
      ]).timeout(const Duration(seconds: 50));
      expect(good + bad, 320);
      expect(good, greaterThan(0));
      expect(bad, greaterThan(0));
    });

    test(
      'bad answers close the connection, and the next query works',
      () async {
        Map<String, List<List<int>>> answers = <String, List<List<int>>>{
          'a file of this machine': <List<int>>[
            <int>[0xFB, ...'/etc/passwd'.codeUnits],
          ],
          'no columns': <List<int>>[
            <int>[0xFC, 0, 0],
          ],
          'too many columns': <List<int>>[
            <int>[0xFE, 0, 0, 0, 0, 0, 0, 0, 0x7F],
          ],
          'an empty packet': <List<int>>[<int>[]],
          'a short column': <List<int>>[
            <int>[1],
            <int>[3, 1],
          ],
          'a long text': <List<int>>[
            <int>[1],
            column('t', 253),
            // not 0xFE: a short row with it is the end of the rows
            <int>[0xFC, 0xFF, 0xFF, 1],
          ],
        };
        server.onCommand = (int command, Uint8List payload) =>
            answers[String.fromCharCodes(payload, 1)] ?? echo(command, payload);
        MysqlNativePool pool = open('pool_max=1');
        for (String name in answers.keys) {
          await expectLater(
            pool.query(name).timeout(_soon),
            _fails('bad packet from the server'),
            reason: name,
          );
          expect((await pool.query('x').timeout(_soon)).rows.single['t'], 'x');
        }
        expect(server.clients.length, answers.length + 1);
      },
    );

    test('a payload in parts, in both directions', () async {
      server.onCommand = echo;
      MysqlNativePool pool = open();
      // the command byte and the length of the row make each a bit longer
      for (int length in <int>[fullPacket - 1, fullPacket + 100]) {
        String text = 'x' * length;
        MysqlNativeResult r = await pool.query(text).timeout(_soon);
        expect(r.rows.single['t'] == text, isTrue);
      }
      expect((await pool.query('y')).rows.single['t'], 'y');
      expect(server.clients, hasLength(1));
    });

    test('only the first of many results, and the first error', () async {
      List<int> more = <int>[0xFE, 0, 0, 0x0A, 0, 0, 0];
      server.onCommand = (int command, Uint8List payload) => <List<int>>[
        ...oneText('one'.codeUnits).take(3),
        more,
        if (payload[1] == 0x65)
          error(1064, 'second')
        else ...<List<int>>[...oneText('two'.codeUnits)],
      ];
      MysqlNativePool pool = open();
      MysqlNativeResult r = await pool.query('x').timeout(_soon);
      expect(r.rows, <Map<String, Object?>>[
        <String, Object?>{'t': 'one'},
      ]);
      await expectLater(pool.query('e'), _fails('second', code: 1064));
      expect((await pool.queryRows('x')).rows.single['t'], 'one');
    });

    test('a connection that the server closes is not used again', () async {
      server.onCommand = echo;
      MysqlNativePool pool = open('pool_max=1');
      await pool.query('a').timeout(_soon);
      server.clients.single
        ..socket.add(frame(0, error(4031, 'inactive')))
        ..close();
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect((await pool.query('b').timeout(_soon)).rows.single['t'], 'b');
      expect(server.clients, hasLength(2));
    });
  });

  group('statements', () {
    setUp(() => server.onCommand = statements);

    List<String> sent(int command) => <String>[
      for (String c in server.commands)
        if (c.codeUnitAt(0) == command) c.substring(1),
    ];

    test('are prepared once for each set of types', () async {
      MysqlNativePool pool = open('pool_max=1');
      for (Object? value in <Object?>[1, 2, 'a', 'b', null, 1.5, 3]) {
        await pool.query('S ?', parameters: <Object?>[value]).timeout(_soon);
      }
      expect(sent(Com.prepare), hasLength(4));
      expect(sent(Com.execute), hasLength(7));
    });

    test('over the limit the oldest one is closed', () async {
      MysqlNativePool pool = open('pool_max=1&stmt_cache_size=2');
      for (String sql in <String>['A ?', 'B ?', 'A ?', 'C ?', 'A ?', 'B ?']) {
        await pool.query(sql, parameters: <Object?>[1]).timeout(_soon);
      }
      expect(sent(Com.prepare), <String>['A ?', 'B ?', 'C ?', 'B ?']);
      expect(sent(Com.close), hasLength(2));
    });

    test('a cache of 0, with many at once', () async {
      MysqlNativePool pool = open('pool_max=1&stmt_cache_size=0');
      List<MysqlNativeResult> results = await Future.wait(
        <Future<MysqlNativeResult>>[
          for (int i = 0; i < 20; i++)
            pool.query('S${i % 5} ?', parameters: <Object?>[i]),
        ],
      ).timeout(_soon);
      expect(
        results.every((MysqlNativeResult r) => r.rows.length == 1),
        isTrue,
      );
      await pool.query('last');
      expect(sent(Com.close).length, sent(Com.prepare).length);
    });

    test('a PREPARE does not pass a statement that it can need', () async {
      MysqlNativePool pool = open('pool_max=1');
      int tx = await pool.begin();
      server.commands.clear();
      // all in one turn. The CREATE waits for the id of A.
      await Future.wait(<Future<MysqlNativeResult>>[
        pool.query('A ?', parameters: <Object?>[1], transaction: tx),
        pool.query('B ?', parameters: <Object?>[1], transaction: tx),
        pool.query('CREATE TABLE t (i int)', transaction: tx),
        pool.query('INSERT t ?', parameters: <Object?>[1], transaction: tx),
      ]).timeout(_soon);
      expect(
        <String>[
          for (String s in server.commands)
            if (s.codeUnitAt(0) != Com.execute) s.substring(1),
        ],
        <String>['A ?', 'B ?', 'CREATE TABLE t (i int)', 'INSERT t ?'],
      );
      await pool.commit(tx);
    });

    test('the ones behind a text command take one round trip', () async {
      List<int> waits = <int>[];
      server.onCommand = (int command, Uint8List payload) {
        if (command != Com.prepare) return statements(command, payload);
        waits.add(payload[1]);
        return null;
      };
      void answerNext() => server.clients.single.answer(<List<int>>[
        <int>[0, waits.removeAt(0), 0, 0, 0, 0, 0, 1, 0, 0, 0, 0],
        column('c', 253),
      ]);
      MysqlNativePool pool = open('pool_max=1');
      Future<List<MysqlNativeResult>> all = Future.wait(
        <Future<MysqlNativeResult>>[
          for (String sql in <String>['A ?', 'text', 'B ?', 'C ?', 'D ?'])
            pool.query(sql, parameters: sql == 'text' ? null : <Object?>[1]),
          // it can change what the last one sees
          pool.query('USE other'),
          pool.query('E ?', parameters: <Object?>[1]),
        ],
      );
      Future<void> pause() =>
          Future<void>.delayed(const Duration(milliseconds: 200));
      await pause();
      expect(String.fromCharCodes(waits), 'A');
      answerNext();
      await pause();
      expect(String.fromCharCodes(waits), 'BCD');
      while (waits.isNotEmpty) {
        answerNext();
      }
      await pause();
      expect(String.fromCharCodes(waits), 'E');
      answerNext();
      expect(
        <Object?>[
          for (MysqlNativeResult r in await all.timeout(_soon))
            r.rows.single.values.single,
        ],
        <String>['65', 'text', '66', '67', '68', 'USE other', '69'],
      );
    });

    test('the memory of a big parameter does not stay', () async {
      MysqlNativePool pool = open('pool_max=1');
      List<Object?> big = <Object?>[Uint8List(1 << 20)];
      int kept() => MysqlRequest.scratch.out.length;
      // the first one waits for its statement, the second one does not
      for (int i = 0; i < 2; i++) {
        await pool.query('S ?', parameters: big).timeout(_soon);
        expect(kept(), lessThan(1 << 19), reason: 'query $i');
      }
      await expectLater(
        pool.query('S ?', parameters: <Object?>[...big, 1]).timeout(_soon),
        _fails('the statement takes 1 parameters but 2 were given'),
      );
      expect(kept(), lessThan(1 << 19), reason: 'a wrong count');
      await pool.stream('S ?', parameters: big).drain<void>().timeout(_soon);
      expect(kept(), lessThan(1 << 19), reason: 'a stream');
      pool.stream('S ?', parameters: big);
      expect(kept(), lessThan(1 << 19), reason: 'a stream with no listener');
      pool.close();
      pool.query('S ?', parameters: big).ignore();
      expect(kept(), lessThan(1 << 19), reason: 'a closed pool');
    });

    test('a wrong count and a refused statement fail only their own', () async {
      List<List<int>>? Function(int, Uint8List) answer = server.onCommand;
      server.onCommand = (int command, Uint8List payload) =>
          command == Com.prepare && payload[1] == 0x58
          ? <List<int>>[error(1064, 'bad syntax')]
          : answer(command, payload);
      MysqlNativePool pool = open('pool_max=1');
      List<Object> results = await Future.wait(<Future<Object>>[
        for (String sql in <String>['X ?', 'A ?', 'A ? ?', 'X ?', 'plain'])
          pool
              .query(sql, parameters: sql == 'plain' ? null : <Object?>[1])
              .then<Object>(
                (MysqlNativeResult r) => r.rows.length,
                onError: (Object e) => (e as MysqlException).message,
              ),
      ]).timeout(_soon);
      expect(results, <Object>[
        'bad syntax',
        1,
        'dox_mysql_native: the statement takes 2 parameters but 1 were given',
        'bad syntax',
        1,
      ]);
      // not kept in the cache
      await expectLater(
        pool.query('X ?', parameters: <Object?>[1]),
        _fails('bad syntax', code: 1064),
      );
      expect(sent(Com.prepare).where((String s) => s == 'X ?').length, 2);
    });
  });

  group('transactions', () {
    test('a failed COMMIT is rolled back before the next request', () async {
      server.onCommand = (int command, Uint8List payload) => <List<int>>[
        String.fromCharCodes(payload, 1) == 'COMMIT' ? error(1, 'no') : ok,
      ];
      MysqlNativePool pool = open('pool_max=1');
      int tx = await pool.begin().timeout(_soon);
      Future<void> commit = pool.commit(tx);
      Future<MysqlNativeResult> next = pool.query('NEXT');
      await expectLater(commit, _fails('no', code: 1));
      await next.timeout(_soon);
      expect(
        <String>[for (String c in server.commands) c.substring(1)],
        <String>['START TRANSACTION', 'COMMIT', 'ROLLBACK', 'NEXT'],
      );
      await expectLater(pool.commit(tx), _fails('transaction is closed'));
    });

    test('a failed begin gives the connection back', () async {
      server.onCommand = (int command, Uint8List payload) => <List<int>>[
        payload[1] == 0x53 ? error(1, 'no') : ok,
      ];
      MysqlNativePool pool = open('pool_max=1');
      await expectLater(pool.begin().timeout(_soon), _fails('no', code: 1));
      await pool.query('NEXT').timeout(_soon);
      expect(server.clients, hasLength(1));
    });

    test('with no request for too long it is rolled back', () async {
      MysqlNativePool pool = open('pool_max=1&request_timeout_ms=200');
      int tx = await pool.begin().timeout(_soon);
      await Future<void>.delayed(const Duration(milliseconds: 500));
      expect(server.commands.last.substring(1), 'ROLLBACK');
      await expectLater(
        pool.query('x', transaction: tx),
        _fails('transaction is closed'),
      );
      await pool.query('NEXT').timeout(_soon);
      expect(server.clients, hasLength(1));
    });

    test('they go on after the pool is closed', () async {
      MysqlNativePool pool = MysqlNativePool.fromUrl(
        'mysql://u:pw@127.0.0.1:${server.port}/db?close=1'.replaceAll(
          '?close=1',
          '?reset_connection=false&pool_min=0&pool_max=1',
        ),
      );
      int tx = await pool.begin().timeout(_soon);
      Future<MysqlNativeResult> waits = pool.query('x');
      pool.close();
      await expectLater(waits, _fails('the pool is closed'));
      await pool.query('y', transaction: tx).timeout(_soon);
      await pool.commit(tx).timeout(_soon);
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(server.commands.last.codeUnitAt(0), Com.quit);
    });
  });

  group('a command of the driver with', () {
    MysqlNativePool openOne() {
      MysqlNativePool pool = MysqlNativePool.fromUrl(
        'mysql://u:pw@127.0.0.1:${server.port}/db'
        '?pool_min=0&pool_max=1&request_timeout_ms=300',
      );
      addTearDown(pool.close);
      return pool;
    }

    /// The first connection gives [answer] to the commands that start with
    /// [text].
    void answers(String text, List<List<int>>? answer) {
      server.onCommand = (int command, Uint8List payload) {
        String sent = String.fromCharCodes(payload);
        if (sent.startsWith(text) && server.clients.length == 1) {
          return answer;
        }
        return sent.endsWith('COMMIT')
            ? <List<int>>[error(1, 'no')]
            : <List<int>>[ok];
      };
    }

    test('no answer to the reset: another isolate works again', () async {
      answers(String.fromCharCode(Com.reset), null);
      MysqlNativePool pool = openOne();
      await pool.query('x').timeout(_soon);
      expect(await Isolate.run(_worksSoon(pool.handle)), isTrue);
      expect(server.clients.length, greaterThan(1));
    });

    test('no answer to the ROLLBACK of a failed COMMIT', () async {
      answers('\x03ROLLBACK', null);
      MysqlNativePool pool = openOne();
      int tx = await pool.begin().timeout(_soon);
      await expectLater(pool.commit(tx).timeout(_soon), _fails('no', code: 1));
      expect(await Isolate.run(_worksSoon(pool.handle)), isTrue);
    });

    test('no answer to the DO 0 behind a KILL', () async {
      MysqlNativePool pool = open('pool_max=1&request_timeout_ms=2000');
      server.onCommand = (int command, Uint8List payload) {
        String sent = String.fromCharCodes(payload, 1);
        if (<String>['H', 'DO 0', 'NEXT'].contains(sent)) return null;
        if (sent.startsWith('KILL')) {
          server.clients.first.answer(<List<int>>[error(1317, 'stopped')]);
        }
        return <List<int>>[ok];
      };
      int tx = await pool.begin().timeout(_soon);
      MysqlCancelToken token = MysqlCancelToken();
      Timer(const Duration(milliseconds: 100), token.cancel);
      await expectLater(
        pool.query('H', transaction: tx, cancelToken: token).timeout(_soon),
        throwsA(isA<MysqlQueryCancelledException>()),
      );
      await Future<void>.delayed(const Duration(milliseconds: 1400));
      expect(server.commands.last, '\x03DO 0');
      // it fails with the time of the DO 0, not after its own 2 s
      Stopwatch time = Stopwatch()..start();
      await expectLater(
        pool.query('NEXT', transaction: tx).timeout(_soon),
        _fails('timeout, no answer in 2 s'),
      );
      expect(time.elapsedMilliseconds, lessThan(1300));
    });

    test('an error for the reset: the next user has a new session', () async {
      answers(String.fromCharCode(Com.reset), <List<int>>[
        error(1047, 'Unknown command'),
      ]);
      MysqlNativePool pool = openOne();
      await pool.query('x').timeout(_soon);
      // right after the answer: the reset is on its way
      await pool.query('y').timeout(_soon);
      expect(server.clients, hasLength(2));
    });

    test('a reset that worked: the next ones hold up nothing', () async {
      int resets = 0;
      server.onCommand = (int command, Uint8List payload) =>
          command == Com.reset && ++resets > 1 ? null : <List<int>>[ok];
      MysqlNativePool pool = openOne();
      await pool.query('x').timeout(_soon);
      await pool.query('y').timeout(_soon);
      // behind the reset with no answer
      pool.query('z').ignore();
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(server.commands.last, '\x03z');
      expect(server.clients, hasLength(1));
    });
  });

  test('only the isolate that opened a pool can close it', () async {
    MysqlNativePool pool = open('pool_max=1');
    await pool.query('x').timeout(_soon);
    await Isolate.run(_closeCopy(pool));
    await pool.query('y').timeout(_soon);
    expect(server.clients, hasLength(1));
    pool.close();
    await expectLater(pool.query('z'), _fails('the pool is closed'));
  });

  group('the options', () {
    /// How many connections the server had after some queries with pauses.
    Future<int> connections(String options, {int atOnce = 1}) async {
      MysqlNativePool pool = open(options);
      for (int i = 0; i < 3; i++) {
        await Future.wait(<Future<MysqlNativeResult>>[
          for (int j = 0; j < atOnce; j++) pool.query('x'),
        ]).timeout(_soon);
        if (i < 2) {
          await Future<void>.delayed(const Duration(milliseconds: 1300));
        }
      }
      return server.clients.length;
    }

    test('no limit keeps the connection', () async {
      expect(await connections('pool_max=1'), 1);
    });

    test('conn_ttl, wait_timeout and abs_conn_ttl', () async {
      expect(await connections('conn_ttl=1'), 3);
      expect(await connections('wait_timeout=1'), 3 + 3);
      expect(await connections('abs_conn_ttl=1'), 6 + 3);
    });

    test('inactive_connection_ttl closes only over pool_min', () async {
      MysqlNativePool pool = MysqlNativePool.fromUrl(
        'mysql://u:pw@127.0.0.1:${server.port}/db?reset_connection=false'
        '&inactive_connection_ttl=1&pool_min=2&pool_max=5',
      );
      addTearDown(pool.close);
      await Future.wait(<Future<MysqlNativeResult>>[
        for (int i = 0; i < 5; i++) pool.query('x'),
      ]).timeout(_soon);
      expect(server.clients, hasLength(5));
      await Future<void>.delayed(const Duration(milliseconds: 1500));
      int quits() => server.commands
          .where((String s) => s.codeUnitAt(0) == Com.quit)
          .length;
      expect(quits(), 3);
    });

    test('reset_connection resets when the connection gets free', () async {
      server.onCommand = statements;
      MysqlNativePool pool = MysqlNativePool.fromUrl(
        'mysql://u:pw@127.0.0.1:${server.port}/db?pool_min=0&pool_max=1',
      );
      addTearDown(pool.close);
      List<Object?> one = <Object?>[1];
      server.onCommand = (int command, Uint8List payload) =>
          command == Com.reset ? <List<int>>[ok] : statements(command, payload);
      await Future.wait(<Future<MysqlNativeResult>>[
        pool.query('S ?', parameters: one),
        pool.query('S ?', parameters: one),
      ]).timeout(_soon);
      await pool.query('S ?', parameters: one).timeout(_soon);
      expect(
        <int>[for (String c in server.commands) c.codeUnitAt(0)],
        <int>[
          ...<int>[Com.prepare, Com.execute, Com.execute, Com.reset],
          ...<int>[Com.prepare, Com.execute],
          if (server.commands.length > 6) Com.reset,
        ],
      );
    });

    test('tcp_nodelay and tcp_keepalive reach the socket', () {
      int option(String options, int level, int name) {
        int fd = c.dialSocket(Uint8List.fromList(<int>[127, 0, 0, 1]));
        MysqlSettings.parse('mysql://u@h/d?$options')!.tune(fd);
        Uint8List value = Uint8List(4);
        c.getOption(fd, level, name, value);
        c.closeSocket(fd);
        return ByteData.sublistView(value).getUint32(0, Endian.host);
      }

      expect(option('', c.ipprotoTcp, c.tcpNoDelay), isNot(0));
      expect(option('tcp_nodelay=false', c.ipprotoTcp, c.tcpNoDelay), 0);
      expect(option('', c.solSocket, c.soKeepAlive), 0);
      const String keep = 'tcp_keepalive=7000';
      expect(option(keep, c.solSocket, c.soKeepAlive), isNot(0));
      expect(option(keep, c.ipprotoTcp, c.tcpKeepIdle), 7);
    });
  });

  group('cancels', () {
    /// `H...` has no answer until a KILL.
    List<List<int>>? holds(int command, Uint8List payload) {
      String text = String.fromCharCodes(payload, 1);
      if (text.startsWith('KILL')) {
        for (FakeClient client in server.clients) {
          if (!client.isHeld) continue;
          client
            ..isHeld = false
            ..answer(<List<int>>[error(1317, 'stopped')]);
          if (!text.startsWith('KILL QUERY')) client.close();
        }
        return <List<int>>[ok];
      }
      return text.startsWith('H') ? null : <List<int>>[ok];
    }

    setUp(() => server.onCommand = holds);

    List<String> sent() => <String>[
      for (String c in server.commands)
        if (c.length > 1) c.substring(1),
    ];

    Future<void> until(bool Function() isSo) async {
      for (int i = 0; i < 200 && !isSo(); i++) {
        await Future<void>.delayed(const Duration(milliseconds: 10));
      }
      expect(isSo(), isTrue);
    }

    Matcher cancelled = throwsA(isA<MysqlQueryCancelledException>());

    for (bool tls in <bool>[false, true]) {
      test('a KILL QUERY, and the connection closes, TLS: $tls', () async {
        if (tls) {
          _Certificates certificates = _Certificates();
          addTearDown(certificates.delete);
          server.tls = certificates.server;
        }
        MysqlNativePool pool = open(
          'pool_max=1${tls ? '&require_ssl=true&verify_ca=false' : ''}',
        );
        MysqlCancelToken token = MysqlCancelToken();
        Future<MysqlNativeResult> slow = pool.query('H', cancelToken: token);
        await until(() => sent().contains('H'));
        token.cancel();
        await expectLater(slow.timeout(_soon), cancelled);
        await pool.query('NEXT').timeout(_soon);
        expect(sent(), containsAllInOrder(<String>['H', 'KILL QUERY 7']));
        expect(sent().last, 'NEXT');
        // the killed one, the one with the KILL, and a new one
        expect(server.clients, hasLength(3));
      });
    }

    test('in a transaction an empty command takes a late KILL', () async {
      MysqlNativePool pool = open('pool_max=1');
      int tx = await pool.begin();
      MysqlCancelToken token = MysqlCancelToken();
      Future<MysqlNativeResult> slow = pool.query(
        'H',
        transaction: tx,
        cancelToken: token,
      );
      await until(() => sent().contains('H'));
      token.cancel();
      // it waits for the end of the KILL
      Future<MysqlNativeResult> next = pool.query('NEXT', transaction: tx);
      await expectLater(slow.timeout(_soon), cancelled);
      await next.timeout(_soon);
      await pool.commit(tx).timeout(_soon);
      expect(sent(), <String>[
        ...<String>['START TRANSACTION', 'H', 'KILL QUERY 7'],
        ...<String>['DO 0', 'NEXT', 'COMMIT'],
      ]);
    });

    test('no KILL while others wait on the connection', () async {
      server.onCommand = (int command, Uint8List payload) => null;
      MysqlNativePool pool = open('pool_max=1');
      MysqlCancelToken token = MysqlCancelToken();
      Future<MysqlNativeResult> slow = pool.query('A', cancelToken: token);
      Future<MysqlNativeResult> other = pool.query('B');
      await until(() => sent().length == 2);
      token.cancel();
      Future<void> fails = expectLater(slow.timeout(_soon), cancelled);
      await Future<void>.delayed(const Duration(milliseconds: 200));
      server.clients.single
        ..answer(<List<int>>[ok])
        ..answer(<List<int>>[ok]);
      await fails;
      await other.timeout(_soon);
      expect(sent(), <String>['A', 'B']);
    });

    test('a query that waits for its statement is never sent', () async {
      server.onCommand = (int command, Uint8List payload) =>
          command == Com.prepare ? null : statements(command, payload);
      MysqlNativePool pool = open('pool_max=1');
      MysqlCancelToken token = MysqlCancelToken();
      List<Object?> one = <Object?>[1];
      Future<MysqlNativeResult> first = pool.query(
        'S ?',
        parameters: one,
        cancelToken: token,
      );
      Future<MysqlNativeResult> second = pool.query('S ?', parameters: one);
      await until(() => server.commands.length == 1);
      token.cancel();
      await expectLater(first.timeout(_soon), cancelled);
      server.clients.single.answer(<List<int>>[
        <int>[0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0],
        column('c', 253),
      ]);
      expect((await second.timeout(_soon)).rows, hasLength(1));
      expect(
        <int>[for (String c in server.commands) c.codeUnitAt(0)],
        <int>[Com.prepare, Com.execute],
      );
    });

    test('a query over its time is stopped with KILL', () async {
      MysqlNativePool pool = open('pool_max=1&request_timeout_ms=300');
      await expectLater(
        pool.query('H').timeout(_soon),
        _fails('timeout, no answer in 300 ms'),
      );
      await until(() => sent().contains('KILL 7'));
    });

    for (bool refused in <bool>[false, true]) {
      test('a KILL with no answer or an error, refused: $refused', () async {
        server.onCommand = (int command, Uint8List payload) {
          String text = String.fromCharCodes(payload, 1);
          if (!text.startsWith('KILL')) return holds(command, payload);
          return <List<int>>[if (refused) error(1095, 'not the owner')];
        };
        MysqlNativePool pool = open('pool_max=1');
        MysqlCancelToken token = MysqlCancelToken();
        Future<MysqlNativeResult> slow = pool.query('H', cancelToken: token);
        await until(() => sent().contains('H'));
        token.cancel();
        await expectLater(slow.timeout(_soon), cancelled);
        // the end of the query that no KILL stopped
        if (refused) server.clients.first.answer(<List<int>>[ok]);
        await pool.query('NEXT').timeout(_soon);
        // Refused: no KILL comes, so the first connection goes on. Else a late
        // one could hit the next query there.
        expect(server.clients.length, refused ? 2 : greaterThan(2));
      });
    }

    test('with server_kill=false it asks for no name, and no KILL', () async {
      MysqlNativePool pool = open('pool_max=1&server_kill=false');
      MysqlCancelToken token = MysqlCancelToken();
      Future<MysqlNativeResult> slow = pool.query('H', cancelToken: token);
      await until(() => sent().contains('H'));
      token.cancel();
      await expectLater(slow.timeout(_soon), cancelled);
      expect((server.names, server.clients.length), (0, 1));
    });

    test('a kill connection with too many bytes ends', () async {
      server.name = () => server.names == 1 ? 'one' : 'x' * 100000;
      MysqlNativePool pool = open('pool_max=1');
      MysqlCancelToken token = MysqlCancelToken();
      Future<MysqlNativeResult> slow = pool.query('H', cancelToken: token);
      await until(() => sent().contains('H'));
      token.cancel();
      await expectLater(slow.timeout(_soon), cancelled);
      expect(sent(), <String>['H']);
    });

    test('the listener of a stream is at most one chunk behind', () async {
      server.onCommand = (int command, Uint8List payload) => <List<int>>[
        <int>[1],
        column('t', 253),
        for (int i = 0; i < 10; i++) lenenc('$i'.codeUnits),
        endOfRows,
      ];
      MysqlNativePool pool = open('pool_max=1');
      List<int> sizes = <int>[];
      Completer<void> done = Completer<void>();
      late StreamSubscription<MysqlNativeResult> listener;
      listener = pool.stream('x', chunkSize: 3).listen((MysqlNativeResult r) {
        sizes.add(r.rows.length);
        listener.pause(Future<void>.delayed(const Duration(milliseconds: 20)));
      }, onDone: done.complete);
      await done.future.timeout(_soon);
      expect(sizes, <int>[3, 3, 3, 1]);
      await pool.query('y').timeout(_soon);
      expect(server.clients, hasLength(1));
    });
  });

  test('a timeout fails all requests of the connection', () async {
    server.onCommand = (int command, Uint8List payload) {
      if (server.clients.length == 1) return null;
      server.clients.first.close();
      return <List<int>>[ok];
    };
    MysqlNativePool pool = open('pool_max=1&request_timeout_ms=300');
    await Future.wait(<Future<void>>[
      expectLater(pool.query('H'), _fails('timeout, no answer in 300 ms')),
      expectLater(pool.query('x'), _fails('timeout, no answer in 300 ms')),
    ]).timeout(_soon);
    await pool.query('y').timeout(_soon);
    // the first one, the one with the KILL, and a new one
    expect(server.clients, hasLength(3));
  });
}

/// If a query of another isolate works after some tries. Each can wait for the
/// connection until its own timeout.
Future<bool> Function() _worksSoon(int handle) => () async {
  MysqlNativePool pool = MysqlNativePool.fromHandle(handle);
  for (int i = 0; i < 5; i++) {
    try {
      await pool.query('there').timeout(_soon);
      return true;
    } on MysqlException {
      // again
    }
  }
  return false;
};

/// Closes a sent copy of [pool]. Made here, so no other object goes with it.
void Function() _closeCopy(MysqlNativePool pool) =>
    () => pool.close();
