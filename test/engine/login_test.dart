import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/login.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/values.dart' show JsonText;
import 'package:dox_mysql_native/src/exceptions.dart';
import 'package:test/test.dart';

const int _all = 0xFFFFFFFF;

Uint8List _greeting({
  int caps = _all,
  String version = '8.4.0',
  String plugin = 'mysql_native_password',
  int mariaCaps = 0,
}) => Uint8List.fromList(<int>[
  10,
  ...version.codeUnits,
  ...<int>[0, 7, 1, 0, 0],
  ...'abcdefgh'.codeUnits,
  ...<int>[0, caps & 0xFF, caps >> 8 & 0xFF, 45, 2, 0],
  ...<int>[caps >> 16 & 0xFF, caps >> 24 & 0xFF, 21],
  ...Uint8List(6),
  ...<int>[for (int i = 0; i < 32; i += 8) mariaCaps >> i & 0xFF],
  ...'ijklmnopqrst'.codeUnits,
  0,
  ...plugin.codeUnits,
  0,
]);

Uint8List _bytes(List<int> b) => Uint8List.fromList(b);

Matcher _fails(String text) => throwsA(
  isA<MysqlException>().having(
    (MysqlException e) => e.message,
    'message',
    contains(text),
  ),
);

String _hex(Iterable<int> b) =>
    b.map((int v) => v.toRadixString(16).padLeft(2, '0')).join();

void main() {
  Login login({
    String password = 'secret',
    String? database = 'db',
    bool clearText = false,
    bool foundRows = false,
  }) => Login(
    user: 'me',
    password: password,
    database: database,
    clearText: clearText,
    foundRows: foundRows,
  );

  test('the greeting and the answer', () {
    Login l = login()..greet(_greeting(), tls: false);
    expect((l.maria, l.thread, l.ready), (false, 263, false));
    Uint8List b = l.response;
    int caps = ByteData.sublistView(b).getUint32(0, Endian.little);
    expect(caps, Caps.client | Caps.connectWithDb);
    expect(caps & 1 << 7, 0, reason: 'no LOCAL INFILE');
    expect(b.sublist(4, 9), <int>[0, 0, 0, 1, 45]);
    expect(b.sublist(9, 32), Uint8List(23));
    expect(utf8.decode(b.sublist(32, 35)), 'me\u0000');
    // SHA1(pw) XOR SHA1(nonce + SHA1(SHA1(pw))), made with Python
    expect(b[35], 20);
    expect(_hex(b.sublist(36, 56)), '8817c50fa779daef010ee7577825b0847df9842e');
    expect(utf8.decode(b.sublist(56)), 'db\u0000mysql_native_password\u0000');
    expect(l.answer(_bytes(<int>[0, 0, 0, 2, 0]), safe: false), isNull);
    expect(l.ready, isTrue);
  });

  test('the proof of caching_sha2_password', () {
    Login l = login()
      ..greet(_greeting(plugin: 'caching_sha2_password'), tls: false);
    Uint8List b = l.response;
    expect(b[35], 32);
    expect(
      _hex(b.sublist(36, 68)),
      'c76e2898612a4cf042c77fa8c4702c4c64c0c2c557c53c4d75595aaa6abae809',
    );
  });

  test('only what the server can', () {
    Login l = login(foundRows: true)
      ..greet(
        _greeting(caps: _all & ~Caps.connectWithDb, version: '11.4-MariaDB'),
        tls: true,
      );
    expect(l.maria, isTrue);
    int caps = ByteData.sublistView(l.response).getUint32(0, Endian.little);
    expect(caps, Caps.client | Caps.foundRows | Caps.ssl);
    expect(latin1.decode(l.response), isNot(contains('db\u0000')));
    expect(l.sslRequest, l.response.sublist(0, 32));
    expect(
      () => login().greet(_greeting(caps: _all & ~Caps.ssl), tls: true),
      _fails('the server does not support TLS'),
    );
  });

  test('MariaDB is asked for the extra field of the columns', () {
    const int maria = _all & ~Caps.longPassword;
    // the capabilities of MariaDB 11.8, 10.4 and 10.5, and what goes back
    for (var (String version, int caps, int mariaCaps, int sent, int jsonText)
        in <(String, int, int, int, int)>[
          ('11.8.10-MariaDB', maria, 0x3d, 8, JsonText.marked),
          ('5.5.5-10.5.29-MariaDB', maria, 0x0f, 8, JsonText.marked),
          ('5.5.5-10.4.34-MariaDB', maria, 0x07, 0, JsonText.guessed),
          // with LONG_PASSWORD the bytes are a filler
          ('11.8.10-MariaDB', _all, 0x3d, 0, JsonText.guessed),
          ('8.4.0', _all, 0x3d, 0, JsonText.never),
          ('8.4.0', maria, 0x3d, 0, JsonText.never),
        ]) {
      for (bool tls in <bool>[false, true]) {
        Login l = login()
          ..greet(
            _greeting(caps: caps, version: version, mariaCaps: mariaCaps),
            tls: tls,
          );
        String why = '$version ${caps & 1} TLS: $tls';
        expect(l.jsonText, jsonText, reason: why);
        Uint8List b = tls ? l.sslRequest : l.response;
        expect(b.sublist(9, 28), Uint8List(19), reason: why);
        expect(b.sublist(28, 32), <int>[sent, 0, 0, 0], reason: why);
        expect(l.response.sublist(0, 32), b.sublist(0, 32), reason: why);
      }
    }
  });

  test('bad greetings', () {
    Uint8List whole = _greeting();
    // up to the plugin name: a cut of it is another name
    for (int n = 0; n < 45; n++) {
      Login l = login();
      try {
        l.greet(_bytes(whole.sublist(0, n)), tls: false);
      } on MysqlException catch (e) {
        expect(e.message, 'dox_mysql_native: bad greeting from the server');
      }
    }
    expect(
      () => login().greet(_bytes(<int>[9, ...whole.skip(1)]), tls: false),
      _fails('bad greeting'),
    );
    expect(
      () => login().greet(
        _bytes('\xff\x10\x04Too many connections'.codeUnits),
        tls: false,
      ),
      _fails('Too many connections'),
    );
  });

  test('an empty password sends no proof', () {
    Login l = login(password: '')..greet(_greeting(), tls: false);
    expect(l.response[35], 0);
  });

  test('auth switches', () {
    Uint8List to(String plugin) =>
        _bytes(<int>[0xFE, ...plugin.codeUnits, 0, ...Uint8List(20), 0]);
    Login l = login(clearText: true)..greet(_greeting(), tls: false);
    expect(l.answer(to('caching_sha2_password'), safe: false)!.length, 32);
    expect(l.answer(to('mysql_native_password'), safe: false)!.length, 20);
    expect(
      utf8.decode(l.answer(to('mysql_clear_password'), safe: false)!),
      'secret\u0000',
    );
    l = login()..greet(_greeting(), tls: false);
    for (String plugin in <String>['mysql_clear_password', 'sha256_password']) {
      expect(
        () => l.answer(to(plugin), safe: true),
        _fails('the auth plugin $plugin is not supported'),
      );
    }
  });

  test('other packets', () {
    Login l = login()..greet(_greeting(), tls: false);
    for (List<int> b in <List<int>>[
      <int>[],
      <int>[5],
      <int>[1, 4],
    ]) {
      expect(
        () => l.answer(_bytes(b), safe: true),
        _fails('unexpected packet'),
      );
    }
    expect(
      () => l.answer(
        _bytes('\xff\x15\x04#28000Access denied'.codeUnits),
        safe: true,
      ),
      _fails('Access denied'),
    );
  });

  group('caching_sha2_password', () {
    Login sha2() =>
        login()..greet(_greeting(plugin: 'caching_sha2_password'), tls: false);

    test('fast', () {
      Login l = sha2();
      expect(l.answer(_bytes(<int>[1, 3]), safe: false), isNull);
      expect(l.ready, isFalse);
    });

    test('full on a safe connection', () {
      expect(
        utf8.decode(sha2().answer(_bytes(<int>[1, 4]), safe: true)!),
        'secret\u0000',
      );
    });

    test('full with the RSA key of the server', () {
      Directory dir = Directory.systemTemp.createTempSync('dox_mysql_rsa');
      addTearDown(() => dir.deleteSync(recursive: true));
      void openssl(List<String> arguments) {
        ProcessResult r = Process.runSync('openssl', arguments);
        expect(r.exitCode, 0, reason: '${r.stderr}');
      }

      String key = '${dir.path}/key';
      openssl(<String>['genrsa', '-out', key, '2048']);
      openssl(<String>['rsa', '-in', key, '-pubout', '-out', '$key.pub']);
      Login l = sha2();
      expect(l.answer(_bytes(<int>[1, 4]), safe: false), <int>[2]);
      Uint8List sent = l.answer(
        // the server sends a 0 after the PEM
        _bytes(<int>[1, ...File('$key.pub').readAsBytesSync(), 0]),
        safe: false,
      )!;
      File('$key.in').writeAsBytesSync(sent);
      openssl(<String>[
        ...<String>['pkeyutl', '-decrypt', '-inkey', key, '-in', '$key.in'],
        ...<String>['-out', '$key.out', '-pkeyopt', 'rsa_padding_mode:oaep'],
      ]);
      List<int> nonce = 'abcdefghijklmnopqrst'.codeUnits;
      List<int> plain = File('$key.out').readAsBytesSync();
      expect(
        utf8.decode(<int>[
          for (int i = 0; i < plain.length; i++) plain[i] ^ nonce[i],
        ]),
        'secret\u0000',
      );
    });

    test('the password goes with a key only after we asked for it', () {
      Uint8List key = _bytes(<int>[1, ...'-----BEGIN PUBLIC KEY'.codeUnits]);
      // not asked: nothing is sent
      expect(sha2().answer(key, safe: false), isNull);
      Login l = sha2()..answer(_bytes(<int>[1, 3]), safe: false);
      expect(l.answer(key, safe: false), isNull);
      // a switch to a plugin starts again
      l = sha2()..answer(_bytes(<int>[1, 4]), safe: false);
      l.answer(
        _bytes(<int>[
          ...<int>[0xFE, ...'caching_sha2_password'.codeUnits, 0],
          ...Uint8List(20),
        ]),
        safe: false,
      );
      expect(l.answer(key, safe: false), isNull);
      // another plugin never asks
      l = login()..greet(_greeting(), tls: false);
      expect(
        () => l.answer(_bytes(<int>[1, 4]), safe: false),
        _fails('unexpected packet'),
      );
      // a safe connection never asks
      l = sha2();
      expect(l.answer(_bytes(<int>[1, 4]), safe: true), isNot(<int>[2]));
      expect(l.answer(key, safe: true), isNull);
    });

    test('a key that is too large', () {
      Login l = sha2()..answer(_bytes(<int>[1, 4]), safe: false);
      expect(
        () => l.answer(_bytes(<int>[1, ...Uint8List(16385)]), safe: false),
        _fails('RSA key of the server: 16385 bytes are too many'),
      );
    });

    test('a bad key, and no nonce', () {
      Login l = sha2()..answer(_bytes(<int>[1, 4]), safe: false);
      expect(
        () => l.answer(_bytes(<int>[1, ...'no key'.codeUnits]), safe: false),
        _fails('RSA key of the server: '),
      );
      // a switch to the same plugin with no nonce
      l
        ..answer(
          _bytes(<int>[0xFE, ...'caching_sha2_password'.codeUnits, 0]),
          safe: false,
        )
        ..answer(_bytes(<int>[1, 4]), safe: false);
      expect(
        () => l.answer(_bytes(<int>[1, 0x2d]), safe: false),
        _fails('the nonce is empty'),
      );
    });
  });
}
