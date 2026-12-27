import 'dart:convert';
import 'dart:io' show TlsException;
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:dox_io/tls.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/values.dart' show JsonText;
import 'package:dox_mysql_native/src/exceptions.dart';

/// The login of one connection, with no socket: it takes the payloads of the
/// server and gives the payloads of the answers.
final class Login {
  Login({
    required this.user,
    required String password,
    this.database,
    this.foundRows = false,
    this.clearText = false,
  }) : _password = utf8.encode(password);

  final String user;
  final Uint8List _password;
  final String? database;
  final bool foundRows;

  /// `mysql_clear_password` is allowed
  final bool clearText;

  static const String _native = 'mysql_native_password';
  static const String _sha2 = 'caching_sha2_password';
  static const String _clear = 'mysql_clear_password';

  /// a MariaDB server
  bool maria = false;

  /// the id of the connection on the server, for KILL
  int thread = 0;

  /// The server ends the column definitions and the rows with EOF packets: an
  /// old one (before MySQL 5.7.5 and MariaDB 10.2), or some proxies.
  bool get eofs => _caps & Caps.deprecateEof == 0;

  /// How this server says that a TEXT column is JSON, see [JsonText].
  int get jsonText => !maria
      ? JsonText.never
      : _mariaCaps & MariaCaps.extendedMetadata != 0
      ? JsonText.marked
      : JsonText.guessed;

  /// the server took the login
  bool ready = false;

  int _caps = 0;
  int _mariaCaps = 0;
  String _plugin = '';
  Uint8List _nonce = Uint8List(0);

  /// The largest RSA key (PEM) of a server: 16384 bits need about 3 KB.
  static const int _maxKey = 16 * 1024;

  /// the server was asked for its RSA key
  bool _keyAsked = false;

  /// Reads the first packet of the server. [tls]: TLS starts after it.
  void greet(Uint8List payload, {required bool tls}) {
    if (payload.isNotEmpty && payload[0] == 0xFF) {
      throw errorOf(payload, 0, payload.length);
    }
    int caps;
    int mariaCaps = 0;
    String plugin = '';
    try {
      Fields f = Fields.of(payload);
      if (f.u8() != 10) throw badPacket();
      maria = _latin(f.nulString()).contains('MariaDB');
      thread = f.u32();
      BytesBuilder nonce = BytesBuilder()
        ..add(Uint8List.sublistView(payload, f.at, f.at + 8));
      f.skip(9); // with a filler
      caps = f.u16();
      if (f.left > 0) {
        f.skip(3); // charset, status
        caps |= f.u16() << 16;
        int size = f.u8() - 8;
        f.skip(6);
        mariaCaps = f.u32();
        if (caps & Caps.secureConnection != 0) {
          if (size < 13) size = 13;
          if (size > f.left) size = f.left;
          nonce.add(Fields(payload, f.at, f.at + size).rest());
          f.skip(size);
        }
        if (caps & Caps.pluginAuth != 0) plugin = _latin(f.nulString());
      }
      _nonce = nonce.takeBytes();
    } on Object {
      throw MysqlException('dox_mysql_native: bad greeting from the server');
    }
    if (tls && caps & Caps.ssl == 0) {
      throw MysqlException('dox_mysql_native: the server does not support TLS');
    }
    _plugin = plugin == _sha2 ? _sha2 : _native;
    // MariaDB leaves out LONG_PASSWORD: then the greeting and the login have
    // its extra capabilities. Else those bytes are only a filler.
    _mariaCaps = maria && caps & Caps.longPassword == 0
        ? mariaCaps & MariaCaps.extendedMetadata
        : 0;
    _caps =
        caps &
            (Caps.client |
                (database == null ? 0 : Caps.connectWithDb) |
                (foundRows ? Caps.foundRows : 0)) |
        (tls ? Caps.ssl : 0);
  }

  /// The server sent more than its greeting before the TLS handshake. It can
  /// come from someone in the middle: it is never read as a packet.
  static MysqlException early() => MysqlException(
    'dox_mysql_native: the server sent data before the TLS handshake',
  );

  /// The request for TLS: the start of the [response].
  Uint8List get sslRequest => Uint8List.sublistView(response, 0, 32);

  /// The answer to the greeting.
  Uint8List get response {
    PacketBuffer b = PacketBuffer(256)
      ..u32(_caps)
      ..u32(16 * 1024 * 1024) // the largest packet
      ..u8(45) // utf8mb4
      ..bytes(Uint8List(19))
      ..u32(_mariaCaps)
      ..bytes(utf8.encode(user))
      ..u8(0);
    Uint8List auth = _scramble()!;
    b // at most 32 bytes, so the short and the long form of the length are equal
      ..u8(auth.length)
      ..bytes(auth);
    String? database = this.database;
    if (database != null && _caps & Caps.connectWithDb != 0) {
      b
        ..bytes(utf8.encode(database))
        ..u8(0);
    }
    if (_caps & Caps.pluginAuth != 0) {
      b
        ..bytes(utf8.encode(_plugin))
        ..u8(0);
    }
    return b.take();
  }

  /// The answer to a packet after the [response]. Null: nothing to send, see
  /// [ready]. [safe]: nobody can read the connection (TLS or a Unix socket).
  Uint8List? answer(Uint8List payload, {required bool safe}) {
    switch (payload.isEmpty ? -1 : payload[0]) {
      case 0x00:
        ready = true;
        return null;
      case 0xFF:
        throw errorOf(payload, 0, payload.length);
      case 0xFE:
        Fields f = Fields(payload, 1, payload.length);
        _plugin = _latin(f.nulString());
        _nonce = Uint8List.fromList(f.rest());
        _keyAsked = false;
        Uint8List? auth = _scramble();
        if (auth != null) return auth;
        throw MysqlException(
          'dox_mysql_native: the auth plugin $_plugin is not supported',
        );
      case 0x01 when _plugin == _sha2:
        if (_keyAsked) return _encrypted(Uint8List.sublistView(payload, 1));
        // 3: the server knows the password, an OK packet follows
        if (payload.length < 2 || payload[1] != 4) return null;
        if (safe) return _withZero();
        _keyAsked = true;
        return Uint8List.fromList(const <int>[2]);
    }
    throw MysqlException('dox_mysql_native: unexpected packet in the login');
  }

  /// The proof of the password for the plugin. Null: no such plugin here.
  Uint8List? _scramble() {
    if (_plugin == _clear) return clearText ? _withZero() : null;
    if (_password.isEmpty) return Uint8List(0);
    Uint8List nonce = _shortNonce;
    if (_plugin == _native || _plugin.isEmpty) {
      // SHA1(pw) XOR SHA1(nonce + SHA1(SHA1(pw)))
      List<int> once = sha1.convert(_password).bytes;
      List<int> twice = sha1.convert(once).bytes;
      return _xor(once, sha1.convert(<int>[...nonce, ...twice]).bytes);
    }
    if (_plugin == _sha2) {
      // SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) + nonce)
      List<int> once = sha256.convert(_password).bytes;
      List<int> twice = sha256.convert(once).bytes;
      return _xor(once, sha256.convert(<int>[...twice, ...nonce]).bytes);
    }
    return null;
  }

  /// The password for a connection that others can read: XOR the nonce, then
  /// encrypted with the RSA key of the server.
  Uint8List _encrypted(Uint8List pem) {
    const String error = 'dox_mysql_native: RSA key of the server: ';
    if (pem.length > _maxKey) {
      throw MysqlException('$error${pem.length} bytes are too many');
    }
    Uint8List nonce = _shortNonce;
    // an auth switch can send none: the password would go with no nonce
    if (nonce.isEmpty) throw MysqlException('${error}the nonce is empty');
    try {
      return Rsa.encrypt(pem, _xor(_withZero(), nonce));
    } on TlsException catch (e) {
      throw MysqlException('$error${e.message}');
    }
  }

  Uint8List get _shortNonce =>
      _nonce.length > 20 ? Uint8List.sublistView(_nonce, 0, 20) : _nonce;

  Uint8List _withZero() =>
      Uint8List(_password.length + 1)..setAll(0, _password);

  /// [a] XOR [b], with [b] again from its start when it is shorter.
  static Uint8List _xor(List<int> a, List<int> b) {
    Uint8List out = Uint8List(a.length);
    for (int i = 0; i < a.length; i++) {
      out[i] = a[i] ^ b[i % b.length];
    }
    return out;
  }

  static String _latin(Uint8List b) => utf8.decode(b, allowMalformed: true);
}
