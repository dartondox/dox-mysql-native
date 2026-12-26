import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/pool.dart';
import 'package:dox_mysql_native/src/engine/login.dart';

/// What a `mysql://user:password@host:port/database?options` URL says.
final class MysqlSettings extends PoolSettings {
  MysqlSettings._(this.key, _Url url)
    : unixPath = url.unixPath,
      user = url.user,
      password = url.password,
      database = url.database,
      min = url.min,
      statements = url.statements,
      maxAgeJitter = url.maxAgeJitter,
      inactive = url.inactive,
      reset = url.reset,
      noDelay = url.noDelay,
      keepAlive = url.keepAlive,
      foundRows = url.foundRows,
      clearText = url.clearText,
      serverKill = url.serverKill,
      secure = url.secure,
      verifyCa = url.verifyCa,
      verifyName = url.verifyName,
      publicRoots = url.publicRoots,
      caFile = url.caFile,
      super(
        host: url.host,
        port: url.port,
        max: url.max,
        timeout: url.timeout,
        maxAge: url.maxAge,
        idle: url.idle ?? 0,
      );

  /// Reads [url]. Null: not a mysql:// URL, an unknown option or a bad value.
  static MysqlSettings? parse(String url) {
    _Url read = _Url();
    return read._read(url) ? MysqlSettings._(url, read) : null;
  }

  @override
  final String key;

  @override
  final String? unixPath;
  final String user;
  final String password;

  /// null: none
  final String? database;

  /// More free connections than this close after [inactive].
  @override
  final int min;
  @override
  final int inactive;
  @override
  final int maxAgeJitter;

  /// the most prepared statements of one connection
  final int statements;

  /// COM_RESET_CONNECTION when a connection has no request left
  final bool reset;
  final bool noDelay;

  /// In seconds, 0: off.
  final int keepAlive;
  final bool foundRows;

  /// a server can ask for the password in clear text
  final bool clearText;

  /// stop a cancelled or timed out query on the server with KILL
  final bool serverKill;

  final bool secure;
  final bool verifyCa;
  final bool verifyName;
  final bool publicRoots;

  /// a PEM file with more CA certificates to trust
  final String? caFile;

  /// TLS is only for TCP.
  @override
  bool get usesTls => secure && unixPath == null;

  @override
  bool get checksTls => verifyCa;

  @override
  bool get anyName => !verifyName;

  /// The login of one connection.
  Login login() => Login(
    user: user,
    password: password,
    database: database,
    foundRows: foundRows,
    clearText: clearText,
  );

  @override
  String connectError(Object why) {
    if (unixPath == null && '$why'.contains('Failed host lookup')) {
      return 'dox_mysql_native: can not find the host $host';
    }
    String to = unixPath ?? 'host $host, port $port';
    return 'dox_mysql_native: can not connect to $to: $why';
  }

  @override
  String tlsError(Object why) => 'dox_mysql_native: TLS: $why';

  @override
  void tune(int fd) {
    // as in the old client, an option that the system refuses is no error
    if (!noDelay) c.setOption(fd, c.ipprotoTcp, c.tcpNoDelay, _number(0));
    if (keepAlive == 0) return;
    c.setOption(fd, c.solSocket, c.soKeepAlive, _number(1));
    c.setOption(fd, c.ipprotoTcp, c.tcpKeepIdle, _number(keepAlive));
  }

  static Uint8List _number(int v) =>
      Uint8List(4)..buffer.asByteData().setUint32(0, v, Endian.host);
}

/// Reads the URL. The times are in microseconds.
final class _Url {
  String host = '';
  int port = 3306;
  String? unixPath;
  String user = '';
  String password = '';
  String? database;
  int max = 100;
  int min = 10;
  int statements = 32;
  int timeout = 300 * _second;
  int? idle;
  int maxAge = 0;
  int maxAgeJitter = 0;
  int inactive = 0;
  bool reset = true;
  bool noDelay = true;
  int keepAlive = 0;
  bool foundRows = false;
  bool clearText = false;
  bool serverKill = true;
  bool secure = false;
  bool verifyCa = true;
  bool verifyName = true;
  bool publicRoots = true;
  String? caFile;

  bool _read(String url) {
    const String scheme = 'mysql://';
    if (url.length < scheme.length ||
        url.substring(0, scheme.length).toLowerCase() != scheme) {
      return false;
    }
    String rest = url.substring(scheme.length);
    int fragment = rest.indexOf('#');
    if (fragment >= 0) rest = rest.substring(0, fragment);
    String query = '';
    int question = rest.indexOf('?');
    if (question >= 0) {
      query = rest.substring(question + 1);
      rest = rest.substring(0, question);
    }
    int slash = rest.indexOf('/');
    String server = slash < 0 ? rest : rest.substring(0, slash);
    if (slash >= 0) {
      String name = _decode(rest.substring(slash + 1).split('/').first);
      if (name.isNotEmpty) database = name;
    }
    return _server(server) && _options(query);
  }

  /// `user:password@host:port`
  bool _server(String text) {
    // the last one: a password can have an @ that is not encoded
    int at = text.lastIndexOf('@');
    if (at >= 0) {
      String login = text.substring(0, at);
      int colon = login.indexOf(':');
      user = _decode(colon < 0 ? login : login.substring(0, colon));
      if (colon >= 0) password = _decode(login.substring(colon + 1));
    }
    Match? m = _hostAndPort.firstMatch(text.substring(at + 1));
    if (m == null) return false;
    String? v6 = m[1];
    if (v6 != null) {
      InternetAddress? address = InternetAddress.tryParse(v6);
      if (address?.type != InternetAddressType.IPv6) return false;
      host = v6;
    } else {
      host = m[2]!;
    }
    String number = m[3] ?? '';
    if (number.isNotEmpty) port = int.tryParse(number) ?? -1;
    return port >= 0 && port <= 0xFFFF;
  }

  static final RegExp _hostAndPort = RegExp(
    r'^(?:\[([0-9a-fA-F:.]+)\]|([^\s\x00-\x20\x7f:<>\[\]\\^|@]+))(?::(\d*))?$',
  );

  bool _options(String query) {
    int? waitTimeout;
    for (String pair in query.split('&')) {
      if (pair.isEmpty) continue;
      int equals = pair.indexOf('=');
      String name = _decode(
        equals < 0 ? pair : pair.substring(0, equals),
        form: true,
      );
      String value = equals < 0
          ? ''
          : _decode(pair.substring(equals + 1), form: true);
      bool? flag = value == 'true' ? true : (value == 'false' ? false : null);
      int? number = _digits.hasMatch(value) ? int.tryParse(value) : null;
      switch (name) {
        case 'socket':
          unixPath = value;
        case 'ssl_ca':
          caFile = value;
        case 'compression': // of older versions, not used
          break;
        case 'require_ssl' when flag != null:
          secure = flag;
        case 'verify_ca' when flag != null:
          verifyCa = flag;
        case 'verify_identity' when flag != null:
          verifyName = flag;
        case 'built_in_roots' when flag != null:
          publicRoots = flag;
        case 'client_found_rows' when flag != null:
          foundRows = flag;
        case 'tcp_nodelay' when flag != null:
          noDelay = flag;
        case 'enable_cleartext_plugin' when flag != null:
          clearText = flag;
        case 'reset_connection' when flag != null:
          reset = flag;
        case 'server_kill' when flag != null:
          serverKill = flag;
        case 'prefer_socket' || 'secure_auth' when flag != null: // not used
          break;
        case 'pool_min' when number != null:
          min = number;
        case 'pool_max' when number != null:
          max = number;
        case 'stmt_cache_size' when number != null:
          statements = number;
        case 'conn_ttl' when number != null:
          idle = _limit(number);
        case 'wait_timeout' when number != null:
          waitTimeout = _limit(number);
        case 'abs_conn_ttl' when number != null:
          maxAge = _limit(number);
        case 'abs_conn_ttl_jitter' when number != null:
          maxAgeJitter = _micros(number, _second);
        case 'inactive_connection_ttl' when number != null:
          inactive = _micros(number, _second);
        case 'tcp_keepalive' when number != null:
          // the OS counts in seconds
          keepAlive = (_micros(number, 1000) / _second).ceil();
        case 'request_timeout_ms' when number != null:
          timeout = _micros(number < 1 ? 1 : number, 1000);
        // not used
        case 'ttl_check_interval' || 'max_allowed_packet' when number != null:
          break;
        default:
          return false;
      }
    }
    idle ??= waitTimeout;
    return max > 0 && min <= max;
  }

  static final RegExp _digits = RegExp(r'^\d+$');

  static const int _second = 1000000;

  /// 30 years: more can overflow the clock
  static const int _most = 1000000000 * _second;

  static int _micros(int n, int unit) => n < _most ~/ unit ? n * unit : _most;

  /// The seconds of a limit. A limit of 0 seconds is over at once, but 0 is "no
  /// limit" in the settings.
  static int _limit(int seconds) =>
      seconds == 0 ? 1 : _micros(seconds, _second);

  /// [text] with its `%xx` as bytes. A `%` with no 2 hex digits after it stays,
  /// and bytes that are not UTF-8 give U+FFFD. [form]: a `+` is a space.
  static String _decode(String text, {bool form = false}) {
    if (form) text = text.replaceAll('+', ' ');
    if (!text.contains('%')) return text;
    Uint8List from = utf8.encode(text);
    BytesBuilder to = BytesBuilder();
    for (int i = 0; i < from.length; i++) {
      if (from[i] == 0x25 && i + 2 < from.length) {
        int high = _hex(from[i + 1]);
        int low = _hex(from[i + 2]);
        if (high >= 0 && low >= 0) {
          to.addByte(high << 4 | low);
          i += 2;
          continue;
        }
      }
      to.addByte(from[i]);
    }
    return utf8.decode(to.takeBytes(), allowMalformed: true);
  }

  static int _hex(int c) {
    if (c >= 0x30 && c <= 0x39) return c - 0x30;
    int letter = c | 0x20;
    return letter >= 0x61 && letter <= 0x66 ? letter - 0x57 : -1;
  }
}
