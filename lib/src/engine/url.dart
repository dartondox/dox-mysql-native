import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

/// What a `mysql://user:password@host:port/database?options` URL says.
final class MysqlSettings {
  MysqlSettings._(this.key);

  /// Reads [url]. Null: not a mysql:// URL, an unknown option or a bad value.
  static MysqlSettings? parse(String url) {
    MysqlSettings settings = MysqlSettings._(url);
    return settings._read(url) ? settings : null;
  }

  /// the URL: the same one shares a pool
  final String key;

  String host = '';
  int port = 3306;

  /// a Unix socket file instead of TCP
  String? unixPath;
  String user = '';
  String password = '';

  /// null: none
  String? database;

  /// the most connections
  int max = 100;

  /// More free connections than this close after [inactive].
  int min = 10;
  int statements = 32;

  /// the longest wait for one request
  Duration timeout = const Duration(seconds: 300);

  /// A connection that was free for this long is closed, not used. Null: no
  /// limit.
  Duration? idle;

  /// A connection older than this, plus a random part of [maxAgeJitter], is
  /// closed once it is free. Null: no limit.
  Duration? maxAge;
  Duration maxAgeJitter = Duration.zero;

  /// How long a connection over [min] can be free. Zero: no limit.
  Duration inactive = Duration.zero;

  /// COM_RESET_CONNECTION when a connection has no request left
  bool reset = true;
  bool noDelay = true;
  Duration? keepAlive;
  bool foundRows = false;

  /// a server can ask for the password in clear text
  bool clearText = false;

  /// stop a cancelled or timed out query on the server with KILL
  bool serverKill = true;

  bool secure = false;
  bool verifyCa = true;
  bool verifyName = true;
  bool publicRoots = true;

  /// a PEM file with more CA certificates to trust
  String? caFile;

  /// TLS is only for TCP.
  bool get usesTls => secure && unixPath == null;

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
    Duration? waitTimeout;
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
          idle = _seconds(number);
        case 'wait_timeout' when number != null:
          waitTimeout = _seconds(number);
        case 'abs_conn_ttl' when number != null:
          maxAge = _seconds(number);
        case 'abs_conn_ttl_jitter' when number != null:
          maxAgeJitter = _seconds(number);
        case 'inactive_connection_ttl' when number != null:
          inactive = _seconds(number);
        case 'tcp_keepalive' when number != null:
          keepAlive = _millis(number);
        case 'request_timeout_ms' when number != null:
          timeout = _millis(number < 1 ? 1 : number);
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

  /// 30 years: a bigger number can overflow the clock
  static const int _mostSeconds = 1000000000;

  static Duration _seconds(int n) =>
      Duration(seconds: n < _mostSeconds ? n : _mostSeconds);

  static Duration _millis(int n) =>
      Duration(milliseconds: n < _mostSeconds * 1000 ? n : _mostSeconds * 1000);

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
