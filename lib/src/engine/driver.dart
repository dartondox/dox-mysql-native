import 'dart:convert';
import 'dart:io' show File, FileSystemException, TlsException;
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/tls.dart';
import 'package:dox_mysql_native/src/engine/pool/driver.dart';
import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

/// What the pools need to know of MySQL.
final class MysqlDriver extends PoolDriver {
  const MysqlDriver();

  @override
  String get name => 'dox_mysql_native';

  @override
  Object error(String text) => MysqlException(text);

  @override
  Object talkError(int error) => MysqlException(
    'dox_mysql_native: error on the connection to the server: '
    '${c.errorText(error)}',
  );

  /// The Mozilla roots (unless `built_in_roots=false`) and the certificates of
  /// the `ssl_ca` file.
  @override
  void trust(TlsContext context, covariant MysqlSettings settings) {
    String? path = settings.caFile;
    if (settings.publicRoots) {
      context.trustBundled();
    } else if (path == null && !settings.verifyName) {
      throw const TlsException(
        'TLS: no root certificate to trust. Set ssl_ca, turn on '
        'built_in_roots, or set verify_ca=false',
      );
    }
    if (path == null) return;
    String pem = _certificates(path);
    try {
      context.trust(ascii.encode(pem));
    } on TlsException catch (e) {
      String why = e.osError?.message.trim() ?? e.message;
      throw TlsException('TLS: ssl_ca $path has a bad certificate: $why');
    }
  }

  static const String _begin = '-----BEGIN CERTIFICATE-----';
  static const String _end = '-----END CERTIFICATE-----';

  /// Only the certificates of the file [path]: it can also have a key or text.
  static String _certificates(String path) {
    Uint8List bytes;
    try {
      bytes = File(path).readAsBytesSync();
    } on FileSystemException catch (e) {
      throw TlsException(
        'TLS: can not read ssl_ca $path: ${e.osError?.message ?? e.message}',
      );
    }
    String text = latin1.decode(bytes);
    StringBuffer out = StringBuffer();
    int at = 0;
    while ((at = text.indexOf(_begin, at)) >= 0) {
      int from = at + _begin.length;
      int to = text.indexOf(_end, from);
      try {
        if (to < 0) throw const FormatException('a certificate has no end');
        String body = text.substring(from, to).replaceAll(_space, '');
        base64.decode(body);
        out
          ..writeln(_begin)
          ..writeln(body)
          ..writeln(_end);
      } on FormatException catch (e) {
        throw TlsException(
          'TLS: ssl_ca $path is not a valid PEM file: ${e.message}',
        );
      }
      at = to;
    }
    if (out.isEmpty) throw TlsException('TLS: ssl_ca $path has no certificate');
    return out.toString();
  }

  static final RegExp _space = RegExp(r'\s');
}
