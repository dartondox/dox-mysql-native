/// The local stand-in for `package:dox_io/pool.dart`: one pool per isolate,
/// with the same classes. The shared library takes its place, then this folder
/// goes away.
library;

import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/tls.dart';

/// All that makes a pool. The same settings share one pool.
///
/// A driver adds what it needs, eg. the user and the password.
abstract base class PoolSettings {
  PoolSettings({
    required this.host,
    required this.port,
    required this.max,
    required this.timeout,
    required this.maxAge,
    required this.idle,
  });

  final String host;
  final int port;

  /// the most connections, at least 1
  final int max;

  /// The longest wait of a request, in microseconds, more than 0.
  final int timeout;

  /// The most time of a connection, and the most time that it can be free, in
  /// microseconds. 0: no limit.
  final int maxAge;
  final int idle;

  /// A random part of this is added to [maxAge].
  int get maxAgeJitter => 0;

  /// The most time that a connection over [min] can be free. 0: no limit.
  int get inactive => 0;
  int get min => 0;

  /// All of it as text.
  String get key;

  /// The path of the Unix socket of the server. Null: [host] is a name or an
  /// IP address.
  String? get unixPath => null;

  /// Never on a Unix socket.
  bool get usesTls;

  /// A bad certificate ends the connection.
  bool get checksTls;

  /// The certificate can have another name than [host].
  bool get anyName => false;

  /// The text of a connection that did not work. Never with the password.
  String connectError(Object why);

  /// Of a failed TLS handshake.
  String tlsError(Object why);

  /// For the socket of a new connection, eg. its keepalive.
  void tune(int fd) {}
}

/// One driver of a database.
abstract base class PoolDriver {
  const PoolDriver();

  /// The package, for the errors.
  String get name;

  /// What the connections of a pool trust. A `TlsException` fails the pool.
  void trust(TlsContext context, PoolSettings settings);

  /// The error of the driver with [text].
  Object error(String text);

  /// A `send` or a `recv` failed with the number [error] of the OS.
  Object talkError(int error) =>
      this.error('error communicating with the server: ${c.errorText(error)}');

  /// The server sent something that is no message, or not one for now.
  Never badMessage() =>
      throw Broken(error('$name: bad message from the server'));
}

/// The connection can not go on. The engine ends it, and its requests fail with
/// [error].
final class Broken implements Exception {
  Broken(this.error);

  final Object error;
}
