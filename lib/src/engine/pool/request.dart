import 'dart:typed_data';

/// Something that waits for the server: a request of the app, or a command of
/// the driver itself.
abstract base class PoolRequest {
  /// when it came
  int at = 0;

  /// the next one on the same connection
  PoolRequest? next;

  /// It starts a transaction: it needs a connection with no other request.
  bool get alone => false;

  /// The driver sent it: nobody waits for it.
  bool get isInternal => false;

  /// The encoded values, once it had to wait. See [keep].
  Uint8List? tail;

  /// It can not go to the server now: copies its encoded values out of the
  /// buffer that all requests share.
  void keep() {}

  /// The connection is gone, or the pool refuses it.
  void fail(Object error);
}
