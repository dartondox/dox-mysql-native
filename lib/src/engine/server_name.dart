import 'dart:convert';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/packets.dart';

/// Asks a server who it is, for a KILL: the number of a connection means another
/// one on another server. Behind one address can be many servers.
///
/// It reads the answer: the first value of the first row.
// ponytail: on MariaDB two servers with the same hostname, port and server_id
// look the same. Containers and hosts have their own hostname.
final class ServerName {
  /// [eofs]: see `Login.eofs`.
  ServerName({required bool eofs}) : _eofs = eofs ? 1 : 0;

  /// how many EOF packets come behind the column definitions
  final int _eofs;

  static final Uint8List _mysql = utf8.encode('SELECT @@server_uuid');
  static final Uint8List _maria = utf8.encode(
    "SELECT CONCAT_WS(':', @@hostname, @@port, @@server_id)",
  );

  static Uint8List sql({required bool maria}) => maria ? _maria : _mysql;

  /// Empty when the server does not say it.
  Uint8List value = Uint8List(0);

  /// packets before the rows that are still to come. -1: before their number.
  int _left = -1;
  bool _isRead = false;

  /// One packet in `b[at..end]`. True: it was the last one.
  bool read(Uint8List b, int at, int end) {
    if (at == end) throw badPacket();
    int first = b[at];
    if (_left > 0) {
      _left--;
      return false;
    }
    if (first == 0xFF) return true;
    if (_left < 0) {
      if (first == 0x00) return true;
      _left = Fields(b, at, end).lenenc();
      if (_left < 1 || _left > 0xFFFF) throw badPacket();
      _left += _eofs;
      return false;
    }
    if (first == 0xFE && end - at < fullPacket) return true;
    // 0xFB: NULL
    if (!_isRead && first != 0xFB) {
      value = Uint8List.fromList(Fields(b, at, end).string());
    }
    _isRead = true;
    return false;
  }
}

/// What the keeper must know to stop a query, see `PoolConnection.key`.
abstract final class KillKey {
  static Uint8List of(int thread, Uint8List name) => Uint8List(4 + name.length)
    ..buffer.asByteData().setUint32(0, thread)
    ..setAll(4, name);

  /// the number of the connection on its server
  static int thread(Uint8List key) => ByteData.sublistView(key).getUint32(0);

  /// the name of that server
  static Uint8List name(Uint8List key) => Uint8List.sublistView(key, 4);
}
