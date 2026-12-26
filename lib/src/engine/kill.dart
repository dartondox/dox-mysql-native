import 'dart:math';
import 'dart:typed_data';

import 'package:dox_io/pool.dart';
import 'package:dox_mysql_native/src/engine/login.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/server_name.dart';
import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

/// Stops the query of a [StopJob] with a KILL, on a connection of its own. In
/// the keeper.
///
/// A thread id says nothing on another server, and one address can have many
/// servers behind it (eg. a load balancer). So the KILL goes only to a server
/// with the same name.
final class Kill {
  Kill._(this._job, this._settings, this._side);

  final StopJob _job;
  final MysqlSettings _settings;
  final SideConnection _side;

  /// The most bytes that the server needs for all its answers. More is an
  /// error: they could come without an end.
  static const int _most = 1 << 16;

  /// The server knows no such connection: it is gone already.
  static const int _noThread = 1094;

  /// The server can have the KILL.
  bool _isSent = false;

  /// [Stopped.surely], or what it is instead after a call of [warn] with the
  /// reason.
  static Future<Stopped> send(
    StopJob job,
    void Function(String why) warn,
  ) async {
    SideConnection? side;
    Kill? kill;
    try {
      side = await job.connect();
      kill = Kill._(job, job.settings as MysqlSettings, side);
      await kill._run();
      return Stopped.surely;
    } on Object catch (e) {
      Object error = e is Broken ? e.error : e;
      warn(error is MysqlException ? error.message : '$error');
      return kill != null && kill._isSent ? Stopped.unknown : Stopped.never;
    } finally {
      side?.close();
    }
  }

  Future<void> _run() async {
    Login login = _settings.login();
    await _enter(login);
    int thread = KillKey.thread(_job.key);
    // a Unix socket has one server
    if (_settings.unixPath == null) await _check(maria: login.maria);
    _isSent = true;
    await _command('${_job.gone ? 'KILL' : 'KILL QUERY'} $thread'.codeUnits);
    Uint8List answer = await _next();
    if (answer.isEmpty) throw badPacket();
    if (answer[0] == 0xFF) {
      MysqlException error = errorOf(answer, 0, answer.length);
      if (error.code != _noThread) {
        // refused
        _isSent = false;
        throw error;
      }
    }
    try {
      await _packet(0, Uint8List.fromList(const <int>[Com.quit]));
    } on Broken {
      // it worked already
    }
  }

  Future<void> _enter(Login login) async {
    bool tls = _settings.usesTls;
    login.greet(await _next(), tls: tls);
    if (tls) {
      if (_at < _bytes.length) throw Login.early();
      await _packet(_packets.seq + 1, login.sslRequest);
      await _side.secure();
    }
    // the request for TLS has a number too
    await _packet(_packets.seq + (tls ? 2 : 1), login.response);
    bool safe = tls || _settings.unixPath != null;
    while (true) {
      Uint8List? answer = login.answer(await _next(), safe: safe);
      if (answer != null) await _packet(_packets.seq + 1, answer);
      if (login.ready) return;
    }
  }

  Future<void> _check({required bool maria}) async {
    ServerName name = ServerName();
    await _command(ServerName.sql(maria: maria));
    Uint8List packet;
    do {
      packet = await _next();
    } while (!name.read(packet, 0, packet.length));
    if (name.value.isEmpty) {
      throw MysqlException(
        'could not read the server name, so no KILL was sent',
      );
    }
    if (_isSame(name.value, KillKey.name(_job.key))) return;
    throw MysqlException(
      'the kill connection reached another server, so no KILL was sent',
    );
  }

  static bool _isSame(Uint8List a, Uint8List b) {
    if (a.length != b.length) return false;
    for (int i = 0; i < a.length; i++) {
      if (a[i] != b[i]) return false;
    }
    return true;
  }

  Future<void> _command(List<int> sql) =>
      _packet(0, Uint8List.fromList(<int>[Com.query, ...sql]));

  Future<void> _packet(int seq, Uint8List payload) {
    PacketBuffer out = PacketBuffer(max(64, payload.length + 8))
      ..packet(seq & 0xFF, payload);
    return _side.send(out.take());
  }

  final Packets _packets = Packets();

  /// what came, and where the next packet starts in it
  Uint8List _bytes = Uint8List(0);
  int _at = 0;
  int _count = 0;

  /// The next payload.
  Future<Uint8List> _next() async {
    while (!_packets.read(_bytes, _at, _bytes.length)) {
      Uint8List more = await _side.receive();
      _count += more.length;
      if (_count > _most) throw badPacket();
      _bytes = Uint8List.fromList(<int>[..._bytes.skip(_at), ...more]);
      _at = 0;
    }
    _at = _packets.next;
    return _bytes.sublist(_packets.start, _packets.end);
  }
}
