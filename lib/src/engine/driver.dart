import 'dart:io' show TlsException, stderr;
import 'dart:typed_data';

import 'package:dox_convert/dox_convert.dart';
import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/pool.dart';
import 'package:dox_io/tls.dart';
import 'package:dox_mysql_native/src/engine/connection.dart';
import 'package:dox_mysql_native/src/engine/kill.dart';
import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/relay.dart';
import 'package:dox_mysql_native/src/engine/request.dart';
import 'package:dox_mysql_native/src/engine/server_name.dart';
import 'package:dox_mysql_native/src/engine/sql.dart';
import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:dox_mysql_native/src/exceptions.dart';

/// all MySQL work of this isolate
final Engine mysql = Engine(const MysqlDriver());

/// What the pools of dox_io must know of MySQL.
final class MysqlDriver extends PoolDriver {
  const MysqlDriver();

  @override
  String get name => 'dox_mysql_native';

  @override
  String get variable => 'DOX_MY1_KEEPER';

  @override
  PoolSettings parse(String key) => MysqlSettings.parse(key)!;

  /// Throws an [ArgumentError] when TLS can not work, eg. for a bad `ssl_ca`.
  @override
  void check(PoolSettings settings) {
    if (!settings.usesTls) return;
    try {
      Tls.ensureLibrary();
      String? path = (settings as MysqlSettings).caFile;
      if (!settings.checksTls && path == null) return;
      TlsContext context = TlsContext();
      try {
        // not used without checks, but a wrong path is still an error
        settings.checksTls
            ? trust(context, settings)
            : Ssl.trustFile(context, path!, 'ssl_ca');
      } finally {
        context.close();
      }
    } on TlsException catch (e) {
      throw badConfig('TLS: ${Ssl.textOf(e)}');
    }
  }

  static ArgumentError badConfig(String why) =>
      ArgumentError('dox_mysql_native: bad connection config: $why');

  /// The Mozilla roots (unless `built_in_roots=false`) and the certificates of
  /// the `ssl_ca` file.
  @override
  void trust(TlsContext context, covariant MysqlSettings settings) {
    String? path = settings.caFile;
    if (settings.publicRoots) {
      context.trustBundled();
    } else if (path == null && !settings.verifyName) {
      throw const TlsException(
        'no root certificate to trust. Set ssl_ca, turn on built_in_roots, or '
        'set verify_ca=false',
      );
    }
    if (path != null) Ssl.trustFile(context, path, 'ssl_ca');
  }

  @override
  PoolConnection connection(Pool pool, int slot, int? born, int last) =>
      MysqlConnection(pool, slot, born, last);

  @override
  PoolRequest relay(
    Asker asker,
    int kind,
    Uint8List statement,
    Uint8List? binary,
    Uint8List? tail,
    List<Object?> extra,
  ) => MysqlRelay(
    asker,
    kind,
    Sql.of(utf8.decode(statement)),
    count: extra[0]! as int,
    wantsRows: extra[1]! as bool,
    // see [MysqlStop.extra]
    chunk: extra.length > 2 ? extra[2]! as int : null,
  )..tail = tail;

  @override
  PoolRequest rollback() => MysqlRequest.step(PoolRequest.isRollback, null);

  /// The keys of the pools with a warning.
  static final Set<String> _warned = <String>{};

  @override
  Future<Stopped> stop(StopJob job) async {
    MysqlSettings settings = job.settings as MysqlSettings;
    if (!settings.serverKill) return Stopped.never;
    if (settings.unixPath == null && KillKey.name(job.key).isEmpty) {
      // eg. an old server has no name: this is so for each cancel
      if (_warned.add(settings.key)) {
        _warn('the server of the connection is not known (said once per pool)');
      }
      return Stopped.never;
    }
    return Kill.send(job, _warn);
  }

  /// Says [text] on stderr. When nobody reads that any more, the write is an
  /// error of [Stdout.done], and one that nobody hears would end the app.
  static void warn(String text) {
    stderr
      ..done.ignore()
      ..writeln('[mysql] warning: $text');
  }

  static void _warn(String why) => warn(
    'KILL of a cancelled or timed out query failed, it may '
    'still run on the server: $why',
  );

  /// COM_QUIT
  @override
  Uint8List get goodbye =>
      Uint8List.fromList(const <int>[1, 0, 0, 0, Com.quit]);

  @override
  MysqlException error(String text) => MysqlException(text);

  @override
  MysqlException cancelled() => MysqlQueryCancelledException();

  @override
  MysqlException hungUp() =>
      MysqlException('dox_mysql_native: the server closed the connection');

  @override
  MysqlException talkError(int error) => MysqlException(
    'dox_mysql_native: error on the connection to the server: '
    '${c.errorText(error)}',
  );
}
