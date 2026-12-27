import 'dart:math';
import 'dart:typed_data';

import 'src/async_fuzz_target.dart';
import 'src/fake_server.dart';
import 'src/wire.dart';

/// Bytes of a server from the first packet of a connection: the greeting,
/// the login (a switch of the plugin, the fast and the full way of
/// `caching_sha2_password`, the RSA key, an error), the name of the server,
/// then the first answers. Input: byte 0 the size of the pieces, byte 1 how
/// many queries wait for the login (bits 0 and 1: 1 to 3) and if the password
/// can go in clear (bit 2), then the bytes of the server. The checks are those
/// of the replies target. Before the run, seeds from real servers must log in
/// and give their rows.
// ponytail: the server does not read what the client sends, so a wrong proof
// of the password passes. test/engine/login_test.dart checks the proofs, and
// test/link_test.dart logs in to real servers.
class LoginTarget extends AsyncFuzzTarget {
  LoginTarget();

  final FakeServer server = FakeServer(greets: false);

  @override
  String get name => 'login';

  @override
  Future<void> setUp() async {
    await server.start();
    server.options = '';
    // the full login with the RSA key, the fast one, and MariaDB
    for (String real in <String>['mysql_sha2_full', 'mysql', 'maria']) {
      await mustGive(server, 'login/real_${real}_rows', 2, typesRow);
    }
    await mustGive(server, 'login/real_maria_rows', 2, markedRow);
  }

  @override
  Future<void> recover() async {
    await server.stop();
    await server.start();
  }

  @override
  List<Uint8List> get seeds => seedFiles(name);

  @override
  List<String> get words => protocolWords;

  @override
  Future<void> check(Uint8List input, Random random) async {
    if (input.length < 2) return;
    List<int> setup = List<int>.filled((input[1] & 3) % 3 + 1, 0);
    server.options = input[1] & 4 != 0 ? '&enable_cleartext_plugin=true' : '';
    Uint8List stream = Uint8List.sublistView(input, 2);
    List<String> whole = await server.run(setup, stream, max(1, stream.length));
    List<String> parts = await server.run(setup, stream, pieceOf(input));
    same(whole, parts, setup.length);
  }
}

Future<void> main(List<String> args) => LoginTarget().run(args);
