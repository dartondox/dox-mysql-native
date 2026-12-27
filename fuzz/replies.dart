import 'dart:math';
import 'dart:typed_data';

import 'src/async_fuzz_target.dart';
import 'src/fake_server.dart';
import 'src/wire.dart';

/// Bytes of a server as the answers to the requests of a connection, through
/// a socket on a loopback port: the read loop needs the socket and the poller.
/// Input: byte 0 the size of the pieces, byte 1 how many requests (bits 0 to
/// 2: 1 to 8), if the server is a MariaDB (bit 7) and if it is one that marks
/// its JSON columns (bit 6, only with bit 7), then one byte for each
/// request (see [FakeServer.run]), then the bytes of the server.
/// - Each request ends, with a result or with a `MysqlException`. No other
///   error, and none that no code catches.
/// - The bytes all at once and in pieces give the same result, for the
///   requests up to the first one that sends more than one command.
/// Before the run, seeds from real servers must give their rows.
/// The values of the rows go through the decoders of the result, so those
/// are part of the target.
class RepliesTarget extends AsyncFuzzTarget {
  RepliesTarget();

  final FakeServer server = FakeServer(greets: true);

  @override
  String get name => 'replies';

  @override
  Future<void> setUp() async {
    await server.start();
    const String marked = 'real_maria_marked';
    for (String real in <String>['real_mysql', 'real_maria', marked]) {
      server
        ..maria = real != 'real_mysql'
        ..marks = real == marked;
      await mustGive(server, 'replies/${real}_types', 3, typesRow);
      await mustGive(server, 'replies/${real}_prepared_types', 3, typesRow);
      await mustGive(server, 'replies/${real}_stream_5_rows', 3, streamRows);
    }
    await mustGive(server, 'replies/${marked}_types', 3, markedRow);
    await mustGive(server, 'replies/${marked}_prepared_types', 3, markedRow);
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
    int count = input[1] % 8 + 1;
    if (input.length < 2 + count) return;
    server
      ..maria = input[1] & 0x80 != 0
      ..marks = input[1] & 0xC0 == 0xC0;
    List<int> setup = input.sublist(2, 2 + count);
    Uint8List stream = Uint8List.sublistView(input, 2 + count);
    List<String> whole = await server.run(setup, stream, max(1, stream.length));
    List<String> parts = await server.run(setup, stream, pieceOf(input));
    // The bytes of this server do not wait for a command: in pieces, they
    // can meet other bytes. So the compare stops at the first request that
    // sends a command after an answer: a stream or a prepared statement
    // (its own result is still the same), or a transaction (its steps come
    // from the app, so it is not compared).
    int compared = count;
    for (int i = 0; i < count && compared == count; i++) {
      if (setup[i] & (2 | 4) != 0) compared = i + 1;
      if (setup[i] & 32 != 0) compared = i;
    }
    same(whole, parts, compared);
  }
}

Future<void> main(List<String> args) => RepliesTarget().run(args);
