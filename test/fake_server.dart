import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';

/// One packet, in parts when it is big.
Uint8List frame(int seq, List<int> payload) {
  OutBuffer out = OutBuffer(payload.length + 16)
    ..packet(seq, Uint8List.fromList(payload));
  return out.out.sublist(0, out.len);
}

/// a length and the bytes
List<int> lenenc(List<int> b) {
  OutBuffer out = OutBuffer()..lenenc(b.length);
  return <int>[...out.out.sublist(0, out.len), ...b];
}

/// a column definition
List<int> column(String name, int type) => <int>[
  for (String part in <String>['def', 'db', 't', 't', name, name])
    ...lenenc(part.codeUnits),
  ...<int>[0x0c, 45, 0, 0, 0, 0, 0, type, 0, 0, 0, 0, 0],
];

const List<int> ok = <int>[0, 0, 0, 2, 0, 0, 0];
const List<int> endOfRows = <int>[0xFE, 0, 0, 2, 0, 0, 0];

List<int> error(int code, String text) => <int>[
  ...<int>[0xFF, code & 0xFF, code >> 8],
  ...'#HY000$text'.codeUnits,
];

/// The answer with one row of one text.
List<List<int>> oneText(List<int> text) => <List<int>>[
  <int>[1],
  column('t', 253),
  lenenc(text),
  endOfRows,
];

/// A server with no database: the test says what it answers.
final class FakeServer {
  FakeServer._(this._server);

  final ServerSocket _server;

  /// the certificate, when it has TLS
  SecurityContext? tls;
  String plugin = 'mysql_native_password';
  int caps = 0xFFFFFFFF & ~Caps.ssl;

  /// bytes right behind the greeting
  List<int> behindGreeting = const <int>[];

  /// The login after the first answer of the client. It returns true to go on
  /// with commands.
  Future<bool> Function(FakeClient client, Uint8List login) onLogin =
      (FakeClient client, Uint8List login) async {
        client.send(ok);
        return true;
      };

  /// The packets for one command. Null: no answer.
  List<List<int>>? Function(int command, Uint8List payload) onCommand = (
    int command,
    Uint8List payload,
  ) => <List<int>>[ok];

  /// Changes the bytes of an answer. An empty list closes the connection.
  List<int> Function(Uint8List wire) onWire = (Uint8List wire) => wire;

  /// the commands of all clients: the byte and the rest as text
  final List<String> commands = <String>[];

  final List<FakeClient> clients = <FakeClient>[];

  int get port => _server.port;

  static Future<FakeServer> start([Object address = '127.0.0.1']) async {
    FakeServer server = FakeServer._(await ServerSocket.bind(address, 0));
    server._server.listen((Socket socket) => server._serve(socket));
    return server;
  }

  Future<void> close() async {
    for (FakeClient client in clients) {
      client.close();
    }
    await _server.close();
  }

  Future<void> _serve(Socket socket) async {
    FakeClient client = FakeClient(socket);
    clients.add(client);
    int caps = tls == null ? this.caps : this.caps | Caps.ssl;
    try {
      socket.add(<int>[
        ...frame(0, <int>[
          10,
          ...'8.4.0'.codeUnits,
          ...<int>[0, 7, 0, 0, 0],
          ...'abcdefgh'.codeUnits,
          ...<int>[0, caps & 0xFF, caps >> 8 & 0xFF, 45, 2, 0],
          ...<int>[caps >> 16 & 0xFF, caps >> 24 & 0xFF, 21],
          ...Uint8List(10),
          ...'ijklmnopqrst'.codeUnits,
          0,
          ...plugin.codeUnits,
          0,
        ]),
        ...behindGreeting,
      ]);
      Uint8List login = await client.next();
      if (tls != null) {
        if (login.length != 32) throw StateError('no request for TLS');
        await client.secure(tls!);
        login = await client.next();
      }
      if (!await onLogin(client, login)) return;
      while (true) {
        Uint8List payload = await client.next();
        commands.add(String.fromCharCodes(payload));
        if (payload[0] == Com.quit) return client.close();
        if (payload[0] == Com.close) continue;
        List<List<int>>? answer = onCommand(payload[0], payload);
        if (answer == null) continue;
        BytesBuilder wire = BytesBuilder();
        for (int i = 0; i < answer.length; i++) {
          wire.add(frame(i + 1, answer[i]));
        }
        List<int> changed = onWire(wire.takeBytes());
        client.socket.add(changed);
        await client.socket.flush();
        if (changed.isEmpty) return client.close();
      }
    } on Object {
      client.close(); // the client left
    }
  }
}

/// The connection of one client.
final class FakeClient {
  FakeClient(this.socket) {
    _listen();
  }

  Socket socket;
  StreamSubscription<Uint8List>? _reads;
  final BytesBuilder _bytes = BytesBuilder();
  Completer<void>? _more;
  bool _ended = false;
  int _seq = 0;

  void _listen() {
    socket.done.then((_) {}, onError: (Object _) {});
    _reads = socket.listen(
      (Uint8List data) {
        _bytes.add(data);
        _wake();
      },
      onDone: _end,
      onError: (Object _) => _end(),
    );
  }

  void _end() {
    _ended = true;
    _wake();
  }

  void _wake() {
    _more?.complete();
    _more = null;
  }

  /// The next payload.
  Future<Uint8List> next() async {
    Packets packets = Packets();
    while (true) {
      Uint8List b = _bytes.toBytes();
      if (packets.read(b, 0, b.length)) {
        _bytes
          ..clear()
          ..add(b.sublist(packets.next));
        _seq = packets.seq;
        return b.sublist(packets.start, packets.end);
      }
      if (_ended) throw StateError('closed');
      await (_more = Completer<void>()).future;
    }
  }

  void send(List<int> payload) => socket.add(frame(++_seq, payload));

  Future<void> secure(SecurityContext context) async {
    Uint8List early = _bytes.takeBytes();
    _reads!.pause();
    socket = await SecureSocket.secureServer(
      socket,
      context,
      bufferedData: early,
    );
    _listen();
  }

  void close() => socket.destroy();
}
