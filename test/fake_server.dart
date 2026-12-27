import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_mysql_native/src/engine/packets.dart';
import 'package:dox_mysql_native/src/engine/params.dart';

/// One packet, in parts when it is big.
Uint8List frame(int seq, List<int> payload) {
  PacketBuffer out = PacketBuffer(payload.length + 16)
    ..packet(seq, Uint8List.fromList(payload));
  return out.out.sublist(0, out.len);
}

/// a length and the bytes
List<int> lenenc(List<int> b) {
  PacketBuffer out = PacketBuffer()..lenenc(b.length);
  return <int>[...out.out.sublist(0, out.len), ...b];
}

/// a column definition. [extra]: the extra field of MariaDB.
List<int> column(String name, int type, {List<int>? extra}) => <int>[
  for (String part in <String>['def', 'db', 't', 't', name, name])
    ...lenenc(part.codeUnits),
  if (extra != null) ...lenenc(extra),
  ...<int>[0x0c, 45, 0, 0, 0, 0, 0, type, 0, 0, 0, 0, 0],
];

const List<int> ok = <int>[0, 0, 0, 2, 0, 0, 0];
const List<int> endOfRows = <int>[0xFE, 0, 0, 2, 0, 0, 0];

/// What a server with no [Caps.deprecateEof] sends behind the column
/// definitions, and in place of [endOfRows].
const List<int> eof = <int>[0xFE, 0, 0, 2, 0];

List<int> error(int code, String text) => <int>[
  ...<int>[0xFF, code & 0xFF, code >> 8],
  ...'#HY000$text'.codeUnits,
];

/// The answer with one row of one text.
List<List<int>> oneText(List<int> text, {bool eofs = false}) => <List<int>>[
  <int>[1],
  column('t', 253),
  if (eofs) eof,
  lenenc(text),
  eofs ? eof : endOfRows,
];

/// A server with no database: the test says what it answers.
final class FakeServer {
  FakeServer._(this._server);

  final ServerSocket _server;

  /// the certificate, when it has TLS
  SecurityContext? tls;
  String plugin = 'mysql_native_password';
  int caps = 0xFFFFFFFF & ~Caps.ssl;
  String version = '8.4.0';

  /// its [MariaCaps]
  int mariaCaps = 0;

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

  /// What it says for the question of the driver who it is, which is not in
  /// [commands]. Each client can get another name.
  String Function() name = () => 'one';

  /// how often it was asked
  int names = 0;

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
          ...version.codeUnits,
          ...<int>[0, 7, 0, 0, 0],
          ...'abcdefgh'.codeUnits,
          ...<int>[0, caps & 0xFF, caps >> 8 & 0xFF, 45, 2, 0],
          ...<int>[caps >> 16 & 0xFF, caps >> 24 & 0xFF, 21],
          ...Uint8List(6),
          ...<int>[mariaCaps, 0, 0, 0],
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
        String text = String.fromCharCodes(payload);
        if (text.contains('@@server_')) {
          names++;
          bool eofs = caps & Caps.deprecateEof == 0;
          client.answer(oneText(name().codeUnits, eofs: eofs));
          continue;
        }
        commands.add(text);
        if (payload[0] == Com.quit) return client.close();
        if (payload[0] == Com.close) continue;
        List<List<int>>? answer = onCommand(payload[0], payload);
        client.isHeld = answer == null;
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
      // The client left. A server at work does not see that.
      if (!client.isHeld) client.close();
    }
  }
}

/// The connection of one client.
final class FakeClient {
  FakeClient(this.socket) {
    _listen();
  }

  Socket socket;

  /// its last command has no answer
  bool isHeld = false;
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

  /// The answer to a command.
  void answer(List<List<int>> packets) {
    for (int i = 0; i < packets.length; i++) {
      socket.add(frame(i + 1, packets[i]));
    }
  }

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

/// Between the driver and a real server, with no TLS. It writes down when each
/// connection opens and ends at the server, so a moment with too many can not be
/// missed.
final class CountingProxy {
  CountingProxy._(this._server, this._host, this._to) {
    _server.listen(_forward);
  }

  final ServerSocket _server;
  final String _host;
  final int _to;

  /// in their order: a connection, and if it opened
  final List<(Object, bool)> _changes = <(Object, bool)>[];

  /// the ones that sent a KILL: they are not of the pool
  final Set<Object> _kills = <Object>{};

  int get port => _server.port;

  int get kills => _kills.length;

  /// all connections of the pool
  int get all =>
      _changes.where(((Object, bool) c) => c.$2).length - _kills.length;

  int get open =>
      _changes.fold(0, (int n, (Object, bool) c) => n + (c.$2 ? 1 : -1));

  /// The most connections of the pool at one time.
  int get most {
    int now = 0;
    int most = 0;
    for (var (Object client, bool opens) in _changes) {
      if (_kills.contains(client)) continue;
      now += opens ? 1 : -1;
      if (now > most) most = now;
    }
    return most;
  }

  static Future<CountingProxy> start(String host, int to) async =>
      CountingProxy._(await ServerSocket.bind('127.0.0.1', 0), host, to);

  Future<void> stop() => _server.close();

  Future<void> _forward(Socket client) async {
    client
      ..setOption(SocketOption.tcpNoDelay, true)
      ..done.ignore();
    Socket server = await Socket.connect(_host, _to);
    _changes.add((client, true));
    server
      ..setOption(SocketOption.tcpNoDelay, true)
      ..done.ignore();
    client.listen(
      (Uint8List b) {
        if (String.fromCharCodes(b).contains('\x03KILL ')) _kills.add(client);
        server.add(b);
      },
      onError: (Object _) {},
      onDone: server.close,
    );
    server.listen(
      client.add,
      onError: (Object _) {},
      onDone: () {
        // before the driver can see it
        _changes.add((client, false));
        client.destroy();
        server.destroy();
      },
    );
  }
}
