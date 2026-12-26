import 'dart:async';
import 'dart:collection';
import 'dart:io'
    show InternetAddress, InternetAddressType, OSError, TlsException;
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/tls.dart';
import 'package:dox_mysql_native/src/engine/params.dart';
import 'package:dox_mysql_native/src/engine/pool/driver.dart';
import 'package:dox_mysql_native/src/engine/pool/engine.dart';
import 'package:dox_mysql_native/src/engine/pool/request.dart';
import 'package:dox_mysql_native/src/engine/pool/secure.dart';

/// One connection to the server: its socket, its TLS, its buffers and the
/// requests on it. A driver adds the protocol.
///
/// The buffer that it extends has the bytes for the server. [Engine.touch]
/// sends them at the end of the turn, so the requests of one turn go out with
/// one send.
abstract base class PoolConnection extends OutBuffer {
  PoolConnection(this.pool);

  // The steps, in their order.
  static const int fresh = 0;
  static const int dialing = 1;
  static const int shaking = 2;
  static const int login = 3;
  static const int ready = 4;
  static const int closed = 5;

  final Pool pool;
  int state = fresh;

  int _fd = -1;

  /// see `Poller.newUse`
  int use = 0;
  List<InternetAddress> _addresses = const <InternetAddress>[];
  int _address = 0;

  /// null: plain text
  Secure? _tls;

  /// the id of the transaction that owns it, or 0
  int tx = 0;

  /// The end of its transaction is on the way: it is not free yet.
  bool ending = false;

  /// in the list of connections to flush
  bool dirty = false;

  /// requests of the app with no answer
  int load = 0;

  int _born = 0;
  int _maxAge = 0;

  /// the time of the last answer
  int _last = 0;

  // ---- the protocol of the driver ----

  /// The connect is done. The state is [login].
  void connected() {}

  /// After [startTls]: the handshake is done.
  void secured();

  /// Reads the whole messages in [b] from [at] to [end], and returns where the
  /// first one starts that is not all there. Throws [Broken].
  int read(Uint8List b, ByteData d, int at, int end);

  /// The size of the message at [at], as far as it is known.
  int needOf(Uint8List b, int at, int end);

  /// Writes [request] to the buffer, or keeps it until it can go.
  void write(PoolRequest request);

  /// It has no request and no transaction now.
  void freed() {}

  /// Its transaction had no request for too long: ends it. The answer sets
  /// [ending] to false.
  void rollback();

  /// The last bytes before a close that is no error. Null: none.
  Uint8List? get goodbye => null;

  /// It is closed: fails the requests that only the driver knows of.
  void dropped(Object error) {}

  // ---- requests ----

  /// the requests that the server works on, the first one next
  PoolRequest? _first;
  PoolRequest? _newest;

  /// the ones that wait for the login
  final Queue<PoolRequest> _early = Queue<PoolRequest>();

  PoolRequest? get first => _first;

  /// Others can use it.
  bool get isShared => tx == 0 && !ending;

  /// Nothing is on the way.
  bool get isFree => state == ready && load == 0 && _first == null && isShared;

  /// Takes a request of the app.
  void take(PoolRequest request) {
    load++;
    if (state == ready) {
      write(request);
    } else {
      request.keep();
      _early.add(request);
    }
    Engine.instance.touch(this);
  }

  /// The server will answer [request] after the ones before it.
  void expect(PoolRequest request) {
    request.next = null;
    PoolRequest? last = _newest;
    if (last == null) {
      _first = request;
    } else {
      last.next = request;
    }
    _newest = request;
    Engine.instance.touch(this);
  }

  /// The answer of [first] is all there.
  void answered() {
    PoolRequest request = _first!;
    _first = request.next;
    if (_first == null) _newest = null;
    request.next = null;
    if (!request.isInternal) left();
  }

  /// A request of the app got its answer, or an error.
  void left() {
    load--;
    Engine.instance.less();
  }

  /// The login is done.
  void loggedIn() {
    state = ready;
    _last = Engine.instance.now;
    while (_early.isNotEmpty) {
      write(_early.removeFirst());
    }
  }

  // ---- connect ----

  void _open() {
    PoolSettings settings = pool.settings;
    _born = Engine.instance.now;
    int jitter = settings.maxAgeJitter;
    if (settings.maxAge != 0) {
      _maxAge = settings.maxAge + (Random().nextDouble() * jitter).floor();
    }
    state = dialing;
    String? path = settings.unixPath;
    if (path != null) {
      if (c.isWindows) {
        return lost(pool.error('no Unix sockets on this system: $path'));
      }
      _addresses = <InternetAddress>[
        InternetAddress(path, type: InternetAddressType.unix),
      ];
      return _dial('no address');
    }
    InternetAddress? address = InternetAddress.tryParse(settings.host);
    if (address != null) {
      _addresses = <InternetAddress>[address];
      return _dial('no address');
    }
    // not in the zone of the app
    Zone.root.run(() => pool.lookup().then(_found, onError: _notFound));
  }

  void _found(List<InternetAddress> addresses) {
    if (state != dialing) return;
    _addresses = addresses;
    _dial('no address');
  }

  void _notFound(Object _) {
    pool.forgetAddresses();
    lost(pool.error('can not find the host ${pool.settings.host}'));
  }

  /// Starts a connect to the next address. [why]: what the last one said.
  void _dial(Object why) {
    while (_address < _addresses.length) {
      InternetAddress address = _addresses[_address++];
      bool unix = address.type == InternetAddressType.unix;
      Uint8List name;
      try {
        name = c.SocketAddress.encode(address, pool.settings.port);
      } on OSError catch (e) {
        why = e.message;
        continue;
      }
      int fd = unix
          ? c.streamSocket(c.afUnix)
          : c.dialSocket(address.rawAddress);
      if (fd < 0) {
        why = c.errorText(c.callError());
        continue;
      }
      if (!unix) pool.settings.tune(fd);
      int error = c.connectTo(fd, name);
      if (error != 0) {
        why = c.errorText(error);
        c.closeSocket(fd);
        continue;
      }
      _fd = fd;
      Engine.instance.add(this, fd);
      return;
    }
    // the name can have another address by now
    pool.forgetAddresses();
    lost(pool.driver.error(pool.settings.connectError(why)));
  }

  void _dialed(int events) {
    int error = c.socketError(_fd);
    int up = error != 0 ? -1 : c.dialState(_fd, events);
    if (up == 0) return;
    if (up < 0) {
      _closeSocket();
      return _dial(error != 0 ? c.errorText(error) : 'the connect failed');
    }
    state = login;
    Engine.instance.poller.set(_fd, c.epollIn, use: use);
    connected();
    // the server can be the first one to talk
    if (state == login) _receive();
  }

  void _closeSocket() {
    if (_fd < 0) return;
    Engine.instance.conns.remove(_fd);
    c.closeSocket(_fd);
    _fd = -1;
  }

  // ---- TLS ----

  /// Sends what is in the buffer in plain text, then starts the handshake.
  void startTls() {
    // a new socket has room for the few bytes of a request for TLS
    if (c.sendPartAt(_fd, out, 0, len) != len) {
      throw Broken(pool.driver.talkError(c.errno()));
    }
    reset();
    try {
      _tls = Secure(pool.driver, pool.newTls(), _fd);
    } on TlsException catch (e) {
      throw Broken(pool.driver.error(pool.settings.tlsError(e.message)));
    }
    state = shaking;
    _shake();
  }

  void _shake() {
    Secure secure = _tls!;
    Tls tls = secure.tls;
    while (true) {
      switch (secure.shake()) {
        case Tls.wait:
          // some records can wait for the socket
          return Engine.instance.touch(this);
        case Tls.ask when !pool.settings.checksTls:
          tls.accept(true);
          secure.judged();
        case Tls.ask:
          int error = tls.verifyError;
          _noTls(Secure.why(error, 'bad certificate ($error)'));
        case Tls.evaluate:
          tls.evaluated().then(_judged, onError: _notJudged);
          return;
        case Tls.closed:
          _noTls('connection closed');
        case Tls.failed:
          _noTls(Secure.why(tls.verifyError, tls.failure.message));
        default:
          state = login;
          secured();
          return Engine.instance.touch(this);
      }
    }
  }

  Never _noTls(Object why) =>
      throw Broken(pool.driver.error(pool.settings.tlsError(why)));

  /// The system checked the certificate.
  void _judged(int error) {
    if (state != shaking) return;
    try {
      if (error != 0) _noTls(Secure.why(error, 'bad certificate ($error)'));
      Secure secure = _tls!;
      secure.tls.judge(0);
      secure.judged();
      _shake();
      // no event says that it has more
      if (state == login && secure.pending) _receive();
    } on Broken catch (e) {
      lost(e.error);
    }
  }

  void _notJudged(Object error) =>
      lost(pool.driver.error(pool.settings.tlsError(error)));

  bool get isSecure => _tls != null || pool.settings.unixPath != null;

  // ---- send ----

  /// how many bytes of the buffer the socket has
  int _sent = 0;

  /// the socket is full: the poller tells when it is not
  bool _blocked = false;

  /// Sends the buffer. What the socket does not take goes when it is writable.
  void flush() {
    if (state == fresh) return _open();
    if (state == dialing || state == closed) return;
    bool sent;
    try {
      Secure? tls = _tls;
      sent = tls == null ? _flushPlain() : _flushTls(tls);
    } on Broken catch (e) {
      return lost(e.error);
    }
    if (sent == _blocked) {
      _blocked = !sent;
      int events = sent ? c.epollIn : c.epollIn | c.epollOut;
      Engine.instance.poller.set(_fd, events, use: use);
    }
  }

  /// False: the socket is full.
  bool _flushPlain() {
    while (_sent < len) {
      int count = c.sendPartAt(_fd, out, _sent, len - _sent);
      if (count < 0) {
        int error = c.errno();
        if (c.isWait(error)) break;
        throw Broken(pool.driver.talkError(error));
      }
      _sent += count;
    }
    if (_sent == len) {
      _sent = 0;
      reset();
      return true;
    }
    if (_sent * 2 > len) {
      // the bytes that are gone do not stay in the buffer for ever
      out.setRange(0, len - _sent, out, _sent);
      len -= _sent;
      _sent = 0;
    }
    return false;
  }

  bool _flushTls(Secure tls) {
    if (!tls.send()) return false;
    if (len == 0 || state == shaking) return true;
    tls.write(Uint8List.sublistView(out, 0, len));
    reset();
    return tls.send();
  }

  // ---- receive ----

  /// The start of a message whose rest is not there yet. A small one goes to
  /// the start of the shared buffer for the next read. A big one ([_isBig]) is
  /// read right into this buffer.
  Uint8List _kept = Uint8List(0);
  int _keptLen = 0;
  bool _isBig = false;

  /// A longer message gets its own buffer.
  static const int _smallMax = 1 << 14;

  /// The first size of that buffer. The server says the length, so more memory
  /// comes only when the bytes are there.
  static const int _bigSize = 1 << 17;

  /// Reads of one connection in one tick, so the others get their turn.
  static const int _maxReads = 16;

  void onEvents(int events) {
    if (state == dialing) return _dialed(events);
    if (state == shaking) {
      _shake();
      if (state != login || !_tls!.pending) return;
      return _receive();
    }
    if (events & ~c.epollOut != 0) _receive();
    if (events & c.epollOut != 0) flush();
  }

  void _receive() {
    Engine engine = Engine.instance;
    Secure? tls = _tls;
    int filled = _keptLen;
    Uint8List b;
    if (_isBig) {
      b = _kept;
    } else {
      b = engine.buffer;
      b.setRange(0, filled, _kept);
      _keptLen = 0;
    }
    ByteData d = _isBig ? ByteData.sublistView(b) : engine.data;
    _last = engine.now;
    // no event says that TLS has more, so it goes on until it has none
    for (int i = 0; i < _maxReads || tls != null && tls.pending; i++) {
      int room = b.length - filled;
      int count = tls == null
          ? c.recvAt(_fd, b, filled, room)
          : tls.recv(Uint8List.sublistView(b, filled), room);
      if (count < 0) {
        if (count == Secure.wait) break;
        int error = c.errno();
        if (c.isWait(error)) break;
        return lost(pool.driver.talkError(error));
      }
      if (count == 0) {
        return lost(pool.error('the server closed the connection'));
      }
      filled += count;
      int at = read(b, d, 0, filled);
      if (state == closed || state == shaking) return;
      int rest = filled - at;
      if (rest > 0 && at > 0) b.setRange(0, rest, b, at);
      filled = rest;
      int need = rest == 0 ? 0 : needOf(b, 0, rest);
      if (need > _smallMax) {
        // room for all of it, but at most two times what is there
        if (!_isBig || filled == b.length) {
          int size = min(need, max(2 * filled, _bigSize));
          b = Uint8List(size)..setRange(0, filled, b);
          d = ByteData.sublistView(b);
          _kept = b;
          _isBig = true;
        }
      } else if (_isBig) {
        // the big message is done
        engine.buffer.setRange(0, filled, b);
        b = engine.buffer;
        d = engine.data;
        _kept = Uint8List(0);
        _isBig = false;
      }
      // a short read took all there was
      if (count < room && (tls == null || !tls.pending)) break;
    }
    _keptLen = filled;
    if (!_isBig && filled > 0) {
      if (_kept.length < filled) _kept = Uint8List(max(1024, 2 * filled));
      _kept.setRange(0, filled, b);
    }
    settled();
  }

  /// After some answers: it can be free now.
  void settled() {
    if (state != ready) return;
    if (isFree) freed();
    if (pool.closed || pool.queue.isNotEmpty) pool.settle();
    if (load == 0 && state == ready) Engine.instance.dueAt(_restDue());
  }

  // ---- the times ----

  /// When something is due while it has no request.
  int _restDue() {
    PoolSettings settings = pool.settings;
    if (tx != 0) return _last + settings.timeout;
    if (!isFree) return Engine.never;
    int due = Engine.never;
    if (_maxAge != 0) due = min(due, _born + _maxAge);
    if (settings.idle != 0) due = min(due, _last + settings.idle);
    if (settings.inactive != 0 && pool.conns.length > settings.min) {
      due = min(due, _last + settings.inactive);
    }
    return due;
  }

  /// It was free for too long, or is too old.
  bool get isStale => isFree && _restDue() <= Engine.instance.now;

  /// Looks at the times. Returns the next one that is due.
  int expire() {
    if (state == closed) return Engine.never;
    int now = Engine.instance.now;
    PoolRequest? oldest = _first ?? (_early.isEmpty ? null : _early.first);
    int due = oldest == null ? _restDue() : oldest.at + pool.settings.timeout;
    if (due > now) return due;
    if (oldest != null) {
      lost(pool.timedOut());
    } else if (tx != 0) {
      Engine.instance.forget(this);
      ending = true;
      rollback();
      return now + pool.settings.timeout;
    } else {
      close();
    }
    return Engine.never;
  }

  // ---- the end ----

  /// Closes it when it has no request.
  void close() {
    drop();
    pool.settle();
  }

  /// [close], and nothing looks at the requests that wait in the pool.
  void drop() {
    Uint8List? last = goodbye;
    if (last != null && state == ready && _tls == null && len == 0) {
      c.send(_fd, last);
    }
    _end(null);
  }

  /// The connection broke. All its requests fail with [error].
  void lost(Object error) {
    if (state == closed) return;
    _end(error);
    pool.settle();
  }

  void _end(Object? error) {
    state = closed;
    _closeSocket();
    _tls?.tls.close();
    _tls = null;
    _kept = Uint8List(0);
    Engine.instance.forget(this);
    pool.conns.remove(this);
    error ??= pool.error('the connection is closed');
    dropped(error);
    PoolRequest? request = _first;
    _first = _newest = null;
    while (request != null) {
      PoolRequest? next = request.next;
      request.next = null;
      _refuse(request, error);
      request = next;
    }
    while (_early.isNotEmpty) {
      _refuse(_early.removeFirst(), error);
    }
  }

  void _refuse(PoolRequest request, Object error) {
    request.fail(error);
    if (!request.isInternal) left();
  }
}
