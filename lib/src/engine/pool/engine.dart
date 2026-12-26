import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:developer' show Timeline;
import 'dart:io' show InternetAddress;
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/poller.dart';
import 'package:dox_io/tls.dart';
import 'package:dox_io/waker.dart';
import 'package:dox_mysql_native/src/engine/pool/connection.dart';
import 'package:dox_mysql_native/src/engine/pool/driver.dart';
import 'package:dox_mysql_native/src/engine/pool/request.dart';

/// A pool of connections of this isolate. All that picks, opens or closes a
/// connection is here.
final class Pool {
  Pool(this.handle, this.driver, this.settings, this._connect) {
    if (!settings.usesTls) return;
    TlsContext context = _context = TlsContext()..strict();
    if (settings.checksTls) driver.trust(context, settings);
  }

  final int handle;
  final PoolDriver driver;
  final PoolSettings settings;
  final PoolConnection Function(Pool pool) _connect;
  TlsContext? _context;

  /// how many opens use it
  int users = 0;
  bool closed = false;

  /// For the driver: counts the changes of tables.
  int schema = 0;

  final List<PoolConnection> conns = <PoolConnection>[];

  /// the requests that no connection can take now
  final Queue<PoolRequest> queue = Queue<PoolRequest>();

  /// The lookup of the host. Null before the first one, and after a connect
  /// that failed: the address can be another one now.
  Future<List<InternetAddress>>? _addresses;

  Future<List<InternetAddress>> lookup() =>
      _addresses ??= InternetAddress.lookup(settings.host);

  void forgetAddresses() => _addresses = null;

  Tls newTls() {
    InternetAddress? address = InternetAddress.tryParse(settings.host);
    return Tls.client(
      _context!,
      address?.rawAddress ?? utf8.encode(settings.host),
      ip: address != null,
      asks: true,
      anyName: settings.anyName,
    );
  }

  /// The connection for a new request, or null when it must wait. [alone]: a
  /// transaction starts, it can not share a connection.
  ///
  /// One with no request, else a new one while there is room, else the one
  /// with the fewest requests.
  PoolConnection? pick(bool alone) {
    PoolConnection? best;
    int least = 0;
    for (int i = 0; i < conns.length; i++) {
      PoolConnection conn = conns[i];
      if (!conn.isShared) continue;
      int load = conn.load;
      if (load == 0 && conn.state == PoolConnection.ready) {
        if (!conn.isStale) return conn;
        conn.drop();
        i--;
      } else if (best == null || load < least) {
        best = conn;
        least = load;
      }
    }
    if (conns.length < settings.max) {
      PoolConnection conn = _connect(this);
      conns.add(conn);
      return conn;
    }
    return alone ? null : best;
  }

  /// After a connection got free or closed: the requests that wait go on.
  void settle() {
    if (closed) {
      while (queue.isNotEmpty) {
        Engine.instance.refuse(queue.removeFirst(), isClosed());
      }
      for (PoolConnection conn in conns.toList()) {
        if (conn.isFree) conn.drop();
      }
      return;
    }
    while (queue.isNotEmpty) {
      PoolConnection? conn = pick(queue.first.alone);
      if (conn == null) return;
      PoolRequest request = queue.removeFirst();
      Engine.instance
        ..dueAt(request.at + settings.timeout)
        ..give(conn, request);
    }
  }

  Object error(String text) => driver.error('${driver.name}: $text');

  Object isClosed() => driver.error('the pool is closed');

  /// The error of a request with no answer in time.
  Object timedOut() {
    int ms = settings.timeout ~/ 1000;
    return error(
      'timeout, no answer in ${ms % 1000 == 0 ? '${ms ~/ 1000} s' : '$ms ms'}',
    );
  }
}

/// All pools of this isolate, and the loop over their sockets.
///
/// A request goes into the buffer of its connection at once. One microtask then
/// sends the buffers, so the requests of one turn go out with one send for each
/// connection. [_tick] reads the sockets that are ready. After a tick with
/// events, and while requests wait, the next one comes after a turn of the
/// event loop. Else the [Waker] wakes the engine.
final class Engine {
  Engine._();

  static final Engine instance = Engine._();

  late final Poller poller = Poller();
  late final Waker _waker = Waker(poller, _onWake, onDue: _onDue);

  /// the connections with an open socket, by its number
  final Map<int, PoolConnection> conns = <int, PoolConnection>{};

  final Map<int, Pool> _pools = <int, Pool>{};
  final Map<String, Pool> _byKey = <String, Pool>{};

  /// the connections of the open transactions, by id
  final Map<int, PoolConnection> _txs = <int, PoolConnection>{};

  /// The high bits of the pool and transaction ids of this isolate: an id of
  /// another isolate must not hit one of this one.
  final int _tag = 1 + Random.secure().nextInt(0x3fffffff);
  int _lastId = 0;

  int _newId() => _tag << 32 | (_lastId = (_lastId + 1) & 0xffffffff);

  /// The id was made in this isolate.
  bool owns(int id) => id >> 32 == _tag;

  /// All connections read into this buffer. The values are made from it before
  /// the next read, and nothing keeps a view of it.
  final Uint8List buffer = Uint8List(1 << 18);
  late final ByteData data = ByteData.sublistView(buffer);

  /// The time of the current turn or tick, on the clock of the waker.
  int now = 0;

  static const int never = 0x7fffffffffffffff;

  // ---- pools ----

  Pool? find(int handle) => _pools[handle];

  /// Opens the pool of [settings], or one more use of it. Returns its handle.
  int open(
    PoolDriver driver,
    PoolSettings settings,
    PoolConnection Function(Pool pool) connect,
  ) {
    Pool pool = _byKey[settings.key] ??= Pool(
      _newId(),
      driver,
      settings,
      connect,
    );
    _pools[pool.handle] = pool;
    pool.users++;
    return pool.handle;
  }

  void close(int handle) {
    Pool? pool = _pools[handle];
    if (pool == null || --pool.users > 0) return;
    pool.closed = true;
    _pools.remove(handle);
    _byKey.remove(pool.settings.key);
    pool.settle();
  }

  // ---- requests ----

  /// how many requests have no answer
  int _waiting = 0;

  /// The connection of a transaction. Null: it is over.
  PoolConnection? inTx(int transaction) => _txs[transaction];

  /// Sends a request on [conn], or null: on a connection of [pool].
  void send(Pool pool, PoolConnection? conn, PoolRequest request) {
    // one look at the clock for a batch, see [touch]
    if (!_flushQueued && !_running) now = Timeline.now;
    request.at = now;
    if (_waiting++ == 0) _waker.busy(true);
    dueAt(now + pool.settings.timeout);
    if (conn == null && pool.queue.isEmpty) conn = pool.pick(request.alone);
    if (conn != null) return give(conn, request);
    request.keep();
    pool.queue.add(request);
  }

  void give(PoolConnection conn, PoolRequest request) {
    if (request.alone) {
      conn.tx = _newId();
      _txs[conn.tx] = conn;
    }
    conn.take(request);
  }

  /// Fails a request that has no connection.
  void refuse(PoolRequest request, Object error) {
    request.fail(error);
    less();
  }

  /// A request got its answer.
  void less() {
    if (--_waiting == 0) _waker.busy(false);
  }

  /// The transaction of [conn] is over: a new request of it fails.
  void forget(PoolConnection conn) {
    if (conn.tx == 0) return;
    _txs.remove(conn.tx);
    conn.tx = 0;
  }

  // ---- send ----

  /// the connections with something to send
  final List<PoolConnection> _dirty = <PoolConnection>[];
  bool _flushQueued = false;

  /// Flushes [conn] at the end of this tick, or in a microtask.
  void touch(PoolConnection conn) {
    if (conn.dirty) return;
    conn.dirty = true;
    _dirty.add(conn);
    if (_flushQueued || _running) return;
    _flushQueued = true;
    now = Timeline.now;
    scheduleMicrotask(_flushSoon);
  }

  void _flushSoon() {
    _flushQueued = false;
    _flush();
  }

  void _flush() {
    // by index: a connection that breaks can give its requests to others
    for (int i = 0; i < _dirty.length; i++) {
      PoolConnection conn = _dirty[i];
      conn.dirty = false;
      conn.flush();
    }
    _dirty.clear();
  }

  // ---- the loop ----

  /// inside of a tick
  bool _running = false;

  /// a tick waits in the event loop
  bool _ticking = false;

  /// the waker will call [_onWake]
  bool _armed = false;

  /// [conn] connects with the socket [fd].
  void add(PoolConnection conn, int fd) {
    conn.use = poller.newUse();
    conns[fd] = conn;
    poller.set(fd, c.epollOut, add: true, use: conn.use);
    _watch();
  }

  /// Something must look at the poller.
  void _watch() {
    if (_running || _ticking || _armed) return;
    _armed = true;
    _waker.arm();
  }

  void _onWake() {
    _armed = false;
    if (!_ticking) _tick();
  }

  void _nextTick() {
    _ticking = false;
    _tick();
  }

  void _tick() {
    _running = true;
    now = Timeline.now;
    Poller poller = this.poller;
    int count = poller.waitNow();
    for (int i = 0; i < count; i++) {
      PoolConnection? conn = conns[poller.fdAt(i)];
      // another use: the event of a closed socket with the same number
      if (conn == null || conn.use != poller.useAt(i)) continue;
      // the loop must go on for the other connections
      try {
        conn.onEvents(poller.eventsAt(i));
      } on Broken catch (e) {
        conn.lost(e.error);
      } on Object catch (e) {
        conn.lost(conn.pool.error('$e'));
      }
    }
    _flush();
    _running = false;
    if (count > 0 && _waiting > 0) {
      // more answers come soon: look again after a turn of the event loop,
      // with no hop over the waker. Not in the zone of the app.
      _ticking = true;
      Zone.root.createTimer(Duration.zero, _nextTick);
    } else {
      _watch();
    }
  }

  // ---- the times ----

  /// The next time that something is due. It can be over by then.
  int _due = never;

  void dueAt(int at) {
    if (at >= _due) return;
    _due = at;
    _waker.due(at);
  }

  void _onDue() {
    _due = never;
    now = Timeline.now;
    Set<Pool> pools = <Pool>{
      ..._pools.values,
      // a closed pool finishes its requests
      for (PoolConnection conn in conns.values) conn.pool,
    };
    int next = never;
    for (Pool pool in pools) {
      for (PoolConnection conn in pool.conns.toList()) {
        next = min(next, conn.expire());
      }
      while (pool.queue.isNotEmpty) {
        int at = pool.queue.first.at + pool.settings.timeout;
        if (at > now) {
          next = min(next, at);
          break;
        }
        refuse(pool.queue.removeFirst(), pool.timedOut());
      }
    }
    if (next != never) dueAt(next);
  }
}
