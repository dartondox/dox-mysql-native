import 'package:dox_mysql_native/src/engine/url.dart';
import 'package:test/test.dart';

const int _second = 1000000;

MysqlSettings _read(String url) => MysqlSettings.parse(url)!;

void main() {
  test('all parts of a URL', () {
    MysqlSettings s = _read(
      'mysql://us%40er:p%40ss%2Bw@[::1]:3307/my%2Ddb?pool_min=2&pool_max=5'
      '&stmt_cache_size=8&conn_ttl=60&require_ssl=true&verify_ca=false'
      '&reset_connection=false&prefer_socket=false',
    );
    expect((s.user, s.password), ('us@er', 'p@ss+w'));
    expect((s.host, s.port, s.database), ('::1', 3307, 'my-db'));
    expect((s.min, s.max, s.statements), (2, 5, 8));
    expect(s.idle, 60 * _second);
    expect(s.reset, isFalse);
    expect((s.secure, s.verifyCa, s.verifyName), (true, false, true));
    expect(s.caFile, isNull);
  });

  test('the defaults', () {
    MysqlSettings s = _read('mysql://root@localhost');
    expect((s.host, s.port, s.password), ('localhost', 3306, ''));
    expect((s.database, s.unixPath), (null, null));
    expect((s.min, s.max, s.statements), (10, 100, 32));
    expect((s.idle, s.maxAge, s.keepAlive), (0, 0, 0));
    expect((s.maxAgeJitter, s.inactive), (0, 0));
    expect(s.timeout, 300 * _second);
    expect((s.reset, s.noDelay, s.serverKill), (true, true, true));
    expect((s.foundRows, s.clearText, s.secure), (false, false, false));
    expect((s.verifyCa, s.verifyName, s.publicRoots), (true, true, true));
  });

  test('the options', () {
    MysqlSettings s = _read(
      'mysql://u@h/d?wait_timeout=7&abs_conn_ttl=9&tcp_keepalive=1500'
      '&inactive_connection_ttl=3&compression=fast&abs_conn_ttl_jitter=4'
      '&client_found_rows=true&enable_cleartext_plugin=true'
      '&tcp_nodelay=false&server_kill=false&request_timeout_ms=0'
      '&built_in_roots=false&verify_identity=false&secure_auth=true'
      '&ttl_check_interval=3&max_allowed_packet=5',
    );
    expect(s.idle, 7 * _second);
    expect(s.maxAge, 9 * _second);
    expect(s.maxAgeJitter, 4 * _second);
    expect(s.keepAlive, 2);
    expect(s.inactive, 3 * _second);
    expect(s.timeout, 1000);
    expect((s.foundRows, s.clearText), (true, true));
    expect((s.noDelay, s.serverKill), (false, false));
    expect((s.publicRoots, s.verifyName), (false, false));
    // conn_ttl wins, in any order
    s = _read('mysql://u@h/d?conn_ttl=1&wait_timeout=7');
    expect(s.idle, 1 * _second);
    s = _read('mysql://u@h/d?ssl_ca=/etc/ca%20b+c.pem&socket=/tmp/my.sock');
    expect((s.caFile, s.unixPath), ('/etc/ca b c.pem', '/tmp/my.sock'));
    // no overflow of the clock
    s = _read('mysql://u@h/d?conn_ttl=9000000000000000000');
    expect(s.idle, greaterThan(10000 * 86400 * _second));
    // 0 is a limit too: a free connection is over it at once
    expect(_read('mysql://u@h/d?conn_ttl=0').idle, 1);
  });

  test('odd names and passwords', () {
    MysqlSettings s = _read('mysql://a:b:c@d%zz%@my_host/x/y#z');
    expect((s.user, s.password), ('a', 'b:c@d%zz%'));
    expect((s.host, s.database), ('my_host', 'x'));
    expect(_read('mysql://a:%FF@h/').password, '\ufffd');
    expect(_read('mysql://a:%FF@h/').database, isNull);
    expect(_read('mysql://a+b:c+d@h/').password, 'c+d');
    expect(_read('mysql://h').user, '');
  });

  test('bad URLs', () {
    for (String url in <String>[
      'postgres://root@localhost/db',
      'mysql:root@localhost/db',
      'mysql',
      'mysql:///db',
      'mysql://u@/db',
      'mysql://u@h:x/db',
      'mysql://u@h:65536/db',
      'mysql://u@h h/db',
      'mysql://u@[::zz]/db',
      'mysql://u@::1/db',
      'mysql://u@h/db?nope=1',
      'mysql://u@h/db?pool_max=x',
      'mysql://u@h/db?pool_max=-1',
      'mysql://u@h/db?pool_max=0&pool_min=0',
      'mysql://u@h/db?pool_min=5&pool_max=2',
      'mysql://u@h/db?require_ssl=1',
      'mysql://u@h/db?require_ssl',
      'mysql://u@h/db?secure_auth=x',
      'mysql://u@h/db?max_allowed_packet=x',
      'mysql://u@h/db?conn_ttl=99999999999999999999',
    ]) {
      expect(MysqlSettings.parse(url), isNull, reason: url);
    }
  });
}
