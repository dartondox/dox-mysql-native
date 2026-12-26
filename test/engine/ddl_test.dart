import 'dart:convert';

import 'package:dox_mysql_native/src/engine/ddl.dart';
import 'package:test/test.dart';

void main() {
  test('schema changes are seen', () {
    bool isDdl(String sql) => Ddl.isIn(utf8.encode(sql));

    expect(isDdl('CREATE TABLE t (v int)'), isTrue);
    expect(isDdl('  alter table t add w int'), isTrue);
    expect(isDdl('\nDrop Table t'), isTrue);
    expect(isDdl('RENAME TABLE a TO b'), isTrue);
    expect(isDdl('INSERT INTO t VALUES (1)'), isFalse);
    expect(isDdl("SELECT 'CREATE'"), isFalse);
    expect(isDdl('DRO'), isFalse);
    expect(isDdl('/* migration 7 */ ALTER TABLE t ADD w int'), isTrue);
    expect(isDdl('-- add w\n# and more\n  /* x */\tdrop table t'), isTrue);
    expect(isDdl('/* CREATE */ SELECT 1'), isFalse);
    expect(isDdl('-- CREATE TABLE t'), isFalse);
    expect(isDdl('/* not closed CREATE'), isFalse);
    // `--` with no space after it is not a comment
    expect(isDdl('--x\nCREATE TABLE t'), isFalse);
    expect(isDdl('--\tCREATE TABLE t'), isFalse);
    expect(isDdl('--\nCREATE TABLE t'), isTrue);
    // each statement of a multi-statement query
    expect(isDdl('SELECT 1; ALTER TABLE t ADD w int'), isTrue);
    expect(isDdl('SELECT 1;/* x */ -- y\n drop table t'), isTrue);
    expect(isDdl("SELECT ';ALTER'"), isFalse);
    // NO_BACKSLASH_ESCAPES: `'a\'` is a whole string, so the ALTER after
    // it is a statement. Read both ways, so this counts too.
    expect(isDdl("SELECT 'a\\'; ALTER TABLE t ADD w int"), isTrue);
    expect(isDdl('SELECT "a\\"; DROP TABLE t'), isTrue);
    // the other way round: one string with backslash escapes. It also
    // counts (one extra prepare, which is safe).
    expect(isDdl("SELECT 'it\\';ALTER'"), isTrue);
    // a backslash with no DDL in either reading
    expect(isDdl("SELECT 'it\\'s', 'a\\\\'"), isFalse);
    expect(isDdl("SELECT 'a\\'"), isFalse);
    expect(isDdl('SELECT `a\\`; SELECT 1'), isFalse);
    expect(isDdl('SELECT `a;ALTER`'), isFalse);
    expect(isDdl('SELECT "x""; DROP"'), isFalse);
    expect(isDdl('SELECT 1 /* ; ALTER */'), isFalse);
    expect(isDdl("SELECT 'not closed; ALTER"), isFalse);
    expect(isDdl(''), isFalse);
    expect(isDdl('/*/ CREATE'), isFalse);
    expect(isDdl(r"SELECT 'a\"), isFalse);
  });
}
