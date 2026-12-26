/// An error from the pool.
///
/// For an error from the MySQL server, [code] is the MySQL error number
/// (eg. 1062 for a duplicate key) and [sqlState] is the 5 character
/// SQLSTATE. For other errors (eg. no connection) both are null.
class MysqlException implements Exception {
  MysqlException(this.message, {this.code, this.sqlState});

  final String message;
  final int? code;
  final String? sqlState;

  @override
  String toString() {
    String extra = <String>[
      if (code != null) 'code $code',
      if (sqlState != null) 'sqlState $sqlState',
    ].join(', ');
    return extra.isEmpty
        ? 'MysqlException: $message'
        : 'MysqlException($extra): $message';
  }
}

/// The query was cancelled with a `MysqlCancelToken`. The server may have
/// run a part of it, or all of it when it ended at the same time.
class MysqlQueryCancelledException extends MysqlException {
  MysqlQueryCancelledException()
    : super('dox_mysql_native: the query was cancelled', sqlState: '70100');
}
