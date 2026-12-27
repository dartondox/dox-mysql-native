# Contributing to dox_mysql_native

Thank you for helping Dox. The full guide is here:
https://dartondox.dev/latest/community/contribute/

## Bugs and feature requests

Use GitHub issues: https://github.com/dartondox/dox-mysql-native/issues

For security problems, see [SECURITY.md](SECURITY.md). Do not open a public issue.

## Pull requests

Send changes as pull requests against `main`. Before you ask for review:

- CI is green.
- `dart format` is clean.
- `dart analyze --fatal-infos` has no warnings.
- Add a changelog entry under `## Unreleased` in `CHANGELOG.md`.
- Do not change versions in the PR.

## Tests

Every new feature and every bug fix must add tests.

Run the tests with `dart test`. Most tests need MySQL 8.4 or MariaDB 11 on `localhost`, with the user `root`, the password `password` and the database `dox-framework`:

```sh
docker run -d --name mysql-test -p 3306:3306 -e MYSQL_ROOT_PASSWORD=password -e MYSQL_DATABASE=dox-framework mysql:8.4
dart test --concurrency=1
```

- For MariaDB, use the image `mariadb:11`.
- Set `DB_HOST`, `DB_PORT` and `DB_USER` to use a different server or a different user. The password is always `password`.
- The TLS test uses the certificate that the server makes for itself. `test/engine_test.dart` has more TLS tests, with a server of its own. They need `openssl`.
- `test/engine/`, `test/engine_test.dart`, `test/bad_server_test.dart`, `test/server_input_test.dart` and `test/decode_test.dart` need no database.
- The code of the pool is in the package `dox_io` (`package:dox_io/pool.dart`). Its tests are there.

CI runs the tests on Linux with MariaDB 11 and with MySQL 8.4, for each push and each pull request. For a pull request, CI also runs them on Windows (MySQL). CI does not run them on macOS. Run them on a Mac before each release.

## Fuzz tests

A change in the code that reads bytes from the server must keep the fuzz targets in `fuzz/` green. A fix for a bad server packet must add a case to `test/bad_server_test.dart`. Read the Fuzzing section of [README.md](README.md) for the targets and how to run them.
