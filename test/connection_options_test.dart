import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:mysql_dart/exception.dart';
import 'package:mysql_dart/mysql_dart.dart';
import 'package:mysql_dart/src/utils/hex.dart';
import 'package:test/test.dart';

void main() {
  test(
      'failed TLS negotiation is an awaited connection failure, not an uncaught socket error',
      () async {
    // Reproduce the witnessed WRONG_VERSION_NUMBER boundary without resetting
    // a shared database. The peer sends a real MySQL greeting advertising TLS,
    // then plaintext instead of a TLS record after the client's SSL request.
    final listener = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final peers = <Socket>[];
    final subscription = listener.listen((socket) {
      peers.add(socket);
      unawaited(socket.done
          .then<void>((_) {}, onError: (Object _, StackTrace __) {}));
      socket.add(Uint8List.fromList(hex.decode(
          '4d0000000a352e372e33352d3338007b000000181e73526349597c00ffff080200ffc1150000000000000000000007317a2531721d587825181d006d7973716c5f6e61746976655f70617373776f726400')));
      socket.listen((_) {
        socket.add(ascii.encode('HTTP/1.1 503 Unavailable\r\n\r\n'));
      }, onError: (Object _) {});
    });
    MySQLConnection? connection;
    try {
      connection = await MySQLConnection.createConnection(
          host: '127.0.0.1',
          port: listener.port,
          userName: 'transport-regression',
          password: 'unused',
          secure: true);
      await expectLater(
          connection.connect(timeoutMs: 2000), throwsA(isA<TlsException>()));
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(connection.connected, isFalse);
    } finally {
      connection?.getSocket().destroy();
      for (final peer in peers) {
        peer.destroy();
      }
      await subscription.cancel();
      await listener.close();
    }
  });

  test(
      'peer reset during a queued query write stays within the connection future',
      () async {
    final listener = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final peers = <Socket>[];
    final subscription = listener.listen((socket) {
      peers.add(socket);
      unawaited(socket.done
          .then<void>((_) {}, onError: (Object _, StackTrace __) {}));
      socket.add(Uint8List.fromList(hex.decode(
          '4d0000000a352e372e33352d3338007b000000181e73526349597c00ffff080200ffc1150000000000000000000007317a2531721d587825181d006d7973716c5f6e61746976655f70617373776f726400')));
      var authenticated = false;
      socket.listen((_) {
        if (!authenticated) {
          authenticated = true;
          socket.add([7, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0]);
        } else {
          socket.destroy();
        }
      }, onError: (Object _) {});
    });
    MySQLConnection? connection;
    try {
      connection = await MySQLConnection.createConnection(
          host: '127.0.0.1',
          port: listener.port,
          userName: 'transport-regression',
          password: 'unused',
          secure: false);
      await connection.connect(timeoutMs: 2000, setCharsetOnConnect: false);
      await expectLater(
          connection.execute('SELECT "${'x' * (8 * 1024 * 1024)}"', null, false,
              const Duration(milliseconds: 500)),
          throwsA(anything));
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(connection.connected, isFalse);
    } finally {
      connection?.getSocket().destroy();
      for (final peer in peers) {
        peer.destroy();
      }
      await subscription.cancel();
      await listener.close();
    }
  });

  test('createConnection rejects invalid auto-prepared cache capacity',
      () async {
    await expectLater(
      MySQLConnection.createConnection(
        host: '127.0.0.1',
        port: 3306,
        userName: 'dart',
        password: 'dart',
        autoPreparedStatementCacheCapacity: 0,
      ),
      throwsA(isA<ArgumentError>()),
    );
  });

  test('pool rejects invalid auto-prepared cache capacity', () {
    expect(
      () => MySQLConnectionPool(
        host: '127.0.0.1',
        port: 3306,
        userName: 'dart',
        password: 'dart',
        maxConnections: 1,
        autoPreparedStatementCacheCapacity: 0,
      ),
      throwsA(isA<ArgumentError>()),
    );
  });

  test('pool still rejects pooled streaming shortcut', () async {
    final pool = MySQLConnectionPool(
      host: '127.0.0.1',
      port: 3306,
      userName: 'dart',
      password: 'dart',
      maxConnections: 1,
    );

    await expectLater(
      pool.execute('SELECT 1', null, true),
      throwsA(isA<MySQLClientException>()),
    );
  });
}
