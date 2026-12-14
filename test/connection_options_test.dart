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
      'peer loss completes command and stream futures without replaying uncertain work',
      () async {
    for (final mode in ['queued-write', 'response-close', 'prepare-close',
      'prepared-close', 'stream-close', 'prepared-stream-close', 'pool-no-retry']) {
      final listener = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
      final peers = <Socket>[];
      final timers = <Timer>[];
      var dispatched = 0;
      var connections = 0;
      final column = [3, 100, 101, 102, 0, 0, 0, 1, 118, 0,
        12, 33, 0, 11, 0, 0, 0, 3, 0, 0, 0, 0, 0];
      final subscription = listener.listen((socket) {
        connections++;
        peers.add(socket);
        void send(List<int> payload, int sequence) {
          socket.add([payload.length & 255, (payload.length >> 8) & 255,
            (payload.length >> 16) & 255, sequence, ...payload]);
        }
        unawaited(socket.done
            .then<void>((_) {}, onError: (Object _, StackTrace __) {}));
        socket.add(Uint8List.fromList(hex.decode(
            '4d0000000a352e372e33352d3338007b000000181e73526349597c00ffff080200ffc1150000000000000000000007317a2531721d587825181d006d7973716c5f6e61746976655f70617373776f726400')));
        var authenticated = false;
        var lost = false;
        socket.listen((data) {
          if (lost) {
            return;
          }
          if (!authenticated) {
            authenticated = true;
            send([0, 0, 0, 2, 0, 0, 0], 2);
            return;
          }
          final opcode = data.length > 4 ? data[4] : -1;
          final statement = data.length > 5 ? ascii.decode(data.sublist(5), allowInvalid: true) : '';
          if (mode == 'pool-no-retry' && statement.startsWith('SET @@collation_connection')) {
            send([0, 0, 0, 2, 0, 0, 0], 1);
            return;
          }
          if (mode.startsWith('prepared-') && opcode == 22) {
            // One parameter and result column, using the actual prepare protocol.
            send([0, 1, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0], 1);
            send(column, 2);
            send([254, 0, 0, 2, 0], 3);
            send(column, 4);
            send([254, 0, 0, 2, 0], 5);
            return;
          }
          dispatched++;
          lost = true;
          if (mode.contains('stream-close')) {
            send([1], 1);
            send(column, 2);
            send([254, 0, 0, 2, 0], 3);
            send(mode.startsWith('prepared-') ? [0, 0, 1, 0, 0, 0] : [1, 49], 4);
            timers.add(Timer(const Duration(milliseconds: 50), socket.destroy));
          } else {
            socket.destroy();
          }
        }, onError: (Object _) {});
      });
      MySQLConnection? connection;
      MySQLConnectionPool? pool;
      try {
        Future<void> operation() async {
          if (mode == 'pool-no-retry') {
            pool = MySQLConnectionPool(host: '127.0.0.1', port: listener.port,
              userName: 'transport-regression', password: 'unused', secure: false,
              maxConnections: 1, retryOptions: const MySQLPoolRetryOptions(maxAttempts: 3));
            await pool!.execute('UPDATE example SET value = value + 1');
            return;
          }
          connection = await MySQLConnection.createConnection(host: '127.0.0.1',
            port: listener.port, userName: 'transport-regression', password: 'unused', secure: false);
          await connection!.connect(timeoutMs: 2000, setCharsetOnConnect: false);
          final streaming = mode.contains('stream-close');
          IResultSet result;
          if (mode == 'prepare-close') {
            await connection!.prepare('SELECT ?');
            return;
          } else if (mode.startsWith('prepared-')) {
            final statement = await connection!.prepare('SELECT ?', streaming);
            result = await statement.execute([1]);
          } else {
            result = await connection!.execute(mode == 'queued-write'
              ? 'SELECT "${'x' * (8 * 1024 * 1024)}"' : 'SELECT 1', null, streaming);
          }
          if (streaming) {
            await result.rowsStream.toList();
          }
        }
        await expectLater(operation().timeout(const Duration(seconds: 2)),
          throwsA(isA<MySQLClientException>()), reason: mode);
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(dispatched, 1, reason: mode);
        expect(connections, 1, reason: 'uncertain commands must not be replayed: $mode');
        if (connection != null) {
          expect(connection!.connected, isFalse, reason: mode);
        }
      } finally {
        connection?.getSocket().destroy();
        await pool?.close();
        for (final timer in timers) {
          timer.cancel();
        }
        for (final peer in peers) {
          peer.destroy();
        }
        await subscription.cancel();
        await listener.close();
      }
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
