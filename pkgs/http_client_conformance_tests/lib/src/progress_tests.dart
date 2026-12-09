// Copyright (c) 2026, the Dart project authors.  Please see the AUTHORS file
// for details. All rights reserved. Use of this source code is governed by a
// BSD-style license that can be found in the LICENSE file.

import 'dart:async';
import 'dart:typed_data';

import 'package:async/async.dart';
import 'package:http/http.dart';
import 'package:stream_channel/stream_channel.dart';
import 'package:test/test.dart';

import 'progress_server_vm.dart'
    if (dart.library.js_interop) 'progress_server_web.dart';

/// Tests that the client reports the progress of [ProgressTracking] requests.
///
/// If [supportsSendProgress] is `false` then tests that assume that the
/// [Client] calls [ProgressTracking.onSendProgress] will be skipped.
///
/// If [supportsReceiveProgress] is `false` then tests that assume that the
/// [Client] calls [ProgressTracking.onReceiveProgress] will be skipped.
///
/// If [canStreamRequestBody] is `false` then tests that assume that the
/// [Client] supports sending HTTP requests with unbounded body sizes will be
/// skipped.
///
/// If [canStreamResponseBody] is `false` then tests that assume that the
/// [Client] supports receiving HTTP responses with unbounded body sizes will
/// be skipped.
///
/// If [supportsMultipartRequest] is `false` then tests that assume that
/// multipart requests can be sent will be skipped.
void testProgress(
  Client Function() clientFactory, {
  bool supportsSendProgress = false,
  bool supportsReceiveProgress = false,
  bool canStreamRequestBody = true,
  bool canStreamResponseBody = true,
  bool supportsMultipartRequest = true,
}) {
  group('progress', () {
    late Client client;
    late String host;
    late StreamChannel<Object?> httpServerChannel;
    late StreamQueue<Object?> httpServerQueue;

    setUp(() async {
      client = clientFactory();
      httpServerChannel = await startServer();
      httpServerQueue = StreamQueue(httpServerChannel.stream);
      host = 'localhost:${await httpServerQueue.nextAsInt}';
    });
    tearDown(() {
      client.close();
      httpServerChannel.sink.add(null);
    });

    group('send', () {
      test('request body', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingRequest(
          'POST',
          Uri.http(host, ''),
          onSendProgress: (bytes, total) => progress.add((bytes, total)),
        )..bodyBytes = Uint8List(200000);

        final response = await client.send(request);
        await response.stream.drain<void>();

        expect(await httpServerQueue.nextAsInt, 200000);
        _expectProgress(progress, bytes: 200000, total: 200000);
      });

      test('streamed request body without content length', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingStreamedRequest(
          'POST',
          Uri.http(host, ''),
          onSendProgress: (bytes, total) => progress.add((bytes, total)),
        );
        request.sink
          ..add(Uint8List(1000))
          ..add(Uint8List(1000))
          ..add(Uint8List(1000));
        unawaited(request.sink.close());

        final response = await client.send(request);
        await response.stream.drain<void>();

        expect(await httpServerQueue.nextAsInt, 3000);
        _expectProgress(progress, bytes: 3000, total: null);
      });

      test('streamed request body while it is being sent', () async {
        final progress = <(int, int?)>[];
        final firstProgress = Completer<void>();
        final request = ProgressTrackingStreamedRequest(
          'POST',
          Uri.http(host, ''),
          onSendProgress: (bytes, total) {
            progress.add((bytes, total));
            if (!firstProgress.isCompleted) firstProgress.complete();
          },
        )..contentLength = 2000;

        final responseFuture = client.send(request);
        request.sink.add(Uint8List(1000));
        // The second half of the body is only available after the first half
        // has been reported.
        await firstProgress.future;
        request.sink.add(Uint8List(1000));
        unawaited(request.sink.close());

        final response = await responseFuture;
        await response.stream.drain<void>();

        expect(await httpServerQueue.nextAsInt, 2000);
        expect(progress.first.$1, lessThanOrEqualTo(1000));
        _expectProgress(progress, bytes: 2000, total: 2000);
      }, skip: canStreamRequestBody ? false : 'does not stream request bodies');

      test('multipart request body', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingMultipartRequest(
          'POST',
          Uri.http(host, ''),
          onSendProgress: (bytes, total) => progress.add((bytes, total)),
        )
          ..fields['field'] = 'value'
          ..files.add(MultipartFile.fromBytes('file', Uint8List(100000),
              filename: 'file.bin'));
        final contentLength = request.contentLength;

        final response = await client.send(request);
        await response.stream.drain<void>();

        expect(await httpServerQueue.nextAsInt, contentLength);
        _expectProgress(progress, bytes: contentLength, total: contentLength);
      },
          skip: supportsMultipartRequest
              ? false
              : 'does not support multipart requests');

      test('no request body', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingRequest(
          'GET',
          Uri.http(host, ''),
          onSendProgress: (bytes, total) => progress.add((bytes, total)),
        );

        final response = await client.send(request);
        await response.stream.drain<void>();

        expect(await httpServerQueue.nextAsInt, 0);
        expect(progress, isEmpty);
      });
    }, skip: supportsSendProgress ? false : 'does not report send progress');

    group('receive', () {
      test('response body with content length', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingRequest(
          'GET',
          Uri.http(host, '', {'length': '200000'}),
          onReceiveProgress: (bytes, total) => progress.add((bytes, total)),
        );

        final response = await client.send(request);
        expect(response.contentLength, 200000);
        expect(progress, isEmpty,
            reason: 'nothing is delivered before the stream is listened to');

        expect(await response.stream.toBytes(), hasLength(200000));
        _expectProgress(progress, bytes: 200000, total: 200000);
      });

      test('response body without content length', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingRequest(
          'GET',
          Uri.http(host, '', {'length': '200000', 'chunked': 'true'}),
          onReceiveProgress: (bytes, total) => progress.add((bytes, total)),
        );

        final response = await client.send(request);
        expect(response.contentLength, isNull);

        expect(await response.stream.toBytes(), hasLength(200000));
        _expectProgress(progress, bytes: 200000, total: null);
      });

      test('response body while it is being received', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingRequest(
          'GET',
          Uri.http(host, '', {'length': '2000', 'paused': 'true'}),
          onReceiveProgress: (bytes, total) {
            // The server only sends the second half of the body after the
            // first half has been reported.
            if (progress.isEmpty) httpServerChannel.sink.add(true);
            progress.add((bytes, total));
          },
        );

        final response = await client.send(request);

        expect(await response.stream.toBytes(), hasLength(2000));
        expect(progress.first.$1, lessThanOrEqualTo(1000));
        _expectProgress(progress, bytes: 2000, total: 2000);
      },
          skip: canStreamResponseBody
              ? false
              : 'does not stream response bodies');

      test('no response body', () async {
        final progress = <(int, int?)>[];
        final request = ProgressTrackingRequest(
          'GET',
          Uri.http(host, ''),
          onReceiveProgress: (bytes, total) => progress.add((bytes, total)),
        );

        final response = await client.send(request);

        expect(await response.stream.toBytes(), isEmpty);
        expect(progress, isEmpty);
      });
    },
        skip: supportsReceiveProgress
            ? false
            : 'does not report receive progress');

    test('send and receive', () async {
      final sendProgress = <(int, int?)>[];
      final receiveProgress = <(int, int?)>[];
      final request = ProgressTrackingRequest(
        'POST',
        Uri.http(host, '', {'length': '2000'}),
        onSendProgress: (bytes, total) => sendProgress.add((bytes, total)),
        onReceiveProgress: (bytes, total) =>
            receiveProgress.add((bytes, total)),
      )..bodyBytes = Uint8List(1000);

      final response = await client.send(request);

      expect(await response.stream.toBytes(), hasLength(2000));
      expect(await httpServerQueue.nextAsInt, 1000);
      _expectProgress(sendProgress, bytes: 1000, total: 1000);
      _expectProgress(receiveProgress, bytes: 2000, total: 2000);
    },
        skip: supportsSendProgress && supportsReceiveProgress
            ? false
            : 'does not report send and receive progress');
  });
}

/// Checks that [progress] counts up to [bytes] and always reports [total].
void _expectProgress(
  List<(int, int?)> progress, {
  required int bytes,
  required int? total,
}) {
  expect(progress, isNotEmpty);
  expect(progress.map((event) => event.$2), everyElement(total));

  var previous = 0;
  for (final (count, _) in progress) {
    expect(count, greaterThan(previous),
        reason: 'the byte count increases with every event: $progress');
    previous = count;
  }
  expect(previous, bytes);
}
