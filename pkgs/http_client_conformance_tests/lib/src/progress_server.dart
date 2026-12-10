// Copyright (c) 2026, the Dart project authors.  Please see the AUTHORS file
// for details. All rights reserved. Use of this source code is governed by a
// BSD-style license that can be found in the LICENSE file.

import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:stream_channel/stream_channel.dart';

/// Starts an HTTP server that counts the bytes of the request body and
/// responds with a body whose size is controlled by the request.
///
/// The response is controlled by the query parameters of the request URL:
///  - `length`: the size of the response body in bytes (defaults to 0)
///  - `chunked`: if present, the response has no "Content-Length" header
///  - `gzip`: if present, the response body is compressed
///  - `paused`: if present, only the first half of the response body is sent
///    until `true` is received
///
/// Channel protocol:
///    On Startup:
///     - send port
///    On Request Received:
///     - send the number of bytes in the request body
///    When Receive `true`:
///     - send the second half of a `paused` response body
///    When Receive Anything Else:
///     - exit
void hybridMain(StreamChannel<Object?> channel) async {
  Completer<void>? resumeResponse;

  final server = await HttpServer.bind('localhost', 0);
  server.listen((request) async {
    request.response.headers.set('Access-Control-Allow-Origin', '*');
    if (request.method == 'OPTIONS') {
      // Handle a CORS preflight request:
      // https://developer.mozilla.org/en-US/docs/Web/HTTP/CORS#preflighted_requests
      request.response.headers
        ..set('Access-Control-Allow-Methods', 'POST')
        ..set('Access-Control-Allow-Headers', '*');
      unawaited(request.response.close());
      return;
    }

    var requestLength = 0;
    try {
      await request.forEach((chunk) => requestLength += chunk.length);
    } on HttpException {
      // The client stopped sending the request.
      return;
    }
    channel.sink.add(requestLength);

    final parameters = request.uri.queryParameters;
    final response = request.response;
    response.headers.set('Content-Type', 'application/octet-stream');
    List<int> body = Uint8List(int.parse(parameters['length'] ?? '0'));
    if (parameters.containsKey('gzip')) {
      response.headers
        ..set('Content-Encoding', 'gzip')
        // Clients that run in the browser cannot read the header otherwise.
        ..set('Access-Control-Expose-Headers', 'Content-Encoding');
      body = gzip.encode(body);
    }
    if (!parameters.containsKey('chunked')) {
      response.contentLength = body.length;
    }

    if (parameters.containsKey('paused')) {
      final resume = resumeResponse = Completer<void>();
      response
        // Without this the first half stays in the buffer of the response.
        ..bufferOutput = false
        ..add(body.sublist(0, body.length ~/ 2));
      await response.flush();
      await resume.future;
      response.add(body.sublist(body.length ~/ 2));
    } else {
      response.add(body);
    }
    unawaited(response.close());
  });

  channel.sink.add(server.port);
  await for (final message in channel.stream) {
    if (message != true) break;
    resumeResponse?.complete();
    resumeResponse = null;
  }
  unawaited(server.close());
}
