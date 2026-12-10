// Copyright (c) 2026, the Dart project authors.  Please see the AUTHORS file
// for details. All rights reserved. Use of this source code is governed by a
// BSD-style license that can be found in the LICENSE file.

import 'base_request.dart';
import 'base_response.dart';
import 'client.dart';
import 'streamed_response.dart';

/// Signature for callbacks that report the progress of a transfer.
///
/// [bytes] is the number of bytes transferred so far and [total] is the
/// expected number of bytes, or `null` if that is not known in advance.
typedef ProgressCallback = void Function(int bytes, int? total);

/// An HTTP request that reports the progress of its request and response
/// bodies.
///
/// Progress is only reported when the request is sent using [Client.send] or
/// [BaseRequest.send].
///
/// The callbacks should not throw. An error thrown by [onSendProgress] makes
/// [Client.send] fail, and an error thrown by [onReceiveProgress] is emitted
/// by [StreamedResponse.stream].
///
/// Some clients may not support progress reporting, or may only support it in
/// one direction.
abstract mixin class ProgressTracking implements BaseRequest {
  /// Called as the request body is sent.
  ///
  /// `bytes` is the number of body bytes that have been handed to the
  /// underlying transport so far. Those bytes may still be buffered by the
  /// operating system, so this is ahead of what the server has received, and
  /// a small body may be reported in full right away. `total` is
  /// [BaseRequest.contentLength].
  ///
  /// Not called for requests without a body.
  ///
  /// Clients that cannot observe the request body as it is sent (such as
  /// clients that run in the browser) call this once, after the complete body
  /// has been sent.
  abstract final ProgressCallback? onSendProgress;

  /// Called as the response body is received.
  ///
  /// `bytes` is the number of body bytes of [StreamedResponse.stream] that
  /// have been received so far. `total` is [BaseResponse.contentLength].
  ///
  /// If the client decompressed the response body, then `total` is `null`,
  /// because the content length is the size of the compressed body. Clients
  /// that run in the browser can only detect this if they can read the
  /// "Content-Encoding" header, which requires the server to expose it for
  /// cross-origin requests.
  ///
  /// Not called for responses without a body.
  abstract final ProgressCallback? onReceiveProgress;
}
