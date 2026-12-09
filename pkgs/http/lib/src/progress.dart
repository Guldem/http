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
/// The callbacks must not throw.
///
/// Some clients may not support progress reporting, or may only support it in
/// one direction.
abstract mixin class ProgressTracking implements BaseRequest {
  /// Called as the request body is sent.
  ///
  /// `bytes` is the number of body bytes that have been handed to the
  /// underlying transport so far. Those bytes may still be buffered, so this
  /// can run slightly ahead of what the server has received. `total` is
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
  /// `bytes` is the number of body bytes that have been delivered to
  /// [StreamedResponse.stream] so far, so no progress is reported until that
  /// stream is listened to. `total` is [BaseResponse.contentLength].
  ///
  /// Not called for responses without a body.
  abstract final ProgressCallback? onReceiveProgress;
}
