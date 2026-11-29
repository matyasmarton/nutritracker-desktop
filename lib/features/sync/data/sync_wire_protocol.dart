import 'dart:convert';
import 'dart:typed_data';

import 'package:iroh_flutter/iroh_flutter.dart';

/// Length-prefixed JSON framing over an Iroh QUIC bidirectional stream.
///
/// Format: `[4-byte big-endian uint32 byteLength][UTF-8 JSON bytes]`.
class SyncWireCodec {
  static const int maxFrameBytes = 16 * 1024 * 1024; // 16 MiB cap per message

  static Future<void> writeMessage(
    SendStream send,
    Map<String, dynamic> message,
  ) async {
    final payload = utf8.encode(jsonEncode(message));
    if (payload.length > maxFrameBytes) {
      throw StateError(
        'Sync message too large (${payload.length} bytes > $maxFrameBytes)',
      );
    }
    final frame = Uint8List(4 + payload.length);
    ByteData.sublistView(frame, 0, 4).setUint32(0, payload.length, Endian.big);
    frame.setRange(4, frame.length, payload);
    await send.writeAll(frame);
  }

  static Future<Map<String, dynamic>?> readMessage(RecvStream recv) async {
    final Uint8List header;
    try {
      header = await recv.readExact(4);
    } on IrohStreamException {
      return null;
    }
    if (header.length < 4) return null;
    final length = ByteData.sublistView(header).getUint32(0, Endian.big);
    if (length == 0 || length > maxFrameBytes) {
      throw FormatException('Invalid sync frame length: $length');
    }
    final payload = await recv.readExact(length);
    final decoded = jsonDecode(utf8.decode(payload));
    if (decoded is! Map<String, dynamic>) {
      throw const FormatException('Sync frame payload was not a JSON object');
    }
    return decoded;
  }
}

/// Wire message type tags for ALPN `opennutritracker/p2p-sync/1`.
abstract final class SyncMsgType {
  static const pairRequest = 'pair_request';
  static const pairAccept = 'pair_accept';
  static const pairReject = 'pair_reject';

  static const syncHello = 'sync_hello';
  static const syncHelloAck = 'sync_hello_ack';
  static const syncOps = 'sync_ops';
  static const syncOpsReply = 'sync_ops_reply';
  static const syncBlobs = 'sync_blobs';
  static const syncBlobsReply = 'sync_blobs_reply';
  static const unauthorized = 'unauthorized';
}
