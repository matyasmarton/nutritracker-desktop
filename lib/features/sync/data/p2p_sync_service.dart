import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:flutter/foundation.dart';
import 'package:iroh_flutter/iroh_flutter.dart';
import 'package:logging/logging.dart';
import 'package:opennutritracker/core/utils/hive_db_provider.dart';
import 'package:opennutritracker/features/sync/data/hive_sync_engine.dart';
import 'package:opennutritracker/features/sync/data/sync_identity_store.dart';
import 'package:opennutritracker/features/sync/data/sync_wire_protocol.dart';
import 'package:opennutritracker/features/sync/domain/sync_op.dart';
import 'package:synchronized/synchronized.dart';

enum P2PSyncStatus { stopped, starting, unpaired, idle, syncing, error }

/// Pure peer-to-peer sync coordinator built directly on Iroh 1.x QUIC.
///
/// - No self-hosted server, no GitHub, no cloud accounts.
/// - Mutual Ed25519 authentication via one-time QR pairing invite.
/// - Automatic LAN + Internet (NAT hole-punch + stateless E2EE relay fallback).
/// - Two-way HLC op-log + WebP photo blob sync.
class P2PSyncService extends ChangeNotifier {
  static const alpnString = 'opennutritracker/p2p-sync/1';
  static final List<int> alpnBytes = utf8.encode(alpnString);
  static const _opsBatchLimit = 250;

  final _log = Logger('P2PSyncService');
  final HiveDBProvider _db;
  final SyncIdentityStore _identityStore;
  final Future<void> Function()? _onRemoteDataApplied;
  final Future<String> Function(String relativePath)? _resolveImagePath;
  final RelayMode _relayMode;

  final _syncLock = Lock();

  Endpoint? _endpoint;
  Router? _router;
  HiveSyncEngine? _engine;
  StreamSubscription<SyncOp>? _localOpSub;
  StreamSubscription<EndpointAddr>? _addrWatchSub;
  Timer? _debounceTimer;
  Timer? _periodicTimer;

  P2PSyncStatus _status = P2PSyncStatus.stopped;
  String? _deviceName;
  SyncPairedPeer? _pairedPeer;
  SyncPairingInvite? _activeInvite;
  String? _lastError;
  DateTime? _lastSyncedAt;
  int _lastAppliedRemoteOps = 0;
  bool _irohInitialized = false;

  P2PSyncService(
    this._db, {
    SyncIdentityStore? identityStore,
    Future<void> Function()? onRemoteDataApplied,
    Future<String> Function(String relativePath)? resolveImagePath,
    RelayMode relayMode = RelayMode.n0Default,
  }) : _identityStore = identityStore ?? SecureSyncIdentityStore(),
       _onRemoteDataApplied = onRemoteDataApplied,
       _resolveImagePath = resolveImagePath,
       _relayMode = relayMode;

  P2PSyncStatus get status => _status;
  bool get isRunning => _endpoint != null && !_endpoint!.isClosed;
  String get deviceName => _deviceName ?? 'OpenNutriTracker';
  String? get myEndpointId => _endpoint?.id.toZ32();
  String? get myShortId => _endpoint?.id.fmtShort();
  EndpointAddr? get myEndpointAddr => _endpoint?.addr;
  SyncPairedPeer? get pairedPeer => _pairedPeer;
  bool get isPaired => _pairedPeer != null;
  SyncPairingInvite? get activeInvite =>
      (_activeInvite != null && !_activeInvite!.isExpired)
      ? _activeInvite
      : null;
  String? get lastError => _lastError;
  DateTime? get lastSyncedAt => _lastSyncedAt ?? _pairedPeer?.lastSyncedAt;
  int get lastAppliedRemoteOps => _lastAppliedRemoteOps;
  HiveSyncEngine? get engine => _engine;

  /// Boots the Iroh endpoint, router, and local Hive op-log engine.
  /// Safe to call multiple times; never throws out of startup if the
  /// platform fails to bind (records error state instead).
  Future<void> start({bool enableAutoSyncTimer = true}) async {
    if (isRunning) return;
    _setStatus(P2PSyncStatus.starting);
    try {
      if (!_irohInitialized) {
        await Iroh.init();
        _irohInitialized = true;
      }

      final keyBytes = await _identityStore.getOrCreateSecretKeyBytes();
      _deviceName = await _identityStore.getDeviceName();
      _pairedPeer = await _identityStore.getPairedPeer();
      _lastSyncedAt = _pairedPeer?.lastSyncedAt;

      final secretKey = SecretKey.fromBytes(keyBytes);
      final endpoint = await Endpoint.bind(
        secretKey: secretKey,
        alpns: [alpnBytes],
        relayMode: _relayMode,
      );
      _endpoint = endpoint;

      final builder = await endpoint.router();
      await builder.accept(alpnBytes, _handleIncomingConnection);
      _router = await builder.spawn();

      final engine = HiveSyncEngine(
        _db,
        localNodeId: endpoint.id.toZ32(),
        resolveImagePath: _resolveImagePath,
      );
      await engine.initialize();
      _engine = engine;

      _localOpSub = engine.onLocalOpRecorded.listen((_) {
        if (isPaired) {
          _scheduleDebouncedSync();
        }
      });

      _addrWatchSub = endpoint.watchAddr().listen((_) {
        if (_activeInvite != null && !_activeInvite!.isExpired) {
          // Refresh QR address when home relay or IP comes online.
          _activeInvite = SyncPairingInvite(
            addrBase64: base64UrlEncode(endpoint.addr.encode()),
            token: _activeInvite!.token,
            deviceName: deviceName,
            expiresAt: _activeInvite!.expiresAt,
          );
          notifyListeners();
        }
      });

      _lastError = null;
      _setStatus(isPaired ? P2PSyncStatus.idle : P2PSyncStatus.unpaired);

      if (enableAutoSyncTimer) {
        _periodicTimer?.cancel();
        _periodicTimer = Timer.periodic(const Duration(seconds: 30), (_) {
          if (isPaired && _status != P2PSyncStatus.syncing) {
            unawaited(syncNow(silent: true));
          }
        });
      }

      if (isPaired) {
        await engine.ensureInitialSnapshotCaptured();
        unawaited(syncNow(silent: true));
      }
    } catch (error, stackTrace) {
      _log.warning('Failed to start P2P Iroh sync service', error, stackTrace);
      _lastError = error.toString();
      _setStatus(P2PSyncStatus.error);
    }
  }

  Future<void> stop() async {
    _debounceTimer?.cancel();
    _debounceTimer = null;
    _periodicTimer?.cancel();
    _periodicTimer = null;
    await _localOpSub?.cancel();
    _localOpSub = null;
    await _addrWatchSub?.cancel();
    _addrWatchSub = null;
    await _engine?.dispose();
    _engine = null;
    final router = _router;
    _router = null;
    if (router != null) {
      try {
        await router.shutdown();
      } catch (_) {}
    }
    final ep = _endpoint;
    _endpoint = null;
    if (ep != null && !ep.isClosed) {
      try {
        await ep.close();
      } catch (_) {}
    }
    _activeInvite = null;
    _setStatus(P2PSyncStatus.stopped);
  }

  Future<void> setDeviceName(String name) async {
    final trimmed = name.trim();
    if (trimmed.isEmpty) return;
    await _identityStore.setDeviceName(trimmed);
    _deviceName = trimmed;
    notifyListeners();
  }

  /// Generates a short-lived one-time pairing invite (valid for 5 minutes)
  /// to be shown as a QR code or copied to the other device.
  Future<SyncPairingInvite> createPairingInvite({
    Duration validFor = const Duration(minutes: 5),
  }) async {
    if (!isRunning) {
      await start();
    }
    final ep = _endpoint;
    if (ep == null) {
      throw StateError('Iroh P2P endpoint is not running');
    }
    // Wait briefly for relay/address discovery if relay URLs aren't ready yet.
    if (ep.addr.relayUrls.isEmpty && _relayMode != RelayMode.disabled) {
      try {
        await ep
            .watchAddr()
            .firstWhere((a) => a.relayUrls.isNotEmpty)
            .timeout(const Duration(seconds: 3));
      } catch (_) {
        // Proceed with direct IP addresses if relay is slow/offline (LAN mode).
      }
    }
    final rng = Random.secure();
    final tokenBytes = Uint8List.fromList(
      List<int>.generate(16, (_) => rng.nextInt(256)),
    );
    final invite = SyncPairingInvite(
      addrBase64: base64UrlEncode(ep.addr.encode()),
      token: base64UrlEncode(tokenBytes),
      deviceName: deviceName,
      expiresAt: DateTime.now().toUtc().add(validFor),
    );
    _activeInvite = invite;
    notifyListeners();
    return invite;
  }

  void cancelPairingInvite() {
    _activeInvite = null;
    notifyListeners();
  }

  /// Redeems a pairing invite scanned from the other device's QR code (or
  /// pasted as text), mutually authenticates over Iroh QUIC, saves the peer,
  /// and runs the initial two-way sync.
  Future<SyncPairedPeer> pairWithInvite(SyncPairingInvite invite) async {
    if (invite.isExpired) {
      throw StateError('Pairing code expired. Generate a fresh code.');
    }
    if (!isRunning) {
      await start();
    }
    final ep = _endpoint;
    final engine = _engine;
    if (ep == null || engine == null) {
      throw StateError('Iroh P2P endpoint is not running');
    }

    final remoteAddr = EndpointAddr.decode(base64Url.decode(invite.addrBase64));
    if (remoteAddr.id.toZ32() == ep.id.toZ32()) {
      throw StateError('Cannot pair a device with itself.');
    }

    _setStatus(P2PSyncStatus.syncing);
    Connection? conn;
    try {
      conn = await ep
          .connect(remoteAddr, alpnBytes)
          .timeout(const Duration(seconds: 20));
      final (send, recv) = await conn.openBi();
      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.pairRequest,
        'token': invite.token,
        'deviceName': deviceName,
        'addr': base64UrlEncode(ep.addr.encode()),
      });
      await send.finish();

      final reply = await SyncWireCodec.readMessage(
        recv,
      ).timeout(const Duration(seconds: 15));
      if (reply == null) {
        throw StateError('Peer closed connection before confirming pairing');
      }
      if (reply['type'] != SyncMsgType.pairAccept) {
        final reason = reply['reason'] ?? 'Pairing rejected by peer';
        throw StateError('Pairing failed: $reason');
      }

      final peer = SyncPairedPeer(
        endpointId: conn.remoteId.toZ32(),
        name: (reply['deviceName'] as String?) ?? invite.deviceName,
        lastAddrBase64: (reply['addr'] as String?) ?? invite.addrBase64,
        pairedAt: DateTime.now().toUtc(),
      );
      _pairedPeer = peer;
      await _identityStore.savePairedPeer(peer);
      await engine.ensureInitialSnapshotCaptured();

      // Immediately perform initial two-way sync over the live connection.
      await _runInitiatorSyncOnConnection(conn, peer);

      _lastError = null;
      _setStatus(P2PSyncStatus.idle);
      return _pairedPeer!;
    } catch (e) {
      _lastError = e.toString();
      _setStatus(isPaired ? P2PSyncStatus.error : P2PSyncStatus.unpaired);
      rethrow;
    } finally {
      try {
        conn?.close();
      } catch (_) {}
    }
  }

  /// Clears the trusted paired peer on this device.
  Future<void> unpair() async {
    _pairedPeer = null;
    _activeInvite = null;
    _lastError = null;
    await _identityStore.clearPairedPeer();
    _setStatus(P2PSyncStatus.unpaired);
  }

  /// Triggers an immediate two-way delta sync with the paired peer.
  Future<bool> syncNow({bool silent = false}) async {
    final peer = _pairedPeer;
    final ep = _endpoint;
    final engine = _engine;
    if (peer == null || ep == null || ep.isClosed || engine == null) {
      return false;
    }

    return _syncLock.synchronized(() async {
      _setStatus(P2PSyncStatus.syncing);
      Connection? conn;
      try {
        await engine.ensureInitialSnapshotCaptured();
        conn = await _dialPeer(ep, peer);
        await _runInitiatorSyncOnConnection(conn, peer);
        _lastError = null;
        _setStatus(P2PSyncStatus.idle);
        return true;
      } catch (e, stackTrace) {
        if (!silent) {
          _log.warning('P2P sync failed: $e', e, stackTrace);
          _lastError = e.toString();
          _setStatus(P2PSyncStatus.error);
        } else {
          // Peer is likely offline or asleep; stay quiet and keep idle.
          _log.fine('Background P2P sync skipped (peer unreachable): $e');
          _setStatus(P2PSyncStatus.idle);
        }
        return false;
      } finally {
        try {
          conn?.close();
        } catch (_) {}
      }
    });
  }

  /// Called by `WidgetsBindingObserver` when the app returns to foreground.
  void onAppResumed() {
    if (isPaired && isRunning) {
      unawaited(syncNow(silent: true));
    }
  }

  // ---------------------------------------------------------------------------
  // Internal Iroh Connection & Sync Protocol
  // ---------------------------------------------------------------------------

  Future<Connection> _dialPeer(Endpoint ep, SyncPairedPeer peer) async {
    // Prefer cached full EndpointAddr (includes relay + last known direct IP).
    if (peer.lastAddrBase64 != null) {
      try {
        final cached = EndpointAddr.decode(
          base64Url.decode(peer.lastAddrBase64!),
        );
        return await ep
            .connect(cached, alpnBytes)
            .timeout(const Duration(seconds: 12));
      } catch (_) {
        // Fall through to pure EndpointId lookup via Iroh DNS/Pkarr.
      }
    }
    final idOnlyAddr = EndpointAddr(PublicKey.fromZ32(peer.endpointId));
    return ep
        .connect(idOnlyAddr, alpnBytes)
        .timeout(const Duration(seconds: 15));
  }

  Future<void> _handleIncomingConnection(Connection conn) async {
    try {
      while (true) {
        final (SendStream send, RecvStream recv) = await conn.acceptBi();
        await _handleIncomingStream(conn, send, recv);
      }
    } on IrohConnectionException {
      // Peer closed the connection normally after completing sync.
    } on IrohStreamException {
      // Stream ended.
    } catch (e, stackTrace) {
      _log.warning('Error handling incoming P2P connection', e, stackTrace);
    }
  }

  Future<void> _handleIncomingStream(
    Connection conn,
    SendStream send,
    RecvStream recv,
  ) async {
    final firstMsg = await SyncWireCodec.readMessage(recv);
    if (firstMsg == null) return;
    final type = firstMsg['type'] as String?;

    if (type == SyncMsgType.pairRequest) {
      await _handlePairRequest(conn, firstMsg, send);
      return;
    }

    final remoteId = conn.remoteId.toZ32();
    final peer = _pairedPeer;
    if (peer == null || peer.endpointId != remoteId) {
      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.unauthorized,
      });
      await send.finish();
      return;
    }

    if (type == SyncMsgType.syncHello) {
      await _syncLock.synchronized(() async {
        _setStatus(P2PSyncStatus.syncing);
        try {
          await _handleResponderSyncStream(conn, peer, firstMsg, send, recv);
          _lastError = null;
          _setStatus(P2PSyncStatus.idle);
        } catch (e, st) {
          _log.warning('Responder sync error', e, st);
          _lastError = e.toString();
          _setStatus(P2PSyncStatus.error);
        }
      });
    }
  }

  Future<void> _handlePairRequest(
    Connection conn,
    Map<String, dynamic> msg,
    SendStream send,
  ) async {
    final invite = activeInvite;
    final token = msg['token'] as String?;
    if (invite == null ||
        token == null ||
        !_constantTimeEquals(invite.token, token)) {
      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.pairReject,
        'reason': 'Invalid or expired pairing code',
      });
      await send.finish();
      return;
    }

    final peer = SyncPairedPeer(
      endpointId: conn.remoteId.toZ32(),
      name: (msg['deviceName'] as String?) ?? 'Paired device',
      lastAddrBase64: msg['addr'] as String?,
      pairedAt: DateTime.now().toUtc(),
    );
    _pairedPeer = peer;
    _activeInvite = null;
    await _identityStore.savePairedPeer(peer);
    await _engine?.ensureInitialSnapshotCaptured();

    await SyncWireCodec.writeMessage(send, {
      'type': SyncMsgType.pairAccept,
      'deviceName': deviceName,
      'addr': base64UrlEncode(_endpoint!.addr.encode()),
    });
    await send.finish();
    _setStatus(P2PSyncStatus.idle);
  }

  Future<void> _runInitiatorSyncOnConnection(
    Connection conn,
    SyncPairedPeer peer,
  ) async {
    final engine = _engine!;
    final ep = _endpoint!;
    var totalApplied = 0;
    var touchedActive = false;

    // Loop in batches until both sides report caught-up sequences.
    while (true) {
      final (send, recv) = await conn.openBi();
      final myAckOfPeer = engine.getPeerAckSeq(peer.endpointId);
      final myLatest = engine.localSeq;

      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.syncHello,
        'deviceName': deviceName,
        'addr': base64UrlEncode(ep.addr.encode()),
        'ackPeerSeq': myAckOfPeer,
        'myLatestSeq': myLatest,
      });

      final helloAck = await SyncWireCodec.readMessage(recv);
      if (helloAck == null || helloAck['type'] != SyncMsgType.syncHelloAck) {
        throw StateError('Peer rejected sync session (${helloAck?['type']})');
      }

      final peerAckOfMe = (helloAck['ackPeerSeq'] as num).toInt();
      final peerLatest = (helloAck['myLatestSeq'] as num).toInt();
      final updatedAddr = helloAck['addr'] as String?;
      final updatedName = helloAck['deviceName'] as String?;

      final outgoingOps = engine.localOpsSince(
        peerAckOfMe,
        limit: _opsBatchLimit,
      );
      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.syncOps,
        'ops': [for (final op in outgoingOps) op.toJson()],
      });

      final opsReply = await SyncWireCodec.readMessage(recv);
      if (opsReply == null || opsReply['type'] != SyncMsgType.syncOpsReply) {
        throw StateError('Unexpected sync ops reply');
      }

      final peerWantImages =
          (opsReply['wantImages'] as List<dynamic>?)?.cast<String>() ??
          const <String>[];
      final incomingOps = ((opsReply['ops'] as List<dynamic>?) ?? const [])
          .map((e) => SyncOp.fromJson(Map<String, dynamic>.from(e as Map)))
          .toList();

      final applyResult = await engine.applyRemoteOps(
        peer.endpointId,
        incomingOps,
      );
      totalApplied += applyResult.appliedCount;
      touchedActive = touchedActive || applyResult.touchedActiveProfile;

      // Send images requested by responder and ask for images we are missing.
      final blobsToSend = <Map<String, String>>[];
      for (final rel in peerWantImages) {
        final bytes = await engine.readImageBlob(rel);
        if (bytes != null) {
          blobsToSend.add({'path': rel, 'data': base64Encode(bytes)});
        }
      }
      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.syncBlobs,
        'blobs': blobsToSend,
        'wantImages': applyResult.missingImagePaths,
      });
      await send.finish();

      final blobsReply = await SyncWireCodec.readMessage(recv);
      if (blobsReply != null &&
          blobsReply['type'] == SyncMsgType.syncBlobsReply) {
        final receivedBlobs =
            (blobsReply['blobs'] as List<dynamic>?) ?? const [];
        for (final entry in receivedBlobs) {
          final map = Map<String, dynamic>.from(entry as Map);
          final path = map['path'] as String?;
          final data = map['data'] as String?;
          if (path != null && data != null) {
            await engine.writeImageBlob(path, base64Decode(data));
          }
        }
      }

      final now = DateTime.now().toUtc();
      _lastSyncedAt = now;
      _pairedPeer = peer.copyWith(
        name: updatedName ?? peer.name,
        lastAddrBase64: updatedAddr ?? peer.lastAddrBase64,
        lastSyncedAt: now,
      );
      await _identityStore.savePairedPeer(_pairedPeer!);

      final sentAll =
          outgoingOps.length < _opsBatchLimit ||
          (outgoingOps.isNotEmpty && outgoingOps.last.seq >= myLatest);
      final receivedAll =
          incomingOps.length < _opsBatchLimit ||
          engine.getPeerAckSeq(peer.endpointId) >= peerLatest;
      if (sentAll && receivedAll) break;
    }

    _lastAppliedRemoteOps = totalApplied;
    if (totalApplied > 0 && touchedActive) {
      await _onRemoteDataApplied?.call();
    }
  }

  Future<void> _handleResponderSyncStream(
    Connection conn,
    SyncPairedPeer peer,
    Map<String, dynamic> hello,
    SendStream send,
    RecvStream recv,
  ) async {
    final engine = _engine!;
    final ep = _endpoint!;
    await engine.ensureInitialSnapshotCaptured();

    final peerAckOfMe = (hello['ackPeerSeq'] as num).toInt();
    final updatedAddr = hello['addr'] as String?;
    final updatedName = hello['deviceName'] as String?;

    await SyncWireCodec.writeMessage(send, {
      'type': SyncMsgType.syncHelloAck,
      'deviceName': deviceName,
      'addr': base64UrlEncode(ep.addr.encode()),
      'ackPeerSeq': engine.getPeerAckSeq(peer.endpointId),
      'myLatestSeq': engine.localSeq,
    });

    final opsMsg = await SyncWireCodec.readMessage(recv);
    if (opsMsg == null || opsMsg['type'] != SyncMsgType.syncOps) return;

    final incomingOps = ((opsMsg['ops'] as List<dynamic>?) ?? const [])
        .map((e) => SyncOp.fromJson(Map<String, dynamic>.from(e as Map)))
        .toList();

    final applyResult = await engine.applyRemoteOps(
      peer.endpointId,
      incomingOps,
    );

    final outgoingOps = engine.localOpsSince(
      peerAckOfMe,
      limit: _opsBatchLimit,
    );

    await SyncWireCodec.writeMessage(send, {
      'type': SyncMsgType.syncOpsReply,
      'applied': applyResult.appliedCount,
      'wantImages': applyResult.missingImagePaths,
      'ops': [for (final op in outgoingOps) op.toJson()],
    });

    final blobsMsg = await SyncWireCodec.readMessage(recv);
    if (blobsMsg != null && blobsMsg['type'] == SyncMsgType.syncBlobs) {
      final receivedBlobs = (blobsMsg['blobs'] as List<dynamic>?) ?? const [];
      for (final entry in receivedBlobs) {
        final map = Map<String, dynamic>.from(entry as Map);
        final path = map['path'] as String?;
        final data = map['data'] as String?;
        if (path != null && data != null) {
          await engine.writeImageBlob(path, base64Decode(data));
        }
      }

      final peerWantImages =
          (blobsMsg['wantImages'] as List<dynamic>?)?.cast<String>() ??
          const <String>[];
      final blobsToSend = <Map<String, String>>[];
      for (final rel in peerWantImages) {
        final bytes = await engine.readImageBlob(rel);
        if (bytes != null) {
          blobsToSend.add({'path': rel, 'data': base64Encode(bytes)});
        }
      }

      await SyncWireCodec.writeMessage(send, {
        'type': SyncMsgType.syncBlobsReply,
        'blobs': blobsToSend,
      });
    }
    await send.finish();

    final now = DateTime.now().toUtc();
    _lastSyncedAt = now;
    _lastAppliedRemoteOps = applyResult.appliedCount;
    _pairedPeer = peer.copyWith(
      name: updatedName ?? peer.name,
      lastAddrBase64: updatedAddr ?? peer.lastAddrBase64,
      lastSyncedAt: now,
    );
    await _identityStore.savePairedPeer(_pairedPeer!);

    if (applyResult.appliedCount > 0 && applyResult.touchedActiveProfile) {
      await _onRemoteDataApplied?.call();
    }
  }

  void _scheduleDebouncedSync() {
    _debounceTimer?.cancel();
    _debounceTimer = Timer(const Duration(seconds: 2), () {
      if (isPaired && _status != P2PSyncStatus.syncing) {
        unawaited(syncNow(silent: true));
      }
    });
  }

  void _setStatus(P2PSyncStatus next) {
    _status = next;
    notifyListeners();
  }

  static bool _constantTimeEquals(String a, String b) {
    final aBytes = utf8.encode(a);
    final bBytes = utf8.encode(b);
    if (aBytes.length != bBytes.length) return false;
    var diff = 0;
    for (var i = 0; i < aBytes.length; i++) {
      diff |= aBytes[i] ^ bBytes[i];
    }
    return diff == 0;
  }
}
