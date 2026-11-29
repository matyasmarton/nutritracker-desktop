import 'dart:convert';
import 'dart:io' show Platform;
import 'dart:math';
import 'dart:typed_data';

import 'package:flutter_secure_storage/flutter_secure_storage.dart';
import 'package:opennutritracker/core/utils/secure_app_storage_provider.dart';
import 'package:opennutritracker/features/sync/domain/sync_op.dart';

/// Persists this device's Iroh Ed25519 identity key, friendly name, and
/// trusted paired peer in platform secure storage (Keychain / Keystore).
abstract class SyncIdentityStore {
  Future<Uint8List> getOrCreateSecretKeyBytes();
  Future<String> getDeviceName();
  Future<void> setDeviceName(String name);
  Future<SyncPairedPeer?> getPairedPeer();
  Future<void> savePairedPeer(SyncPairedPeer peer);
  Future<void> clearPairedPeer();
}

class SecureSyncIdentityStore implements SyncIdentityStore {
  static const _secretKeyTag = 'IrohSyncSecretKey';
  static const _deviceNameTag = 'IrohSyncDeviceName';
  static const _pairedPeerTag = 'IrohSyncPairedPeer';

  final FlutterSecureStorage _storage;

  SecureSyncIdentityStore({FlutterSecureStorage? storage})
    : _storage = storage ?? SecureAppStorageProvider.secureAppStorage;

  @override
  Future<Uint8List> getOrCreateSecretKeyBytes() async {
    final existing = await _storage.read(key: _secretKeyTag);
    if (existing != null && existing.isNotEmpty) {
      final decoded = base64Url.decode(existing);
      if (decoded.length == 32) {
        return Uint8List.fromList(decoded);
      }
    }
    final rng = Random.secure();
    final key = Uint8List.fromList(
      List<int>.generate(32, (_) => rng.nextInt(256)),
    );
    await _storage.write(key: _secretKeyTag, value: base64UrlEncode(key));
    return key;
  }

  @override
  Future<String> getDeviceName() async {
    final stored = await _storage.read(key: _deviceNameTag);
    if (stored != null && stored.trim().isNotEmpty) return stored.trim();
    return _defaultDeviceName();
  }

  @override
  Future<void> setDeviceName(String name) async {
    final trimmed = name.trim();
    if (trimmed.isEmpty) return;
    await _storage.write(key: _deviceNameTag, value: trimmed);
  }

  @override
  Future<SyncPairedPeer?> getPairedPeer() async {
    final raw = await _storage.read(key: _pairedPeerTag);
    if (raw == null || raw.isEmpty) return null;
    try {
      return SyncPairedPeer.fromJson(jsonDecode(raw) as Map<String, dynamic>);
    } catch (_) {
      return null;
    }
  }

  @override
  Future<void> savePairedPeer(SyncPairedPeer peer) async {
    await _storage.write(key: _pairedPeerTag, value: jsonEncode(peer.toJson()));
  }

  @override
  Future<void> clearPairedPeer() async {
    await _storage.delete(key: _pairedPeerTag);
  }

  static String _defaultDeviceName() {
    if (Platform.isMacOS) return 'Mac';
    if (Platform.isAndroid) return 'Android Phone';
    if (Platform.isIOS) return 'iPhone';
    if (Platform.isLinux) return 'Linux Desktop';
    if (Platform.isWindows) return 'Windows PC';
    return 'OpenNutriTracker';
  }
}

/// In-memory implementation for unit and live P2P integration tests.
class MemorySyncIdentityStore implements SyncIdentityStore {
  Uint8List? _secretKey;
  String _deviceName;
  SyncPairedPeer? _pairedPeer;

  MemorySyncIdentityStore({String deviceName = 'TestDevice'})
    : _deviceName = deviceName;

  @override
  Future<Uint8List> getOrCreateSecretKeyBytes() async {
    if (_secretKey != null) return _secretKey!;
    final rng = Random.secure();
    _secretKey = Uint8List.fromList(
      List<int>.generate(32, (_) => rng.nextInt(256)),
    );
    return _secretKey!;
  }

  @override
  Future<String> getDeviceName() async => _deviceName;

  @override
  Future<void> setDeviceName(String name) async {
    _deviceName = name;
  }

  @override
  Future<SyncPairedPeer?> getPairedPeer() async => _pairedPeer;

  @override
  Future<void> savePairedPeer(SyncPairedPeer peer) async {
    _pairedPeer = peer;
  }

  @override
  Future<void> clearPairedPeer() async {
    _pairedPeer = null;
  }
}
