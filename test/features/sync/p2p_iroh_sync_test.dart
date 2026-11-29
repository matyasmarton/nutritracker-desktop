import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:flutter_test/flutter_test.dart';
import 'package:hive_ce/hive.dart';
import 'package:iroh_flutter/iroh_flutter.dart';
import 'package:opennutritracker/core/data/data_source/custom_activity_template_dbo.dart';
import 'package:opennutritracker/core/data/data_source/user_activity_dbo.dart';
import 'package:opennutritracker/core/data/dbo/config_dbo.dart';
import 'package:opennutritracker/core/data/dbo/fasting_session_dbo.dart';
import 'package:opennutritracker/core/data/dbo/favourite_meal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/intake_dbo.dart';
import 'package:opennutritracker/core/data/dbo/intake_type_dbo.dart';
import 'package:opennutritracker/core/data/dbo/meal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/meal_nutriments_dbo.dart';
import 'package:opennutritracker/core/data/dbo/profile_dbo.dart';
import 'package:opennutritracker/core/data/dbo/recipe_dbo.dart';
import 'package:opennutritracker/core/data/dbo/tracked_day_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_gender_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_pal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_weight_goal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/water_intake_dbo.dart';
import 'package:opennutritracker/core/data/dbo/weight_log_dbo.dart';
import 'package:opennutritracker/core/utils/hive_db_provider.dart';
import 'package:opennutritracker/features/sync/data/p2p_sync_service.dart';
import 'package:opennutritracker/features/sync/data/sync_identity_store.dart';
import 'package:opennutritracker/features/sync/data/sync_wire_protocol.dart';
import 'package:opennutritracker/features/sync/domain/sync_clock.dart';
import 'package:opennutritracker/features/sync/domain/sync_op.dart';
import 'package:opennutritracker/hive_registrar.g.dart';

/// Isolated in-process [HiveDBProvider] that namespaces all box names with
/// [prefix] so two independent encrypted peers can run side-by-side in one
/// Dart isolate against real Iroh QUIC endpoints.
class _NamespacedHiveDBProvider extends HiveDBProvider {
  final String prefix;
  final HiveAesCipher _testCipher;
  final List<Box<dynamic>> _openedBoxes = [];

  late final Box<ConfigDBO> _tAppConfig;
  late final Box<ConfigDBO> _tConfig;
  late final Box<IntakeDBO> _tIntake;
  late final Box<UserActivityDBO> _tActivity;
  late final Box<UserDBO> _tUser;
  late final Box<TrackedDayDBO> _tTrackedDay;
  late final Box<WeightLogDBO> _tWeight;
  late final Box<WaterIntakeDBO> _tWater;
  late final Box<FastingSessionDBO> _tFasting;
  late final Box<FavouriteMealDBO> _tFavourite;

  _NamespacedHiveDBProvider(this.prefix, Uint8List key)
    : _testCipher = HiveAesCipher(key);

  Future<void> openAll() async {
    profileBox = await _open<ProfileDBO>('ProfileBox');
    cachedOffMealBox = await _open<MealDBO>('CachedOffMealBox');
    cachedOffMealTimestampsBox = await _open<int>('CachedOffMealTimestampsBox');
    _tAppConfig = await _open<ConfigDBO>('AppConfigBox');
    customMealBox = await _open<MealDBO>('CustomMealBox');
    recipeBox = await _open<RecipeDBO>('RecipeBox');
    customActivityTemplateBox = await _open<CustomActivityTemplateDBO>(
      'CustomActivityTemplateBox',
    );

    _tConfig = await _open<ConfigDBO>('ConfigBox');
    _tIntake = await _open<IntakeDBO>('IntakeBox');
    _tActivity = await _open<UserActivityDBO>('UserActivityBox');
    _tUser = await _open<UserDBO>('UserBox');
    _tTrackedDay = await _open<TrackedDayDBO>('TrackedDayBox');
    _tWeight = await _open<WeightLogDBO>('WeightLogBox');
    _tWater = await _open<WaterIntakeDBO>('WaterIntakeBox');
    _tFasting = await _open<FastingSessionDBO>('FastingBox');
    _tFavourite = await _open<FavouriteMealDBO>('FavouriteMealBox');
  }

  Future<Box<E>> _open<E>(String base) async {
    final box = await Hive.openBox<E>(
      '${prefix}_$base',
      encryptionCipher: _testCipher,
      crashRecovery: false,
    );
    _openedBoxes.add(box);
    return box;
  }

  @override
  Box<ConfigDBO> get appConfigBox => _tAppConfig;
  @override
  Box<ConfigDBO> get configBox => _tConfig;
  @override
  Box<IntakeDBO> get intakeBox => _tIntake;
  @override
  Box<UserActivityDBO> get userActivityBox => _tActivity;
  @override
  Box<UserDBO> get userBox => _tUser;
  @override
  Box<TrackedDayDBO> get trackedDayBox => _tTrackedDay;
  @override
  Box<WeightLogDBO> get weightLogBox => _tWeight;
  @override
  Box<WaterIntakeDBO> get waterIntakeBox => _tWater;
  @override
  Box<FastingSessionDBO> get fastingBox => _tFasting;
  @override
  Box<FavouriteMealDBO> get favouriteMealBox => _tFavourite;

  @override
  Future<Box<E>> openAuxiliaryEncryptedBox<E>(String name) => _open<E>(name);

  @override
  Future<Box<E>> openScopedBox<E>(String baseName, String boxSuffix) =>
      _open<E>(HiveDBProvider.boxNameFor(baseName, boxSuffix));

  @override
  Future<void> closeScopedBox<E>(String baseName, String boxSuffix) async {
    final name = '${prefix}_${HiveDBProvider.boxNameFor(baseName, boxSuffix)}';
    if (Hive.isBoxOpen(name)) {
      await Hive.box<E>(name).close();
    }
  }

  Future<void> closeAll() async {
    for (final box in _openedBoxes) {
      if (box.isOpen) await box.close();
    }
    _openedBoxes.clear();
  }
}

IntakeDBO _sampleIntake(String id, String name, {String? imagePath}) =>
    IntakeDBO(
      id: id,
      unit: 'g',
      amount: 150,
      type: IntakeTypeDBO.lunch,
      dateTime: DateTime.utc(2026, 11, 29, 12, 30),
      meal: MealDBO(
        code: 'custom-$id',
        name: name,
        brands: null,
        thumbnailImageUrl: null,
        mainImageUrl: null,
        url: null,
        mealQuantity: '100',
        mealUnit: 'g',
        servingQuantity: 100,
        servingUnit: 'g',
        servingSize: '100 g',
        nutriments: MealNutrimentsDBO(
          energyKcal100: 250,
          carbohydrates100: 30,
          fat100: 8,
          proteins100: 15,
          sugars100: 2,
          saturatedFat100: 1.5,
          fiber100: 4,
        ),
        source: MealSourceDBO.custom,
        localImagePath: imagePath,
      ),
    );

void main() {
  group('HybridLogicalClock & SyncPairingInvite', () {
    test('HLC ticks monotonically and merges skewed remote clock', () {
      var now = 1000;
      final a = HybridLogicalClock(nodeId: 'peerA', nowMs: () => now);
      final t1 = a.tick();
      final t2 = a.tick();
      expect(t2 > t1, isTrue);

      final futureRemote = const HlcTimestamp(
        wallMs: 5000,
        counter: 3,
        nodeId: 'peerB',
      );
      final merged = a.receive(futureRemote);
      expect(merged > futureRemote, isTrue);
      expect(merged.wallMs, 5000);
      expect(merged.counter, 4);
    });

    test('SyncPairingInvite round-trips URI and detects expiry', () {
      final exp = DateTime.fromMillisecondsSinceEpoch(
        DateTime.now()
            .toUtc()
            .add(const Duration(minutes: 5))
            .millisecondsSinceEpoch,
        isUtc: true,
      );
      final invite = SyncPairingInvite(
        addrBase64: 'YWJjMTIz',
        token: 'secret-token-xyz',
        deviceName: 'MacBook Pro',
        expiresAt: exp,
      );
      final parsed = SyncPairingInvite.tryParse(invite.toUriString());
      expect(parsed, equals(invite));
      expect(parsed!.isExpired, isFalse);

      expect(SyncPairingInvite.tryParse('https://example.com'), isNull);
    });
  });

  group('Live Iroh QUIC P2P sync between paired peers', () {
    late Directory tempDir;
    late Directory phoneImagesDir;
    late Directory macImagesDir;
    late _NamespacedHiveDBProvider phoneDb;
    late _NamespacedHiveDBProvider macDb;
    late P2PSyncService phoneSync;
    late P2PSyncService macSync;

    setUpAll(() async {
      tempDir = await Directory.systemTemp.createTemp('ont_iroh_p2p_test_');
      phoneImagesDir = Directory('${tempDir.path}/phone_docs')..createSync();
      macImagesDir = Directory('${tempDir.path}/mac_docs')..createSync();
      Hive.init('${tempDir.path}/hive');
      Hive.registerAdapters();
    });

    tearDownAll(() async {
      await Hive.close();
      if (await tempDir.exists()) {
        await tempDir.delete(recursive: true);
      }
    });

    setUp(() async {
      phoneDb = _NamespacedHiveDBProvider(
        'phone_${DateTime.now().microsecondsSinceEpoch}',
        Uint8List.fromList(HiveDBProvider.generateNewHiveEncryptionKey()),
      );
      macDb = _NamespacedHiveDBProvider(
        'mac_${DateTime.now().microsecondsSinceEpoch}',
        Uint8List.fromList(HiveDBProvider.generateNewHiveEncryptionKey()),
      );
      await phoneDb.openAll();
      await macDb.openAll();

      phoneSync = P2PSyncService(
        phoneDb,
        identityStore: MemorySyncIdentityStore(deviceName: 'OnePlus'),
        resolveImagePath: (rel) async => '${phoneImagesDir.path}/$rel',
        relayMode: RelayMode.disabled,
      );
      macSync = P2PSyncService(
        macDb,
        identityStore: MemorySyncIdentityStore(deviceName: 'MacBook'),
        resolveImagePath: (rel) async => '${macImagesDir.path}/$rel',
        relayMode: RelayMode.disabled,
      );
    });

    tearDown(() async {
      await phoneSync.stop();
      await macSync.stop();
      await phoneDb.closeAll();
      await macDb.closeAll();
    });

    test(
      'pairs via QR invite, syncs pre-existing data + photo, rejects stranger, and propagates deletes',
      () async {
        // 1. Pre-populate Phone BEFORE pairing (simulating existing OnePlus install).
        const photoRel = 'meal_images/oats.webp';
        final photoBytes = Uint8List.fromList(utf8.encode('fake-webp-bytes'));
        final phonePhotoFile = File('${phoneImagesDir.path}/$photoRel');
        await phonePhotoFile.parent.create(recursive: true);
        await phonePhotoFile.writeAsBytes(photoBytes, flush: true);

        await phoneDb.userBox.put(
          'UserKey',
          UserDBO(
            birthday: DateTime.utc(1995, 5, 10),
            heightCM: 178,
            weightKG: 75,
            gender: UserGenderDBO.male,
            goal: UserWeightGoalDBO.maintainWeight,
            pal: UserPALDBO.active,
          ),
        );
        await phoneDb.intakeBox.add(
          _sampleIntake('intake-1', 'Overnight Oats', imagePath: photoRel),
        );
        await phoneDb.waterIntakeBox.put(
          'water-1',
          WaterIntakeDBO(
            id: 'water-1',
            dateTime: DateTime.utc(2026, 11, 29, 9, 0),
            amountMl: 350,
          ),
        );
        await phoneDb.weightLogBox.put(
          '2026-11-29',
          WeightLogDBO(date: DateTime.utc(2026, 11, 29), weightKg: 74.8),
        );

        // 2. Boot both real Iroh QUIC endpoints.
        await macSync.start(enableAutoSyncTimer: false);
        await phoneSync.start(enableAutoSyncTimer: false);
        expect(macSync.isRunning, isTrue);
        expect(phoneSync.isRunning, isTrue);

        // 3. Mac displays pairing QR; Phone scans/redeems it over Iroh QUIC.
        final invite = await macSync.createPairingInvite();
        final pairedPeer = await phoneSync.pairWithInvite(invite);
        expect(pairedPeer.name, 'MacBook');
        expect(macSync.pairedPeer?.name, 'OnePlus');

        // 4. Verify Mac received Phone's pre-existing records AND image blob.
        expect(macDb.userBox.get('UserKey')?.weightKG, 75);
        expect(macDb.intakeBox.values.map((i) => i.id), ['intake-1']);
        expect(macDb.waterIntakeBox.get('water-1')?.amountMl, 350);
        expect(macDb.weightLogBox.get('2026-11-29')?.weightKg, 74.8);

        final syncedPhoto = File('${macImagesDir.path}/$photoRel');
        expect(await syncedPhoto.exists(), isTrue);
        expect(await syncedPhoto.readAsBytes(), photoBytes);

        // 5. Verify an unpaired stranger is rejected by Mac.
        final stranger = await Endpoint.bind(relayMode: RelayMode.disabled);
        try {
          final conn = await stranger.connect(
            macSync.myEndpointAddr!,
            P2PSyncService.alpnBytes,
          );
          final (send, recv) = await conn.openBi();
          await SyncWireCodec.writeMessage(send, {
            'type': SyncMsgType.syncHello,
            'deviceName': 'Intruder',
            'ackPeerSeq': 0,
            'myLatestSeq': 0,
          });
          await send.finish();
          final resp = await SyncWireCodec.readMessage(recv);
          expect(resp?['type'], SyncMsgType.unauthorized);
          conn.close();
        } finally {
          await stranger.close();
        }

        // 6. Mac logs a new lunch AND deletes water-1; verify tombstone syncs to Phone.
        await macDb.intakeBox.add(_sampleIntake('intake-2', 'Grilled Salmon'));
        await macDb.waterIntakeBox.delete('water-1');
        // Allow box watcher microtasks to append ops.
        await Future<void>.delayed(const Duration(milliseconds: 100));

        final synced = await phoneSync.syncNow();
        expect(synced, isTrue);

        expect(phoneDb.intakeBox.values.map((i) => i.id).toSet(), {
          'intake-1',
          'intake-2',
        });
        expect(phoneDb.waterIntakeBox.get('water-1'), isNull);

        // 7. Re-syncing is idempotent (0 new remote ops applied).
        expect(await phoneSync.syncNow(), isTrue);
        expect(phoneSync.lastAppliedRemoteOps, 0);
      },
      timeout: const Timeout(Duration(seconds: 45)),
    );
  });
}
