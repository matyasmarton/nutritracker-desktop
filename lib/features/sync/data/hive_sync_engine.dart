import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:hive_ce/hive.dart';
import 'package:logging/logging.dart';
import 'package:opennutritracker/core/data/data_source/custom_activity_template_dbo.dart';
import 'package:opennutritracker/core/data/data_source/user_activity_dbo.dart';
import 'package:opennutritracker/core/data/dbo/config_dbo.dart';
import 'package:opennutritracker/core/data/dbo/fasting_session_dbo.dart';
import 'package:opennutritracker/core/data/dbo/favourite_meal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/intake_dbo.dart';
import 'package:opennutritracker/core/data/dbo/meal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/profile_dbo.dart';
import 'package:opennutritracker/core/data/dbo/recipe_dbo.dart';
import 'package:opennutritracker/core/data/dbo/tracked_day_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_dbo.dart';
import 'package:opennutritracker/core/data/dbo/water_intake_dbo.dart';
import 'package:opennutritracker/core/data/dbo/weight_log_dbo.dart';
import 'package:opennutritracker/core/utils/hive_db_provider.dart';
import 'package:opennutritracker/core/utils/user_image_storage.dart';
import 'package:opennutritracker/features/sync/data/sync_serializer.dart';
import 'package:opennutritracker/features/sync/domain/sync_clock.dart';
import 'package:opennutritracker/features/sync/domain/sync_op.dart';
import 'package:synchronized/synchronized.dart';

/// Result of applying a batch of remote [SyncOp]s into the local Hive DB.
class SyncApplyResult {
  final int appliedCount;
  final int skippedCount;
  final List<String> missingImagePaths;
  final bool touchedActiveProfile;

  const SyncApplyResult({
    required this.appliedCount,
    required this.skippedCount,
    required this.missingImagePaths,
    required this.touchedActiveProfile,
  });
}

/// Watches local encrypted Hive boxes, records deterministic HLC-ordered
/// op-log entries (with delete tombstones), and merges incoming remote ops
/// from a paired peer without echoing them back.
class HiveSyncEngine {
  static const syncOpLogBoxName = 'P2PSyncOpLogBox';
  static const syncStateBoxName = 'P2PSyncStateBox';

  static const _localSeqKey = 'local_seq';
  static const _hlcKey = 'hlc';
  static const _snapshotSeededKey = 'snapshot_seeded';
  static const _entityHlcPrefix = 'ehlc:';
  static const _peerAckPrefix = 'ack:';

  static const _userHiveKey = 'UserKey';
  static const _configHiveKey = 'ConfigKey';

  final _log = Logger('HiveSyncEngine');
  final HiveDBProvider _db;
  final String localNodeId;
  final Future<String> Function(String relativePath) _resolveImagePath;

  late final Box<String> _opLogBox;
  late final Box<String> _stateBox;
  late final HybridLogicalClock _clock;

  final _lock = Lock();
  final _localChangeController = StreamController<SyncOp>.broadcast();
  final List<StreamSubscription<BoxEvent>> _globalSubs = [];
  final List<StreamSubscription<BoxEvent>> _profileSubs = [];

  /// Maps `(boxName -> (hiveKey -> canonicalEntityId))` so deletes on
  /// auto-increment boxes know which entity ID was removed.
  final Map<String, Map<dynamic, String>> _keyIndex = {};

  bool _initialized = false;
  bool _applyingRemote = false;

  HiveSyncEngine(
    this._db, {
    required this.localNodeId,
    Future<String> Function(String relativePath)? resolveImagePath,
  }) : _resolveImagePath = resolveImagePath ?? UserImageStorage.absolutePath;

  Stream<SyncOp> get onLocalOpRecorded => _localChangeController.stream;

  int get localSeq => int.tryParse(_stateBox.get(_localSeqKey) ?? '') ?? 0;

  int getPeerAckSeq(String peerId) =>
      int.tryParse(_stateBox.get('$_peerAckPrefix$peerId') ?? '') ?? 0;

  Future<void> setPeerAckSeq(String peerId, int seq) async {
    final current = getPeerAckSeq(peerId);
    if (seq > current) {
      await _stateBox.put('$_peerAckPrefix$peerId', '$seq');
    }
  }

  /// Opens the encrypted sync boxes and attaches watchers to all global and
  /// active-profile Hive boxes.
  Future<void> initialize() async {
    if (_initialized) return;
    _opLogBox = await _db.openAuxiliaryEncryptedBox<String>(syncOpLogBoxName);
    _stateBox = await _db.openAuxiliaryEncryptedBox<String>(syncStateBoxName);

    final savedHlcRaw = _stateBox.get(_hlcKey);
    HlcTimestamp? initialHlc;
    if (savedHlcRaw != null) {
      try {
        initialHlc = HlcTimestamp.fromJson(
          jsonDecode(savedHlcRaw) as Map<String, dynamic>,
        );
      } catch (_) {}
    }
    _clock = HybridLogicalClock(nodeId: localNodeId, initial: initialHlc);

    _attachGlobalWatchers();
    _attachActiveProfileWatchers();
    _db.addListener(_onProfileSwitched);
    _initialized = true;
  }

  Future<void> dispose() async {
    if (!_initialized) return;
    _db.removeListener(_onProfileSwitched);
    for (final sub in [..._globalSubs, ..._profileSubs]) {
      await sub.cancel();
    }
    _globalSubs.clear();
    _profileSubs.clear();
    await _localChangeController.close();
    _initialized = false;
  }

  void _onProfileSwitched() {
    for (final sub in _profileSubs) {
      unawaited(sub.cancel());
    }
    _profileSubs.clear();
    _attachActiveProfileWatchers();
  }

  /// Captures all pre-existing Hive data as initial op-log entries once (e.g.
  /// the first time the user pairs a device that already has meals/history).
  Future<int> ensureInitialSnapshotCaptured() async {
    return _lock.synchronized(() async {
      if (_stateBox.get(_snapshotSeededKey) == '1') return 0;
      var recorded = 0;

      // Global boxes
      for (final p in _db.profileBox.values) {
        if (await _recordIfNewer(
          profileSuffix: SyncCollection.globalProfileSuffix,
          collection: SyncCollection.profile,
          entityId: p.id,
          payload: SyncSerializer.profileToJson(p),
          imagePaths: SyncSerializer.imagePathsForProfile(p),
        )) {
          recorded++;
        }
      }
      for (final m in _db.customMealBox.values) {
        final id = SyncSerializer.entityIdForCustomMeal(m);
        if (id == null) continue;
        if (await _recordIfNewer(
          profileSuffix: SyncCollection.globalProfileSuffix,
          collection: SyncCollection.customMeal,
          entityId: id,
          payload: m.toJson(),
          imagePaths: SyncSerializer.imagePathsForMeal(m),
        )) {
          recorded++;
        }
      }
      for (final r in _db.recipeBox.values) {
        if (await _recordIfNewer(
          profileSuffix: SyncCollection.globalProfileSuffix,
          collection: SyncCollection.recipe,
          entityId: SyncSerializer.entityIdForRecipe(r),
          payload: r.toJson(),
          imagePaths: SyncSerializer.imagePathsForRecipe(r),
        )) {
          recorded++;
        }
      }
      for (final t in _db.customActivityTemplateBox.values) {
        if (await _recordIfNewer(
          profileSuffix: SyncCollection.globalProfileSuffix,
          collection: SyncCollection.activityTemplate,
          entityId: SyncSerializer.entityIdForActivityTemplate(t),
          payload: t.toJson(),
        )) {
          recorded++;
        }
      }
      final appConfig = _db.appConfigBox.get(_configHiveKey);
      if (appConfig != null) {
        if (await _recordIfNewer(
          profileSuffix: SyncCollection.globalProfileSuffix,
          collection: SyncCollection.appConfig,
          entityId: _configHiveKey,
          payload: SyncSerializer.appConfigToJson(appConfig),
        )) {
          recorded++;
        }
      }

      // Active profile boxes
      recorded += await _snapshotProfileBoxes(
        suffix: _db.activeBoxSuffix,
        intakeBox: _db.intakeBox,
        activityBox: _db.userActivityBox,
        trackedDayBox: _db.trackedDayBox,
        weightLogBox: _db.weightLogBox,
        waterBox: _db.waterIntakeBox,
        fastingBox: _db.fastingBox,
        favouriteBox: _db.favouriteMealBox,
        userBox: _db.userBox,
        configBox: _db.configBox,
      );

      // Inactive profiles (if any exist)
      for (final profile in _db.profileBox.values) {
        if (profile.boxSuffix == _db.activeBoxSuffix) continue;
        final suffix = profile.boxSuffix;
        final intake = await _db.openScopedBox<IntakeDBO>(
          HiveDBProvider.intakeBoxName,
          suffix,
        );
        final activity = await _db.openScopedBox<UserActivityDBO>(
          HiveDBProvider.userActivityBoxName,
          suffix,
        );
        final tracked = await _db.openScopedBox<TrackedDayDBO>(
          HiveDBProvider.trackedDayBoxName,
          suffix,
        );
        final weight = await _db.openScopedBox<WeightLogDBO>(
          HiveDBProvider.weightLogBoxName,
          suffix,
        );
        final water = await _db.openScopedBox<WaterIntakeDBO>(
          HiveDBProvider.waterIntakeBoxName,
          suffix,
        );
        final fasting = await _db.openScopedBox<FastingSessionDBO>(
          HiveDBProvider.fastingBoxName,
          suffix,
        );
        final fav = await _db.openScopedBox<FavouriteMealDBO>(
          HiveDBProvider.favouriteMealBoxName,
          suffix,
        );
        final user = await _db.openScopedBox<UserDBO>(
          HiveDBProvider.userBoxName,
          suffix,
        );
        final cfg = await _db.openScopedBox<ConfigDBO>(
          HiveDBProvider.configBoxName,
          suffix,
        );
        try {
          recorded += await _snapshotProfileBoxes(
            suffix: suffix,
            intakeBox: intake,
            activityBox: activity,
            trackedDayBox: tracked,
            weightLogBox: weight,
            waterBox: water,
            fastingBox: fasting,
            favouriteBox: fav,
            userBox: user,
            configBox: cfg,
          );
        } finally {
          await _db.closeScopedBox<IntakeDBO>(
            HiveDBProvider.intakeBoxName,
            suffix,
          );
          await _db.closeScopedBox<UserActivityDBO>(
            HiveDBProvider.userActivityBoxName,
            suffix,
          );
          await _db.closeScopedBox<TrackedDayDBO>(
            HiveDBProvider.trackedDayBoxName,
            suffix,
          );
          await _db.closeScopedBox<WeightLogDBO>(
            HiveDBProvider.weightLogBoxName,
            suffix,
          );
          await _db.closeScopedBox<WaterIntakeDBO>(
            HiveDBProvider.waterIntakeBoxName,
            suffix,
          );
          await _db.closeScopedBox<FastingSessionDBO>(
            HiveDBProvider.fastingBoxName,
            suffix,
          );
          await _db.closeScopedBox<FavouriteMealDBO>(
            HiveDBProvider.favouriteMealBoxName,
            suffix,
          );
          await _db.closeScopedBox<UserDBO>(HiveDBProvider.userBoxName, suffix);
          await _db.closeScopedBox<ConfigDBO>(
            HiveDBProvider.configBoxName,
            suffix,
          );
        }
      }

      await _stateBox.put(_snapshotSeededKey, '1');
      _log.info('Captured initial P2P sync snapshot: $recorded ops');
      return recorded;
    });
  }

  Future<int> _snapshotProfileBoxes({
    required String suffix,
    required Box<IntakeDBO> intakeBox,
    required Box<UserActivityDBO> activityBox,
    required Box<TrackedDayDBO> trackedDayBox,
    required Box<WeightLogDBO> weightLogBox,
    required Box<WaterIntakeDBO> waterBox,
    required Box<FastingSessionDBO> fastingBox,
    required Box<FavouriteMealDBO> favouriteBox,
    required Box<UserDBO> userBox,
    required Box<ConfigDBO> configBox,
  }) async {
    var count = 0;
    for (final intake in intakeBox.values) {
      final id = SyncSerializer.entityIdForIntake(intake);
      if (id == null) continue;
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.intake,
        entityId: id,
        payload: intake.toJson(),
        imagePaths: SyncSerializer.imagePathsForIntake(intake),
      )) {
        count++;
      }
    }
    for (final act in activityBox.values) {
      final id = SyncSerializer.entityIdForActivity(act);
      if (id == null) continue;
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.activity,
        entityId: id,
        payload: act.toJson(),
      )) {
        count++;
      }
    }
    for (final td in trackedDayBox.values) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.trackedDay,
        entityId: SyncSerializer.entityIdForTrackedDay(td),
        payload: td.toJson(),
      )) {
        count++;
      }
    }
    for (final w in weightLogBox.values) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.weight,
        entityId: SyncSerializer.entityIdForWeightLog(w),
        payload: w.toJson(),
      )) {
        count++;
      }
    }
    for (final water in waterBox.values) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.water,
        entityId: SyncSerializer.entityIdForWaterIntake(water),
        payload: water.toJson(),
      )) {
        count++;
      }
    }
    for (final f in fastingBox.values) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.fasting,
        entityId: SyncSerializer.entityIdForFasting(f),
        payload: f.toJson(),
      )) {
        count++;
      }
    }
    for (final fav in favouriteBox.values) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.favourite,
        entityId: SyncSerializer.entityIdForFavourite(fav),
        payload: fav.toJson(),
        imagePaths: SyncSerializer.imagePathsForFavourite(fav),
      )) {
        count++;
      }
    }
    final user = userBox.get(_userHiveKey);
    if (user != null) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.user,
        entityId: _userHiveKey,
        payload: SyncSerializer.userToJson(user),
      )) {
        count++;
      }
    }
    final cfg = configBox.get(_configHiveKey);
    if (cfg != null) {
      if (await _recordIfNewer(
        profileSuffix: suffix,
        collection: SyncCollection.profileConfig,
        entityId: _configHiveKey,
        payload: cfg.toJson(),
      )) {
        count++;
      }
    }
    return count;
  }

  /// Returns all local ops with `seq > afterSeq`, ordered by ascending `seq`.
  List<SyncOp> localOpsSince(int afterSeq, {int limit = 500}) {
    final ops = <SyncOp>[];
    for (final raw in _opLogBox.values) {
      final op = SyncOp.decodeJson(raw);
      if (op.originId == localNodeId && op.seq > afterSeq) {
        ops.add(op);
      }
    }
    ops.sort((a, b) => a.seq.compareTo(b.seq));
    if (ops.length > limit) {
      return ops.sublist(0, limit);
    }
    return ops;
  }

  /// Applies a batch of remote [SyncOp]s using HLC Last-Write-Wins + delete
  /// tombstones, returning how many won and which referenced image blobs are
  /// not yet present locally.
  Future<SyncApplyResult> applyRemoteOps(
    String peerId,
    List<SyncOp> ops,
  ) async {
    return _lock.synchronized(() async {
      if (ops.isEmpty) {
        return const SyncApplyResult(
          appliedCount: 0,
          skippedCount: 0,
          missingImagePaths: [],
          touchedActiveProfile: false,
        );
      }

      var applied = 0;
      var skipped = 0;
      var touchedActive = false;
      var highestSeq = getPeerAckSeq(peerId);
      final missingImages = <String>{};

      _applyingRemote = true;
      try {
        for (final op in ops) {
          _clock.receive(op.hlc);
          if (op.originId == peerId && op.seq > highestSeq) {
            highestSeq = op.seq;
          }

          final existingHlc = _getEntityHlc(op.entityKey);
          if (existingHlc != null && op.hlc <= existingHlc) {
            skipped++;
            continue;
          }

          await _applySingleOp(op);
          await _setEntityHlc(op.entityKey, op.hlc);
          applied++;

          if (op.profileSuffix == SyncCollection.globalProfileSuffix ||
              op.profileSuffix == _db.activeBoxSuffix) {
            touchedActive = true;
          }

          if (op.kind == SyncOpKind.upsert) {
            for (final rel in op.imagePaths) {
              final sanitized = UserImageStorage.sanitizeRelative(rel);
              if (sanitized == null) continue;
              final abs = await _resolveImagePath(sanitized);
              if (!await File(abs).exists()) {
                missingImages.add(sanitized);
              }
            }
          }
        }
        await _persistClock();
        await setPeerAckSeq(peerId, highestSeq);
      } finally {
        _applyingRemote = false;
        _rebuildKeyIndexes();
      }

      return SyncApplyResult(
        appliedCount: applied,
        skippedCount: skipped,
        missingImagePaths: missingImages.toList(growable: false),
        touchedActiveProfile: touchedActive,
      );
    });
  }

  Future<Uint8List?> readImageBlob(String relativePath) async {
    final sanitized = UserImageStorage.sanitizeRelative(relativePath);
    if (sanitized == null) return null;
    final abs = await _resolveImagePath(sanitized);
    final file = File(abs);
    if (!await file.exists()) return null;
    return file.readAsBytes();
  }

  Future<bool> writeImageBlob(String relativePath, Uint8List bytes) async {
    final sanitized = UserImageStorage.sanitizeRelative(relativePath);
    if (sanitized == null) return false;
    final abs = await _resolveImagePath(sanitized);
    final file = File(abs);
    await file.parent.create(recursive: true);
    await file.writeAsBytes(bytes, flush: true);
    return true;
  }

  // ---------------------------------------------------------------------------
  // Watchers
  // ---------------------------------------------------------------------------

  void _attachGlobalWatchers() {
    _watchBox<ProfileDBO>(
      box: _db.profileBox,
      indexKey: HiveDBProvider.profileBoxName,
      profileSuffix: () => SyncCollection.globalProfileSuffix,
      collection: SyncCollection.profile,
      entityIdOf: (v) => v.id,
      toJson: SyncSerializer.profileToJson,
      imagesOf: SyncSerializer.imagePathsForProfile,
      subs: _globalSubs,
    );
    _watchBox<MealDBO>(
      box: _db.customMealBox,
      indexKey: HiveDBProvider.customMealBoxName,
      profileSuffix: () => SyncCollection.globalProfileSuffix,
      collection: SyncCollection.customMeal,
      entityIdOf: SyncSerializer.entityIdForCustomMeal,
      toJson: (v) => v.toJson(),
      imagesOf: SyncSerializer.imagePathsForMeal,
      subs: _globalSubs,
    );
    _watchBox<RecipeDBO>(
      box: _db.recipeBox,
      indexKey: HiveDBProvider.recipeBoxName,
      profileSuffix: () => SyncCollection.globalProfileSuffix,
      collection: SyncCollection.recipe,
      entityIdOf: SyncSerializer.entityIdForRecipe,
      toJson: (v) => v.toJson(),
      imagesOf: SyncSerializer.imagePathsForRecipe,
      subs: _globalSubs,
    );
    _watchBox<CustomActivityTemplateDBO>(
      box: _db.customActivityTemplateBox,
      indexKey: HiveDBProvider.customActivityTemplateBoxName,
      profileSuffix: () => SyncCollection.globalProfileSuffix,
      collection: SyncCollection.activityTemplate,
      entityIdOf: SyncSerializer.entityIdForActivityTemplate,
      toJson: (v) => v.toJson(),
      subs: _globalSubs,
    );
    _watchBox<ConfigDBO>(
      box: _db.appConfigBox,
      indexKey: HiveDBProvider.appConfigBoxName,
      profileSuffix: () => SyncCollection.globalProfileSuffix,
      collection: SyncCollection.appConfig,
      entityIdOf: (_) => _configHiveKey,
      toJson: SyncSerializer.appConfigToJson,
      subs: _globalSubs,
    );
  }

  void _attachActiveProfileWatchers() {
    final suffix = _db.activeBoxSuffix;
    _watchBox<IntakeDBO>(
      box: _db.intakeBox,
      indexKey: HiveDBProvider.boxNameFor(HiveDBProvider.intakeBoxName, suffix),
      profileSuffix: () => suffix,
      collection: SyncCollection.intake,
      entityIdOf: SyncSerializer.entityIdForIntake,
      toJson: (v) => v.toJson(),
      imagesOf: SyncSerializer.imagePathsForIntake,
      subs: _profileSubs,
    );
    _watchBox<UserActivityDBO>(
      box: _db.userActivityBox,
      indexKey: HiveDBProvider.boxNameFor(
        HiveDBProvider.userActivityBoxName,
        suffix,
      ),
      profileSuffix: () => suffix,
      collection: SyncCollection.activity,
      entityIdOf: SyncSerializer.entityIdForActivity,
      toJson: (v) => v.toJson(),
      subs: _profileSubs,
    );
    _watchBox<TrackedDayDBO>(
      box: _db.trackedDayBox,
      indexKey: HiveDBProvider.boxNameFor(
        HiveDBProvider.trackedDayBoxName,
        suffix,
      ),
      profileSuffix: () => suffix,
      collection: SyncCollection.trackedDay,
      entityIdOf: SyncSerializer.entityIdForTrackedDay,
      toJson: (v) => v.toJson(),
      subs: _profileSubs,
    );
    _watchBox<WeightLogDBO>(
      box: _db.weightLogBox,
      indexKey: HiveDBProvider.boxNameFor(
        HiveDBProvider.weightLogBoxName,
        suffix,
      ),
      profileSuffix: () => suffix,
      collection: SyncCollection.weight,
      entityIdOf: SyncSerializer.entityIdForWeightLog,
      toJson: (v) => v.toJson(),
      subs: _profileSubs,
    );
    _watchBox<WaterIntakeDBO>(
      box: _db.waterIntakeBox,
      indexKey: HiveDBProvider.boxNameFor(
        HiveDBProvider.waterIntakeBoxName,
        suffix,
      ),
      profileSuffix: () => suffix,
      collection: SyncCollection.water,
      entityIdOf: SyncSerializer.entityIdForWaterIntake,
      toJson: (v) => v.toJson(),
      subs: _profileSubs,
    );
    _watchBox<FastingSessionDBO>(
      box: _db.fastingBox,
      indexKey: HiveDBProvider.boxNameFor(
        HiveDBProvider.fastingBoxName,
        suffix,
      ),
      profileSuffix: () => suffix,
      collection: SyncCollection.fasting,
      entityIdOf: SyncSerializer.entityIdForFasting,
      toJson: (v) => v.toJson(),
      subs: _profileSubs,
    );
    _watchBox<FavouriteMealDBO>(
      box: _db.favouriteMealBox,
      indexKey: HiveDBProvider.boxNameFor(
        HiveDBProvider.favouriteMealBoxName,
        suffix,
      ),
      profileSuffix: () => suffix,
      collection: SyncCollection.favourite,
      entityIdOf: SyncSerializer.entityIdForFavourite,
      toJson: (v) => v.toJson(),
      imagesOf: SyncSerializer.imagePathsForFavourite,
      subs: _profileSubs,
    );
    _watchBox<UserDBO>(
      box: _db.userBox,
      indexKey: HiveDBProvider.boxNameFor(HiveDBProvider.userBoxName, suffix),
      profileSuffix: () => suffix,
      collection: SyncCollection.user,
      entityIdOf: (_) => _userHiveKey,
      toJson: SyncSerializer.userToJson,
      subs: _profileSubs,
    );
    _watchBox<ConfigDBO>(
      box: _db.configBox,
      indexKey: HiveDBProvider.boxNameFor(HiveDBProvider.configBoxName, suffix),
      profileSuffix: () => suffix,
      collection: SyncCollection.profileConfig,
      entityIdOf: (_) => _configHiveKey,
      toJson: (v) => v.toJson(),
      subs: _profileSubs,
    );
  }

  void _watchBox<T>({
    required Box<T> box,
    required String indexKey,
    required String Function() profileSuffix,
    required String collection,
    required String? Function(T value) entityIdOf,
    required Map<String, dynamic> Function(T value) toJson,
    List<String> Function(T value)? imagesOf,
    required List<StreamSubscription<BoxEvent>> subs,
  }) {
    final map = _keyIndex[indexKey] = <dynamic, String>{};
    for (final entry in box.toMap().entries) {
      final id = entityIdOf(entry.value);
      if (id != null) map[entry.key] = id;
    }

    final sub = box.watch().listen((event) {
      if (_applyingRemote) return;
      if (event.deleted) {
        final entityId = map.remove(event.key);
        if (entityId == null) return;
        // Do not emit a delete if another Hive key still holds the same id
        // (e.g. duplicate cleanup or copy-then-delete).
        if (map.values.contains(entityId)) return;
        unawaited(
          _recordLocalOp(
            profileSuffix: profileSuffix(),
            collection: collection,
            entityId: entityId,
            kind: SyncOpKind.delete,
          ),
        );
      } else {
        final value = event.value;
        if (value is! T) return;
        final entityId = entityIdOf(value);
        if (entityId == null) return;
        map[event.key] = entityId;
        unawaited(
          _recordLocalOp(
            profileSuffix: profileSuffix(),
            collection: collection,
            entityId: entityId,
            kind: SyncOpKind.upsert,
            payload: toJson(value),
            imagePaths: imagesOf?.call(value) ?? const [],
          ),
        );
      }
    });
    subs.add(sub);
  }

  void _rebuildKeyIndexes() {
    _reindex(_db.profileBox, HiveDBProvider.profileBoxName, (v) => v.id);
    _reindex(
      _db.customMealBox,
      HiveDBProvider.customMealBoxName,
      SyncSerializer.entityIdForCustomMeal,
    );
    _reindex(
      _db.recipeBox,
      HiveDBProvider.recipeBoxName,
      SyncSerializer.entityIdForRecipe,
    );
    _reindex(
      _db.customActivityTemplateBox,
      HiveDBProvider.customActivityTemplateBoxName,
      SyncSerializer.entityIdForActivityTemplate,
    );
    _reindex(
      _db.appConfigBox,
      HiveDBProvider.appConfigBoxName,
      (_) => _configHiveKey,
    );

    final s = _db.activeBoxSuffix;
    _reindex(
      _db.intakeBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.intakeBoxName, s),
      SyncSerializer.entityIdForIntake,
    );
    _reindex(
      _db.userActivityBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.userActivityBoxName, s),
      SyncSerializer.entityIdForActivity,
    );
    _reindex(
      _db.trackedDayBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.trackedDayBoxName, s),
      SyncSerializer.entityIdForTrackedDay,
    );
    _reindex(
      _db.weightLogBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.weightLogBoxName, s),
      SyncSerializer.entityIdForWeightLog,
    );
    _reindex(
      _db.waterIntakeBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.waterIntakeBoxName, s),
      SyncSerializer.entityIdForWaterIntake,
    );
    _reindex(
      _db.fastingBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.fastingBoxName, s),
      SyncSerializer.entityIdForFasting,
    );
    _reindex(
      _db.favouriteMealBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.favouriteMealBoxName, s),
      SyncSerializer.entityIdForFavourite,
    );
    _reindex(
      _db.userBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.userBoxName, s),
      (_) => _userHiveKey,
    );
    _reindex(
      _db.configBox,
      HiveDBProvider.boxNameFor(HiveDBProvider.configBoxName, s),
      (_) => _configHiveKey,
    );
  }

  void _reindex<T>(
    Box<T> box,
    String indexKey,
    String? Function(T value) entityIdOf,
  ) {
    final map = _keyIndex[indexKey];
    if (map == null) return;
    map.clear();
    for (final entry in box.toMap().entries) {
      final id = entityIdOf(entry.value);
      if (id != null) map[entry.key] = id;
    }
  }

  Future<bool> _recordIfNewer({
    required String profileSuffix,
    required String collection,
    required String entityId,
    required Map<String, dynamic> payload,
    List<String> imagePaths = const [],
  }) async {
    final entityKey = '$profileSuffix:$collection:$entityId';
    if (_getEntityHlc(entityKey) != null) return false;
    await _appendLocalOpUnsafe(
      profileSuffix: profileSuffix,
      collection: collection,
      entityId: entityId,
      kind: SyncOpKind.upsert,
      payload: payload,
      imagePaths: imagePaths,
    );
    return true;
  }

  Future<SyncOp> _recordLocalOp({
    required String profileSuffix,
    required String collection,
    required String entityId,
    required SyncOpKind kind,
    Map<String, dynamic>? payload,
    List<String> imagePaths = const [],
  }) {
    return _lock.synchronized(() async {
      final op = await _appendLocalOpUnsafe(
        profileSuffix: profileSuffix,
        collection: collection,
        entityId: entityId,
        kind: kind,
        payload: payload,
        imagePaths: imagePaths,
      );
      if (!_localChangeController.isClosed) {
        _localChangeController.add(op);
      }
      return op;
    });
  }

  Future<SyncOp> _appendLocalOpUnsafe({
    required String profileSuffix,
    required String collection,
    required String entityId,
    required SyncOpKind kind,
    Map<String, dynamic>? payload,
    List<String> imagePaths = const [],
  }) async {
    final nextSeq = localSeq + 1;
    final hlc = _clock.tick();
    final op = SyncOp(
      originId: localNodeId,
      seq: nextSeq,
      hlc: hlc,
      profileSuffix: profileSuffix,
      collection: collection,
      entityId: entityId,
      kind: kind,
      payload: payload,
      imagePaths: imagePaths,
    );
    await _opLogBox.put(op.logKey, op.encodeJson());
    await _stateBox.put(_localSeqKey, '$nextSeq');
    await _setEntityHlc(op.entityKey, hlc);
    await _persistClock();
    return op;
  }

  HlcTimestamp? _getEntityHlc(String entityKey) {
    final raw = _stateBox.get('$_entityHlcPrefix$entityKey');
    if (raw == null) return null;
    try {
      return HlcTimestamp.fromJson(jsonDecode(raw) as Map<String, dynamic>);
    } catch (_) {
      return null;
    }
  }

  Future<void> _setEntityHlc(String entityKey, HlcTimestamp hlc) async {
    await _stateBox.put(
      '$_entityHlcPrefix$entityKey',
      jsonEncode(hlc.toJson()),
    );
  }

  Future<void> _persistClock() async {
    await _stateBox.put(_hlcKey, jsonEncode(_clock.current.toJson()));
  }

  // ---------------------------------------------------------------------------
  // Remote Op Application
  // ---------------------------------------------------------------------------

  Future<void> _applySingleOp(SyncOp op) async {
    if (SyncCollection.isGlobal(op.collection)) {
      await _applyGlobalOp(op);
    } else {
      await _applyProfileOp(op);
    }
  }

  Future<void> _applyGlobalOp(SyncOp op) async {
    switch (op.collection) {
      case SyncCollection.profile:
        if (op.kind == SyncOpKind.delete) {
          await _db.profileBox.delete(op.entityId);
        } else if (op.payload != null) {
          final dbo = SyncSerializer.profileFromJson(op.payload!);
          await _db.profileBox.put(dbo.id, dbo);
        }
      case SyncCollection.customMeal:
        final box = _db.customMealBox;
        await _deleteMatching(
          box,
          (m) => SyncSerializer.entityIdForCustomMeal(m) == op.entityId,
        );
        if (op.kind == SyncOpKind.upsert && op.payload != null) {
          await box.add(MealDBO.fromJson(op.payload!));
        }
      case SyncCollection.recipe:
        final box = _db.recipeBox;
        await _deleteMatching(
          box,
          (r) => SyncSerializer.entityIdForRecipe(r) == op.entityId,
        );
        if (op.kind == SyncOpKind.upsert && op.payload != null) {
          await box.add(RecipeDBO.fromJson(op.payload!));
        }
      case SyncCollection.activityTemplate:
        final box = _db.customActivityTemplateBox;
        await _deleteMatching(
          box,
          (t) => SyncSerializer.entityIdForActivityTemplate(t) == op.entityId,
        );
        if (op.kind == SyncOpKind.upsert && op.payload != null) {
          await box.add(CustomActivityTemplateDBO.fromJson(op.payload!));
        }
      case SyncCollection.appConfig:
        if (op.kind == SyncOpKind.upsert && op.payload != null) {
          final merged = SyncSerializer.mergeAppConfig(
            _db.appConfigBox.get(_configHiveKey),
            op.payload!,
          );
          await _db.appConfigBox.put(_configHiveKey, merged);
        }
    }
  }

  Future<void> _applyProfileOp(SyncOp op) async {
    final isActive = op.profileSuffix == _db.activeBoxSuffix;
    Future<void> withBox<T>(
      String baseName,
      Box<T> Function() activeGetter,
      Future<void> Function(Box<T> box) action,
    ) async {
      if (isActive) {
        await action(activeGetter());
      } else {
        final box = await _db.openScopedBox<T>(baseName, op.profileSuffix);
        try {
          await action(box);
        } finally {
          await _db.closeScopedBox<T>(baseName, op.profileSuffix);
        }
      }
    }

    switch (op.collection) {
      case SyncCollection.intake:
        await withBox<IntakeDBO>(
          HiveDBProvider.intakeBoxName,
          () => _db.intakeBox,
          (box) async {
            await _deleteMatching(
              box,
              (i) => SyncSerializer.entityIdForIntake(i) == op.entityId,
            );
            if (op.kind == SyncOpKind.upsert && op.payload != null) {
              await box.add(IntakeDBO.fromJson(op.payload!));
            }
          },
        );
      case SyncCollection.activity:
        await withBox<UserActivityDBO>(
          HiveDBProvider.userActivityBoxName,
          () => _db.userActivityBox,
          (box) async {
            await _deleteMatching(
              box,
              (a) => SyncSerializer.entityIdForActivity(a) == op.entityId,
            );
            if (op.kind == SyncOpKind.upsert && op.payload != null) {
              await box.add(UserActivityDBO.fromJson(op.payload!));
            }
          },
        );
      case SyncCollection.trackedDay:
        await withBox<TrackedDayDBO>(
          HiveDBProvider.trackedDayBoxName,
          () => _db.trackedDayBox,
          (box) async {
            if (op.kind == SyncOpKind.delete) {
              await box.delete(op.entityId);
            } else if (op.payload != null) {
              await box.put(op.entityId, TrackedDayDBO.fromJson(op.payload!));
            }
          },
        );
      case SyncCollection.weight:
        await withBox<WeightLogDBO>(
          HiveDBProvider.weightLogBoxName,
          () => _db.weightLogBox,
          (box) async {
            if (op.kind == SyncOpKind.delete) {
              await box.delete(op.entityId);
            } else if (op.payload != null) {
              await box.put(op.entityId, WeightLogDBO.fromJson(op.payload!));
            }
          },
        );
      case SyncCollection.water:
        await withBox<WaterIntakeDBO>(
          HiveDBProvider.waterIntakeBoxName,
          () => _db.waterIntakeBox,
          (box) async {
            if (op.kind == SyncOpKind.delete) {
              await box.delete(op.entityId);
            } else if (op.payload != null) {
              await box.put(op.entityId, WaterIntakeDBO.fromJson(op.payload!));
            }
          },
        );
      case SyncCollection.fasting:
        await withBox<FastingSessionDBO>(
          HiveDBProvider.fastingBoxName,
          () => _db.fastingBox,
          (box) async {
            if (op.kind == SyncOpKind.delete) {
              await box.delete(op.entityId);
            } else if (op.payload != null) {
              await box.put(
                op.entityId,
                FastingSessionDBO.fromJson(op.payload!),
              );
            }
          },
        );
      case SyncCollection.favourite:
        await withBox<FavouriteMealDBO>(
          HiveDBProvider.favouriteMealBoxName,
          () => _db.favouriteMealBox,
          (box) async {
            if (op.kind == SyncOpKind.delete) {
              await box.delete(op.entityId);
            } else if (op.payload != null) {
              await box.put(
                op.entityId,
                FavouriteMealDBO.fromJson(op.payload!),
              );
            }
          },
        );
      case SyncCollection.user:
        await withBox<UserDBO>(HiveDBProvider.userBoxName, () => _db.userBox, (
          box,
        ) async {
          if (op.kind == SyncOpKind.delete) {
            await box.delete(_userHiveKey);
          } else if (op.payload != null) {
            await box.put(
              _userHiveKey,
              SyncSerializer.userFromJson(op.payload!),
            );
          }
        });
      case SyncCollection.profileConfig:
        await withBox<ConfigDBO>(
          HiveDBProvider.configBoxName,
          () => _db.configBox,
          (box) async {
            if (op.kind == SyncOpKind.delete) {
              await box.delete(_configHiveKey);
            } else if (op.payload != null) {
              await box.put(_configHiveKey, ConfigDBO.fromJson(op.payload!));
            }
          },
        );
    }
  }

  Future<void> _deleteMatching<T>(
    Box<T> box,
    bool Function(T value) predicate,
  ) async {
    final keys = [
      for (final entry in box.toMap().entries)
        if (predicate(entry.value)) entry.key,
    ];
    if (keys.isNotEmpty) {
      await box.deleteAll(keys);
    }
  }
}
