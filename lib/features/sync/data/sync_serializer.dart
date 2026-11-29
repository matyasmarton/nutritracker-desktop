import 'package:opennutritracker/core/data/data_source/custom_activity_template_dbo.dart';
import 'package:opennutritracker/core/data/data_source/user_activity_dbo.dart';
import 'package:opennutritracker/core/data/dbo/app_theme_dbo.dart';
import 'package:opennutritracker/core/data/dbo/calories_profile_dbo.dart';
import 'package:opennutritracker/core/data/dbo/config_dbo.dart';
import 'package:opennutritracker/core/data/dbo/fasting_session_dbo.dart';
import 'package:opennutritracker/core/data/dbo/favourite_meal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/intake_dbo.dart';
import 'package:opennutritracker/core/data/dbo/meal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/profile_dbo.dart';
import 'package:opennutritracker/core/data/dbo/recipe_dbo.dart';
import 'package:opennutritracker/core/data/dbo/tracked_day_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_gender_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_pal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/user_weight_goal_dbo.dart';
import 'package:opennutritracker/core/data/dbo/water_intake_dbo.dart';
import 'package:opennutritracker/core/data/dbo/weight_log_dbo.dart';
import 'package:opennutritracker/core/utils/extensions.dart';
import 'package:opennutritracker/core/utils/user_image_storage.dart';

/// Lossless JSON serialization helpers for every synced Hive DBO, plus image
/// path extraction so referenced meal/recipe/profile photos travel with ops.
class SyncSerializer {
  /// Device-local `AppConfigBox` fields that must not overwrite another
  /// device's local state (Health Connect watermarks, tip-jar receipt flag,
  /// Android OS per-app locale sync seed, privacy policy notice seen).
  static const _deviceLocalAppConfigKeys = <String>{
    'healthImportEnabled',
    'healthWorkoutKcalMultiplier',
    'healthLastImportAt',
    'healthDeletedExternalIds',
    'healthDeletedWorkouts',
    'policyNoticeRevisionSeen',
    'localeSyncSeeded',
    'hasLeftTip',
    'notificationsEnabled',
    'notificationHour',
    'notificationMinute',
    'scannerPortraitLock',
  };

  static Map<String, dynamic> userToJson(UserDBO dbo) => {
    'birthday': dbo.birthday.toIso8601String(),
    'heightCM': dbo.heightCM,
    'weightKG': dbo.weightKG,
    'gender': dbo.gender.name,
    'goal': dbo.goal.name,
    'pal': dbo.pal.name,
    'weeklyWeightGoalKg': dbo.weeklyWeightGoalKg,
    'caloriesProfile': dbo.caloriesProfile?.name,
    'targetWeightKg': dbo.targetWeightKg,
    'caloriesTaperEnabled': dbo.caloriesTaperEnabled,
  };

  static UserDBO userFromJson(Map<String, dynamic> json) => UserDBO(
    birthday: DateTime.parse(json['birthday'] as String),
    heightCM: (json['heightCM'] as num).toDouble(),
    weightKG: (json['weightKG'] as num).toDouble(),
    gender: UserGenderDBO.values.byName(json['gender'] as String),
    goal: UserWeightGoalDBO.values.byName(json['goal'] as String),
    pal: UserPALDBO.values.byName(json['pal'] as String),
    weeklyWeightGoalKg: (json['weeklyWeightGoalKg'] as num?)?.toDouble(),
    caloriesProfile: json['caloriesProfile'] == null
        ? null
        : CaloriesProfileDBO.values.byName(json['caloriesProfile'] as String),
    targetWeightKg: (json['targetWeightKg'] as num?)?.toDouble(),
    caloriesTaperEnabled: (json['caloriesTaperEnabled'] as bool?) ?? false,
  );

  static Map<String, dynamic> profileToJson(ProfileDBO dbo) => {
    'id': dbo.id,
    'name': dbo.name,
    'imagePath': dbo.imagePath,
    'createdAt': dbo.createdAt.toIso8601String(),
    'boxSuffix': dbo.boxSuffix,
  };

  static ProfileDBO profileFromJson(Map<String, dynamic> json) => ProfileDBO(
    id: json['id'] as String,
    name: json['name'] as String,
    imagePath: json['imagePath'] as String?,
    createdAt: DateTime.parse(json['createdAt'] as String),
    boxSuffix: json['boxSuffix'] as String,
  );

  /// Serializes `AppConfigBox` without device-local hardware/store fields.
  static Map<String, dynamic> appConfigToJson(ConfigDBO dbo) {
    final map = Map<String, dynamic>.from(dbo.toJson());
    for (final key in _deviceLocalAppConfigKeys) {
      map.remove(key);
    }
    return map;
  }

  /// Merges incoming synced `AppConfigBox` fields on top of the local device's
  /// existing `AppConfigBox` so device-local settings stay intact.
  static ConfigDBO mergeAppConfig(
    ConfigDBO? local,
    Map<String, dynamic> remoteJson,
  ) {
    final base = local?.toJson() ?? ConfigDBO.empty().toJson();
    final merged = Map<String, dynamic>.from(base);
    for (final entry in remoteJson.entries) {
      if (_deviceLocalAppConfigKeys.contains(entry.key)) continue;
      merged[entry.key] = entry.value;
    }
    // Preserve enum safety if an unknown theme arrives from a newer build.
    if (merged['selectedAppTheme'] is String) {
      final name = merged['selectedAppTheme'] as String;
      final known = AppThemeDBO.values.any((e) => e.name == name);
      if (!known) {
        merged['selectedAppTheme'] = AppThemeDBO.system.name;
      }
    }
    return ConfigDBO.fromJson(merged);
  }

  static String? entityIdForIntake(IntakeDBO dbo) =>
      dbo.id.trim().isEmpty ? null : dbo.id;

  static String? entityIdForActivity(UserActivityDBO dbo) =>
      dbo.id.trim().isEmpty ? null : dbo.id;

  static String entityIdForTrackedDay(TrackedDayDBO dbo) =>
      dbo.day.toParsedDay();

  static String entityIdForWeightLog(WeightLogDBO dbo) =>
      dbo.date.toParsedDay();

  static String entityIdForWaterIntake(WaterIntakeDBO dbo) => dbo.id;

  static String entityIdForFasting(FastingSessionDBO dbo) => dbo.id;

  static String entityIdForFavourite(FavouriteMealDBO dbo) => dbo.mealKey;

  static String? entityIdForCustomMeal(MealDBO dbo) {
    final id = dbo.code ?? dbo.name;
    if (id == null || id.trim().isEmpty) return null;
    return id;
  }

  static String entityIdForRecipe(RecipeDBO dbo) => dbo.id;

  static String entityIdForActivityTemplate(CustomActivityTemplateDBO dbo) =>
      dbo.name;

  static List<String> imagePathsForMeal(MealDBO meal) {
    final path = meal.localImagePath;
    if (path == null) return const [];
    final sanitized = UserImageStorage.sanitizeRelative(path);
    return sanitized == null ? const [] : [sanitized];
  }

  static List<String> imagePathsForIntake(IntakeDBO dbo) =>
      imagePathsForMeal(dbo.meal);

  static List<String> imagePathsForFavourite(FavouriteMealDBO dbo) =>
      imagePathsForMeal(dbo.meal);

  static List<String> imagePathsForRecipe(RecipeDBO dbo) {
    final paths = <String>{};
    if (dbo.imagePath != null) {
      final s = UserImageStorage.sanitizeRelative(dbo.imagePath!);
      if (s != null) paths.add(s);
    }
    for (final ingredient in dbo.ingredients) {
      final p = ingredient.snapshotMeal.localImagePath;
      if (p != null) {
        final s = UserImageStorage.sanitizeRelative(p);
        if (s != null) paths.add(s);
      }
    }
    return paths.toList(growable: false);
  }

  static List<String> imagePathsForProfile(ProfileDBO dbo) {
    final path = dbo.imagePath;
    if (path == null) return const [];
    final sanitized = UserImageStorage.sanitizeRelative(path);
    return sanitized == null ? const [] : [sanitized];
  }
}
