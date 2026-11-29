import 'package:equatable/equatable.dart';

/// Hybrid Logical Clock (HLC) timestamp for deterministic Last-Write-Wins
/// conflict resolution across paired devices even when wall clocks drift.
class HlcTimestamp extends Equatable implements Comparable<HlcTimestamp> {
  final int wallMs;
  final int counter;
  final String nodeId;

  const HlcTimestamp({
    required this.wallMs,
    required this.counter,
    required this.nodeId,
  });

  static const zero = HlcTimestamp(wallMs: 0, counter: 0, nodeId: '');

  @override
  int compareTo(HlcTimestamp other) {
    final wallCmp = wallMs.compareTo(other.wallMs);
    if (wallCmp != 0) return wallCmp;
    final countCmp = counter.compareTo(other.counter);
    if (countCmp != 0) return countCmp;
    return nodeId.compareTo(other.nodeId);
  }

  bool operator >(HlcTimestamp other) => compareTo(other) > 0;
  bool operator >=(HlcTimestamp other) => compareTo(other) >= 0;
  bool operator <(HlcTimestamp other) => compareTo(other) < 0;
  bool operator <=(HlcTimestamp other) => compareTo(other) <= 0;

  Map<String, dynamic> toJson() => {'w': wallMs, 'c': counter, 'n': nodeId};

  factory HlcTimestamp.fromJson(Map<String, dynamic> json) {
    return HlcTimestamp(
      wallMs: (json['w'] as num).toInt(),
      counter: (json['c'] as num).toInt(),
      nodeId: json['n'] as String,
    );
  }

  @override
  List<Object?> get props => [wallMs, counter, nodeId];

  @override
  String toString() => '$wallMs:$counter:$nodeId';
}

/// Mutable HLC generator bound to a single device identity (`nodeId`).
class HybridLogicalClock {
  final String nodeId;
  final int Function() _nowMs;
  int _wallMs;
  int _counter;

  HybridLogicalClock({
    required this.nodeId,
    int Function()? nowMs,
    HlcTimestamp? initial,
  }) : _nowMs = nowMs ?? (() => DateTime.now().toUtc().millisecondsSinceEpoch),
       _wallMs = initial?.wallMs ?? 0,
       _counter = initial?.counter ?? 0;

  HlcTimestamp get current =>
      HlcTimestamp(wallMs: _wallMs, counter: _counter, nodeId: nodeId);

  /// Generates a strictly greater timestamp for a local mutation.
  HlcTimestamp tick() {
    final now = _nowMs();
    if (now > _wallMs) {
      _wallMs = now;
      _counter = 0;
    } else {
      _counter++;
    }
    return current;
  }

  /// Advances the local clock past [remote] and the local wall clock.
  HlcTimestamp receive(HlcTimestamp remote) {
    final now = _nowMs();
    if (now > _wallMs && now > remote.wallMs) {
      _wallMs = now;
      _counter = 0;
    } else if (_wallMs == remote.wallMs) {
      _counter = (_counter > remote.counter ? _counter : remote.counter) + 1;
    } else if (remote.wallMs > _wallMs) {
      _wallMs = remote.wallMs;
      _counter = remote.counter + 1;
    } else {
      _counter++;
    }
    return current;
  }
}
