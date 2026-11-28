import 'dart:async';
import 'dart:collection';

import 'package:clock/clock.dart' show clock;

/// Shared lifecycle for the runtimes created for one family key.
///
/// This type is internal to the package. A lifecycle becomes terminal when its
/// registry entry is evicted, invalidating old handles and their callbacks.
final class FamilyLifecycle {
  FamilyLifecycle(this._whenUnowned);

  final void Function() _whenUnowned;
  final Set<Object> _activeRuntimes = <Object>{};
  final Set<Object> _leasedRuntimes = <Object>{};
  final Set<void Function()> _teardown = <void Function()>{};
  bool _isTerminal = false;
  bool _isNotifyingTeardown = false;

  bool get isTerminal => _isTerminal;
  bool get hasActiveRuntime =>
      _activeRuntimes.isNotEmpty || _leasedRuntimes.isNotEmpty;

  void checkCurrent() {
    if (_isTerminal && !_isNotifyingTeardown) {
      throw StateError('This family handle was evicted. Acquire it again.');
    }
  }

  void register(void Function() teardown) {
    checkCurrent();
    _teardown.add(teardown);
  }

  void runtimeActivated(Object runtime) {
    checkCurrent();
    if (_activeRuntimes.add(runtime)) _whenUnowned();
  }

  void runtimeBecameIdle(Object runtime) {
    if (_activeRuntimes.remove(runtime) && _activeRuntimes.isEmpty) {
      _whenUnowned();
    }
  }

  void runtimeLeaseChanged(Object runtime, int leaseCount) {
    final changed = leaseCount > 0
        ? _leasedRuntimes.add(runtime)
        : _leasedRuntimes.remove(runtime);
    if (changed) _whenUnowned();
  }

  void evict() {
    if (_isTerminal) return;
    _isTerminal = true;
    final teardown = _teardown.toList(growable: false);
    _teardown.clear();
    _isNotifyingTeardown = true;
    try {
      for (final dispose in teardown) {
        try {
          dispose();
        } catch (_) {
          // Continue tearing down sibling runtimes after a faulty callback.
        }
      }
    } finally {
      _isNotifyingTeardown = false;
    }
    _activeRuntimes.clear();
    _leasedRuntimes.clear();
  }
}

/// Equality-keyed, lazily populated registry shared by source/resource families.
final class FamilyRegistry<K, V> {
  FamilyRegistry({
    required this.create,
    this.maxEntries = 64,
    this.idleTtl = const Duration(seconds: 30),
  }) : assert(maxEntries > 0),
       assert(!idleTtl.isNegative);

  final V Function(K key, FamilyLifecycle lifecycle) create;
  final int maxEntries;
  final Duration idleTtl;
  final LinkedHashMap<K, _FamilyEntry<V>> _entries =
      LinkedHashMap<K, _FamilyEntry<V>>();
  final Stopwatch _clock = clock.stopwatch()..start();
  Timer? _evictionTimer;
  int? _scheduledDeadline;
  bool _processingExpiry = false;
  bool _isDisposed = false;

  int get length => _entries.length;

  bool get isDisposed => _isDisposed;

  ({int active, int retained}) get diagnosticCounts {
    var active = 0;
    var retained = 0;
    for (final entry in _entries.values) {
      if (entry.lifecycle._activeRuntimes.isNotEmpty) active++;
      if (entry.lifecycle._leasedRuntimes.isNotEmpty) retained++;
    }
    return (active: active, retained: retained);
  }

  V operator [](K key) {
    if (_isDisposed) throw StateError('This family has been disposed.');
    final existing = _entries.remove(key);
    if (existing != null) {
      _entries[key] = existing;
      _refreshExpiry(key, existing);
      return existing.value;
    }

    _evictOneIfFull();
    late final _FamilyEntry<V> entry;
    final lifecycle = FamilyLifecycle(() {
      if (identical(_entries[key], entry) &&
          entry.lifecycleHasActiveRuntime == false) {
        _refreshExpiry(key, entry);
      } else {
        _clearExpiry(entry);
      }
    });
    entry = _FamilyEntry<V>(create(key, lifecycle), lifecycle);
    _entries[key] = entry;
    _refreshExpiry(key, entry);
    return entry.value;
  }

  bool evict(K key) {
    final entry = _entries.remove(key);
    if (entry == null) return false;
    final deadline = entry.expiresAtMicros;
    entry.expiresAtMicros = null;
    entry.lifecycle.evict();
    if (deadline != null && deadline == _scheduledDeadline) {
      _scheduleEarliestExpiry();
    }
    return true;
  }

  void dispose() {
    if (_isDisposed) return;
    _isDisposed = true;
    _evictionTimer?.cancel();
    _evictionTimer = null;
    _scheduledDeadline = null;
    for (final key in _entries.keys.toList(growable: false)) {
      evict(key);
    }
  }

  void _evictOneIfFull() {
    if (_entries.length < maxEntries) return;
    for (final key in _entries.keys.toList(growable: false)) {
      final entry = _entries[key]!;
      if (!entry.lifecycleHasActiveRuntime) {
        evict(key);
        return;
      }
    }
    // Actively observed or retained keys are intentionally allowed to exceed
    // the dormant-entry bound. They become eligible as soon as they go idle.
  }

  void _refreshExpiry(K key, _FamilyEntry<V> entry) {
    if (entry.lifecycleHasActiveRuntime ||
        entry.lifecycle.isTerminal ||
        _isDisposed) {
      _clearExpiry(entry);
      return;
    }
    final deadline = _clock.elapsedMicroseconds + idleTtl.inMicroseconds;
    entry.expiresAtMicros = deadline;
    final scheduled = _scheduledDeadline;
    if (scheduled == null || deadline < scheduled) {
      _scheduleExpiryAt(deadline);
    }
  }

  void _clearExpiry(_FamilyEntry<V> entry) {
    final deadline = entry.expiresAtMicros;
    entry.expiresAtMicros = null;
    if (deadline != null && deadline == _scheduledDeadline) {
      _scheduleEarliestExpiry();
    }
  }

  void _scheduleExpiryAt(int deadline) {
    _evictionTimer?.cancel();
    _scheduledDeadline = deadline;
    final remaining = deadline - _clock.elapsedMicroseconds;
    _evictionTimer = Timer(
      Duration(microseconds: remaining > 0 ? remaining : 0),
      _expireDueEntries,
    );
  }

  void _expireDueEntries() {
    _evictionTimer = null;
    _scheduledDeadline = null;
    if (_isDisposed) return;

    final now = _clock.elapsedMicroseconds;
    _processingExpiry = true;
    try {
      final expired = <K>[];
      for (final entry in _entries.entries) {
        final deadline = entry.value.expiresAtMicros;
        if (deadline != null && deadline <= now) expired.add(entry.key);
      }
      for (final key in expired) {
        final entry = _entries.remove(key);
        if (entry == null) continue;
        entry.expiresAtMicros = null;
        if (!entry.lifecycleHasActiveRuntime) entry.lifecycle.evict();
      }
    } finally {
      _processingExpiry = false;
    }
    _scheduleEarliestExpiry();
  }

  void _scheduleEarliestExpiry() {
    if (_isDisposed || _processingExpiry) return;
    int? earliest;
    for (final entry in _entries.values) {
      final deadline = entry.expiresAtMicros;
      if (deadline != null && (earliest == null || deadline < earliest)) {
        earliest = deadline;
      }
    }
    if (earliest == null) {
      _evictionTimer?.cancel();
      _evictionTimer = null;
      _scheduledDeadline = null;
    } else {
      _scheduleExpiryAt(earliest);
    }
  }
}

final class _FamilyEntry<V> {
  _FamilyEntry(this.value, this.lifecycle);

  final V value;
  final FamilyLifecycle lifecycle;
  int? expiresAtMicros;

  bool get lifecycleHasActiveRuntime => lifecycle.hasActiveRuntime;
}
