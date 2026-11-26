import 'dart:async';

import 'package:alien_signals/preset.dart' show setActiveSub;

import 'async_state.dart';
import 'observable_async_state.dart';

/// A temporary, independently released hold on a runtime.
final class RuntimeLease {
  RuntimeLease._(this._release);
  final void Function() _release;
  bool _isReleased = false;

  /// Whether this lease has already been released.
  bool get isReleased => _isReleased;

  /// Releases this lease once.
  void release() {
    if (_isReleased) return;
    _isReleased = true;
    _release();
  }
}

/// Internal operation boundaries for a source-like runtime.
enum RuntimePhase { dormant, activating, active, disposed }

/// A lightweight runtime controller used internally by source runtimes.
///
/// Declarations are inert. Tracked reads activate the runtime, and losing the
/// last observer schedules disposal after a microtask unless a lease or new
/// observer keeps it alive.
final class RuntimeHandle<T> {
  RuntimeHandle({
    AsyncState<T>? initial,
    required this.onActivate,
    required this.onDispose,
    this.onObserversChanged,
    this.onLeaseCountChanged,
  }) {
    _state = ObservableAsyncState<T>(
      initial ?? AsyncState<T>(),
      onObserversChanged: _handleObserverChange,
    );
  }

  late final ObservableAsyncState<T> _state;
  final void Function(int generation) onActivate;
  final void Function(int generation) onDispose;
  final void Function(bool hasObservers)? onObserversChanged;
  final void Function(int leaseCount)? onLeaseCountChanged;
  RuntimePhase _phase = RuntimePhase.dormant;
  int _generation = 0;
  int _runtimeEpoch = 0;
  int _disposalEpoch = 0;
  int _leaseCount = 0;
  int _activeLeaseCount = 0;

  /// Current runtime phase.
  RuntimePhase get phase => _phase;

  /// Current publication generation.
  int get generation => _generation;

  /// Identity of the active runtime, unchanged by logical run generations.
  int get runtimeEpoch => _runtimeEpoch;

  /// Whether the runtime currently has observers.
  bool get isObserved => _state.subs != null;

  /// The number of unreleased leases held on this runtime.
  int get retentionLeaseCount => _leaseCount;

  /// Whether a lease intentionally keeps the runtime active.
  bool get isActivelyRetained => _activeLeaseCount > 0;

  /// Tracked access to the current state; first observation activates runtime.
  AsyncState<T> call() => _state.get();

  /// Reads the current state without tracking or activating the runtime.
  AsyncState<T> peek() {
    final previous = setActiveSub(null);
    try {
      return _state.get();
    } finally {
      setActiveSub(previous);
    }
  }

  /// Acquires a lease that keeps the runtime active until released.
  RuntimeLease retain({bool activate = true, bool keepsActive = true}) {
    _leaseCount++;
    onLeaseCountChanged?.call(_leaseCount);
    _disposalEpoch++;
    if (keepsActive) _activeLeaseCount++;
    if (activate) _activate();
    return RuntimeLease._(() {
      _leaseCount--;
      if (keepsActive) _activeLeaseCount--;
      onLeaseCountChanged?.call(_leaseCount);
      _scheduleDisposalIfUnowned();
    });
  }

  /// Explicitly disposes the active runtime and invalidates its generation.
  void dispose() {
    _disposalEpoch++;
    _runtimeEpoch++;
    final oldGeneration = _generation;
    _generation++;
    _phase = RuntimePhase.disposed;
    onDispose(oldGeneration);
    _state.set(AsyncState<T>());
  }

  /// Starts a new logical generation, activating the runtime if necessary.
  int beginGeneration() {
    _activate();
    return ++_generation;
  }

  /// Publishes only if [generation] is still current and runtime isn't disposed.
  bool publishIfCurrent(int generation, AsyncState<T> state) {
    if (generation != _generation || _phase == RuntimePhase.disposed) {
      return false;
    }
    _state.set(state);
    return true;
  }

  void _handleObserverChange(bool hasObservers) {
    if (hasObservers) {
      _disposalEpoch++;
      _activate();
    } else {
      _scheduleDisposalIfUnowned();
    }
    onObserversChanged?.call(hasObservers);
  }

  void _activate() {
    if (_phase == RuntimePhase.active || _phase == RuntimePhase.activating) {
      return;
    }
    _phase = RuntimePhase.activating;
    _runtimeEpoch++;
    final generation = ++_generation;
    onActivate(generation);
    if (_phase == RuntimePhase.activating) _phase = RuntimePhase.active;
  }

  void _scheduleDisposalIfUnowned() {
    if (_state.subs != null ||
        _leaseCount > 0 ||
        _phase != RuntimePhase.active) {
      return;
    }
    final epoch = ++_disposalEpoch;
    scheduleMicrotask(() {
      if (epoch != _disposalEpoch ||
          _state.subs != null ||
          _leaseCount > 0 ||
          _phase != RuntimePhase.active) {
        return;
      }
      final oldGeneration = _generation;
      _runtimeEpoch++;
      _generation++;
      _phase = RuntimePhase.dormant;
      onDispose(oldGeneration);
      _state.set(AsyncState<T>());
    });
  }
}
