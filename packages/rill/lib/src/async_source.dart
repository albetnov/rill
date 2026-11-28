import 'dart:async';

import 'package:alien_signals/alien_signals.dart' show Effect, effect;
import 'package:alien_signals/preset.dart' show setActiveSub;

import 'affect.dart';
import 'async_state.dart';
import 'family.dart';
import 'diagnostic_types.dart';
import 'run_outcome.dart';
import 'runtime_handle.dart';
import 'modifier.dart';

/// A lazy reactive handle for a Future or Stream value.
final class AsyncSource<T> {
  AsyncSource._(
    this._handle,
    this._kind,
    this._modifiers,
    this._familyLifecycle,
  );

  final RuntimeHandle<T> _handle;
  final _SourceKind _kind;
  final List<Modifier<NoInput, T>> _modifiers;
  FamilyLifecycle? _familyLifecycle;

  /// The lifecycle associated with this source's family entry, if any.
  FamilyLifecycle? get familyLifecycle => _familyLifecycle;

  /// Attaches this source to [lifecycle] and registers its teardown.
  void attachFamilyLifecycle(FamilyLifecycle lifecycle) {
    final existing = _familyLifecycle;
    if (existing != null && !identical(existing, lifecycle)) {
      throw StateError('A source runtime cannot belong to two family entries.');
    }
    _familyLifecycle = lifecycle;
    lifecycle.register(dispose);
    if (_handle.phase == RuntimePhase.active) {
      lifecycle.runtimeActivated(this);
    }
    if (_handle.isActivelyRetained) {
      lifecycle.runtimeLeaseChanged(this, 1);
    }
  }

  List<ModifierBinding<NoInput, T>> _bindings = <ModifierBinding<NoInput, T>>[];
  int _nextRunId = 0;
  CancellationScope? _currentFutureScope;
  Future<T>? _futureRun;
  StreamSubscription<T>? _subscription;
  Future<T>? _nextAuthoritative;
  Completer<T>? _nextCompleter;
  Effect? _dependencyDisposer;
  int _trackingEpoch = 0;
  bool _invalidated = false;
  AffectSource<T>? _affectSource;
  AsyncState<T>? _authoritativeState;
  final List<_ProjectionLayer<T>> _projectionLayers = [];
  int _nextProjectionId = 0;

  AsyncState<T> get _base => _authoritativeState ?? _handle.peek();

  bool _publish(int generation, AsyncState<T> state) {
    if (generation != _handle.generation) return false;
    var visible = state;
    if (state.hasData && _projectionLayers.isNotEmpty) {
      var value = state.data as T;
      for (final layer in List.of(_projectionLayers)) {
        if (_kind == _SourceKind.stream &&
            layer.didSucceed &&
            layer.confirmedBy(state.data as T)) {
          _projectionLayers.remove(layer);
        } else {
          value = layer.apply(value);
        }
      }
      visible = state.copyWith(
        data: _projectionLayers.isEmpty ? state.data : value,
        hasData: true,
        isOptimistic: _projectionLayers.isNotEmpty,
      );
    }
    final published = _handle.publishIfCurrent(generation, visible);
    if (published) {
      _authoritativeState = state;
      if (state.hasData &&
          state.error == null &&
          state.activity == AsyncActivity.idle) {
        _invalidated = false;
      }
    }
    return published;
  }

  void _removeProjection(_ProjectionLayer<T> layer) {
    if (!_projectionLayers.remove(layer)) return;
    _publish(_handle.generation, _base);
  }

  /// The current state; tracked access activates this source.
  AsyncState<T> call() {
    _familyLifecycle?.checkCurrent();
    return _handle();
  }

  /// Current state without tracking or activation.
  AsyncState<T> peek() => _handle.peek();

  /// The last published value, without activating this source.
  T? get data => peek().data;

  /// The last captured error, without activating this source.
  Object? get error => peek().error;

  /// Whether a value has been published, including a nullable value.
  bool get hasData => peek().hasData;

  /// Whether an error has been captured.
  bool get hasError => peek().hasError;

  /// Whether this source is loading before its first value.
  bool get isLoading => peek().isLoading;

  /// Whether a source run is pending.
  bool get isPending => peek().isPending;

  /// Whether this source has no value, error, or pending run.
  bool get isIdle => peek().isIdle;

  /// Whether this source has a value and no captured error.
  bool get isSuccess => peek().isSuccess;

  /// Whether this source is refreshing an existing value.
  bool get isRefreshing => peek().isRefreshing;

  /// Whether the visible value contains an optimistic projection.
  bool get isOptimistic => peek().isOptimistic;

  /// Number of currently pending source runs (zero or one).
  int get pendingCount => peek().pendingCount;

  /// Safe mutation capabilities for resource affects bound to this source.
  ///
  /// The returned coordinator is shared by every resource that uses this
  /// source. Its leases preserve an existing runtime without activating a
  /// cold source.
  AffectSource<T> get affectSource =>
      _affectSource ??= _SourceAffectSource<T>(this);

  /// Fetches once and returns a captured, non-throwing outcome.
  Future<RunOutcome<T>> refresh() async {
    _familyLifecycle?.checkCurrent();
    final lease = _handle.retain();
    try {
      if (_kind == _SourceKind.stream) {
        final value = await _waitForNext();
        return RunSuccess<T>(value);
      }
      final generation = _handle.beginGeneration();
      final run = _startFuture(
        generation,
        refreshing: true,
        force: true,
        reason: RunReason.refresh,
      );
      try {
        return RunSuccess<T>(await run);
      } catch (error, stack) {
        return RunFailure<T>(error, stack);
      }
    } finally {
      lease.release();
    }
  }

  /// Marks this source stale and refreshes it only while observed.
  void invalidate() {
    _familyLifecycle?.checkCurrent();
    _invalidated = true;
    if (_handle.phase != RuntimePhase.active) return;
    final generation = _handle.beginGeneration();
    if (_kind == _SourceKind.future) {
      unawaited(
        _startFuture(
          generation,
          refreshing: true,
          force: true,
          reason: RunReason.revalidation,
        ).then<void>((_) {}, onError: (Object _, StackTrace _) {}),
      );
    } else {
      final old = _subscription;
      _subscription = null;
      if (old == null) {
        _startStream(generation, reason: RunReason.revalidation);
      } else {
        unawaited(
          old.cancel().then((_) {
            if (_handle.generation == generation &&
                _handle.phase == RuntimePhase.active) {
              _startStream(generation, reason: RunReason.revalidation);
            }
          }),
        );
      }
    }
  }

  /// One-shot authoritative result. Errors and empty stream completion throw.
  Future<T> get future {
    _familyLifecycle?.checkCurrent();
    final current = _base;
    if (!_invalidated &&
        current.hasData &&
        current.error == null &&
        current.activity == AsyncActivity.idle) {
      return Future<T>.value(current.data as T);
    }
    if (_kind == _SourceKind.stream) return _waitForNext();
    final lease = _handle.retain();
    final generation = _invalidated
        ? _handle.beginGeneration()
        : _handle.generation;
    final value = _startFuture(
      generation,
      refreshing: _invalidated,
      force: _invalidated,
      reason: _invalidated ? RunReason.revalidation : RunReason.activation,
    );
    return value.whenComplete(lease.release);
  }

  /// Explicitly tears down subscriptions and runtime state.
  void dispose() => _handle.dispose();

  void _activate(int generation) {
    _familyLifecycle?.runtimeActivated(this);
    _bindModifiers();
    final epoch = ++_trackingEpoch;
    scheduleMicrotask(() {
      if (epoch != _trackingEpoch || _handle.phase != RuntimePhase.active) {
        return;
      }
      var initial = true;
      _dependencyDisposer = effect.call(() {
        final isInitial = initial;
        final current = isInitial
            ? _handle.generation
            : _handle.beginGeneration();
        initial = false;
        if (_kind == _SourceKind.future) {
          unawaited(
            _startFuture(
              current,
              refreshing: false,
              force: !isInitial,
              reason: isInitial
                  ? RunReason.activation
                  : RunReason.dependencyChanged,
            ).then<void>((_) {}, onError: (Object _, StackTrace _) {}),
          );
        } else if (_subscription == null) {
          _startStream(
            current,
            reason: isInitial
                ? RunReason.activation
                : RunReason.dependencyChanged,
          );
        } else {
          final old = _subscription!;
          _subscription = null;
          unawaited(
            old.cancel().then((_) {
              if (_handle.generation == current &&
                  _handle.phase == RuntimePhase.active) {
                _startStream(
                  current,
                  reason: isInitial
                      ? RunReason.activation
                      : RunReason.dependencyChanged,
                );
              }
            }),
          );
        }
      });
    });
  }

  Future<T> _startFuture(
    int generation, {
    required bool refreshing,
    bool force = false,
    RunReason reason = RunReason.activation,
  }) {
    if (!force && _futureRun != null) return _futureRun!;
    final old = _base;
    _publish(
      generation,
      old.copyWith(
        activity: old.hasData
            ? AsyncActivity.refreshing
            : AsyncActivity.loading,
        pendingCount: 1,
        clearError: true,
      ),
    );
    final prepared = _preparedLoader?.call();
    final preparedKey = prepared?.key;
    final execute = prepared?.execute ?? _loader;
    final firstAttempt = prepared == null ? Future<T>.sync(execute) : null;
    final Future<T> run;
    if (_bindings.isEmpty) {
      run = firstAttempt ?? Future<T>.sync(execute);
    } else {
      // Middleware may defer awaiting the first attempt while admission hooks
      // run, so observe errors before that asynchronous gap.
      if (firstAttempt != null) {
        unawaited(
          firstAttempt.then<void>((_) {}, onError: (Object _, StackTrace _) {}),
        );
      }
      run = _executeFuture(
        generation,
        firstAttempt,
        execute,
        reason,
        preparedKey,
      );
    }
    _futureRun = run;
    run
        .then<void>(
          (value) {
            final published = _publish(
              generation,
              AsyncState<T>(data: value, hasData: true),
            );
            if (published) _completeNext(value);
          },
          onError: (Object error, StackTrace stack) {
            final state = _base;
            final published = _publish(
              generation,
              state.copyWith(
                error: error,
                stackTrace: stack,
                activity: AsyncActivity.idle,
                pendingCount: 0,
              ),
            );
            if (published) _failNext(error, stack);
          },
        )
        .whenComplete(() {
          if (identical(_futureRun, run)) _futureRun = null;
        });
    return run;
  }

  FutureOr<T> Function() get _loader => _loaderValue;
  late final FutureOr<T> Function() _loaderValue;
  PreparedSource<Object?, T> Function()? _preparedLoader;
  PreparedStreamSource<Object?, T> Function()? _preparedStreamLoader;

  void _startStream(int generation, {RunReason reason = RunReason.activation}) {
    if (_subscription != null) return;
    final old = _base;
    _publish(
      generation,
      old.copyWith(
        activity: old.hasData
            ? AsyncActivity.refreshing
            : AsyncActivity.loading,
        pendingCount: 1,
        clearError: true,
      ),
    );
    try {
      final prepared = _preparedStreamLoader?.call();
      final preparedKey = prepared?.key;
      final factory = prepared?.execute ?? _streamLoader;
      final initial = prepared == null ? factory() : null;
      _subscription =
          _executeStream(
            generation,
            initial,
            factory,
            reason,
            preparedKey,
          ).listen(
            (value) {
              final published = _publish(
                generation,
                AsyncState<T>(data: value, hasData: true),
              );
              if (published) _completeNext(value);
            },
            onError: (Object error, StackTrace stack) {
              final state = _base;
              final published = _publish(
                generation,
                state.copyWith(
                  error: error,
                  stackTrace: stack,
                  activity: state.hasData
                      ? AsyncActivity.idle
                      : AsyncActivity.loading,
                  pendingCount: state.hasData ? 0 : 1,
                ),
              );
              if (published) _failNext(error, stack);
            },
            onDone: () {
              final state = _base;
              final published = _publish(
                generation,
                state.copyWith(activity: AsyncActivity.idle, pendingCount: 0),
              );
              if (published) {
                final completer = _nextCompleter;
                if (completer != null && !completer.isCompleted) {
                  completer.completeError(
                    StateError('Stream completed without a value'),
                  );
                }
              }
            },
          );
    } catch (error, stack) {
      _publish(generation, old.copyWith(error: error, stackTrace: stack));
    }
  }

  Stream<T> Function() get _streamLoader => _streamLoaderValue;
  late final Stream<T> Function() _streamLoaderValue;

  Future<T> _waitForNext() {
    final existing = _nextAuthoritative;
    if (existing != null) return existing;
    final completer = Completer<T>();
    _nextCompleter = completer;
    _nextAuthoritative = completer.future.whenComplete(() {
      _nextCompleter = null;
      _nextAuthoritative = null;
    });
    if (_handle.phase != RuntimePhase.active) {
      final lease = _handle.retain();
      unawaited(
        _nextAuthoritative!.then<void>(
          (_) => lease.release(),
          onError: (Object _, StackTrace _) => lease.release(),
        ),
      );
    }
    return _nextAuthoritative!;
  }

  void _completeNext(T value) {
    final c = _nextCompleter;
    if (c != null && !c.isCompleted) c.complete(value);
  }

  void _failNext(Object error, StackTrace stack) {
    final c = _nextCompleter;
    if (c != null && !c.isCompleted) c.completeError(error, stack);
  }

  void _dispose(int generation) {
    _familyLifecycle?.runtimeBecameIdle(this);
    _authoritativeState = null;
    for (final layer in _projectionLayers) {
      layer.active = false;
    }
    _projectionLayers.clear();
    _trackingEpoch++;
    _dependencyDisposer?.call();
    _dependencyDisposer = null;
    _futureRun = null;
    _currentFutureScope?.cancel('source disposed');
    _currentFutureScope = null;
    final subscription = _subscription;
    _subscription = null;
    if (subscription != null) unawaited(subscription.cancel());
    for (final binding in _bindings.reversed) {
      _ignoreHook(binding.onDispose);
    }
    _bindings = <ModifierBinding<NoInput, T>>[];
    _failNext(StateError('Source disposed'), StackTrace.current);
  }

  void _bindModifiers() {
    if (_bindings.isNotEmpty || _modifiers.isEmpty) return;
    final context = _SourceModifierContext<T>(this);
    final created = <ModifierBinding<NoInput, T>>[];
    try {
      for (final modifier in _modifiers) {
        created.add(modifier.bind(context));
      }
      _bindings = created;
    } catch (_) {
      for (final binding in created.reversed) {
        _ignoreHook(binding.onDispose);
      }
      rethrow;
    }
  }

  void _notifyObservers(bool observed) {
    for (final binding in _bindings) {
      _ignoreHook(observed ? binding.onObserved : binding.onUnobserved);
    }
  }

  Future<T> _executeFuture(
    int generation,
    Future<T>? initial,
    FutureOr<T> Function() execute,
    RunReason reason,
    Object? preparedKey,
  ) async {
    final run = _createRun(generation, preparedKey, reason);
    _currentFutureScope?.cancel('superseded by a newer source generation');
    _currentFutureScope = run.cancellation;
    final releases = <void Function()>[];
    var firstCall = true;
    late RunOutcome<T> outcome;
    try {
      for (final binding in _bindings) {
        _ignoreHook(() => binding.onRequested(run));
      }
      for (final binding in _bindings) {
        final admission = await binding.admit(run);
        switch (admission) {
          case AdmissionAllowed(:final release):
            if (release != null) releases.add(release);
          case AdmissionSkipped(:final reason):
            throw StateError('Source run skipped: $reason');
        }
      }
      for (final binding in _bindings) {
        _ignoreHook(() => binding.onStart(run));
      }
      final execution = ExecutionContext<NoInput>(run, run.cancellation);
      Future<T> next(ExecutionContext<NoInput> context, int index) {
        if (index == _bindings.length) {
          if (firstCall && initial != null) {
            firstCall = false;
            return initial;
          }
          firstCall = false;
          return Future<T>.sync(execute);
        }
        return _bindings[index].aroundFuture(
          context,
          (nextContext) => next(nextContext, index + 1),
        );
      }

      final value = await next(execution, 0);
      outcome = RunSuccess<T>(value);
      return value;
    } catch (error, stackTrace) {
      outcome = run.cancellation.isCancelled
          ? RunCancelled<T>(run.cancellation.reason)
          : RunFailure<T>(error, stackTrace);
      rethrow;
    } finally {
      for (final binding in _bindings.reversed) {
        _ignoreHook(() => binding.onSettled(outcome));
      }
      for (final release in releases.reversed) {
        _ignoreHook(release);
      }
    }
  }

  Stream<T> _executeStream(
    int generation,
    Stream<T>? initial,
    Stream<T> Function() factory,
    RunReason reason,
    Object? preparedKey,
  ) {
    if (_bindings.isEmpty) return initial ?? factory();
    return _streamLifecycle(generation, initial, factory, reason, preparedKey);
  }

  Stream<T> _streamLifecycle(
    int generation,
    Stream<T>? initial,
    Stream<T> Function() factory,
    RunReason reason,
    Object? preparedKey,
  ) => Stream<T>.multi((controller) {
    final run = _createRun(generation, preparedKey, reason);
    final releases = <void Function()>[];
    StreamSubscription<T>? subscription;
    var emitted = false;
    var settled = false;

    void settle(RunOutcome<T> outcome) {
      if (settled) return;
      settled = true;
      for (final binding in _bindings.reversed) {
        _ignoreHook(() => binding.onSettled(outcome));
      }
      for (final release in releases.reversed) {
        _ignoreHook(release);
      }
    }

    controller.onCancel = () async {
      run.cancellation.cancel('stream subscription cancelled');
      await subscription?.cancel();
      settle(RunCancelled<T>(run.cancellation.reason));
    };

    Future<void> start() async {
      try {
        for (final binding in _bindings) {
          _ignoreHook(() => binding.onRequested(run));
        }
        for (final binding in _bindings) {
          final admission = await binding.admit(run);
          switch (admission) {
            case AdmissionAllowed(:final release):
              if (release != null) releases.add(release);
            case AdmissionSkipped(:final reason):
              controller.close();
              settle(RunSkipped<T>(reason));
              return;
          }
        }
        if (run.cancellation.isCancelled) return;
        for (final binding in _bindings) {
          _ignoreHook(() => binding.onStart(run));
        }
        var firstCall = true;
        Stream<T> next(ExecutionContext<NoInput> context, int index) {
          if (index == _bindings.length) {
            if (firstCall && initial != null) {
              firstCall = false;
              return initial;
            }
            firstCall = false;
            return factory();
          }
          return _bindings[index].aroundStream(
            context,
            (nextContext) => next(nextContext, index + 1),
          );
        }

        final execution = ExecutionContext<NoInput>(run, run.cancellation);
        subscription = next(execution, 0).listen(
          (value) {
            emitted = true;
            controller.add(value);
          },
          onError: (Object error, StackTrace stackTrace) {
            if (!run.cancellation.isCancelled) {
              controller.addError(error, stackTrace);
            }
          },
          onDone: () {
            controller.close();
            if (run.cancellation.isCancelled) {
              settle(RunCancelled<T>(run.cancellation.reason));
            } else {
              settle(
                emitted
                    ? RunSuccess<T>(_base.data as T)
                    : RunSkipped<T>('empty stream'),
              );
            }
          },
        );
      } catch (error, stackTrace) {
        if (!run.cancellation.isCancelled) {
          controller.addError(error, stackTrace);
        }
        controller.close();
        settle(
          run.cancellation.isCancelled
              ? RunCancelled<T>(run.cancellation.reason)
              : RunFailure<T>(error, stackTrace),
        );
      }
    }

    unawaited(start());
  });

  RunContext<NoInput> _createRun(
    int generation, [
    Object? preparedKey,
    RunReason reason = RunReason.activation,
  ]) => RunContext<NoInput>(
    id: generation + ++_nextRunId,
    input: const NoInput(),
    reason: reason,
    kind: _kind == _SourceKind.future
        ? OperationKind.futureSource
        : OperationKind.streamSource,
    requestedAt: DateTime.now(),
    cancellation: CancellationScope(),
    preparedKey: preparedKey,
  );

  void _ignoreHook(void Function() hook) {
    try {
      hook();
    } catch (_) {}
  }
}

/// Creates a passive diagnostic snapshot for [source].
SourceDiagnostics sourceDiagnostics<T>(AsyncSource<T> source) {
  final handle = source._handle;
  return SourceDiagnostics(
    status: switch (handle.phase) {
      RuntimePhase.dormant => RuntimeStatus.dormant,
      RuntimePhase.activating || RuntimePhase.active => RuntimeStatus.active,
      RuntimePhase.disposed => RuntimeStatus.disposed,
    },
    isObserved: handle.isObserved,
    retentionLeaseCount: handle.retentionLeaseCount,
    streamSubscribed: source._subscription != null,
    optimisticLayerCount: source._projectionLayers.length,
  );
}

/// Creates an aggregate diagnostic snapshot for [family].
FamilyDiagnostics sourceFamilyDiagnostics<K, T>(SourceFamily<K, T> family) {
  final counts = family._registry.diagnosticCounts;
  return FamilyDiagnostics(
    isDisposed: family._registry.isDisposed,
    residentEntryCount: family._registry.length,
    activeEntryCount: counts.active,
    retainedEntryCount: counts.retained,
  );
}

final class _SourceAffectSource<T> implements AffectSource<T> {
  _SourceAffectSource(this.source);

  final AsyncSource<T> source;
  Future<void> _coordinationTail = Future<void>.value();

  @override
  AsyncState<T> get snapshot => source.peek();

  @override
  bool get isObserved => source._handle.isObserved;

  @override
  RuntimeLease retain() {
    source._familyLifecycle?.checkCurrent();
    return source._handle.retain(activate: false, keepsActive: false);
  }

  @override
  Future<R> coordinate<R>(FutureOr<R> Function() operation) {
    final result = _coordinationTail.then<R>(
      (_) => Future<R>.sync(() {
        source._familyLifecycle?.checkCurrent();
        final previous = setActiveSub(null);
        try {
          return operation();
        } finally {
          setActiveSub(previous);
        }
      }),
    );
    _coordinationTail = result.then<void>(
      (_) {},
      onError: (Object _, StackTrace _) {},
    );
    return result;
  }

  @override
  OptimisticLayer<T> project<I>(
    I input,
    T Function(T current, I input) update, {
    bool Function(T authoritative, I input)? confirms,
  }) {
    source._familyLifecycle?.checkCurrent();
    final base = source._base;
    if (!base.hasData) {
      source.affectSource.revalidate();
      return _EmptyProjection<T>();
    }
    late final _ProjectionLayer<T> layer;
    layer = _ProjectionLayer<T>(
      ++source._nextProjectionId,
      (current) => update(current, input),
      confirms == null ? null : (value) => confirms(value, input),
      () => source._removeProjection(layer),
    );
    source._projectionLayers.add(layer);
    source._publish(source._handle.generation, base);
    return layer;
  }

  @override
  void revalidate() {
    source._familyLifecycle?.checkCurrent();
    source.invalidate();
  }

  @override
  void revalidateAfter(Future<void> lateSettlement) {
    revalidate();
    final epoch = source._handle.runtimeEpoch;
    final weakSource = WeakReference(source);
    unawaited(
      lateSettlement.then<void>((_) {
        final target = weakSource.target;
        if (target == null ||
            target._familyLifecycle?.isTerminal == true ||
            target._handle.phase == RuntimePhase.disposed ||
            target._handle.runtimeEpoch != epoch) {
          return;
        }
        target.invalidate();
      }, onError: (Object _, StackTrace _) {}),
    );
  }

  @override
  bool reconcile<R>(R result, T Function(T current, R result) update) {
    source._familyLifecycle?.checkCurrent();
    final current = source._base;
    if (!current.hasData) {
      revalidate();
      return false;
    }

    late final T value;
    final previous = setActiveSub(null);
    try {
      value = update(current.data as T, result);
    } finally {
      setActiveSub(previous);
    }
    if (source._kind == _SourceKind.future &&
        current.activity != AsyncActivity.idle &&
        source._handle.phase == RuntimePhase.active) {
      source._handle.beginGeneration();
      source._currentFutureScope?.cancel(
        'superseded by authoritative reconciliation',
      );
      source._currentFutureScope = null;
      source._futureRun = null;
    }
    final activity = source._kind == _SourceKind.future
        ? AsyncActivity.idle
        : current.activity;
    final published = source._publish(
      source._handle.generation,
      current.copyWith(
        data: value,
        hasData: true,
        activity: activity,
        clearError: true,
      ),
    );
    if (published) source._completeNext(value);
    return true;
  }
}

final class _ProjectionLayer<T> implements OptimisticLayer<T> {
  _ProjectionLayer(this.id, this.update, this.confirms, this.onSettle);

  final int id;
  final T Function(T current) update;
  final bool Function(T authoritative)? confirms;
  final void Function() onSettle;
  bool didSucceed = false;
  bool active = true;

  bool confirmedBy(T value) => confirms?.call(value) ?? false;

  T apply(T current) => update(current);

  @override
  void succeeded() {
    didSucceed = true;
  }

  @override
  void settle() {
    if (!active) return;
    active = false;
    onSettle();
  }
}

final class _EmptyProjection<T> implements OptimisticLayer<T> {
  @override
  void succeeded() {}

  @override
  void settle() {}
}

enum _SourceKind { future, stream }

final class _SourceModifierContext<T> implements ModifierContext<NoInput, T> {
  _SourceModifierContext(this.source)
    : _runtimeEpoch = source._handle.runtimeEpoch;
  final AsyncSource<T> source;
  final int _runtimeEpoch;

  void _checkCurrent() {
    if (isDisposed) throw StateError('Modifier binding has expired.');
  }

  @override
  OperationKind get kind => source._kind == _SourceKind.future
      ? OperationKind.futureSource
      : OperationKind.streamSource;

  @override
  AsyncState<T> get snapshot => source.peek();

  @override
  bool get isObserved => source._handle.isObserved;

  @override
  bool get isDisposed =>
      source._handle.phase == RuntimePhase.disposed ||
      source._handle.runtimeEpoch != _runtimeEpoch;

  @override
  RuntimeLease retain() {
    _checkCurrent();
    return source._handle.retain();
  }

  @override
  void requestRefresh() {
    _checkCurrent();
    source.invalidate();
  }

  @override
  void configureConcurrency(ConcurrencyMode mode) {
    throw StateError('Concurrency modifiers apply only to actions.');
  }
}

/// Callable source factory, including the Stream constructor.
final class SourceFactory {
  const SourceFactory();

  AsyncSource<T> call<T>(
    FutureOr<T> Function() loader, {
    List<Modifier<NoInput, T>>? modifiers,
  }) => _createFuture<T>(loader, modifiers: modifiers);

  AsyncSource<T> _createFuture<T>(
    FutureOr<T> Function() loader, {
    List<Modifier<NoInput, T>>? modifiers,
    FamilyLifecycle? familyLifecycle,
  }) {
    late AsyncSource<T> source;
    final handle = RuntimeHandle<T>(
      onActivate: (generation) => source._activate(generation),
      onDispose: (generation) => source._dispose(generation),
      onObserversChanged: (observed) => source._notifyObservers(observed),
      onLeaseCountChanged: (count) =>
          familyLifecycle?.runtimeLeaseChanged(source, count),
    );
    source = AsyncSource<T>._(
      handle,
      _SourceKind.future,
      List.unmodifiable(modifiers ?? <Modifier<NoInput, T>>[]),
      familyLifecycle,
    ).._loaderValue = loader;
    familyLifecycle?.register(source.dispose);
    return source;
  }

  /// Creates a Future-backed source family keyed by stable equality.
  ///
  /// Lookup is lazy. Unobserved entries expire after [idleTtl] (30 seconds by
  /// default); [maxEntries] bounds dormant entries, while actively observed or
  /// retained keys remain alive until they become idle. Evicted handles are
  /// terminal and callers must acquire them again through this family.
  SourceFamily<K, T> family<K, T>(
    FutureOr<T> Function(K key) loader, {
    List<Modifier<NoInput, T>>? modifiers,
    int maxEntries = 64,
    Duration idleTtl = const Duration(seconds: 30),
  }) => SourceFamily<K, T>._(
    FamilyRegistry<K, AsyncSource<T>>(
      maxEntries: maxEntries,
      idleTtl: idleTtl,
      create: (key, lifecycle) => _createFuture<T>(
        () => loader(key),
        modifiers: modifiers,
        familyLifecycle: lifecycle,
      ),
    ),
  );

  /// Creates a Stream-backed source family keyed by stable equality.
  SourceFamily<K, T> streamFamily<K, T>(
    Stream<T> Function(K key) loader, {
    List<Modifier<NoInput, T>>? modifiers,
    int maxEntries = 64,
    Duration idleTtl = const Duration(seconds: 30),
  }) => SourceFamily<K, T>._(
    FamilyRegistry<K, AsyncSource<T>>(
      maxEntries: maxEntries,
      idleTtl: idleTtl,
      create: (key, lifecycle) => _createStream<T>(
        () => loader(key),
        modifiers: modifiers,
        familyLifecycle: lifecycle,
      ),
    ),
  );

  /// Creates a source that captures a key before modifiers may defer execution.
  AsyncSource<T> prepared<K, T>(
    PreparedSource<K, T> Function() prepare, {
    List<Modifier<NoInput, T>>? modifiers,
  }) {
    final value = call<T>(
      () => throw StateError('Prepared source execution bypassed preparation.'),
      modifiers: modifiers,
    );
    value._preparedLoader = prepare;
    return value;
  }

  AsyncSource<T> stream<T>(
    Stream<T> Function() loader, {
    List<Modifier<NoInput, T>>? modifiers,
  }) => _createStream<T>(loader, modifiers: modifiers);

  AsyncSource<T> _createStream<T>(
    Stream<T> Function() loader, {
    List<Modifier<NoInput, T>>? modifiers,
    FamilyLifecycle? familyLifecycle,
  }) {
    late AsyncSource<T> source;
    final handle = RuntimeHandle<T>(
      onActivate: (generation) => source._activate(generation),
      onDispose: (generation) => source._dispose(generation),
      onObserversChanged: (observed) => source._notifyObservers(observed),
      onLeaseCountChanged: (count) =>
          familyLifecycle?.runtimeLeaseChanged(source, count),
    );
    source = AsyncSource<T>._(
      handle,
      _SourceKind.stream,
      List.unmodifiable(modifiers ?? <Modifier<NoInput, T>>[]),
      familyLifecycle,
    ).._streamLoaderValue = loader;
    familyLifecycle?.register(source.dispose);
    return source;
  }

  /// Creates a Stream source that captures a key before stream middleware.
  AsyncSource<T> streamPrepared<K, T>(
    PreparedStreamSource<K, T> Function() prepare, {
    List<Modifier<NoInput, T>>? modifiers,
  }) {
    final value = stream<T>(
      () => throw StateError('Prepared stream execution bypassed preparation.'),
      modifiers: modifiers,
    );
    value._preparedStreamLoader = prepare;
    return value;
  }
}

/// Immutable preparation output for a Future-backed source.
final class PreparedSource<K, T> {
  /// Creates a prepared source with a stable [key] and deferred [execute].
  const PreparedSource({required this.key, required this.execute});

  /// Equality-based identity captured synchronously during preparation.
  final K key;

  /// Executes the Future or value after middleware admits the run.
  final FutureOr<T> Function() execute;
}

/// Immutable preparation output for a Stream-backed source.
final class PreparedStreamSource<K, T> {
  /// Creates a prepared stream with a stable [key] and deferred [execute].
  const PreparedStreamSource({required this.key, required this.execute});

  /// Equality-based identity captured synchronously during preparation.
  final K key;

  /// Creates the stream after middleware admits the session.
  final Stream<T> Function() execute;
}

/// Factory for lazy Future and Stream sources.
const source = SourceFactory();

/// Equality-keyed family of lazy Future or Stream sources.
final class SourceFamily<K, T> {
  const SourceFamily._(this._registry);

  final FamilyRegistry<K, AsyncSource<T>> _registry;

  /// Returns the canonical source for [key], creating an inert handle if needed.
  AsyncSource<T> call(K key) => _registry[key];

  /// Evicts [key] and terminally disposes its runtime, if resident.
  bool evict(K key) => _registry.evict(key);

  /// Terminally disposes every resident entry and this family.
  void dispose() => _registry.dispose();

  /// Number of resident entries, including entries awaiting idle eviction.
  int get length => _registry.length;
}
