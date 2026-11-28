import 'dart:async';
import 'dart:collection';

import 'package:alien_signals/preset.dart' show setActiveSub;

import 'affect.dart';
import 'async_state.dart';
import 'modifier.dart';
import 'run_outcome.dart';
import 'runtime_handle.dart';
import 'async_source.dart';
import 'family.dart';
import 'diagnostic_types.dart';

/// A standalone asynchronous command with FIFO execution and reactive state.
final class AsyncAction<I, O> {
  AsyncAction._(
    this._handle,
    this._operation,
    this._modifiers, {
    this._beginAffect,
    this._retainUnchangedAffectSource,
    this._onUnchangedAffectTimeout,
    this._familyLifecycle,
  });

  final RuntimeHandle<O> _handle;
  final FutureOr<O> Function(I input) _operation;
  final List<Modifier<I, O>> _modifiers;
  final FutureOr<_AffectRun<O>> Function(RunContext<I> run, I input)?
  _beginAffect;
  final RuntimeLease Function()? _retainUnchangedAffectSource;
  final FutureOr<void> Function(Future<void> lateSettlement)?
  _onUnchangedAffectTimeout;
  FamilyLifecycle? _familyLifecycle;
  final Queue<_Invocation<I, O>> _queue = Queue<_Invocation<I, O>>();
  final Set<_Invocation<I, O>> _running = <_Invocation<I, O>>{};
  bool _draining = false;
  int _pendingCount = 0;
  int _nextRunId = 0;
  int _latestAdmittedId = 0;
  List<ModifierBinding<I, O>> _bindings = <ModifierBinding<I, O>>[];
  ConcurrencyMode _concurrencyMode = ConcurrencyMode.sequential;
  bool _concurrencyConfigured = false;

  /// Reads the current action state without starting an invocation.
  AsyncState<O> call() {
    _familyLifecycle?.checkCurrent();
    return _handle();
  }

  /// Reads a state snapshot without tracking or activating the runtime.
  AsyncState<O> peek() => _handle.peek();

  /// The last successful output, without activating this action.
  O? get data => peek().data;

  /// The last captured error, without activating this action.
  Object? get error => peek().error;

  /// Whether an output has been published, including a nullable output.
  bool get hasData => peek().hasData;

  /// Whether an error has been captured.
  bool get hasError => peek().hasError;

  /// Whether this action is executing before its first output.
  bool get isLoading => peek().isLoading;

  /// Whether any invocation is queued or executing.
  bool get isPending => peek().isPending;

  /// Whether this action has no output, error, or pending invocation.
  bool get isIdle => peek().isIdle;

  /// Whether this action has an output and no captured error.
  bool get isSuccess => peek().isSuccess;

  /// Number of queued or executing logical invocations.
  int get pendingCount => peek().pendingCount;

  /// Enqueues [input] and completes with this invocation's captured outcome.
  Future<RunOutcome<O>> run(I input) {
    _familyLifecycle?.checkCurrent();
    final lease = _handle.retain();
    final id = ++_nextRunId;
    final needsRunContext =
        _bindings.isNotEmpty ||
        _beginAffect != null ||
        _concurrencyMode != ConcurrencyMode.sequential;
    final context = needsRunContext
        ? RunContext<I>(
            id: id,
            input: input,
            reason: RunReason.invocation,
            kind: OperationKind.action,
            requestedAt: DateTime.now(),
            cancellation: CancellationScope(),
          )
        : null;
    final invocation = _Invocation<I, O>(
      input,
      lease,
      _handle.generation,
      id,
      context,
    );
    if (context != null) {
      for (final binding in _bindings) {
        _ignoreHook(() => binding.onRequested(context));
      }
    }
    if (_concurrencyMode == ConcurrencyMode.droppable &&
        (_running.isNotEmpty || _queue.isNotEmpty)) {
      lease.release();
      return Future<RunOutcome<O>>.value(RunSkipped<O>('dropped'));
    }
    if (_concurrencyMode == ConcurrencyMode.restartable) {
      cancelQueued('superseded');
      for (final active in _running) {
        active.context?.cancellation.cancel('superseded');
      }
    }
    _latestAdmittedId = invocation.id;
    _pendingCount++;
    _publishPending();
    if (_canDispatchDirectly && !_draining && _queue.isEmpty) {
      _draining = true;
      unawaited(_executeDirectly(invocation));
    } else {
      _queue.addLast(invocation);
      unawaited(_drain());
    }
    return invocation.completer.future;
  }

  bool get _canDispatchDirectly =>
      _concurrencyMode == ConcurrencyMode.sequential &&
      _bindings.isEmpty &&
      _beginAffect == null &&
      _retainUnchangedAffectSource == null;

  Future<void> _executeDirectly(_Invocation<I, O> invocation) async {
    try {
      await _executeInvocation(invocation);
    } finally {
      _draining = false;
      if (_queue.isNotEmpty) unawaited(_drain());
    }
  }

  /// Cancels queued invocations. An operation already executing is unaffected.
  int cancelQueued([Object? reason]) {
    final cancelled = _queue.length;
    while (_queue.isNotEmpty) {
      final invocation = _queue.removeFirst();
      invocation.context?.cancellation.cancel(reason);
      invocation.lease.release();
      _pendingCount--;
      invocation.completer.complete(RunCancelled<O>(reason));
    }
    _publishPending();
    return cancelled;
  }

  /// Clears the last terminal state when no invocation is queued or running.
  bool reset() {
    _familyLifecycle?.checkCurrent();
    if (_pendingCount != 0) return false;
    _handle.publishIfCurrent(_handle.generation, AsyncState<O>());
    return true;
  }

  /// Forces teardown and makes queued or late runs unable to publish.
  void dispose() {
    cancelQueued(StateError('Action disposed before execution'));
    for (final invocation in _running) {
      invocation.lease.release();
    }
    _handle.dispose();
  }

  void attachFamilyLifecycle(FamilyLifecycle lifecycle) {
    final existing = _familyLifecycle;
    if (existing != null && !identical(existing, lifecycle)) {
      throw StateError(
        'An action runtime cannot belong to two family entries.',
      );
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

  Future<void> _drain() async {
    if (_draining) return;
    _draining = true;
    try {
      if (_concurrencyMode == ConcurrencyMode.parallel ||
          _concurrencyMode == ConcurrencyMode.restartable) {
        while (_queue.isNotEmpty) {
          final invocation = _queue.removeFirst();
          unawaited(_executeInvocation(invocation));
        }
        return;
      }
      while (_queue.isNotEmpty) {
        final invocation = _queue.removeFirst();
        await _executeInvocation(invocation);
      }
    } finally {
      _draining = false;
      if (_queue.isNotEmpty) unawaited(_drain());
    }
  }

  Future<void> _executeInvocation(_Invocation<I, O> invocation) {
    final context = invocation.context;
    return context == null
        ? _executeWithoutContext(invocation)
        : _executeWithContext(invocation, context);
  }

  Future<void> _executeWithoutContext(_Invocation<I, O> invocation) async {
    _running.add(invocation);
    final generation = invocation.generation;
    _handle.publishIfCurrent(
      generation,
      AsyncState<O>(
        activity: AsyncActivity.loading,
        pendingCount: _pendingCount,
      ),
    );
    final outcome = await _runWithoutContext(invocation);
    _completeInvocation(invocation, generation, outcome);
  }

  Future<void> _executeWithContext(
    _Invocation<I, O> invocation,
    RunContext<I> context,
  ) async {
    _running.add(invocation);
    final generation = invocation.generation;
    _handle.publishIfCurrent(
      generation,
      AsyncState<O>(
        activity: AsyncActivity.loading,
        pendingCount: _pendingCount,
      ),
    );
    var outcome =
        await (_bindings.isEmpty &&
                _beginAffect == null &&
                _retainUnchangedAffectSource == null
            ? _runUnmodified(invocation, context)
            : _runModifiers(invocation, context));
    if (context.cancellation.isCancelled && outcome is! RunFailure<O>) {
      outcome = RunCancelled<O>(context.cancellation.reason);
    }
    _completeInvocation(invocation, generation, outcome);
  }

  void _completeInvocation(
    _Invocation<I, O> invocation,
    int generation,
    RunOutcome<O> outcome,
  ) {
    _pendingCount--;
    _running.remove(invocation);
    if (generation == _handle.generation &&
        invocation.id == _latestAdmittedId) {
      _publishOutcome(generation, outcome);
    }
    invocation.completer.complete(outcome);
    invocation.lease.release();
  }

  Future<RunOutcome<O>> _runModifiers(
    _Invocation<I, O> invocation,
    RunContext<I> context,
  ) async {
    final releases = <void Function()>[];
    RunOutcome<O> outcome = RunSkipped<O>();
    _AffectRun<O>? affectRun;
    RuntimeLease? unchangedAffectLease;
    try {
      for (final binding in _bindings) {
        final admission = await binding.admit(context);
        switch (admission) {
          case AdmissionAllowed(:final release):
            if (release != null) releases.add(release);
          case AdmissionSkipped(:final reason):
            outcome = RunSkipped<O>(reason);
            return outcome;
        }
      }
      if (context.cancellation.isCancelled) {
        outcome = RunCancelled<O>(context.cancellation.reason);
        return outcome;
      }
      final beginAffect = _beginAffect;
      if (beginAffect != null) {
        affectRun = await beginAffect(context, invocation.input);
      } else {
        unchangedAffectLease = _retainUnchangedAffectSource?.call();
      }
      if (context.cancellation.isCancelled) {
        outcome = RunCancelled<O>(context.cancellation.reason);
        return outcome;
      }
      for (final binding in _bindings) {
        _ignoreHook(() => binding.onStart(context));
      }
      final execution = ExecutionContext<I>(
        context,
        context.cancellation,
        onTimeout: affectRun?.onTimeout ?? _onUnchangedAffectTimeout,
      );
      Future<O> next(ExecutionContext<I> context, int index) {
        if (index == _bindings.length) return _executeValue(invocation.input);
        final binding = _bindings[index];
        return binding.aroundFuture(
          context,
          (nextContext) => next(nextContext, index + 1),
        );
      }

      outcome = RunSuccess<O>(await next(execution, 0));
      if (context.cancellation.isCancelled) {
        outcome = RunCancelled<O>(context.cancellation.reason);
      }
    } catch (error, stackTrace) {
      outcome = context.cancellation.isCancelled
          ? RunCancelled<O>(context.cancellation.reason)
          : RunFailure<O>(error, stackTrace);
    } finally {
      if (affectRun != null) {
        try {
          await affectRun.settle(outcome);
        } catch (error, stackTrace) {
          affectRun.recoverFromHookError();
          Zone.current.handleUncaughtError(error, stackTrace);
        }
        try {
          await affectRun.dispose();
        } catch (error, stackTrace) {
          affectRun.recoverFromHookError();
          Zone.current.handleUncaughtError(error, stackTrace);
        }
      }
      unchangedAffectLease?.release();
      for (final binding in _bindings.reversed) {
        _ignoreHook(() => binding.onSettled(outcome));
      }
      for (final release in releases.reversed) {
        _ignoreHook(release);
      }
    }
    return outcome;
  }

  Future<RunOutcome<O>> _runWithoutContext(_Invocation<I, O> invocation) async {
    RuntimeLease? unchangedAffectLease;
    try {
      unchangedAffectLease = _retainUnchangedAffectSource?.call();
      return RunSuccess<O>(await _executeValue(invocation.input));
    } catch (error, stackTrace) {
      return RunFailure<O>(error, stackTrace);
    } finally {
      unchangedAffectLease?.release();
    }
  }

  Future<RunOutcome<O>> _runUnmodified(
    _Invocation<I, O> invocation,
    RunContext<I> context,
  ) async {
    if (context.cancellation.isCancelled) {
      return RunCancelled<O>(context.cancellation.reason);
    }
    try {
      final value = await _executeValue(invocation.input);
      return context.cancellation.isCancelled
          ? RunCancelled<O>(context.cancellation.reason)
          : RunSuccess<O>(value);
    } catch (error, stackTrace) {
      return context.cancellation.isCancelled
          ? RunCancelled<O>(context.cancellation.reason)
          : RunFailure<O>(error, stackTrace);
    }
  }

  Future<O> _executeValue(I input) => Future<O>.sync(() {
    final previous = setActiveSub(null);
    try {
      return _operation(input);
    } finally {
      setActiveSub(previous);
    }
  });

  void _bind() {
    if (_bindings.isNotEmpty || _modifiers.isEmpty) return;
    final context = _ActionModifierContext<I, O>(this);
    final created = <ModifierBinding<I, O>>[];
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
    } finally {
      context._finishBinding();
    }
  }

  void _disposeBindings() {
    for (final binding in _bindings.reversed) {
      _ignoreHook(binding.onDispose);
    }
    _bindings = <ModifierBinding<I, O>>[];
  }

  void _notifyObservers(bool observed) {
    for (final binding in _bindings) {
      _ignoreHook(observed ? binding.onObserved : binding.onUnobserved);
    }
  }

  void _ignoreHook(void Function() hook) {
    try {
      hook();
    } catch (_) {
      // Lifecycle hook failures do not replace operation results.
    }
  }

  void _publishPending() {
    final state = _handle.peek();
    _handle.publishIfCurrent(
      _handle.generation,
      state.copyWith(
        activity: _pendingCount == 0
            ? AsyncActivity.idle
            : AsyncActivity.pending,
        pendingCount: _pendingCount,
        clearError: _pendingCount > 0,
      ),
    );
  }

  void _publishOutcome(int generation, RunOutcome<O> outcome) {
    final pending = _pendingCount;
    switch (outcome) {
      case RunSuccess<O>(:final value):
        _handle.publishIfCurrent(
          generation,
          AsyncState<O>(
            data: value,
            hasData: true,
            activity: pending == 0 ? AsyncActivity.idle : AsyncActivity.pending,
            pendingCount: pending,
          ),
        );
      case RunFailure<O>(:final error, :final stackTrace):
        _handle.publishIfCurrent(
          generation,
          AsyncState<O>(
            error: error,
            stackTrace: stackTrace,
            activity: pending == 0 ? AsyncActivity.idle : AsyncActivity.pending,
            pendingCount: pending,
          ),
        );
      case RunCancelled<O>() || RunSkipped<O>():
        _publishPending();
    }
  }
}

/// Creates a passive diagnostic snapshot for [action].
ActionDiagnostics actionDiagnostics<I, O>(AsyncAction<I, O> action) {
  final handle = action._handle;
  return ActionDiagnostics(
    status: switch (handle.phase) {
      RuntimePhase.dormant => RuntimeStatus.dormant,
      RuntimePhase.activating || RuntimePhase.active => RuntimeStatus.active,
      RuntimePhase.disposed => RuntimeStatus.disposed,
    },
    isObserved: handle.isObserved,
    retentionLeaseCount: handle.retentionLeaseCount,
    pendingExecutionCount: action._pendingCount,
    executingCount: action._running.length,
  );
}

final class _Invocation<I, O> {
  _Invocation(this.input, this.lease, this.generation, this.id, this.context);

  final I input;
  final RuntimeLease lease;
  final int generation;
  final int id;
  final RunContext<I>? context;
  final Completer<RunOutcome<O>> completer = Completer<RunOutcome<O>>();
}

/// Creates standalone asynchronous actions.
AsyncAction<I, O> action<I, O>(
  FutureOr<O> Function(I input) operation, {
  List<Modifier<I, O>>? modifiers,
}) {
  late AsyncAction<I, O> result;
  final handle = RuntimeHandle<O>(
    onActivate: (_) => result._bind(),
    onDispose: (_) => result._disposeBindings(),
    onObserversChanged: (observed) => result._notifyObservers(observed),
    onLeaseCountChanged: (count) =>
        result._familyLifecycle?.runtimeLeaseChanged(result, count),
  );
  result = AsyncAction<I, O>._(
    handle,
    operation,
    List.unmodifiable(modifiers ?? <Modifier<I, O>>[]),
  );
  return result;
}

/// A resource action factory that requires an affect for every action.
final class ActionBinder<T> {
  ActionBinder._(this._source) : _familyLifecycle = _source.familyLifecycle;

  final AsyncSource<T> _source;
  FamilyLifecycle? _familyLifecycle;

  /// Creates a typed action bound to this resource's source.
  AsyncAction<I, O> call<I, O>(
    FutureOr<O> Function(I input) operation, {
    required Affect<T, I, O> affect,
    List<Modifier<I, O>>? modifiers,
  }) {
    final source = _source.affectSource;
    final unchangedAffect = isUnchangedAffect<T, I, O>(affect);
    late final AsyncAction<I, O> result;
    result = AsyncAction<I, O>._(
      RuntimeHandle<O>(
        onActivate: (_) {
          result._familyLifecycle?.runtimeActivated(result);
          result._bind();
        },
        onDispose: (_) {
          result._familyLifecycle?.runtimeBecameIdle(result);
          result._disposeBindings();
        },
        onObserversChanged: (observed) => result._notifyObservers(observed),
        onLeaseCountChanged: (count) =>
            result._familyLifecycle?.runtimeLeaseChanged(result, count),
      ),
      operation,
      List.unmodifiable(modifiers ?? <Modifier<I, O>>[]),
      beginAffect: unchangedAffect
          ? null
          : (run, input) async {
              final lease = source.retain();
              try {
                final context = _BoundAffectContext<T, I, O>(run, source);
                final transaction = await source.coordinate(
                  () => affect.begin(context, input),
                );
                return _AffectRun<O>(
                  onTimeout: (lateSettlement) {
                    if (_familyLifecycle?.isTerminal == true) {
                      return Future<void>.value();
                    }
                    return source.coordinate<void>(() {
                      transaction.onUncertain(
                        TimeoutException('Operation timed out'),
                      );
                      source.revalidateAfter(lateSettlement);
                    });
                  },
                  settle: (outcome) {
                    if (_familyLifecycle?.isTerminal == true) {
                      return Future<void>.value();
                    }
                    return source.coordinate<void>(
                      () => switch (outcome) {
                        RunSuccess<O>(:final value) => transaction.onSuccess(
                          value,
                        ),
                        RunFailure<O>(:final error, :final stackTrace) =>
                          transaction.onFailure(error, stackTrace),
                        RunCancelled<O>(:final reason) ||
                        RunSkipped<O>(
                          :final reason,
                        ) => transaction.onCancelled(reason),
                      },
                    );
                  },
                  disposeTransaction: () {
                    if (_familyLifecycle?.isTerminal == true) {
                      return transaction.onDispose();
                    }
                    return source.coordinate<void>(transaction.onDispose);
                  },
                  release: lease.release,
                  recover: () {
                    if (_familyLifecycle?.isTerminal != true) {
                      source.revalidate();
                    }
                  },
                );
              } catch (_) {
                lease.release();
                rethrow;
              }
            },
      retainUnchangedAffectSource: unchangedAffect ? source.retain : null,
      onUnchangedAffectTimeout: unchangedAffect
          ? (lateSettlement) {
              if (_familyLifecycle?.isTerminal == true) {
                return Future<void>.value();
              }
              return source.coordinate<void>(
                () => source.revalidateAfter(lateSettlement),
              );
            }
          : null,
      familyLifecycle: _familyLifecycle,
    );
    _familyLifecycle?.register(result.dispose);
    _actions.add(result);
    return result;
  }

  void _attachFamilyLifecycle(FamilyLifecycle lifecycle) {
    _familyLifecycle = lifecycle;
    for (final action in _actions) {
      action.attachFamilyLifecycle(lifecycle);
    }
  }

  final Set<AsyncAction<dynamic, dynamic>> _actions =
      <AsyncAction<dynamic, dynamic>>{};
}

/// A typed source and record of actions that affect it.
///
/// This is a lightweight grouping, not a runtime owner. Dispose the source and
/// action handles explicitly; this lets multiple resources safely share one
/// source without one resource disposing another's source.
final class Resource<T, A extends Record> {
  const Resource._(this.source, this.actions, this._binder);

  final ActionBinder<T> _binder;

  /// The primary source shared by the bound actions.
  final AsyncSource<T> source;

  /// The strongly typed record returned by the action builder.
  final A actions;

  void _attachFamilyLifecycle(FamilyLifecycle lifecycle) {
    source.attachFamilyLifecycle(lifecycle);
    _binder._attachFamilyLifecycle(lifecycle);
  }
}

/// Groups a source with a record of actions, each requiring an affect.
final class ResourceFactory {
  const ResourceFactory();

  Resource<T, A> call<T, A extends Record>({
    required AsyncSource<T> source,
    required A Function(ActionBinder<T> bind) actions,
  }) {
    final binder = ActionBinder<T>._(source);
    final boundActions = actions(binder);
    return Resource<T, A>._(source, boundActions, binder);
  }

  /// Creates a lazily populated family of resources keyed by stable equality.
  ResourceFamily<K, T, A> family<K, T, A extends Record>(
    Resource<T, A> Function(K key) create, {
    int maxEntries = 64,
    Duration idleTtl = const Duration(seconds: 30),
  }) => ResourceFamily<K, T, A>._(
    FamilyRegistry<K, Resource<T, A>>(
      maxEntries: maxEntries,
      idleTtl: idleTtl,
      create: (key, lifecycle) =>
          create(key).._attachFamilyLifecycle(lifecycle),
    ),
  );
}

/// Callable resource factory with parameterized family support.
const resource = ResourceFactory();

/// Equality-keyed family of lazily constructed resources.
final class ResourceFamily<K, T, A extends Record> {
  const ResourceFamily._(this._registry);

  final FamilyRegistry<K, Resource<T, A>> _registry;

  /// Returns the canonical resource for [key] without starting source I/O.
  Resource<T, A> call(K key) => _registry[key];

  /// Evicts [key] and terminally disposes its source and action runtimes.
  bool evict(K key) => _registry.evict(key);

  /// Terminally disposes every resident resource and this family.
  void dispose() => _registry.dispose();

  /// Number of resident resource entries, including idle entries.
  int get length => _registry.length;
}

/// Creates an aggregate diagnostic snapshot for [family].
FamilyDiagnostics resourceFamilyDiagnostics<K, T, A extends Record>(
  ResourceFamily<K, T, A> family,
) {
  final counts = family._registry.diagnosticCounts;
  return FamilyDiagnostics(
    isDisposed: family._registry.isDisposed,
    residentEntryCount: family._registry.length,
    activeEntryCount: counts.active,
    retainedEntryCount: counts.retained,
  );
}

final class _BoundAffectContext<T, I, O> implements AffectContext<T, I, O> {
  const _BoundAffectContext(this.run, this.source);

  @override
  final RunContext<I> run;

  @override
  final AffectSource<T> source;
}

final class _AffectRun<O> {
  const _AffectRun({
    required this.onTimeout,
    required this.settle,
    required this.disposeTransaction,
    required this.release,
    required this.recover,
  });

  final FutureOr<void> Function(Future<void> lateSettlement) onTimeout;
  final FutureOr<void> Function(RunOutcome<O> outcome) settle;
  final FutureOr<void> Function() disposeTransaction;
  final void Function() release;
  final void Function() recover;

  Future<void> dispose() async {
    try {
      await disposeTransaction();
    } finally {
      release();
    }
  }

  void recoverFromHookError() {
    try {
      recover();
    } catch (_) {
      // Preserve and report the original affect hook failure.
    }
  }
}

final class _ActionModifierContext<I, O> implements ModifierContext<I, O> {
  _ActionModifierContext(this.action)
    : _runtimeEpoch = action._handle.runtimeEpoch;

  final AsyncAction<I, O> action;
  final int _runtimeEpoch;
  bool _isBinding = true;

  void _finishBinding() => _isBinding = false;

  void _checkCurrent() {
    if (isDisposed) throw StateError('Modifier binding has expired.');
  }

  @override
  OperationKind get kind => OperationKind.action;

  @override
  AsyncState<O> get snapshot => action.peek();

  @override
  bool get isObserved => action._handle.isObserved;

  @override
  bool get isDisposed =>
      action._handle.phase == RuntimePhase.disposed ||
      action._handle.runtimeEpoch != _runtimeEpoch;

  @override
  RuntimeLease retain() {
    _checkCurrent();
    return action._handle.retain();
  }

  @override
  void requestRefresh() => _checkCurrent();

  @override
  void configureConcurrency(ConcurrencyMode mode) {
    _checkCurrent();
    if (!_isBinding) {
      throw StateError('Concurrency must be configured during binding.');
    }
    if (action._pendingCount != 0) {
      throw StateError('Concurrency cannot change while runs are pending.');
    }
    if (action._concurrencyConfigured && action._concurrencyMode != mode) {
      throw StateError('Conflicting concurrency modifiers.');
    }
    action._concurrencyMode = mode;
    action._concurrencyConfigured = true;
  }
}
