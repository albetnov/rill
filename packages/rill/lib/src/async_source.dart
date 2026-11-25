import 'dart:async';

import 'package:alien_signals/alien_signals.dart' show Effect, effect;

import 'async_state.dart';
import 'run_outcome.dart';
import 'runtime_handle.dart';
import 'modifier.dart';

/// A lazy reactive handle for a Future or Stream value.
final class AsyncSource<T> {
  AsyncSource._(this._handle, this._kind, this._modifiers);

  final RuntimeHandle<T> _handle;
  final _SourceKind _kind;
  final List<Modifier<NoInput, T>> _modifiers;
  List<ModifierBinding<NoInput, T>> _bindings = <ModifierBinding<NoInput, T>>[];
  int _nextRunId = 0;
  Future<T>? _futureRun;
  StreamSubscription<T>? _subscription;
  Future<T>? _nextAuthoritative;
  Completer<T>? _nextCompleter;
  Effect? _dependencyDisposer;
  int _trackingEpoch = 0;

  /// The current state; tracked access activates this source.
  AsyncState<T> call() => _handle();

  /// Current state without tracking or activation.
  AsyncState<T> peek() => _handle.peek();

  /// Fetches once and returns a captured, non-throwing outcome.
  Future<RunOutcome<T>> refresh() async {
    final lease = _handle.retain();
    try {
      if (_kind == _SourceKind.stream) {
        final value = await _waitForNext();
        return RunSuccess<T>(value);
      }
      final generation = _handle.beginGeneration();
      final run = _startFuture(generation, refreshing: true, force: true);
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
    if (_handle.phase != RuntimePhase.active) return;
    final generation = _handle.beginGeneration();
    if (_kind == _SourceKind.future) {
      unawaited(
        _startFuture(
          generation,
          refreshing: true,
          force: true,
        ).then<void>((_) {}, onError: (Object _, StackTrace _) {}),
      );
    } else {
      final old = _subscription;
      _subscription = null;
      if (old == null) {
        _startStream(generation);
      } else {
        unawaited(
          old.cancel().then((_) {
            if (_handle.generation == generation &&
                _handle.phase == RuntimePhase.active) {
              _startStream(generation);
            }
          }),
        );
      }
    }
  }

  /// One-shot authoritative result. Errors and empty stream completion throw.
  Future<T> get future {
    final current = _handle.peek();
    if (current.hasData &&
        current.error == null &&
        current.activity == AsyncActivity.idle) {
      return Future<T>.value(current.data as T);
    }
    if (_kind == _SourceKind.stream) return _waitForNext();
    final lease = _handle.retain();
    final value = _startFuture(_handle.generation, refreshing: false);
    return value.whenComplete(lease.release);
  }

  /// Explicitly tears down subscriptions and runtime state.
  void dispose() => _handle.dispose();

  void _activate(int generation) {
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
            ).then<void>((_) {}, onError: (Object _, StackTrace _) {}),
          );
        } else if (_subscription == null) {
          _startStream(current);
        } else {
          final old = _subscription!;
          _subscription = null;
          unawaited(
            old.cancel().then((_) {
              if (_handle.generation == current &&
                  _handle.phase == RuntimePhase.active) {
                _startStream(current);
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
  }) {
    if (!force && _futureRun != null) return _futureRun!;
    final old = _handle.peek();
    _handle.publishIfCurrent(
      generation,
      old.copyWith(
        activity: old.hasData
            ? AsyncActivity.refreshing
            : AsyncActivity.loading,
        clearError: true,
      ),
    );
    final initial = Future<T>.sync(_loader);
    // The middleware may defer awaiting this first attempt while admission
    // hooks run, so attach an error observer before that asynchronous gap.
    unawaited(initial.then<void>((_) {}, onError: (Object _, StackTrace _) {}));
    final run = _executeFuture(generation, initial);
    _futureRun = run;
    run
        .then<void>(
          (value) {
            _handle.publishIfCurrent(
              generation,
              AsyncState<T>(data: value, hasData: true),
            );
            _completeNext(value);
          },
          onError: (Object error, StackTrace stack) {
            final state = _handle.peek();
            _handle.publishIfCurrent(
              generation,
              state.copyWith(
                error: error,
                stackTrace: stack,
                activity: AsyncActivity.idle,
              ),
            );
            _failNext(error, stack);
          },
        )
        .whenComplete(() {
          if (identical(_futureRun, run)) _futureRun = null;
        });
    return run;
  }

  FutureOr<T> Function() get _loader => _loaderValue;
  late final FutureOr<T> Function() _loaderValue;

  void _startStream(int generation) {
    if (_subscription != null) return;
    final old = _handle.peek();
    _handle.publishIfCurrent(
      generation,
      old.copyWith(
        activity: old.hasData
            ? AsyncActivity.refreshing
            : AsyncActivity.loading,
        clearError: true,
      ),
    );
    try {
      _subscription = _executeStream(generation, _streamLoader()).listen(
        (value) {
          _handle.publishIfCurrent(
            generation,
            AsyncState<T>(data: value, hasData: true),
          );
          _completeNext(value);
        },
        onError: (Object error, StackTrace stack) {
          final state = _handle.peek();
          _handle.publishIfCurrent(
            generation,
            state.copyWith(
              error: error,
              stackTrace: stack,
              activity: state.hasData
                  ? AsyncActivity.idle
                  : AsyncActivity.loading,
            ),
          );
          _failNext(error, stack);
        },
        onDone: () {
          final state = _handle.peek();
          _handle.publishIfCurrent(
            generation,
            state.copyWith(activity: AsyncActivity.idle),
          );
          final completer = _nextCompleter;
          if (completer != null && !completer.isCompleted) {
            completer.completeError(
              StateError('Stream completed without a value'),
            );
          }
        },
      );
    } catch (error, stack) {
      _handle.publishIfCurrent(
        generation,
        old.copyWith(error: error, stackTrace: stack),
      );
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
    _trackingEpoch++;
    _dependencyDisposer?.call();
    _dependencyDisposer = null;
    _futureRun = null;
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

  Future<T> _executeFuture(int generation, Future<T> initial) async {
    final run = _createRun(generation);
    final releases = <void Function()>[];
    var firstCall = true;
    late RunOutcome<T> outcome;
    try {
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
          if (firstCall) {
            firstCall = false;
            return initial;
          }
          return Future<T>.sync(_loader);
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
      outcome = RunFailure<T>(error, stackTrace);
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

  Stream<T> _executeStream(int generation, Stream<T> initial) {
    if (_bindings.isEmpty) return initial;
    return _streamLifecycle(generation, initial);
  }

  Stream<T> _streamLifecycle(int generation, Stream<T> initial) =>
      Stream<T>.multi((controller) {
        final run = _createRun(generation);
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
                if (firstCall) {
                  firstCall = false;
                  return initial;
                }
                return _streamLoader();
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
                controller.addError(error, stackTrace);
              },
              onDone: () {
                controller.close();
                settle(
                  emitted
                      ? RunSuccess<T>(_handle.peek().data as T)
                      : RunSkipped<T>('empty stream'),
                );
              },
            );
          } catch (error, stackTrace) {
            controller.addError(error, stackTrace);
            controller.close();
            settle(RunFailure<T>(error, stackTrace));
          }
        }

        unawaited(start());
      });

  RunContext<NoInput> _createRun(int generation) => RunContext<NoInput>(
    id: generation + ++_nextRunId,
    input: const NoInput(),
    reason: RunReason.activation,
    kind: _kind == _SourceKind.future
        ? OperationKind.futureSource
        : OperationKind.streamSource,
    requestedAt: DateTime.now(),
    cancellation: CancellationScope(),
  );

  void _ignoreHook(void Function() hook) {
    try {
      hook();
    } catch (_) {}
  }
}

enum _SourceKind { future, stream }

final class _SourceModifierContext<T> implements ModifierContext<NoInput, T> {
  _SourceModifierContext(this.source);
  final AsyncSource<T> source;

  @override
  OperationKind get kind => source._kind == _SourceKind.future
      ? OperationKind.futureSource
      : OperationKind.streamSource;

  @override
  AsyncState<T> get snapshot => source.peek();

  @override
  bool get isObserved => source._handle.isObserved;

  @override
  bool get isDisposed => source._handle.phase == RuntimePhase.disposed;

  @override
  RuntimeLease retain() => source._handle.retain();

  @override
  void requestRefresh() => source.invalidate();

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
  }) {
    late AsyncSource<T> source;
    final handle = RuntimeHandle<T>(
      onActivate: (generation) => source._activate(generation),
      onDispose: (generation) => source._dispose(generation),
      onObserversChanged: (observed) => source._notifyObservers(observed),
    );
    source = AsyncSource<T>._(
      handle,
      _SourceKind.future,
      List.unmodifiable(modifiers ?? <Modifier<NoInput, T>>[]),
    ).._loaderValue = loader;
    return source;
  }

  AsyncSource<T> stream<T>(
    Stream<T> Function() loader, {
    List<Modifier<NoInput, T>>? modifiers,
  }) {
    late AsyncSource<T> source;
    final handle = RuntimeHandle<T>(
      onActivate: (generation) => source._activate(generation),
      onDispose: (generation) => source._dispose(generation),
      onObserversChanged: (observed) => source._notifyObservers(observed),
    );
    source = AsyncSource<T>._(
      handle,
      _SourceKind.stream,
      List.unmodifiable(modifiers ?? <Modifier<NoInput, T>>[]),
    ).._streamLoaderValue = loader;
    return source;
  }
}

/// Factory for lazy Future and Stream sources.
const source = SourceFactory();
