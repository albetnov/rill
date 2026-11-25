import 'dart:async';

import 'package:alien_signals/alien_signals.dart' show Effect, effect;

import 'async_state.dart';
import 'run_outcome.dart';
import 'runtime_handle.dart';

/// A lazy reactive handle for a Future or Stream value.
final class AsyncSource<T> {
  AsyncSource._(this._handle, this._kind);

  final RuntimeHandle<T> _handle;
  final _SourceKind _kind;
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
    final run = Future<T>.sync(_loader);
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
      _subscription = _streamLoader().listen(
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
    _failNext(StateError('Source disposed'), StackTrace.current);
  }
}

enum _SourceKind { future, stream }

/// Callable source factory, including the Stream constructor.
final class SourceFactory {
  const SourceFactory();

  AsyncSource<T> call<T>(FutureOr<T> Function() loader) {
    late AsyncSource<T> source;
    final handle = RuntimeHandle<T>(
      onActivate: (generation) => source._activate(generation),
      onDispose: (generation) => source._dispose(generation),
    );
    source = AsyncSource<T>._(handle, _SourceKind.future)
      .._loaderValue = loader;
    return source;
  }

  AsyncSource<T> stream<T>(Stream<T> Function() loader) {
    late AsyncSource<T> source;
    final handle = RuntimeHandle<T>(
      onActivate: (generation) => source._activate(generation),
      onDispose: (generation) => source._dispose(generation),
    );
    source = AsyncSource<T>._(handle, _SourceKind.stream)
      .._streamLoaderValue = loader;
    return source;
  }
}

/// Factory for lazy Future and Stream sources.
const source = SourceFactory();
