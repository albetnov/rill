import 'dart:async';
import 'dart:collection';

import 'package:alien_signals/preset.dart' show setActiveSub;

import 'async_state.dart';
import 'run_outcome.dart';
import 'runtime_handle.dart';

/// A standalone asynchronous command with FIFO execution and reactive state.
final class AsyncAction<I, O> {
  AsyncAction._(this._handle, this._operation);

  final RuntimeHandle<O> _handle;
  final FutureOr<O> Function(I input) _operation;
  final Queue<_Invocation<I, O>> _queue = Queue<_Invocation<I, O>>();
  final Set<_Invocation<I, O>> _running = <_Invocation<I, O>>{};
  bool _draining = false;
  int _pendingCount = 0;

  /// Reads the current action state without starting an invocation.
  AsyncState<O> call() => _handle();

  /// Reads a state snapshot without tracking or activating the runtime.
  AsyncState<O> peek() => _handle.peek();

  /// Enqueues [input] and completes with this invocation's captured outcome.
  Future<RunOutcome<O>> run(I input) {
    final lease = _handle.retain();
    final invocation = _Invocation<I, O>(input, lease, _handle.generation);
    _queue.addLast(invocation);
    _pendingCount++;
    _publishPending();
    unawaited(_drain());
    return invocation.completer.future;
  }

  /// Cancels queued invocations. An operation already executing is unaffected.
  int cancelQueued([Object? reason]) {
    final cancelled = _queue.length;
    while (_queue.isNotEmpty) {
      final invocation = _queue.removeFirst();
      invocation.lease.release();
      _pendingCount--;
      invocation.completer.complete(RunCancelled<O>(reason));
    }
    _publishPending();
    return cancelled;
  }

  /// Clears the last terminal state when no invocation is queued or running.
  bool reset() {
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

  Future<void> _drain() async {
    if (_draining) return;
    _draining = true;
    try {
      while (_queue.isNotEmpty) {
        final invocation = _queue.removeFirst();
        _running.add(invocation);
        final generation = invocation.generation;
        _handle.publishIfCurrent(
          generation,
          AsyncState<O>(
            activity: AsyncActivity.loading,
            pendingCount: _pendingCount,
          ),
        );
        final outcome = await _execute(invocation.input);

        _pendingCount--;
        _running.remove(invocation);
        if (generation == _handle.generation) {
          _publishOutcome(generation, outcome);
        }
        invocation.completer.complete(outcome);
        invocation.lease.release();
      }
    } finally {
      _draining = false;
      if (_queue.isNotEmpty) unawaited(_drain());
    }
  }

  Future<RunOutcome<O>> _execute(I input) async {
    late final FutureOr<O> result;
    final previous = setActiveSub(null);
    try {
      result = _operation(input);
    } catch (error, stackTrace) {
      return RunFailure<O>(error, stackTrace);
    } finally {
      setActiveSub(previous);
    }
    try {
      return RunSuccess<O>(await result);
    } catch (error, stackTrace) {
      return RunFailure<O>(error, stackTrace);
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

final class _Invocation<I, O> {
  _Invocation(this.input, this.lease, this.generation);

  final I input;
  final RuntimeLease lease;
  final int generation;
  final Completer<RunOutcome<O>> completer = Completer<RunOutcome<O>>();
}

/// Creates standalone asynchronous actions.
AsyncAction<I, O> action<I, O>(FutureOr<O> Function(I input) operation) {
  final handle = RuntimeHandle<O>(onActivate: (_) {}, onDispose: (_) {});
  return AsyncAction<I, O>._(handle, operation);
}
