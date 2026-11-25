import 'dart:async';

import 'async_state.dart';
import 'cancellation_scope.dart';
import 'run_outcome.dart';
import 'runtime_handle.dart';

export 'cancellation_scope.dart' show CancellationScope;
export 'runtime_handle.dart' show RuntimeLease;

/// Identifies the kind of operation governed by a modifier binding.
enum OperationKind { futureSource, streamSource, action }

/// Describes why a logical operation started.
enum RunReason {
  activation,
  dependencyChanged,
  refresh,
  revalidation,
  invocation,
}

/// A marker input for Future and Stream sources without declared parameters.
final class NoInput {
  /// Creates the shared source input marker.
  const NoInput();
}

/// Reusable immutable policy that creates one binding per runtime.
abstract interface class Modifier<I, O> {
  /// Creates an independent binding for [context].
  ModifierBinding<I, O> bind(ModifierContext<I, O> context);
}

/// Mutable per-runtime hooks and middleware supplied by a modifier.
abstract class ModifierBinding<I, O> {
  /// Creates a pass-through binding.
  const ModifierBinding();

  /// Reports that the runtime gained its first observer.
  void onObserved() {}

  /// Reports that the runtime lost its last observer.
  void onUnobserved() {}

  /// Releases binding-owned timers, subscriptions, and leases.
  void onDispose() {}

  /// Admits or skips a logical run.
  FutureOr<Admission> admit(RunContext<I> run) => const Admission.allow();

  /// Reports that an admitted operation is starting.
  void onStart(RunContext<I> run) {}

  /// Reports that a logical run has been requested, before it is queued.
  void onRequested(RunContext<I> run) {}

  /// Reports one terminal result for a logical run.
  void onSettled(RunOutcome<O> outcome) {}

  /// Wraps a Future execution.
  Future<O> aroundFuture(ExecutionContext<I> context, FutureNext<I, O> next) =>
      next(context);

  /// Wraps a Stream execution.
  Stream<O> aroundStream(ExecutionContext<I> context, StreamNext<I, O> next) =>
      next(context);
}

/// Capabilities available to a modifier while it is bound to a runtime.
abstract interface class ModifierContext<I, O> {
  /// The kind of operation governed by this binding.
  OperationKind get kind;

  /// Reads a snapshot without tracking or activation.
  AsyncState<O> get snapshot;

  /// Whether the runtime currently has at least one observer.
  bool get isObserved;

  /// Whether this binding has been disposed.
  bool get isDisposed;

  /// Acquires an independently releasable runtime lease.
  RuntimeLease retain();

  /// Requests a source refresh when supported by this operation kind.
  void requestRefresh();

  /// Configures an action concurrency strategy during binding.
  void configureConcurrency(ConcurrencyMode mode);
}

/// Metadata and cancellation scope for one logical run.
final class RunContext<I> {
  /// Creates immutable run metadata.
  const RunContext({
    required this.id,
    required this.input,
    required this.reason,
    required this.kind,
    required this.requestedAt,
    required this.cancellation,
    this.preparedKey,
  });

  /// Monotonically increasing operation identifier.
  final int id;

  /// Input associated with this run.
  final I input;

  /// Reason the run started.
  final RunReason reason;

  /// Operation kind associated with this run.
  final OperationKind kind;

  /// Time the run was requested.
  final DateTime requestedAt;

  /// Cooperative cancellation scope for this run.
  final CancellationScope cancellation;

  /// Immutable identity captured by a prepared source, when present.
  final Object? preparedKey;
}

/// Execution metadata passed through nested Future or Stream middleware.
final class ExecutionContext<I> {
  /// Creates an execution context for [run].
  const ExecutionContext(this.run, this.cancellation, {this.onTimeout});

  /// The logical run being executed.
  final RunContext<I> run;

  /// Cancellation scope visible to this execution branch.
  final CancellationScope cancellation;

  /// Reports the underlying executor settlement when middleware times out.
  ///
  /// The callback observes settlement only; it cannot alter the action result.
  final FutureOr<void> Function(Future<void> lateSettlement)? onTimeout;

  /// Reports [lateSettlement] if this branch times out.
  Future<void> reportTimeout(Future<void> lateSettlement) async {
    await onTimeout?.call(lateSettlement);
  }

  /// Creates an independently cancellable child execution branch.
  ExecutionContext<I> fork() => ExecutionContext<I>(
    run,
    CancellationScope(cancellation),
    onTimeout: onTimeout,
  );
}

/// Future middleware continuation.
typedef FutureNext<I, O> = Future<O> Function(ExecutionContext<I> context);

/// Stream middleware continuation.
typedef StreamNext<I, O> = Stream<O> Function(ExecutionContext<I> context);

/// Retries Future and Stream executions according to an explicit policy.
final class RetryModifier<I, O> implements Modifier<I, O> {
  /// Creates a retry policy with a total [maxAttempts] including the first.
  const RetryModifier({
    required this.maxAttempts,
    this.delay = Duration.zero,
    this.retryIf,
  }) : assert(maxAttempts > 0);

  /// Maximum number of attempts, including the initial execution.
  final int maxAttempts;

  /// Delay between attempts.
  final Duration delay;

  /// Optional predicate that decides whether an error should be retried.
  final bool Function(Object error)? retryIf;

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) =>
      _RetryBinding<I, O>(this);
}

/// Adds bounded retries to an operation.
Modifier<I, O> withRetry<I, O>({
  int maxAttempts = 3,
  Duration delay = Duration.zero,
  bool Function(Object error)? retryIf,
}) => RetryModifier<I, O>(
  maxAttempts: maxAttempts,
  delay: delay,
  retryIf: retryIf,
);

final class _RetryBinding<I, O> extends ModifierBinding<I, O> {
  _RetryBinding(this.modifier);
  final RetryModifier<I, O> modifier;

  @override
  Future<O> aroundFuture(
    ExecutionContext<I> context,
    FutureNext<I, O> next,
  ) async {
    for (var attempt = 1; ; attempt++) {
      context.cancellation.throwIfCancelled();
      try {
        return await next(context);
      } catch (error) {
        if (error is TimeoutException ||
            attempt >= modifier.maxAttempts ||
            !(modifier.retryIf?.call(error) ?? true)) {
          rethrow;
        }
        await context.cancellation.delay(modifier.delay);
      }
    }
  }

  @override
  Stream<O> aroundStream(
    ExecutionContext<I> context,
    StreamNext<I, O> next,
  ) async* {
    for (var attempt = 1; ; attempt++) {
      context.cancellation.throwIfCancelled();
      try {
        await for (final value in next(context)) {
          yield value;
        }
        return;
      } catch (error) {
        if (context.cancellation.isCancelled) return;
        if (attempt >= modifier.maxAttempts ||
            !(modifier.retryIf?.call(error) ?? true)) {
          rethrow;
        }
        try {
          await context.cancellation.delay(modifier.delay);
        } catch (_) {
          if (context.cancellation.isCancelled) return;
          rethrow;
        }
      }
    }
  }
}

/// Applies a deadline to one Future middleware scope.
final class TimeoutModifier<I, O> implements Modifier<I, O> {
  /// Creates a timeout with [duration].
  const TimeoutModifier(this.duration);

  /// Deadline for the wrapped Future execution.
  final Duration duration;

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) =>
      _TimeoutBinding<I, O>(duration);
}

/// Times out an operation after [duration].
Modifier<I, O> withTimeout<I, O>(Duration duration) =>
    TimeoutModifier<I, O>(duration);

final class _TimeoutBinding<I, O> extends ModifierBinding<I, O> {
  _TimeoutBinding(this.duration);
  final Duration duration;

  @override
  Future<O> aroundFuture(ExecutionContext<I> context, FutureNext<I, O> next) {
    final branch = context.fork();
    final execution = next(branch);
    return execution
        .timeout(
          duration,
          onTimeout: () async {
            final lateSettlement = execution.then<void>(
              (_) {},
              onError: (Object _, StackTrace _) {},
            );
            await context.reportTimeout(lateSettlement);
            branch.cancellation.cancel(
              TimeoutException('Operation timed out', duration),
            );
            throw TimeoutException('Operation timed out', duration);
          },
        )
        .whenComplete(() => branch.cancellation.cancel('timeout scope closed'));
  }
}

/// Applies an idle deadline to a Stream.
final class StreamTimeoutModifier<I, O> implements Modifier<I, O> {
  /// Creates an idle timeout with [duration].
  const StreamTimeoutModifier(this.duration);

  /// Maximum time allowed before the first event or between later events.
  final Duration duration;

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) =>
      _StreamTimeoutBinding<I, O>(duration);
}

/// Times out a Stream before its first event or while it is idle.
Modifier<I, O> withStreamTimeout<I, O>(Duration duration) =>
    StreamTimeoutModifier<I, O>(duration);

final class _StreamTimeoutBinding<I, O> extends ModifierBinding<I, O> {
  _StreamTimeoutBinding(this.duration);
  final Duration duration;

  @override
  Stream<O> aroundStream(ExecutionContext<I> context, StreamNext<I, O> next) =>
      next(context).timeout(duration);
}

/// Delays admission and supersedes prior pending requests.
final class DebounceModifier<I, O> implements Modifier<I, O> {
  /// Creates a debounce policy with [duration].
  const DebounceModifier(this.duration);

  /// Quiet period required before admission.
  final Duration duration;

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) =>
      _DebounceBinding<I, O>(duration);
}

/// Debounces action requests for [duration].
Modifier<I, O> withDebounce<I, O>(Duration duration) =>
    DebounceModifier<I, O>(duration);

final class _DebounceBinding<I, O> extends ModifierBinding<I, O> {
  _DebounceBinding(this.duration);
  final Duration duration;
  RunContext<I>? _latest;
  bool _pending = false;

  @override
  void onRequested(RunContext<I> run) {
    if (_pending) _latest?.cancellation.cancel('debounced');
    _latest = run;
    _pending = true;
  }

  @override
  FutureOr<Admission> admit(RunContext<I> run) async {
    if (run.reason != RunReason.activation) {
      await run.cancellation.delay(duration);
    }
    return const Admission.allow();
  }

  @override
  void onStart(RunContext<I> run) {
    if (identical(_latest, run)) _pending = false;
  }
}

/// Configures action admission behavior.
final class ConcurrencyModifier<I, O> implements Modifier<I, O> {
  /// Creates a concurrency policy using [mode].
  const ConcurrencyModifier(this.mode);

  /// Scheduling strategy for the action.
  final ConcurrencyMode mode;

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) {
    if (context.kind != OperationKind.action) {
      throw StateError('Concurrency modifiers apply only to actions.');
    }
    context.configureConcurrency(mode);
    return _NoopBinding<I, O>();
  }
}

final class _NoopBinding<I, O> extends ModifierBinding<I, O> {}

/// Configures sequential, parallel, droppable, or restartable action runs.
Modifier<I, O> withConcurrency<I, O>(ConcurrencyMode mode) =>
    ConcurrencyModifier<I, O>(mode);

/// Retains a runtime until its explicit disposal.
final class KeepAliveModifier<I, O> implements Modifier<I, O> {
  /// Creates a keep-alive policy.
  const KeepAliveModifier();

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) =>
      _KeepAliveBinding<I, O>(context.retain());
}

/// Keeps the bound runtime alive until explicit disposal.
Modifier<I, O> keepAlive<I, O>() => KeepAliveModifier<I, O>();

final class _KeepAliveBinding<I, O> extends ModifierBinding<I, O> {
  _KeepAliveBinding(this.lease);
  final RuntimeLease lease;

  @override
  void onDispose() => lease.release();
}

/// Retains a runtime for a period after its last observer leaves.
final class KeepAliveForModifier<I, O> implements Modifier<I, O> {
  /// Creates a timed retention policy.
  const KeepAliveForModifier(this.duration);

  /// Retention period after the last observer leaves.
  final Duration duration;

  @override
  ModifierBinding<I, O> bind(ModifierContext<I, O> context) =>
      _KeepAliveForBinding<I, O>(context, duration);
}

/// Retains a runtime for [duration] after it becomes unobserved.
Modifier<I, O> keepAliveFor<I, O>(Duration duration) =>
    KeepAliveForModifier<I, O>(duration);

final class _KeepAliveForBinding<I, O> extends ModifierBinding<I, O> {
  _KeepAliveForBinding(this.context, this.duration);
  final ModifierContext<I, O> context;
  final Duration duration;
  RuntimeLease? _lease;
  Timer? _timer;

  @override
  void onUnobserved() {
    _timer?.cancel();
    _lease ??= context.retain();
    _timer = Timer(duration, () {
      _lease?.release();
      _lease = null;
      _timer = null;
    });
  }

  @override
  void onObserved() {
    _timer?.cancel();
    _timer = null;
    _lease?.release();
    _lease = null;
  }

  @override
  void onDispose() {
    _timer?.cancel();
    _timer = null;
    _lease?.release();
    _lease = null;
  }
}

/// Result of admission before an operation enters execution.
sealed class Admission {
  /// Creates an admission result.
  const Admission();

  /// Admits a run and optionally supplies a permit release callback.
  const factory Admission.allow([void Function()? release]) = AdmissionAllowed;

  /// Rejects a run with an optional reason.
  const factory Admission.skip([Object? reason]) = AdmissionSkipped;
}

/// An admitted run with an optional release callback.
final class AdmissionAllowed extends Admission {
  /// Creates an admitted result.
  const AdmissionAllowed([this.release]);

  /// Releases admission resources after settlement.
  final void Function()? release;
}

/// A run rejected before execution.
final class AdmissionSkipped extends Admission {
  /// Creates a skipped result.
  const AdmissionSkipped([this.reason]);

  /// Reason for skipping this run.
  final Object? reason;
}

/// Action scheduling strategies configurable by action modifiers.
enum ConcurrencyMode { sequential, parallel, droppable, restartable }
