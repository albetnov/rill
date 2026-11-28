import 'dart:async';

import 'async_state.dart';
import 'modifier.dart';

/// Coordinates one resource action with its primary source.
///
/// A resource requires one affect per bound action. The affect begins only
/// after action admission and settles once for the logical action run.
abstract interface class Affect<T, I, O> {
  /// Begins a transaction for [input] before the action executor starts.
  FutureOr<AffectTransaction<T, I, O>> begin(
    AffectContext<T, I, O> context,
    I input,
  );
}

/// Capabilities provided to an affect transaction.
abstract interface class AffectContext<T, I, O> {
  /// Metadata for the logical action run.
  RunContext<I> get run;

  /// Safe capabilities for the resource's primary source.
  AffectSource<T> get source;
}

/// Safe source operations available to an affect.
abstract interface class AffectSource<T> {
  /// Current source snapshot without tracking or activation.
  AsyncState<T> get snapshot;

  /// Whether the source currently has observers.
  bool get isObserved;

  /// Holds an existing source runtime through transaction settlement.
  ///
  /// This lease does not activate a cold source.
  RuntimeLease retain();

  /// Runs affect coordination sequentially for every resource sharing source.
  Future<R> coordinate<R>(FutureOr<R> Function() operation);

  /// Revalidates an observed or otherwise actively retained source.
  ///
  /// Inactive sources remain lazy and fetch on their next activation.
  void revalidate();

  /// Revalidates now and again when [lateSettlement] eventually completes.
  void revalidateAfter(Future<void> lateSettlement);

  /// Applies [update] to the current authoritative value.
  ///
  /// Returns false and requests revalidation when no authoritative value is
  /// available. The result is not exposed as a raw state mutation capability.
  bool reconcile<R>(R result, T Function(T current, R result) update);

  /// Adds an optimistic projection over the current authoritative value.
  OptimisticLayer<T> project<I>(
    I input,
    T Function(T current, I input) update, {
    bool Function(T authoritative, I input)? confirms,
  });
}

/// Handle for one optimistic projection. Settling it never affects other layers.
abstract interface class OptimisticLayer<T> {
  /// Marks the mutation successful; a confirmation predicate may now match.
  void succeeded();

  /// Removes this projection after success or failure.
  void settle();
}

/// Terminal hooks for one admitted affect transaction.
abstract class AffectTransaction<T, I, O> {
  /// Creates a transaction with default no-op terminal hooks.
  const AffectTransaction();

  /// Called after the action succeeds.
  FutureOr<void> onSuccess(O result) {}

  /// Called after the action fails.
  FutureOr<void> onFailure(Object error, StackTrace stackTrace) {}

  /// Called when an admitted action is cancelled before normal settlement.
  FutureOr<void> onCancelled(Object? reason) {}

  /// Called when execution timed out after starting and may still settle.
  FutureOr<void> onUncertain(Object reason) => onCancelled(reason);

  /// Releases transaction-owned resources after a terminal hook.
  FutureOr<void> onDispose() {}
}

/// Revalidates the primary source after a successful action.
Affect<T, I, O> revalidate<T, I, O>() => _RevalidateAffect<T, I, O>();

/// Leaves the primary source unchanged after a successful action.
Affect<T, I, O> unchanged<T, I, O>() => _UnchangedAffect<T, I, O>();

/// Whether [affect] is the built-in source-neutral affect.
///
/// This implementation detail lets the action runtime omit transaction
/// coordination for [unchanged] without exposing its concrete type.
bool isUnchangedAffect<T, I, O>(Affect<T, I, O> affect) =>
    affect is _UnchangedAffect<T, I, O>;

/// Reconciles a successful result into the primary source's current value.
Affect<T, I, O> reconcile<T, I, O>(T Function(T current, O result) update) =>
    _ReconcileAffect<T, I, O>(update);

/// Applies [project] immediately after admission and removes it on settlement.
///
/// [confirms] optionally retires a successful layer when a later stream value
/// confirms the mutation. Stream events received before success never confirm.
Affect<T, I, O> optimistic<T, I, O>(
  T Function(T current, I input) project, {
  bool Function(T authoritative, I input)? confirms,
  T Function(T current, O result)? reconcile,
}) => _OptimisticAffect<T, I, O>(project, confirms, reconcile);

final class _RevalidateAffect<T, I, O> implements Affect<T, I, O> {
  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) =>
      _RevalidateTransaction<T, I, O>(context.source);
}

final class _RevalidateTransaction<T, I, O> extends AffectTransaction<T, I, O> {
  const _RevalidateTransaction(this.source);

  final AffectSource<T> source;

  @override
  void onSuccess(O result) => source.revalidate();
}

final class _UnchangedAffect<T, I, O> implements Affect<T, I, O> {
  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) =>
      _UnchangedTransaction<T, I, O>();
}

final class _UnchangedTransaction<T, I, O> extends AffectTransaction<T, I, O> {
  const _UnchangedTransaction();
}

final class _ReconcileAffect<T, I, O> implements Affect<T, I, O> {
  const _ReconcileAffect(this.update);

  final T Function(T current, O result) update;

  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) =>
      _ReconcileTransaction<T, I, O>(context.source, update);
}

final class _ReconcileTransaction<T, I, O> extends AffectTransaction<T, I, O> {
  const _ReconcileTransaction(this.source, this.update);

  final AffectSource<T> source;
  final T Function(T current, O result) update;

  @override
  void onSuccess(O result) {
    source.reconcile<O>(result, update);
  }
}

final class _OptimisticAffect<T, I, O> implements Affect<T, I, O> {
  const _OptimisticAffect(this.project, this.confirms, this.reconcile);

  final T Function(T current, I input) project;
  final bool Function(T authoritative, I input)? confirms;
  final T Function(T current, O result)? reconcile;

  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) {
    final layer = context.source.project(input, project, confirms: confirms);
    return _OptimisticTransaction<T, I, O>(context.source, layer, reconcile);
  }
}

final class _OptimisticTransaction<T, I, O> extends AffectTransaction<T, I, O> {
  const _OptimisticTransaction(this.source, this.layer, this.reconcile);

  final AffectSource<T> source;
  final OptimisticLayer<T> layer;
  final T Function(T current, O result)? reconcile;

  @override
  void onSuccess(O result) {
    final update = reconcile;
    if (update != null) {
      source.reconcile<O>(result, update);
      layer.settle();
    } else {
      layer.succeeded();
    }
  }

  @override
  void onFailure(Object error, StackTrace stackTrace) => layer.settle();

  @override
  void onCancelled(Object? reason) => layer.settle();

  @override
  void onDispose() {}
}
