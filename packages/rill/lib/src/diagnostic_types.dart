/// The kind of handle represented by a diagnostic snapshot.
enum DiagnosticKind { source, action, family }

/// The lifecycle status of a source or action runtime.
enum RuntimeStatus { dormant, active, disposed }

/// An immutable point-in-time view of a Rill handle.
sealed class DiagnosticSnapshot {
  /// Creates a diagnostic snapshot.
  const DiagnosticSnapshot();

  /// The kind of Rill handle represented by this snapshot.
  DiagnosticKind get kind;
}

/// Common lifecycle details for source and action snapshots.
sealed class RuntimeDiagnostics extends DiagnosticSnapshot {
  /// Creates a runtime diagnostic snapshot.
  const RuntimeDiagnostics({
    required this.status,
    required this.isObserved,
    required this.retentionLeaseCount,
  });

  /// Whether the runtime is active, dormant, or terminally disposed.
  final RuntimeStatus status;

  /// Whether reactive observers are currently attached to the handle.
  final bool isObserved;

  /// The number of unreleased leases directly held on this runtime.
  final int retentionLeaseCount;
}

/// An immutable point-in-time view of a source handle.
final class SourceDiagnostics extends RuntimeDiagnostics {
  /// Creates a source diagnostic snapshot.
  const SourceDiagnostics({
    required super.status,
    required super.isObserved,
    required super.retentionLeaseCount,
    required this.streamSubscribed,
    required this.optimisticLayerCount,
  });

  @override
  DiagnosticKind get kind => DiagnosticKind.source;

  /// Whether a Stream source currently owns an active subscription.
  final bool streamSubscribed;

  /// The number of optimistic projections currently attached to the source.
  final int optimisticLayerCount;
}

/// An immutable point-in-time view of an action handle.
final class ActionDiagnostics extends RuntimeDiagnostics {
  /// Creates an action diagnostic snapshot.
  const ActionDiagnostics({
    required super.status,
    required super.isObserved,
    required super.retentionLeaseCount,
    required this.pendingExecutionCount,
    required this.executingCount,
  });

  @override
  DiagnosticKind get kind => DiagnosticKind.action;

  /// The number of admitted invocations not yet settled, including execution.
  final int pendingExecutionCount;

  /// The number of invocations currently executing.
  final int executingCount;
}

/// An immutable aggregate view of a source or resource family.
final class FamilyDiagnostics extends DiagnosticSnapshot {
  /// Creates a family diagnostic snapshot.
  const FamilyDiagnostics({
    required this.isDisposed,
    required this.residentEntryCount,
    required this.activeEntryCount,
    required this.retainedEntryCount,
  });

  @override
  DiagnosticKind get kind => DiagnosticKind.family;

  /// Whether the family has been terminally disposed.
  final bool isDisposed;

  /// The number of entries currently resident, including idle entries.
  final int residentEntryCount;

  /// The number of resident entries with an active child runtime.
  final int activeEntryCount;

  /// The number of resident entries kept alive by at least one lease.
  final int retainedEntryCount;
}
