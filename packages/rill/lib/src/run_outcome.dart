/// The terminal result of one logical asynchronous run.
sealed class RunOutcome<T> {
  const RunOutcome();
}

/// A run that completed successfully.
final class RunSuccess<T> extends RunOutcome<T> {
  const RunSuccess(this.value);

  /// The successful value, including null for nullable T.
  final T value;
}

/// A run that failed with a captured error and stack trace.
final class RunFailure<T> extends RunOutcome<T> {
  const RunFailure(this.error, this.stackTrace);

  /// The thrown error.
  final Object error;

  /// The stack trace captured when [error] was thrown.
  final StackTrace stackTrace;
}

/// A run that was cancelled before it produced an authoritative outcome.
final class RunCancelled<T> extends RunOutcome<T> {
  const RunCancelled([this.reason]);

  /// Optional cancellation context.
  final Object? reason;
}

/// A run intentionally skipped by admission or concurrency policy.
final class RunSkipped<T> extends RunOutcome<T> {
  const RunSkipped([this.reason]);

  /// Optional skip context.
  final Object? reason;
}
