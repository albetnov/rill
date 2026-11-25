import 'dart:async';

import 'cancellation_scope.dart';
import 'run_outcome.dart';

/// Runs one operation through admission, execution, and settlement boundaries.
///
/// This is an internal seam for later source/action phases, not a public
/// middleware API. [admit] returns false to produce a skipped outcome.
Future<RunOutcome<T>> runOperation<T>({
  required CancellationScope cancellation,
  required FutureOr<bool> Function() admit,
  required FutureOr<T> Function() execute,
  required FutureOr<void> Function(RunOutcome<T>) settle,
}) async {
  late final RunOutcome<T> outcome;
  try {
    if (cancellation.isCancelled) {
      outcome = RunCancelled<T>(cancellation.reason);
    } else if (!await admit()) {
      outcome = RunSkipped<T>();
    } else if (cancellation.isCancelled) {
      outcome = RunCancelled<T>(cancellation.reason);
    } else {
      final value = await execute();
      outcome = cancellation.isCancelled
          ? RunCancelled<T>(cancellation.reason)
          : RunSuccess<T>(value);
    }
  } catch (error, stackTrace) {
    outcome = cancellation.isCancelled
        ? RunCancelled<T>(cancellation.reason)
        : RunFailure<T>(error, stackTrace);
  }
  await settle(outcome);
  return outcome;
}
