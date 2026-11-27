/// Describes the current activity of an asynchronous operation.
enum AsyncActivity { idle, loading, refreshing, pending }

const _notProvided = Object();

/// Immutable state shared by asynchronous sources and actions.
///
/// [hasData] distinguishes an absent value from a successful `null` payload.
final class AsyncState<T> {
  const AsyncState({
    this.data,
    this.hasData = false,
    this.error,
    this.stackTrace,
    this.activity = AsyncActivity.idle,
    this.isOptimistic = false,
    this.pendingCount = 0,
  }) : assert(error == null || stackTrace != null);

  /// The last published value, which may be null when [hasData] is true.
  final T? data;

  /// Whether [data] represents a published value.
  final bool hasData;

  /// The last captured error.
  final Object? error;

  /// Whether an error has been captured.
  bool get hasError => error != null;

  /// The stack trace associated with [error].
  final StackTrace? stackTrace;

  /// The current operation activity.
  final AsyncActivity activity;

  /// Whether the visible value includes an optimistic projection.
  final bool isOptimistic;

  /// Number of queued or executing logical runs.
  final int pendingCount;

  /// Whether this state has no data, error, or active work.
  bool get isIdle => !hasData && !hasError && !isPending;

  /// Whether this operation is executing before it has data.
  bool get isLoading =>
      !hasData &&
      (activity == AsyncActivity.loading || activity == AsyncActivity.pending);

  /// Whether this operation is refreshing while retaining data.
  bool get isRefreshing => activity == AsyncActivity.refreshing;

  /// Whether an action or source operation is pending.
  bool get isPending =>
      pendingCount > 0 ||
      activity == AsyncActivity.pending ||
      isLoading ||
      isRefreshing;

  /// Whether a value has been published, including a nullable value.
  bool get isSuccess => hasData && !hasError;

  /// Whether an error has been captured.
  bool get isError => hasError;

  /// Returns a copy with selected fields replaced.
  AsyncState<T> copyWith({
    Object? data = _notProvided,
    bool? hasData,
    Object? error,
    StackTrace? stackTrace,
    AsyncActivity? activity,
    bool? isOptimistic,
    int? pendingCount,
    bool clearError = false,
  }) => AsyncState<T>(
    data: identical(data, _notProvided) ? this.data : data as T?,
    hasData: hasData ?? this.hasData,
    error: clearError ? null : error ?? this.error,
    stackTrace: clearError ? null : stackTrace ?? this.stackTrace,
    activity: activity ?? this.activity,
    isOptimistic: isOptimistic ?? this.isOptimistic,
    pendingCount: pendingCount ?? this.pendingCount,
  );
}
