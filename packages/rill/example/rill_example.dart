import 'package:rill/rill.dart';

void main() {
  // Alien Signals primitives are re-exported by package:rill.
  final count = signal(1);
  final doubled = computed((_) => count() * 2);
  final stopCountEffect = effect(
    () => print('count=${count()}, doubled=${doubled()}'),
  );

  startBatch();
  try {
    count.set(2);
    count.set(3);
  } finally {
    endBatch();
  }
  stopCountEffect();

  // hasData distinguishes an absent value from a successful null payload.
  final idle = const AsyncState<String?>();
  final loading = idle.copyWith(activity: AsyncActivity.loading);
  final loadedNull = loading.copyWith(
    data: null,
    hasData: true,
    activity: AsyncActivity.idle,
  );
  final refreshing = loadedNull.copyWith(activity: AsyncActivity.refreshing);
  final failedRefresh = refreshing.copyWith(
    error: StateError('temporary refresh failure'),
    stackTrace: StackTrace.current,
    activity: AsyncActivity.idle,
  );
  final recovered = failedRefresh.copyWith(
    data: 'fresh value',
    hasData: true,
    clearError: true,
  );

  print('loading=${loading.isLoading}');
  print('loaded null: hasData=${loadedNull.hasData}, data=${loadedNull.data}');
  print('refreshing=${refreshing.isRefreshing}');
  print(
    'refresh error=${failedRefresh.error}, retained=${failedRefresh.hasData}',
  );
  print('recovered=${recovered.data}, error=${recovered.error}');

  showOutcome<String?>(const RunSuccess<String?>(null));
  showOutcome<void>(const RunSuccess<void>(null));
  showOutcome<int>(
    RunFailure<int>(StateError('save failed'), StackTrace.current),
  );
  showOutcome<int>(const RunCancelled<int>('user left the page'));
  showOutcome<int>(const RunSkipped<int>('already running'));
}

void showOutcome<T>(RunOutcome<T> outcome) {
  switch (outcome) {
    case RunSuccess<T>(value: final value):
      print('success: $value');
    case RunFailure<T>(error: final error, stackTrace: final stackTrace):
      print('failure: $error (${stackTrace.toString().split('\n').first})');
    case RunCancelled<T>(reason: final reason):
      print('cancelled: $reason');
    case RunSkipped<T>(reason: final reason):
      print('skipped: $reason');
  }
}
