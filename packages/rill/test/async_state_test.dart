import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  group('AsyncState', () {
    test('distinguishes absent data from present nullable null', () {
      const absent = AsyncState<String?>();
      const presentNull = AsyncState<String?>(hasData: true);
      expect(absent.hasData, isFalse);
      expect(presentNull.hasData, isTrue);
      expect(presentNull.isSuccess, isTrue);
      expect(presentNull.data, isNull);
    });

    test('retains error, stack, and activity as orthogonal fields', () {
      final stack = StackTrace.current;
      final state = AsyncState<int>(
        data: 4,
        hasData: true,
        error: StateError('background refresh failed'),
        stackTrace: stack,
        activity: AsyncActivity.refreshing,
      );
      expect(state.data, 4);
      expect(state.isRefreshing, isTrue);
      expect(state.isError, isTrue);
      expect(state.hasError, isTrue);
      expect(state.stackTrace, same(stack));
    });

    test('loading and pending status includes first pending action work', () {
      const actionPending = AsyncState<int>(
        activity: AsyncActivity.pending,
        pendingCount: 1,
      );
      const sourceRefreshing = AsyncState<int>(
        data: 1,
        hasData: true,
        activity: AsyncActivity.refreshing,
        pendingCount: 1,
      );
      expect(actionPending.isLoading, isTrue);
      expect(actionPending.isPending, isTrue);
      expect(sourceRefreshing.isLoading, isFalse);
      expect(sourceRefreshing.isPending, isTrue);
    });

    test('copyWith can publish null and clear prior errors', () {
      final withError = AsyncState<String?>(
        data: 'old',
        hasData: true,
        error: StateError('refresh failed'),
        stackTrace: StackTrace.current,
      );
      final cleared = withError.copyWith(
        data: null,
        hasData: true,
        clearError: true,
      );
      expect(cleared.hasData, isTrue);
      expect(cleared.data, isNull);
      expect(cleared.error, isNull);
      expect(cleared.stackTrace, isNull);
    });
  });

  group('RunOutcome', () {
    test('represents nullable success and void success', () {
      const nullable = RunSuccess<String?>(null);
      const voidSuccess = RunSuccess<void>(null);
      expect(nullable.value, isNull);
      expect(voidSuccess, isA<RunSuccess<void>>());
    });

    test('captures failure error and stack trace', () {
      final error = StateError('failed');
      final stack = StackTrace.current;
      final outcome = RunFailure<int>(error, stack);
      expect(outcome.error, same(error));
      expect(outcome.stackTrace, same(stack));
    });
  });
}
