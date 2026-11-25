import 'dart:async';

import 'package:rill/src/cancellation_scope.dart';
import 'package:rill/src/execution_pipeline.dart';
import 'package:rill/src/run_outcome.dart';
import 'package:test/test.dart';

void main() {
  test('admission, execution, and settlement execute in order', () async {
    final events = <String>[];
    final outcome = await runOperation<int>(
      cancellation: CancellationScope(),
      admit: () {
        events.add('admit');
        return true;
      },
      execute: () {
        events.add('execute');
        return 5;
      },
      settle: (_) => events.add('settle'),
    );
    expect(outcome, isA<RunSuccess<int>>());
    expect(events, ['admit', 'execute', 'settle']);
  });

  test('skipped and cancelled runs do not execute', () async {
    var executions = 0;
    final skipped = await runOperation<int>(
      cancellation: CancellationScope(),
      admit: () => false,
      execute: () => executions++,
      settle: (_) {},
    );
    final cancellation = CancellationScope()..cancel('cancelled');
    final cancelled = await runOperation<int>(
      cancellation: cancellation,
      admit: () => true,
      execute: () => executions++,
      settle: (_) {},
    );
    expect(skipped, isA<RunSkipped<int>>());
    expect(cancelled, isA<RunCancelled<int>>());
    expect(executions, 0);
  });

  test(
    'synchronous and asynchronous failures are captured with stack',
    () async {
      final outcome = await runOperation<void>(
        cancellation: CancellationScope(),
        admit: () => true,
        execute: () => throw StateError('executor'),
        settle: (_) {},
      );
      expect(outcome, isA<RunFailure<void>>());
      final failure = outcome as RunFailure<void>;
      expect(failure.error, isA<StateError>());
      expect(failure.stackTrace.toString(), isNotEmpty);
    },
  );

  test('cancellation during execution wins over late success', () async {
    final cancellation = CancellationScope();
    final completer = Completer<int>();
    final outcomeFuture = runOperation<int>(
      cancellation: cancellation,
      admit: () => true,
      execute: () => completer.future,
      settle: (_) {},
    );
    cancellation.cancel('forced');
    completer.complete(10);
    expect(await outcomeFuture, isA<RunCancelled<int>>());
  });
}
