import 'dart:async';

import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test('declaration and state observation do not execute the operation', () {
    var calls = 0;
    final save = action<int, int>((input) => calls += input);
    expect(save.peek().isIdle, isTrue);
    final stop = effect(() => save());
    expect(calls, 0);
    stop();
    save.dispose();
  });

  test(
    'runs without observers, in FIFO order, with separate outcomes',
    () async {
      final order = <int>[];
      final save = action<int, int>((input) async {
        order.add(input);
        await Future<void>.delayed(Duration.zero);
        return input * 2;
      });
      final first = save.run(1);
      final second = save.run(2);
      expect(save.peek().pendingCount, 2);
      expect(await first, isA<RunSuccess<int>>());
      expect(await second, isA<RunSuccess<int>>());
      expect(order, [1, 2]);
      expect(((await first) as RunSuccess<int>).value, 2);
      expect(((await second) as RunSuccess<int>).value, 4);
      expect(save.peek().pendingCount, 0);
      save.dispose();
    },
  );

  test(
    'captures synchronous and asynchronous failures and their stacks',
    () async {
      final sync = action<void, int>((_) => throw StateError('sync'));
      final async = action<void, int>((_) async => throw StateError('async'));
      final syncResult = await sync.run(null);
      final asyncResult = await async.run(null);
      expect(syncResult, isA<RunFailure<int>>());
      expect((syncResult as RunFailure<int>).stackTrace, isNotNull);
      expect(asyncResult, isA<RunFailure<int>>());
      expect((asyncResult as RunFailure<int>).stackTrace, isNotNull);
      sync.dispose();
      async.dispose();
    },
  );

  test('nullable and void outputs are successful present values', () async {
    final nullable = action<void, int?>((_) => null);
    final voidAction = action<int, void>((_) {});
    final stopNullable = effect(() => nullable());
    final stopVoid = effect(() => voidAction());
    final nullableResult = await nullable.run(null);
    final voidResult = await voidAction.run(1);
    expect(nullableResult, isA<RunSuccess<int?>>());
    expect((nullableResult as RunSuccess<int?>).value, isNull);
    expect(voidResult, isA<RunSuccess<void>>());
    expect(nullable.peek().hasData, isTrue);
    expect(nullable.peek().data, isNull);
    expect(voidAction.peek().hasData, isTrue);
    stopNullable();
    stopVoid();
    nullable.dispose();
    voidAction.dispose();
  });

  test(
    'queued cancellation does not cancel the executing invocation',
    () async {
      final firstGate = Completer<int>();
      var calls = 0;
      final save = action<int, int>((input) {
        calls++;
        return input == 1 ? firstGate.future : input;
      });
      final first = save.run(1);
      final second = save.run(2);
      expect(save.cancelQueued('not admitted'), 1);
      expect(await second, isA<RunCancelled<int>>());
      expect(calls, 1);
      firstGate.complete(10);
      expect(((await first) as RunSuccess<int>).value, 10);
      save.dispose();
    },
  );

  test(
    'observer detachment does not interrupt an in-flight invocation',
    () async {
      final gate = Completer<int>();
      final save = action<int, int>((_) => gate.future);
      final stop = effect(() => save());
      final result = save.run(1);
      stop();
      gate.complete(7);
      expect(((await result) as RunSuccess<int>).value, 7);
      expect(save.peek().data, 7);
      save.dispose();
    },
  );

  test(
    'forced disposal cancels queued work and suppresses late publication',
    () async {
      final gate = Completer<int>();
      var calls = 0;
      final save = action<int, int>((input) {
        calls++;
        return input == 1 ? gate.future : input;
      });
      final first = save.run(1);
      final queued = save.run(2);
      save.dispose();
      expect(await queued, isA<RunCancelled<int>>());
      expect(calls, 1);
      gate.complete(9);
      expect(((await first) as RunSuccess<int>).value, 9);
      await Future<void>.delayed(Duration.zero);
      expect(save.peek().hasData, isFalse);
      save.dispose();
    },
  );

  test(
    'operation signal reads do not become action runtime dependencies',
    () async {
      final dependency = signal(0);
      var calls = 0;
      final save = action<int, int>((input) {
        calls++;
        return dependency() + input;
      });
      final stop = effect(() => save());
      expect(((await save.run(2)) as RunSuccess<int>).value, 2);
      dependency.set(3);
      await Future<void>.delayed(Duration.zero);
      expect(calls, 1);
      stop();
      save.dispose();
    },
  );

  test('reset clears terminal state and refuses while pending', () async {
    final gate = Completer<int>();
    final save = action<void, int>((_) => gate.future);
    final pending = save.run(null);
    expect(save.reset(), isFalse);
    gate.complete(1);
    await pending;
    expect(save.reset(), isTrue);
    expect(save.peek().isIdle, isTrue);
    save.dispose();
  });
}
