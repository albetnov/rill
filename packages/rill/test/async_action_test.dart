import 'dart:async';

import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test('state getters are passive and report pending invocations', () async {
    final gate = Completer<int>();
    var calls = 0;
    final save = action<void, int>((_) {
      calls++;
      return gate.future;
    });

    expect(save.data, isNull);
    expect(save.error, isNull);
    expect(save.hasData, isFalse);
    expect(save.hasError, isFalse);
    expect(save.isIdle, isTrue);
    expect(save.isLoading, isFalse);
    expect(save.isPending, isFalse);
    expect(save.pendingCount, 0);
    expect(calls, 0);

    final resultFuture = save.run(null);
    expect(save.isLoading, isTrue);
    expect(save.isPending, isTrue);
    expect(save.pendingCount, 1);
    gate.complete(9);
    expect(await resultFuture, isA<RunSuccess<int>>());
    expect(save.data, 9);
    expect(save.hasData, isTrue);
    expect(save.isSuccess, isTrue);
    expect(save.isPending, isFalse);
    expect(save.pendingCount, 0);
    save.dispose();
  });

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

  test('first listed modifier is outermost and binds per runtime', () async {
    final events = <String>[];
    final save = action<int, int>(
      (input) async {
        events.add('execute');
        return input;
      },
      modifiers: <Modifier<int, int>>[
        _RecordingModifier('outer', events),
        _RecordingModifier('inner', events),
      ],
    );
    expect((await save.run(3) as RunSuccess<int>).value, 3);
    expect(events, [
      'outer:before',
      'inner:before',
      'execute',
      'inner:after',
      'outer:after',
    ]);
    save.dispose();
  });

  test('retry is opt-in and retries a failed attempt', () async {
    var attempts = 0;
    final save = action<void, int>((_) {
      if (attempts++ == 0) throw StateError('retry me');
      return 5;
    }, modifiers: <Modifier<void, int>>[withRetry<void, int>(maxAttempts: 2)]);
    expect((await save.run(null) as RunSuccess<int>).value, 5);
    expect(attempts, 2);
    save.dispose();
  });

  test(
    'timeout is applied by middleware and captured as a run failure',
    () async {
      final gate = Completer<int>();
      final save = action<void, int>(
        (_) => gate.future,
        modifiers: <Modifier<void, int>>[withTimeout<void, int>(Duration.zero)],
      );
      expect(await save.run(null), isA<RunFailure<int>>());
      gate.complete(1);
      save.dispose();
    },
  );

  test('droppable and parallel concurrency modes control scheduling', () async {
    final gate = Completer<int>();
    var calls = 0;
    final droppable = action<int, int>(
      (input) {
        calls++;
        return input == 1 ? gate.future : Future<int>.value(input);
      },
      modifiers: <Modifier<int, int>>[
        withConcurrency<int, int>(ConcurrencyMode.droppable),
      ],
    );
    final first = droppable.run(1);
    final dropped = await droppable.run(2);
    expect(dropped, isA<RunSkipped<int>>());
    expect(calls, 1);
    gate.complete(1);
    await first;
    droppable.dispose();

    final firstGate = Completer<int>();
    final secondGate = Completer<int>();
    final parallel = action<int, int>(
      (input) => input == 1 ? firstGate.future : secondGate.future,
      modifiers: <Modifier<int, int>>[
        withConcurrency<int, int>(ConcurrencyMode.parallel),
      ],
    );
    final stopParallel = effect(() => parallel());
    final old = parallel.run(1);
    final latest = parallel.run(2);
    secondGate.complete(2);
    await latest;
    firstGate.complete(1);
    await old;
    expect(parallel.peek().data, 2);
    stopParallel();
    parallel.dispose();
  });

  test(
    'keepAliveFor retains after observer detaches and releases on timeout',
    () async {
      final value = action<void, int>(
        (_) => 1,
        modifiers: <Modifier<void, int>>[
          keepAliveFor<void, int>(const Duration(milliseconds: 10)),
        ],
      );
      final stop = effect(() => value());
      expect((await value.run(null) as RunSuccess<int>).value, 1);
      stop();
      await Future<void>.delayed(const Duration(milliseconds: 2));
      expect(value.peek().hasData, isTrue);
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(value.peek().hasData, isFalse);
      value.dispose();
    },
  );

  test('debounce cancels superseded pending invocations', () async {
    final calls = <int>[];
    final save = action<int, int>(
      (input) {
        calls.add(input);
        return input;
      },
      modifiers: <Modifier<int, int>>[
        withDebounce<int, int>(const Duration(milliseconds: 10)),
      ],
    );
    final first = save.run(1);
    final second = save.run(2);
    expect(await first, isA<RunCancelled<int>>());
    expect((await second as RunSuccess<int>).value, 2);
    expect(calls, [2]);
    save.dispose();
  });

  test('restartable mode supersedes older active state publication', () async {
    final firstGate = Completer<int>();
    final save = action<int, int>(
      (input) => input == 1 ? firstGate.future : Future<int>.value(input),
      modifiers: <Modifier<int, int>>[
        withConcurrency<int, int>(ConcurrencyMode.restartable),
      ],
    );
    final stop = effect(() => save());
    final old = save.run(1);
    final latest = save.run(2);
    expect((await latest as RunSuccess<int>).value, 2);
    firstGate.complete(1);
    expect(await old, isA<RunCancelled<int>>());
    expect(save.peek().data, 2);
    stop();
    save.dispose();
  });

  test(
    'uncertain timeout is never retried at either middleware placement',
    () async {
      var perAttemptCalls = 0;
      final perAttempt = action<void, int>(
        (_) async {
          if (perAttemptCalls++ == 0) {
            await Future<void>.delayed(const Duration(milliseconds: 20));
          }
          return 4;
        },
        modifiers: <Modifier<void, int>>[
          withRetry<void, int>(maxAttempts: 2),
          withTimeout<void, int>(const Duration(milliseconds: 5)),
        ],
      );
      expect(await perAttempt.run(null), isA<RunFailure<int>>());
      expect(perAttemptCalls, 1);
      perAttempt.dispose();

      var overallCalls = 0;
      final overall = action<void, int>(
        (_) async {
          overallCalls++;
          await Future<void>.delayed(const Duration(milliseconds: 20));
          return 5;
        },
        modifiers: <Modifier<void, int>>[
          withTimeout<void, int>(const Duration(milliseconds: 5)),
          withRetry<void, int>(maxAttempts: 2),
        ],
      );
      expect(await overall.run(null), isA<RunFailure<int>>());
      expect(overallCalls, 1);
      overall.dispose();
    },
  );

  test(
    'bindings are independent and hook failures do not replace outcomes',
    () async {
      var binds = 0;
      final modifier = _IndependentModifier(() => binds++);
      final first = action<int, int>((value) => value, modifiers: [modifier]);
      final second = action<int, int>((value) => value, modifiers: [modifier]);
      expect((await first.run(1) as RunSuccess<int>).value, 1);
      expect((await first.run(2) as RunSuccess<int>).value, 2);
      expect((await second.run(3) as RunSuccess<int>).value, 3);
      expect(binds, 2);
      first.dispose();
      second.dispose();
    },
  );
}

final class _RecordingModifier implements Modifier<int, int> {
  _RecordingModifier(this.name, this.events);

  final String name;
  final List<String> events;

  @override
  ModifierBinding<int, int> bind(ModifierContext<int, int> context) =>
      _RecordingBinding(name, events);
}

final class _RecordingBinding extends ModifierBinding<int, int> {
  _RecordingBinding(this.name, this.events);

  final String name;
  final List<String> events;

  @override
  Future<int> aroundFuture(
    ExecutionContext<int> context,
    FutureNext<int, int> next,
  ) async {
    events.add('$name:before');
    final result = await next(context);
    events.add('$name:after');
    return result;
  }
}

final class _IndependentModifier implements Modifier<int, int> {
  _IndependentModifier(this.onBind);
  final void Function() onBind;

  @override
  ModifierBinding<int, int> bind(ModifierContext<int, int> context) {
    onBind();
    return _IndependentBinding();
  }
}

final class _IndependentBinding extends ModifierBinding<int, int> {
  int starts = 0;

  @override
  void onStart(RunContext<int> run) {
    starts++;
    if (starts == 1) throw StateError('isolated hook error');
  }

  @override
  void onSettled(RunOutcome<int> outcome) =>
      throw StateError('isolated settlement error');
}
