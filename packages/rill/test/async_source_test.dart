import 'dart:async';

import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test('state getters are passive and report a pending Future run', () async {
    final gate = Completer<int>();
    var calls = 0;
    final value = source(() {
      calls++;
      return gate.future;
    });

    expect(value.data, isNull);
    expect(value.error, isNull);
    expect(value.hasData, isFalse);
    expect(value.hasError, isFalse);
    expect(value.isIdle, isTrue);
    expect(value.isLoading, isFalse);
    expect(value.isPending, isFalse);
    expect(value.pendingCount, 0);
    expect(value.isRefreshing, isFalse);
    expect(value.isOptimistic, isFalse);
    expect(calls, 0);

    final resultFuture = value.refresh();
    expect(value.isLoading, isTrue);
    expect(value.isPending, isTrue);
    expect(value.pendingCount, 1);
    expect(calls, 1);
    gate.complete(7);
    expect(await resultFuture, isA<RunSuccess<int>>());
    expect(value.data, 7);
    expect(value.hasData, isTrue);
    expect(value.isSuccess, isTrue);
    expect(value.isPending, isFalse);
    expect(value.pendingCount, 0);
    value.dispose();
  });

  test('future source is lazy and one active run is shared', () async {
    var calls = 0;
    final gate = Completer<int>();
    final value = source(() {
      calls++;
      return gate.future;
    });
    expect(calls, 0);
    expect(value.peek().isIdle, isTrue);
    final stopA = effect(() => value());
    final stopB = effect(() => value());
    await Future<void>.delayed(Duration.zero);
    expect(calls, 1);
    gate.complete(4);
    await Future<void>.delayed(Duration.zero);
    expect(value.peek().data, 4);
    stopA();
    stopB();
    value.dispose();
  });

  test('refresh retains data on error and captures the failure', () async {
    var calls = 0;
    final value = source<int>(() {
      if (calls++ == 0) return 3;
      throw StateError('refresh failed');
    });
    expect(await value.future, 3);
    final result = await value.refresh();
    expect(result, isA<RunFailure<int>>());
    expect(value.peek().data, 3);
    expect(value.peek().isError, isTrue);
    value.dispose();
  });

  test('stream errors are non-terminal and values recover state', () async {
    final controller = StreamController<int>();
    var subscriptions = 0;
    final value = source.stream<int>(() {
      subscriptions++;
      return controller.stream;
    });
    final stop = effect(() => value());
    await Future<void>.delayed(Duration.zero);
    expect(subscriptions, 1);
    expect(value.pendingCount, 1);
    expect(value.isLoading, isTrue);
    expect(value.isPending, isTrue);
    controller.addError(StateError('temporary'));
    await Future<void>.delayed(Duration.zero);
    expect(value.peek().isError, isTrue);
    controller.add(8);
    await Future<void>.delayed(Duration.zero);
    expect(value.peek().data, 8);
    expect(value.peek().isError, isFalse);
    expect(value.pendingCount, 0);
    stop();
    await Future<void>.delayed(Duration.zero);
    expect(controller.hasListener, isFalse);
    await controller.close();
  });

  test(
    'stream one-shot future completes on empty stream without hanging',
    () async {
      final value = source.stream<int>(() => const Stream<int>.empty());
      await expectLater(value.future, throwsA(isA<StateError>()));
      value.dispose();
    },
  );

  test('unobserved invalidation performs no IO', () async {
    var calls = 0;
    final value = source(() async => calls++);
    value.invalidate();
    await Future<void>.delayed(Duration.zero);
    expect(calls, 0);
    value.dispose();
  });

  test(
    'dependency changes replace the run and suppress stale completion',
    () async {
      final key = signal(1);
      final runs = <Completer<int>>[];
      final value = source(() {
        key();
        final run = Completer<int>();
        runs.add(run);
        return run.future;
      });
      final stop = effect(() => value());
      await Future<void>.delayed(Duration.zero);
      expect(runs, hasLength(1));
      key.set(2);
      await Future<void>.delayed(Duration.zero);
      expect(runs, hasLength(2));
      runs[1].complete(2);
      await Future<void>.delayed(Duration.zero);
      runs[0].completeError(StateError('stale failure'));
      await Future<void>.delayed(Duration.zero);
      expect(value.peek().data, 2);
      stop();
      value.dispose();
    },
  );

  test(
    'dependency branches are conditional and batched changes coalesce',
    () async {
      final branch = signal(true);
      final left = signal(0);
      final right = signal(0);
      var runs = 0;
      final value = source(() {
        runs++;
        return branch() ? left() : right();
      });
      final stop = effect(() => value());
      await Future<void>.delayed(Duration.zero);
      expect(runs, 1);
      startBatch();
      try {
        branch.set(false);
        right.set(1);
      } finally {
        endBatch();
      }
      await Future<void>.delayed(Duration.zero);
      expect(runs, 2);
      left.set(2);
      await Future<void>.delayed(Duration.zero);
      expect(runs, 2);
      stop();
      value.dispose();
    },
  );

  test('invalidation resubscribes once and disposal cancels once', () async {
    var subscriptions = 0;
    var cancellations = 0;
    final value = source.stream<int>(
      () => Stream<int>.multi((controller) {
        subscriptions++;
        controller.onCancel = () => cancellations++;
      }),
    );
    final stop = effect(() => value());
    await Future<void>.delayed(Duration.zero);
    expect(subscriptions, 1);
    value.invalidate();
    await Future<void>.delayed(Duration.zero);
    expect(subscriptions, 2);
    expect(cancellations, 1);
    stop();
    await Future<void>.delayed(Duration.zero);
    expect(cancellations, 2);
  });

  test('stream runtime shares one subscription across observers', () async {
    final controller = StreamController<int>();
    var subscriptions = 0;
    final value = source.stream<int>(() {
      subscriptions++;
      return controller.stream;
    });
    final stopA = effect(() => value());
    final stopB = effect(() => value());
    await Future<void>.delayed(Duration.zero);
    expect(subscriptions, 1);
    stopA();
    stopB();
    await Future<void>.delayed(Duration.zero);
    await controller.close();
  });

  test('one-shot future releases its lease after settlement', () async {
    var calls = 0;
    final value = source(() => ++calls);
    expect(await value.future, 1);
    await Future<void>.delayed(Duration.zero);
    expect(value.peek().isIdle, isTrue);
    expect(await value.future, 2);
    value.dispose();
  });

  test('Future source uses explicit retry middleware', () async {
    var calls = 0;
    final value = source<int>(
      () async {
        if (calls++ == 0) throw StateError('temporary');
        return 12;
      },
      modifiers: <Modifier<NoInput, int>>[
        withRetry<NoInput, int>(maxAttempts: 2),
      ],
    );
    expect(await value.future, 12);
    expect(calls, 2);
    value.dispose();
  });

  test(
    'Stream source retries an error and stream timeout fails idle sources',
    () async {
      var subscriptions = 0;
      final retried = source.stream<int>(
        () {
          subscriptions++;
          return subscriptions == 1
              ? Stream<int>.error(StateError('retry'))
              : Stream<int>.value(6);
        },
        modifiers: <Modifier<NoInput, int>>[
          withRetry<NoInput, int>(maxAttempts: 2),
        ],
      );
      expect(await retried.future, 6);
      expect(subscriptions, 2);
      retried.dispose();

      final idleController = StreamController<int>();
      final idle = source.stream<int>(
        () => idleController.stream,
        modifiers: <Modifier<NoInput, int>>[
          withStreamTimeout<NoInput, int>(Duration.zero),
        ],
      );
      await expectLater(idle.future, throwsA(isA<TimeoutException>()));
      idle.dispose();
      await idleController.close();
    },
  );

  test(
    'Stream retry delay is cancelled when its source is unobserved',
    () async {
      final controller = StreamController<int>();
      var subscriptions = 0;
      final retried = source.stream<int>(
        () {
          subscriptions++;
          return controller.stream;
        },
        modifiers: <Modifier<NoInput, int>>[
          withRetry<NoInput, int>(
            maxAttempts: 2,
            delay: const Duration(days: 1),
          ),
        ],
      );
      final stop = effect(() => retried());
      await Future<void>.delayed(Duration.zero);
      expect(subscriptions, 1);
      controller.addError(StateError('retry after delay'));
      await Future<void>.delayed(Duration.zero);
      stop();
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(subscriptions, 1);
      expect(controller.hasListener, isFalse);
      retried.dispose();
      await controller.close();
    },
  );

  test(
    'source keepAlive retains its runtime until explicit disposal',
    () async {
      var calls = 0;
      final value = source<int>(() {
        calls++;
        return 21;
      }, modifiers: <Modifier<NoInput, int>>[keepAlive<NoInput, int>()]);
      expect(calls, 0);
      final stop = effect(() => value());
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(calls, 1);
      expect(value.peek().data, 21);
      stop();
      await Future<void>.delayed(Duration.zero);
      expect(value.peek().data, 21);
      value.dispose();
      expect(value.peek().hasData, isFalse);
    },
  );

  test(
    'prepared source debounce executes only the newest dependency input',
    () async {
      final key = signal('a');
      final executed = <String>[];
      final value = source.prepared<String, String>(
        () {
          final input = key();
          return PreparedSource<String, String>(
            key: input,
            execute: () {
              executed.add(input);
              return input;
            },
          );
        },
        modifiers: <Modifier<NoInput, String>>[
          withDebounce<NoInput, String>(const Duration(milliseconds: 10)),
        ],
      );
      final stop = effect(() => value());
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(executed, ['a']);
      key.set('b');
      key.set('c');
      await Future<void>.delayed(const Duration(milliseconds: 25));
      expect(executed, ['a', 'c']);
      expect(value.peek().data, 'c');
      stop();
      value.dispose();
    },
  );

  test(
    'prepared Stream captures reactive input before creating the stream',
    () async {
      final key = signal('room');
      var preparations = 0;
      final messages = source.streamPrepared<String, String>(() {
        preparations++;
        final room = key();
        return PreparedStreamSource<String, String>(
          key: room,
          execute: () => Stream<String>.value(room),
        );
      });
      expect(await messages.future, 'room');
      expect(preparations, 1);
      messages.dispose();
    },
  );
}
