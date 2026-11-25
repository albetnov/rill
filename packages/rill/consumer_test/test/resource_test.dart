import 'dart:async';

import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test(
    'resource record infers mixed typed action inputs and outputs',
    () async {
      final profile = source<int>(() => 10);
      final profileResource = resource(
        source: profile,
        actions: (bind) => (
          increment: bind(
            (int amount) => amount,
            affect: reconcile<int, int, int>(
              (current, amount) => current + amount,
            ),
          ),
          setName: bind(
            (String name) => name,
            affect: unchanged<int, String, String>(),
          ),
        ),
      );
      final stop = effect(() => profile());
      expect(await profile.future, 10);

      expect(profileResource.actions.increment, isA<AsyncAction<int, int>>());
      expect(
        profileResource.actions.setName,
        isA<AsyncAction<String, String>>(),
      );
      final added = await profileResource.actions.increment.run(5);
      expect(added, isA<RunSuccess<int>>());
      expect(profile.peek().data, 15);
      final renamed = await profileResource.actions.setName.run('Ada');
      expect(renamed, isA<RunSuccess<String>>());
      expect(profile.peek().data, 15);

      profileResource.actions.increment.dispose();
      profileResource.actions.setName.dispose();
      stop();
      profile.dispose();
    },
  );

  test('revalidate is lazy for an inactive source', () async {
    var reads = 0;
    final value = source<int>(() => ++reads);
    final group = resource(
      source: value,
      actions: (bind) => (
        save: bind((int input) => input, affect: revalidate<int, int, int>()),
      ),
    );

    expect(await group.actions.save.run(1), isA<RunSuccess<int>>());
    expect(reads, 0);
    expect(value.peek().isIdle, isTrue);
    group.actions.save.dispose();
    value.dispose();
  });

  test(
    'success revalidates without awaiting source refresh; retries affect once',
    () async {
      final firstRead = Completer<int>();
      final refreshRead = Completer<int>();
      var reads = 0;
      var writes = 0;
      final value = source<int>(() {
        reads++;
        return reads == 1 ? firstRead.future : refreshRead.future;
      });
      final stop = effect(() => value());
      final group = resource(
        source: value,
        actions: (bind) => (
          save: bind(
            (int input) async {
              if (writes++ == 0) throw StateError('retry once');
              return input;
            },
            affect: revalidate<int, int, int>(),
            modifiers: <Modifier<int, int>>[
              withRetry<int, int>(maxAttempts: 2),
            ],
          ),
        ),
      );
      final initial = value.future;
      firstRead.complete(10);
      expect(await initial, 10);

      final outcome = await group.actions.save.run(5);
      expect(outcome, isA<RunSuccess<int>>());
      expect(writes, 2);
      expect(reads, 2);
      expect(value.peek().isRefreshing, isTrue);

      refreshRead.complete(15);
      expect(await value.future, 15);
      group.actions.save.dispose();
      stop();
      value.dispose();
    },
  );

  test('refresh failure does not change action success', () async {
    var reads = 0;
    final value = source<int>(() {
      if (reads++ == 0) return 4;
      throw StateError('refresh failed');
    });
    final stop = effect(() => value());
    expect(await value.future, 4);
    final group = resource(
      source: value,
      actions: (bind) => (
        save: bind((int input) => input, affect: revalidate<int, int, int>()),
      ),
    );

    expect(await group.actions.save.run(8), isA<RunSuccess<int>>());
    await Future<void>.delayed(Duration.zero);
    expect(reads, 2);
    expect(value.peek().isError, isTrue);
    group.actions.save.dispose();
    stop();
    value.dispose();
  });

  test('failed action does not run the success affect', () async {
    var reads = 0;
    final value = source<int>(() => ++reads);
    final stop = effect(() => value());
    expect(await value.future, 1);
    final group = resource(
      source: value,
      actions: (bind) => (
        fail: bind<int, int>(
          (_) => throw StateError('write failed'),
          affect: revalidate(),
        ),
      ),
    );

    expect(await group.actions.fail.run(1), isA<RunFailure<int>>());
    expect(reads, 1);
    group.actions.fail.dispose();
    stop();
    value.dispose();
  });

  test('reconcile uses the current source value', () async {
    final actionGate = Completer<int>();
    var reads = 0;
    final value = source<int>(
      () => switch (++reads) {
        1 => 10,
        2 => 20,
        _ => 30,
      },
    );
    final stop = effect(() => value());
    expect(await value.future, 10);
    final group = resource(
      source: value,
      actions: (bind) => (
        add: bind(
          (int input) => actionGate.future,
          affect: reconcile<int, int, int>(
            (current, result) => current + result,
          ),
        ),
      ),
    );

    final running = group.actions.add.run(5);
    expect(await value.refresh(), isA<RunSuccess<int>>());
    expect(value.peek().data, 20);
    actionGate.complete(5);
    expect(await running, isA<RunSuccess<int>>());
    expect(value.peek().data, 25);
    group.actions.add.dispose();
    stop();
    value.dispose();
  });

  test('reconcile suppresses a pre-mutation Future completion', () async {
    final staleRead = Completer<int>();
    var reads = 0;
    final value = source<int>(() {
      if (reads++ == 0) return 10;
      return staleRead.future;
    });
    final stop = effect(() => value());
    expect(await value.future, 10);
    final group = resource(
      source: value,
      actions: (bind) => (
        add: bind(
          (int input) => input,
          affect: reconcile<int, int, int>(
            (current, result) => current + result,
          ),
        ),
      ),
    );
    final refresh = value.refresh();
    expect(reads, 2);
    expect(await group.actions.add.run(5), isA<RunSuccess<int>>());
    expect(value.peek().data, 15);
    staleRead.complete(99);
    expect(await refresh, isA<RunSuccess<int>>());
    expect(value.peek().data, 15);

    group.actions.add.dispose();
    stop();
    value.dispose();
  });

  test(
    'reconcile without a base revalidates and keeps action success',
    () async {
      var reads = 0;
      var transformed = false;
      final value = source<int>(() {
        if (reads++ == 0) throw StateError('no initial base');
        return 9;
      });
      final stop = effect(() => value());
      await expectLater(value.future, throwsA(isA<StateError>()));
      final group = resource(
        source: value,
        actions: (bind) => (
          save: bind(
            (int input) => input,
            affect: reconcile<int, int, int>((current, result) {
              transformed = true;
              return current + result;
            }),
          ),
        ),
      );

      expect(await group.actions.save.run(3), isA<RunSuccess<int>>());
      expect(transformed, isFalse);
      expect(await value.future, 9);
      expect(reads, 2);
      group.actions.save.dispose();
      stop();
      value.dispose();
    },
  );

  test('unchanged affect keeps a stream subscription alive', () async {
    final controller = StreamController<int>();
    var subscriptions = 0;
    final value = source.stream<int>(() {
      subscriptions++;
      return controller.stream;
    });
    final stop = effect(() => value());
    await Future<void>.delayed(Duration.zero);
    final group = resource(
      source: value,
      actions: (bind) => (
        update: bind((int input) => input, affect: unchanged<int, int, int>()),
      ),
    );

    expect(await group.actions.update.run(1), isA<RunSuccess<int>>());
    expect(subscriptions, 1);
    group.actions.update.dispose();
    stop();
    await Future<void>.delayed(Duration.zero);
    expect(controller.hasListener, isFalse);
    await controller.close();
  });

  test('affect lease keeps source alive through detached action', () async {
    final gate = Completer<void>();
    final entered = Completer<void>();
    final value = source<int>(() => 7);
    final stop = effect(() => value());
    expect(await value.future, 7);
    final group = resource(
      source: value,
      actions: (bind) => (
        wait: bind<int, void>((_) async {
          entered.complete();
          await gate.future;
        }, affect: unchanged<int, int, void>()),
      ),
    );

    final running = group.actions.wait.run(0);
    await entered.future;
    stop();
    await Future<void>.delayed(Duration.zero);
    expect(value.peek().data, 7);
    gate.complete();
    expect(await running, isA<RunSuccess<void>>());
    await Future<void>.delayed(Duration.zero);
    expect(value.peek().isIdle, isTrue);
    group.actions.wait.dispose();
    value.dispose();
  });

  test('custom affects use the public transaction contract', () async {
    final value = source<int>(() => 1);
    final stop = effect(() => value());
    expect(await value.future, 1);
    final events = <String>[];
    final group = resource(
      source: value,
      actions: (bind) => (
        save: bind(
          (String input) => input.length,
          affect: _LoggingAffect<int, String, int>(events),
        ),
      ),
    );

    expect(await group.actions.save.run('Rill'), isA<RunSuccess<int>>());
    expect(events, ['begin:Rill', 'success:4', 'dispose']);
    group.actions.save.dispose();
    stop();
    value.dispose();
  });

  test(
    'affect hook errors are reported and trigger corrective revalidation',
    () async {
      var reads = 0;
      final value = source<int>(() => ++reads);
      final stop = effect(() => value());
      expect(await value.future, 1);
      final group = resource(
        source: value,
        actions: (bind) => (
          save: bind(
            (int input) => input,
            affect: _ThrowingAffect<int, int, int>(),
          ),
        ),
      );
      final outcome = Completer<RunOutcome<int>>();
      final reported = Completer<Object>();
      runZonedGuarded(() => group.actions.save.run(3).then(outcome.complete), (
        error,
        _,
      ) {
        if (!reported.isCompleted) reported.complete(error);
      });

      expect(await outcome.future, isA<RunSuccess<int>>());
      expect(await reported.future, isA<StateError>());
      expect(reads, 2);
      group.actions.save.dispose();
      stop();
      value.dispose();
    },
  );

  test('source capability serializes shared affect coordination', () async {
    final value = source<int>(() => 1);
    final events = <String>[];
    final gate = Completer<void>();
    final first = value.affectSource.coordinate<void>(() async {
      events.add('first:start');
      await gate.future;
      events.add('first:end');
    });
    final second = value.affectSource.coordinate<void>(
      () => events.add('second'),
    );

    await Future<void>.delayed(Duration.zero);
    expect(events, ['first:start']);
    gate.complete();
    await Future.wait<void>([first, second]);
    expect(events, ['first:start', 'first:end', 'second']);
    value.dispose();
  });

  test('resources sharing one source receive the same coordinator', () async {
    final value = source<int>(() => 1);
    final capabilities = <AffectSource<int>>[];
    final first = resource(
      source: value,
      actions: (bind) => (
        update: bind(
          (int input) => input,
          affect: _CaptureSourceAffect<int, int, int>(capabilities),
        ),
      ),
    );
    final second = resource(
      source: value,
      actions: (bind) => (
        update: bind(
          (String input) => input.length,
          affect: _CaptureSourceAffect<int, String, int>(capabilities),
        ),
      ),
    );

    await first.actions.update.run(1);
    await second.actions.update.run('a');
    expect(capabilities, hasLength(2));
    expect(identical(capabilities[0], capabilities[1]), isTrue);
    first.actions.update.dispose();
    second.actions.update.dispose();
    value.dispose();
  });
}

final class _LoggingAffect<T, I, O> implements Affect<T, I, O> {
  _LoggingAffect(this.events);

  final List<String> events;

  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) {
    events.add('begin:$input');
    return _LoggingTransaction<T, I, O>(events);
  }
}

final class _LoggingTransaction<T, I, O> extends AffectTransaction<T, I, O> {
  _LoggingTransaction(this.events);

  final List<String> events;

  @override
  void onSuccess(O result) => events.add('success:$result');

  @override
  void onDispose() => events.add('dispose');
}

final class _ThrowingAffect<T, I, O> implements Affect<T, I, O> {
  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) =>
      _ThrowingTransaction<T, I, O>();
}

final class _ThrowingTransaction<T, I, O> extends AffectTransaction<T, I, O> {
  @override
  void onSuccess(O result) => throw StateError('affect settle failed');
}

final class _CaptureSourceAffect<T, I, O> implements Affect<T, I, O> {
  _CaptureSourceAffect(this.capabilities);

  final List<AffectSource<T>> capabilities;

  @override
  AffectTransaction<T, I, O> begin(AffectContext<T, I, O> context, I input) {
    capabilities.add(context.source);
    return _EmptyTransaction<T, I, O>();
  }
}

final class _EmptyTransaction<T, I, O> extends AffectTransaction<T, I, O> {}
