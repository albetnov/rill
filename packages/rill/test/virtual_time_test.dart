import 'dart:async';

import 'package:fake_async/fake_async.dart';
import 'package:rill/rill.dart';
import 'package:test/test.dart';

const deadline = Duration(milliseconds: 10);

void main() {
  group('Dart virtual time', () {
    test('retry backoff does not retry before its deadline', () {
      fakeAsync((clock) {
        var calls = 0;
        final value = source<int>(
          () {
            if (calls++ == 0) throw StateError('retry');
            return 7;
          },
          modifiers: <Modifier<NoInput, int>>[
            withRetry<NoInput, int>(maxAttempts: 2, delay: deadline),
          ],
        );
        int? result;
        value.future.then((value) => result = value);
        clock.flushMicrotasks();
        expect(calls, 1);
        clock.elapse(deadline - const Duration(microseconds: 1));
        expect(calls, 1);
        clock.elapse(const Duration(microseconds: 1));
        clock.flushMicrotasks();
        expect(calls, 2);
        expect(result, 7);
        value.dispose();
      });
    });

    test('Future timeout fires at its deadline and suppresses late state', () {
      fakeAsync((clock) {
        final gate = Completer<int>();
        final value = source<int>(
          () => gate.future,
          modifiers: <Modifier<NoInput, int>>[withTimeout(deadline)],
        );
        RunOutcome<int>? outcome;
        value.refresh().then((result) => outcome = result);
        clock.flushMicrotasks();
        clock.elapse(deadline - const Duration(microseconds: 1));
        expect(outcome, isNull);
        clock.elapse(const Duration(microseconds: 1));
        clock.flushMicrotasks();
        expect(outcome, isA<RunFailure<int>>());
        gate.complete(99);
        clock.flushMicrotasks();
        expect(value.peek().hasData, isFalse);
        value.dispose();
        clock.flushMicrotasks();
        expect(clock.pendingTimers, isEmpty);
      });
    });

    test('Stream timeout fires at its deadline and cancels subscription', () {
      fakeAsync((clock) {
        final controller = StreamController<int>();
        var cancelled = 0;
        controller.onCancel = () => cancelled++;
        final value = source.stream<int>(
          () => controller.stream,
          modifiers: <Modifier<NoInput, int>>[withStreamTimeout(deadline)],
        );
        final stop = effect(() => value());
        clock.flushMicrotasks();
        clock.elapse(deadline - const Duration(microseconds: 1));
        expect(value.peek().isError, isFalse);
        clock.elapse(const Duration(microseconds: 1));
        clock.flushMicrotasks();
        expect(value.peek().isError, isTrue);
        stop();
        clock.flushMicrotasks();
        expect(cancelled, 1);
        value.dispose();
        clock.flushMicrotasks();
        expect(clock.pendingTimers, isEmpty);
      });
    });

    test('prepared source debounce honors the quiet-period boundary', () {
      fakeAsync((clock) {
        final key = signal('a');
        final calls = <String>[];
        final value = source.prepared<String, String>(
          () {
            final current = key();
            return PreparedSource<String, String>(
              key: current,
              execute: () {
                calls.add(current);
                return current;
              },
            );
          },
          modifiers: <Modifier<NoInput, String>>[
            withDebounce<NoInput, String>(deadline),
          ],
        );
        final stop = effect(() => value());
        clock.flushMicrotasks();
        // Activation runs immediately; only dependency-driven reruns debounce.
        expect(calls, ['a']);
        calls.clear();
        key.set('b');
        clock.flushMicrotasks();
        expect(calls, isEmpty);
        clock.elapse(deadline - const Duration(microseconds: 1));
        expect(calls, isEmpty);
        clock.elapse(const Duration(microseconds: 1));
        clock.flushMicrotasks();
        expect(calls, ['b']);
        stop();
        clock.flushMicrotasks();
        value.dispose();
        expect(clock.pendingTimers, isEmpty);
      });
    });

    test(
      'action debounce runs only at the deadline and cancels superseded',
      () {
        fakeAsync((clock) {
          final calls = <int>[];
          final action = rillAction(calls);
          final stop = effect(() => action());
          clock.flushMicrotasks();
          final first = action.run(1);
          RunOutcome<int>? firstOutcome;
          first.then((result) => firstOutcome = result);
          clock.flushMicrotasks();
          action.run(2);
          clock.flushMicrotasks();
          expect(calls, isEmpty);
          clock.elapse(deadline - const Duration(microseconds: 1));
          clock.flushMicrotasks();
          expect(calls, isEmpty);
          clock.elapse(const Duration(microseconds: 1));
          clock.flushMicrotasks();
          expect(calls, [2]);
          expect(firstOutcome, isA<RunCancelled<int>>());
          expect(action.peek().data, 2);
          stop();
          clock.flushMicrotasks();
          action.dispose();
          clock.flushMicrotasks();
          expect(clock.pendingTimers, isEmpty);
        });
      },
    );

    test(
      'automatic disposal is microtask scheduled and cancellable by observe',
      () {
        fakeAsync((clock) {
          var calls = 0;
          final value = source<int>(() => calls++);
          final stop = effect(() => value());
          clock.flushMicrotasks();
          expect(calls, 1);
          stop();
          clock.flushMicrotasks();
          expect(calls, 1);
          final observeAgain = effect(() => value());
          clock.flushMicrotasks();
          expect(calls, 2);
          observeAgain();
          clock.flushMicrotasks();
          value.dispose();
          clock.flushMicrotasks();
          expect(clock.pendingTimers, isEmpty);
        });
      },
    );

    test('keepAliveFor expires exactly at the deadline', () {
      fakeAsync((clock) {
        final action = rillAction(<int>[], keepAlive: true);
        final stop = effect(() => action());
        clock.flushMicrotasks();
        RunOutcome<int>? result;
        action.run(1).then((value) => result = value);
        clock.flushMicrotasks();
        expect(result, isA<RunSuccess<int>>());
        stop();
        clock.flushMicrotasks();
        expect(action.peek().data, 1);
        clock.elapse(deadline - const Duration(microseconds: 1));
        expect(action.peek().data, 1);
        clock.elapse(const Duration(microseconds: 1));
        clock.flushMicrotasks();
        expect(action.peek().hasData, isFalse);
        expect(clock.pendingTimers, isEmpty);
        action.dispose();
      });
    });

    test('family TTL and capacity eviction do not use wall-clock waits', () {
      fakeAsync((clock) {
        final values = source.family<int, int>(
          (key) => key,
          idleTtl: deadline,
          maxEntries: 1,
        );
        final old = values(1);
        clock.elapse(deadline - const Duration(microseconds: 1));
        clock.elapse(const Duration(microseconds: 1));
        clock.flushMicrotasks();
        expect(values(1), isNot(same(old)));
        final oldest = values(1);
        values(2);
        expect(() => oldest.refresh(), throwsStateError);
        values.dispose();
        clock.flushMicrotasks();
        expect(clock.pendingTimers, isEmpty);
      });
    });

    test('cancelling pending retry delay clears its timer', () {
      fakeAsync((clock) {
        var calls = 0;
        final value = source<int>(
          () {
            calls++;
            throw StateError('fail');
          },
          modifiers: <Modifier<NoInput, int>>[
            withRetry<NoInput, int>(maxAttempts: 2, delay: deadline),
          ],
        );
        final stop = effect(() => value());
        clock.flushMicrotasks();
        expect(calls, 1);
        stop();
        clock.flushMicrotasks();
        clock.elapse(deadline);
        clock.flushMicrotasks();
        expect(calls, 1);
        value.dispose();
        expect(clock.pendingTimers, isEmpty);
      });
    });

    test('reactive microtasks flush without advancing virtual time', () {
      fakeAsync((clock) {
        final count = signal(1);
        var observed = 0;
        final stop = effect(() => observed = count());
        clock.flushMicrotasks();
        expect(observed, 1);
        count.set(2);
        expect(observed, 2);
        clock.flushMicrotasks();
        expect(observed, 2);
        expect(clock.elapsed, Duration.zero);
        stop();
      });
    });
  });
}

AsyncAction<int, int> rillAction(List<int> calls, {bool keepAlive = false}) =>
    action<int, int>(
      (input) {
        calls.add(input);
        return input;
      },
      modifiers: <Modifier<int, int>>[
        if (keepAlive)
          keepAliveFor<int, int>(deadline)
        else
          withDebounce<int, int>(deadline),
      ],
    );
