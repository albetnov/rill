import 'dart:async';

import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  group('source families', () {
    test('lookup is lazy and equal keys share the resident handle', () async {
      var calls = 0;
      final values = source.family<int, int>((key) {
        calls++;
        return key * 10;
      }, idleTtl: const Duration(seconds: 1));

      final first = values(3);
      expect(values(3), same(first));
      expect(calls, 0);
      expect(first.peek().isIdle, isTrue);
      expect(await first.future, 30);
      expect(calls, 1);
      values.dispose();
    });

    test(
      'record equality canonicalizes and different keys isolate state',
      () async {
        final values = source.family<({int left, String right}), String>(
          (key) => '${key.left}:${key.right}',
          idleTtl: const Duration(seconds: 1),
        );
        final first = values((left: 2, right: 'a'));
        expect(values((left: 2, right: 'a')), same(first));
        final second = values((left: 2, right: 'b'));
        expect(second, isNot(same(first)));
        expect(await first.future, '2:a');
        expect(await second.future, '2:b');
        values.dispose();
      },
    );

    test('stream family owns independent subscriptions per key', () async {
      final streams = <int, StreamController<int>>{};
      final family = source.streamFamily<int, int>((key) {
        final controller = StreamController<int>();
        streams[key] = controller;
        return controller.stream;
      }, idleTtl: const Duration(seconds: 1));
      final one = family(1);
      final two = family(2);
      final stopOne = effect(() => one());
      final stopTwo = effect(() => two());
      await Future<void>.delayed(Duration.zero);
      streams[1]!.add(11);
      streams[2]!.add(22);
      await Future<void>.delayed(Duration.zero);
      expect(one.peek().data, 11);
      expect(two.peek().data, 22);
      stopOne();
      stopTwo();
      await Future<void>.delayed(Duration.zero);
      await streams[1]!.close();
      await streams[2]!.close();
      family.dispose();
    });

    test('evicted handles are terminal and reacquisition is canonical', () {
      final family = source.family<int, int>((key) => key);
      final old = family(1);
      expect(family.evict(1), isTrue);
      final current = family(1);
      expect(current, isNot(same(old)));
      expect(old.peek().isIdle, isTrue);
      expect(() => old(), throwsStateError);
      expect(() => old.invalidate(), throwsStateError);
      expect(family(1), same(current));
      family.dispose();
    });

    test('active observation prevents TTL eviction', () async {
      final family = source.family<int, int>(
        (key) => key,
        idleTtl: const Duration(milliseconds: 10),
      );
      final value = family(1);
      final stop = effect(() => value());
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(family(1), same(value));
      stop();
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(const Duration(milliseconds: 30));
      final reacquired = family(1);
      expect(reacquired, isNot(same(value)));
      family.dispose();
    });

    test('passive runtime lease prevents TTL eviction', () async {
      final family = source.family<int, int>(
        (key) => key,
        idleTtl: const Duration(milliseconds: 10),
      );
      final value = family(1);
      final lease = value.affectSource.retain();
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(family(1), same(value));
      lease.release();
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(family(1), isNot(same(value)));
      family.dispose();
    });

    test('keepAlive retention is local to its initialized key', () async {
      final family = source.family<int, int>(
        (key) => key,
        modifiers: <Modifier<NoInput, int>>[keepAlive<NoInput, int>()],
        idleTtl: const Duration(milliseconds: 10),
      );
      final retained = family(1);
      final transient = family(2);
      final stop = effect(() => retained());
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(family(1), same(retained));
      expect(family(2), isNot(same(transient)));
      stop();
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(family(1), same(retained));
      expect(family.evict(1), isTrue);
      family.dispose();
    });

    test('dormant registry entries stay within maxEntries', () {
      final family = source.family<int, int>(
        (key) => key,
        maxEntries: 2,
        idleTtl: const Duration(seconds: 1),
      );
      final oldest = family(1);
      family(2);
      family(3);
      expect(family.length, 2);
      expect(() => oldest(), throwsStateError);
      family.dispose();
    });
  });

  group('resource families', () {
    test('family resource actions are typed, isolated, and lazy', () async {
      var loads = 0;
      final family = resource.family<int, int, ({AsyncAction<int, int> add})>(
        (key) => resource(
          source: source(() {
            loads++;
            return key * 10;
          }),
          actions: (bind) => (
            add: bind<int, int>(
              (amount) => key + amount,
              affect: optimistic<int, int, int>(
                (current, amount) => current + amount,
              ),
            ),
          ),
        ),
        idleTtl: const Duration(seconds: 1),
      );
      final one = family(1);
      final sameOne = family(1);
      final two = family(2);
      expect(sameOne, same(one));
      expect(loads, 0);
      final stopOne = effect(() => one.source());
      final stopTwo = effect(() => two.source());
      await one.source.future;
      await two.source.future;
      expect(loads, 2);
      final result = await one.actions.add.run(1);
      expect(result, isA<RunSuccess<int>>());
      expect(one.source.peek().data, 11);
      expect(two.source.peek().data, 20);
      stopOne();
      stopTwo();
      family.dispose();
    });

    test('unsettled action keeps its family entry alive until idle', () async {
      final gate = Completer<int>();
      final family = resource.family<int, int, ({AsyncAction<int, int> save})>(
        (key) => resource(
          source: source(() => key),
          actions: (bind) => (
            save: bind<int, int>(
              (_) => gate.future,
              affect: unchanged<int, int, int>(),
            ),
          ),
        ),
        idleTtl: const Duration(milliseconds: 10),
      );
      final old = family(7);
      final pending = old.actions.save.run(1);
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(family(7), same(old));
      gate.complete(1);
      expect(await pending, isA<RunSuccess<int>>());
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(const Duration(milliseconds: 30));
      final reacquired = family(7);
      expect(reacquired, isNot(same(old)));
      expect(() => old.actions.save.run(2), throwsStateError);
      family.dispose();
    });

    test(
      'forced eviction isolates a late optimistic action completion',
      () async {
        final gate = Completer<int>();
        final family = resource
            .family<int, List<int>, ({AsyncAction<int, int> add})>(
              (key) => resource(
                source: source(() => <int>[key]),
                actions: (bind) => (
                  add: bind<int, int>(
                    (_) => gate.future,
                    affect: optimistic<List<int>, int, int>(
                      (current, input) => <int>[...current, input],
                    ),
                  ),
                ),
              ),
            );
        final old = family(1);
        final stop = effect(() => old.source());
        await old.source.future;
        final pending = old.actions.add.run(5);
        await Future<void>.delayed(Duration.zero);
        expect(old.source.peek().data, <int>[1, 5]);
        family.evict(1);
        gate.complete(5);
        expect(await pending, isA<RunSuccess<int>>());
        expect(() => old.actions.add.run(8), throwsStateError);
        stop();

        final replacement = family(1);
        expect(replacement, isNot(same(old)));
        expect(replacement.source.peek().hasData, isFalse);
        final replacementStop = effect(() => replacement.source());
        await replacement.source.future;
        expect(replacement.source.peek().data, <int>[1]);
        replacementStop();
        family.dispose();
      },
    );

    test(
      'late timeout settlement cannot revalidate a replacement entry',
      () async {
        final gate = Completer<int>();
        var sourceRuns = 0;
        final family = resource
            .family<int, int, ({AsyncAction<int, int> save})>(
              (key) => resource(
                source: source(() => ++sourceRuns + key),
                actions: (bind) => (
                  save: bind<int, int>(
                    (_) => gate.future,
                    affect: revalidate<int, int, int>(),
                    modifiers: <Modifier<int, int>>[
                      withTimeout<int, int>(const Duration(milliseconds: 5)),
                    ],
                  ),
                ),
              ),
            );
        final old = family(2);
        final oldStop = effect(() => old.source());
        await old.source.future;
        final outcome = await old.actions.save.run(1);
        expect(outcome, isA<RunFailure<int>>());
        await Future<void>.delayed(Duration.zero);
        expect(sourceRuns, greaterThanOrEqualTo(2));
        family.evict(2);
        oldStop();

        final replacement = family(2);
        final replacementStop = effect(() => replacement.source());
        await replacement.source.future;
        final runsAfterReplacement = sourceRuns;
        gate.complete(9);
        await Future<void>.delayed(Duration.zero);
        await Future<void>.delayed(Duration.zero);
        expect(sourceRuns, runsAfterReplacement);
        expect(replacement.source.peek().data, runsAfterReplacement + 2);
        replacementStop();
        family.dispose();
      },
    );
  });
}
