import 'dart:async';

import 'package:fake_async/fake_async.dart';
import 'package:rill/diagnostics.dart';
import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  group('inspect', () {
    test(
      'dormant inspection is inert and does not track in an effect',
      () async {
        var loads = 0;
        final value = source<int>(() => ++loads);
        var effectRuns = 0;
        final stop = effect(() {
          effectRuns++;
          inspect(value);
        });

        expect(inspect(value), isA<SourceDiagnostics>());
        expect(
          (inspect(value) as SourceDiagnostics).status,
          RuntimeStatus.dormant,
        );
        expect(loads, 0);
        await value.refresh();
        expect(effectRuns, 1);
        expect(loads, 1);
        stop();
        value.dispose();
      },
    );

    test('inspection does not keep a runtime active or prevent disposal', () {
      fakeAsync((clock) {
        var loads = 0;
        final value = source<int>(() => ++loads);
        final stop = effect(() => value());
        clock.flushMicrotasks();
        expect(
          (inspect(value) as SourceDiagnostics).status,
          RuntimeStatus.active,
        );
        stop();
        expect((inspect(value) as SourceDiagnostics).retentionLeaseCount, 0);
        clock.flushMicrotasks();
        expect(
          (inspect(value) as SourceDiagnostics).status,
          RuntimeStatus.dormant,
        );
        expect(loads, 1);
        value.dispose();
      });
    });

    test('terminal disposal differs from ordinary deactivation', () {
      final value = source<int>(() => 1);
      expect(
        (inspect(value) as SourceDiagnostics).status,
        RuntimeStatus.dormant,
      );
      value.dispose();
      expect(
        (inspect(value) as SourceDiagnostics).status,
        RuntimeStatus.disposed,
      );
    });

    test('snapshots are point-in-time values', () {
      final gate = Completer<int>();
      final command = action<void, int>((_) => gate.future);
      final before = inspect(command) as ActionDiagnostics;
      command.run(null);
      expect(before.pendingExecutionCount, 0);
      expect(before.status, RuntimeStatus.dormant);
      expect((inspect(command) as ActionDiagnostics).pendingExecutionCount, 1);
      gate.complete(7);
      command.dispose();
    });

    test('action pending and executing counts cover concurrency modes', () {
      fakeAsync((clock) {
        final gates = <Completer<int>>[];
        final command = action<int, int>(
          (_) {
            final gate = Completer<int>();
            gates.add(gate);
            return gate.future;
          },
          modifiers: <Modifier<int, int>>[
            withConcurrency<int, int>(ConcurrencyMode.parallel),
          ],
        );
        final one = command.run(1);
        final two = command.run(2);
        clock.flushMicrotasks();
        var state = inspect(command) as ActionDiagnostics;
        expect(state.pendingExecutionCount, 2);
        expect(state.executingCount, 2);
        gates[0].complete(1);
        clock.flushMicrotasks();
        state = inspect(command) as ActionDiagnostics;
        expect(state.pendingExecutionCount, 1);
        expect(state.executingCount, 1);
        gates[1].complete(2);
        clock.flushMicrotasks();
        expect(
          (inspect(command) as ActionDiagnostics).pendingExecutionCount,
          0,
        );
        one.ignore();
        two.ignore();
        command.dispose();
      });
    });

    test(
      'sequential and droppable diagnostics separate queue from execution',
      () {
        fakeAsync((clock) {
          final sequentialGate = Completer<int>();
          var sequentialCalls = 0;
          final sequential = action<int, int>((_) {
            sequentialCalls++;
            return sequentialGate.future;
          });
          sequential.run(1).ignore();
          sequential.run(2).ignore();
          clock.flushMicrotasks();
          var details = inspect(sequential) as ActionDiagnostics;
          expect(sequentialCalls, 1);
          expect(details.pendingExecutionCount, 2);
          expect(details.executingCount, 1);
          sequentialGate.complete(1);
          clock.flushMicrotasks();
          expect(
            (inspect(sequential) as ActionDiagnostics).pendingExecutionCount,
            0,
          );
          sequential.dispose();

          final droppableGate = Completer<int>();
          final droppable = action<int, int>(
            (_) => droppableGate.future,
            modifiers: <Modifier<int, int>>[
              withConcurrency<int, int>(ConcurrencyMode.droppable),
            ],
          );
          droppable.run(1).ignore();
          droppable.run(2).ignore();
          clock.flushMicrotasks();
          details = inspect(droppable) as ActionDiagnostics;
          expect(details.pendingExecutionCount, 1);
          expect(details.executingCount, 1);
          droppableGate.complete(1);
          clock.flushMicrotasks();
          expect((inspect(droppable) as ActionDiagnostics).executingCount, 0);
          droppable.dispose();

          final staleGate = Completer<int>();
          final currentGate = Completer<int>();
          final restartable = action<int, int>(
            (input) => input == 1 ? staleGate.future : currentGate.future,
            modifiers: <Modifier<int, int>>[
              withConcurrency<int, int>(ConcurrencyMode.restartable),
            ],
          );
          restartable.run(1).ignore();
          restartable.run(2).ignore();
          clock.flushMicrotasks();
          details = inspect(restartable) as ActionDiagnostics;
          expect(details.pendingExecutionCount, 1);
          expect(details.executingCount, 1);
          staleGate.complete(1);
          clock.flushMicrotasks();
          details = inspect(restartable) as ActionDiagnostics;
          expect(details.pendingExecutionCount, 1);
          expect(details.executingCount, 1);
          currentGate.complete(2);
          clock.flushMicrotasks();
          expect(
            (inspect(restartable) as ActionDiagnostics).pendingExecutionCount,
            0,
          );
          restartable.dispose();
        });
      },
    );

    test('stream and optimistic diagnostics follow cleanup transitions', () {
      fakeAsync((clock) {
        final controller = StreamController<int>();
        final stream = source.stream<int>(() => controller.stream);
        final stopStream = effect(() => stream());
        clock.flushMicrotasks();
        expect((inspect(stream) as SourceDiagnostics).streamSubscribed, isTrue);
        stopStream();
        clock.flushMicrotasks();
        expect(
          (inspect(stream) as SourceDiagnostics).streamSubscribed,
          isFalse,
        );
        stream.dispose();
        controller.close();

        final gate = Completer<int>();
        final base = source<int>(() => 1);
        final group = resource(
          source: base,
          actions: (bind) => (
            change: bind<int, int>(
              (_) => gate.future,
              affect: optimistic<int, int, int>(
                (current, input) => current + input,
              ),
            ),
          ),
        );
        final stopBase = effect(() => base());
        clock.flushMicrotasks();
        group.actions.change.run(2);
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).optimisticLayerCount, 1);
        gate.completeError(StateError('rejected'));
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).optimisticLayerCount, 0);
        stopBase();
        clock.flushMicrotasks();
        group.actions.change.dispose();
        base.dispose();
      });
    });

    test('optimistic layer counts clear on reconciliation and timeout', () {
      fakeAsync((clock) {
        final reconciled = source<int>(() => 10);
        final successGroup = resource(
          source: reconciled,
          actions: (bind) => (
            save: bind<int, int>(
              (_) => 20,
              affect: optimistic<int, int, int>(
                (current, input) => current + input,
                reconcile: (current, result) => result,
              ),
            ),
          ),
        );
        final stopReconciled = effect(() => reconciled());
        clock.flushMicrotasks();
        successGroup.actions.save.run(1).ignore();
        clock.flushMicrotasks();
        expect(
          (inspect(reconciled) as SourceDiagnostics).optimisticLayerCount,
          0,
        );
        stopReconciled();
        clock.flushMicrotasks();
        successGroup.actions.save.dispose();
        reconciled.dispose();

        final base = source<int>(() => 10);
        final gate = Completer<int>();
        final group = resource(
          source: base,
          actions: (bind) => (
            save: bind<int, int>(
              (_) => gate.future,
              affect: optimistic<int, int, int>(
                (current, input) => current + input,
                reconcile: (current, result) => result,
              ),
              modifiers: <Modifier<int, int>>[
                withTimeout<int, int>(const Duration(milliseconds: 5)),
              ],
            ),
          ),
        );
        final stop = effect(() => base());
        clock.flushMicrotasks();
        group.actions.save.run(1).ignore();
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).optimisticLayerCount, 1);
        clock.elapse(const Duration(milliseconds: 5));
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).optimisticLayerCount, 0);
        gate.complete(99);
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).optimisticLayerCount, 0);
        stop();
        clock.flushMicrotasks();
        group.actions.save.dispose();
        base.dispose();
      });
    });

    test('unchanged resource actions retain the source until settlement', () {
      fakeAsync((clock) {
        final gate = Completer<int>();
        final base = source<int>(() => 1);
        final group = resource(
          source: base,
          actions: (bind) => (
            save: bind<void, int>(
              (_) => gate.future,
              affect: unchanged<int, void, int>(),
            ),
          ),
        );

        final pending = group.actions.save.run(null);
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).retentionLeaseCount, 1);

        gate.complete(2);
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).retentionLeaseCount, 0);
        pending.ignore();
        group.actions.save.dispose();
        base.dispose();
      });
    });

    test('unchanged resource timeout revalidates after late settlement', () {
      fakeAsync((clock) {
        var loads = 0;
        final gate = Completer<int>();
        final base = source<int>(() => ++loads);
        final group = resource(
          source: base,
          actions: (bind) => (
            save: bind<void, int>(
              (_) => gate.future,
              affect: unchanged<int, void, int>(),
              modifiers: <Modifier<void, int>>[
                withTimeout<void, int>(const Duration(milliseconds: 5)),
              ],
            ),
          ),
        );
        final stop = effect(() => base());
        clock.flushMicrotasks();
        expect(loads, 1);

        final pending = group.actions.save.run(null);
        pending.ignore();
        clock.flushMicrotasks();
        expect((inspect(base) as SourceDiagnostics).retentionLeaseCount, 1);

        clock.elapse(const Duration(milliseconds: 5));
        clock.flushMicrotasks();
        expect(loads, 2);
        expect((inspect(base) as SourceDiagnostics).retentionLeaseCount, 0);

        gate.complete(2);
        clock.flushMicrotasks();
        expect(loads, 3);

        stop();
        clock.flushMicrotasks();
        group.actions.save.dispose();
        base.dispose();
      });
    });

    test('disposed and evicted handles remain inspectable', () {
      final value = source<int>(() => 1);
      value.dispose();
      expect(inspect(value), isA<SourceDiagnostics>());

      final family = source.family<int, int>((key) => key);
      final old = family(1);
      family.evict(1);
      expect(
        (inspect(old) as SourceDiagnostics).status,
        RuntimeStatus.disposed,
      );
      family.dispose();
    });
  });

  group('inspectFamily', () {
    test('inspection is aggregate, passive, and does not extend idle TTL', () {
      fakeAsync((clock) {
        final family = source.family<int, int>(
          (key) => key,
          idleTtl: const Duration(milliseconds: 10),
        );
        expect(inspectFamily(family).residentEntryCount, 0);
        expect(family.length, 0);
        final old = family(1);
        expect(inspectFamily(family).residentEntryCount, 1);
        clock.elapse(const Duration(milliseconds: 9));
        expect(inspectFamily(family).residentEntryCount, 1);
        clock.elapse(const Duration(milliseconds: 1));
        clock.flushMicrotasks();
        expect(inspectFamily(family).residentEntryCount, 0);
        expect(family(1), isNot(same(old)));
        family.dispose();
      });
    });

    test('reports active and retained resident entries', () {
      fakeAsync((clock) {
        final gate = Completer<int>();
        final family = source.family<int, int>((_) => gate.future);
        final active = family(1);
        final read = active.future;
        expect((inspect(active) as SourceDiagnostics).retentionLeaseCount, 1);
        expect(inspectFamily(family).retainedEntryCount, 1);
        final stop = effect(() => active());
        clock.flushMicrotasks();
        expect(inspectFamily(family).activeEntryCount, 1);
        gate.complete(10);
        clock.flushMicrotasks();
        expect((inspect(active) as SourceDiagnostics).retentionLeaseCount, 0);
        expect(inspectFamily(family).retainedEntryCount, 0);
        read.ignore();
        stop();
        clock.flushMicrotasks();
        expect(inspectFamily(family).activeEntryCount, 0);
        family.dispose();
        expect(inspectFamily(family).isDisposed, isTrue);
      });
    });

    test('supports resource families without creating a resource entry', () {
      final family = resource.family<int, int, ({AsyncAction<int, int> add})>(
        (key) => resource(
          source: source<int>(() => key),
          actions: (bind) => (
            add: bind<int, int>(
              (value) => value,
              affect: unchanged<int, int, int>(),
            ),
          ),
        ),
      );
      expect(inspectFamily(family).residentEntryCount, 0);
      final resourceForKey = family(1);
      expect(inspectFamily(family).residentEntryCount, 1);
      resourceForKey.source.dispose();
      resourceForKey.actions.add.dispose();
      family.dispose();
    });
  });
}
