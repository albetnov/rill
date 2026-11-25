import 'dart:async';

import 'package:rill/rill.dart';
import 'package:rill/src/runtime_handle.dart';
import 'package:test/test.dart';

Future<void> flushMicrotasks() => Future<void>.delayed(Duration.zero);

void main() {
  test('declaration and peek are inert; tracked observation activates', () {
    var activations = 0;
    final runtime = RuntimeHandle<int>(
      onActivate: (_) => activations++,
      onDispose: (_) {},
    );
    runtime.peek();
    expect(activations, 0);
    final stop = effect(() => runtime());
    expect(activations, 1);
    expect(runtime.phase, RuntimePhase.active);
    stop();
  });

  test('reobservation before disposal microtask cancels disposal', () async {
    var disposed = 0;
    final runtime = RuntimeHandle<int>(
      onActivate: (_) {},
      onDispose: (_) => disposed++,
    );
    final first = effect(() => runtime());
    first();
    final second = effect(() => runtime());
    await flushMicrotasks();
    expect(runtime.phase, RuntimePhase.active);
    expect(disposed, 0);
    second();
    await flushMicrotasks();
    expect(runtime.phase, RuntimePhase.dormant);
    expect(disposed, 1);
  });

  test('independent leases delay disposal until each is released', () async {
    var disposed = 0;
    final runtime = RuntimeHandle<int>(
      onActivate: (_) {},
      onDispose: (_) => disposed++,
    );
    final observer = effect(() => runtime());
    final leaseA = runtime.retain();
    final leaseB = runtime.retain();
    observer();
    await flushMicrotasks();
    expect(disposed, 0);
    leaseA.release();
    leaseA.release();
    await flushMicrotasks();
    expect(disposed, 0);
    leaseB.release();
    await flushMicrotasks();
    expect(disposed, 1);
    expect(leaseA.isReleased, isTrue);
    expect(leaseB.isReleased, isTrue);
  });

  test('explicit teardown invalidates old generations and is reusable', () {
    var disposed = 0;
    final runtime = RuntimeHandle<String>(
      onActivate: (_) {},
      onDispose: (_) => disposed++,
    );
    final old = runtime.beginGeneration();
    runtime.dispose();
    expect(
      runtime.publishIfCurrent(
        old,
        const AsyncState(data: 'stale', hasData: true),
      ),
      isFalse,
    );
    expect(runtime.peek().hasData, isFalse);
    expect(disposed, 1);
    final current = runtime.beginGeneration();
    expect(current, greaterThan(old));
    expect(
      runtime.publishIfCurrent(
        current,
        const AsyncState(data: 'fresh', hasData: true),
      ),
      isTrue,
    );
    expect(runtime.peek().data, 'fresh');
    runtime.dispose();
  });

  test(
    'generation changes suppress late publication after auto-disposal',
    () async {
      final runtime = RuntimeHandle<int>(onActivate: (_) {}, onDispose: (_) {});
      final observer = effect(() => runtime());
      final generation = runtime.beginGeneration();
      observer();
      await flushMicrotasks();
      expect(
        runtime.publishIfCurrent(
          generation,
          const AsyncState(data: 4, hasData: true),
        ),
        isFalse,
      );
      expect(runtime.peek().hasData, isFalse);
    },
  );
}
