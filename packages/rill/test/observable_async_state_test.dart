import 'package:rill/rill.dart';
import 'package:rill/src/observable_async_state.dart';
import 'package:test/test.dart';

void main() {
  test('published state shares graph with signal, computed, and effect', () {
    final external = signal(1);
    final state = ObservableAsyncState<int>(
      const AsyncState<int>(),
      onObserversChanged: (_) {},
    );
    final derived = computed((_) => '${external()}-${state().data}');
    final values = <String>[];
    final dispose = effect(() => values.add(derived()));

    external.set(2);
    state.set(const AsyncState<int>(data: 9, hasData: true));
    expect(values, ['1-null', '2-null', '2-9']);
    dispose();
  });

  test('batch publishes related graph changes once', () {
    final value = signal(0);
    final state = ObservableAsyncState<int>(
      const AsyncState<int>(),
      onObserversChanged: (_) {},
    );
    final observed = <(int, int?)>[];
    final dispose = effect(() => observed.add((value(), state().data)));

    startBatch();
    try {
      value.set(1);
      state.set(const AsyncState<int>(data: 2, hasData: true));
    } finally {
      endBatch();
    }

    expect(observed, [(0, null), (1, 2)]);
    dispose();
  });

  test('observer hook fires only on first attach and last detach', () {
    final events = <bool>[];
    final state = ObservableAsyncState<int>(
      const AsyncState<int>(),
      onObserversChanged: events.add,
    );
    final stopA = effect(() => state());
    final stopB = effect(() => state());
    stopA();
    stopB();
    expect(events, [true, false]);
  });
}
