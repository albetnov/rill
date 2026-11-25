import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test('public consumer can implement and bind a modifier', () async {
    final events = <String>[];
    final operation = action<int, int>(
      (input) async => input + 1,
      modifiers: <Modifier<int, int>>[
        _ConsumerModifier(events),
        withRetry<int, int>(maxAttempts: 2),
      ],
    );

    final outcome = await operation.run(4);
    expect((outcome as RunSuccess<int>).value, 5);
    expect(events, ['bind', 'start', 'settled']);
    operation.dispose();
  });

  test('public consumer can modify a Future source', () async {
    final value = source<int>(
      () => 4,
      modifiers: <Modifier<NoInput, int>>[_TransformSourceModifier()],
    );
    expect(await value.future, 5);
    value.dispose();
  });

  test(
    'prepared cache still tracks and refreshes dependency identity',
    () async {
      final key = signal('cached');
      var preparations = 0;
      var executions = 0;
      final cache = <Object, int>{'cached': 10, 'other': 20};
      final value = source.prepared<String, int>(() {
        preparations++;
        final identity = key();
        return PreparedSource<String, int>(
          key: identity,
          execute: () {
            executions++;
            return -1;
          },
        );
      }, modifiers: <Modifier<NoInput, int>>[_PreparedCacheModifier(cache)]);
      final stop = effect(() => value());
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(value.peek().data, 10);
      key.set('other');
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(value.peek().data, 20);
      expect(preparations, 2);
      expect(executions, 0);
      stop();
      value.dispose();
    },
  );

  test(
    'public admission modifier releases its permit after execution',
    () async {
      final events = <String>[];
      final value = action<int, int>(
        (input) => input,
        modifiers: <Modifier<int, int>>[_SemaphoreModifier(events)],
      );
      expect((await value.run(3) as RunSuccess<int>).value, 3);
      expect(events, ['acquired', 'released']);
      value.dispose();
    },
  );

  test('public source binding can request a later refresh', () async {
    var calls = 0;
    final value = source<int>(
      () => ++calls,
      modifiers: <Modifier<NoInput, int>>[_RefreshOnceModifier()],
    );
    final stop = effect(() => value());
    await Future<void>.delayed(Duration.zero);
    await Future<void>.delayed(Duration.zero);
    await Future<void>.delayed(Duration.zero);
    expect(calls, 2);
    expect(value.peek().data, 2);
    stop();
    value.dispose();
  });
}

final class _TransformSourceModifier implements Modifier<NoInput, int> {
  @override
  ModifierBinding<NoInput, int> bind(ModifierContext<NoInput, int> context) =>
      _TransformSourceBinding();
}

final class _TransformSourceBinding extends ModifierBinding<NoInput, int> {
  @override
  Future<int> aroundFuture(
    ExecutionContext<NoInput> context,
    FutureNext<NoInput, int> next,
  ) async => await next(context) + 1;
}

final class _PreparedCacheModifier implements Modifier<NoInput, int> {
  _PreparedCacheModifier(this.cache);
  final Map<Object, int> cache;

  @override
  ModifierBinding<NoInput, int> bind(ModifierContext<NoInput, int> context) =>
      _PreparedCacheBinding(cache);
}

final class _PreparedCacheBinding extends ModifierBinding<NoInput, int> {
  _PreparedCacheBinding(this.cache);
  final Map<Object, int> cache;

  @override
  Future<int> aroundFuture(
    ExecutionContext<NoInput> context,
    FutureNext<NoInput, int> next,
  ) {
    final key = context.run.preparedKey!;
    final cached = cache[key];
    if (cached != null) return Future<int>.value(cached);
    return next(context).then((value) => cache[key] = value);
  }
}

final class _SemaphoreModifier implements Modifier<int, int> {
  _SemaphoreModifier(this.events);
  final List<String> events;

  @override
  ModifierBinding<int, int> bind(ModifierContext<int, int> context) =>
      _SemaphoreBinding(events);
}

final class _SemaphoreBinding extends ModifierBinding<int, int> {
  _SemaphoreBinding(this.events);
  final List<String> events;

  @override
  Admission admit(RunContext<int> run) {
    events.add('acquired');
    return Admission.allow(() => events.add('released'));
  }
}

final class _RefreshOnceModifier implements Modifier<NoInput, int> {
  @override
  ModifierBinding<NoInput, int> bind(ModifierContext<NoInput, int> context) =>
      _RefreshOnceBinding(context);
}

final class _RefreshOnceBinding extends ModifierBinding<NoInput, int> {
  _RefreshOnceBinding(this.context);
  final ModifierContext<NoInput, int> context;
  bool refreshed = false;

  @override
  void onSettled(RunOutcome<int> outcome) {
    if (!refreshed) {
      refreshed = true;
      context.requestRefresh();
    }
  }
}

final class _ConsumerModifier implements Modifier<int, int> {
  _ConsumerModifier(this.events);
  final List<String> events;

  @override
  ModifierBinding<int, int> bind(ModifierContext<int, int> context) {
    expect(context.kind, OperationKind.action);
    events.add('bind');
    return _ConsumerBinding(events);
  }
}

final class _ConsumerBinding extends ModifierBinding<int, int> {
  _ConsumerBinding(this.events);
  final List<String> events;

  @override
  void onStart(RunContext<int> run) => events.add('start');

  @override
  void onSettled(RunOutcome<int> outcome) => events.add('settled');
}
