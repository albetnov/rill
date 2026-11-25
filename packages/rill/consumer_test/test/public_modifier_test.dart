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
