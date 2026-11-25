import 'package:rill/src/cancellation_scope.dart';
import 'package:test/test.dart';

void main() {
  test('parent cancellation propagates once and removes listeners', () {
    final parent = CancellationScope();
    final child = CancellationScope(parent);
    final events = <Object?>[];
    child.onCancel(events.add);
    parent.cancel('stop');
    parent.cancel('again');
    expect(child.isCancelled, isTrue);
    expect(child.reason, 'stop');
    expect(events, ['stop']);
  });

  test('listener cleanup prevents notification before cancellation', () {
    final scope = CancellationScope();
    var calls = 0;
    final remove = scope.onCancel((_) => calls++);
    remove();
    scope.cancel();
    expect(calls, 0);
  });

  test('late child inherits already requested parent cancellation', () {
    final parent = CancellationScope()..cancel('already cancelled');
    final child = CancellationScope(parent);
    expect(child.isCancelled, isTrue);
    expect(child.reason, 'already cancelled');
  });
}
