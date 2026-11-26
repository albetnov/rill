import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:rill_flutter/rill_flutter.dart';

void main() {
  testWidgets('source adapter is stable and observes only with listeners', (
    tester,
  ) async {
    var loads = 0;
    final sourceHandle = source(() async {
      loads++;
      return loads;
    });
    final adapter = sourceHandle.asValueListenable();
    expect(identical(adapter, sourceHandle.asValueListenable()), isTrue);
    expect(loads, 0);

    var notifications = 0;
    void listener() => notifications++;
    adapter.addListener(listener);
    await tester.pump();
    await tester.pump();
    expect(adapter.value.hasData, isTrue);
    expect(adapter.value.data, 1);
    expect(notifications, greaterThan(0));

    adapter.removeListener(listener);
    await tester.pump();
    await tester.pump();
    final previous = notifications;
    expect(loads, 1);
    expect(notifications, previous);
  });

  testWidgets('adapter reflects stream values and detaches on last listener', (
    tester,
  ) async {
    final controller = StreamController<int>.broadcast();
    final sourceHandle = source.stream(() => controller.stream);
    final adapter = sourceHandle.asValueListenable();
    var changes = 0;
    void listener() => changes++;
    adapter.addListener(listener);
    await tester.pump();
    controller.add(7);
    await tester.pump();
    expect(adapter.value.data, 7);
    final seen = changes;
    adapter.removeListener(listener);
    await tester.pump();
    await tester.pump();
    await controller.close();
    expect(changes, seen);
  });

  testWidgets('action adapter observes state without executing the action', (
    tester,
  ) async {
    var executions = 0;
    final actionHandle = action<int, int>((value) {
      executions++;
      return value + 1;
    });
    final adapter = actionHandle.asValueListenable();
    var notifications = 0;
    void listener() => notifications++;
    adapter.addListener(listener);
    await tester.pump();
    expect(executions, 0);
    expect(adapter.value.isIdle, isTrue);
    await actionHandle.run(2);
    await tester.pump();
    expect(adapter.value.data, 3);
    expect(notifications, greaterThan(0));
    adapter.removeListener(listener);
    actionHandle.dispose();
  });
}
