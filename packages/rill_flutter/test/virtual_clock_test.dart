import 'package:flutter/widgets.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:rill_flutter/rill_flutter.dart';

void main() {
  testWidgets('widget-test clock controls action debounce at deadline', (
    tester,
  ) async {
    var calls = 0;
    final save = action<int, int>(
      (value) {
        calls++;
        return value;
      },
      modifiers: <Modifier<int, int>>[
        withDebounce<int, int>(const Duration(milliseconds: 10)),
      ],
    );
    final stop = effect(() => save());
    var succeeded = false;
    save.run(42).then((outcome) => succeeded = outcome is RunSuccess<int>);

    await tester.pump(const Duration(milliseconds: 9));
    expect(calls, 0);
    expect(succeeded, isFalse);
    await tester.pump(const Duration(milliseconds: 1));
    await tester.pump();
    expect(calls, 1);
    expect(save.peek().data, 42);
    expect(succeeded, isTrue);
    stop();
    await tester.pump();
    save.dispose();
  });
}
