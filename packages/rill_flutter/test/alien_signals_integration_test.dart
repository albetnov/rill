import 'package:flutter/widgets.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:rill_flutter/rill_flutter.dart';

void main() {
  testWidgets('Alien Signals computed nodes share the tracked widget graph', (
    tester,
  ) async {
    final count = signal(2);
    final doubled = computed((_) => count() * 2);
    var builds = 0;

    await tester.pumpWidget(
      Directionality(
        textDirection: TextDirection.ltr,
        child: TrackedBuilder(
          builder: (_) {
            builds++;
            return Text('${doubled()}');
          },
        ),
      ),
    );
    expect(find.text('4'), findsOneWidget);
    expect(builds, 1);

    count.set(3);
    await tester.pump();
    await tester.pump();
    expect(find.text('6'), findsOneWidget);
    expect(builds, 2);
  });

  testWidgets('tracking context is restored after a throwing build', (
    tester,
  ) async {
    final shouldThrow = signal(true);
    final value = signal('ok');
    await tester.pumpWidget(
      Directionality(
        textDirection: TextDirection.ltr,
        child: TrackedBuilder(
          builder: (_) {
            if (shouldThrow()) throw StateError('expected');
            return Text(value());
          },
        ),
      ),
    );
    expect(tester.takeException(), isA<StateError>());

    shouldThrow.set(false);
    await tester.pump();
    await tester.pump();
    expect(find.text('ok'), findsOneWidget);

    value.set('updated');
    await tester.pump();
    await tester.pump();
    expect(find.text('updated'), findsOneWidget);
  });
}
