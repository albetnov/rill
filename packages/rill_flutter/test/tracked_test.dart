import 'package:flutter/widgets.dart';
import 'package:flutter/rendering.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:rill_flutter/rill_flutter.dart';

import 'dart:async';

Widget _direction(Widget child) =>
    Directionality(textDirection: TextDirection.ltr, child: child);

class _MutateDuringLayout extends SingleChildRenderObjectWidget {
  const _MutateDuringLayout({required this.value, required super.child});
  final WritableSignal<int> value;

  @override
  RenderObject createRenderObject(BuildContext context) =>
      _MutateDuringLayoutRenderObject(value);
}

class _MutateDuringLayoutRenderObject extends RenderProxyBox {
  _MutateDuringLayoutRenderObject(this.value);
  final WritableSignal<int> value;
  bool hasMutated = false;

  @override
  void performLayout() {
    super.performLayout();
    if (!hasMutated) {
      hasMutated = true;
      value.set(1);
    }
  }
}

class CounterWidget extends TrackedWidget {
  const CounterWidget(this.value, {super.key});
  final dynamic value;

  @override
  Widget build(BuildContext context) => Text('${value()}');
}

class StatefulProbe extends TrackedStatefulWidget {
  const StatefulProbe(this.value, {super.key});
  final dynamic value;

  @override
  State<StatefulProbe> createState() => _StatefulProbeState();
}

class _StatefulProbeState extends State<StatefulProbe>
    with TickerProviderStateMixin {
  int local = 0;
  late final AnimationController controller;

  @override
  void initState() {
    super.initState();
    controller = AnimationController(
      vsync: this,
      duration: const Duration(milliseconds: 100),
    );
  }

  void increment() => setState(() => local++);

  @override
  Widget build(BuildContext context) => Text('${widget.value()} / $local');

  @override
  void dispose() {
    controller.dispose();
    super.dispose();
  }
}

void main() {
  testWidgets('tracks dynamic dependencies and rebuilds siblings separately', (
    tester,
  ) async {
    final branch = signal(true);
    final left = signal('left');
    final right = signal('right');
    final sibling = signal('sibling');
    var firstBuilds = 0;
    var siblingBuilds = 0;

    await tester.pumpWidget(
      _direction(
        Column(
          children: [
            TrackedBuilder(
              builder: (_) {
                firstBuilds++;
                return Text(branch() ? left() : right());
              },
            ),
            TrackedBuilder(
              builder: (_) {
                siblingBuilds++;
                return Text(sibling());
              },
            ),
          ],
        ),
      ),
    );
    expect(find.text('left'), findsOneWidget);
    expect(firstBuilds, 1);
    expect(siblingBuilds, 1);

    branch.set(false);
    await tester.pump();
    await tester.pump();
    expect(find.text('right'), findsOneWidget);
    expect(firstBuilds, 2);
    expect(siblingBuilds, 1);

    left.set('unused');
    await tester.pump();
    expect(firstBuilds, 2);
  });

  testWidgets('tracks stateless and stateful widgets with ordinary setState', (
    tester,
  ) async {
    final value = signal('a');
    final key = GlobalKey<_StatefulProbeState>();
    await tester.pumpWidget(
      _direction(
        Column(
          children: [
            CounterWidget(value),
            StatefulProbe(value, key: key),
          ],
        ),
      ),
    );
    expect(find.text('a'), findsOneWidget);
    expect(find.text('a / 0'), findsOneWidget);
    value.set('b');
    await tester.pump();
    await tester.pump();
    expect(find.text('b'), findsOneWidget);
    expect(find.text('b / 0'), findsOneWidget);
    key.currentState!.increment();
    await tester.pump();
    expect(find.text('b / 1'), findsOneWidget);
    expect(tester.takeException(), isNull);
  });

  testWidgets('nested tracked boundaries and child builder work', (
    tester,
  ) async {
    final outer = signal('outer');
    final inner = signal('inner');
    await tester.pumpWidget(
      _direction(
        TrackedBuilder(
          builder: (_) => Column(
            children: [
              Text(outer()),
              TrackedBuilder.child(
                child: const Text('child'),
                builder: (context, child) =>
                    Column(children: [Text(inner()), child!]),
              ),
            ],
          ),
        ),
      ),
    );
    expect(find.text('outer'), findsOneWidget);
    expect(find.text('inner'), findsOneWidget);
    expect(find.text('child'), findsOneWidget);
    inner.set('inner2');
    await tester.pump();
    await tester.pump();
    expect(find.text('inner2'), findsOneWidget);
    expect(tester.takeException(), isNull);
  });

  testWidgets('notifications during build and key reparenting are safe', (
    tester,
  ) async {
    final value = signal(0);
    final key = GlobalKey();
    var row = false;
    var mutate = true;
    Widget tracked() => TrackedBuilder(
      key: key,
      builder: (_) {
        final current = value();
        if (mutate) {
          mutate = false;
          value.set(current + 1);
        }
        return Text('$current');
      },
    );
    Widget tree() => _direction(
      row ? Row(children: [tracked()]) : Column(children: [tracked()]),
    );
    await tester.pumpWidget(tree());
    await tester.pump();
    expect(tester.takeException(), isNull);
    row = true;
    await tester.pumpWidget(tree());
    expect(tester.takeException(), isNull);
    value.set(2);
    await tester.pump();
    await tester.pump();
    expect(find.text('2'), findsOneWidget);
    expect(tester.takeException(), isNull);
  });

  testWidgets('layout-time signal notification schedules a legal rebuild', (
    tester,
  ) async {
    final value = signal(0);
    await tester.pumpWidget(
      _direction(
        _MutateDuringLayout(
          value: value,
          child: TrackedBuilder(builder: (_) => Text('${value()}')),
        ),
      ),
    );
    await tester.pump();
    expect(find.text('1'), findsOneWidget);
    expect(tester.takeException(), isNull);
  });

  testWidgets('unmount releases subscriber and builder exceptions recover', (
    tester,
  ) async {
    final value = signal('mounted');
    final shouldThrow = signal(false);
    var show = true;
    var builds = 0;
    Widget tree() => _direction(
      show
          ? TrackedBuilder(
              builder: (_) {
                builds++;
                if (shouldThrow()) throw StateError('expected');
                return Text(value());
              },
            )
          : const SizedBox(),
    );
    await tester.pumpWidget(tree());
    shouldThrow.set(true);
    await tester.pump();
    await tester.pump();
    expect(tester.takeException(), isA<StateError>());
    shouldThrow.set(false);
    await tester.pump();
    await tester.pump();
    expect(find.text('mounted'), findsOneWidget);
    show = false;
    await tester.pumpWidget(tree());
    final count = builds;
    value.set('unmounted');
    await tester.pump();
    expect(builds, count);
    expect(tester.takeException(), isNull);
  });

  testWidgets('deferred list item callbacks are outside parent tracking', (
    tester,
  ) async {
    final deferred = signal('first');
    var parentBuilds = 0;
    await tester.pumpWidget(
      _direction(
        SizedBox(
          height: 100,
          child: TrackedBuilder(
            builder: (_) {
              parentBuilds++;
              return ListView.builder(
                itemCount: 1,
                itemBuilder: (_, __) => Text(deferred()),
              );
            },
          ),
        ),
      ),
    );
    expect(find.text('first'), findsOneWidget);
    deferred.set('second');
    await tester.pump();
    expect(parentBuilds, 1);
    expect(find.text('first'), findsOneWidget);
  });

  testWidgets('family navigation observes only the selected entry', (
    tester,
  ) async {
    final selected = signal(1);
    final values = <int, int>{1: 10, 2: 20};
    final family = source.family<int, int>((id) => values[id]!);
    await tester.pumpWidget(
      _direction(
        TrackedBuilder(builder: (_) => Text('${family(selected())().data}')),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text('10'), findsOneWidget);
    selected.set(2);
    await tester.pumpAndSettle();
    expect(find.text('20'), findsOneWidget);
    values[1] = 11;
    family.dispose();
  });

  testWidgets('stream source cancels after tracked widget unmounts', (
    tester,
  ) async {
    var cancellations = 0;
    final stream = Stream<int>.multi((controller) {
      controller.onCancel = () => cancellations++;
    });
    final handle = source.stream(() => stream);
    var show = true;
    Widget tree() => _direction(
      show
          ? TrackedBuilder(builder: (_) => Text('${handle().data}'))
          : const SizedBox(),
    );
    await tester.pumpWidget(tree());
    expect(handle.peek().isLoading, isTrue);
    show = false;
    await tester.pumpWidget(tree());
    await tester.pump();
    await tester.pump();
    expect(cancellations, 1);
  });

  testWidgets('source initial load, error display, and explicit retry work', (
    tester,
  ) async {
    var attempts = 0;
    final handle = source(() {
      attempts++;
      if (attempts == 1) return Future<String>.error(StateError('offline'));
      return Future<String>.value('ready');
    });
    await tester.pumpWidget(
      _direction(
        TrackedBuilder(
          builder: (_) {
            final state = handle();
            if (state.isError) return const Text('error');
            return Text(state.hasData ? state.data! : 'loading');
          },
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text('error'), findsOneWidget);
    await handle.refresh();
    await tester.pumpAndSettle();
    expect(find.text('ready'), findsOneWidget);
  });

  testWidgets('optimistic state appears on action admission and rolls back', (
    tester,
  ) async {
    final authoritative = signal(<String>['base']);
    final listSource = source(() => authoritative());
    var pending = Completer<String>();
    final items = resource(
      source: listSource,
      actions: (bind) => (
        add: bind<String, String>(
          (_) => pending.future,
          affect: optimistic(
            (current, input) => [...current, input],
            reconcile: (current, result) => [...current, result],
          ),
        ),
      ),
    );
    await tester.pumpWidget(
      _direction(
        Column(
          children: [
            TrackedBuilder(
              builder: (_) {
                final state = items.source();
                return Text(state.hasData ? state.data!.join(',') : 'loading');
              },
            ),
            GestureDetector(
              onTap: () => unawaited(items.actions.add.run('draft')),
              child: const Text('add'),
            ),
          ],
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text('loading'), findsNothing);
    expect(find.text('base'), findsOneWidget);
    await tester.tap(find.text('add'));
    await tester.pump();
    await tester.pump();
    expect(find.text('base,draft'), findsOneWidget);
    pending.completeError(StateError('rejected'), StackTrace.current);
    await tester.pump();
    await tester.pump();
    expect(find.text('base'), findsOneWidget);
    pending = Completer<String>();
    await tester.tap(find.text('add'));
    await tester.pump();
    await tester.pump();
    expect(find.text('base,draft'), findsOneWidget);
    pending.complete('confirmed');
    await tester.pump();
    await tester.pump();
    expect(find.text('base,confirmed'), findsOneWidget);
    expect(tester.takeException(), isNull);
  });
}
