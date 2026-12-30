// Flutter 3.47+ deprecates package:flutter/material.dart in favor of
// material_ui, but the package supports Flutter ^3.47.9 where the example
// keeps the Material import for compatibility.
// ignore_for_file: deprecated_member_use

import 'dart:async';

import 'package:flutter/material.dart';
import 'package:rill_flutter/rill_flutter.dart';

final todos = signal<List<String>>(<String>[]);
final updates = StreamController<int>.broadcast();
final todoSource = source(() {
  final snapshot = todos();
  return Future.value(snapshot);
}, modifiers: [withRetry(maxAttempts: 2)]);
final countSource = source.stream(() => updates.stream);
final todoResource = resource(
  source: todoSource,
  actions: (bind) => (
    add: bind<String, List<String>>(
      (value) async {
        await Future<void>.delayed(const Duration(milliseconds: 80));
        final next = [...todos(), value];
        todos.set(next);
        return next;
      },
      affect: optimistic(
        (current, input) => [...current, input],
        reconcile: (_, result) => result,
      ),
    ),
  ),
);
final detailFamily = source.family<String, String>((String id) => 'Todo $id');

void main() => runApp(const MaterialApp(home: TodoScreen()));

class TodoScreen extends TrackedWidget {
  const TodoScreen({super.key});

  @override
  Widget build(BuildContext context) => Scaffold(
    appBar: AppBar(title: const Text('Rill todos')),
    body: Column(
      children: [
        TrackedBuilder(
          builder: (_) {
            final state = todoSource();
            if (state.isLoading) {
              return const CircularProgressIndicator();
            }
            if (state.isError) {
              return Column(
                children: [
                  Text('Could not load todos: ${state.error}'),
                  TextButton(
                    onPressed: () => unawaited(todoSource.refresh()),
                    child: const Text('Retry'),
                  ),
                ],
              );
            }
            return Column(
              children: [
                for (final todo in state.data ?? const <String>[]) Text(todo),
                if (state.isOptimistic) const Text('Saving…'),
              ],
            );
          },
        ),
        TrackedBuilder(
          builder: (_) => Text('Stream count: ${countSource().data ?? 0}'),
        ),
        TextButton(
          onPressed: () => unawaited(todoResource.actions.add.run('New todo')),
          child: const Text('Add todo'),
        ),
        TrackedBuilder(
          builder: (_) => Text(detailFamily('example')().data ?? ''),
        ),
        ValueListenableBuilder(
          valueListenable: todoSource.asValueListenable(),
          builder: (_, state, _) => Text('List has data: ${state.hasData}'),
        ),
        const LocalStateCounter(),
      ],
    ),
  );
}

class LocalStateCounter extends TrackedStatefulWidget {
  const LocalStateCounter({super.key});

  @override
  State<LocalStateCounter> createState() => _LocalStateCounterState();
}

class _LocalStateCounterState extends State<LocalStateCounter>
    with TickerProviderStateMixin {
  late final AnimationController _controller = AnimationController(
    vsync: this,
    duration: const Duration(milliseconds: 300),
  );
  int _taps = 0;

  @override
  Widget build(BuildContext context) => TextButton(
    onPressed: () {
      setState(() => _taps++);
      _controller.forward(from: 0);
    },
    child: Text('Ordinary State + animation mixin: $_taps'),
  );

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }
}
