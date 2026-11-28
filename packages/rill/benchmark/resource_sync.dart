// Run with: dart run benchmark/resource_sync.dart
// Measures sequential synchronous execution of a resource-bound action.
import 'dart:io';

import 'package:rill/rill.dart';

const iterations = 10000;
const rounds = 7;

Future<void> main() async {
  final base = source<int>(() => 0);
  final counter = resource(
    source: base,
    actions: (bind) => (
      update: bind<int, int>(
        (value) => value,
        affect: unchanged<int, int, int>(),
      ),
    ),
  );
  final samples = <int>[];
  for (var round = 0; round < rounds + 1; round++) {
    final watch = Stopwatch()..start();
    for (var i = 0; i < iterations; i++) {
      await counter.actions.update.run(i);
    }
    watch.stop();
    if (round > 0) samples.add(watch.elapsedMicroseconds);
  }
  final sorted = [...samples]..sort();
  print('Dart ${Platform.version}');
  print('Synchronous resource-bound action runs per round: $iterations');
  print(
    'Run ns/op: '
    '${(sorted[sorted.length ~/ 2] * 1000 / iterations).toStringAsFixed(1)}',
  );
  print('Raw elapsed microseconds: $samples');
  counter.actions.update.dispose();
  base.dispose();
}
