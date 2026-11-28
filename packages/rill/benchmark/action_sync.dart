// Run with: dart run benchmark/action_sync.dart
// Measures sequential synchronous action execution through the public API.
import 'dart:io';

import 'package:rill/rill.dart';

const iterations = 10000;
const rounds = 7;

Future<void> main() async {
  final run = action<int, int>((input) => input + 1);
  final samples = <int>[];
  for (var round = 0; round < rounds + 1; round++) {
    final watch = Stopwatch()..start();
    for (var i = 0; i < iterations; i++) {
      await run.run(i);
    }
    watch.stop();
    if (round > 0) samples.add(watch.elapsedMicroseconds);
  }
  final sorted = [...samples]..sort();
  print('Dart ${Platform.version}');
  print('Synchronous action runs per round: $iterations');
  print(
    'Run ns/op: '
    '${(sorted[sorted.length ~/ 2] * 1000 / iterations).toStringAsFixed(1)}',
  );
  print('Raw elapsed microseconds: $samples');
  run.dispose();
}
