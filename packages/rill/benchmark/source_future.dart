// Run with: dart run benchmark/source_future.dart
// Measures one-shot synchronous Future-source execution through the public API.
import 'dart:io';

import 'package:rill/rill.dart';

const iterations = 10000;
const rounds = 7;

Future<void> main() async {
  final samples = <int>[];
  for (var round = 0; round < rounds + 1; round++) {
    final watch = Stopwatch()..start();
    for (var i = 0; i < iterations; i++) {
      final value = source<int>(() => i);
      await value.future;
      value.dispose();
    }
    watch.stop();
    if (round > 0) samples.add(watch.elapsedMicroseconds);
  }
  final sorted = [...samples]..sort();
  print('Dart ${Platform.version}');
  print('Synchronous Future-source runs per round: $iterations');
  print(
    'Run ns/op: '
    '${(sorted[sorted.length ~/ 2] * 1000 / iterations).toStringAsFixed(1)}',
  );
  print('Raw elapsed microseconds: $samples');
}
