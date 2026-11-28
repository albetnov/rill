// Run with: dart run benchmark/activation.dart
// Measures observed source activation through deferred runtime disposal.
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
      final stop = effect(() => value());
      await Future<void>.delayed(Duration.zero);
      stop();
      await Future<void>.delayed(Duration.zero);
    }
    watch.stop();
    if (round > 0) samples.add(watch.elapsedMicroseconds);
  }

  final sorted = [...samples]..sort();
  print('Dart ${Platform.version}');
  print('Observed create/activate/dispose iterations: $iterations');
  print(
    'Lifecycle ns/op: '
    '${(sorted[sorted.length ~/ 2] * 1000 / iterations).toStringAsFixed(1)}',
  );
  print('Raw elapsed microseconds: $samples');
}
