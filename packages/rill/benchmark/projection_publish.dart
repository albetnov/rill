// Run with: dart run benchmark/projection_publish.dart
// Measures projection replay and stream confirmation publication locally.
import 'dart:async';
import 'dart:io';

import 'package:rill/rill.dart';

const iterations = 20000;
const rounds = 7;

Future<void> main() async {
  final controller = StreamController<int>.broadcast(sync: true);
  final value = source.stream<int>(() => controller.stream);
  final stop = effect(() => value());
  await Future<void>.delayed(Duration.zero);
  controller.add(0);

  final samples = <int>[];
  for (var round = 0; round < rounds + 1; round++) {
    final watch = Stopwatch()..start();
    for (var i = 0; i < iterations; i++) {
      final layer = value.affectSource.project<int>(
        i,
        (current, input) => current + input,
        confirms: (authoritative, input) => authoritative == input,
      );
      layer.succeeded();
      controller.add(i);
    }
    watch.stop();
    if (round > 0) samples.add(watch.elapsedMicroseconds);
  }

  final sorted = [...samples]..sort();
  print('Dart ${Platform.version}');
  print('Iterations per round: $iterations; measured rounds: $rounds');
  print(
    'Projection + confirmation ns/op: '
    '${(sorted[sorted.length ~/ 2] * 1000 / iterations).toStringAsFixed(1)}',
  );
  print('Raw elapsed microseconds: $samples');
  stop();
  await controller.close();
  value.dispose();
}
