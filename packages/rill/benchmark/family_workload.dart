// Run with: dart run benchmark/family_workload.dart
// Mixed hot/cold family lookups with bounded capacity and actual TTL expiry.
import 'dart:io';

import 'package:rill/rill.dart';

const operationsPerBurst = 50000;
const measuredBursts = 7;
const ttl = Duration(milliseconds: 30);

Future<void> main() async {
  final family = source.family<int, int>(
    (key) => key,
    maxEntries: 2048,
    idleTtl: ttl,
  );
  final samples = <int>[];

  for (var burst = 0; burst <= measuredBursts; burst++) {
    final watch = Stopwatch()..start();
    for (var i = 0; i < operationsPerBurst; i++) {
      // 80% of lookups target 32 hot keys; the remainder span 1024 keys.
      final key = i % 5 == 0 ? 32 + (i * 37) % 1024 : (i * 13) % 32;
      family(key);
    }
    watch.stop();
    if (burst > 0) samples.add(watch.elapsedMicroseconds);
    await Future<void>.delayed(ttl + const Duration(milliseconds: 2));
  }

  final sorted = [...samples]..sort();
  final median = sorted[sorted.length ~/ 2] * 1000 / operationsPerBurst;
  print('Dart ${Platform.version}');
  print(
    'Operations per burst: $operationsPerBurst; measured bursts: $measuredBursts',
  );
  print('Access mix: 80% hot (32 keys), 20% cold (1024 keys)');
  print('Capacity: 2048; idle TTL: ${ttl.inMilliseconds} ms');
  print('Median lookup ns/op: ${median.toStringAsFixed(1)}');
  print('Raw burst microseconds: $samples');
  family.dispose();
}
