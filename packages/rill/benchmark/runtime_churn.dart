// Run with: dart run benchmark/runtime_churn.dart
// This measures local construction/disposal costs; it is not a cross-library
// comparison and makes no performance claim.
import 'dart:io';

import 'package:rill/rill.dart';

const iterations = 100000;
const rounds = 7;

void main() {
  final baseline = _measure('baseline: Map lookup by equal integer key', () {
    final map = <int, int>{0: 0};
    for (var i = 0; i < iterations; i++) {
      map[i % 1];
    }
  });
  final sourceChurn = _measure('Rill: construct and dispose cold source', () {
    for (var i = 0; i < iterations; i++) {
      source<int>(() => i).dispose();
    }
  });
  final familyLookup = _measure('Rill: repeated family lookup (equal key)', () {
    final family = source.family<int, int>((key) => key);
    for (var i = 0; i < iterations; i++) {
      family(i % 1)();
    }
    family.dispose();
  });
  final familyColdLookup = _measure(
    'Rill: family lookup without tracked read (equal key)',
    () {
      final family = source.family<int, int>((key) => key);
      for (var i = 0; i < iterations; i++) {
        family(i % 1);
      }
      family.dispose();
    },
  );

  print('Dart ${Platform.version}');
  print('Iterations per round: $iterations; rounds: $rounds');
  print('Baseline ns/op: ${_nsPerOperation(baseline).toStringAsFixed(1)}');
  print(
    'Source churn ns/op: ${_nsPerOperation(sourceChurn).toStringAsFixed(1)}',
  );
  print(
    'Family lookup + read ns/op: ${_nsPerOperation(familyLookup).toStringAsFixed(1)}',
  );
  print(
    'Family lookup only ns/op: ${_nsPerOperation(familyColdLookup).toStringAsFixed(1)}',
  );
  print('Raw elapsed microseconds:');
  print('  baseline: $baseline');
  print('  source churn: $sourceChurn');
  print('  family lookup: $familyLookup');
  print('  family lookup only: $familyColdLookup');
}

List<int> _measure(String name, void Function() operation) {
  // Warm up JIT before collecting samples.
  operation();
  final samples = <int>[];
  for (var round = 0; round < rounds; round++) {
    final watch = Stopwatch()..start();
    operation();
    samples.add(watch.elapsedMicroseconds);
  }
  print(name);
  return samples;
}

double _nsPerOperation(List<int> samples) {
  final sorted = [...samples]..sort();
  return sorted[sorted.length ~/ 2] * 1000 / iterations;
}
