// Run with: dart run benchmark/family_expiry_scale.dart
// Measures shared-timer expiry callback cost at increasing resident capacities.
import 'dart:async';
import 'dart:io';

import 'package:rill/rill.dart';

const ttl = Duration(milliseconds: 20);
const capacities = <int>[64, 512, 2048, 8192];
const rounds = 5;

Future<void> main() async {
  print('Dart ${Platform.version}; TTL ${ttl.inMilliseconds} ms');
  for (final capacity in capacities) {
    final samples = <int>[];
    for (var round = 0; round < rounds + 1; round++) {
      var callbackMicros = 0;
      final family = source.family<int, int>(
        (key) => key,
        maxEntries: capacity,
        idleTtl: ttl,
      );
      final zone = Zone.current.fork(
        specification: ZoneSpecification(
          createTimer: (self, parent, zone, duration, callback) {
            return parent.createTimer(zone, duration, () {
              if (duration <= ttl) {
                final watch = Stopwatch()..start();
                callback();
                watch.stop();
                callbackMicros += watch.elapsedMicroseconds;
              } else {
                callback();
              }
            });
          },
        ),
      );
      await zone.run(() async {
        for (var key = 0; key < capacity; key++) {
          family(key);
        }
        while (family.length > 0) {
          await Future<void>.delayed(ttl + const Duration(milliseconds: 2));
        }
      });
      if (round > 0) samples.add(callbackMicros);
      family.dispose();
    }
    samples.sort();
    print(
      'capacity=$capacity expiry_callback_median_us='
      '${samples[samples.length ~/ 2]} samples=$samples',
    );
  }
}
