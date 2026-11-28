// Run with: dart --observe=0 run benchmark/action_allocation_profile.dart
// Profiles allocations from sequential synchronous action invocations.
import 'dart:developer' as developer;
import 'dart:io';

import 'package:rill/rill.dart';
import 'package:vm_service/vm_service.dart' show ClassHeapStats;
import 'package:vm_service/vm_service_io.dart';

const iterations = 10000;

Future<void> main() async {
  final serverUri = (await developer.Service.getInfo()).serverUri;
  if (serverUri == null) {
    throw StateError('Run with --observe to enable VM service.');
  }
  final service = await vmServiceConnectUri(
    serverUri.replace(scheme: 'ws', path: '${serverUri.path}ws').toString(),
  );
  final run = action<int, int>((input) => input + 1);
  try {
    final isolateId = (await service.getVM()).isolates!.single.id!;
    await service.getAllocationProfile(isolateId, reset: true, gc: true);
    for (var i = 0; i < iterations; i++) {
      await run.run(i);
    }
    final allocation = await service.getAllocationProfile(isolateId);
    final classes =
        allocation.members!
            .where((stats) => (stats.instancesAccumulated ?? 0) > 0)
            .toList()
          ..sort(
            (a, b) => (b.instancesAccumulated ?? 0).compareTo(
              a.instancesAccumulated ?? 0,
            ),
          );
    print('Dart ${Platform.version}');
    print('Synchronous action runs: $iterations');
    for (final ClassHeapStats stats in classes.take(30)) {
      print(
        '${stats.classRef!.name}: '
        'allocated=${stats.instancesAccumulated}, '
        'bytes=${stats.bytesCurrent}',
      );
    }
  } finally {
    run.dispose();
    await service.dispose();
    await developer.Service.controlWebServer(enable: false);
  }
  exit(0);
}
