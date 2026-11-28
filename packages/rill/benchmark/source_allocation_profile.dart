// Run with: dart --observe=0 run benchmark/source_allocation_profile.dart
// Profiles allocations from one-shot synchronous Future-source runs.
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
  try {
    final isolateId = (await service.getVM()).isolates!.single.id!;
    await service.getAllocationProfile(isolateId, reset: true, gc: true);
    for (var i = 0; i < iterations; i++) {
      final value = source<int>(() => i);
      await value.future;
      value.dispose();
    }
    final profile = await service.getAllocationProfile(isolateId);
    final classes =
        profile.members!
            .where((stats) => (stats.instancesAccumulated ?? 0) > 0)
            .toList()
          ..sort(
            (a, b) => (b.bytesCurrent ?? 0).compareTo(a.bytesCurrent ?? 0),
          );
    print('Dart ${Platform.version}');
    print('Synchronous Future-source runs: $iterations');
    for (final ClassHeapStats stats in classes.take(30)) {
      print(
        '${stats.classRef!.name}: '
        'allocated=${stats.instancesAccumulated}, '
        'bytes=${stats.bytesCurrent}',
      );
    }
  } finally {
    await service.dispose();
    await developer.Service.controlWebServer(enable: false);
  }
  exit(0);
}
