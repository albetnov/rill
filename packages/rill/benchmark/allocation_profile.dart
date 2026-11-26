// Run with: dart --observe=0 run benchmark/allocation_profile.dart
// Allocation deltas require the Dart VM service and are specific to this SDK.
import 'dart:developer' as developer;
import 'dart:io';

import 'package:rill/rill.dart';
import 'package:vm_service/vm_service.dart' show ClassHeapStats;
import 'package:vm_service/vm_service_io.dart';

const iterations = 10000;

Future<void> main() async {
  final serviceInfo = await developer.Service.getInfo();
  final serverUri = serviceInfo.serverUri;
  if (serverUri == null) {
    throw StateError('Run with --observe to enable the VM service.');
  }
  final serviceUri = serverUri.replace(
    scheme: 'ws',
    path: '${serverUri.path}ws',
  );
  final service = await vmServiceConnectUri('$serviceUri');

  try {
    final vm = await service.getVM();
    final isolateId = vm.isolates!.single.id!;
    await service.getAllocationProfile(isolateId, reset: true, gc: true);

    final handles = <AsyncSource<int>>[];
    for (var i = 0; i < iterations; i++) {
      handles.add(source<int>(() => i));
    }

    final allocated = await service.getAllocationProfile(isolateId);
    for (final handle in handles) {
      handle.dispose();
    }
    handles.clear();
    final afterDispose = await service.getAllocationProfile(
      isolateId,
      gc: true,
    );
    final allocatedByName = <String, ClassHeapStats>{
      for (final stats in allocated.members!)
        if ((stats.instancesAccumulated ?? 0) > 0) stats.classRef!.name!: stats,
    };
    final retainedByName = <String, int>{
      for (final stats in afterDispose.members!)
        if (stats.classRef?.name != null)
          stats.classRef!.name!: stats.instancesCurrent ?? 0,
    };
    final sourceClasses =
        allocatedByName.entries
            .where(
              (entry) => RegExp(r'(Source|Runtime|Handle)').hasMatch(entry.key),
            )
            .toList()
          ..sort(
            (a, b) => (b.value.instancesAccumulated ?? 0).compareTo(
              a.value.instancesAccumulated ?? 0,
            ),
          );

    print('Dart ${Platform.version}');
    print('Source create/dispose iterations: $iterations');
    print('Matching allocated classes since reset: ${sourceClasses.length}');
    for (final entry in sourceClasses) {
      final stats = entry.value;
      print(
        '${entry.key}: allocated=${stats.instancesAccumulated}, '
        'retained_after_gc=${retainedByName[entry.key]}, '
        'bytes_before_release=${stats.bytesCurrent}',
      );
    }
  } finally {
    await service.dispose();
    await developer.Service.controlWebServer(enable: false);
  }
  exit(0);
}
