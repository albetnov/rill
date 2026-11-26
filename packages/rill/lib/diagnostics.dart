/// Read-only snapshots of Rill runtime and family lifecycle state.
library;

import 'src/async_action.dart';
import 'src/async_source.dart';
import 'src/diagnostic_types.dart';

export 'src/diagnostic_types.dart';

/// Returns an immutable, non-reactive snapshot of a source or action handle.
///
/// This function does not activate, observe, retain, or schedule work for the
/// handle. The returned object contains copied values and does not retain the
/// handle. Throws an [ArgumentError] when [handle] is not a supported Rill
/// source or action.
DiagnosticSnapshot inspect(Object handle) => switch (handle) {
  AsyncSource<Object?> source => sourceDiagnostics(source),
  AsyncAction<Object?, Object?> action => actionDiagnostics(action),
  _ => throw ArgumentError.value(
    handle,
    'handle',
    'Expected an AsyncSource or AsyncAction.',
  ),
};

/// Returns immutable aggregate diagnostics without looking up a family key.
///
/// The snapshot includes resident, active, and retained entry counts. It does
/// not create an entry, change lookup order, or reset any idle eviction timer.
/// Throws an [ArgumentError] when [family] is not a supported Rill family.
FamilyDiagnostics inspectFamily(Object family) => switch (family) {
  SourceFamily<Object?, Object?> sourceFamily => sourceFamilyDiagnostics(
    sourceFamily,
  ),
  ResourceFamily<Object?, Object?, Record> resourceFamily =>
    resourceFamilyDiagnostics(resourceFamily),
  _ => throw ArgumentError.value(
    family,
    'family',
    'Expected a SourceFamily or ResourceFamily.',
  ),
};
