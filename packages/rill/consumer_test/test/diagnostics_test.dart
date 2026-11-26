import 'package:rill/diagnostics.dart';
import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test('consumer can inspect handles and family aggregates', () {
    final value = source<int>(() => 1);
    final family = source.family<int, int>((key) => key);

    expect(inspect(value), isA<SourceDiagnostics>());
    expect((inspect(value) as SourceDiagnostics).status, RuntimeStatus.dormant);
    expect(inspectFamily(family).residentEntryCount, 0);
    final entry = family(1);
    expect(inspectFamily(family).residentEntryCount, 1);
    expect((inspect(entry) as SourceDiagnostics).status, RuntimeStatus.dormant);

    value.dispose();
    family.dispose();
  });
}
