# Widget testing

Use `WidgetTester` to pump state changes and verify the loading, error, retained-data, and success states relevant to the widget. Cover conditional dependencies and deferred tracking boundaries such as list item builders. Unmount the widget and verify stream cancellation and owned cleanup with counters. Use controlled completions to verify that late results do not update disposed state.

For core Rill test patterns, use the separately installed `rill` skill and follow its testing reference. Run `flutter analyze` and `flutter test` in the consumer package.

Use `package:rill/diagnostics.dart` for passive lifecycle assertions after pumping or unmounting. Diagnostic snapshots do not observe handles or schedule widget rebuilds; continue to verify rendered output through the widget tree and controlled state transitions.
