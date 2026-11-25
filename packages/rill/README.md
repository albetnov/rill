# Rill

Signal-backed asynchronous state foundations for Dart. The current package
re-exports Alien Signals and provides immutable `AsyncState` and `RunOutcome`
types. Source/action factories are planned for later phases.

## Example

Run the complete public API example from this package directory:

```sh
dart run example/rill_example.dart
```

The example demonstrates reactive signals, computed values, effects and
batching, nullable async data and refresh/error transitions, and success,
failure, cancellation and skipped run outcomes.
