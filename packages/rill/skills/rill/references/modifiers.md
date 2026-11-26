# Implement a modifier

Read this reference when implementing a custom execution modifier. Ordinary use of built-in modifiers is covered in the main Rill skill.

A `Modifier<I, O>` is reusable policy; `bind` creates independent mutable state for each runtime. Sources use `NoInput` for `I`. Wrap execution with `aroundFuture` or `aroundStream`, use `admit` to allow or skip a run, and use lifecycle hooks for observation and teardown. Call the continuation to execute the wrapped operation; the first modifier in the list is outermost.

```dart
final class CountRuns implements Modifier<String, String> {
  const CountRuns(this.onStartRun);
  final void Function() onStartRun;

  @override
  ModifierBinding<String, String> bind(ModifierContext<String, String> context) =>
      _CountRunsBinding(onStartRun);
}

final class _CountRunsBinding extends ModifierBinding<String, String> {
  _CountRunsBinding(this.onStartRun);
  final void Function() onStartRun;

  @override
  void onStart(RunContext<String> run) => onStartRun();
}
```

Keep timers, subscriptions, leases, and other mutable runtime state in the binding. Release them in `onDispose`; use `run.cancellation` or `ExecutionContext.cancellation` for cooperative waits and cancellation. `ModifierContext` exposes a nontracking snapshot, observation status, `retain()`, and supported refresh or concurrency capabilities. Release every acquired lease. A request skipped at admission does not reach `onStart` or the executor, so cover that path when defining your modifier's state transitions.

Verify independent bindings, terminal outcomes, cancellation, skipped admission, and cleanup, including late completion. See [testing](testing.md) for controlled async test patterns.
