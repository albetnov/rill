# Testing asynchronous Rill behavior

Use controlled `Completer`s and `StreamController`s to make asynchronous ordering deterministic. Cover the outcomes, retained data, concurrency, cancellation, and disposal relevant to the behavior under test. For modifiers, also cover skipped admission, independent bindings, and late completion. For leak investigations, see [lifecycle and leak checks](lifecycle.md).

Run the consumer package's analyzer and tests after implementation changes.
