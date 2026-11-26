# Testing asynchronous Rill behavior

Use controlled `Completer`s and `StreamController`s to make asynchronous ordering deterministic. Cover the outcomes, retained data, concurrency, cancellation, and disposal relevant to the behavior under test. For modifiers, also cover skipped admission, independent bindings, and late completion. For leak investigations, see [lifecycle and leak checks](lifecycle.md).

Run the consumer package's analyzer and tests after implementation changes.

Use `package:rill/diagnostics.dart` when a test needs to assert lifecycle details that are otherwise only inferred from loader calls or stream events. `inspect` and `inspectFamily` return point-in-time snapshots; they do not establish reactive dependencies, activate runtimes, acquire leases, or extend family TTLs. Test the values before and after controlled transitions, and keep ordinary state assertions on the public source/action APIs.
