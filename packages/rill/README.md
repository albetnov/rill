# Rill

## Agent skills

| Skill | Purpose |
| --- | --- |
| [`rill-dart`](skills/rill-dart/SKILL.md) | Integrate Rill async state in Dart. |

Rill is a signal-backed asynchronous state library for Dart. It re-exports
[Alien Signals](https://pub.dev/packages/alien_signals) so asynchronous state,
signals, computed values, and effects can share one reactive graph.

This package contains the pure Dart core: lazy Future and Stream sources,
explicit async actions, typed resources, immutable state snapshots, and typed
modifier and affect systems.
It is currently unpublished (`publish_to: none`) and requires Dart `^3.13.7`.
Alien Signals is constrained to `>=2.3.5 <2.3.6`; version 2.3.5 is the
integration-tested release. Changes to this dependency run the package and
Flutter integration regression suites in CI.
For the repository overview, see the [root README](../../README.md).

## Add Rill locally

From the repository root:

```sh
cd packages/rill
dart pub get
```

A local consumer can use this package with a path dependency:

```yaml
dependencies:
  rill:
    path: ../packages/rill
```

## Quick start

```dart
import 'package:rill/rill.dart';

Future<void> main() async {
  final answer = source<int>(
    () async => 42,
    modifiers: <Modifier<NoInput, int>>[
      withRetry<NoInput, int>(maxAttempts: 3),
    ],
  );
  print(await answer.future);
  answer.dispose();

  final save = action<String, String>(
    (text) async => 'Saved: $text',
  );
  final outcome = await save.run('draft');
  switch (outcome) {
    case RunSuccess<String>(:final value):
      print(value);
    case RunFailure<String>(:final error):
      print('Failed: $error');
    default:
      print('The run was cancelled or skipped.');
  }
  save.dispose();
}
```

## Sources and actions

- `source<T>(loader)` creates a lazy Future source.
- `source.stream<T>(loader)` creates a lazy Stream source with one shared
  subscription per active runtime.
- `source.family<K, T>(loader)` and `source.streamFamily<K, T>(loader)` create
  equality-keyed Future and Stream families. Family lookups create inert handles;
  equal keys share a handle while its entry is resident.
- `source.prepared<K, T>(prepare)` and
  `source.streamPrepared<K, T>(prepare)` capture reactive inputs and a stable
  key before execution is admitted.
- `action<I, O>(operation)` creates an explicitly invoked action. Actions use
  FIFO scheduling by default; modifiers can select other concurrency modes.

`AsyncSource.call()` reads state reactively. Use `peek()` to read a snapshot
without tracking or activation, `future` for a one-shot result, `refresh()` for
an explicit run with a captured `RunOutcome`, and `invalidate()` to mark an
observed source stale. Sources and actions also expose passive `data`, `error`,
`hasData`, `hasError`, `isLoading`, `isPending`, `isIdle`, `isSuccess`, and
`pendingCount` getters. These read the current snapshot without tracking or
activating the runtime. Sources additionally expose `isRefreshing` and
`isOptimistic`. `pendingCount` is the number of queued or executing action
invocations, and is zero or one for a pending source run. `isLoading` means work
is pending before the first value; `isPending` also includes refreshes and
actions with prior output. `AsyncAction.run(input)` returns a captured
`RunOutcome`; failures are represented as `RunFailure`.

`AsyncState<T>` exposes data, `hasData`, `hasError`, error, activity, optimistic
status, pending count, and derived loading, pending, idle, refreshing, success,
and error status. `hasData` distinguishes no value from a successful nullable
`null`. `RunOutcome<T>` has success, failure, cancellation, and skipped cases.

Families default to a 30-second idle TTL and a 64-entry dormant-entry bound;
both can be configured when declaring a family. A lookup that is never observed
still expires. Active observers, keep-alive leases, and pending action work keep
their key alive; actively retained keys may exceed the dormant-entry bound.
When idle entries fill the bound, the least recently used idle entry is evicted.
`family.evict(key)` and `family.dispose()` provide explicit teardown. Evicted
handles are terminal: `peek()` remains available as an inert snapshot, while
tracked reads, refresh, invalidation, and action execution throw a `StateError`.
Acquire the key again through the family to get its new canonical handle.
Equality keys must have stable `==` and `hashCode` implementations.

## Resources and affects

`resource()` groups one `AsyncSource<T>` with a strongly typed record of
`AsyncAction<I, O>` values. Each action is created through the provided binder
and must declare an `Affect<T, I, O>`:

```dart
final counter = resource(
  source: source<int>(() => 10),
  actions: (bind) => (
    increment: bind(
      (int amount) => amount,
      affect: reconcile<int, int, int>(
        (current, amount) => current + amount,
      ),
    ),
    saveName: bind(
      (String name) => name,
      affect: revalidate<int, String, String>(),
    ),
  ),
);
```

Use `revalidate<T, I, O>()` to refresh the source after successful actions,
`reconcile<T, I, O>(update)` to update its current value from the action result,
or `unchanged<T, I, O>()` when an external reactive source supplies updates.
Revalidation stays lazy when the source is inactive and does not delay the
action result. Refresh errors do not change a successful action outcome.

`Resource` is a lightweight grouping, not a lifecycle owner. Dispose its source
and action handles individually; this lets multiple resources safely share a
source. Custom affects implement `Affect<T, I, O>` and return an
`AffectTransaction<T, I, O>` using only the safe `AffectSource<T>` capabilities.

`resource.family<K, T, A>(create)` groups resources by key and returns the same
resident resource for equal keys. Resource family entries are eviction units:
source and action observers, keep-alive leases, and in-flight actions retain the
entry. Per-key `evict(key)` and family `dispose()` terminally dispose all child
runtimes. Resource family lookups also remain lazy as long as `create` only
declares sources and actions without reading or refreshing them.

`optimistic<T, I, O>(project, confirms: ...)` adds a visible projection after
action admission. Projections replay over each authoritative source value, so
concurrent actions rebase in admission order. Failure removes only its own
projection. Pass `reconcile:` when the action result contains an authoritative
value; otherwise success retains the projection until a later matching Stream
value confirms it. Future refreshes alone do not prove that a specific mutation
was included. A timeout is uncertain: Rill removes that invocation's projection
and requests authoritative revalidation immediately and again if the underlying
Future later settles. The timeout result remains final; the late value is never
published. Sources without a
published base cannot project and request revalidation instead. The library
does not assume server ordering, read-your-writes consistency, or projection
idempotency. Revalidation is best-effort if an operation never settles or
continues externally after its Future completes.

## Modifiers

Modifiers implement `Modifier<I, O>` and create per-runtime
`ModifierBinding<I, O>` instances. Bindings can provide lifecycle hooks,
admission, and Future or Stream middleware. The first modifier in a list is
outermost.

Built-in factories include:

- `withRetry` for bounded Future and Stream retries.
- `withTimeout` for Future deadlines and `withStreamTimeout` for idle Stream
  deadlines.
- `withDebounce` for pending action requests and prepared-source execution.
- `withConcurrency` with `ConcurrencyMode.sequential`, `.parallel`, `.droppable`,
  or `.restartable`.
- `keepAlive` and `keepAliveFor` for runtime retention.

The package also exposes `ModifierContext`, `RunContext`, `ExecutionContext`,
`Admission`, `CancellationScope`, and `RuntimeLease` for custom modifiers.

## Reactive example

Alien Signals APIs are re-exported by `package:rill/rill.dart`:

```dart
final count = signal(1);
final doubled = computed((_) => count() * 2);
final stop = effect(() => print('${count()} → ${doubled()}'));

count.set(2);
stop();
```

Run the complete example with:

```sh
dart run example/rill_example.dart
```

## Development

From this package directory:

```sh
dart format lib test
dart analyze
dart test
```

## Diagnostics

Import `package:rill/diagnostics.dart` to inspect immutable snapshots without
activating, observing, or retaining a handle. Inspection inside a reactive
effect does not establish a dependency. Family inspection reports aggregate
counts without looking up keys or extending their idle lifetime.

```dart
import 'package:rill/diagnostics.dart';

final snapshot = inspect(profile);
if (snapshot case SourceDiagnostics(:final status, :final streamSubscribed)) {
  print('$status; subscribed: $streamSubscribed');
}

final familySnapshot = inspectFamily(users);
print('${familySnapshot.residentEntryCount} resident entries');
```

Snapshots are point-in-time values. Source and action snapshots report runtime
lifecycle, observer, and retention details, plus their operation-specific
counts. Family snapshots report resident, active, and retained entry totals.

The external public API consumer example is in `consumer_test/`.

Run the local runtime-churn benchmark with `dart run benchmark/runtime_churn.dart`.
It reports median elapsed time across seven warmed rounds of 100,000 operations
for cold source construction/disposal and equal-key family lookup, alongside a
plain Dart `Map` lookup baseline. Results depend on the Dart SDK and machine;
this harness is for repeatable local comparisons and does not establish a
cross-library performance claim.
On the recorded Linux x86_64 run with Dart 3.13.7, median results were 4.6
ns/op for `Map` lookup, 642.1 ns/op for cold source construction/disposal, and
2791.5 ns/op for equal-key family lookup plus read. Raw samples and the exact
command are available by rerunning the harness; these figures are a local
reference point, not a release guarantee.

For VM allocation counts and retained instances, run
`dart --observe=0 run benchmark/allocation_profile.dart`. On Dart 3.13.7
Linux x86_64, 10,000 source create/dispose cycles allocated 10,000
`AsyncSource` instances (1,920,000 bytes before release) and 10,000
`RuntimeHandle` instances (1,120,000 bytes before release); after disposal and
VM GC both classes reported zero retained instances. This profile includes
JIT/runtime overhead in other classes and describes one VM/toolchain run, not a
general leak guarantee.

## Flutter integration

Flutter bindings are available in the separate
[`rill_flutter` package](../rill_flutter/README.md). They require Flutter
`>=3.47.9` and use tracked Elements in the same Alien Signals graph. The
integration has been verified on Flutter 3.47.9 on Linux; other Flutter SDKs
and target platforms remain unverified.
