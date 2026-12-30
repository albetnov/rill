# Rill

Rill is a signal-backed asynchronous state library for Dart. It builds on
[Alien Signals](https://pub.dev/packages/alien_signals) and keeps asynchronous
state in the same reactive graph as signals, computed values, and effects.

The pure Dart core currently provides standalone Future and Stream sources,
explicit actions, typed resources, and a public modifier and affect system. The
implementation lives in [`packages/rill`](packages/rill). Flutter bindings,
tracked widgets, and a `ValueListenable` adapter are available in
[`packages/rill_flutter`](packages/rill_flutter).

## Available now

The current package includes:

- Lazy Future and Stream sources with reactive dependency tracking.
- Explicit async actions with FIFO execution by default.
- Typed resources grouping one source with a record of actions, each bound to a
  required affect.
- Equality-keyed Future, Stream, and resource families with lazy lookup,
  retention-aware eviction, and explicit teardown.
- Non-optimistic `revalidate`, `reconcile`, and `unchanged` affect strategies.
- Optimistic updates with selective rollback and concurrent mutation handling.
- Immutable state snapshots and captured run outcomes.
- Typed middleware, admission, lifecycle hooks, and cooperative cancellation.
- Retry, timeout, stream timeout, debounce, concurrency, and runtime retention
  modifiers.
- Prepared sources that capture reactive inputs and a stable key before
  execution is admitted.
- Flutter `TrackedWidget`, `TrackedStatefulWidget`, `TrackedBuilder`, and
  lazy source `ValueListenable` adapters.

## Flutter package

The Flutter package requires Dart `^3.13.7` and Flutter `>=3.47.9`.
See [`packages/rill_flutter/README.md`](packages/rill_flutter/README.md) for
tracked build usage and the adapter lifecycle.

## Getting started

The core package requires Dart `^3.13.7`. Install it from pub.dev:

```sh
dart pub add rill
```

For Flutter applications, add the bindings package:

```sh
flutter pub add rill_flutter
```

The repository is a Dart pub workspace monorepo. Resolve all workspace
packages from the repository root:

```sh
dart pub get
```

For a local checkout, a consumer can also use a path dependency:

```yaml
dependencies:
  rill:
    path: ../rill/packages/rill
```

## Usage

### Future source

Sources are lazy. Use `future` for a one-shot result, or read the source inside
a reactive effect to keep its state current as dependencies change.

```dart
import 'package:rill/rill.dart';

final answer = source<int>(() async => 42);

Future<void> main() async {
  final value = await answer.future;
  print(value); // 42
  answer.dispose();
}
```

`AsyncSource.call()` returns the current `AsyncState<T>` and tracks access;
`peek()` reads a snapshot without tracking or activating the source. Use
`refresh()` to explicitly run it again and receive a `RunOutcome<T>`, or
`invalidate()` to mark an observed source stale.

### Stream source

```dart
final events = source.stream<int>(() => eventStream);

final stop = effect(() {
  final state = events();
  if (state.hasData) print(state.data);
});
```

The source shares one active subscription across its observers and cancels it
when the runtime is released. Stop the effect and call `events.dispose()` when
the handle is no longer needed.

### Actions

Actions run only when explicitly invoked. `run()` returns a captured outcome,
so operation errors are represented as `RunFailure` rather than thrown from
the returned future.

```dart
final save = action<String, String>(
  (text) async => 'Saved: $text',
  modifiers: <Modifier<String, String>>[
    withRetry<String, String>(maxAttempts: 3),
  ],
);

final outcome = await save.run('draft');
switch (outcome) {
  case RunSuccess<String>(:final value):
    print(value);
  case RunFailure<String>(:final error):
    print('Save failed: $error');
  default:
    print('Save did not run');
}
save.dispose();
```

### Resources and affects

A resource groups a source with a record of typed actions. Every action binding
requires an affect, so the source update policy is explicit:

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
    refreshAfterSave: bind(
      (String value) => value.length,
      affect: revalidate<int, String, int>(),
    ),
  ),
);
```

`unchanged<T, I, O>()` is available when an external reactive source supplies
the authoritative update. Revalidation is lazy for inactive sources and does
not make the action wait for the fetch. A failed refresh does not turn a
successful action into a failure. `Resource` is a grouping value: dispose the
source and each action handle individually, which also allows resources to
share a source safely.

### Modifiers

Pass modifiers to `source`, `source.stream`, or `action` with matching input
and output types. The first listed modifier wraps the later modifiers and the
operation. Available factories are:

| Modifier | Applies to | Behavior |
| --- | --- | --- |
| `withRetry<I, O>(...)` | Future and Stream sources, actions | Retry failed executions with a bounded attempt count. |
| `withTimeout<I, O>(duration)` | Future sources, actions | Set a deadline for the wrapped Future execution. |
| `withStreamTimeout<I, O>(duration)` | Stream sources | Fail if the stream is idle before its first event or between events. |
| `withDebounce<I, O>(duration)` | Actions and prepared sources | Wait for a quiet period before admitting pending work. |
| `withConcurrency<I, O>(mode)` | Actions | Choose `sequential`, `parallel`, `droppable`, or `restartable` scheduling. |
| `keepAlive<I, O>()` | Sources and actions | Retain the runtime until explicit disposal. |
| `keepAliveFor<I, O>(duration)` | Sources and actions | Retain the runtime for a period after its last observer leaves. |

Prepared sources defer their execution callback until middleware admits a run.
This enables prepared-key caching or debouncing while keeping reactive input
discovery tracked:

```dart
final selectedId = signal('item-1');
final item = source.prepared<String, Item>(() {
  final id = selectedId();
  return PreparedSource<String, Item>(
    key: id,
    execute: () => repository.load(id),
  );
}, modifiers: <Modifier<NoInput, Item>>[
  withDebounce<NoInput, Item>(const Duration(milliseconds: 200)),
]);
```

For custom behavior, implement `Modifier<I, O>` and return a per-runtime
`ModifierBinding<I, O>`. Bindings can observe lifecycle events, admit or skip a
run, wrap Future/Stream execution, and use `ModifierContext` capabilities such
as `retain()` and source `requestRefresh()`.

## Development

This repository uses a Dart pub workspace. Resolve dependencies once from the
repository root with `dart pub get` (or `flutter pub get` when the Flutter SDK
is available), then run checks in the relevant package.

Run formatting, static analysis, and tests for the core package with:

```sh
dart format packages/rill/lib packages/rill/test
dart analyze packages/rill
cd packages/rill && dart test
```

An external consumer example is maintained at
[`packages/rill_consumer_test`](packages/rill_consumer_test). See the package
README for API details. Contributions should include deterministic tests for
behavior changes.

Run Flutter integration verification from `packages/rill_flutter`:

```sh
dart format lib test example/lib
flutter analyze
flutter test
```

Validate both publishable packages with `scripts/publish.sh` (dry run by
default), or publish them in dependency order (`rill`, then `rill_flutter`):

```sh
scripts/publish.sh
scripts/publish.sh --publish
```
