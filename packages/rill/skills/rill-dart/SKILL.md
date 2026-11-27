---
name: rill-dart
description: Use when integrating Rill async state in Dart, choosing primitives, consuming sources or actions, or grouping related state in resources. For implementing modifiers, optimistic reconciliation details, lifecycle leak investigations, or async testing strategy, read the matching reference in references/.
---

# Rill

Import `package:rill/rill.dart`. It also exports Alien Signals primitives. Declare handles outside reactive callbacks so rebuilds and effects reuse them; dispose handles when their owner ends.

## Choose a primitive

Start with the kind of state or work you need:

| Requirement | Use |
|---|---|
| Synchronous mutable state | `signal` |
| Synchronous derived state | `computed` |
| Asynchronous data | `source` |
| Continuous asynchronous data | `source.stream` |
| Dependency-aware caching or source debounce | `source.prepared` |
| Independent asynchronous operation | `action` |
| Related data and mutations | `resource` |
| Independent state per parameter | `source.family` or `resource.family` |
| Custom execution behaviour | `Modifier` |

## Read async data

```dart
final profile = source<String>(() async => 'Ada');
final stop = effect(() {
  final state = profile();
  if (state.isLoading) {
    print('Loading');
  } else if (state.isError) {
    print('Error: ${state.error}');
  } else if (state.hasData) {
    print(state.data);
  }
});
// At teardown:
stop();
profile.dispose();
```

`source<T>(loader)` is lazy; a tracked `profile()` read activates it. `peek()` and handle getters read the current snapshot without tracking or activation. For reactive UI, read the `AsyncState` through `profile()` and use its getters; use `profile.data`, `profile.isPending`, and related handle getters only for passive inspection. The source and action handles expose `data`, `error`, `hasData`, `hasError`, `isLoading`, `isPending`, `isIdle`, `isSuccess`, and `pendingCount`. Sources also expose `isRefreshing` and `isOptimistic`. `isLoading` means work is pending before the first value; `isPending` includes pending work while retaining prior data, such as a refresh. `pendingCount` reports queued/executing action invocations and is zero or one for a source run. `hasData` distinguishes absent data from a successful nullable null. A refresh error can coexist with retained data, so choose UI precedence deliberately.

Read reactive inputs synchronously in a loader so they can be tracked; capture values needed after an `await` before the await. For dependency-aware caching or source debounce, prepare a stable key and executor together:

```dart
final query = signal('');
final repository = SearchRepository();

final results = source.prepared<String, List<Result>>(
  () {
    final term = query();

    return PreparedSource<String, List<Result>>(
      key: term,
      execute: () => repository.search(term),
    );
  },
  modifiers: <Modifier<NoInput, List<Result>>>[
    withDebounce<NoInput, List<Result>>(
      const Duration(milliseconds: 300),
    ),
  ],
);
```

Read reactive dependencies during preparation. Executors must use captured parameter snapshots rather than rereading signals. The prepared key and captured executor stay associated with the same logical run. Use `peek()` for diagnostics or event-time snapshots, not for a UI that must rebuild. Avoid triggering `refresh()` on every build: observation already starts a lazy source, while refresh requests another run.

## Run operations and update a source

```dart
final counter = resource(
  source: source<int>(() => 10),
  actions: (bind) => (
    increment: bind(
      (int amount) async => amount,
      affect: reconcile<int, int, int>((current, amount) => current + amount),
    ),
  ),
);
await counter.source.future;
final outcome = await counter.actions.increment.run(1);
switch (outcome) {
  case RunSuccess<int>(:final value): print(value);
  case RunFailure<int>(:final error): print(error);
  case RunCancelled<int>(): print('Cancelled');
  case RunSkipped<int>(): print('Skipped');
}
counter.actions.increment.dispose();
counter.source.dispose();
```

For an independent operation use `action<I, O>((input) async => result)` and call `run(input)`. Reading an action observes its state without running it. Action handle getters are passive snapshots; use `action()` inside a tracked computation when changes should be observed. Actions execute FIFO by default. A resource groups a source with typed actions; each bound action requires an affect. Use `revalidate<T, I, O>()` to refresh after success, `reconcile<T, I, O>(update)` to apply the result to existing data, or `unchanged<T, I, O>()` when updates arrive externally. Revalidation is lazy for inactive sources and does not delay the action result. A resource is not a lifecycle owner: dispose its source and actions individually, accounting for shared handles.

Use `optimistic<T, I, O>(project, confirms: ..., reconcile: ...)` for an immediate projection. Concurrent projections rebase over authoritative data; a failed run removes its own projection. Select a reconciliation strategy for the source type and treat timeouts as uncertain outcomes. Read [optimistic state and reconciliation](references/optimistic-state.md) for the required Future, Stream, and timeout strategies.

## Keys and execution policy

Use `source.family<K, T>((key) => ...)` or `source.streamFamily<K, T>((key) => ...)` for equality-keyed handles; `source.prepared` and `source.streamPrepared` capture reactive inputs and a stable key before admission. Equal stable keys share a resident entry. Families default to a 30-second idle TTL and 64 dormant entries. Observers, leases, and pending action work retain entries. Dispose the family when its owner ends. After eviction reacquire the key: the old handle is terminal, though `peek()` remains available.

Use `resource.family` when each key needs its own related source and actions:

```dart
final todos = resource.family<int, List<Todo>, ({AsyncAction<Todo, Todo> add})>(
  (listId) => resource(
    source: source(() => repository.loadTodos(listId)),
    actions: (bind) => (
      add: bind<Todo, Todo>(
        repository.addTodo,
        affect: revalidate<List<Todo>, Todo, Todo>(),
      ),
    ),
  ),
);

final inbox = todos(1);
```

Pass `modifiers` when creating a handle: `withRetry` for bounded retry, `withTimeout` for Future deadlines, `withStreamTimeout` for stream idle deadlines, `withDebounce` for pending actions or prepared sources, and `withConcurrency` for sequential, parallel, droppable, or restartable actions. The first modifier is outermost. `keepAlive` and `keepAliveFor` control retention. Choose policy according to whether duplicate, overlapping, or late work is acceptable. Read [modifier implementation](references/modifiers.md) only when implementing a custom modifier.

For example, a typed action can limit retry to transient failures and drop overlapping requests:

```dart
final save = action<String, String>(
  (input) async => input,
  modifiers: <Modifier<String, String>>[
    withConcurrency<String, String>(ConcurrencyMode.droppable),
    withRetry<String, String>(
      maxAttempts: 2,
      retryIf: (error) => error is TemporaryServiceException,
    ),
    withTimeout<String, String>(const Duration(seconds: 5)),
  ],
);
// When its owner ends:
save.dispose();
```

`maxAttempts` includes the first attempt. Retrying a mutation can duplicate external side effects; use retries only when the operation is safe to repeat. A Future timeout is cooperative: it stops waiting and cancels the execution scope, but cannot force an external operation to stop. Stream timeout measures silence before the first event or between events. Debounce supersedes pending requests; it does not undo an operation already performed. `droppable` skips requests while busy, `restartable` cancels prior work cooperatively, and `parallel` allows overlap. Handle skipped and cancelled outcomes; do not assume cancellation reverses server-side work. Retry does not retry `TimeoutException` from Future execution.

## Ownership

The owner that creates a standalone source, action, family, effect, subscription, or lease must end its lifetime. Stop effects, release leases, cancel subscriptions, dispose owned handles and families, and close owned stream controllers. Shared handles belong to their shared owner. Resource families own their entries; standalone resources merely group handles. `keepAlive()` retains a runtime until explicit disposal; `keepAliveFor()` retains it temporarily after the last observer leaves.

Runtime disposal and terminal family eviction differ: disposing a standalone source or action tears down its current runtime and resets its state, so a later tracked read or run can activate it again. Eviction terminally invalidates a family entry; its old handles cannot be used for new tracked reads or executions, and callers reacquire the key through the family. Inert `peek()` remains available on an evicted source handle.

For detailed leak investigation, read [lifecycle and leak checks](references/lifecycle.md). For deterministic asynchronous test strategy, read [testing](references/testing.md).

## Inspect diagnostics

Import `package:rill/diagnostics.dart` when a consumer needs a point-in-time view of runtime or family lifecycle. `inspect(handle)` returns a typed immutable snapshot for sources and actions; `inspectFamily(family)` reports aggregate resident, active, and retained entry counts. These calls do not activate, observe, retain, or refresh idle lifetimes. Treat snapshots as values that can become stale immediately; they are not reactive state and must not drive UI updates. Use the [testing reference](references/testing.md) for behavioral assertions.
