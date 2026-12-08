---
name: rill-flutter-integration
description: Use when integrating Rill state into Flutter widgets, choosing tracked boundaries, applying best practices, or adapting handles to ValueListenable.
---

# Rill Flutter

Import `package:rill_flutter/rill_flutter.dart`; it exports the core Rill APIs too. Create sources and actions outside `build`, with an owner that disposes them when their lifetime ends.

For core Rill primitive selection, source/action behavior, and resource usage, use the independently installed `rill-dart` skill. For core modifier implementation or leak investigation, follow its pointers to the matching reference. The guidance below applies those APIs to Flutter.

When designing a Rill-backed feature or reviewing widget boundaries, ownership, lists, or rebuilds, read [best practices](references/best-practices.md).

## Track a widget

```dart
import 'package:flutter/material.dart';
import 'package:rill_flutter/rill_flutter.dart';

class ProfileView extends TrackedStatefulWidget {
  const ProfileView({super.key});

  @override
  State<ProfileView> createState() => _ProfileViewState();
}

class _ProfileViewState extends State<ProfileView> {
  final profile = source<String>(() async => 'Ada');

  @override
  Widget build(BuildContext context) {
    final state = profile();
    if (state.isLoading) return const CircularProgressIndicator();
    if (state.isError) return Text('Load failed: ${state.error}');
    if (!state.hasData) return const Text('No profile');
    return Text(state.data!);
  }

  @override
  void dispose() {
    profile.dispose();
    super.dispose();
  }
}
```

`TrackedWidget` tracks a stateless widget's synchronous build reads; `TrackedStatefulWidget` does the same for `State.build`. Flutter schedules rebuilds when dependencies change. Dependencies are recollected on each build and released on unmount. Read state with `profile()` for reactive rendering; handle convenience getters are passive snapshots and do not subscribe the widget. See the `rill-dart` skill for the getter list and status semantics. Loading, error, and retained data can coexist during refresh, so choose display precedence for the product; `hasData` distinguishes absent data from a successful null.

Use `TrackedBuilder(builder: (context) => ...)` for a small reactive part of an existing widget without refactoring the whole widget. Use `TrackedBuilder.child(child: ..., builder: (context, child) => ...)` to preserve a static child. A `TrackedWidget` subscribes its build boundary to every signal read synchronously during that build: any of those changes can schedule that boundary to rebuild. Choose a smaller builder or extract a tracked widget when only a small region needs updates; don't read unrelated signals at a broad boundary. Normal Flutter parent rebuilds can still rebuild children.

Deferred callbacks such as `ListView.itemBuilder` run outside their parent's tracking boundary: wrap the callback-produced subtree in its own tracked widget or builder when it reads signals. Reads in event handlers are likewise outside the build's dependency collection. Conditional build reads change the dependencies on the next build. `peek()` is untracked, so use `handle()` for state that must cause rebuilds.

## Use Rill in Flutter

Use a `source` for a Future-backed read, `source.stream` for a stream, and a keyed family for reusable per-key state. A tracked read activates the source; use `refresh()` for an explicit retry and `invalidate()` to mark it stale. Call an `action` from a user event. For a related source and mutations, group them in a `resource` and select `revalidate`, `reconcile`, `unchanged`, or `optimistic` according to how the mutation updates the source. Render `isRefreshing` and retained data deliberately instead of assuming loading, data, and errors are mutually exclusive.

Keep handles in a longer-lived owner or a `State` field, not as local variables created on every build. A widget-owned handle is disposed in `State.dispose`; a handle supplied by a parent or shared service is disposed by that owner, not by every consumer. Dispose standalone resource actions and source separately; dispose an owned family when its owner ends. For a `State` whose source depends on widget parameters, update ownership when parameters change, such as in `didUpdateWidget`, or select a family entry by the current stable key. After awaiting an action, check `mounted` before using `context` or calling `setState`.

Unmounting a tracked widget releases its observation, but does not dispose a shared handle. Explicitly dispose widget-owned handles and stop any manually created effects, subscriptions, controllers, and leases. Keep-alive modifiers deliberately extend runtime retention; pair them with a clear owner and teardown. In widget tests, pump the widget, remove it, and verify stream cancellation and owned cleanup with counters; use controlled completions to check that late results do not update disposed state.

## Actions and adapters

Call `action.run(input)` from an event handler; it returns `RunSuccess`, `RunFailure`, `RunCancelled`, or `RunSkipped`. Reading `action()` tracks action state and does not execute it. To connect an existing handle to a Flutter API requiring `ValueListenable`, use `handle.asValueListenable()` with `ValueListenableBuilder`. The adapter is stable per handle, observes from the first listener until the last is removed, and needs no separate disposal. Without listeners, `.value` is the most recently observed snapshot. Dispose the underlying handle according to its owner's lifetime.

For passive lifecycle inspection, import `package:rill/diagnostics.dart` and use `inspect(handle)` or `inspectFamily(family)`. Diagnostic snapshots do not subscribe widgets or trigger rebuilds; use tracked reads or `ValueListenable` adapters for rendered state.

Write widget tests that pump state changes, verify relevant loading/error/data behavior and deferred tracking boundaries, and unmount to check teardown. Read [widget testing](references/widget-testing.md) for detailed patterns. Run `flutter analyze` and `flutter test` in the consumer package.
