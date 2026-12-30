# rill_flutter

## Agent skills

| Skill | Purpose |
| --- | --- |
| [`rill-flutter-integration`](skills/rill-flutter-integration/SKILL.md) | Integrate Rill state into Flutter. |

Flutter bindings for [`rill`](../rill/README.md). Async state remains in the
same Alien Signals graph used by pure Dart consumers; Flutter Elements track
synchronous reads during `build` and schedule normal framework rebuilds.
The Alien Signals subscriber and Element hooks live behind private tracker and
Element implementations. Reactive notifications never invoke `build` directly;
Flutter schedules the next build. Dependencies are recollected on each build,
kept during temporary Element deactivation, and released on unmount. A throwing
build still restores the previous reactive tracking context.

The package requires Dart `^3.13.7` and Flutter `>=3.47.9`. The widget suite
has been run on Flutter 3.47.9 on Linux. Other Flutter SDK versions and target
platforms have not been verified.

Alien Signals is constrained to `^2.5.0`; version 2.5.0 is the tested release.
The integration regression suite runs in `flutter test` and CI runs it whenever
the core or Flutter package changes, including dependency constraint updates.

## Install

Add the Flutter bindings to your project:

```sh
flutter pub add rill_flutter
```

Or add it to `pubspec.yaml`:

```yaml
dependencies:
  rill_flutter: ^0.1.1
```

```dart
class ProfileView extends TrackedWidget {
  const ProfileView({super.key});

  @override
  Widget build(BuildContext context) {
    final state = profileSource();
    if (state.isLoading) return const CircularProgressIndicator();
    if (state.isError) return Text('Load failed: ${state.error}');
    return Text(state.data?.name ?? 'No profile');
  }
}

class CartView extends TrackedStatefulWidget {
  const CartView({super.key});

  @override
  State<CartView> createState() => _CartViewState();
}

class _CartViewState extends State<CartView> with TickerProviderStateMixin {
  @override
  Widget build(BuildContext context) => TrackedBuilder(
        builder: (_) => Text('${cartSource().data?.length ?? 0} items'),
      );
}
```

Use `TrackedBuilder(builder: WidgetBuilder)` to track one subtree, or
`TrackedBuilder.child(child: ..., builder: TransitionBuilder)` to preserve a
static child. Reads deferred to callbacks such as `ListView.itemBuilder` are
outside the parent tracking boundary; wrap a callback-produced subtree in its
own tracked widget if it reads reactive values.

`asValueListenable()` returns a stable adapter per source or action handle.
The adapter starts observing when its first listener is added and releases
observation after the last listener is removed. Observing an action never runs
it. Reading `.value` without listeners returns its most recently observed
snapshot; the adapter itself has no separate dispose requirement.
