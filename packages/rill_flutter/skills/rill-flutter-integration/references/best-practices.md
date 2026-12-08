# Rill Flutter best practices

## Design a feature

Start with ownership and data flow: decide which state belongs to a screen, a reusable feature, or a longer-lived shared owner; pass handles or feature objects to consumers using the application's composition approach. Use the core skill's best practices for source, action, resource, family, and disposal decisions. Keep asynchronous work and mutation policy in those owners; let widgets render snapshots and invoke actions in response to events.

Draw tracked boundaries around the UI that reads each dependency, then check whether the handle outlives those consumers as intended. A screen may own a handle in `State`, while smaller tracked children consume it; those children release observation on unmount and the owner disposes the handle. For navigation or changing parameters, decide whether state should be shared, retained, or reacquired by key. Avoid creating a new source or action inside `build`, and avoid having each child dispose a shared handle.

Design loading, retained data, refresh, error, and action feedback together with the feature's data contract. After an awaited action, check `mounted` before using `context` or calling `setState`. Test the feature's visible states, independent updates, parameter changes, and teardown with controlled async work; profile representative interactions before adding complexity solely to reduce rebuilds.

## Choose a boundary

- Use `TrackedWidget` when a stateless widget's build naturally renders reactive state. Extract one when the region has a meaningful name, reusable behavior, or a distinct responsibility.
- Use `TrackedStatefulWidget` when that widget needs ordinary `State` lifecycle, local mutable state, controllers, or mixins and its build reads reactive values. Dispose widget-owned handles and controllers in `State.dispose`.
- Use `TrackedBuilder` for a focused reactive region inside an existing widget, including an ordinary `StatefulWidget`; it avoids changing the enclosing widget's base class. Use `TrackedBuilder.child` when the builder can reuse a subtree that does not depend on its reactive reads.
- Split a boundary when independent regions read different dependencies, a deferred callback needs its own tracking, or separating a meaningful UI component improves clarity. Keep a single boundary when the region changes together and splitting adds complexity without a demonstrated benefit. A new widget or builder is not a guarantee against normal Flutter parent rebuilds.

Keep sources, actions, families, and computed values in a suitable owner rather than creating them on every build. When widget parameters change, update an owned handle's lifecycle or select a family entry using the current stable key. Use `handle()` for displayed reactive state; handle getters and `peek()` are passive. Select loading, refresh, error, and retained-data presentation deliberately. The main skill covers ownership and cleanup.

## Place tracking boundaries

Each `TrackedWidget`, `TrackedStatefulWidget`, or `TrackedBuilder` tracks synchronous reactive reads in its own build. A change can schedule that boundary; normal Flutter rebuilds from parents or inherited dependencies can also rebuild it. Read each changing value as close as practical to the UI that needs it. Split expensive or independently changing regions when measurement shows value, rather than wrapping every widget.

```dart
Column(
  children: [
    const Text('Orders'),
    TrackedBuilder(
      builder: (_) => orders().isLoading
          ? const CircularProgressIndicator()
          : const SizedBox.shrink(),
    ),
    TrackedBuilder.child(
      child: const Icon(Icons.shopping_cart),
      builder: (_, child) => Row(
        children: [child!, Text('${cartCount()}')],
      ),
    ),
  ],
)
```

Here `orders` is an `AsyncSource`, and `cartCount` is an independently owned signal or computed value. The second builder preserves its static child when that builder rebuilds. A parent rebuild can still update either builder. Source states are snapshots: reading one field from `orders()` still tracks the source state, including changes to other fields.

Reads in a deferred callback such as `ListView.builder`'s `itemBuilder` are outside the parent's tracking boundary. Put a tracked boundary inside the callback for reactive row reads; capture the item identity there, and use stable keys when Flutter needs to preserve row state across reorderings. A parent tracking a list can rebuild when the list changes, while separately tracked rows can respond to their own state. Normal list layout and parent updates still apply.

```dart
ListView.builder(
  itemCount: itemIds.length,
  itemBuilder: (_, index) {
    final id = itemIds[index];
    return TrackedBuilder(
      key: ValueKey(id),
      builder: (_) => Text(itemNames[id]!()),
    );
  },
)
```

Here `itemIds` is the list supplied to this widget and `itemNames` maps IDs to independently owned signals. Ensure the map contains each ID and arrange a parent rebuild when membership changes. Event handlers also run outside build tracking; use a tracked read in the rendering boundary for state that must update the UI. Conditional reads are recollected on the next build. `peek()` and handle getters are passive and will not subscribe the UI.

## Select and measure

When a UI needs only a projection of a frequently changing state, consider a stable, owner-managed `computed` that reads the source and exposes that projection. Have the boundary read the computed rather than also reading the full source. With the tested Alien Signals 2.3.5, computed changes are compared by identity: allocating a new list or object on each calculation can propagate updates even if its contents are equal. Choose a suitably stable projection and verify its behavior; do not assume value equality or that a projection prevents parent-driven rebuilds.

Use Flutter's performance tools on a representative device and workload to inspect frame time, build, layout, and paint costs. A rebuild count alone is not a frame-time measurement. Add a focused widget test with counters: pump independent state changes and check the intended boundary updates while an unrelated sibling does not; also verify the rendered result and deferred list callbacks. The [widget testing reference](widget-testing.md) covers deterministic pumps and cleanup. Profile again after a change and retain the simpler design if the optimization does not help.
