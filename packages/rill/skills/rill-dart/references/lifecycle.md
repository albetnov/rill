# Lifecycle and leak checks

Read this reference when investigating retained runtimes, subscriptions, or memory growth. For ordinary ownership rules, see the main Rill skill.

The owner that creates a standalone source, action, family, effect, subscription, or lease must end its lifetime. Stop effects, release leases, cancel subscriptions, dispose standalone handles and families, and close owned stream controllers. Dispose shared handles only when their shared owner ends, not when one consumer leaves. Resource families own their entries; disposing the family tears down its children. Standalone resources merely group handles. `keepAlive()` retains a runtime until explicit disposal; `keepAliveFor()` retains it temporarily after the last observer leaves. With keyed families, account for retained entries separately from dormant-entry bounds.

To investigate leaks, repeatedly mount and unmount consumers or subscribe and unsubscribe. Assert stream cancellation, effect/listener cleanup, modifier `onDispose`, and absence of late state publications with counters and controlled completions. Check retained objects with the Dart VM profiler when growth is suspected; account for garbage collection and intentional caches before drawing conclusions. Do not use immediate garbage collection as a deterministic test expectation.
