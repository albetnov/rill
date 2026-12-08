# Rill best practices

Choose primitives and ownership to match the data and its lifetime. For the API and examples, see the main skill; use these checks when integrating or reviewing Rill.

## Design state around its owner

For each feature, identify the authoritative data, its consumers, the operations that change it, and how long each must survive. Put repository or service calls in loaders and action operations; expose the resulting handles through a feature owner that consumers can receive using the application's existing composition approach. Rill does not require a global container or a particular dependency-injection framework.

Share a handle when consumers need the same state and lifetime. Keep transient state local when it belongs to one widget or interaction. Use a family when independent parameter values need independent state, with stable keys and a family owner whose lifetime fits its consumers. Avoid making each consumer create its own source for the same shared data: each handle can have its own runtime and work.

Group related reads and mutations in a resource when their relationship is useful; choose each affect from the actual data consistency contract. Treat a standalone resource as a grouping, not an owner. For a shared handle, identify the one owner responsible for teardown; consumers should release their observations rather than dispose a handle they do not own. Document parameter changes and teardown alongside the chosen owner, especially for long-lived streams and retained family entries.

Keep derived state in `computed` when it can be derived synchronously from existing reactive state. Prefer an action for an explicit side effect and a source for asynchronously produced data; avoid maintaining independently mutable copies that can drift apart. Read reactive inputs synchronously at the source's tracking boundary, and use prepared sources when a frozen input/key is required. Establish error, refresh, cancellation, and mutation semantics before selecting UI presentation or concurrency policy.

## Reads and execution

- Use a source for asynchronous data, an action for explicit work, and a resource when data and mutations belong together. A tracked source read observes state and may start work; reading an action observes state but never runs it.
- Read `handle()` in reactive code when updates matter. Use `peek()` or passive handle getters for a current snapshot, not to drive reactive output. Capture loader dependencies synchronously before an `await`.
- Render `hasData`, loading, refresh, and error states deliberately: retained data can coexist with refresh or error, and a successful nullable value can be null.
- Give each handle an owner. Reuse shared handles; dispose only what that owner owns. Standalone resources group handles but do not dispose them. Stop effects and release leases when their owner ends.

## Avoid redundant work

- Reuse handles owned by a screen, service, or other appropriate scope. A tracked read activates a lazy source; calling `refresh()` during each build or effect requests extra work. Use it for explicit refresh or retry.
- A stream source shares one subscription per active runtime. Share the same handle among consumers when they need the same data, and let observation end when it is no longer needed.
- For rapidly changing inputs, consider `source.prepared` with `withDebounce`: capture the reactive input during preparation and use that captured value in the executor. Debouncing changes when work starts, so choose its delay to suit the interaction. See the prepared-source example in the main skill.
- Choose a resource affect based on authoritative data: `reconcile` can avoid a refetch when the action result supports a correct update; `revalidate` requests a refresh, and `unchanged` suits externally supplied updates. Do not trade correctness for fewer requests.

## Retention and diagnosis

Use stable equality keys for families and reacquire an entry after eviction. Defaults bound dormant entries, not actively observed or retained entries. Tune idle TTL and dormant capacity for measured reuse and memory needs; `keepAlive` and `keepAliveFor` intentionally retain work and resources. Dispose owned handles and families, stop effects, and release leases at the owner's end. The main skill and its lifecycle reference explain the teardown contracts.

Use `inspect(handle)` and `inspectFamily(family)` from `package:rill/diagnostics.dart` for passive point-in-time lifecycle and resident-entry counts. Combine them with execution/subscription counters and the Dart profiler to identify excess work or retention. Compare equivalent workloads and record SDK, device, commands, and results. A snapshot alone cannot establish a leak or explain its cause; Rill has no general cross-library performance guarantee.
