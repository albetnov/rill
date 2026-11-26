# Optimistic state and reconciliation

Use `optimistic<T, I, O>(project, confirms: ..., reconcile: ...)` for an immediate projection over a source's authoritative value. Concurrent projections rebase over authoritative data; each failed or cancelled run removes its own projection.

## Choose reconciliation by source type

- **Future-backed source:** reconcile the authoritative action result with `reconcile:` when that result contains enough data. Otherwise use an explicit confirmation strategy, such as a matching stream confirmation. A Future refresh updates the authoritative base but does not confirm a particular mutation. Without reconciliation or confirmation, a successful projection can remain visible indefinitely.
- **Stream-backed source:** use `confirms:` to match a later authoritative stream value to the mutation. Events received before action success cannot confirm it.
- **Uncertain outcome:** when a timeout happens after execution starts, remove the prediction and request authoritative revalidation. The timeout remains a failure outcome because the external operation may still have happened. If the underlying Future later settles, request revalidation again; its late result does not change the action outcome or directly reconcile source data. Inactive sources remain lazy until next activation.

Do not automatically retry a timed-out mutation unless it is safe to repeat. Timeout stops waiting and cancels the execution scope cooperatively; it cannot force an external operation to stop.

For ordinary non-optimistic resource actions, use `reconcile(update)` when the action result can update existing source data, `revalidate()` when authoritative data should be fetched after success, or `unchanged()` when updates arrive externally.
