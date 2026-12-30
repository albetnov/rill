# Changelog

## 0.1.1

- Initial release of the pure Dart core.
- Added lazy Future and Stream sources with reactive dependency tracking,
  refresh, invalidation, one-shot `future`, and explicit disposal.
- Added explicit async actions with captured `RunOutcome` values, FIFO
  scheduling by default, and configurable concurrency.
- Added typed resources with record-based actions and explicit affects:
  `revalidate`, `reconcile`, `unchanged`, and optimistic projections with
  selective rollback and server/Stream confirmation.
- Added equality-keyed Future, Stream, and resource families with lazy lookup,
  idle eviction, retention-aware lifetimes, and explicit teardown.
- Added the public modifier system and built-ins: retry, timeout, stream
  timeout, debounce, concurrency, `keepAlive`, and `keepAliveFor`.
- Added prepared and prepared Stream sources for frozen reactive inputs and
  stable keys.
- Added immutable `AsyncState` snapshots, passive state getters, and passive
  diagnostics via `package:rill/diagnostics.dart`.
- Added bundled agent skills for Dart integration.
