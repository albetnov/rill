# Rill repository guide

Rill is a signal-backed asynchronous state management project. `rill` is the pure Dart core and `rill_flutter` is the planned Flutter integration. Read [async_state_spec.md](async_state_spec.md) for the architecture, API targets, phase prerequisites, and acceptance gates.

## Repository layout

- `pubspec.yaml`, `lib/`, `example/`, and `test/` contain the root Dart package scaffold.
- Use `experiments/` for isolated feasibility spikes and Dyad for phase tasks, verification summaries, architecture decisions, and open questions.
- Follow the specification's phase plan for introducing the production packages under `packages/`.

## Implementation phases

- Before implementing a phase, review the specification, prior phase tasks, and accepted decisions in Dyad. When a request asks for implementation without naming a phase, run Phase 00 only.
- Keep Phase 00 experiments isolated from the production package. Run spikes A–G in order and record the toolchain, pinned upstream dependency, public APIs exercised, and reproducible results.
- Deliver only the requested phase. Include findings, changed files, API changes, verification results, deviations, open risks, and a GO / CONDITIONAL / NO-GO recommendation on its Dyad task. Stop for maintainer review at the phase boundary. Commit or publish only when explicitly requested.

## Architecture

- Use public Alien Signals APIs and a single reactive graph. Keep the Dart core free of Flutter dependencies. Flutter owns widget rendering and scheduling.
- Preserve the approved names `source()`, `action()`, and `resource()`. Use `AsyncSource<T>` and `AsyncAction<I, O>` for their public types. Resources expose `.source` and `.actions`. Treat other signatures as provisional until their phase verifies them.

## Verification

- From the relevant Dart package or experiment, use `dart format <changed paths>`, `dart analyze`, and `dart test`. For Flutter experiments and packages, use `dart format <changed paths>`, `flutter analyze`, and `flutter test`.
- Add deterministic tests for phase changes. Use controlled completers, stream controllers, fake time, and counters. Record exact commands, results, and any toolchain blockers on the Dyad phase task.

<!-- dyad:begin -->
## Dyad

Dyad is a local project task ledger using MCP contract v2.
V2 no longer exposes create_tasks, update_tasks, delete_tasks, complete_tasks, or get_records; use the single-record tools instead.
1. Use `search` for prior decisions and open questions.
   For lists, use the narrowest lifecycle filters: `list_tasks` with statuses for active work (unassigned, in_progress, awaiting_review, blocked) or status for one state; completed tasks require status=done. Results put non-done and newer tasks first. List pages default to 10 (max 100); follow next_cursor only when more results are needed.
   Use `list_decisions` with status=accepted for current guidance or status=proposed to review pending ADRs; results order accepted, proposed, rejected, superseded, newest first within each status. Use `list_questions` with status=open for unresolved questions; unfiltered results put open before resolved, and open questions sort critical to low priority, newest first within priority. Use `list_releases` with status=planned for upcoming milestones, and `list_attachments` with include_superseded=true only for revision history.
2. Use `start_task` with a stable request_id to claim work and receive its execution context. Claims are advisory; set takeover=true to replace another claimant. Explicit task decision references appear with their effective decisions in the bundle; use `search` or `list_decisions` to find others. Use `get_task_execution_bundle` to refresh context.
3. Record meaningful tasks with acceptance criteria. Create additional tasks only for independent ownership, persistent visibility, or a separate completion contract; use parent relationships when helpful. Keep implementation steps in your own plan. Load the `dyad-planning` and `dyad-migration` skills when applicable.
4. Use `raise_open_question` for ambiguity and `update_task_status` to block work when an answer is required.
5. Use `record_decision` with a stable request_id for consequential architectural decisions and supersede stale constraints when appropriate. Routine implementation choices and deferrals need no ADR; use task summaries for remaining work.
6. Use `attach_file` for evidence and `get_attachment` to read it.
7. Use `update_task_status` to report progress. Once every acceptance criterion is satisfied, use `complete_task` with a stable request_id and a summary naming decisions, verification, and deferred scope.
<!-- dyad:end -->
