# Architecture

This document describes the **implemented** architecture of Seed Node G1 at release candidate `0.1.0-public-rc1`. It maps concepts to source files and states where a concept is only partially implemented or remains an experiment. The original G1 design is broader than this codebase; this document does not present the full design as implemented.

## 1. Architectural Goals

1. **Process before task.** A process has a stable identity and versioned state; tasks are inputs handled within that process.
2. **Durable evidence.** Events, memories, and state versions are persisted in SQLite so later behaviour can be traced to earlier feedback or history.
3. **Replaceable pieces.** Model adapters, capabilities, and transform providers are represented behind small interfaces or slots.
4. **Small experiments over large claims.** Each MVE isolates one research question and can be reproduced.
5. **Controlled change.** Replacement and learning are explicit, validated, and recoverable; failing operations must not fabricate success.
6. **Safe defaults for data.** Tests use temporary databases; credentials and real node homes stay outside the repository.

## 2. Core Design Concepts

| Concept | Code representation | Maturity |
|---|---|---|
| Process | `Process` (`seednode/domain/process.py`), `processes` table | Implemented foundation |
| Process identity/state | `ProcessState` (`seednode/domain/process.py`), `process_states` table; JSON state with optimistic version | Implemented foundation |
| Lifecycle | `Process.lifecycle_state` and `RuntimeInstance.state` | Implemented; resume/recovery paths are limited |
| Runtime instance | `RuntimeInstance` (`seednode/domain/runtime.py`), `runtime_instances` table | Implemented foundation / node shells |
| Mechanism | `Mechanism` (`seednode/domain/mechanism.py`), `mechanisms` table | Implemented record + bootstrap; **formal mechanism-change workflow is not implemented** |
| Relation | `Relation`, `RelationEndpoint`, `RelationChange` (`seednode/domain/relation.py`) | Implemented storage; not central to current experiments |
| Input | `Input` (`seednode/domain/input.py`), `inputs` table | Implemented |
| Event | `Event` (`seednode/domain/event.py`), append-only `events` table; optional `caused_by_event_id` | Implemented |
| Memory | `Memory` (`seednode/domain/memory.py`), `memories` table; kind, content JSON, status, source event | Implemented; experimental kinds used by MVE |
| Need | `mve.need` Memory + `mve.need.created/satisfied` Events + `mve02` state | **Experimental expression only; no dedicated Need table/status machine** |
| Observation | `mve.observation` Memory + `mve.observation.recorded` Event + `mve03` state | **Experimental expression only** |
| Policy | `mve.policy` Memory + `mve.policy.updated/reset` Events + `mve04` state | **Experimental expression; exposed through `g1_node` policy tasks** |
| Provider | `mve.provider` Memory + state `mve08.slots` | **Experimental slot model; MVE-08/MVE-09** |
| Self-model | `mve.self_model` Memory + `mve.self_model.updated` Event + `mve09` state | **Experimental description (capabilities + descriptive permissions); not an authorization system** |
| Capability | `ports/capability.py` protocol; `mve07` local catalog; `mve08` providers | **Local pure-function experiments; no external tools or grant enforcement** |

## 3. Current Architecture Layers

```text
+--------------------------------------------------------------------------+
| Entry points                                                             |
|  python -m seednode ...                 (CLI: init/migrate/status/stop)  |
|  python -m seednode.node_runtime ...    (older runtime entry)            |
|  python -m seednode.mve01..mve05 demo  (experiment CLIs)                 |
|  python -m seednode.mve07..mve10 demo  (experiment CLIs)                 |
|  python -m seednode.mve06 start|ask|... (older semantic node)            |
|  python -m seednode.g1_node start|ask|... (integrated research node)     |
+--------------------------------------------------------------------------+
| Application / experiment orchestration                                   |
|  mve01..mve10; g1_node; mve06                                            |
+--------------------------------------------------------------------------+
| Cognition and control                                                    |
|  CognitionService / CognitionRuntime; RuntimeFacade; ports               |
+--------------------------------------------------------------------------+
| Persistence                                                              |
|  SQLiteStore; schema.sql; migrations; domain dataclasses                 |
+--------------------------------------------------------------------------+
```

Only `g1_node` and `mve06` are independent foreground node loops. `node_runtime.py` is the earlier Windows runtime loop for pending cognition inputs and safe stop; it is not merged into `g1_node`.

## 4. Source Code Mapping

| Path | Role |
|---|---|
| `seednode/domain/process.py`, `runtime.py`, `mechanism.py`, `relation.py`, `input.py`, `event.py`, `memory.py` | Dataclass domain records |
| `seednode/storage/schema.sql`, `migrations/0002_runtime_instance.sql`, `sqlite.py` | Schema version 2, constraints, event/memory/state operations, runtime instances, transactions/savepoints, recovery inspection |
| `seednode/runtime.py` | `RuntimeFacade`: reference application interface for creating processes, inputs, events, memories, relations, mechanisms, state updates |
| `seednode/cognition.py`, `local_minimal_processor.py`, `cognition_service.py`, `cognition_runtime.py` | Structured Representation pipeline, local minimal processor, cognition service/tick and recovery chain |
| `seednode/node_runtime.py` | Windows file lock, runtime instance heartbeat, stop request lifecycle, safe normal exit |
| `seednode/ports/model.py`, `capability.py` | ModelAdapter and Capability protocols |
| `seednode/mve01.py` | Feedback hint changes the next choice (two-round control) |
| `seednode/mve02.py` | Retry feedback creates a persistent Need and a Need-driven follow-up |
| `seednode/mve03.py` | Information gap → query → Observation → later choice |
| `seednode/mve04.py` | Policy Memory learning, persistence, reset |
| `seednode/mve05.py` | Open semantic prompt + DeepSeek adapter, strict choice parser, baseline/model arms |
| `seednode/mve06.py` | Older independent semantic-choice node: start/ask/status/stop, file queue, lock, heartbeat, node home |
| `seednode/mve07.py` | Local capability catalog (`add`, `double`), explicit acquire/self-test/composition |
| `seednode/mve08.py` | Provider slot install/replace/rollback with validation and failed-replacement protection |
| `seednode/mve09.py` | Feedback-driven candidate learning, self-model revision, G-01 atomic application |
| `seednode/mve10.py` | Five-round deterministic experiment: learning v1→v2→v1, fault round, restart |
| `seednode/g1_node.py` | Integrated node: MVE-06 lifecycle + MVE-04 Policy + MVE-05/06 semantic + MVE-08 provider + MVE-09 learning; compute and policy paths do not use the model |
| `seednode/config.py`, `cli.py`, `__main__.py`, `__init__.py` | Project configuration, base CLI, package metadata |

Tests mirror these modules under `tests/`: foundation tests, `test_mve01..10.py`, `test_g1_node.py`, and `test_release_paths.py`.

## 5. Runtime Lifecycle

`g1_node` (`seednode/g1_node.py`) is the current integrated lifecycle. A **normal** lifetime is:

1. Require an explicit `--home` directory outside the repository.
2. Acquire a per-home file lock (`RuntimeFileLock`; the class is defined in `node_runtime.py` and imported via `mve06`; Windows lock semantics). A second `start` for the same home fails.
3. Initialize or open `<home>/node.db`; bootstrap the single process (`_ensure_bootstrap` in `mve01`).
4. On a fresh state, install `add` and `double_v1` providers and create the initial self-model (revision 1). If state already exists, do not reset it.
5. Create a running `RuntimeInstance` for the current process and write `control/ready.json`.
6. Loop: update heartbeat; check for `control/stop`; if not stopping, process one inbox JSON at a time (sorted), write the outbox result, and sleep. A pending stop request prevents another inbox item from being handled.
7. On normal stop or Ctrl+C: finish the runtime as `stopped` with `normal_exit`, close DB, release lock, write `stopped.json`, and remove `ready.json`; the process exits 0 if finalization succeeds (a finalization failure exits non-zero).

**Abnormal exit, `lost`, and restart.** If an unexpected application exception escapes the loop, `start_node` logs it and exits non-zero **without** calling `finish_runtime_instance`: the existing runtime instance is not marked `stopped`, `stopped.json` is not written, and `ready.json` may remain. The `finally` block still closes the DB and releases the lock on a best-effort basis. `g1_node` itself never writes `lost`; on the **next** `start` of the same home it removes stale `ready/stopped/stop` control files, and `store.start_runtime_instance` calls `_recover_active_runtime_for_start`, which marks any prior `running`/`stopping` instance as `lost` with `stop_reason='stale_runtime_instance'` (abandoning incomplete stop requests where applicable) before creating the new `running` instance. `KeyboardInterrupt` is treated as a normal exit; other `BaseException` subclasses are not caught by the generic `Exception` handler, though `finally` still releases the lock. These are recovery-on-next-start semantics, not a crash-consistency guarantee.

After a normal stop or a recovered `lost` instance, a later `start` on the same home creates a new run id for the **same process id** and preserves state, providers, self-model, policy, and history. The previous instance is `stopped` after a normal exit or `lost` after the abnormal/recovery path.

`node_runtime.py` and `mve06.py` have their own lifecycle code. `g1_node` implements its own lifecycle/queue loop and reuses MVE-06 helper functions (`_guard_home`, atomic JSON, runtime view/constants, and the semantic `process_task` path) rather than invoking the old node's `start_node`/`main`. They should not be run against the same home concurrently.

## 6. Process Model

- A single `mve-01` process is bootstrapped in each experimental database. It has a stable UUID, lifecycle fields, and one `ProcessState` row with a version integer.
- State updates use optimistic concurrency: `RuntimeFacade.update_process_state(process_id, new_state, expected_version)` increments the version and fails if the expected version is stale.
- `ProcessState.state` is a namespaced JSON map. MVE modules that persist state use the keys `mve01` through `mve09` (there is no `mve10` state namespace); `mve10` is a five-round choreography that reads/uses the MVE-08 and MVE-09 state. `g1_node` relies on the coexistence of the `mve04`, `mve06`, `mve08`, and `mve09` namespaces and its provider/self-model summaries.
- A shared global state version is not a per-module version: one learning operation can bump it for provider replacement and again for self-model update.
- `RuntimeInstance` records process id, run id, pid, states (`running`, `stopping`, `stopped`, `lost`), heartbeat, and stop fields. Multiple instances for one process are expected across restarts. `lost` is written during the next-start recovery described in §5, not by `g1_node` during its own run.

## 7. Mechanism Model

- The foundation stores `Mechanism` records and attaches one local-minimal mechanism during bootstrap. `mechanisms` has `name`, `kind`, `version`, `config`, and `status`; these are open-ended.
- **Formal mechanism replacement is not implemented.** There is no public ChangeProposal workflow, no atomic binding swap, and no mechanism-contract migration layer.
- The experiments use a narrower concept: **provider slots** in `ProcessState["mve08"]["slots"]`, backed by active `mve.provider` Memories. MVE-08 replaces a provider in the `transform` slot (double_v1 → double_inc_v2) or restores the old version; MVE-09 applies the same provider replacement as part of learning.
- `g1_node` uses MVE-08 provider installation at startup and MVE-09's learning path for later replacements. MVE-07's explicit `acquire_capability` / capability-memory workflow is not called by `g1_node`; it is used only by MVE-07 experiments/tests.
- Terms such as “mechanism replacement” in experiment documentation refer to this provider-slot model, not to the full G1 mechanism-change architecture.

## 8. Relation Model

- `Relation` has identity, kind, attributes, status, timestamps; `RelationEndpoint` links mechanisms with roles; `RelationChange` provides an append-only history. All are persisted.
- The foundation supports relation creation and storage, but the current experiments do not build a multi-mechanism relation graph or use relations for decision-making.
- No autonomous topology change or relation-based capability discovery is implemented.

## 9. Memory and Persistence

- SQLite is configured with foreign keys; schema version is tracked in `PRAGMA user_version` (currently 2). New databases are initialized at current schema; incompatible existing versions are rejected rather than rebuilt.
- `Memory` records have `kind`, `content` (JSON text), `status` (`active`, `superseded`, …), `source_event_id`, and timestamps. Memory kinds used in experiments include `mve.feedback`, `mve.need`, `mve.observation`, `mve.policy`, `mve.provider`, `mve.self_model`, `mve.capability`, and `cognition.representation`.
- `Event` rows are append-only and include `source_type`, `source_id`, optional `input_id`, `mechanism_id`, `relation_id`, `caused_by_event_id`, event type, payload JSON, and occurrence time. Causality is recorded where implemented; it is not a complete formal causality engine.
- `SQLiteStore.transaction()` supports an outer transaction and nested savepoints. A rollback reverts writes in the transaction; G-01 uses this to apply learning atomically.
- The **real** databases under `var/` are not part of the public source and must never be used as demo inputs. All public demos require a fresh, external temporary DB path.

## 10. Feedback and Policy

- MVE-01..10 use `mve.feedback` Memories and `mve.feedback`/`mve.outcome` Events in slightly different experiment-specific shapes. There is no single unified production feedback schema across all experiments.
- Feedback categories used by the controlled experiments are primarily `satisfied` and `retry`; a full taxonomy (partial, violated, error, unknown) is not implemented as one system.
- MVE-04 policy:
  - `mve04.run_trial(db, options, environment_target, learn_policy=True)` records a new Input, uses the active policy if present, otherwise the first option, and on retry may create/update a `mve.policy` Memory (`mve.policy.updated`).
  - `mve04.reset_policy(db)` supersedes the active policy and writes `mve.policy.reset`.
  - Policy state is in `ProcessState["mve04"]`; memory status and state pointer are both used.
- In `g1_node`, `policy_choice` calls `run_trial`; `policy_reset` calls `reset_policy`. Policy trials and compute trials share a process but use separate module state and input history.
- Known limitation (F-2): after reset, `last_policy_reset` is kept in state only until the next `mve04.run_trial` rewrites the context; the reset Event remains in the event log.

## 11. Learning and Self-Model

- `mve09.learn_from_feedback(db)`:
  1. Reads the last MVE-08 task state; it only learns on `retry`.
  2. Uses the `add` call result and expected target from that task.
  3. Iterates local transform providers other than the active one, validates each, and actually invokes its handler on the intermediate value.
  4. Accepts only a candidate whose result equals the expected target; otherwise writes `mve.learning.no_change` and changes no provider/self-model.
  5. Once a candidate has been selected (the candidate search, validation, and handler invocation happen before the transaction), the **write application** is one SQLite transaction: `mve.learning.applied` → old provider Memory superseded → new provider Memory → `mve.provider.replaced` → state `mve08.slots` → `mve.self_model.updated` → old self-model Memory superseded → new self-model Memory (with `source_event_id`) → state `mve09`.
- Self-model Memory content includes capabilities (provider id/version/handler/hash/memory id), descriptive permission views (`allowed_slots`, `allowed_providers`), and last-learning provenance. It is a **description**, not an enforced authorization system. `permissions` are not consulted as a decision gate by `g1_node`.
- `mve09.refresh_self_model(...)` is used for the initial revision and explicit refresh; learning uses the atomic path described above.
- `g1_node` invokes `mve09.run_task` for compute tasks. MVE-10 is not imported by `g1_node`; the multi-round behaviour is produced by repeated MVE-09 tasks.
- G-01 scope: single-process, application-exception rollback. It does not establish OS-crash, power-loss, concurrent-writer, or commit-unknown safety.
- Attribution detail: `mve.learning.applied` carries feedback/from/to metadata but not the new memory id; the new id is available through `last_learning`, `mve.provider.replaced`'s old/new memory ids, and the new provider memory. `mve.provider.replaced` is recorded with source `mve08` and no `caused_by_event_id`; `mve.self_model.updated` cites the learning event.

## 12. Capability Acquisition and Composition

- `ports/capability.py` defines `CapabilityCall` and `CapabilityResult` and the capability protocol.
- MVE-07's local catalog contains pure-function providers `add` and `double` with manifests, self-test vectors, and handler classes. `acquire_capability` validates manifests, identity, purity declarations, and actually invokes self-test vectors twice; it writes `mve.capability.acquired`, an active `mve.capability` Memory, and an `mve07` state pointer.
- MVE-07 `run_task` composes `add` then `double` and records capability call events/provenance. `run_demo` shows `capability_missing` before acquisition, missing `double` after only `add`, and then `14` after both.
- **This is not automatic discovery, installation, or a grant system.** Acquisition is an explicit function call. The only capabilities are local pure functions.
- In `g1_node`, `mve07` is used only for `_is_int`; the explicit acquisition path is **not** integrated. Provider installation comes from MVE-08, and composition/learning uses MVE-08/MVE-09.

## 13. Mechanism Replacement

The implemented replacement mechanism is provider-slot replacement:

- `mve08.install_provider` / `replace_provider` validate provider manifests and self-tests before writes. Replacing an active provider supersedes its Memory, creates a new active Memory, records old/new provenance in `mve.provider.*` Events, and updates `mve08.slots`.
- Failed validation (unknown provider, bad self-test) leaves active provider, state, and events unchanged.
- MVE-08 demonstrates `14 → 15 → 14` for `transform` v1 → v2 → v1.
- MVE-09 applies provider replacement through its own atomic learning path; it does not call `mve08.replace_provider` as a separate transaction. The provider payload fields and event types remain compatible with MVE-08.
- MVE-10 demonstrates a multi-round sequence with two learning-driven replacements and a restart.
- **Limits:** no formal Mechanism table/ChangeProposal workflow, no real role/contract migration, no concurrent writers, no crash injection during replacement, and no approval queue.

## 14. SQLite Data Flow

- Node input: JSON inbox file → `g1_node.process_request` → either `mve09.run_task` (compute), `mve04.run_trial` or `mve04.reset_policy` (policy), or `mve06.process_task` (semantic).
- Each experiment path writes its own `inputs`, `events`, `memories`, and `ProcessState` namespaces through `RuntimeFacade`/`SQLiteStore`.
- Result: JSON outbox file. The client `ask` reads only the outbox and does not open the database.
- `status` opens an existing database with `open_existing()` (SQLite `mode=rw`; it never creates or migrates) and performs only read queries; it does not set `query_only`. It reports processes, runtimes, state, memory summaries, provider/policy/self-model summaries, and queue counts, but it does not run recovery.
- `CognitionService.recover()` is a read-only inspection API: it builds results/conflicts over **all inputs of the process**, while its pending/unprocessed set is scoped to the `run_id` passed to the `CognitionService` instance. It does not execute inputs or repair chains. In this release it is used by `mve10` and tests; **`g1_node` does not call `recover()` on start, during tasks, or in `status`, and includes no automatic cognitive-recovery loop.**
- Tables in schema v2: `processes`, `process_states`, `mechanisms`, `relations`, `relation_endpoints`, `relation_changes`, `inputs`, `events`, `memories`, `runtime_instances` (and migration `0002_runtime_instance.sql`). No new tables were added for MVE experiments or `g1_node`; experiment state lives in JSON and existing tables.

## 15. `g1_node` Integration

`seednode/g1_node.py` is one foreground node entry that uses:

- **Lifecycle shell and queue:** `g1_node` implements its own foreground lifecycle and inbox/outbox/processed queue loop. It reuses MVE-06 helpers for home guarding, atomic JSON, runtime view/constants, and the semantic `process_task` path; `RuntimeFileLock` is defined in `node_runtime.py` and imported via `mve06`. It also uses MVE-01 bootstrap/path guards and MVE-08/MVE-09 initialization helpers.
- **Request classification:** explicit task types `double_sum` (a.k.a. compute), `policy_choice`, `policy_reset`, `semantic_choice`; `prompt` implies semantic; `options`/`target` alone are **not** semantic tasks. Unknown or mixed fields are rejected with `G1NodeError`.
- **Compute:** `mve09.run_task` with `add` + active transform provider; initial installation uses `mve08.install_provider`; learning is triggered by retry feedback.
- **Policy:** `mve04.run_trial` / `mve04.reset_policy`; `--no-learn-policy` disables persistence for that trial; `--reset-policy` clears the active policy.
- **Semantic:** only an explicit semantic request constructs `mve05.DeepSeekModelAdapter`; it then calls `mve06.process_task` with the adapter. The semantic CLI also uses `mve05` default prompt/options/target and input validation. The compute and policy paths never construct an adapter or read a key.
- **Status:** reads provider slots, mve09 self-model revision/last learning, mve04 policy state, mve06 last task, queue counts, pending input counts, runtime state.

What `g1_node` does **not** integrate: MVE-02 (Need), MVE-03 (query/Observation), MVE-07 explicit acquisition, MVE-10 as a module, real external tools/actions, Grant enforcement, and a full unified E1 decision cycle.

## 16. Current Integration Boundaries

- **One process, one node home:** `g1_node` operates on one process/database in one external home. Multiple concurrent writers or concurrent nodes are not supported by the tests.
- **No background service:** the node is a foreground process. On Windows it uses a file lock and heartbeat; no Windows service, systemd unit, or daemon installer is included.
- **No true environment action:** computations, choices, and queries are local/controlled; no real tool side effects or permission denial enforcement are claimed.
- **Real model boundary:** only the semantic multiple-choice path uses DeepSeek; only one default-prompt real request was recorded in I2. The tests use fake adapters or no adapter.
- **Task C/Windows acceptance:** `acceptance/windows/` is intentionally excluded from this release candidate. It is not part of the public list of supported features or results.
- **G1 status:** the integration is a vertical prototype for research, not the full original G1 architecture. See [LIMITATIONS.md](LIMITATIONS.md).
