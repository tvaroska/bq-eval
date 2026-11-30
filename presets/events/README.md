# Event Adapter Presets (`presets/events/`)

> Shared Bronze adapters normalizing non-trace system outputs (CI/CD logs, PR webhooks, approval services, System-of-Record commits) into the fixed 20-column `workflow_events` contract ([`workflow_events.json`](../../sql/silver/schema/workflow_events.json), [`workflow_events.sql`](../../sql/silver/workflow_events.sql)).

## Boundary Rule (`ADR-034`, `ADR-052`)

- **Adapters live in Bronze, never Silver:** External vendor log/webhook parsers stay upstream of Silver so BigQuery Silver SQL remains one stable contract.
- **One adapter per external system type:** Build one shared adapter for a CI/CD platform or approval service rather than per-agent adapters. Self-contained apps (`UC1`, `UC3`) require zero event adapters.
- **Landing table sets trust:** Authoritative CI/SoR adapters write to `workflow_events_sor` (`is_authoritative = true`), platform controls to `workflow_events_platform`, and app feedback to `workflow_events_app`. Writers send raw `action_args` JSON strings (never hashes); Silver computes RFC 8785 JCS hashes.

## Target Preset Matrix

| Preset target | Source system | Target landing table | Canonical `event_type`s |
|---|---|---|---|
| `github-ci-webhook` ([`workflow_events_sor_mapping.sql`](git-ci-webhook/workflow_events_sor_mapping.sql)) | GitHub / GitLab CI webhooks & logs (`UC7`) | `workflow_events_sor` | `ci.verified`, `test.failed`, `sast.blocked`, `code.accepted`, `code.reverted`, `pr.abandoned` |
| `sor-approval-commit` | Enterprise HITL approval & System-of-Record commit feeds (`UC4`) | `workflow_events_sor` | `outcome.approved`, `action.committed`, `model.approved` |
| `incident-postmortem` | Incident / post-mortem tracker (`UC6`) | `workflow_events_sor` | `outcome.linked`, `postmortem.verified` |
