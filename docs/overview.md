# Overview

`sre-swarm` is an incident response system designed to run against a real
Kubernetes cluster. The target workflow is: detect an anomaly, diagnose its root
cause, verify a proposed fix against the live API server, gate risky actions on
human approval, execute the fix, and record the outcome for future incidents.

The system is organized as six agents that communicate over NATS JetStream,
with PostgreSQL as the source of truth for incident state.

```
Observer ──INCIDENT_DETECTED──▶ Orchestrator
                                  ├─ DIAGNOSIS_REQUESTED ──▶ Diagnoser
                                  │      ◀─ DIAGNOSIS_COMPLETE
                                  ├─ REMEDIATION_REQUESTED ──▶ Remediator (plan + preflight)
                                  │      ◀─ REMEDIATION_READY / PREFLIGHT_PASSED
                                  ├─ SAFETY_REVIEW_REQUESTED ──▶ Safety
                                  │      ◀─ SAFETY_REVIEW_PASSED
                                  ├─ EXECUTION_REQUESTED ──▶ Remediator (execute)
                                  │      ◀─ EXECUTION_COMPLETE
                                  ├─ VALIDATION_REQUESTED ──▶ Remediator (validate)
                                  │      ◀─ VALIDATION_PASSED
                                  └─ resolved ──INCIDENT_RESOLVED──▶ Learner
                                         ◀─ LEARNING_RECORDED (Orchestrator closes)
```

The Orchestrator is the hub: it dispatches each command and receives every
result. Agents never hand off to each other directly. Diagnoser also queries
Learner during diagnosis via a `LEARNING_QUERY` request/reply, and Learner
consumes resolved incidents asynchronously.

## Current status

**Phase 1 agent harness is complete and verified:**
 the shared foundation, all six Phase 1 agent skeletons, the shared runner, and the happy-path smoke verifier exist and the happy path has been verified end-to-end. Phase 2 (FSM guards and real agent logic) is next.

Implemented today:

- Local development infrastructure: Postgres 16 and NATS JetStream via Docker
  Compose.
- NATS initialization via `make init`: four JetStream streams plus the
  `agent_heartbeats` KV bucket.
- `sre_shared` messaging: the `AgentMessage` envelope, `NatsClient` operations
  (publish, subscribe, request, replay, key-value), subject constants, four
  stream definitions, and the heartbeat KV bucket.
- `sre_shared` database layer: six SQLAlchemy models, async session management,
  and Alembic migrations.
- `sre_shared` configuration and logging: environment-driven settings and
  structlog setup.
- `BaseAgent`: shared connection, subscription, publishing, heartbeat, and
  graceful shutdown lifecycle, plus the shared `run_agent()` runner.
- Six Phase 1 skeleton agents under `agents/<name>/src/`: Observer, Diagnoser,
  Remediator, Safety, Orchestrator, and Learner.
- A DB-backed happy-path Orchestrator skeleton and
  `scripts/run_fake_incident.py`, which verifies the live happy path across all
  six agents.

Not yet implemented:

- Phase 2 FSM, state guards, idempotent transitions, and per-incident
  serialization (including the known Orchestrator remediation/preflight
  ordering race), plus real agent logic
- Kubernetes integration
- LLM-based diagnosis
- Dashboard
- Chaos scenarios

## Component map

```
agents/<name>/src/            Phase 1 agent skeletons
agents/<name>/tests/          agent skeleton tests
shared/sre_shared/agents/     BaseAgent lifecycle + shared run_agent() runner
shared/sre_shared/config/     environment-driven settings
shared/sre_shared/db/         models, sessions, Alembic migrations
shared/sre_shared/logging/    structlog setup
shared/sre_shared/messaging/  message envelope, NATS client, subjects, streams
infra/docker-compose.yml      local Postgres + NATS
scripts/init_nats.py          NATS setup script
scripts/run_fake_incident.py  Phase 1 happy-path smoke verifier
```

## Design direction

The intended design keeps agent communication on NATS and incident state in
Postgres. Agents should not share memory or call each other directly. The
incident state machine is intended to make preflight/verification a structural
precondition for execution, rather than a runtime policy check.

These are design goals. The current code implements the Phase 1 shared
foundation and happy-path skeletons; the full FSM and domain logic are Phase 2+
work.
