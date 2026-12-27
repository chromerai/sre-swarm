# sre-swarm

A Kubernetes-native, self-healing incident response system built from a swarm of
six specialized AI agents. The goal is to watch a real cluster for anomalies,
diagnose root causes, verify every proposed fix against the live API server
before touching anything, gate risky actions on human approval, execute, and
record the outcome for future incidents.

Built as a solo learning project focused on distributed agent systems, NATS
JetStream, PostgreSQL, and production SRE patterns.

---

## Status

**Active development — Phase 1 agent harness is complete and verified;**
**Next - Phase 2(FSM + real agent logic).**

### Implemented

| Component | State |
|---|---|
| Local development infrastructure (Postgres 16 + NATS JetStream) | Complete |
| NATS streams + `agent_heartbeats` KV bucket (`make init`) | Verified, idempotent |
| `sre_shared` messaging (message envelope, NATS client, subjects, streams) | Implemented, unit tested |
| `sre_shared` database layer (six models, async sessions, Alembic migrations) | Implemented, model + DB tests |
| `sre_shared` configuration and logging | Implemented, unit tested |
| `BaseAgent` lifecycle + shared `run_agent()` runner | Implemented, unit + integration tested |
| Six Phase 1 skeleton agents (`agents/<name>/src/`) | Implemented, skeleton tested |
| DB-backed happy-path Orchestrator skeleton | Implemented; Phase 2 FSM guards pending |
| `scripts/run_fake_incident.py` live happy-path smoke | Passed end-to-end against all six agents |

### Not yet implemented

- Phase 2 FSM, guards, idempotent transitions and per-incident serialization
  (including the known Orchestrator remediation/preflight ordering race)
- Real agent logic and runbook engine
- Kubernetes integration
- LLM-based diagnosis
- Dashboard
- Chaos scenarios

---

## Project direction

The intended agent flow is hub-and-spoke through the Orchestrator:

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

Agents do not hand off directly to one another. The Orchestrator dispatches
each command and receives every result. Diagnoser also queries Learner during
diagnosis, and Learner consumes resolved incidents asynchronously.

Agents communicate over NATS, with incident state stored in Postgres. The
target design enforces preflight/verification before execution and gates risky
actions on approval; Phase 1 implements the happy-path skeleton only.

---

## Stack

**Used today**

- Python 3.12 and uv
- NATS JetStream (nats-py)
- PostgreSQL 16, SQLAlchemy 2 async, Alembic
- Pydantic v2 and pydantic-settings
- structlog

**Planned**

- Kubernetes Python client
- OpenAI
- FastAPI + React dashboard
- kind, Helm, Chaos Mesh

---

## Repository layout

```
agents/<name>/src/            Phase 1 agent skeletons
agents/<name>/tests/          agent skeleton tests
shared/sre_shared/
  agents/base.py              BaseAgent lifecycle (implemented)
  agents/runner.py            shared run_agent() runner (implemented)
  config/settings.py          environment-driven settings (implemented)
  db/                         models, sessions, Alembic migrations (implemented)
  logging/                    structlog setup (implemented)
  messaging/                  message envelope, NATS client, subjects, streams (implemented)
shared/tests/                 shared unit + integration tests
infra/docker-compose.yml      local Postgres + NATS
scripts/init_nats.py          NATS setup script
scripts/run_fake_incident.py  Phase 1 happy-path smoke verifier
docs/                         reader-facing documentation
```

---

## Getting started

Prerequisites: Docker, Python 3.12, and uv (plus `mprocs` to run all agents in
one terminal).

```bash
cp .env.example .env          # adjust POSTGRES_PASSWORD if needed
cd shared
uv sync
cd ..
source shared/.venv/bin/activate

make dev                      # start Postgres + NATS
make init                     # create JetStream streams + heartbeat KV bucket
make test-unit                # shared unit tests + agent skeleton tests
make test                     # unit + integration (starts nats-test; needs Docker)
```

To run the Phase 1 happy path, start all six agents with `mprocs` from the
repository root, then in another terminal:

```bash
cd shared && uv run python ../scripts/run_fake_incident.py
```

`POSTGRES_URL` is assembled from the individual Postgres settings and does not
need to be set manually.

---

## Makefile commands

| Command | Description |
|---|---|
| `make dev` | Start Postgres and NATS and confirm they are ready. |
| `make up` | Start the local Postgres and NATS containers and wait until healthy. |
| `make down` | Stop and remove the local Postgres and NATS containers. |
| `make clean` | Stop the containers and delete their volumes, resetting local data. |
| `make status` | Show the status of the Docker Compose services. |
| `make logs` | Follow the Docker Compose service logs. |
| `make prune` | Remove all unused Docker images, containers, and volumes. |
| `make init` | Create or update the NATS JetStream streams and heartbeat KV bucket (idempotent). |
| `make test-unit` | Run shared unit tests and per-agent skeleton tests. |
| `make test-integration` | Start `nats-test` and run the integration tests. |
| `make test` | Run `test-unit` followed by `test-integration`. |
| `make test-report` | Run the full suite and generate a self-contained `test_report.html`. |
| `make test-stop` | Stop the `nats-test` service started for integration tests. |

`make init` is safe to run repeatedly.

---

## Testing

`make test-unit` runs the shared unit tests and the per-agent skeleton tests.
`make test-integration` runs the DB, live NATS, and real-agent runner tests
against the separate `nats-test` server and `sre_agent_test` database. `make
test` runs both.

---

## Verification

Phase 1 was verified on 27 December 2026 with 202 unit tests (187 shared + 15
agent skeleton), 44 integration tests, and the live six-agent happy-path
smoke.

See [Verification](docs/verification.md) for the full test report and smoke
output screenshots.

---

## Documentation

- [Overview](docs/overview.md)
- [Getting started](docs/getting-started.md)
- [Development](docs/development.md)
- [Agent reference](docs/agents/README.md)
- [Configuration](docs/reference/configuration.md)
- [Verification](docs/verification.md)

---

## About

A solo learning project built incrementally: infrastructure and tests land
before agent logic. Phase 1 is complete; Phase 2 focuses on the FSM and real
agent logic.
