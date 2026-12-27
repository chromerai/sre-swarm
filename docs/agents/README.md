# Agent reference

The system is organized around six agents:

- Observer
- Diagnoser
- Remediator
- Safety
- Orchestrator
- Learner

The flow is hub-and-spoke through the Orchestrator (Phase 2 will implement the
full FSM and failure/approval paths; Phase 1 has the happy-path skeletons):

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

## Phase 1 skeletons

Each agent currently has `src/<name>_agent.py` and `src/main.py`; every
`main.py` calls the shared `run_agent()` runner.

- **Observer** — producer-only (no subscriptions). Calling
  `publish_skeleton_anomaly_group()` publishes one hardcoded anomaly group to
  `INCIDENT_DETECTED` with a candidate `incident_id`.
- **Orchestrator** — subscribes to the eight happy-path subjects and persists
  each transition to Postgres (`Incident` + `TimelineEvent`) through an
  injected session factory before publishing the next command. It is a
  throwaway happy-path skeleton: no expected-state guards, locks, or
  failure/approval branches yet.
- **Diagnoser** — `DIAGNOSIS_REQUESTED` -> `DIAGNOSIS_COMPLETE` with a
  hardcoded diagnosis payload.
- **Remediator** — `REMEDIATION_REQUESTED` -> `REMEDIATION_READY` then
  `PREFLIGHT_PASSED`; `EXECUTION_REQUESTED` -> `EXECUTION_COMPLETE`;
  `VALIDATION_REQUESTED` -> `VALIDATION_PASSED`. Uses a hardcoded `runbook_id`.
- **Safety** — `SAFETY_REVIEW_REQUESTED` -> `SAFETY_REVIEW_PASSED` (always
  passes in Phase 1).
- **Learner** — `INCIDENT_RESOLVED` -> `LEARNING_RECORDED`; writes nothing
  yet.

The full FSM, guards, real domain logic, runbook engine, and per-agent Docker
images remain Phase 2+ work. Per-agent pages will be added as each agent is
implemented.
