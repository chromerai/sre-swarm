# Verification

Phase 1 was verified on 27 December 2026 against the local Postgres, NATS
JetStream, and six-agent happy-path setup.

## Test suite

The full test suite was run with `make test-report` using `pytest-html` v4.2.0.
The report records Python 3.12.16 on macOS arm64, the active pytest packages
and plugins, and a summary of **246 passed, 0 failed, 0 skipped**.

![Full test report showing environment, plugins, and 246 passed tests](assets/test-full-suite.png)

| Suite | Tests |
|---|---:|
| Shared unit tests | 187 |
| Agent skeleton tests | 15 |
| Integration tests | 44 |
| **Total** | **246** |

The integration tests cover the database models, live NATS behavior (including
`NatsClient.kv_delete`), and the real-agent runner.

## Live happy-path smoke

The smoke check starts a fake incident and verifies the complete Phase 1
happy-path journey across the six agents:

```bash
cd shared && uv run python ../scripts/run_fake_incident.py
```

![Final output of the fake incident happy-path smoke run](assets/run_fake_incident_report.png)

The run verified:

- A stable `incident_id` and `correlation_id` across the full 14-message journey.
- Messages from `sre.incidents.detected` through `sre.learning.recorded` in the
  expected happy-path order.
- Database status `closed`, with eight recorded timeline transitions.
- Healthy heartbeat KV entries for all six agents.
- A final `PASS` result.

## Reproduce locally

From the repository root:

```bash
make up
make init
mprocs        # start all six agents
```

Then generate the test report:

```bash
make test-report
open test_report.html
```

And in another terminal run the smoke check:

```bash
cd shared && uv run python ../scripts/run_fake_incident.py
```

## Scope

This verifies the Phase 1 agent harness and happy-path skeleton agents. Phase 2
work — including incident FSM guards, idempotent transitions, the Orchestrator
remediation/preflight ordering race fix, and real agent logic — is not covered
by these checks.
