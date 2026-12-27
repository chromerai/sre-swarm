# Getting started

This guide covers the current Phase 1 scope: the `sre_shared` package, the six
Phase 1 skeleton agents, and the local happy-path smoke check.

## Prerequisites

- Docker
- Python 3.12
- uv
- `mprocs` (optional, for running all six agents in one terminal)

## Setup

1. Create a local environment file from the template and set the Postgres
   password if you want a different local value:

   ```bash
   cp .env.example .env
   ```

2. Install the shared package and its development dependencies, then activate
   the environment:

   ```bash
   cd shared
   uv sync
   cd ..
   source shared/.venv/bin/activate
   ```

3. Start Postgres and NATS:

   ```bash
   make dev
   ```

   `make dev` starts the Docker dependencies only. Confirm the containers are
   running with `make status`, and stop them with `make down`.

4. Initialize NATS JetStream streams and the heartbeat KV bucket:

   ```bash
   make init
   ```

   This creates the `INCIDENTS`, `OPS`, `LEARNING`, and `AGENTS` streams plus
   the `agent_heartbeats` KV bucket. It is idempotent and safe to re-run.

5. Run the tests:

   ```bash
   make test-unit
   ```

   `make test-unit` runs the shared unit tests and the per-agent skeleton
   tests. `make test` also runs the integration suite (it needs Docker because
   it starts the separate `nats-test` server and uses the `sre_agent_test`
   Postgres database). See [Development](development.md) for the individual
   test commands.

## Running the Phase 1 happy path

Start all six skeleton agents locally from the repository root:

```bash
mprocs
```

In another terminal (with the shared environment active), run the smoke
script:

```bash
cd shared && uv run python ../scripts/run_fake_incident.py
```

With all six agents running, it publishes one `INCIDENT_DETECTED` message and
checks that the incident reaches `closed`, retains one `incident_id` and
`correlation_id` across every hop, persists the expected timeline transitions,
and writes healthy heartbeat entries for all six agents.

## Configuration

Settings are read from environment variables and the repository-root `.env`
file. The individual Postgres settings are combined into `POSTGRES_URL`
automatically, so that value does not need to be set manually.

See [Configuration](reference/configuration.md) for the variables currently read
by the application.

## Notes

`make init` must run after `make dev` and before starting any agent. It creates
the four configured JetStream streams and the heartbeat key-value bucket, and
is idempotent: re-running it updates the streams and leaves an existing KV
bucket as-is.
