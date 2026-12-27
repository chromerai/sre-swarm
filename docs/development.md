# Development

## Repository layout

```
agents/<name>/src/            agent packages (Phase 1 skeletons)
agents/<name>/tests/          agent skeleton tests
agents/<name>/requirements.txt  -e ../../shared
shared/sre_shared/            installable shared package
shared/tests/                 unit and integration tests for the shared package
infra/docker-compose.yml      local Postgres + NATS
scripts/init_nats.py          NATS setup script
scripts/run_fake_incident.py  Phase 1 happy-path smoke verifier
docs/                         reader-facing documentation
```

The shared package is organized by concern:

- `agents/base.py` — `BaseAgent` lifecycle.
- `agents/runner.py` — shared `run_agent()` process entry point.
- `config/settings.py` — environment-driven settings.
- `db/` — models, async sessions, and Alembic migrations.
- `logging/` — structlog setup.
- `messaging/` — message envelope, NATS client, subjects, and stream
  definitions.

## Environment

The development environment lives inside `shared/`. From the repository root:

```bash
cd shared
uv sync
cd ..
source shared/.venv/bin/activate
```

## Local NATS initialization

After starting the local containers, initialize JetStream:

```bash
make dev
make init
```

`make init` creates the four configured streams (`INCIDENTS`, `OPS`, `LEARNING`,
`AGENTS`) and the `agent_heartbeats` KV bucket. It is idempotent: re-running it
updates the streams and leaves an existing KV bucket as-is.

## Running the agents

Start all six Phase 1 agents together from the repository root:

```bash
mprocs
```

`mprocs.yaml` runs each agent through `src/main.py` -> `run_agent()`. The
agents expect Postgres and NATS to be running and `make init` to have run.

Run the happy-path smoke check in another terminal:

```bash
cd shared && uv run python ../scripts/run_fake_incident.py
```

## Tests

From the repository root with the shared environment active:

```bash
make test-unit         # shared unit tests + per-agent skeleton tests
make test-integration  # DB + live NATS + real-agent runner tests (needs Docker)
make test              # unit then integration
```

The same tests can be run directly from `shared/`:

```bash
uv run pytest tests/unit ../agents -v
```

Test configuration is defined in `shared/pyproject.toml`.

## Linting

Ruff is configured in `shared/pyproject.toml` (line length 100, rules
`E`, `W`, `F`, `I`, `UP`). For the agent code:

```bash
cd shared
uv run ruff check ../agents ../scripts/run_fake_incident.py
```

## Documentation policy

The code is the source of truth. Documentation describes behavior that exists
in the code and is updated as that behavior changes. Components that are not yet
implemented are listed by name only; their behavior is documented when they
land. Both `docs/` and maintenance docs under `public/` are synchronized with
code changes, and `.env.example` mirrors the implemented settings.
