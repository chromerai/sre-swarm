# Configuration

Configuration is provided through environment variables and, optionally, a
`.env` file at the repository root. Variable names are matched
case-insensitively, and unrecognized variables are ignored.

Settings are loaded through the cached `get_settings()` helper in
`sre_shared.config.settings`; the module exposes that instance as `settings`.

## Variables

| Variable | Default | Constraint |
|---|---|---|
| `ENVIRONMENT` | `development` | `development`, `production`, or `test` |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` |
| `LOG_JSON` | `false` | Boolean |
| `POSTGRES_USER` | `sre_swarm` | |
| `POSTGRES_PASSWORD` | `simplepassword` | |
| `POSTGRES_DB` | `sre_agent` | |
| `POSTGRES_HOST` | `localhost` | |
| `POSTGRES_PORT` | `5432` | 1 to 65535 |
| `POSTGRES_POOL_SIZE` | `10` | At least 1 |
| `POSTGRES_MAX_OVERFLOW` | `20` | At least 0 |
| `NATS_URL` | `nats://localhost:4222` | |
| `NATS_MAX_RECONNECT_ATTEMPTS` | `10` | At least 0 |
| `NATS_RECONNECT_TIME_WAIT` | `2.0` | Greater than 0 |
| `NATS_ACK_WAIT_SECONDS` | `30` | Greater than 10 |
| `NATS_MAX_DELIVER` | `5` | At least 1 |
| `AGENT_HEARTBEAT_INTERVAL_SECONDS` | `30` | Greater than 0 |
| `AGENT_HEARTBEAT_TIMEOUT_SECONDS` | `90` | Greater than 0 |
| `NATS_DRAIN_TIMEOUT_SECONDS` | `10` | Greater than 0 |
| `AGENT_DRAIN_TIMEOUT_SECONDS` | `15` | Greater than 1 |
| `AGENT_SHUTDOWN_MARGIN_SECONDS` | `5` | Greater than 1 |

## Derived values

`POSTGRES_URL` is computed from `POSTGRES_USER`, `POSTGRES_PASSWORD`,
`POSTGRES_DB`, `POSTGRES_HOST`, and `POSTGRES_PORT`. Setting `POSTGRES_URL`
directly has no effect.

## Template

`.env.example` contains the implemented settings above with the same defaults
as `Settings`; copy it to `.env` and adjust values locally (for example the
Postgres password). Settings for later phases are added when the code that
consumes them lands.
