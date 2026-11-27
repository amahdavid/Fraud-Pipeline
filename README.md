# Fraud Pipeline: Kafka + SSO in .NET

A learning project to get hands-on with Kafka and OIDC in .NET: a transactions API publishes events to Kafka, a fraud worker flags suspicious ones, and alerts land in Postgres. The full design is in [SPEC.md](SPEC.md). It's being built one milestone at a time.

This is a learning project, not production code.

## Prerequisites

- .NET 10 SDK
- Python 3
- A Docker runtime with Compose. This project uses [OrbStack](https://orbstack.dev) (see below).

## Why OrbStack

The whole stack (Kafka, Kafka UI, Keycloak, Postgres, the API and the worker) runs locally in Docker and needs roughly 8 GB of RAM. On macOS, OrbStack runs the same Docker engine and `docker compose` commands as Docker Desktop, but it uses noticeably less memory and CPU when idle and starts in a few seconds, which leaves more room for the containers. It's free for personal use and installs with `brew install --cask orbstack`.

Nothing here depends on OrbStack: Docker Desktop, Colima or Docker on Linux work the same way.

## Status

| # | Milestone | Status |
|---|---|---|
| 1 | Compose with Kafka, Kafka UI and Postgres | In progress |
| 2 | API produces to `transactions` | Not started |
| 3 | Worker, rules, alerts, alert sink | Not started |
| 4 | Dedupe, retries, DLQ, manual commits | Not started |
| 5 | Keycloak and JWT auth | Not started |
| 6 | Python report and tests | Not started |
| 7 | README with design decisions | Not started |
