# Fraud Pipeline: Kafka + SSO in .NET (learning project)

Spec for a learning project to get hands-on with Kafka and OIDC in .NET. Build one milestone at a time.

## Stack

| Piece | Choice |
|---|---|
| Language | .NET 10 (C#) for the API and worker, Python 3 for the report |
| Messaging | Apache Kafka in KRaft mode (no ZooKeeper), `Confluent.Kafka` client |
| Identity | Keycloak in Docker (OIDC provider) |
| Storage | PostgreSQL in Docker for the dedupe table and flagged alerts |
| Kafka UI | Kafka UI container (optional, for watching topics) |
| Run it | Docker Compose, one command |
| Hosting the code | Public GitHub repo |

Everything runs locally: no Confluent Cloud, no Azure deploys, no Entra. Needs roughly 8 GB of free RAM with everything running.

## How it works

**Components:**

- **Transactions API** (ASP.NET Core minimal API). `POST /transactions` takes a transaction (id, account id, amount, currency, country, timestamp) and publishes it to the `transactions` topic, keyed by account id. Protected with a JWT from Keycloak.
- **Fraud worker** (.NET worker service). A consumer in the `fraud-detector` group reads `transactions`, runs the rules, and publishes flagged ones to `alerts`.
- **Alert sink.** A second consumer group, `alert-store`, reads `alerts` and saves them to Postgres.
- **Report script** (Python). Reads alerts from Postgres and prints a validation summary.
- **Simulator.** A small console app that sends a burst of fake transactions, including some that should be flagged.

**Flow of one transaction:**

1. A client gets a token from Keycloak (client credentials) and calls `POST /transactions`.
2. The API validates the JWT, validates the body, and produces the event to `transactions` with key = account id.
3. The fraud worker consumes it, checks the dedupe table by transaction id, and skips it if already seen.
4. It runs the rules. If any match, it produces an alert to `alerts` with the rule names.
5. It records the transaction id as processed, then commits the offset.
6. If processing fails, it retries up to 3 times with backoff, then sends the message to `transactions-dlq` and commits, so one bad message never blocks the partition.
7. The alert sink stores the alert in Postgres. The report script summarizes them.

## Requirements

**Kafka**

- Topics: `transactions` (3 partitions), `alerts` (3 partitions), `transactions-dlq` (1 partition), created on startup by a Compose init container.
- Producer: `acks=all`, idempotence on (`EnableIdempotence = true`), key = account id.
- Consumer: auto-commit off, commit after processing succeeds. Log partition and offset for each message.
- Run two worker instances to show the group splitting partitions between them.

**Reliability**

- Idempotent consumer: a `processed_transactions` table with the transaction id as primary key. A replayed message does nothing.
- Retries: 3 attempts with backoff, then DLQ with the error and original headers attached.
- Poison input (bad JSON) goes straight to the DLQ.
- Graceful shutdown: commit and close the consumer on Ctrl+C.

**Fraud rules** (simple, not ML)

- Amount over a threshold (for example $10,000).
- More than 5 transactions from one account in 2 minutes (velocity).
- Country different from the account's last seen country.

**SSO**

- Keycloak realm `fraud-demo` imported on startup from a JSON file in the repo.
- A confidential client for the simulator (client credentials flow).
- API validates signature, issuer, audience and expiry with `Microsoft.AspNetCore.Authentication.JwtBearer`.
- Requests without a valid token get 401. A token missing the `transactions:write` scope or role gets 403.

**Python report**

- Reads alerts from Postgres, prints counts by rule and by account, and flags data quality issues (missing fields, negative amounts, duplicate ids).

**Docker**

- `docker compose up` starts Kafka, Kafka UI, Keycloak, Postgres, the API and the worker.
- API and worker each have their own Dockerfile.

**Tests**

- xUnit tests for the rules and for the dedupe logic.
- One integration test that sends a duplicate message and checks only one alert is stored.

## Repo layout

```
fraud-pipeline/
  docker-compose.yml
  keycloak/realm-fraud-demo.json
  src/
    Fraud.Contracts/        shared event types
    Fraud.Api/              transactions API + Dockerfile
    Fraud.Worker/           fraud detector + alert sink + Dockerfile
    Fraud.Simulator/        sends fake transactions
  tests/
    Fraud.Worker.Tests/
  scripts/
    report.py
    requirements.txt
  README.md                 architecture, how to run, design decisions
```

## Milestones

| # | Milestone | Done when |
|---|---|---|
| 1 | Compose with Kafka, Kafka UI and Postgres; topics created on startup | `docker compose up` and the three topics show in Kafka UI |
| 2 | API produces to `transactions` (no auth yet) | A POST shows up in Kafka UI on the right partition for its account |
| 3 | Worker consumes, runs rules, produces alerts; alert sink stores them | The simulator's suspicious transactions land in Postgres |
| 4 | Dedupe, retries, DLQ, manual commits, two workers | Replaying a message stores no second alert; a forced failure ends in the DLQ; two workers split partitions |
| 5 | Keycloak and JWT auth | No token returns 401, wrong scope 403, simulator with a token succeeds |
| 6 | Python report and tests | `python scripts/report.py` prints the summary; `dotnet test` passes |
| 7 | README | Explains architecture, how to run, and the design decisions below |

**Design decisions to write in the README:**

- Why key by account id (ordering per account).
- Why commit after processing (at-least-once) and why that needs dedupe.
- Why a DLQ instead of retrying forever (one bad message shouldn't block a partition).
- Why client credentials for the simulator (service-to-service, no user).

## Kickoff prompt for Claude Code

```
I'm building a learning project to get hands-on with Kafka and OIDC in .NET.
Read SPEC.md and build milestone 1 only, then stop so I can run it.
I want to understand every piece, so explain each file you create in a sentence.
```
