<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/logo.svg">
    <img alt="OsmiaDB" src="docs/assets/logo.svg" height="64">
  </picture>
</p>

<p align="center">
  English | <a href="README.ja.md">日本語</a>
</p>

<p align="center">
  <a href="https://github.com/osmiadb/osmia/actions/workflows/judge.yml"><img alt="Verification Harness" src="https://github.com/osmiadb/osmia/actions/workflows/judge.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/osmiadb/osmia/actions/workflows/codeql.yml"><img alt="CodeQL" src="https://github.com/osmiadb/osmia/actions/workflows/codeql.yml/badge.svg?branch=main"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/osmiadb/osmia"><img alt="OpenSSF Scorecard" src="https://api.scorecard.dev/projects/github.com/osmiadb/osmia/badge"></a>
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/License-Apache_2.0-blue.svg"></a>
</p>

*Pronounced /ˈɑːzmiə ˌdiːˈbiː/.*

**Your database, job queue, and scheduler — built for multi-tenant apps.**

Save data, publish events, and schedule future work in one atomic transaction. Declare tables, indexes, streams, queues, consumers, schedules, and permissions in one SQL schema. Start with a single zero-config binary with built-in backups; migrations, official SDKs, and scale-out are listed in [Status](#status).

> [!WARNING]
> OsmiaDB is under active development and has no stable release. Until the first stable release, the design, SQL, and APIs can change. See [Status](#status) for features described on this page that are not implemented, and the [roadmap](docs/roadmap.ja.md) for the plan.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/stack-en-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/stack-en.svg">
  <img alt="Typical backend stack vs With OsmiaDB" src="docs/assets/stack-en.svg">
</picture>

## What disappears from your stack

OsmiaDB replaces both sprawling external middleware and queues or history bolted onto mutable tables in a single-primary database. It handles state, history, and async work in one engine, backed by dedicated KV, columnar, and stream stores (automatic sharding by tenant is not implemented).

| Plumbing you usually maintain | Built into OsmiaDB |
| --- | --- |
| Outbox table, CDC / Debezium, separate broker, and DLQ admin tools | `EMIT` and `ACK` in one transaction, cross-tenant `EMIT ASYNC INTO`, retries, ordering keys, and SQL-queryable DLQ |
| Separate cron service, delayed job queue, and cleanup scripts | `SCHEDULE` (with manual `TRIGGER`), `VISIBLE AFTER`, row/column `TTL`, and `ON DELETE EMIT INTO` for cleanup outside the database |
| `WHERE tenant_id = $tenant_id`, fair event scheduling, and manual sharding | `TENANT KEY` isolation, fair delivery and Stream/Queue limits per tenant, and automatic sharding (not implemented) |
| Separate analytics DB for in-app dashboards and audit logs | Plain tables with an automatic internal columnar projection for fast range aggregates |
| Slow `OFFSET` queries and hand-rolled cursor pagination | Native forward and backward cursor pagination on every query |
| Composite-index explosion, query-plan surprises, and index hints | Single-column `INDEX (<column>)` declared in `CREATE TABLE`, combined automatically at read time |
| Third-party migration tools, backup sidecars, and `sleep` tests | One `osmia` binary with `osmia migrate` (not implemented), S3 backups, and a virtual clock |

## Core building blocks

OsmiaDB organizes everything into five first-class objects inside SQL namespaces (`SCHEMA`), while isolation runs across all of them by tenant.

| Object | Role | What you use it for |
| --- | --- | --- |
| **Table** (`CREATE TABLE`) | State and records | App data, activity history, audit logs, and usage records with primary keys, `LINK` relationships, constraints, `SHARED` lookup tables, row/column `TTL`, and `ON DELETE EMIT INTO` hooks. Large tables get an automatic columnar projection for fast range aggregates |
| **Stream** (`CREATE STREAM`) | Domain event log | Durable 1-to-many event logs for domain facts and replayable projections (`EMIT`, `VISIBLE AFTER` / `AT`) |
| **Queue** (`CREATE QUEUE`) | Competing work queue | Single-object 1-to-1 job queues with built-in retries, `ORDERING KEY`, per-tenant fairness, DLQ, and immediate cleanup on `ACK` |
| **Consumer** (`CREATE CONSUMER`) | Stream subscriber group | Subscribes independently to a Stream (`START AT`, `SEEK CONSUMER`) with retries, fairness, and its own DLQ |
| **Schedule** (`CREATE SCHEDULE`) | Recurring job | Fires cron-based ticks that workers consume directly, with retries, DLQ, no overlapping runs, `PAUSE` / `RESUME`, and manual `TRIGGER SCHEDULE` |

A `SCHEMA` groups objects by domain (such as `app`), while a **tenant** is any boundary you want to isolate — a user account, a game player, a workspace, a shop, a project, an AI agent, or an organization (one app can also define multiple tenant axes with `CREATE TENANT TYPE`, such as shops and customers, and connect them with `EMIT ASYNC INTO`). `TENANT KEY` isolates every table, stream, and queue in that tenant, and millions of idle tenants cost nothing.

## Everything declared in SQL

### 1. Define your whole backend in `schema.sql`

Domain ID types, tables, relationships, indexes, event streams, queues, consumers, schedules, and permissions are all declared as SQL DDL. You do not maintain separate queue YAML, cron configs, or external migration tools.

```sql
CREATE TENANT TYPE workspace_id AS STRING;
CREATE TYPE project_id          AS UUID;
CREATE TYPE task_id             AS UUID;

-- Current state: tables isolated per tenant
CREATE TABLE projects (
  tenant_id workspace_id,
  id        project_id DEFAULT uuidv7(),
  name      STRING,
  PRIMARY KEY (id)
) TENANT KEY (tenant_id);

CREATE TABLE tasks (
  tenant_id  workspace_id,
  id         task_id DEFAULT uuidv7(),
  number     INT64 AUTO_INCREMENT,   -- starts from 1 for each tenant
  project_id project_id,
  title      STRING,
  status     STRING DEFAULT 'OPEN',
  created_at TIMESTAMP DEFAULT NOW(),
  PRIMARY KEY (id),
  LINK project (project_id) TO projects, -- declared link for . traversal (add ENFORCED for FK check)
  UNIQUE (number),
  INDEX (project_id),                    -- single-column index (no name, no ASC/DESC)
  INDEX (status),
  INDEX (created_at)
) TENANT KEY (tenant_id);

CREATE TABLE subtasks (
  tenant_id workspace_id,
  task_id   task_id,
  seq       INT64,
  title     STRING,
  done      BOOL DEFAULT FALSE,
  PRIMARY KEY (task_id, seq),
  LINK task (task_id) TO tasks           -- declared link to parent task
) TENANT KEY (tenant_id);

-- History: a plain table; large tables get a columnar projection for range aggregates automatically
CREATE TABLE task_activities (
  tenant_id   workspace_id,
  id          UUID DEFAULT uuidv7(),
  occurred_at TIMESTAMP DEFAULT NOW(),
  task_id     task_id,
  action      STRING,
  PRIMARY KEY (id),
  INDEX (task_id),
  INDEX (occurred_at),
  TTL (occurred_at + INTERVAL '180 days')  -- rows expire automatically
) TENANT KEY (tenant_id);

-- Async jobs & domain events: competing Queue for 1-to-1 tasks, Stream + Consumer for 1-to-many events
CREATE QUEUE task_jobs (
  tenant_id workspace_id,
  task_id   task_id,
  action    STRING
) TENANT KEY (tenant_id);

CREATE STREAM notifications (
  tenant_id workspace_id,
  task_id   task_id,
  kind      STRING
) TENANT KEY (tenant_id);

CREATE CONSUMER notification_worker ON notifications;

-- Recurring job: workers consume a tick from the schedule itself every day at 9:00
CREATE SCHEDULE daily_digest WITH (
  cron      = '0 9 * * *',
  time_zone = 'Asia/Tokyo'
);
```

### 2. Save data, emit events, and process jobs in one transaction

When your app creates a task, it saves the row, emits an event, and schedules a 7-day reminder in one transaction. All three commit together, or none of them do. The transaction is scoped to `tenant_42`, so it cannot touch any other tenant's data. Pass named parameters with `-p` in `osmia sql` (for example, `-p "project_id=UUID '...'" -p "task_id=UUID '...'" -p "title='Write docs'"`).

```sql
BEGIN FOR TENANT workspace_id 'tenant_42';
  INSERT INTO tasks (id, project_id, title) VALUES ($task_id, $project_id, $title);
  EMIT INTO notifications (task_id, kind) VALUES ($task_id, 'task.created');
  EMIT INTO notifications (task_id, kind) VALUES ($task_id, 'task.remind')
    VISIBLE AFTER INTERVAL '7 days';
COMMIT;
```

Background workers get the same guarantee when consuming events. A worker updates the tenant's data, records an activity row, and marks the received event done (`ACK`) in the same commit. If anything fails, nothing is written and the event retries automatically. Pass `$task_id` and the delivery's `$receipt` with `-p` when running this block in `osmia sql`.

```sql
BEGIN FOR TENANT workspace_id 'tenant_42';
  UPDATE tasks SET status = 'DONE' WHERE id = $task_id;
  INSERT INTO task_activities (task_id, action) VALUES ($task_id, 'completed');
  ACK ON task_jobs $receipt;  -- marks the received queue job as done using its receipt
COMMIT;
```

### 3. Read related rows without `JOIN`, and paginate natively

Because `tasks` declares `LINK project (project_id) TO projects` and `subtasks` declares `LINK task (task_id) TO tasks`, you follow links with `.` (including multi-field projections like `t.project.(id, name)`) and fetch child rows with `ARRAY(SELECT ...)`. Adding `ENFORCED` on same-tenant table links enforces referential integrity.

```sql
SELECT t.number,
       t.project.(id, name) AS project,
       ARRAY(
         SELECT s.title, s.done
         FROM subtasks AS s
         WHERE s.task_id = t.id
         ORDER BY s.seq
       ) AS subtasks
FROM tasks AS t
WHERE t.status = 'OPEN'
ORDER BY t.number DESC;
```

Pass `page_size` and `page_token` to the same query to get native forward and backward cursor pagination (`next_page_token` and `prev_page_token`). You never write `OFFSET` or manual keyset `WHERE` clauses.

### 4. Three clear ways to handle time

OsmiaDB separates time-based work into three dedicated features so you always have the right tool:

| What you want to do | Feature | Why it fits |
| --- | --- | --- |
| Delete expired rows, wipe PII columns, or age out historical records | Row/Column `TTL`, with `ON DELETE EMIT INTO` for cleanup outside the database | Expiry runs in the database with no worker code (for example, expire sessions, clear `address` 90 days after shipping while keeping the order row, or keep history as long as the tenant's plan allows). A deleted or expired row can queue a delayed deletion of its S3 object in the same transaction (after at least `--backup-retention`) |
| Schedule a per-user or per-record deadline or reminder | `EMIT ... VISIBLE AFTER` / `VISIBLE AT` | Commits atomically with your tenant data and can be canceled with `CANCEL` |
| Run a system-wide recurring job (daily digest, API polling) | `CREATE SCHEDULE` | Workers consume its ticks directly, without external cron or distributed locks. A run that is still going skips the next one instead of piling up, and `PAUSE` / `RESUME` work during maintenance |

Need to test a scheduled job during development, verify a deploy, or backfill a past date? Fire any schedule on demand:

```sql
TRIGGER SCHEDULE daily_digest;
TRIGGER SCHEDULE daily_digest AT TIMESTAMP '2026-03-31 09:00:00Z';
```

Retention can follow links, so updating one row of a pricing plan changes how long every tenant on that plan keeps its rows. Cleanup outside the database works the same for a manual `DELETE` and for an expired row:

```sql
CREATE TABLE plans (
  id        STRING,
  files_for INTERVAL,
  PRIMARY KEY (id)
) SHARED;

CREATE TABLE workspaces (
  tenant_id workspace_id,
  id        workspace_id,
  plan_id   STRING,
  PRIMARY KEY (id),
  LINK plan (plan_id) TO plans
) TENANT KEY (tenant_id);

CREATE QUEUE delete_blob (
  tenant_id  workspace_id,
  object_key STRING
) TENANT KEY (tenant_id);

CREATE TABLE attachments (
  tenant_id    workspace_id,
  id           UUID DEFAULT uuidv7(),
  object_key   STRING,
  created_at   TIMESTAMP DEFAULT NOW(),
  confirmed_at Nullable(TIMESTAMP),
  PRIMARY KEY (id),
  LINK workspace (tenant_id) TO workspaces,
  TTL (
    CASE
      WHEN confirmed_at IS NULL THEN created_at + INTERVAL '1 hour'
      ELSE confirmed_at + workspace.plan.files_for  -- retention follows the tenant's plan
    END
  ),
  ON DELETE EMIT INTO delete_blob (object_key) VALUES (object_key)  -- tenant Queue; forward to a global Queue and delete after --backup-retention
) TENANT KEY (tenant_id);
```

Reserve the row before uploading so an unfinished upload expires and queues cleanup. Do not store the bucket name in the row, so a copy of the database in a development environment does not point at the production bucket. To keep files recoverable on restore, do not delete the S3 object immediately. Forward the job to a global Queue and wait at least `--backup-retention` with `VISIBLE AFTER` before deleting it (see the full pattern in [`ON DELETE EMIT INTO`](docs/design/tables.ja.md#行の削除で発行するイベントon-delete-emit-into)).

## Built for everyday development and operations

### One binary, zero configuration

* **Everything in `osmia`.** The server, interactive SQL shell, backup restore, instance clone, and DLQ tools live in one binary. Migration, data export and import, and cluster admin commands are not implemented.
* **Safe defaults out of the box.** Start with no config file. OsmiaDB sizes its memory limit to 75% of the container limit on Linux, reloads TLS certificates automatically, and serves gRPC, HTTP/JSON, `/metrics`, `/healthz`, and `/readyz` on one port.
* **Built-in backups and safe upgrades.** Stream continuous backups to S3-compatible storage and restore with `osmia restore`. Rollback-safe upgrades and `osmia finalize` are not implemented.
* **Built-in observability.** Inspect tables, streams, queues, consumer lag, schedules, and running queries through `system.*` views and Prometheus metrics. The `system.cluster` and `system.shards` views are not implemented.

### Official migrations (not implemented), official SDK (not publicly available), and fast tests

* **Declarative schema migrations (not implemented).** Edit `schema.sql`, generate a migration with `osmia migrate diff`, verify it in CI with `osmia migrate validate`, and apply it with `osmia migrate up`. Diff and validation are designed to run the real engine in memory without starting a server.
* **Static query verification and typed SDK codegen (`osmia query check`, not implemented).** Write one declarative query with named `$param` parameters, `OPTIONAL` filters or `SET OPTIONAL` partial updates, and closed `ORDER BY SWITCH` branches; `osmia query check` is designed to statically prove types, OCC conflict bounds, key-ordered pagination, Stream subscriptions, and `ROLE` / `TENANT` privileges against `schema.sql` in memory and generate type-safe SDK wrappers.
* **Official SDKs (`osmiadb/osmia-go`, `osmiadb` packages, not publicly available).** Per-language official SDKs are designed to include automatic idempotency keys, jittered retries, consumer flow control, automatic deadline extension for long-running jobs, and graceful shutdown out of the box.
* **Instant tests for time-based workflows.** Start `osmia --in-memory` in integration tests and advance its virtual clock (`AdvanceClock`) to test 30-day reminders, schedules, TTLs, and retry timeouts in milliseconds.

### Simple, predictable queries and indexes

* **No composite indexes, no column-order rules, no `ASC`/`DESC`.** Declare `INDEX (<column>)` inside `CREATE TABLE` on each column you filter or sort by. OsmiaDB combines single-column indexes automatically (`AND`, `OR`, `NOT`, and `ORDER BY`) — so list screens with arbitrary filter and sort combinations stay fast without maintaining dozens of composite indexes.
* **Predictable plans across data sizes, with practical index features.** Index selection follows strictly from your SQL and schema rather than row counts or table statistics, so a query that is fast in development never flips to a slow `ORDER BY ... LIMIT` scan on a large tenant or skewed filter in production, and you never need index hints. Cross-`LINK` filters combine with single-column indexes automatically, `Array(T)` columns support multi-valued indexes, and `STORED` generated columns let you index JSON fields or enforce conditional uniqueness (such as unique `email` only for active users).
* **Native cursor pagination.** Every ordered `SELECT` supports `page_size` and opaque `page_token` cursors in both directions. OsmiaDB appends a tie-breaker key automatically and keeps tokens valid even if rows are deleted or indexes change.

### Reliable background jobs built in

* **Serial when order matters, parallel otherwise.** Attach an `ORDERING KEY` (such as an order ID) to process events for the same entity one at a time while keeping other entities running in parallel. You do not need external distributed locks.
* **Built-in deadline protection against duplicate runs.** Each delivery carries a deadline that a client can extend with the `Extend` RPC while the handler is running (official SDKs are not publicly available). If a worker stalls and its deadline expires, a transaction that includes its late `ACK` is rejected, so those writes cannot overwrite or duplicate work redelivered to another worker.
* **Retries, DLQ management, and replay out of the box.** Failed events retry automatically with backoff and move to a dead letter queue after the retry limit. Inspect failures with standard SQL (`dead_letters()`), re-queue them with `REDRIVE` or `osmia dlq`, or replay a tenant's events from an earlier point with `SEEK`.

### Multi-tenancy built in from day one

* **Isolation you cannot forget.** Declare `CREATE TENANT TYPE` and `TENANT KEY` once. A tenant transaction can read and write only that tenant's rows, history, and events, plus read tables explicitly marked `SHARED` (such as pricing plans) (while events to other tenants, other tenant axes, or global Streams travel safely via `EMIT ASYNC INTO`). Cross-tenant reads require explicit `CROSS TENANT SELECT` syntax and a dedicated privilege, and cross-tenant write transactions are disallowed.
* **Per-tenant numbering and constraints.** `AUTO_INCREMENT` starts from 1 for each tenant, and `UNIQUE` constraints apply within each tenant.
* **Fair event delivery and per-tenant Stream and Queue limits.** The database delivers events fairly across tenants. It limits concurrent deliveries per tenant for Consumers and Queues (`max_inflight_per_tenant`). You can set per-tenant size limits for Streams, Queues, and DLQs (`max_size_per_tenant` and `dead_letter_max_size_per_tenant`). Watch the number of queries, the number of transactions, and the size of tables in your application.
* **Zero cost for idle tenants.** Adding a tenant creates no tables, queues, or workers, so millions of idle tenants cost nothing.
* **One-statement tenant cleanup.** When a user or organization leaves, `PURGE TENANT` deletes all of that tenant's rows, history, and events together.

## A natural fit for AI coding agents

AI coding agents work best when the whole backend fits in context, isolated test environments spin up in moments, and the database itself blocks silent mistakes. OsmiaDB brings all three together out of the box.

```sh
# Build the binary and start a throwaway in-memory server
go build ./cmd/osmia
./osmia --in-memory --listen 127.0.0.1:17600 &
OSMIA_PID=$!

# Wait until the server is ready, then apply schema.sql
until ./osmia ready --addr 127.0.0.1:17600 >/dev/null 2>&1; do sleep 0.1; done
./osmia sql --addr 127.0.0.1:17600 -f schema.sql

# Stop the throwaway server (all in-memory data is discarded)
kill "$OSMIA_PID"
```

* **Spin up throwaway in-memory servers.** Spinning up a git worktree on another port is easy for frontends, whereas duplicating Docker containers for a database, Redis, job queues, and cron on separate ports is usually a chore. With OsmiaDB, `osmia --in-memory` starts a fresh single-binary server with tables, Streams, Queues, Consumers, and Schedules on its own port, and all data disappears when the process stops.
* **Test time-based workflows in milliseconds with `AdvanceClock`.** On an `--in-memory` server, `TestService.AdvanceClock` advances the virtual clock so integration tests can verify 30-day reminders, schedules, TTLs, and retry timeouts without `sleep`.
* **Even if an agent forgets `WHERE tenant_id = $tenant_id`, tenants never leak.** The scariest AI-generated bugs pass unit tests and leak or corrupt data in production. `TENANT KEY` enforces isolation at the transaction boundary, while `Serializable` transactions and atomic `EMIT` / `ACK` eliminate missing locks and dual-write bugs.
* **One `schema.sql` fits your whole backend in context.** Tables, Streams, Queues, Consumers, Schedules, and permissions live in one declarative file instead of scattered ORM, queue, and cron configs. An official Agent Skill is not implemented.
* **Zero composite-index puzzles or production-only plan regressions.** Agents declare single-column `INDEX (<column>)` definitions without guessing column order, and a query that is fast on small local data never switches to a different plan and stalls on a large tenant or skewed filter in production.
* **Non-interactive CLI with structured JSON output and secret-free errors.** Commands that print results and take `--format`, such as `osmia sql`, default to JSON output in non-TTY shells, so scripts and agents do not need to scrape table formatting. Errors and logs never expose row values or secrets.

## Start with one server, scale by adding nodes (not implemented)

* **Automatic sharding by tenant (not implemented).** As your data and tenants grow, OsmiaDB is designed to automatically partition, split, and rebalance shards by tenant. Your application never thinks about shard keys, shard maps, or manual resharding.
* **Scale just by adding nodes (not implemented).** Start with 1 server. Grow to 3 servers for 3-way replication and automatic failover, then keep adding servers (4, 5, 6, ...) to scale throughput and storage. Once you have 3 or more nodes, you do not need an odd number of nodes.
* **No load balancer required (not implemented).** Multi-node request routing is not implemented. In the design, you connect your app directly to any node (or place a load balancer in front if you prefer), and every node routes each request to the right shard automatically.
* **Isolate heavy tenants on demand (not implemented).** `ALTER CLUSTER PIN TENANT` is not implemented. In the design, if one large team or account outgrows shared shards, you move it onto a dedicated shard with `ALTER CLUSTER PIN TENANT workspace_id 'tenant_large'` without changing a line of app code.

## Guarantees, trade-offs, and fit

### Clear guarantees

* **No race-condition surprises or row locks.** Every transaction is Serializable and durable across crashes. You do not choose isolation levels or write `SELECT ... FOR UPDATE`.
* **Safe client retries.** Retrying a transaction with an idempotency key after a network error never executes it twice.
* **Clear boundary for side effects.** Workflows inside OsmiaDB run effectively once. External calls (such as third-party APIs) are At-Least-Once, and the application owns external idempotency.
* **Late `receipt` operations are rejected.** Transactions that include a late settlement (such as `ACK`) after timeout or a late `receipt`-based `CANCEL` after a timer fires are guaranteed to be rejected. Writes in separate transactions without a settlement or a `receipt`-based `CANCEL` are not rejected by a `receipt`. A named `CANCEL` (`CANCEL ... NAMED`) is not checked by a `receipt`: it cancels whichever not-yet-visible event currently holds that name (including a newer event that reused the name), and returns 0 without error only when none exists.
* **Per-tenant ordering.** Events within one tenant are ordered cleanly, and events with the same `ORDERING KEY` run one at a time per consumer.

Read the full contract in [Guarantees](docs/guarantees.ja.md).

### Intentional trade-offs

| Omitted feature | Why OsmiaDB leaves it out | What to use instead |
| --- | --- | --- |
| PostgreSQL / MySQL compatibility | Legacy protocols and dialects distort the tenant and event model | Native gRPC and HTTP/JSON APIs built for OsmiaDB |
| `JOIN` and statistics-based optimizer | Data growth and value skew make query plans flip and slow down sharply on specific tenants or filters in production | Declared `LINK` relationships (`t.project.(id, name)`) and nested `(SELECT ...)` / `ARRAY(SELECT ...)` |
| `OFFSET` pagination | Deep offsets scan and discard growing numbers of rows | Native forward/backward cursor pagination (`page_size`, `page_token`) |
| Weak isolation levels and row locks | Multiple isolation levels hide subtle concurrency bugs | Serializable transactions everywhere, and Queues and Streams for job distribution |
| Triggers and stored procedures | Splitting logic between app and DB makes testing and debugging harder | Application workers driven by Streams, Queues, and Schedules. A table's `ON DELETE EMIT INTO` only emits an event, and a worker does the work |
| Petabyte-scale company-wide BI | Massive OLAP queries compete with OLTP predictability | Automatic columnar projection of large tables for tenant dashboards; project via Streams for company-wide BI |

Read the full rationale in [Design principles](docs/principles.ja.md) and [Non-goals](docs/non-goals.ja.md).

### Where OsmiaDB fits

OsmiaDB fits any application where state, history, and background work belong to independent per-tenant boundaries — whether a tenant is a user, a workspace, a shop, an AI agent, or an organization:

* **Consumer and personal apps (`tenant` = user or player).** Personal finance, habit or study trackers, game player state and timed events, and member portals. Millions of idle accounts cost nothing, and `PURGE TENANT` deletes an account cleanly in one statement.
* **Workspaces and storefronts (`tenant` = workspace, project, or shop).** Collaborative tools, booking platforms, and creator storefronts. Each workspace or shop gets per-tenant numbering from 1 and built-in activity history; dedicated shard isolation (`PIN TENANT`) is not implemented.
* **AI agent and automation backends (`tenant` = user, agent, or project).** Agent state and memory, tool-execution queues with retries and DLQs, self-scheduled timers (`VISIBLE AFTER` / `CANCEL`), trace history with row `TTL`, and fair event delivery with per-tenant delivery and Stream/Queue size limits.
* **Business and team applications (`tenant` = company or organization).** Billing, CRM, HR, and operational workflows with strict tenant isolation from day one.

### When not to use OsmiaDB

* You need PostgreSQL wire compatibility, existing ORMs, or extensions such as PostGIS.
* You need synchronous atomic writes across multiple tenants (such as simultaneous account-to-account transfers, cross-user flash-sale inventory contention, or global social timelines; eventually consistent cross-tenant or cross-axis workflows fit `EMIT ASYNC INTO`).
* You need petabyte-scale ad-hoc analytics or company-wide BI queries across all data.
* You need a front-door buffer to absorb massive traffic spikes before they reach the database, or a pipeline for millions of raw telemetry events per second. Streams handle async work tied to application state. A dedicated broker in front of the database is the right tool for smoothing out raw ingress bursts.

## Built for the long run

OsmiaDB puts **correctness and safety first**, then simplicity, then performance. Its architecture is structured in clean one-way layers so the scariest failure modes in a database — crashes, disk errors, clock jumps, and network faults — can be tested thoroughly on the exact engine you run in production.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/layers-en-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/layers-en.svg">
  <img alt="OsmiaDB Layered Architecture and Data Flow" src="docs/assets/layers-en.svg">
</picture>

Here is what this structure means for you in production:

* **Deterministic core above an isolated Environment.** Committed entries carry exact values, Storage applies them deterministically, and disk, clock, network, object storage, and randomness sit behind one isolated Environment layer at the bottom. That boundary makes real crash and I/O fault injection possible on the production engine and powers instant virtual-clock testing (`AdvanceClock`) in your own tests.
* **Fast reads that stay out of the write path.** Snapshot reads go straight to Storage without passing through the Adjudicator or Journal.
* **One transaction on the outside, three purpose-built stores on the inside.** When queues and history share mutable MVCC tables and B-tree indexes with app state, high-frequency `INSERT`, `UPDATE`, and `DELETE` cycles cause dead-tuple bloat, `VACUUM` pressure, and OLTP cache pollution. Heavy per-connection processes combined with polling or notification locks also make connection costs climb as workers scale. OsmiaDB commits state, history, and events atomically while storing rows in the KV Store, a columnar projection of large tables in the Columnar Store, and events in the Stream Store. Many workers share a single multiplexed gRPC connection with push delivery instead of polling. Consumed events drop by segment without bloating table indexes, and range aggregates over large tables read the columnar projection without polluting the OLTP cache.
* **Upgrades without breaking your app.** Once stable, the `v1` API only adds new capabilities and never breaks existing clients. Automatic on-disk migration from older releases, rollback-safe compatibility mode, and `osmia finalize` are not implemented (see [Compatibility](docs/design/operations.ja.md#互換性)).
* **Errors your code can handle cleanly.** Every error carries a stable reason code and structured metadata, so your application never has to parse error message text.

## How OsmiaDB is verified

OsmiaDB does not add a guarantee to the specification without an automated way to verify it. Every change passes compile-time structural guards, multi-axis conformance suites, and deterministic fault-injection runs, while scheduled workflows keep searching for race conditions and edge-case bugs ([Verification](docs/roadmap.ja.md#検証の手段)).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/verification-en-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/verification-en.svg">
  <img alt="OsmiaDB Verification Pipeline and Oracles" src="docs/assets/verification-en.svg">
</picture>

| Stage | What it enforces or verifies | In this repository |
| --- | --- | --- |
| **Single-source codegen** | Generates RPCs, SQL types and functions, error reasons, log events, metrics, CLI commands, and server flags from machine-readable definitions so docs, server, and SDK cannot drift. | [`proto/osmia/v1`](proto/osmia/v1), [`defs/`](defs), [`tools/defgen`](tools/defgen) |
| **Compile-time static guards** | Custom analyzers enforce deterministic State Machine code, forbid unmanaged goroutines or sleeps in tests, enforce package dependency boundaries, and verify every doc link and SQL example. They also type-check error and log call sites so row values and secrets cannot leak, enforce a pure-Go (`CGO_ENABLED=0`) dependency allowlist, and require 40-char commit SHAs on CI actions. | [`tools/detcheck`](tools/detcheck), [`tools/testcheck`](tools/testcheck), [`tools/msgcheck`](tools/msgcheck), [`tools/archcheck`](tools/archcheck), [`tools/doccheck`](tools/doccheck), [`tools/depcheck`](tools/depcheck), [`tools/pincheck`](tools/pincheck) |
| **Multi-axis conformance & scale** | Checks every specification promise — including failure paths, exact limit boundaries, and external standard test vectors — across gRPC and HTTP/JSON, `--in-memory` and disk, and batch and interactive transactions. Scale checks also measure 10x input growth and verify that deleted rows and consumed events reclaim disk space. | [`test/conformance`](test/conformance), [`test/boundary`](test/boundary) |
| **Deterministic fault harness** | Drives concurrent workloads while injecting seed-scheduled `SIGKILL` crashes, exhaustive stops at every write and `fsync` boundary, disk I/O errors, committed-byte corruption, OS clock jumps, and client disconnects. Dedicated runs also shrink internal WAL, Stream, memtable, and checkpoint thresholds and assert through closed counters that every rollover and recovery path actually fired. | [`test/harness`](test/harness), [`test/recovery`](test/recovery), [`internal/testkit/testport`](internal/testkit/testport) |
| **Independent recovery oracles** | Re-executes committed transactions one by one in commit order to verify that every statement result and final state match a serial execution oracle. It also checks that replaying the WAL from empty state matches replaying from checkpoints, and verifies index consistency, tenant isolation, and structured error and log invariants. | [`serial.go`](test/harness/check/serial.go), [`state.go`](test/harness/check/state.go), [`judge.yml`](.github/workflows/judge.yml) |
| **Oracle self-tests & scheduled runs** | Test-only builds plant deliberate State Machine defects to prove that the independent model and serial oracles catch bugs even when every WAL replay repeats the same wrong state. A workflow on `main` runs race stress tests with fresh seeds and fuzzing, and files issues for failures. | [`defect_test.go`](test/harness/defect_test.go), [`explore.yml`](.github/workflows/explore.yml) |

## Why OsmiaDB & the name

Relational databases are remarkably well-built, yet friction still remains between them and modern applications. First, there is a data-model mismatch: the nested structures, arrays, and relationships an application naturally uses do not fit flat tables cleanly. Second, teams face a hard trade-off for queues, schedulers, dashboard history, migrations, and multi-tenant isolation. Scattering them across separate brokers, cron services, and analytics stores adds outboxes, glue code, and operational sprawl. Packing them onto regular tables, row-level filters, and extensions inside one general-purpose database is a sensible way to start. As load and tenants grow, however, that approach runs into queue churn, noisy-neighbor contention, connection overhead, and a single-primary write ceiling. OsmiaDB starts from the application developer's point of view to remove that trade-off. It is designed around one question: what database would we want to build on today so there is as little friction as possible between the app and the database?

*Osmia* is a genus of bees that build their nests as a row of sealed cells in a tube, with a wall between each cell.

## Status

OsmiaDB is under active development and has no stable release. Check the [roadmap](docs/roadmap.ja.md) and [GitHub Milestones](https://github.com/osmiadb/osmia/milestones) for the full plan and live progress.

The current `osmia` binary implements the server (`--config`, `--data-dir`, `--listen`, `--tls-cert`, `--tls-key`, `--insecure`, `--auth`, `--admin-token`, `--log-level`, `--backup-url`, `--backup-retention`, `--in-memory`, `--quiesce`) and the CLI commands `sql`, `jobs`, `jobs wait`, `dlq redrive`, `dlq delete`, `restore`, `clone`, `create-admin-token`, `ready`, `auth keygen`, `auth sync`, and `help`.

The following features described on this page are not implemented in the current binary:

* `osmia migrate` (`up`, `status`, `diff`, `new`, `rebase`, `validate`)
* `osmia schema inspect`
* `osmia export` and `osmia import`
* `osmia query check`
* `osmia finalize` (and rollback-safe compatibility-mode upgrades)
* `osmia status`
* `osmia upgrade-check`
* High availability and horizontal scaling: replication, automatic failover, automatic shard splitting and rebalancing, multi-node request routing, `ALTER CLUSTER` (including `PIN TENANT`), `osmia cluster` subcommands, `--node-id`, and `--raft-*` flags
* `system.cluster` and `system.shards` views
* Official Agent Skill

Official SDKs (`osmiadb/osmia-go` and other language packages) are not publicly available.

## Documentation

* [Documentation map](docs/README.md): full specification and design documents.
* [Guarantees](docs/guarantees.ja.md), [Design principles](docs/principles.ja.md), and [Non-goals](docs/non-goals.ja.md).
* [Roadmap](docs/roadmap.ja.md): milestone order and verification criteria.
* [gRPC service definitions](proto/osmia/v1) and [definition files](defs): machine-readable English specifications for RPCs, SQL types and functions, error reasons, metrics, CLI commands, and flags.

The prose design documents are currently written in Japanese ([Language of the documents](docs/README.md#language-of-the-documents)).

## Contributing

OsmiaDB is not ready for code contributions yet. Questions, use cases, and feedback on the design are welcome via a [Discussion issue](https://github.com/osmiadb/osmia/issues/new?template=0-discussion.yml). Rules for development issues and milestones are in [CONTRIBUTING.md](CONTRIBUTING.md).

## License

OsmiaDB is licensed under the [Apache License 2.0](LICENSE).
