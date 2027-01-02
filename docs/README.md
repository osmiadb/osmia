# OsmiaDB documents

English | [日本語](README.ja.md)

The documents here are the design documents of OsmiaDB. They hold the specification, and they explain the design that keeps it.

## The specification

The specification is what a user or an operator can depend on. It exists because they cannot use the DB without it.

* A statement of the specification is a promise. A user writes a program against the promises. An operator runs the DB by them.
* What the documents do not state is not a promise. It is only the behavior of the current code, and it can change. A program must not depend on it.
* Where a user is likely to depend on a behavior that is not a promise, the documents say that it is not a promise.
* A sentence that only says how the DB keeps a promise is not a promise. The code can keep the promise in another way.
* The [internal architecture](design/architecture.ja.md) and the [storage engine](design/storage-engine.ja.md) mark each section as normative or reference. A reference section explains how the current code is built. It is not part of the specification, and the code can differ from it.
* A normative section of the internal architecture can hold a rule of the internal structure. No user depends on such a rule. The implementation must still keep it, and a change to it needs the same approval as a change to the specification.
* The documents describe the whole design, also the parts that are not built yet. The [roadmap](roadmap.ja.md) says which milestone builds each section. Until that milestone is complete, the section is a plan. A difference between a plan and the code is not a disagreement.
* Some lists and contracts live in definition files under [`defs/`](../defs), [`proto/osmia/v1/`](../proto/osmia/v1), [`proto/osmia/sdkcontract/v1/`](../proto/osmia/sdkcontract/v1), and [`spec/sdk-contract/`](../spec/sdk-contract) rather than in these documents. For these lists and contracts, the definition files are the specification ([Lists whose specification is a definition file](roadmap.ja.md#定義ファイルを正本にする一覧)).
* The rules for a person or an agent who writes or changes the specification are in [AGENTS.md](../AGENTS.md).

## Language of the documents

* For now, the design documents are written only in Japanese. A Japanese version is a file with `.ja` before the file extension, such as `guarantees.ja.md`. The Japanese versions are the specification.
* In the last milestone of the [roadmap](roadmap.ja.md), each document will get an English version next to its Japanese version, with a name such as `guarantees.md`. From then on, the English versions are the specification, and the Japanese versions stay as their translations. Translations follow the rules in [AGENTS.md](../AGENTS.md).
* The definition files under [`defs/`](../defs), [`proto/osmia/v1/`](../proto/osmia/v1), [`proto/osmia/sdkcontract/v1/`](../proto/osmia/sdkcontract/v1), and [`spec/sdk-contract/`](../spec/sdk-contract) are written in English.

## Read first

| Document | Contents |
| --- | --- |
| [Guarantees](guarantees.ja.md) | What OsmiaDB guarantees, and the boundary with the application |
| [Design principles](principles.ja.md) | The principles for making decisions on the specification and changes |
| [Non-goals](non-goals.ja.md) | The areas OsmiaDB intentionally keeps out of scope |

## Design

| Document | Contents |
| --- | --- |
| [Objects and namespaces](design/objects.ja.md) | Instances, namespaces and tenants, nominal types, `TABLE`, `EVENT`, `TASK`, `SCHEDULE` value type, Stream, Queue, Consumer, and Schedule, the events that the DB emits by itself, and name uniqueness |
| [Tables](design/tables.ja.md) | `CREATE TABLE`, trailing `TENANT KEY` and `SHARED` scopes, primary keys, constraints (including `FOREIGN KEY ... REFERENCES`), links (`LINK ... [ENFORCED]`), indexes, generated columns, auto-increment, row `TTL` (including deadlines that read related rows), deleting a parent with many children, and deleting the data of a table |
| [Events](design/events.ja.md) | `CREATE EVENT`, `ALTER EVENT`, immediately visible append-only logs, `EMIT INTO ... VALUES` and `EMIT INTO ... <query>`, the five system columns, `FROM <event>` range reads, and retention and capacity limits |
| [Tasks](design/tasks.ja.md) | `CREATE TASK`, the task ledger and state machine, compensation and first-delivery snapshots, `CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK`, `ON EVENT` and `ON SCHEDULE` / `ON TABLE ... SCHEDULE`, the three capacity budgets, three-layer KV conflict rules, `receipt` and `guards`, `Pull` / `Consume` / `Renew`, fencing and purging, and cross-shard work patterns |
| [Streams](design/streams.ja.md) | `CREATE STREAM`, `ALTER STREAM`, event structure, `EMIT` and `EMIT ASYNC INTO`, scheduled events, `CANCEL`, and reading streams |
| [Queues](design/queues.ja.md) | `CREATE QUEUE`, `ALTER QUEUE`, single-object competing work queues, reading unsettled queue tasks (`unsettled_events(<queue>)`), pausing, and migrating a Queue to a Stream |
| [Consumers](design/consumers.ja.md) | `CREATE CONSUMER` (`START AT`), event states and `receipt`, delivery and ordering, `ACK` / `NAK` / `DEFER` / `TERM`, reading unsettled events (`unsettled_events(<consumer>)`), the DLQ, `REDRIVE` and deletion, causal links (`_caused_by`), and pausing |
| [Schedules](design/schedules.ja.md) | `CREATE SCHEDULE`, the contents of a tick, receiving and settling ticks, the rules of automatic firing (including skipping while the previous tick runs), `TRIGGER SCHEDULE`, pausing, cron expressions, and choosing the right mechanism |
| [Types](design/types.ja.md) | The type system, `NULL`, literals, `CAST`, rules for each type (including the `SCHEDULE` value type, cron expressions, and daylight saving time), and nominal types (`CREATE TYPE`) and tenant types (`CREATE TENANT TYPE`) |
| [Expressions and functions](design/expressions.ja.md) | Operators, candidate-key reference functions (`@<table><key>`), inline `Func` pipelines (`\|>`) and lambdas (`{(...) -> ...}`), following links and multi-field projections, conditional expressions, nested results, parameter type inference, evaluation order, and built-in scalar, aggregate, and table-valued functions |
| [SQL](design/sql.ja.md) | Syntax notation, lexical rules, list of SQL statements (including extensions) and how to send them, SQL scope, execution rules including named parameters, `FROM ... LET`, `OPTIONAL`, and `ORDER BY SWITCH`, `EXPLAIN`, statement results and `assert`, and upsert |
| [Transactions](design/transactions.ja.md) | Serializable isolation, batch and interactive transactions (including read-only snapshots), conflicts, results, time, cross-shard ordering (`stamp` and `after_stamp`), and idempotency keys |
| [Tenants](design/tenants.ja.md) | Tenant types, `TENANT KEY`, and tenant IDs, design patterns for multiple tenant axes, data with no tenant, rules for transactions and credentials, and `TRUNCATE`, `PURGE`, and `FENCE` |
| [Schema changes](design/schema-changes.ja.md) | DDL and transactions, online changes, converting column values, and drops |
| [Jobs](design/jobs.ja.md) | Kinds of jobs, registration, background `UPDATE`, `DELETE`, and `INSERT ... SELECT`, states, and operations |
| [Migrations](design/migrations.ja.md) | The schema declaration, migration files, rules for the difference, `osmia migrate`, and `osmia schema inspect` |
| [API](design/api.ja.md) | The design of the gRPC API, the service definition, `Watch` and watermarks, pagination, `tag`, Protobuf type representations, and errors |
| [Official SDK contract](design/sdk.ja.md) | Connection and authentication, automatic retries, transaction and `Watch` APIs, the consumer runtime, typed code generation, and test helpers |
| [Authentication and authorization](design/security.ja.md) | Tokens and JWTs, privileges, built-in roles, system view visibility, and auditing |
| [Operations](design/operations.ja.md) | Startup and configuration, endpoints, metrics, logging, disks, backups, how long deleted data stays, upgrades, and testing |
| [CLI](design/cli.ja.md) | Subcommands, shared options and environment variables, `osmia sql`, `osmia ui`, `osmia export` and `osmia import`, `osmia clone`, `osmia ready`, `osmia fmt`, `osmia lint`, `osmia query check`, and `osmia auth`, and safety rules |
| [System views](design/system-views.ja.md) | Read-only views in the `system` namespace, `KILL QUERY` and `KILL WATCH`, statement statistics, tenant statistics, and node metric history |
| [High availability](design/high-availability.ja.md) | Tenant-Sharded Multi-Raft, shards and tenant placement, fault tolerance, client routing, follower reads, shard move and split, and recovery |
| [Limits and naming rules](design/limits.ja.md) | Size and time limits, error codes, ranges of setting values, type limits, and the characters allowed in names |
| [Errors and logs](design/errors-and-logs.ja.md) | Channels for each kind of information, kinds of failure, when the process stops and how to recover, rules for errors, log lines and the list of events, audit lines, and what errors and logs must not contain |
| [Internal architecture](design/architecture.ja.md) | Responsibilities and their boundaries, storage, the delivery scheduler, snapshots, and invariants |
| [Storage engine](design/storage-engine.ja.md) | The files of the KV Store, the state after a crash, steps, range deletion, large values, failures, limits, and metrics |
| [Columnar storage](design/columnar-storage.ja.md) | The internal columnar projection of large tables (the `.cpart` files of the Columnar Store), the tables it covers, read consistency, structure, compression and ZoneMaps, physical removal of deleted data, failures, isolation from the OLTP cache, limits, and metrics |

## Plans

| Document | Contents |
| --- | --- |
| [Roadmap](roadmap.ja.md) | The order of implementation, the conditions for completing each milestone, and the means of verification |

## Reading order by reader

* **If you want to use OsmiaDB:** Guarantees → Objects and namespaces → Tables → Events → Tasks → Streams → Queues → Consumers → Schedules → Types → Transactions → Tenants
* **If you want to operate OsmiaDB:** Guarantees → Operations → System views → High availability → Authentication and authorization → Limits and naming rules
* **If you implement OsmiaDB:** Guarantees → Design principles → Internal architecture → each design document
