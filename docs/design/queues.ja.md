# Queue

`Queue` は、「1 回だけ実行すべき仕事（ジョブ・コマンド・他テナント軸への更新指令）」のための 1 オブジェクト完結の競合ワークキューである。型付きスキーマ・単一の競合消費状態（待機・配信中・再配信待ち・先送り待ち）・専用 DLQ・完了イベント記録を 1 つのオブジェクト名で一体として持ち、`ACK` または DLQ 移行が確定した時点でイベント本体を即座に回収する。

Table・Stream・Queue・Schedule の役割分担と使い分けは[オブジェクトと名前空間](objects.ja.md#streamconsumerqueueschedule)に、イベントの構造・`EMIT`・`EMIT ASYNC INTO`・時刻指定イベント・`CANCEL` は[Stream](streams.ja.md)に、配信状態・`receipt`・公平配信・順序キー・決着・DLQ・完了記録は[Consumer](consumers.ja.md)に、DDL の設定項目の書き方とオンライン変更は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE QUEUE`

```sql
CREATE QUEUE [IF NOT EXISTS] <queue> [ (
  { <列の定義> | <制約の定義> | <リンクの定義> }, ...
) [ TENANT KEY (<列>) ] ] [ WITH (<項目> = <値>, ...) ];
ALTER QUEUE <queue> SET (<項目> = <値>, ...);
ALTER QUEUE <queue> <操作>;
```

| 要素 | 構文 |
| --- | --- |
| `<列の定義>` | `<列> <型> [ DEFAULT <式> \| AS (<式>) STORED ]` |
| `<制約の定義>` | `[CONSTRAINT <名前>] CHECK (<条件>)` |
| `<リンクの定義>` | `LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)]` |
| `TENANT KEY (<列>)` | 閉じ括弧 `)` の直後に置く後置スコープ句（[宣言](tenants.ja.md#宣言)）。省略すると Global Shard のグローバル Queue になる |
| `WITH (<項目> = <値>, ...)` | 容量上限・配信・再試行・DLQ・完了記録の設定（下表） |

```sql
-- テナント分割された型付きジョブ実行用 Queue
CREATE TENANT TYPE billing.workspace_id AS UUID;
CREATE TYPE        billing.invoice_id   AS UUID;

CREATE QUEUE billing.payment_retries (
  workspace_id billing.workspace_id,
  invoice_id   billing.invoice_id,
  attempt_note Nullable(STRING)
) TENANT KEY (workspace_id) WITH (
  max_size                = '4 GiB',
  max_size_per_tenant     = '64 MiB',
  max_inflight_per_tenant = 4,
  ack_wait                = '30 seconds',
  max_deliver             = 10
);

-- グローバルな 1 対 1 の型付きジョブ実行用 Queue（Global Shard）
CREATE QUEUE email.welcome_jobs (
  recipient STRING,
  template  STRING DEFAULT 'welcome'
) WITH (
  max_size     = '2 GiB',
  max_inflight = 16,
  ack_wait     = '30 seconds'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `max_size` | `NULL`（上限なし） | 1 シャードあたりの未決着イベント（未可視・待機・処理中）の容量の上限。達している間の同期 `EMIT INTO` および `REDRIVE FROM dead_letters(<queue>)` は `BUFFER_FULL` で拒否する（`ALTER QUEUE` で現在の保持量を下回る値へ引き下げた場合は、既存イベントを破棄せず下回るまで新規の同期 `EMIT INTO`・`REDRIVE` を `BUFFER_FULL` で拒否し、Outbox 配送は待機させる） |
| `max_size_per_tenant` | `NULL`（上限なし） | テナントごとの未決着イベントの容量の上限。`TENANT KEY` を宣言した Queue にだけ設定でき、グローバル Queue に非 `NULL` を指定した場合はエラー（`INVALID_REQUEST`）とする。達している間のそのテナントへの同期 `EMIT INTO` および `REDRIVE` は `TENANT_QUOTA_EXCEEDED` で拒否する（`ALTER QUEUE` で現在の保持量未満へ引き下げた場合も既存イベントは破棄せず、下回るまで新規の同期 `EMIT INTO`・`REDRIVE` を拒否し Outbox 配送は待機させる） |
| `max_inflight_per_tenant` | `16`（`TENANT KEY` Queue のみ） | 1 つのテナントについて同時に処理中にできるイベントの数（`1`〜`1,000`）。`TENANT KEY` Queue にだけ指定でき、グローバル Queue に指定した場合は `INVALID_REQUEST` とする |
| `max_inflight` | `16`（グローバル Queue のみ） | グローバル Queue 全体で同時に処理中にできるイベントの数（`1`〜`10,000`）。グローバル Queue にだけ指定でき、`TENANT KEY` Queue に指定した場合は `INVALID_REQUEST` とする |
| `ack_wait` | `'30 seconds'` | 配信してから決着を待つ時間。過ぎたら `receipt` を失効させ、指数バックオフ付きで再配信する（`deliver_count` が `max_deliver` 以上なら DLQ へ移す） |
| `max_deliver` | `20` | 先送り後の再配信を除いた配信の最大回数。この回数以上に達し、最後の配信が `NAK` か期限切れで終わったら DLQ へ移す |
| `max_defer` | `100` | `DEFER` で先送りできる最大回数。この回数以上に達した状態でさらに `DEFER` されたら DLQ へ移す |
| `retry_delay_min` | `'1 second'` | 遅延未指定の `NAK` または `ack_wait` 期限切れの後、最初に再配信するまでの待ち時間 |
| `retry_delay_max` | `'5 minutes'` | 遅延未指定の `NAK` または `ack_wait` 期限切れの後の待ち時間の上限 |
| `dead_letter_max_age` | `NULL`（上限なし） | DLQ に移したイベントを保持する期間 |
| `dead_letter_max_size` | `NULL`（上限なし） | 1 シャードあたり DLQ に保持する容量の上限。超えたらそのシャードの古い DLQ イベントから削除する |
| `dead_letter_max_size_per_tenant` | `NULL`（上限なし） | 1 シャードあたり、1 つのテナントについて DLQ に保持する容量の上限。超えたらそのテナントの古い DLQ イベントから削除する。`TENANT KEY` を宣言した Queue にだけ設定でき、グローバル Queue に非 `NULL` を指定した場合はエラー（`INVALID_REQUEST`）とする |
| `completed_max_age` | `'24 hours'` | [`completed_events(<queue>)`](consumers.ja.md#完了したイベントの記録と因果リンク) に完了・隔離の記録を保持する期間。`'0 seconds'` で無効化でき、`NULL` は指定できない |
| `completed_max_size` | `'64 MiB'` | 1 シャードあたり `completed_events(<queue>)` に保持する完了記録の容量の上限。超えたら古い記録から削除する（`NULL` は指定できない） |

* **単一オブジェクトによる競合消費モデル：**
  * Queue はそれ自身が単一の消費窓口であり、`CREATE CONSUMER ... ON <queue>` および `SEEK CONSUMER <queue>` は実行できない（対象種別が違うため `OBJECT_NOT_FOUND` とする）。1 つの Queue に複数の `Consume` ストリーム（ワーカー）をつなぐと、ワーカー間でイベントを競合消費して負荷分散する。
  * Queue は未処理の仕事を時間経過や満杯で黙って捨てないため、`max_age` と `on_full`（`'DROP_OLDEST'`）を持たず、初期位置 `START AT` も持たない（`WITH` の 14 項目はすべて永続属性であり、すべて `ALTER QUEUE <queue> SET (...)` でオンライン変更でき、[`system.queues`](system-views.ja.md#systemqueues) の列と 1 対 1 に対応する）。
  * イベントが `ACK` で完了するか、`TERM`・`max_deliver` 到達・`max_defer` 到達によって DLQ へ移った時点で、そのイベントは Queue 本体（および `max_size` / `max_size_per_tenant` の計算対象）から即座に除かれる。DLQ の容量は `dead_letter_max_size_per_tenant` と `dead_letter_max_size` で、完了記録の容量は `completed_max_size` でそれぞれ独立に管理する（Queue で `REDRIVE` により戻したイベントは Queue 本体に数え、DLQ の容量には数えない）。
* **列・スコープ・リンク・オンライン変更：**
  * 列の型、`DEFAULT`、生成列、`CHECK` 制約、非強制 [`LINK`](tables.ja.md#リンク)（同じテナント型のテーブル、グローバル Queue では `GLOBAL` テーブル、および `SHARED` テーブルへのパス参照）、ならびに後置 `TENANT KEY (<列>)` の規則は [`CREATE STREAM`](streams.ja.md#create-stream) と同じである（`0` 列で `(...)` を省いた Queue には文法上 `TENANT KEY` を書けない。`SHARED`、`PRIMARY KEY`、`UNIQUE`、`INDEX`、`AUTO_INCREMENT`、`LINK ... ENFORCED`、`TTL` は持たない）。
  * `ALTER QUEUE` による設定変更と列・`Struct` フィールド・リンク・`CHECK` 制約・名前の即時オンライン変更、`DROP QUEUE [IF EXISTS] <queue> [CASCADE]`、および `TRUNCATE QUEUE <queue>` の規則は、[変更できるもの](schema-changes.ja.md#変更できるもの)、[削除](schema-changes.ja.md#削除)、および [`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge) にある。
* **発行・決着・DLQ：**
  * イベントの発行（同期 `EMIT INTO <queue>`、非同期 `EMIT ASYNC INTO <queue>`、時刻指定 `VISIBLE AT` / `VISIBLE AFTER`、`NAMED`）、および未可視予約の取り消し（`CANCEL ON <queue> { RECEIPT <式> | NAMED <式> }`）は Stream と同じ構文・同じ規則で働く。
  * 配信状態、`receipt`、テナント間ラウンドロビン公平配信、順序キー（`ORDERING KEY`）、決着（`ACK / NAK / DEFER / TERM ON <queue> <receipt>`）、DLQ への直接投入（[`INSERT INTO dead_letters(<queue>)`](consumers.ja.md#直接投入)）・再投入（`REDRIVE FROM dead_letters(<queue>)`）・削除（`DELETE FROM dead_letters(<queue>)`）、および `completed_events(<queue>)` と `_caused_by` は [Consumer](consumers.ja.md) と同じ規則で働く。ただし Queue での `REDRIVE FROM dead_letters(<queue>)` は DLQ から Queue 本体の待機列へイベントを戻すため、`max_size`（超過時は `BUFFER_FULL`）と `max_size_per_tenant`（超過時は `TENANT_QUOTA_EXCEEDED`）の上限検査を行う（`EV-9`）。`ALTER QUEUE ... RENAME TO` で名前を変えると、旧名を購読している `Consume` ストリームは `OBJECT_NOT_FOUND` で終わる（[変更できるもの](schema-changes.ja.md#変更できるもの)）。

## Queue を読む

```sql
SELECT q._seq, q._state, q._deliver_count, q._due_at, q._last_error,
       q.invoice_id, q.attempt_note
FROM unsettled_events(billing.payment_retries) AS q
WHERE q._state IN ('INFLIGHT', 'RETRY_WAITING', 'DEFERRED')
ORDER BY q._due_at ASC;
```

| 読みたいもの | 書き方 | 送れる RPC |
| --- | --- | --- |
| Queue に残っている未決着の可視イベント（待機・配信中・再配信待ち・先送り待ち） | `FROM unsettled_events(<queue>)` | `Query`、読み取り専用の `ExecuteTx` / `Transaction` |
| まだ見えていない、時刻指定のイベント | `FROM scheduled_events(<queue>)` | `Query`、`ExecuteTx`、`Transaction`、`Watch` |
| Queue の DLQ | `FROM dead_letters(<queue>)` | `Query`、`ExecuteTx`、`Transaction`、`Watch` |
| Queue が完了または DLQ 隔離したイベントの終結記録（ペイロードなし） | `FROM completed_events(<queue>)` | `Query`、読み取り専用の `ExecuteTx` / `Transaction` |

* **未決着イベントの配送状態付き読み取り（`FROM unsettled_events(<queue>)`）：** Queue の可視イベントはそれ自身が単一消費窓口の未決着イベントであるため、`unsettled_events(<queue>)` は [`unsettled_events(<consumer>)`](consumers.ja.md#未決着イベントを読む) と完全に同一のスキーマ（基本システム列 8 列＋配送状態 7 列 `_state`・`_delivered_at`・`_due_at`・`_deliver_count`・`_defer_count`・`_redrive_count`・`_last_error` の計 15 システム列の後ろに Queue の定義列）および静的な走査パス（`ORDERING_KEY`・`DELIVERY_STATE`・`EVENT_SEQ`）で働く（裸の `FROM <queue>` を書いた場合は、4 つのテーブル値関数を案内する `INVALID_REQUEST` とする）。`scheduled_events(<queue>)`（8 列＋`_receipt`＋定義列）、`dead_letters(<queue>)`（8 列＋DLQ 6 列＋定義列）、および `completed_events(<queue>)`（終結システム列 8 列＋末尾の `TENANT KEY` 列）の規則も、[Stream を読む](streams.ja.md#stream-を読む)および [Consumer](consumers.ja.md#未決着イベントを読む) と同じである。必要な読み取り権限は、4 面すべてで対象 Queue の `SELECT` 権限（`CROSS TENANT` クエリではそのテナント型の `CROSS TENANT SELECT`、`LINK` をたどる場合はたどり先テーブルの `SELECT` も）に統一される（[権限](security.ja.md#権限)）。
* **読み取り専用 RPC 境界によるワーカー競合の排除：** `unsettled_events(<queue>)` と `completed_events(<queue>)` は読み取り専用の `Query` RPC（単一パーティションの `SELECT` または横断の `CROSS TENANT [EXCLUDING FENCED] SELECT`）および `read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)（`ExecuteTx` および `Transaction`、単一パーティションの `SELECT`）でのみ実行でき、書き込み可能な `ExecuteTx` / `Transaction`（`read_only = false`）または `Watch` の文の中で参照した場合はエラー（`INVALID_REQUEST`）とする（[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)）。これにより、単一スナップショット上の一括読み取りや複数ページ走査を保ちつつ、書き込みトランザクションが並行ワーカーの配信・`EXTEND`・`ACK` と OCC 競合（`TX_CONFLICT`）を起こす構造そのものをなくす（予約の `_receipt` 検索・取り消しに使う `scheduled_events(<queue>)` と、DLQ の調査・`REDRIVE`・`DELETE` に使う `dead_letters(<queue>)` は書き込みトランザクションと `Watch` でもそのまま使える）。

## 一時停止

```sql
{ PAUSE | RESUME } QUEUE <queue>;
```

```sql
PAUSE QUEUE email.welcome_jobs;
RESUME QUEUE email.welcome_jobs;
```

* Queue の配信を一時的に止める運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。必要な権限は対象 Queue の `PAUSE` 権限である（[権限](security.ja.md#権限)）。
* `PAUSE QUEUE` は Meta Shard で確定した後、全データシャードへ停止を通知して適用を確認（応答しないシャードがある場合は Schema Lease の満了を待つ）してから成功を返す。成功を返した後、`RESUME QUEUE` まで、その Queue はどのシャードからも配信しない（`EV-10`）。
* 配信中イベントの決着・`EXTEND` 受付、停止中の `ack_wait` 期限経過、`EMIT` の受付、`INSERT INTO dead_letters()`・`REDRIVE`・`DELETE FROM dead_letters()`、`Consume` ストリームを維持する振る舞い、およびすでに同状態にあるときの全シャード適用確認バリア付き収束応答（`changed = false`）は、[`PAUSE / RESUME CONSUMER`](consumers.ja.md#一時停止) と同じである。状態は [`system.queue_stats`](system-views.ja.md#systemqueue_stats) で見られる。

## Queue から Stream への移行

最初は単一ワーカー向けの `Queue` として作った処理を、後から複数サービスの独立購読やリプレイが必要なドメインイベント `Stream` へ発展させる場合は、次の 2 段階で無停止に移行する。

1. **並走期間（発行先の切り替え）：** 新しい `CREATE STREAM <新名> (...)` と `CREATE CONSUMER <ワーカー1> ON <新名>`（および追加の購読 Consumer）をマイグレーションで追加する。ワーカー側で旧 Queue と新 Consumer の両方を購読した状態で、発行側を `EMIT [ASYNC] INTO <新名>`（テーブルの[削除フック](tables.ja.md#行の削除で発行するイベントon-delete-emit-into)が旧 Queue へ発行している場合は、`ALTER TABLE` で新 Stream へ発行する削除フックを加えてから旧 Queue への削除フックを外す）へ切り替える。
2. **ドレイン確認と旧 Queue の削除：** [`system.queue_stats`](system-views.ja.md#systemqueue_stats) で旧 Queue の `pending_count`・`inflight_count`・`scheduled_event_count`・`dead_letter_count` がすべて `0` になり、かつ `CROSS TENANT` で読む [`system.outbox`](system-views.ja.md#systemoutbox) に旧 Queue 宛ての未配送イベントが残っていないことを確かめたうえで、ワーカーから旧 Queue の購読を外し、`DROP QUEUE <旧名>`（`osmia migrate diff --drop <旧名>`）で削除する。
