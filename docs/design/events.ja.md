# EVENT

`EVENT` は、起きた事実を追記だけで残すログのオブジェクトである。宣言したテナントの担当 Tenant Shard（`TENANT KEY` を宣言しない場合は Global Shard）に置き、同じ区画（1 つのテナント、またはテナントなしの全体。ほかの文書でいうパーティション）のトランザクションから `EMIT INTO` で追記する。`EVENT` に書いたイベントは書き換えず、未来の可視時刻や名前付き予約も持たないため、コミットした瞬間に読み取りと購読から見える。

名前空間内の一意性は[オブジェクトと名前空間](objects.ja.md#名前の一意性)に、DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE EVENT`

```sql
CREATE EVENT [IF NOT EXISTS] <event> [ (
  { <列の定義> | <CHECK 制約> | <既定の LINK> }, ...
) [ TENANT KEY (<列>) ] ] [ SET <項目> = <値>, ... ];
ALTER EVENT <event> SET <項目> = <値>, ...;
ALTER EVENT <event> <操作>;
DROP EVENT [IF EXISTS] <event>;
TRUNCATE EVENT <event>;
```

```sql
CREATE TENANT TYPE billing.workspace_id AS UUID;

CREATE EVENT billing.order_paid (
  workspace_id billing.workspace_id,
  order_id     INT64,
  amount       DECIMAL(12, 2),
  CHECK (amount >= 0)
) TENANT KEY (workspace_id)
  SET max_age = 30d, max_bytes_per_tenant = 256MiB;
```

* **列・スコープ・制約・リンク：**
  * `EVENT` は `0` 個以上の型付き列、`CHECK` 制約、既定の非強制 [`LINK`](tables.ja.md#リンク)、および閉じ括弧 `)` の直後の後置句として最大 `1` つの `TENANT KEY (<列>)` を持つ（`0` 列で `(...)` を省いた `EVENT` は Global Shard に置かれる）。空の `()` と空の `SET` は構文エラー（`SQL_SYNTAX`）とする。
  * 列に使える型（[`NULL`](types.ja.md#null) の非 `Nullable` コレクション不変条件を含む）、`DEFAULT <式>`、[生成列](tables.ja.md#生成列)（`AS (<式>) STORED`）、[`CHECK` 制約](tables.ja.md#check-制約)、`_` で始まる名前の予約（[名前の規則](limits.ja.md#名前の規則)）、ならびに列数（`1,000`）・`CHECK` 制約数（`64`）・リンク数（`64`）の上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）は、テーブルおよび Stream と同じ規則に従う。
  * 後置 `TENANT KEY (<列>)` を宣言した `EVENT` はテナント分割された `EVENT` となり、`<列>` の[テナント型](types.ja.md#テナント型)と値によって各イベントの所属テナントと担当 Tenant Shard が決まる（[宣言](tenants.ja.md#宣言)）。`TENANT KEY` を宣言しない `EVENT` は Global Shard に置かれる。
  * `PRIMARY KEY`、`UNIQUE` 制約、`INDEX`、`AUTO_INCREMENT`、強制リンク（`LINK ... ENFORCED`）、行の `TTL`、および `SHARED` は持たない（`SHARED` は文法上書けず、`LINK ... ENFORCED` を含むそれ以外は `INVALID_REQUEST` とする。保持期間中のイベントがテーブルの親行の削除を止めないようにするためである）。
  * イベント 1 件の大きさ（`DEFAULT` 適用と生成列計算後の全定義列の符号化値と `_headers` の合計）の上限は `1 MiB` とし、超える場合は `SIZE_LIMIT_EXCEEDED` とする（保持容量の数え方は、定義列の符号化値と `_headers` の合計バイト数と `64` バイトのうち大きい方とする。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。

## `EMIT INTO` とシステム列

```sql
EMIT INTO <event> [ (<列>, ...) { VALUES (<式>, ...), ... | <クエリ> } ]
  [ON ROW ERROR SKIP]
  [RETURNING <列>, ...];
```

```sql
EMIT INTO billing.order_paid (order_id, amount, _headers)
  VALUES ($order_id, $amount, MAP['traceparent' => $traceparent])
  RETURNING _event_id;
```

```sql
-- クエリの結果を ORDER BY の順でそのまま発行する（<クエリ> は WITH から始めてもよい）
EMIT INTO billing.order_paid (order_id, amount)
  SELECT o.order_id, o.amount
  FROM billing.orders AS o
  WHERE o.status = 'PAID' AND <条件>
  ORDER BY o.order_id;
```

* `EVENT` への `EMIT INTO` はテーブルへの `INSERT INTO` と同じ形をとる。入力には `VALUES (<式>, ...), ...` または `<クエリ>`（`SELECT` 文。`WITH` から始めてもよい）を書け、`<クエリ>` の発行順序は `ORDER BY` で決める。
* `EVENT` への `EMIT` は、同一区画のトランザクション（`ExecuteTx` または対話型 `Transaction`）からの同期 `EMIT INTO` だけを受け付ける。`EMIT ASYNC INTO <event>`、`ORDERING KEY` 句、専用の `HEADERS` 句、`VISIBLE AT` / `VISIBLE AFTER` / `NAMED` 句、`VALUES (...) FROM ...` 構文、および `CANCEL ON <event>` は持たない（`EVENT` では処理の順序をイベント側ではなく購読する [`TASK`](tasks.ja.md#配り方と親の不在確認) 側で宣言する）。
* **ヘッダ（`_headers`）：** ヘッダは専用の句ではなく、書き込み可能なシステム列 `_headers`（型は `Map(STRING, STRING)`）として列の並びに書く。省略した場合は空のマップ `MAP[]` が入る。キーと値の文字種・個数・合計サイズの上限（合計 `16 KiB`、`64` 個まで、キーは `64` バイト以内）は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)および[名前の規則](limits.ja.md#名前の規則)に従う。`_headers` 以外のシステム列を `EMIT INTO` の書き込み対象列に書いた場合は `INVALID_REQUEST` とする。
* `TENANT KEY (<列>)` を宣言した `EVENT` への `EMIT INTO` では、テーブルへの `INSERT` と同じく `TENANT KEY` の列を省略でき、リクエストの `tenant.id` が自動で補われる（明示した値が `tenant.id` と異なる場合は `TENANT_MISMATCH`）。`0` 列の `EVENT`（またはすべての列を省略できる `EVENT`）では列の並びと `VALUES` を省いて `EMIT INTO <event>` と書ける。
* Row-Indexed な形（`VALUES` または句なしの単独 `FROM unnest($<名前>)`）の `EMIT INTO <event>` には [`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けられる（一般の `<クエリ>` には付けられず `INVALID_REQUEST` とする）。

| システム列 | 型 | 内容 |
| --- | --- | --- |
| `_event_id` | `UUID` | イベントの ID（リーダーが採番する UUIDv7）。インスタンス全体で一意であり、変わらない |
| `_seq` | `UINT64` | 同じ `EVENT` の同じ区画の中で一意な番号。コミットの順に増える |
| `_emitted_at` | `TIMESTAMP` | コミット時刻（OS の時計。[時刻](transactions.ja.md#時刻)の規則 2） |
| `_headers` | `Map(STRING, STRING)` | 利用者のヘッダ。`EMIT INTO` で書け、省略時は `MAP[]` |
| `_caused_by` | `Array(UUID)` | 同じトランザクションの中で決着した [`TASK`](tasks.ja.md) の重複のない `_task_id` の並び（決着順、決着がなければ `ARRAY[]`） |

* `EVENT` は `_visible_at`、`_ordering_key`、`_name`、`_receipt` を持たない。
* **`RETURNING`：** `_event_id`、`_headers`、および定義列（生成列を含む）は一括トランザクション（`ExecuteTx`）と対話型トランザクション（`Transaction`）のどちらでも返せる。コミットの時点で決まる `_seq`、`_emitted_at`、`_caused_by`（およびそれらを含む `RETURNING *`）は一括の `ExecuteTx`（`dry_run = false`）でのみ返せ、対話型 `Transaction`・`ExecuteTx(dry_run = true)`・および `SqlStep.step_params` からの参照では `INVALID_REQUEST` とする（[一括トランザクションの結果](transactions.ja.md#一括トランザクションの結果)、[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。

## `EVENT` を読む

```sql
SELECT e._seq, e._emitted_at, e.order_id, e.amount
FROM billing.order_paid AS e
WHERE e._seq > $last_seq
ORDER BY e._seq;
```

* コミットしたイベントは、その直後のスナップショットから即座に見える（同じトランザクション内の後続ステップの読み取りには、コミット時に `_seq`・`_emitted_at` が確定するため現れない）。
* `FROM <event>` は、`Query`、読み取り専用および書き込み可能な `ExecuteTx` / `Transaction`、ならびに [`Watch`](api.ja.md#watch-とウォーターマーク) から読める。`SELECT *` は上の 5 つのシステム列を固定の順で先頭に並べ、その後ろに定義列（`TENANT KEY` 列を含む）を DDL の定義順で返す。
* `_seq` は同じ区画の中でコミット順に単調に増える（欠番が生じることがあるため、連番であることは約束しない）。後から小さい `_seq` が現れることはないため、`WHERE _seq > $last_seq ORDER BY _seq` で読めば読み落としは起きない。
* 読んだ位置を保存して続きを読むクライアントは、`_seq` とともに応答の `watermark` を保存し、次の読み取りの `min_watermark` に渡す。過去の時点へバックアップから復元した後は、切り捨てられたイベントの `_seq` が新しいイベントに再び使われうるためである（`WATERMARK_INVALID` を受けたときは先頭から読み直し、`_event_id` で重複を除く）。
* **範囲の絞り込みと競合範囲：** `FROM <event>` に `_seq` または `_emitted_at`（`CROSS TENANT` クエリでは `TENANT KEY` 列を含む）の条件を書くと、走査範囲がその区間に狭まる（[`EXPLAIN`](sql.ja.md#explain) は `object_type = 'EVENT'`、`key_type = 'EVENT_SEQ'`、`read_scope = 'RANGE'` を返す）。`_emitted_at` の索引は `TASK` の `ON EVENT ... START AT TIMESTAMP` に使う（`max_age` の削除は区画の古い `_seq` の順に行う）。OS の時計が後ろへ動いた後は、読み落としを防ぐため `_emitted_at` 条件で走査する範囲が条件より広くなることがある。書き込み可能なトランザクション内で `FROM <event>` を読んだ場合は、走査した範囲を読んだ範囲に記録し、その範囲への並行 `EMIT`・削除と競合する（[競合の条件](transactions.ja.md#競合の条件)）。ページングで補う一意なキーは `_seq` である（[ページング](api.ja.md#ページング)）。

## 容量と保持期間

| 項目 | 既定値 | 範囲 | 内容 |
| --- | --- | --- | --- |
| `max_age` | `NULL`（消さない） | `1s` 以上、または `NULL` | 保持期間を過ぎたイベントを、区画の古い側から順に**背景の処理だけで**消す（`EMIT` の中では一切消さない）。OS の時計と削除時計 `D` の両方で判定し（[時刻](transactions.ja.md#時刻)の規則 4）、背景の削除が確定するまでは容量を占有する |
| `max_bytes` | `NULL`（上限なし） | `1MiB` 以上、または `NULL` | 1 シャードあたりの容量の上限。超える `EMIT INTO` は `BUFFER_FULL` で拒否する |
| `max_bytes_per_tenant` | `NULL`（上限なし） | `1MiB` 以上、または `NULL` | 1 テナントあたりの容量の上限（`TENANT KEY` 付き `EVENT` のみ。非テナント `EVENT` への非 `NULL` 指定は `INVALID_REQUEST`）。超える `EMIT INTO` は `TENANT_QUOTA_EXCEEDED` で拒否する |

* **満杯時は常に拒否し、`DROP_OLDEST` と `on_full` は持たない：** `EVENT` が `max_bytes` または `max_bytes_per_tenant` に達しているときの `EMIT INTO` は常に `BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED`（`metadata` に `objectType = "EVENT"`、`objectName = "<名前空間>.<名前>"` 付き）で拒否する。テナント別の古いイベント追い出しがログに飛び飛びの穴を作って以後の `EMIT` を遅くすることと、`TASK` がまだ写していないイベントを負荷急増時に黙って失うことを防ぐためである。
* `max_bytes_per_tenant` は 1 テナントの使いすぎを抑える上限であり、空きの予約ではない。同じシャードの他のテナントが `max_bytes` を使い切れば、自身の `max_bytes_per_tenant` に余りがあっても `BUFFER_FULL` で断られる。`ALTER EVENT` で上限を現在の保持量より低く引き下げた場合は、既存イベントを即座には消さず、保持量が新しい上限を下回るまで新規の `EMIT INTO` を断る。
* **時計の進みと `PURGE TENANT` の穴に関する限界：**
  * OS の時計が進んでいた間に書かれたイベントは、時計を戻した後もその未来の `_emitted_at` まで `max_age` に達せず、同じ区画の後に続くイベントの `max_age` 削除もそのイベントが消えるまで待つ（[時刻の限界](transactions.ja.md#時刻の限界)）。
  * 大量のイベントを持つテナントを `PURGE TENANT` で消すと、それより前に書かれた他テナントのイベントが `max_age` 等で消えてセグメントが回収されるまでログの穴の記録が残り、以後の `EMIT` がわずかに遅くなりうる（`max_age` を設定していない場合は残る）。

## 変更、削除、権限、観測

* **`ALTER EVENT`：** `SET` の 3 項目（`max_age`、`max_bytes`、`max_bytes_per_tenant`）と、物理書き換えを伴わない列・リンク・`CHECK` 制約の即時オンライン変更（[変更できるもの](schema-changes.ja.md#変更できるもの)の Stream と同じ範囲）を `ExecuteCatalogTx` で即座に行える。`TENANT KEY` は作成後に変更できない。
* **`TASK` からの依存保護（`DEPENDENTS_EXIST`）：** いずれかの `TASK` が `ON EVENT` で写している列の `DROP COLUMN`・`RENAME COLUMN`・型の変更、およびいずれかの `TASK` が購読している `EVENT` の `DROP EVENT` は、`DEPENDENTS_EXIST` で拒否する。`RENAME COLUMN` も拒否するのは、`TASK` が写す列を名前で対応付けており、改名を許すと `osmia schema inspect` の出力から同じ `TASK` を再現できなくなるためである。`CREATE CONSUMER ... ON <event>` は作れない（`INVALID_REQUEST`）。
* **`TRUNCATE EVENT` と `PURGE TENANT`：** `TRUNCATE EVENT <event>` はそのトランザクションの区画のイベントをすべて範囲削除する。`TASK` がまだ写していないイベントも消え、購読している `TASK` は欠けを記録して残っている最初のイベントから写しを続ける（[`ON EVENT` の写し方](tasks.ja.md#on-event-の写し方)）。`PURGE TENANT [FORCE]` はそのテナントの全 `EVENT` のデータを消す（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。
* **ディスク空き不足（`DISK_FULL`）と静止（`PAUSE BACKGROUND`）：** 担当シャードが [`DISK_FULL`](operations.ja.md#ディスクの空きと書き込みの失敗) の間は `EMIT INTO <event>` を `DISK_FULL` で断り、容量を空ける `TRUNCATE EVENT`・`DROP EVENT`・`PURGE TENANT` および期限到来済みの背景 `max_age` 削除は受け付ける。[`PAUSE BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製)（`background_paused = TRUE`）の間は背景の `max_age` 削除を止める。
* **権限：** `EVENT` に対するオブジェクト権限は、`EMIT`（`EMIT INTO <event>`）、`SELECT`（`FROM <event>` の `Query`・トランザクション読み取り・`Watch`）、`TRUNCATE`（`TRUNCATE EVENT <event>`）、および `SUBSCRIBE`（その `EVENT` を `CREATE TASK ... ON EVENT` の上流に指定する。`TASK` を置く名前空間の `CREATE` も必要）の 4 つである（[権限](security.ja.md#権限)）。作成・変更・削除には名前空間の `CREATE`・`ALTER`・`DROP` が要る。
* **観測：** 定義と設定は [`system.events`](system-views.ja.md#systemevents)、全体稼働集計は [`system.event_stats`](system-views.ja.md#systemevent_stats)、テナント別稼働集計は [`system.event_tenants`](system-views.ja.md#systemevent_tenants) で確認できる。容量と発行数の監視指標は、既存の `osmia_buffer_events`・`osmia_buffer_size_bytes`・`osmia_buffer_max_size_bytes` および `osmia_emitted_events_total` の `object_type` ラベルに `'EVENT'` を加える（[監視指標](operations.ja.md#監視指標)）。
