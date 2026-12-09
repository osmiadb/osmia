# Stream

Table と Stream の関係および Stream と Consumer の概念は[オブジェクトと名前空間](objects.ja.md#stream-と-consumer)に、イベントの購読・配信・DLQ は[Consumer](consumers.ja.md)に、DDL の設定項目の書き方とオンラインでの変更は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE STREAM`

```sql
CREATE STREAM [IF NOT EXISTS] <stream> [ (
  { <列の定義> | <制約の定義> }, ...
) ] [ WITH (<項目> = <値>, ...) ];
ALTER STREAM <stream> SET (<項目> = <値>, ...);
ALTER STREAM <stream> <操作>;
```

| 要素 | 構文 |
| --- | --- |
| `<列の定義>` | `<列> <型> [ DEFAULT <式> \| AS (<式>) STORED ]` |
| `<制約の定義>` | `[CONSTRAINT <名前>] CHECK (<条件>)` |
| `WITH (<項目> = <値>, ...)` | 保持方式と期間・容量の上限（下表） |

```sql
-- 0 列かつすべての設定項目が既定値の Stream
CREATE STREAM events;

-- 1 対多の型付きイベント配信用 Stream（名目型・DECIMAL・CHECK 制約、Seek / Replay 対応）
CREATE STREAM billing.invoice_paid (
  invoice_id billing.invoice_id,
  amount     DECIMAL(12, 2),
  paid_at    TIMESTAMP DEFAULT NOW(),
  CHECK (amount >= 0)
) WITH (
  retention           = 'LIMITS',
  max_age             = '7 days',
  max_size            = '10 GiB',
  max_size_per_tenant = '100 MiB',
  on_full             = 'REJECT'
);

-- 1 対 1 の型付きジョブ実行用 Stream（消費後に破棄、最大 1 Consumer、Seek 不可）
CREATE STREAM email.welcome_jobs (
  user_id account.user_id,
  email   STRING
) WITH (
  retention = 'WORKQUEUE',
  max_size  = '2 GiB'
);

-- ペイロード列を持たない 0 列の Stream（Schedule の定期発火や起床シグナル用）
CREATE STREAM billing.daily_report_ticks WITH (
  retention = 'WORKQUEUE'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `retention` | `'LIMITS'` | `'LIMITS'` は期間と容量の範囲で保持し、`0` 個以上の Consumer が購読でき、`SEEK` ができる。`'WORKQUEUE'` は最大 `1` 個の Consumer が購読でき、消費されたら破棄する |
| `max_age` | `NULL`（上限なし） | 保持する期間。イベントが見えるようになった時点から数える。過ぎたイベントは未消費であっても削除する |
| `max_size` | `NULL`（上限なし） | 1 シャードあたりの Stream の容量の上限 |
| `max_size_per_tenant` | `NULL`（上限なし） | テナントごとの容量の上限 |
| `on_full` | `'REJECT'` | 上限に達したときの挙動。`'REJECT'` はその `EMIT` を含むトランザクションをアボートする（`STREAM_FULL`。テナントごとの上限では `TENANT_QUOTA_EXCEEDED`）。`'DROP_OLDEST'` はそのシャード内の古いイベントから削除する |

* **列と制約：**
  * Stream は `0` 個以上の型付き列と `CHECK` 制約を持つ。列に使える型（[`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の全スカラー型、`Nullable`、`Array`、`Struct`、`Map`、`JSON`、`BYTES`、および[名目型](types.ja.md#名目型)）、`DEFAULT <式>`、[生成列](tables.ja.md#生成列)（`AS (<式>) STORED`）、[`CHECK` 制約](tables.ja.md#check-制約)、名前を省略した制約への自動命名（`_..._check` / `_check`。[制約](tables.ja.md#制約)）は、テーブルと同じ規則に従う。空の `()` と空の `WITH ()` は文法外（`SQL_SYNTAX`）とする。
  * 列と制約の名前の予約（`_` で始まる名前の禁止、`INVALID_VALUE`）と一意性の範囲、ならびに列数と `CHECK` 制約数の上限は、[名前の一意性](objects.ja.md#名前の一意性)と[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
  * `PRIMARY KEY`、`UNIQUE` 制約、`INDEX`、`AUTO_INCREMENT`、[`LINK`](tables.ja.md#リンク)、行と列の `TTL`、`TENANT KEY`、`SHARED`、`TIME KEY`、`DEDUP KEY`、および `SUBJECT KEY` は持たない。指定した場合はエラー（`INVALID_REQUEST`）とする。
    * `LINK` を持たない理由は [Append-Only テーブル](tables.ja.md#宣言と制約の規則)と同じである（保持期間や DLQ に残るイベントが通常テーブルの親行の `DELETE` を止め続けないようにするため。ID の型安全は同じ名目型を使うことで保証する）。
    * テナント分離は列宣言ではなく、各イベントがシステム属性（`_tenant`）として持つトランザクションのテナント ID で自動的に働く（[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
* **保持設定と `ALTER STREAM`：**
  * 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
  * 保持方式（`retention`）と、期間・容量の上限（`max_age`、`max_size`、`max_size_per_tenant`）は独立に働く。`'WORKQUEUE'` でも `on_full = 'DROP_OLDEST'` を選べる。
  * `on_full` の既定値は `'REJECT'` とする。コミットしたイベントを既定で失わないためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。古いイベントが消えてもよい Stream では、利用者が明示的に `'DROP_OLDEST'` を選ぶ。
  * 1 つのテナントが `max_size_per_tenant` に達した場合は、そのテナントの `EMIT` だけが `on_full` の対象になる。
  * まだ見えていない時刻指定のイベントも容量の上限に数える。`'DROP_OLDEST'` は見えるようになった順に古いものから削除し、まだ見えていないイベントは最後まで削除しない。
  * `'WORKQUEUE'` の Stream にまだ Consumer がない（または `DROP CONSUMER` で削除された）場合も、`EMIT` されたイベントは期間と容量の上限の範囲で保持し、後から Consumer が作られた時点で保持中の可視イベントをすべて配信対象に入れる（[`CREATE CONSUMER`](consumers.ja.md#create-consumer)）。
  * `ALTER STREAM` で変更できる保持設定と、列・制約の即時オンライン変更の規則は、[変更できるもの](schema-changes.ja.md#変更できるもの)にある。`retention` は作成後に変更できない。
* cron 式で定期的に Stream へイベントを発行したい場合は、独立したオブジェクトである [Schedule](schedules.ja.md) を使う。

## イベントの構造

イベントは、DB が管理する `_` 始まりのシステム属性と、Stream に宣言された型付き列の値を持つ。イベント 1 件の大きさの上限と数え方は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)に、各属性に使える文字と長さは[名前の規則](limits.ja.md#名前の規則)にある。

### 識別子

* `_event_id` はリーダーが生成する UUIDv7 で、インスタンス全体で一意である。
* `_seq` は、同じ Stream かつ同じテナントのイベントの中、および同じ Stream のテナントなしのイベントの中で一意であり、コミット順に増える。異なるテナント（異なるシャード）の間で `_seq` が一意であることや、大小がコミット順を表すことは保証しない。
* `_seq` が連番であることは保証しない。
* DLQ に移したイベントや再投入したイベントでも、`_event_id` と `_seq` は変わらない。

### ヘッダ

ヘッダは、イベントの列とは独立した横断メタデータ（分散トレースの `traceparent`、相関 ID、Schedule が付与する発火メタデータなど）を置く場所である。

```sql
EMIT INTO billing.invoice_paid (invoice_id, amount)
  VALUES ($invoice_id, $amount)
  HEADERS MAP['traceparent' => $traceparent, 'source' => 'billing'];
```

* ヘッダは、文字列のキーと文字列の値の組からなる平らなマップである。1 つのキーには 1 つの値だけを持つ。
* ヘッダの型は、SQL では `Map(STRING, STRING)` である（[`Map`](types.ja.md#map)）。値が `STRING` でない場合は、`CAST` で明示的に変換する。
* `_` で始まるヘッダの名前は、DB が予約する。利用者が `_` で始まるヘッダを `EMIT` しようとした場合はエラー（`INVALID_VALUE`）とする。
* ヘッダの名前や数が実行時まで決まらない場合は、`HEADERS $headers` に `Map(STRING, STRING)` のパラメータを渡す。

### 順序キー

```sql
EMIT INTO shipping.order_shipped (order_id, carrier)
  VALUES ($order_id, $carrier)
  ORDERING KEY 'order:7';
```

* 順序キーは、テナントの中で順番に処理したいイベントをまとめるための値である。たとえば、同じ注文のイベントは順番に処理し、別の注文のイベントは並行して処理したい場合に使う。
* 順序キーの指定は任意である。順序キーのないイベントは、他のイベントを待たずに配信する。
* 順序キーの範囲は、Stream とテナントの組の中とする。別のテナントの同じ値は、別の順序キーとして扱う。テナントなしのイベントにも付けられる。
* 配信時の規則は[順序キーによる直列配信](consumers.ja.md#順序キーによる直列配信)にある。

## `EMIT`

```sql
EMIT INTO <stream> [ (<列>, ...) VALUES (<式>, ...), ... ]
  [ORDERING KEY <式>]
  [HEADERS <式>]
  [{ VISIBLE AT <式> | VISIBLE AFTER <式> } [NAMED <式> [ON CONFLICT {IGNORE | REJECT}]]]
  [FROM ... [WHERE ...] [ORDER BY ...]]
  [RETURNING <列>, ...];
```

| 句 | 必須か | 内容 |
| --- | --- | --- |
| `(<列>, ...) VALUES (<式>, ...), ...` | 任意 | イベントの列に書き込む値。値を書くときは、対象列の一覧 `(<列>, ...)` を必ず明示する。省略した場合は、すべての通常列が省略可能（`0` 列、またはすべての通常列が `Nullable` もしくは `DEFAULT` を持つ）であることを要し、省略できない通常列があればエラー（`INVALID_REQUEST`）とする |
| `ORDERING KEY` | 任意 | 順序キー（`STRING` の式） |
| `HEADERS` | 任意 | ヘッダ（[ヘッダ](#ヘッダ)）。`Map(STRING, STRING)` の式 |
| `VISIBLE AT` | 任意 | イベントが見えるようになる時刻（`TIMESTAMP` の式） |
| `VISIBLE AFTER` | 任意 | コミット時刻からイベントが見えるようになるまでの期間（`INTERVAL` の式） |
| `NAMED` | 任意 | イベントの名前（`STRING` の式）。`VISIBLE AT` または `VISIBLE AFTER` と一緒にだけ書ける |
| `ON CONFLICT` | 任意 | 同じ名前の未可視イベントがすでにある場合の挙動。`NAMED` があるときだけ書ける。`REJECT` はエラー（`NAMED_EVENT_EXISTS`）とし、`IGNORE` はそのイベントを出さない。既定値は `REJECT` |
| `FROM` | 任意 | 指定すると、結果の行ごとに 1 件のイベントを出す。`FROM` があるときは、`VALUES` に書けるタプルは `1` 組までとする（`2` 組以上書いた場合は `INVALID_REQUEST`） |
| `RETURNING` | 任意 | 出したイベントの列を返す（下記） |

* **列と値の検証：**
  * `(<列>, ...)` に存在しない列を書いた場合は `OBJECT_NOT_FOUND`、同じ列を重複して書いた場合・生成列を書いた場合・各 `VALUES` タプルの式の数が列の数と一致しない場合は `INVALID_REQUEST` とする（`INSERT` と同じく、列の一覧のない `VALUES` は `SQL_SYNTAX` とする。[実行規則](sql.ja.md#実行規則)）。
  * 省略した通常列には `DEFAULT`（なければ `NULL`）を入れ、生成列を計算したうえで、非 `Nullable` 列の `NULL` 検査（違反時は `NOT_NULL_VIOLATION`）と `CHECK` 制約の検査（違反時は `CHECK_VIOLATION`）を行う。
  * 句の値はすべて式であり、パラメータも関数も使える。`FROM` があるときは、`VALUES`、`ORDERING KEY`、`HEADERS`、`VISIBLE AT` / `VISIBLE AFTER`、`NAMED` のすべての式から `FROM` の列を参照できる。
* 書いた `HEADERS`、`VISIBLE AT`、`VISIBLE AFTER`、`NAMED` の値に `NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。任意句の `ORDERING KEY` に `NULL` が渡った場合は、指定なしとして扱う。
* `EMIT` は、出したイベントの件数を返す（[文の結果](sql.ja.md#文の結果)）。
* `RETURNING` には、[Stream を読む](#stream-を読む)のシステム列 8 列、`_receipt`（`Nullable(STRING)`）、およびその Stream の定義列を書ける（`RETURNING *` はこの順に並べる）。出したイベントごとに 1 行を返す。`ON CONFLICT IGNORE` で出さなかったイベントの行は返さない。`_receipt` は、`VISIBLE AT` または `VISIBLE AFTER` を指定したときに発行した文字列を返し、どちらも指定しないときは `NULL` を返す。
* `_seq`、`_emitted_at`、`_visible_at` は、コミットのときに決まる。一括トランザクションでは、`RETURNING` はコミットのときの値を返す。対話型トランザクションでは、この 3 つの列（およびそれらを含む `RETURNING *`）を `RETURNING` に書けない。値はコミットの応答で返す（[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。`_event_id`、`_receipt`、および Stream の定義列は、対話型トランザクションの途中でも `RETURNING` に書ける。
* `FROM` で複数のイベントを出す場合の順序は `ORDER BY` で決める。`ORDER BY` がなければ順序は不定とする。

```sql
-- テーブルの読み取りからの一括発行
EMIT INTO billing.invoice_overdue (invoice_id, amount)
  VALUES (i.id, i.amount)
  ORDERING KEY CAST(CAST(i.id AS UUID) AS STRING)
  FROM billing.invoices AS i
  WHERE i.due_date < NOW() AND i.status = 'UNPAID'
  ORDER BY i.due_date
  RETURNING _event_id, invoice_id;

-- 0 列（または全列省略可能）の Stream への発行
EMIT INTO billing.daily_report_ticks;
```

### 時刻指定のイベント

```sql
EMIT INTO orders.payment_timers (order_id)
  VALUES ($order_id)
  VISIBLE AFTER INTERVAL '30 minutes'
    NAMED 'order:123:expire'
    ON CONFLICT IGNORE
  RETURNING _receipt;
```

* 保証するのは「マイクロ秒に切り捨てた指定時刻より前には見えない」ことである。指定時刻ちょうどに見えることは保証しない。
* `VISIBLE AFTER` を指定した場合、指定時刻はコミット時刻にその期間を足した時刻となる。計算した結果が `TIMESTAMP` の値域を超える場合は、エラー（`VALUE_OUT_OF_RANGE`）とする。
* `VISIBLE AT` に過去の時刻や `NOW()` を指定した場合、および `VISIBLE AFTER` に 0 以下の期間を指定した場合は、コミットと同時に見える。
* `NAMED` の名前は、Stream ごと、かつテナント ID ごとに一意とする。衝突を判定する対象は、まだ見えていないイベントだけである。
* 「見えるようになった順」は、`_visible_at` の早い順であり、`_visible_at` が同じ場合は `_seq` の小さい順である。同じテナントのイベントは、この順で待ち行列に並ぶ。時刻指定のイベントは、`EMIT` した順ではなく、この順で並ぶ。

#### 未可視イベントの `receipt` と `EXTEND`

* `VISIBLE AT` または `VISIBLE AFTER` を指定した `EMIT`（および `visible_at` または `visible_after` を指定した構造化 `EmitMutation`）は、出したイベントごとに一意な `receipt`（SQL の列名は `_receipt`）を発行する。中身に意味はなく、利用者は解釈しない。
* 未可視イベントの `receipt` は、そのイベントがコミットされ、まだ見えていない間だけ有効である。次のどれかが起きると、無効になる。
  * イベントが見えるようになった（コミットと同時に見えた場合を含む）。
  * `CANCEL` された。
  * イベントが削除された。
  * Stream が削除された。
* `VISIBLE AFTER` で出したまだ見えていないイベントの `receipt` は、`Settle` RPC の `EXTEND` で期限を延ばせる（[API](api.ja.md#grpc-サービス定義)）。`EXTEND` は、`_visible_at` を、受け付けた時点からその `VISIBLE AFTER` の期間だけ後に延ばす。計算した結果が `TIMESTAMP` の値域を超える場合は、`VALUE_OUT_OF_RANGE` で失敗する。延長の回数に上限はない。`receipt` は変わらない。
* `VISIBLE AT` で出したイベントは期間を持たないため、その `receipt` に対する `EXTEND` は `RECEIPT_INVALID` で失敗する。無効になった `receipt` に対する `CANCEL` と `EXTEND` も、`RECEIPT_INVALID` で失敗する。
* 要る権限とテナントの規則は、[権限](security.ja.md#権限)および[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。

## `CANCEL`

```sql
CANCEL <receipt>;
CANCEL FROM <stream> NAMED <式>;
```

```sql
CANCEL $receipt;
CANCEL FROM orders.payment_timers NAMED 'order:123:expire';
```

* `CANCEL` は、まだ見えていないイベントを取り消す。対象は、`receipt` で指定するか、Stream と `NAMED` の名前で指定する。`receipt` による取り消しは、構造化フィールド（`Settlement`）およびトランザクションの外の `Settle` RPC でも行える（[API](api.ja.md#設計方針)）。
* `<receipt>` と `NAMED` の値は `STRING` の式で書く。`NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。
* トランザクションの中の `CANCEL` は、コミットしたときにだけ効く。トランザクションがアボートした場合、イベントは取り消されない。
* 取り消すイベントの件数を返す（[文の結果](sql.ja.md#文の結果)）。`receipt` を指定した場合は 1 である。名前を指定した場合は 0 または 1 である。
* 名前を指定した場合の対象は、その Stream の、その名前の、まだ見えていないイベントのうち、トランザクションのテナント ID のイベントである。テナント ID を指定していないトランザクションでは、テナントなしのイベントである。同じトランザクションで先に `EMIT` したイベントを含め、同じトランザクションで先に `CANCEL` したイベントを含めない。
* 名前を指定した場合に、その名前のまだ見えていないイベントがなければ、エラーとせず、何も取り消さない。件数は 0 になる。予約したイベントが見えるようになることと、その取り消しが前後することは、普通に起こるためである。1 件を取り消したことを求める場合は、[`assert`](sql.ja.md#assert) を使う。
* 名前を指定した場合は、文を実行した時点で対象を決める。その後コミットまでに、その名前のイベントが変わった場合（見えるようになった場合を含む）は、トランザクションが競合する（[競合の条件](transactions.ja.md#競合の条件)）。
* `receipt` を指定した場合は、コミットのときに、その `receipt` がまだ見えていないイベントの有効な `receipt` であることを確かめる（[未可視イベントの `receipt` と `EXTEND`](#未可視イベントの-receipt-と-extend)）。無効な場合（コミットまでに見えるようになった場合や、Consumer の配信の `receipt` を渡した場合を含む）は、トランザクション全体をアボートする（`RECEIPT_INVALID`）。
* 1 つのトランザクションに同じ `receipt` を 2 回書いた場合は、エラー（`INVALID_REQUEST`）とする（[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term)）。
* 要る権限とテナントの規則は、[権限](security.ja.md#権限)および[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。
* 発行時に返った `_receipt` を業務テーブルに保存していない場合でも、[`scheduled_events()`](#stream-を読む) の `_receipt` 列から対象の `receipt` を取得して `CANCEL` できる。`NAMED` で名前を付けたイベントは、名前を指定して取り消せる。

## Stream を読む

```sql
SELECT e._seq, e.invoice_id, e.amount,
       (SELECT i.status FROM billing.invoices AS i WHERE i.id = e.invoice_id) AS status
FROM billing.invoice_paid AS e
WHERE e._emitted_at > NOW() - INTERVAL '1 hour'
ORDER BY e._seq;
```

| 読みたいもの | 書き方 |
| --- | --- |
| Stream の、見えているイベント | `FROM <stream>` |
| Consumer の DLQ | `FROM dead_letters(<consumer>)` |
| まだ見えていない、時刻指定のイベント | `FROM scheduled_events(<stream>)` |

すべての読み取りは、`_` で始まるシステム列の後に、対象 Stream に定義された列（定義順）を続けて返す。`_` で始まる列名は DB が予約しているため（[名前の規則](limits.ja.md#名前の規則)）、利用者が Stream に定義する列名とは決して衝突しない。

| システム列 | 型 | 内容 |
| --- | --- | --- |
| `_event_id` | `UUID` | イベントの ID（[識別子](#識別子)） |
| `_seq` | `UINT64` | Stream の中の番号（[識別子](#識別子)） |
| `_emitted_at` | `TIMESTAMP` | `EMIT` または `TRIGGER SCHEDULE` したトランザクションのコミット時刻（[トランザクションの時刻](transactions.ja.md#トランザクションの時刻)）。Schedule の自動発火ではイベントを出した時刻（[発行するイベントの中身](schedules.ja.md#発行するイベントの中身)） |
| `_visible_at` | `TIMESTAMP` | 見えるようになる時刻。`VISIBLE AT` の時刻（`VISIBLE AFTER` ではコミット時刻にその期間を足した時刻）とコミット時刻の、遅いほう。どちらもなければコミット時刻 |
| `_tenant` | `Nullable(STRING)` | テナントなしのイベントなら `NULL` |
| `_ordering_key` | `Nullable(STRING)` | 順序キー。付けていなければ `NULL` |
| `_name` | `Nullable(STRING)` | `NAMED` で付けた名前 |
| `_headers` | `Map(STRING, STRING)` | [ヘッダ](#ヘッダ) |

* `SELECT` は読むだけで、配信や ACK の状態には影響しない。
* トランザクションの中の `FROM <stream>`、`dead_letters()`、`scheduled_events()` は、スナップショットの時点の状態（およびそのスナップショットのカタログ版の列定義）を読む。スナップショットの後に見えるようになったイベントは、`FROM <stream>` には現れない。
* Stream と Consumer への操作（`EMIT`、`CANCEL`、決着、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK`、`TRUNCATE STREAM`、`PURGE TENANT`）の結果は、コミットのときに効く。同じトランザクションの中の読み取りには現れない。イベントの `_seq`、`_emitted_at`、`_visible_at` が、コミットのときに決まるためである。
* ただし、`NAMED` の衝突の判定と `CANCEL` の対象には、同じトランザクションで `EMIT` したイベントを含める。
* `dead_letters(<consumer>)` は、上のシステム列 8 列の直後（購読先 Stream の定義列の前）に DLQ 固有のシステム列を返す（[DLQ のイベントの列](consumers.ja.md#dlq-のイベントの列)）。
* `scheduled_events(<stream>)` は、上のシステム列 8 列の直後（Stream の定義列の前）に、未可視イベントの `_receipt`（`STRING`）を返す（[未可視イベントの `receipt` と `EXTEND`](#未可視イベントの-receipt-と-extend)）。`FROM <stream>` と `dead_letters()` は `_receipt` 列を持たない。`scheduled_events()` を読むのに要る権限は Stream の `SELECT` だが、取得した `_receipt` で `CANCEL` や `EXTEND` を行うには Stream の `EMIT` 権限とテナント一致が要る（[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。

```sql
SELECT _event_id, _visible_at, order_id, _tenant, _name, _receipt
FROM scheduled_events(orders.payment_timers)
ORDER BY _visible_at;
```

* テナント ID を指定したトランザクションでは、そのテナントのイベントだけが見える。指定していない場合は、すべてのイベントが対象になる。要る権限は、[テナント ID を指定していないトランザクションの文](tenants.ja.md#テナント-id-を指定していないトランザクションの文)にある。
* 並び順は、[行の順序](sql.ja.md#行の順序)に従う。順番に読むときは `ORDER BY _seq` を書く。[ページング](api.ja.md#ページング)で補う一意なキーは、`FROM <stream>` と `scheduled_events()` のどちらでも `_seq` である。キーの順に読める `ORDER BY` は、`FROM <stream>` では `_seq` だけのもの、`scheduled_events()` では `_visible_at` だけのものである。
* `_seq`、`_emitted_at`、`_tenant` の範囲を条件に書くと、読む範囲が、その範囲に狭まる。それ以外の条件（Stream の定義列への条件を含む）だけでは、Stream の全体が読む範囲になる。読む範囲は、競合の判定にも使う（[競合の条件](transactions.ja.md#競合の条件)）。
* `'WORKQUEUE'` の Stream では、まだ消費されていないイベントだけが見える。

## Stream のデータを消す

`TRUNCATE STREAM` と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。Stream 自体の削除は、[削除](schema-changes.ja.md#削除)にある。
