# Stream

Table と Stream の関係および Stream と Consumer の概念は[オブジェクトと名前空間](objects.ja.md#stream-と-consumer)に、イベントの購読・配信・DLQ は[Consumer](consumers.ja.md)に、DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE STREAM`

```sql
CREATE STREAM [IF NOT EXISTS] <stream> [(<項目> = <値>, ...)];
ALTER STREAM <stream> SET (<項目> = <値>, ...);
```

```sql
-- すべての項目に既定値があるので、これだけで作れる
CREATE STREAM events;

-- 1 対多のイベント配信用 Stream（期間・容量保持、Seek / Replay 対応）
CREATE STREAM domain_events (
  retention           = 'LIMITS',
  max_age             = '7 days',
  max_size            = '10 GiB',
  max_size_per_tenant = '100 MiB',
  on_full             = 'REJECT'
);

-- 1 対 1 のジョブ実行用 Stream（消費後に破棄、Seek 不可）
CREATE STREAM async_jobs (
  retention = 'WORKQUEUE',
  max_size  = '2 GiB'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `retention` | `'LIMITS'` | `'LIMITS'` は期間と容量の範囲で保持し、`SEEK` ができる。`'WORKQUEUE'` は消費されたら破棄する |
| `max_age` | `NULL`（上限なし） | 保持する期間。イベントが見えるようになった時点から数える。過ぎたイベントは未消費であっても削除する |
| `max_size` | `NULL`（上限なし） | 1 シャードあたりの Stream の容量の上限 |
| `max_size_per_tenant` | `NULL`（上限なし） | テナントごとの容量の上限 |
| `on_full` | `'REJECT'` | 上限に達したときの挙動。`'REJECT'` はその `EMIT` を含むトランザクションをアボートする（`STREAM_FULL`。テナントごとの上限では `TENANT_QUOTA_EXCEEDED`）。`'DROP_OLDEST'` はそのシャード内の古いイベントから削除する |

* 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* 保持方式（`retention`）と、期間・容量の上限（`max_age`、`max_size`、`max_size_per_tenant`）は独立に働く。`'WORKQUEUE'` でも `on_full = 'DROP_OLDEST'` を選べる。
* `on_full` の既定値は `'REJECT'` とする。コミットしたイベントを既定で失わないためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。古いイベントが消えてもよい Stream では、利用者が明示的に `'DROP_OLDEST'` を選ぶ。
* 1 つのテナントが `max_size_per_tenant` に達した場合は、そのテナントの `EMIT` だけが `on_full` の対象になる。
* まだ見えていない時刻指定のイベントも容量の上限に数える。`'DROP_OLDEST'` は見えるようになった順に古いものから削除し、まだ見えていないイベントは最後まで削除しない。
* [DLQ 移行イベント](consumers.ja.md#dlq-移行イベント)の発行は `on_full = 'REJECT'` でも拒否せず、その容量も `max_size` と `max_size_per_tenant` に数える。上限に達している間の `REDRIVE` と `SEEK` の扱いは、[DLQ 移行イベント](consumers.ja.md#dlq-移行イベント)にある。
* `'WORKQUEUE'` の Stream では、どの Consumer のフィルタにも一致しないイベントも保持し、一致する Consumer が作られるまで待つ。後から作った Consumer は、一致する既存のイベントを受け取る。期間と容量の上限は、このイベントにも適用する。
* `ALTER STREAM` で変更できるのは `max_age`、`max_size`、`max_size_per_tenant`、`on_full` とする。`retention` は作成後に変更できない。
* cron 式で定期的に Stream へイベントを発行したい場合は、独立したオブジェクトである [Schedule](schedules.ja.md) を使う。

## イベントの構造

イベント 1 件の大きさの上限は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)に、各属性に使える文字と長さは[名前の規則](limits.ja.md#名前の規則)にある。

### 識別子

* `event_id` はリーダーが生成する UUIDv7 で、インスタンス全体で一意である。
* `seq` は、同じ Stream かつ同じテナントのイベントの中、および同じ Stream のテナントなしのイベントの中で一意であり、コミット順に増える。異なるテナント（異なるシャード）の間で `seq` が一意であることや、大小がコミット順を表すことは保証しない。
* `seq` が連番であることは保証しない。
* DLQ に移したイベントや再投入したイベントでも、`event_id` と `seq` は変わらない。

### `TYPE`

* 各イベントは、出来事の種類を表す `TYPE` を持つ。
* `TYPE` は `invoice.paid` のように `.` で区切った階層で表し、Consumer のフィルタに使う（[フィルタ](consumers.ja.md#フィルタ)）。
* `_` で始まる `TYPE` は、DB が予約する（[DLQ 移行イベント](consumers.ja.md#dlq-移行イベント)）。利用者が `_` で始まる `TYPE` を `EMIT` しようとした場合はエラー（`INVALID_VALUE`）とする。Consumer のフィルタには書け、ワイルドカードとの一致規則は[フィルタ](consumers.ja.md#フィルタ)にある。

### ヘッダ

ヘッダは、ペイロードを解析せずに読みたいメタデータ（分散トレースの `traceparent`、相関 ID、ペイロードの形式など）を置く場所である。

```sql
EMIT INTO domain_events
  TYPE 'invoice.paid'
  HEADERS MAP['traceparent' => ?, 'source' => 'billing']
  PAYLOAD ?;
```

* ヘッダは、文字列のキーと文字列の値の組からなる平らなマップである。1 つのキーには 1 つの値だけを持つ。
* ヘッダの型は、SQL では `Map(STRING, STRING)` である（[`Map`](types.ja.md#map)）。値が `STRING` でない場合は、`CAST` で明示的に変換する。
* `_` で始まるヘッダの名前は、DB が予約する。利用者が `_` で始まるヘッダを `EMIT` しようとした場合はエラー（`INVALID_VALUE`）とする。
* ヘッダの名前や数が実行時まで決まらない場合は、`HEADERS ?` に `Map(STRING, STRING)` のパラメータを渡す。

### 順序キー

```sql
EMIT INTO order_events
  TYPE 'order.shipped'
  ORDERING KEY 'order:7'
  PAYLOAD ?;
```

* 順序キーは、テナントの中で順番に処理したいイベントをまとめるための値である。たとえば、同じ注文のイベントは順番に処理し、別の注文のイベントは並行して処理したい場合に使う。
* 順序キーの指定は任意である。順序キーのないイベントは、他のイベントを待たずに配信する。
* 順序キーの範囲は、Stream とテナントの組の中とする。別のテナントの同じ値は、別の順序キーとして扱う。テナントなしのイベントにも付けられる。
* 配信時の規則は[順序キーによる直列配信](consumers.ja.md#順序キーによる直列配信)にある。

## `EMIT`

```sql
EMIT INTO <stream>
  TYPE <式>
  [ORDERING KEY <式>]
  [HEADERS <式>]
  [PAYLOAD <式>]
  [{ VISIBLE AT <式> | VISIBLE AFTER <式> } [NAMED <式> [ON CONFLICT {IGNORE | REJECT}]]]
  [FROM ... [WHERE ...] [ORDER BY ...]]
  [RETURNING <列>, ...];
```

| 句 | 必須か | 内容 |
| --- | --- | --- |
| `TYPE` | 必須 | 出来事の種類 |
| `ORDERING KEY` | 任意 | 順序キー |
| `HEADERS` | 任意 | ヘッダ（[ヘッダ](#ヘッダ)）。`Map(STRING, STRING)` の式 |
| `PAYLOAD` | 任意 | イベントの本体。`BYTES` の式。`STRING` や `JSON` の式を渡す場合は `CAST(<式> AS BYTES)` で明示的に変換する。省略すると空の `BYTES`（`X''`）とする |
| `VISIBLE AT` | 任意 | イベントが見えるようになる時刻（`TIMESTAMP` の式） |
| `VISIBLE AFTER` | 任意 | コミット時刻からイベントが見えるようになるまでの期間（`INTERVAL` の式） |
| `NAMED` | 任意 | イベントの名前。`VISIBLE AT` または `VISIBLE AFTER` と一緒にだけ書ける |
| `ON CONFLICT` | 任意 | 同じ名前の未可視イベントがすでにある場合の挙動。`NAMED` があるときだけ書ける。`REJECT` はエラー（`NAMED_EVENT_EXISTS`）とし、`IGNORE` はそのイベントを出さない。既定値は `REJECT` |
| `FROM` | 任意 | 指定すると、結果の行ごとに 1 件のイベントを出す |
| `RETURNING` | 任意 | 出したイベントの列を返す（下記） |

* 句の値はすべて式であり、パラメータも関数も使える。
* `TYPE` の値と、書いた `PAYLOAD`、`HEADERS`、`VISIBLE AT`、`VISIBLE AFTER`、`NAMED` の値に `NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。任意句の `ORDERING KEY` に `NULL` が渡った場合は、指定なしとして扱う。
* `EMIT` は、出したイベントの件数を返す（[文の結果](sql.ja.md#文の結果)）。
* `RETURNING` には、[Stream を読む](#stream-を読む)の表にある列と `receipt`（`Nullable(STRING)`）を書ける。出したイベントごとに 1 行を返す。`ON CONFLICT IGNORE` で出さなかったイベントの行は返さない。`receipt` は、`VISIBLE AT` または `VISIBLE AFTER` を指定したときに発行した文字列を返し、どちらも指定しないときは `NULL` を返す。
* `seq`、`emitted_at`、`visible_at` は、コミットのときに決まる。一括トランザクションでは、`RETURNING` はコミットのときの値を返す。対話型トランザクションでは、この 3 つの列を `RETURNING` に書けない。値はコミットの応答で返す（[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。`event_id` と `receipt` は、対話型トランザクションの途中でも `RETURNING` に書ける。
* `FROM` で複数のイベントを出す場合の順序は `ORDER BY` で決める。`ORDER BY` がなければ順序は不定とする。

```sql
EMIT INTO domain_events
  TYPE 'invoice.overdue'
  PAYLOAD CAST(json_object('invoice_id', id, 'amount', amount) AS BYTES)
  FROM invoices
  WHERE due_date < NOW() AND status = 'UNPAID'
  ORDER BY due_date;
```

### 時刻指定のイベント

```sql
EMIT INTO payment_timers
  TYPE 'order.expire'
  PAYLOAD ?
  VISIBLE AFTER INTERVAL '30 minutes'
    NAMED 'order:123:expire'
    ON CONFLICT IGNORE
  RETURNING receipt;
```

* 保証するのは「マイクロ秒に切り捨てた指定時刻より前には見えない」ことである。指定時刻ちょうどに見えることは保証しない。
* `VISIBLE AFTER` を指定した場合、指定時刻はコミット時刻にその期間を足した時刻となる。計算した結果が `TIMESTAMP` の値域を超える場合は、エラー（`VALUE_OUT_OF_RANGE`）とする。
* `VISIBLE AT` に過去の時刻や `NOW()` を指定した場合、および `VISIBLE AFTER` に 0 以下の期間を指定した場合は、コミットと同時に見える。
* `NAMED` の名前は、Stream ごと、かつテナント ID ごとに一意とする。衝突を判定する対象は、まだ見えていないイベントだけである。
* 「見えるようになった順」は、`visible_at` の早い順であり、`visible_at` が同じ場合は `seq` の小さい順である。同じテナントのイベントは、この順で待ち行列に並ぶ。時刻指定のイベントは、`EMIT` した順ではなく、この順で並ぶ。

#### 未可視イベントの `receipt` と `EXTEND`

* `VISIBLE AT` または `VISIBLE AFTER` を指定した `EMIT`（および `visibility` を指定した構造化 `EmitMutation`）は、出したイベントごとに一意な `receipt` を発行する。中身に意味はなく、利用者は解釈しない。
* 未可視イベントの `receipt` は、そのイベントがコミットされ、まだ見えていない間だけ有効である。次のどれかが起きると、無効になる。
  * イベントが見えるようになった（コミットと同時に見えた場合を含む）。
  * `CANCEL` された。
  * イベントが削除された。
  * Stream が削除された。
* `VISIBLE AFTER` で出したまだ見えていないイベントの `receipt` は、`Settle` RPC の `EXTEND` で期限を延ばせる（[API](api.ja.md#grpc-サービス定義)）。`EXTEND` は、`visible_at` を、受け付けた時点からその `VISIBLE AFTER` の期間だけ後に延ばす。計算した結果が `TIMESTAMP` の値域を超える場合は、`VALUE_OUT_OF_RANGE` で失敗する。延長の回数に上限はない。`receipt` は変わらない。
* `VISIBLE AT` で出したイベントは期間を持たないため、その `receipt` に対する `EXTEND` は `RECEIPT_INVALID` で失敗する。無効になった `receipt` に対する `CANCEL` と `EXTEND` も、`RECEIPT_INVALID` で失敗する。
* 要る権限とテナントの規則は、[権限](security.ja.md#権限)および[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。

## `CANCEL`

```sql
CANCEL <receipt>;
CANCEL FROM <stream> NAMED <式>;
```

```sql
CANCEL ?;
CANCEL FROM payment_timers NAMED 'order:123:expire';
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
* 発行時に返った `receipt` を業務テーブルに保存していない場合でも、[`scheduled_events()`](#stream-を読む) の `receipt` 列から対象の `receipt` を取得して `CANCEL` できる。`NAMED` で名前を付けたイベントは、名前を指定して取り消せる。

## Stream を読む

```sql
SELECT e.seq, e.type, CAST(e.payload AS JSON) AS body,
       (SELECT i.status FROM billing.invoices AS i
        WHERE i.id = CAST(json_value(CAST(e.payload AS JSON), '$.invoice_id') AS INT64)) AS status
FROM billing.domain_events AS e
WHERE e.emitted_at > NOW() - INTERVAL '1 hour'
  AND EXISTS (SELECT 1 FROM billing.invoices AS i
              WHERE i.id = CAST(json_value(CAST(e.payload AS JSON), '$.invoice_id') AS INT64))
ORDER BY e.seq;
```

| 読みたいもの | 書き方 |
| --- | --- |
| Stream の、見えているイベント | `FROM <stream>` |
| Consumer の DLQ | `FROM dead_letters(<consumer>)` |
| まだ見えていない、時刻指定のイベント | `FROM scheduled_events(<stream>)` |

| 列 | 型 | 内容 |
| --- | --- | --- |
| `event_id` | `UUID` | イベントの ID（[識別子](#識別子)） |
| `seq` | `UINT64` | Stream の中の番号（[識別子](#識別子)） |
| `emitted_at` | `TIMESTAMP` | `EMIT` または `TRIGGER SCHEDULE` したトランザクションのコミット時刻（[トランザクションの時刻](transactions.ja.md#トランザクションの時刻)）。Schedule の自動発火ではイベントを出した時刻（[発行するイベントの中身](schedules.ja.md#発行するイベントの中身)）、DLQ 移行イベントでは `dead_lettered_at`（[DLQ 移行イベント](consumers.ja.md#dlq-移行イベント)） |
| `visible_at` | `TIMESTAMP` | 見えるようになる時刻。`VISIBLE AT` の時刻（`VISIBLE AFTER` ではコミット時刻にその期間を足した時刻）とコミット時刻の、遅いほう。どちらもなければコミット時刻 |
| `type` | `STRING` | [`TYPE`](#type) |
| `tenant` | `Nullable(STRING)` | テナントなしのイベントなら `NULL` |
| `ordering_key` | `Nullable(STRING)` | 順序キー。付けていなければ `NULL` |
| `name` | `Nullable(STRING)` | `NAMED` で付けた名前 |
| `headers` | `Map(STRING, STRING)` | [ヘッダ](#ヘッダ) |
| `payload` | `BYTES` | 文字列や JSON として扱うときは、`CAST` で明示的に変換する |

* `SELECT` は読むだけで、配信や ACK の状態には影響しない。
* トランザクションの中の `FROM <stream>`、`dead_letters()`、`scheduled_events()` は、スナップショットの時点の状態を読む。スナップショットの後に見えるようになったイベントは、`FROM <stream>` には現れない。
* Stream と Consumer への操作（`EMIT`、`CANCEL`、決着、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK`、`TRUNCATE STREAM`、`PURGE TENANT`）の結果は、コミットのときに効く。同じトランザクションの中の読み取りには現れない。イベントの `seq`、`emitted_at`、`visible_at` が、コミットのときに決まるためである。
* ただし、`NAMED` の衝突の判定と `CANCEL` の対象には、同じトランザクションで `EMIT` したイベントを含める。
* `dead_letters()` は上の列に加えて DLQ 固有の列を返す（[DLQ のイベントの列](consumers.ja.md#dlq-のイベントの列)）。
* `scheduled_events()` は上の列に加えて、未可視イベントの `receipt`（`STRING`）を返す（[未可視イベントの `receipt` と `EXTEND`](#未可視イベントの-receipt-と-extend)）。`FROM <stream>` と `dead_letters()` は `receipt` 列を持たない。`scheduled_events()` を読むのに要る権限は Stream の `SELECT` だが、取得した `receipt` で `CANCEL` や `EXTEND` を行うには Stream の `EMIT` 権限とテナント一致が要る（[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。

```sql
SELECT event_id, visible_at, type, tenant, name, receipt
FROM scheduled_events(payment_timers)
ORDER BY visible_at;
```
* テナント ID を指定したトランザクションでは、そのテナントのイベントだけが見える。指定していない場合は、すべてのイベントが対象になる。要る権限は、[テナント ID を指定していないトランザクションの文](tenants.ja.md#テナント-id-を指定していないトランザクションの文)にある。
* 並び順は、[行の順序](sql.ja.md#行の順序)に従う。順番に読むときは `ORDER BY seq` を書く。[ページング](api.ja.md#ページング)で補う一意なキーは、`FROM <stream>` と `scheduled_events()` のどちらでも `seq` である。キーの順に読める `ORDER BY` は、`FROM <stream>` では `seq` だけのもの、`scheduled_events()` では `visible_at` だけのものである。
* `seq`、`emitted_at`、`tenant` の範囲を条件に書くと、読む範囲が、その範囲に狭まる。それ以外の条件だけでは、Stream の全体が読む範囲になる。読む範囲は、競合の判定にも使う（[競合の条件](transactions.ja.md#競合の条件)）。
* `'WORKQUEUE'` の Stream では、まだ消費されていないイベントだけが見える。

## Stream のデータを消す

`TRUNCATE STREAM` と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。Stream 自体の削除は、[削除](schema-changes.ja.md#削除)にある。
