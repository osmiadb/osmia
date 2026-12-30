# Stream

Table・Stream・Queue・Schedule の関係と使い分けは[オブジェクトと名前空間](objects.ja.md#streamconsumerqueueschedule)に、1 オブジェクト完結の競合ワークキューは[Queue](queues.ja.md)に、Stream の購読・配信・DLQ は[Consumer](consumers.ja.md)に、DDL の設定項目の書き方とオンラインでの変更は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE STREAM`

```sql
CREATE STREAM [IF NOT EXISTS] <stream> [ (
  { <列の定義> | <制約の定義> | <リンクの定義> }, ...
) [ TENANT KEY (<列>) ] ] [ WITH (<項目> = <値>, ...) ];
ALTER STREAM <stream> SET (<項目> = <値>, ...);
ALTER STREAM <stream> <操作>;
```

| 要素 | 構文 |
| --- | --- |
| `<列の定義>` | `<列> <型> [ DEFAULT <式> \| AS (<式>) STORED ]` |
| `<制約の定義>` | `[CONSTRAINT <名前>] CHECK (<条件>)` |
| `<リンクの定義>` | `LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)]` |
| `TENANT KEY (<列>)` | 閉じ括弧 `)` の直後に置く後置スコープ句（[宣言](tenants.ja.md#宣言)）。省略すると Global Shard のグローバル Stream になる |
| `WITH (<項目> = <値>, ...)` | 保持期間・容量の上限と満杯時の挙動（下表） |

```sql
-- 0 列かつすべての設定項目が既定値のグローバル Stream（Global Shard）
CREATE STREAM system_events;

-- テナント分割された 1 対多の型付きドメインイベント配信用 Stream（Seek / Replay 対応）
CREATE TENANT TYPE billing.workspace_id AS UUID;
CREATE TYPE        billing.invoice_id   AS UUID;

CREATE STREAM billing.invoice_paid (
  workspace_id billing.workspace_id,
  invoice_id   billing.invoice_id,
  amount       DECIMAL(12, 2),
  paid_at      TIMESTAMP DEFAULT NOW(),
  CHECK (amount >= 0)
) TENANT KEY (workspace_id) WITH (
  max_age             = '7 days',
  max_size            = '10 GiB',
  max_size_per_tenant = '100 MiB',
  on_full             = 'REJECT'
);

-- グローバルな型付きイベント配信用 Stream（複数の Consumer が独立に購読可能）
CREATE STREAM directory.plan_catalog_changed (
  plan_code  STRING,
  changed_at TIMESTAMP DEFAULT NOW()
) WITH (
  max_age  = '30 days',
  max_size = '2 GiB'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `max_age` | `NULL`（上限なし） | 保持する期間。イベントが見えるようになった時点から数える。過ぎたイベントは未消費の Consumer があっても削除する |
| `max_size` | `NULL`（上限なし） | 1 シャードあたりの Stream の容量の上限 |
| `max_size_per_tenant` | `NULL`（上限なし） | テナントごとの容量の上限。`TENANT KEY` を宣言した Stream にだけ設定でき、グローバル Stream（`TENANT KEY` なし）に非 `NULL` の値を設定した場合はエラー（`INVALID_REQUEST`）とする |
| `on_full` | `'REJECT'` | 上限に達したときの挙動。`'REJECT'` はその同期 `EMIT INTO` を含むトランザクションをアボートする（`BUFFER_FULL`。テナントごとの上限では `TENANT_QUOTA_EXCEEDED`）。`'DROP_OLDEST'` は対象範囲の古い可視イベントから削除する |

* **役割と保持モデル：**
  * Stream は起きた出来事を保持する 1 対多の不変イベントログであり、`0` 個以上の [Consumer](consumers.ja.md) がそれぞれ独立したカーソルと `SEEK CONSUMER` を持って全体を購読できる。消費と同時に破棄する 1 対 1 の競合ワークキューには、Stream の設定ではなく [`CREATE QUEUE`](queues.ja.md#create-queue) を使う（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* **列・テナント分割・制約：**
  * Stream は `0` 個以上の型付き列、`CHECK` 制約、非強制 `LINK`、および閉じ括弧 `)` の直後の後置句として最大 `1` つの `TENANT KEY (<列>)` を持つ（`0` 列で `(...)` を省いた Stream には文法上 `TENANT KEY` を書けない）。列に使える型（[`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の全スカラー型、`Nullable`、`Array`、`Struct`、`Map`、`JSON`、`BYTES`、および[名目型](types.ja.md#名目型)）、`DEFAULT <式>`、[生成列](tables.ja.md#生成列)（`AS (<式>) STORED`）、[`CHECK` 制約](tables.ja.md#check-制約)、名前を省略した制約への自動命名（`_..._check` / `_check`。[制約](tables.ja.md#制約)）は、テーブルと同じ規則に従う。空の `()` と空の `WITH ()` は文法外（`SQL_SYNTAX`）とする。
  * 列・リンク・制約の名前の予約（`_` で始まる名前の禁止、`INVALID_VALUE`）と一意性の範囲、ならびに列数と `CHECK` 制約数の上限は、[名前の一意性](objects.ja.md#名前の一意性)と[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
  * 後置 `TENANT KEY (<列>)` を宣言した Stream はテナント分割された Stream となり、`<列>` の[テナント型](types.ja.md#テナント型)と値によって各イベントの所属テナントと担当 Tenant Shard が決まる（[宣言](tenants.ja.md#宣言)と同じく、`<列>` は非 `Nullable` のテナント型の通常列であり、`DEFAULT` や生成列は指定できない）。`TENANT KEY` を宣言しない Stream は Global Shard に置かれる**グローバル Stream**（テナントなしイベントの Stream）となる。どちらの Stream も、暗黙の `_tenant` システム列は持たない。
  * 同じテナント型のテーブル（グローバル Stream では Global Shard の `GLOBAL` テーブル）および `SHARED` テーブルに対して既定の非強制 [`LINK`](tables.ja.md#リンク)（`LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)]`）を宣言でき、`FROM <stream>`・`unsettled_events(<consumer|queue>)`・`scheduled_events(<stream|queue>)`・`dead_letters(<consumer|queue>)` から `<別名>.<リンク名>.<列>` や `<別名>.<リンク名>.(...)` のパス記法でそのまま参照できる（[リンクとテナント](tenants.ja.md#リンクとテナント)、[リンクをたどる](expressions.ja.md#リンクをたどる)）。
  * `PRIMARY KEY`、`UNIQUE` 制約、`INDEX`、`AUTO_INCREMENT`、強制リンク（`LINK ... ENFORCED`）、行と列の `TTL`、および `SHARED` は持たない（`SHARED` は文法上書けず、それ以外は `INVALID_REQUEST` とする。強制リンクを持たないのは、保持期間や DLQ に残るイベントがテーブルの親行の `DELETE` を止め続けないようにするためである）。
* **保持設定と `ALTER STREAM`：**
  * 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
  * `on_full` の既定値は `'REJECT'` とする。コミットしたイベントを既定で失わないためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。古いイベントが消えてもよい Stream では、利用者が明示的に `'DROP_OLDEST'` を選ぶ。
  * 1 つのテナントが `max_size_per_tenant` に達した場合は、そのテナントへのイベント格納だけが `on_full` の対象になる。
  * まだ見えていない時刻指定のイベントも Stream の容量の上限（`max_size`・`max_size_per_tenant`）に数える（一方、元イベントが Stream 本体から削除された後または直接投入された後に Consumer で `REDRIVE` された本体外未決着イベントは、上流の `EMIT` を塞がないようその Consumer 自身の `dead_letter_max_size_per_tenant` と `dead_letter_max_size` の枠に数える。[再投入](consumers.ja.md#再投入)）。`'DROP_OLDEST'` は見えるようになった順に古い可視イベントから削除し、まだ見えていない時刻指定イベントは削除しない（未可視イベントだけで上限に達しているときの新たな同期発行は `'DROP_OLDEST'` でも `BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED` となり、Outbox 配送は空きができるまで待機する）。
  * `ALTER STREAM` で `max_size` または `max_size_per_tenant` を現在の保持量を下回る値へ引き下げた場合、`on_full = 'REJECT'` では既存イベントを破棄せず下回るまで該当スコープへの新規の同期 `EMIT INTO` を `BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED` で拒否し（Outbox 配送は待機）、`on_full = 'DROP_OLDEST'` では上限付きのバッチで対象スコープの古い可視イベントから新しい上限以下になるまで削除する（残った未可視イベントだけで新上限を超えている間は DDL を失敗させずそのまま保持し、下回るまで新規発行の拒否・待機を行う）。変更できる保持設定（`WITH` の 4 項目すべて）と、列・リンク・制約の即時オンライン変更の規則は、[変更できるもの](schema-changes.ja.md#変更できるもの)にある。`TENANT KEY` は作成後に変更できない。
* cron 式が表す時刻ごとに処理を起動したい場合は、Stream ではなく [Schedule](schedules.ja.md) を使う。Schedule は Stream と Queue にイベントを発行しない。

## イベントの構造

Stream と [Queue](queues.ja.md) のイベントは共通の構造を持ち、DB が管理する `_` 始まりのシステム属性と、その Stream または Queue に宣言された型付き列（`TENANT KEY` 列を含む）の値からなる。イベント 1 件の大きさの上限と数え方は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)に、各属性に使える文字と長さは[名前の規則](limits.ja.md#名前の規則)にある。

### 識別子

* `_event_id` は送信元のリーダーが生成する UUIDv7 で、インスタンス全体で一意である。
* `_seq` は、同じ `TENANT KEY` Stream または Queue かつ同じテナントのイベントの中、および同じグローバル Stream またはグローバル Queue のイベントの中で一意であり、宛先への格納確定順に増える。異なるテナント（異なるシャード）の間で `_seq` が一意であることや、大小がコミット順を表すことは保証しない。
* `_seq` が連番であることは保証しない。
* DLQ に移したイベントや再投入したイベントでも、`_event_id` と `_seq` は変わらない。

### ヘッダ

ヘッダは、イベントの列とは独立したアプリケーションの横断メタデータ（分散トレースの `traceparent`、バゲージ、外部連携の相関 ID など）を置く場所である。

```sql
EMIT INTO billing.invoice_paid (invoice_id, amount)
  VALUES ($invoice_id, $amount)
  HEADERS MAP['traceparent' => $traceparent, 'source' => 'billing'];
```

* ヘッダは、文字列のキーと文字列の値の組からなる平らなマップである。1 つのキーには 1 つの値だけを持つ。
* ヘッダの型は、SQL では `Map(STRING, STRING)` である（[`Map`](types.ja.md#map)）。値が `STRING` でない場合は、`CAST` で明示的に変換する。
* DB 自身が生成する因果関係の属性（`_caused_by`）は独立した型付きシステム列として持ち、`_headers` の中に DB 予約キーを混在させない（[Stream を読む](#stream-を読む)）。したがって `_headers` は純粋な利用者領域であり、DB がキー接頭辞を予約したり暗黙にキーを注入したりすることはない（[名前の規則](limits.ja.md#名前の規則)にある文字種と長さの上限だけに従う）。
* ヘッダの名前や数が実行時まで決まらない場合は、`HEADERS $headers` に `Map(STRING, STRING)` のパラメータを渡す。

### 順序キー

```sql
EMIT INTO shipping.order_shipped (order_id, carrier)
  VALUES ($order_id, $carrier)
  ORDERING KEY 'order:7';
```

* 順序キーは、同じパーティション（`TENANT KEY` Stream・Queue ではテナント、グローバル Stream・Queue ではその対象全体）の中で順番に処理したいイベントをまとめるための値である。たとえば、同じ注文のイベントは順番に処理し、別の注文のイベントは並行して処理したい場合に使う。
* 順序キーの指定は任意である。順序キーのないイベントは、他のイベントを待たずに配信する。
* 順序キーの範囲は、`TENANT KEY` Stream・Queue では対象オブジェクトとテナントの組の中、グローバル Stream・Queue ではその対象オブジェクトの中とする。別のテナントの同じ値は、別の順序キーとして扱う。
* 配信時の規則は[順序キーによる直列配信](consumers.ja.md#順序キーによる直列配信)にある。

## `EMIT`

```sql
EMIT [ASYNC] INTO <stream|queue> [ (<列>, ...) VALUES (<式>, ...), ... ]
  [ORDERING KEY <式>]
  [HEADERS <式>]
  [{ VISIBLE AT <式> | VISIBLE AFTER <式> } [NAMED <式> [ON CONFLICT {IGNORE | REJECT}]]]
  [FROM ... [WHERE ...] [ORDER BY ...]]
  [ON ROW ERROR SKIP]
  [RETURNING <列>, ...];
```

| 句 | 必須か | 内容 |
| --- | --- | --- |
| `ASYNC` | 任意 | 指定すると送信元シャードの永続 Outbox に記録し、コミット後に宛先パーティションへ非同期に配送する（[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](#パーティションをまたぐ非同期発行emit-async-into)）。省略すると同一パーティションの Stream または Queue へその場で格納する |
| `(<列>, ...) VALUES (<式>, ...), ...` | 任意 | イベントの列に書き込む値。値を書くときは、対象列の一覧 `(<列>, ...)` を必ず明示する。省略した場合は、自動補完される列を除くすべての通常列が省略可能（`0` 列、またはすべて `Nullable` もしくは `DEFAULT` 付き）であることを要し、省略できない通常列があればエラー（`INVALID_REQUEST`）とする |
| `ORDERING KEY` | 任意 | 順序キー（`STRING` の式） |
| `HEADERS` | 任意 | ヘッダ（[ヘッダ](#ヘッダ)）。`Map(STRING, STRING)` の式 |
| `VISIBLE AT` | 任意 | イベントが見えるようになる時刻（`TIMESTAMP` の式。同期 `EMIT INTO` のみ） |
| `VISIBLE AFTER` | 任意 | コミット時刻からイベントが見えるようになるまでの期間（`INTERVAL` の式。同期 `EMIT INTO` のみ） |
| `NAMED` | 任意 | イベントの名前（`STRING` の式）。同期 `EMIT INTO` で `VISIBLE AT` または `VISIBLE AFTER` と一緒にだけ書ける |
| `ON CONFLICT` | 任意 | 同じ名前の未可視イベントがすでにある場合の挙動。`NAMED` があるときだけ書ける。`REJECT` はエラー（`NAMED_EVENT_EXISTS`）とし、`IGNORE` はそのイベントを出さない。既定値は `REJECT` |
| `FROM` | 任意 | 指定すると、結果の行ごとに 1 件のイベントを出す。`FROM` があるときは、`VALUES` に書けるタプルは `1` 組までとする（`2` 組以上書いた場合は `INVALID_REQUEST`） |
| `ON ROW ERROR SKIP` | 任意 | 入力要素と 1 対 1 に対応する形で、イベントごとの検証・発行エラーを `StepResult.row_errors` に記録して残りのイベントの発行を続ける（[行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip)） |
| `RETURNING` | 任意 | 出したイベントの列を返す（下記） |

* **同一パーティションへの同期発行（`EMIT INTO`）：**
  * 対象は同じ名前空間内一意の名前で解決される Stream または Queue である（テーブルや Consumer 等を指定した場合は `OBJECT_NOT_FOUND`、Schedule を指定した場合は `INVALID_REQUEST`。[受け取りと決着](schedules.ja.md#受け取りと決着)）。
  * 対象が `TENANT KEY (<col>)` を宣言した Stream または Queue の場合は、同じテナント型をリクエストの `tenant` に指定したトランザクションからのみ実行できる（テナント未指定または異なるテナント型のトランザクションからは `INVALID_REQUEST`）。`(<列>, ...)` で `<col>` を省略するとトランザクションの `tenant.id` が自動で設定され、明示した値が `tenant.id` と異なる場合は `TENANT_MISMATCH`（`NULL` は `NOT_NULL_VIOLATION`）とする。
  * 対象がグローバル Stream またはグローバル Queue（`TENANT KEY` なし）の場合は、テナントを指定しないトランザクション（Global Shard）からのみ実行できる（テナントを指定したトランザクションからは `INVALID_REQUEST`）。
* **列と値の検証（同期・非同期に共通）：**
  * `(<列>, ...)` に存在しない列を書いた場合は `OBJECT_NOT_FOUND`、同じ列を重複して書いた場合・生成列を書いた場合・各 `VALUES` タプルの式の数が列の数と一致しない場合は `INVALID_REQUEST` とする（`INSERT` と同じく、列の一覧のない `VALUES` は `SQL_SYNTAX` とする。[実行規則](sql.ja.md#実行規則)）。
  * 省略した通常列（同期 `EMIT INTO` で自動設定される `TENANT KEY` 列を除く）には `DEFAULT`（なければ `NULL`）を入れ、生成列を計算したうえで、非 `Nullable` 列の `NULL` 検査（違反時は `NOT_NULL_VIOLATION`）と `CHECK` 制約の検査（違反時は `CHECK_VIOLATION`）を行う。
  * 句の値はすべて式であり、パラメータも関数も使える。`FROM` があるときは、`VALUES`、`ORDERING KEY`、`HEADERS`、`VISIBLE AT` / `VISIBLE AFTER`、`NAMED` のすべての式から `FROM` の列を参照できる。
* 書いた `HEADERS`、`VISIBLE AT`、`VISIBLE AFTER` の値に `NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。任意句の `ORDERING KEY` または `NAMED` に `NULL` が渡った場合は、そのイベントでは指定なし（名前なし、`ON CONFLICT` も働かない）として扱う。
* `EMIT` は、出したイベントの件数を返す（[文の結果](sql.ja.md#文の結果)）。
* 同期 `EMIT INTO` の `RETURNING` には、[Stream を読む](#stream-を読む)のシステム列 8 列、`_receipt`（`Nullable(STRING)`）、およびその対象の定義列を書ける（`RETURNING *` はこの順に並べる）。出したイベントごとに 1 行を返す。`ON CONFLICT IGNORE` または [`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) で出さなかったイベントの行は返さない（返した各行と元の入力位置の対応は `StepResult.returned_row_indices` で返す。[文の結果](sql.ja.md#文の結果)）。`_receipt` は、`VISIBLE AT` または `VISIBLE AFTER` を指定したときに発行した文字列を返し、どちらも指定しないときは `NULL` を返す。`_caused_by` には同じトランザクションの中で決着（`ACK`・`NAK`・`DEFER`・`TERM`）した Consumer または Queue の配信の重複のない `_event_id` が決着順に自動で入る（[完了したイベントの記録と因果リンク](consumers.ja.md#完了したイベントの記録と因果リンク)）。
* 同期 `EMIT INTO` の `_seq`、`_emitted_at`、`_visible_at`、および `_caused_by` は、コミットのときに決まる。一括トランザクション（`ExecuteTx`）では、`RETURNING` はコミットのときの確定値を返す。対話型トランザクション（`TransactionRequest.execute`）では、この 4 つの列（およびそれらを含む `RETURNING *`）を `RETURNING` に書けない（`INVALID_REQUEST`。[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。`_event_id`、`_ordering_key`、`_name`、`_headers`、`_receipt`、および定義列は、対話型トランザクションでも `RETURNING` に書ける。
* `FROM` で複数のイベントを出す場合の順序は `ORDER BY` で決める。`ORDER BY` がなければ順序は不定とする。
* テーブルの[削除フック](tables.ja.md#行の削除で発行するイベントon-delete-emit-into)が発行するイベントは、行を削除したトランザクションの同期 `EMIT INTO` と同じ規則で格納する。`_caused_by` も同じ規則で決まり、行の TTL による削除で発行したイベントでは空配列 `[]` とする。

```sql
-- 同一テナント内のテーブルの読み取りからの一括発行（workspace_id は自動で補われる）
EMIT INTO billing.invoice_overdue (invoice_id, amount)
  VALUES (i.id, i.amount)
  ORDERING KEY CAST(CAST(i.id AS UUID) AS STRING)
  FROM billing.invoices AS i
  WHERE i.due_date < NOW() AND i.status = 'UNPAID'
  ORDER BY i.due_date
  RETURNING _event_id, invoice_id;

-- 0 列（または全列省略可能）のグローバル Stream への発行
EMIT INTO system_events;
```

### パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）

```sql
-- 顧客のテナントから、カードを持つ複数の店舗のテナントの Queue へ一括で非同期発行する
EMIT ASYNC INTO shop.card_refresh (shop, customer, name, phone, version)
  VALUES (h.shop, h.customer, $name, $phone, $version)
  FROM shop.card_holders AS h
  ORDER BY h.shop
  RETURNING _event_id, shop;
```

`EMIT ASYNC INTO` は、2 相コミットを使わずに異なるテナント型・異なるテナント ID・Global Shard の間でイベントを届けるトランザクション Outbox 機構である。送信元トランザクションは自シャードの永続 Outbox にだけ書き込み、コミット後にリーダーがバックグラウンドで宛先シャードへ配送する。

* **送信元と宛先の組み合わせ（経路の一貫性）：**
  * どのデータトランザクション（任意のテナント指定トランザクション、および Global Shard のテナント未指定トランザクション）から、どの Stream または Queue（任意の `TENANT KEY` Stream・Queue およびグローバル Stream・Queue）へも発行できる。
  * 送信元と宛先がたまたま同じテナント（または同じ Global Shard）である場合も、同期パスへ暗黙に短絡せず**常に Outbox を経由して非同期に配送**する。宛先の値によって配送タイミングの前提や `RETURNING` の規則が変わらないようにするためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* **宛先テナント列の指定と権限：**
  * 対象が `TENANT KEY (<col>)` を宣言した Stream または Queue の場合、`EMIT ASYNC INTO` では `(<列>, ...)` に `<col>` を**必ず明示**しなければならない。省略した場合は、送信元トランザクションが同じテナント型であっても自動補完せずエラー（`INVALID_REQUEST`）とする。`<col>` の評価結果が `NULL` の場合は `NOT_NULL_VIOLATION` とする。対象がグローバル Stream・グローバル Queue の場合は `TENANT KEY` 列がないため通常の列指定に従う。
  * 必要な権限は、送信元トランザクション自身の実行権限（[テナント ID を指定できる認証情報](tenants.ja.md#テナント-id-を指定できる認証情報)）に加えて、**宛先 Stream または宛先 Queue の `EMIT ASYNC` 権限だけ**である（宛先が `TENANT KEY` 付きであっても、宛先テナント型に対する `ANY TENANT` 権限は要らない。同一パーティション限定の `EMIT` 権限と分離することで、クライアント向けロールには自テナントの同期 `EMIT` だけを許しつつ、テナント束縛の BFF ロールや別テナント軸のサービスロールには相手軸の直接操作権限を渡さずに非同期イベント連携だけを許可できる。[権限](security.ja.md#権限)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* **使えない句と `RETURNING`：**
  * `VISIBLE AT`、`VISIBLE AFTER`、`NAMED`、`ON CONFLICT` は `EMIT ASYNC INTO` には指定できない（`INVALID_REQUEST`）。配送遅延を伴う非同期転送と、宛先シャード上の未可視タイマー予約や `receipt` 取り消しを混ぜないためである（遅延実行が要る場合は、宛先ワーカーがイベントを受け取ったトランザクションの中で同期 `EMIT INTO ... VISIBLE AT / AFTER` を使う）。
  * `_seq` と `_visible_at` は宛先シャードへの格納確定時に決まり、`_receipt` は発行されないため、`EMIT ASYNC INTO` の `RETURNING` に `_seq`、`_visible_at`、`_receipt`、およびそれらを含む `RETURNING *` は書けない（`INVALID_REQUEST`）。書けるのは `_event_id`、`_emitted_at` と `_caused_by`（一括トランザクションの `ExecuteTx` に限る。対話型トランザクション `TransactionRequest.execute` ではコミット前のため `INVALID_REQUEST`）、`_ordering_key`、`_name`（常に `NULL`）、`_headers`、および定義列である。
* **配送の保証：**
  * **送信元との原子性：** 送信元トランザクションがコミットしたときにだけ Outbox に入り、アボートしたときは一切配送されない。
  * **ちょうど 1 回の格納：** コミットした各イベントは、宛先テナントが [`PURGE TENANT`](tenants.ja.md#truncate-と-purge) で消去されない限り（[冪等キー](transactions.ja.md#冪等キーidempotency_key)の `TX-6` と同じく、`PURGE TENANT` は 24 時間以内の物理消去 `SE-8` のため宛先テナントの受信重複排除記録も消去する）、リーダー交代、通信断、シャードの分割・移動、`PIN TENANT` / `UNPIN TENANT` を挟んでも、送信元が採番した `_event_id` および `_caused_by` のまま宛先 Stream または Queue へ重複なくちょうど 1 回格納される（`EV-11`。[不変条件](architecture.ja.md#不変条件)）。
  * **因果順序（厳密単調 HLC）：** イベントの `_emitted_at` には送信元トランザクションのコミット時刻が、`_visible_at` には宛先シャードで格納を確定したコミット時刻が入る。宛先シャードは、送信元トランザクションの論理時刻 $T_1$ より後の論理時刻 $T_3$（$T_3 \ge T_1 + 1\,\mu\text{s}$）で格納を確定して宛先の `_seq` を付与し、格納確認応答で $T_3$ を送信元へ返す。送信元シャードは $T_3$ より後の論理時刻 $T_4$（$T_1 < T_3 < T_4$）で送信 Outbox からの削除を確定し、それ以降の宛先重複排除記録の退役も $T_4$ 以降で確定する（[時刻](transactions.ja.md#時刻)、[バックアップと復元](operations.ja.md#バックアップと復元)）。
  * **順序保証と非閉塞：** 同じ送信元パーティション（同一の送信元テナント、または Global Shard）から同じ宛先パーティション（同一の宛先テナント、またはグローバル対象の Global Shard）の同じ対象（Stream または Queue）へ発行されたイベントは、送信元のコミット順（同じトランザクション内では文の実行順、`FROM` では `ORDER BY` の順）どおりに宛先へ格納される。異なる宛先パーティションへの配送は独立して進み、特定の宛先テナントの [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) や一部シャードの一時障害が他の宛先への配送を塞ぐ（Head-of-Line ブロッキングを起こす）ことはない。
* **送信元 Outbox の容量上限と待機：**
  * 未配送の送信 Outbox バイト量は 2 段で上限を持つ（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。1 段目は送信元・宛先パーティション・対象（Stream または Queue）の組ごとの上限、2 段目は送信元ごとの上限である。上限を超える `EMIT ASYNC INTO` は、組ごとの上限と送信元テナントごとの上限では `TENANT_QUOTA_EXCEEDED`、Global Shard 全体の上限では `BUFFER_FULL`（いずれも `metadata` に `limit = "outbox"` を付け、`objectType` と `objectName` は付けない。[エラー](api.ja.md#エラー)）で送信元トランザクションをアボートする。組ごとの上限があるため、配送が止まった 1 つの宛先が送信元の上限を使い切って、他の宛先や対象への発行を止めることはない。
  * 宛先 Stream（`on_full = 'REJECT'`、または `'DROP_OLDEST'` で未可視イベントだけで満杯のとき）または宛先 Queue が `max_size` / `max_size_per_tenant` に達している間、宛先テナントが Fence されている間、`PAUSE OUTBOX` / `PAUSE BACKGROUND` が有効な間、または宛先シャードが `DISK_FULL` や通信断の間は、イベントを破棄せず送信元 Outbox に保持して自動再試行する（`on_full = 'DROP_OLDEST'` の宛先 Stream では同期 `EMIT INTO` と同じく宛先の古い可視イベントを削除して格納する）。滞留状況は [`system.outbox`](system-views.ja.md#systemoutbox) と `osmia_outbox_*`（[監視指標](operations.ja.md#監視指標)）で確認できる。
* **宛先のスキーマ変更・削除との扱い：**
  * `outbox_payload` は送信元コミット時点の `catalog_version` と不変の列 ID タグ付き TLV を保持し、配送前に宛先でオンライン `ALTER { STREAM | QUEUE }`（既定値付き列の追加とその後の `DROP DEFAULT` 等を含む。[変更できるもの](schema-changes.ja.md#変更できるもの)）が行われていた場合も `.seg` と同じく各追加列の `origin_default` を補完して欠損なく格納する（スキーマ変更によって確定済み Outbox イベントが破棄されることはない）。
  * 送信元コミット後に宛先オブジェクト（内部 ID `target_object_id`）が `DROP STREAM` または `DROP QUEUE` で削除された場合（同名で再作成された場合を含む）に限り、Outbox が永久に詰まるのを防ぐため該当イベントを破棄し、`warn` ログ（`outbox_event_discarded`、`cause = 'target_dropped'`、`target_type`・`target_schema`・`target_name` を含む）と監視指標（`osmia_outbox_discarded_events_total`、`cause = 'target_dropped'`）に記録する（データ値はログに出さない）。

#### Outbox の一時停止と手動破棄

```sql
{ PAUSE | RESUME } OUTBOX;
DROP OUTBOX { FROM | TO } { TENANT <型名> <式> | GLOBAL } [ON <stream|queue>];
```

```sql
PAUSE OUTBOX;
RESUME OUTBOX;
DROP OUTBOX TO TENANT shop.shop_id '019512ef-0000-7000-8000-000000000002';
DROP OUTBOX FROM GLOBAL ON shop.card_refresh;
```

いずれもインスタンス・シャード横断の運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。必要な権限はテナントに縛られていない認証情報のうち、`PAUSE / RESUME OUTBOX` および `FROM / TO GLOBAL` の `DROP OUTBOX` では `admin` ロール、単一テナント指定の `DROP OUTBOX { FROM | TO } TENANT <型名> <式>` では `admin` ロールまたは `<型名>` の **`ANY TENANT` と `PURGE` の両方**を持つロールとする（テナントに縛られた JWT からは `PERMISSION_DENIED`。[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）。実際に状態が変化したとき（`changed = true`）は監査イベントを出力する（[監査](security.ja.md#監査)）。

* **非破壊の一時停止（`PAUSE OUTBOX` / `RESUME OUTBOX`）：**
  * インシデント調査や下流軸の切り分け時に、イベントを破棄せず全シャードの Outbox バックグラウンド配送だけを一時停止する（インスタンス全体のバックグラウンド処理をまとめて止める場合は [`PAUSE BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製) を使う）。
  * `PAUSE OUTBOX` は Meta Shard のカタログで停止状態を確定し、全データシャードへ通知して適用を確認（応答しないシャードがある場合は Schema Lease の満了を待ち、かつ停止中は宛先シャードの Adjudicator でも着信 Outbox 格納を一時拒否して飛行中バッチのすり抜けを防ぐ）してから成功を返す。停止中も送信元トランザクションの `EMIT ASYNC INTO` は Outbox 容量上限の範囲で通常どおりコミットでき、`RESUME OUTBOX` でコミット順を保ったまま配送を再開する。
  * 止めた状態は再起動・リーダー交代・復元・複製の後も保たれ、[`system.server`](system-views.ja.md#systemserver) の `outbox_paused` と `osmia_outbox_paused` 指標で確認できる。すでに止まっているときの `PAUSE OUTBOX` と、すでに動いているときの `RESUME OUTBOX` はエラーとせず、現在のカタログ版が全データシャードへ適用済みであることを確認してから `changed = false` で成功を返す（新たに切り替えたときは `changed = true`）。
* **滞留イベントの手動破棄（`DROP OUTBOX`）：**
  * 宛先 Stream または Queue の恒久的な満杯や、単一テナントの上書き復元（[`osmia import`](cli.ja.md#osmia-export-と-osmia-import) の `--discard-incoming-outbox`）において、未配送の Outbox イベントを明示的に破棄する。破棄した合計件数を `ControlResponse.count` で返し、`1` 件以上破棄したときは `changed = true`、該当する未配送イベントが `0` 件だったときは `changed = false` を返す（[文の結果](sql.ja.md#文の結果)）とともに、破棄分を `osmia_outbox_discarded_events_total`（`cause = 'manual_drop'`）および実際に `1` 件以上を破棄確定した各シャードの監査ログ（`audit`）に記録する。対象テナントが [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) で遮断中であっても（`fence_token` なしで）、[`PAUSE OUTBOX`](#outbox-の一時停止と手動破棄) や [`PAUSE BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製) の間であっても、また対象シャードが [`DISK_FULL`](operations.ja.md#ディスクの空きと書き込みの失敗) の間であっても実行できる。
  * `<型名>` は[テナント型](types.ja.md#テナント型)、`<式>` はそのテナント型の定数式またはパラメータとし、`NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。`ON <stream|queue>` を指定した場合は、宛先がその Stream または Queue である未配送 Outbox イベントだけを破棄する（対象が存在しないか Stream でも Queue でもない場合は `OBJECT_NOT_FOUND`、`TO GLOBAL` に `TENANT KEY` 対象を指定した場合、または `TO TENANT <型名> <式>` にグローバル対象もしくは `<型名>` と異なるテナント型の対象を指定した場合は `INVALID_REQUEST` とする）。
  * `FROM TENANT <型名> <式>` は指定した送信元テナントの担当 Tenant Shard に、`FROM GLOBAL` は Global Shard に残っている飛行中送信を止めたうえで該当の未配送送信 Outbox イベントをすべて破棄する。
  * `TO TENANT <型名> <式>`（または `TO GLOBAL`）は、まず現在の `ShardMap` の `epoch` を記録してクラスタ内の全データシャード（全 Tenant Shard および Global Shard）への到達可能性を確認し（破棄を始める前に応答しないシャードがある場合は、どのシャードでも破棄を行わずに未実行の `LEADER_UNAVAILABLE` を返す）、宛先シャードにその時点までの送信元別カットオフ位置を記録するとともに全データシャードで指定した宛先へ向かう該当未配送 Outbox イベントをすべて破棄し、完了前に `ShardMap` の `epoch` が変化していれば分割後の新シャード分も確認してから成功を返す。1 つ以上のシャードで破棄が始まった後に通信断等で応答を失った場合は、自動やり直しで新着イベントまで消さないよう未実行を意味する `LEADER_UNAVAILABLE` ではなく **`COMMIT_RESULT_UNKNOWN`** を返す（呼び出し側は必要に応じて `system.outbox` を確認して再実行でき、部分的に削除が確定していたシャードの監査記録も失われない）。

### 時刻指定のイベント

```sql
EMIT INTO orders.payment_timers (order_id)
  VALUES ($order_id)
  VISIBLE AFTER INTERVAL '30 minutes'
    NAMED 'order:123:expire'
    ON CONFLICT IGNORE
  RETURNING _receipt;
```

* 時刻指定の句（`VISIBLE AT`、`VISIBLE AFTER`、`NAMED`、`ON CONFLICT`）は、同一パーティションの Stream または Queue への同期 `EMIT INTO` にだけ使える。
* 保証するのは「マイクロ秒に切り捨てた指定時刻より前には見えない」ことである。指定時刻ちょうどに見えることは保証しない。
* `VISIBLE AT` と `VISIBLE AFTER` に指定できる値の範囲（トランザクション時刻 `NOW()` から `365 日` 以内、超過は `INVALID_VALUE`）は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。`VISIBLE AFTER` を指定した場合、指定時刻はコミット時刻にその期間を足した時刻となる。計算した結果が `TIMESTAMP` の値域を超える場合は、エラー（`VALUE_OUT_OF_RANGE`）とする。
* `VISIBLE AT` に過去の時刻や `NOW()` を指定した場合、および `VISIBLE AFTER` に 0 以下の期間を指定した場合は、コミットと同時に見える。
* `NAMED` の名前は、`TENANT KEY` Stream・Queue では対象オブジェクトとテナントの組ごとに、グローバル Stream・Queue では対象オブジェクトごとに一意とする。衝突を判定する対象は、まだ見えていないイベントだけである。
* 「見えるようになった順」は、イベントを見えるようにしたコミットの順である。同じコミットで見えるようになったイベントは、`_visible_at` の早い順に、`_visible_at` も同じ場合は `_seq` の小さい順に並ぶ。同じパーティションのイベントは、この順で待ち行列に並ぶ。時刻指定のイベントは、`EMIT` した順ではなく、この順で並ぶ。

#### 未可視イベントの `receipt` と `EXTEND`

* `VISIBLE AT` または `VISIBLE AFTER` を指定した同期 `EMIT INTO` は、出したイベントごとに一意な `receipt`（SQL の列名は `_receipt`）を発行する。中身に意味はなく、利用者は解釈しない。
* 未可視イベントの `receipt` は、そのイベントがコミットされ、まだ見えていない間だけ有効である。次のどれかが起きると、無効になる。
  * イベントが見えるようになった（コミットと同時に見えた場合を含む）。
  * `CANCEL` された。
  * イベントが削除された。
  * 対象の Stream または Queue が削除された。
* `VISIBLE AFTER` で出したまだ見えていないイベントの `receipt` は、単一期限の `Extend` RPC（`ExtendRequest.scheduled` に対象の `<stream|queue>`、`TENANT KEY` 対象では `tenant` を指定。[API](api.ja.md#grpc-サービス定義)）で期限を延ばせる。`receipt` の照合より先にカタログ上で対象の存在（Stream でも Queue でもない場合を含め `OBJECT_NOT_FOUND`）、パーティション軸の一致（`INVALID_REQUEST`）、および必要な権限（対象の `EMIT` 権限と、`TENANT KEY` 対象ではそのテナント型の `ANY TENANT` または同じテナントに縛られた JWT。不足時は `PERMISSION_DENIED`）を静的に確かめ、Fence 中のテナントでは `TENANT_FENCED`、別パーティションの `receipt` では `TENANT_MISMATCH` を返す。有効な `VISIBLE AFTER` の `receipt` であれば、`_visible_at` を受け付けた時点からその `VISIBLE AFTER` の期間だけ後に延ばす（計算結果が `TIMESTAMP` の値域を超える場合は `VALUE_OUT_OF_RANGE`）。延長の回数に上限はなく、`receipt` は変わらない。
* `VISIBLE AT` で出したイベントは期間を持たないため、その `receipt` に対する `Extend` は `RECEIPT_INVALID` で失敗する。配信の `receipt`・別対象の `receipt`・無効になった `receipt` に対する `CANCEL` と `Extend` も、`RECEIPT_INVALID` で失敗する（空の `receipt` は `INVALID_VALUE`）。
* 要る権限とテナントの規則は、[権限](security.ja.md#権限)および[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。

## `CANCEL`

```sql
CANCEL ON <stream|queue> { RECEIPT <式> | NAMED <式> };
```

```sql
CANCEL ON orders.payment_timers RECEIPT $receipt;
CANCEL ON orders.payment_timers NAMED 'order:123:expire';
```

* `CANCEL` は、指定した Stream または Queue のまだ見えていないイベントを単一パーティションのトランザクション（`ExecuteTx` または `Transaction`）の中で取り消す。対象オブジェクト名と選択子の種類（`RECEIPT` または `NAMED`）を必ず明示する。
  * `receipt` とイベント名はどちらも `STRING` 型でありながら、対象不在時の挙動（`RECEIPT` は `RECEIPT_INVALID` でアボート、`NAMED` は件数 `0` で成功）と OCC 読取範囲の有無が異なるため、`NAMED` の書き忘れが型検査をすり抜けて実行時の `RECEIPT_INVALID` になる誤用を構文で防ぐ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。あわせて、対象名の明示により [`osmia lint`](cli.ja.md#osmia-lint)・[`osmia query check`](cli.ja.md#osmia-query-check)・[文の統計](system-views.ja.md#文の統計)が SQL とスキーマだけで対象の存在・パーティション軸・`EMIT` 権限を静的に検証・集計できる。
* 対象が存在しない（または Stream、Queue、Schedule のどれでもない）場合は `OBJECT_NOT_FOUND`、Schedule の場合は `INVALID_REQUEST`（[受け取りと決着](schedules.ja.md#受け取りと決着)）、トランザクションのパーティション軸（`TENANT KEY` 対象では同じテナント型の `tenant`、グローバル対象では Global Shard）と合わない場合は `INVALID_REQUEST` とする。`RECEIPT` と `NAMED` の値は `STRING` の式で書く。`NULL` が渡った場合（または空文字列の `receipt` / `name` で無効な場合はそれぞれ `RECEIPT_INVALID` / `INVALID_VALUE`）はエラー（`NULL` は `INVALID_VALUE`）とする。
* `CANCEL` はコミットしたときにだけ効く。トランザクションがアボートした場合、イベントは取り消されない。
* 取り消したイベントの件数を返す（[文の結果](sql.ja.md#文の結果)）。`RECEIPT` を指定した場合は `1` である。`NAMED` を指定した場合は `0` または `1` であり、どちらも [`assert`](sql.ja.md#assert) で検証できる。
* 名前を指定した場合の対象は、`TENANT KEY` 対象ではトランザクションの `tenant.id` に属する該当名の未可視イベント、グローバル対象では該当名の未可視イベントである。同じトランザクションで先に同期 `EMIT INTO` したイベントを含め、同じトランザクションで先に `CANCEL` したイベントを含めない。
* 名前を指定した場合に、その名前のまだ見えていないイベントがなければ、エラーとせず、何も取り消さない。件数は 0 になる。予約したイベントが見えるようになることと、その取り消しが前後することは、普通に起こるためである。1 件を取り消したことを求める場合は、[`assert`](sql.ja.md#assert) を使う。
* 名前を指定した場合は、文を実行した時点で対象を決める。その後コミットまでに、その名前のイベントが変わった場合（見えるようになった場合を含む）は、トランザクションが競合する（[競合の条件](transactions.ja.md#競合の条件)）。
* `receipt` を指定した場合は、コミットのときに、その `receipt` が指定した対象（およびトランザクションのテナント）に属するまだ見えていないイベントの有効な `receipt` であることを確かめる（[未可視イベントの `receipt` と `EXTEND`](#未可視イベントの-receipt-と-extend)）。別のテナントの `receipt` は `TENANT_MISMATCH`、別の対象や配信の `receipt`・すでに見えるようになった `receipt` は `RECEIPT_INVALID` でトランザクション全体をアボートする。
* 1 つのトランザクションに同じ `receipt` を 2 回書いた場合（[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term) との重複を含む）は、エラー（`INVALID_REQUEST`）とする。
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

| 読みたいもの | 書き方 | 送れる RPC |
| --- | --- | --- |
| Stream に保持されている見えているイベントログ | `FROM <stream>` | `Query`、`ExecuteTx`、`Transaction`、`Watch` |
| Stream または Queue のまだ見えていない、時刻指定のイベント | `FROM scheduled_events(<stream\|queue>)` | `Query`、`ExecuteTx`、`Transaction`、`Watch` |
| Consumer または Queue の未決着の可視イベント（待機・配信中・再配信待ち・先送り待ち） | `FROM unsettled_events(<consumer\|queue>)`（[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)、[Queue を読む](queues.ja.md#queue-を読む)） | `Query`、読み取り専用の `ExecuteTx` / `Transaction` |
| Consumer または Queue の DLQ | `FROM dead_letters(<consumer\|queue>)`（[DLQ](consumers.ja.md#dlq)） | `Query`、`ExecuteTx`、`Transaction`、`Watch` |
| Consumer または Queue が完了・DLQ 隔離したイベントの終結記録（ペイロードなし） | `FROM completed_events(<consumer\|queue>)`（[完了したイベントの記録と因果リンク](consumers.ja.md#完了したイベントの記録と因果リンク)） | `Query`、読み取り専用の `ExecuteTx` / `Transaction` |

Schedule のティックも、`unsettled_events(<schedule>)`、`dead_letters(<schedule>)`、`completed_events(<schedule>)` で同じ RPC から読める。列の並びは [Schedule の受け取りと決着](schedules.ja.md#受け取りと決着)にある。

すべてのイベント読み取り面は、**`_` で始まるシステム列を固定の順で先頭に並べ、保持している利用者定義の列（`TENANT KEY` の列を含む）を DDL の定義順でその後ろに並べる**という単一の列順規則に従う。ペイロードを持つ 4 つの読み取り面（`FROM <stream>`、`scheduled_events(<stream|queue>)`、`unsettled_events(<consumer|queue>)`、`dead_letters(<consumer|queue>)`）は、次の共通の基本システム列 8 列（面ごとに固有の追加システム列がある場合はその直後）の後ろに対象 Stream または Queue のすべての定義列を返し、ペイロードを持たない `completed_events(<consumer|queue>)` は 8 個の終結システム列の後ろに `TENANT KEY` の列（宣言している場合のみ）を返す。暗黙の `_tenant` システム列は持たず、`_` で始まる列名は DB が予約しているため（[名前の規則](limits.ja.md#名前の規則)）、利用者が定義する列名とは決して衝突しない。

| システム列 | 型 | 内容 |
| --- | --- | --- |
| `_event_id` | `UUID` | イベントの ID（[識別子](#識別子)） |
| `_seq` | `UINT64` | Stream または Queue（およびテナント）の中の番号（[識別子](#識別子)） |
| `_emitted_at` | `TIMESTAMP` | `EMIT`（`EMIT ASYNC INTO` と削除フックによる発行を含む）した送信元トランザクションのコミット時刻（[時刻](transactions.ja.md#時刻)） |
| `_visible_at` | `TIMESTAMP` | 見えるようになる時刻。同期 `EMIT INTO` では `VISIBLE AT` の時刻（`VISIBLE AFTER` ではコミット時刻にその期間を足した時刻）とコミット時刻の遅いほう（どちらもなければコミット時刻）。`EMIT ASYNC INTO` では宛先シャードで格納を確定したコミット時刻（OS の時計が後ろへ動いた場合と、ノードの時計が違う場合は、`_emitted_at` より前になることがある） |
| `_ordering_key` | `Nullable(STRING)` | 順序キー。付けていなければ `NULL` |
| `_name` | `Nullable(STRING)` | `NAMED` で付けた名前（`EMIT ASYNC INTO` では常に `NULL`） |
| `_headers` | `Map(STRING, STRING)` | 利用者が付与した[ヘッダ](#ヘッダ) |
| `_caused_by` | `Array(UUID)` | 送信元トランザクションの中で決着した Consumer または Queue の配信の重複のない `_event_id` の並び（決着順、なければ空配列 `[]`。[完了したイベントの記録と因果リンク](consumers.ja.md#完了したイベントの記録と因果リンク)） |

* `SELECT` は読むだけで、配信や決着の状態には影響しない。
* **書き込みトランザクションで読める面と読み取り専用の観測面：** `FROM <stream>`、`scheduled_events(<stream|queue>)`、`dead_letters(<consumer|queue>)` は、並行ワーカーの通常の配信・`EXTEND`・`ACK` で変化せず、予約の取り消しや DLQ の再投入・順序キー検査など書き込みトランザクション内で原子的に参照する用途を持つため、`Query`・`ExecuteTx`・`Transaction`・`Watch` のいずれからも読める。一方、並行ワーカーの稼働やリングバッファ回収によって絶えず変化する消費進行の観測面（`unsettled_events(<consumer|queue>)`、`completed_events(<consumer|queue>)`）は、読み書きトランザクションとの `TX_CONFLICT` や有界リングバッファを用いた誤った冪等判定を構造的に防ぐため、**読み取り専用の `Query` RPC および `read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)（`ExecuteTx` および `Transaction`）専用**とする（`read_only = false` の `ExecuteTx` / `Transaction` または `Watch` の文の中で参照した場合はサブクエリや `WITH` 内を含め `INVALID_REQUEST` とする。[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)）。
* トランザクションの中の `FROM <stream>`、`scheduled_events()`、`dead_letters()`（ならびに `Query` および読み取り専用トランザクションのすべての読み取り面）は、スナップショットの時点の状態（およびそのスナップショットのカタログ版の列定義）を読む。スナップショットの後に見えるようになったイベント（スナップショット後に Outbox から到着したイベントを含む）は、その読み取りには現れない。
* イベントと消費窓口への操作（`EMIT`、`CANCEL`、決着、`INSERT INTO dead_letters()`、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK CONSUMER`、`TRUNCATE STREAM`、`TRUNCATE QUEUE`、`PURGE TENANT`）の結果は、コミットのときに効く。同じトランザクションの中の読み取りには現れない。イベントの `_seq`、`_emitted_at`、`_visible_at`、`_dead_lettered_at` が、コミット（または Outbox 配送確定）のときに決まるためである。
* ただし、`NAMED` の衝突の判定と `CANCEL` の対象には、同じトランザクションで同期 `EMIT INTO` したイベントを含める。
* `unsettled_events(<consumer|queue>)` は基本システム列 8 列の直後に配送状態のシステム列 7 列を（[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)）、`dead_letters(<consumer|queue>)` は DLQ 固有のシステム列 6 列を返す（[DLQ のイベントの列](consumers.ja.md#dlq-のイベントの列)）。
* `scheduled_events(<stream|queue>)` は、基本システム列 8 列の直後（定義列の前）に、未可視イベントの `_receipt`（`STRING`）を返す（[未可視イベントの `receipt` と `EXTEND`](#未可視イベントの-receipt-と-extend)）。他のイベント読み取り面は `_receipt` 列を持たない。どの読み取り面も、必要な読み取り権限は文が名指しした対象オブジェクト（`STREAM`、`QUEUE`、または `CONSUMER`）自身の `SELECT` 権限に統一される（`scheduled_events()` で取得した `_receipt` で `CANCEL` や `EXTEND` を行うには、対象の `EMIT` 権限とテナント一致が要る。[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。

```sql
SELECT _event_id, _visible_at, workspace_id, order_id, _name, _receipt
FROM scheduled_events(orders.payment_timers)
ORDER BY _visible_at;
```

* `TENANT KEY` Stream・Queue（および `TENANT KEY` Stream を購読する Consumer）に対して同じテナント型を `tenant` に指定したリクエストでは、そのテナントのイベントだけが見える。`tenant` を指定せずに全テナントを横断して読む場合は、`Query` RPC で `CROSS TENANT SELECT ...` を送る（通常 SQL で `tenant` を省いた場合は `INVALID_REQUEST`）。要る権限とパーティション軸の規則は、[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)と[テナント ID を指定していないトランザクションの文](tenants.ja.md#テナント-id-を指定していないトランザクションの文)にある。
* 並び順は、[行の順序](sql.ja.md#行の順序)に従う。順番に読むときは `FROM <stream>` では `ORDER BY _seq`、`scheduled_events()` では `ORDER BY _visible_at` を書く。[ページング](api.ja.md#ページング)で補う一意なキーは、`FROM <stream>` と `scheduled_events()` のどちらでも `_seq` である。キーの順に読める `ORDER BY` は、`FROM <stream>` では `_seq` だけのもの、`scheduled_events()` では `_visible_at` だけのものである。
* 読んだところを覚えて `WHERE _seq > $last_seq` で続きを読むアプリは、`_seq` と一緒に、その読み取りの応答の `watermark` を保存し、次の読み取りの `min_watermark` に渡す。バックアップの時点へ戻した後は、失われたイベントの `_seq` を、別のイベントがもう一度使うことがあるためである。`WATERMARK_INVALID` を受けたときは、先頭から読み直し、`_event_id` で処理済みのイベントを除く（[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)）。
* `FROM <stream>` では `_seq` と `_emitted_at`、`scheduled_events()` では `_visible_at`・`_seq`・`_name`・`_event_id`（および `CROSS TENANT` クエリでの `TENANT KEY` 対象における `TENANT KEY` の列）への条件を書くと、読む範囲が、その範囲に狭まる。ただし、`FROM <stream>` を `_seq` の順に[ページング](api.ja.md#ページング)する読み取りでは、`_emitted_at` への条件で狭まる範囲が、条件より広いことがある。`EMIT ASYNC INTO` で遅れて届いたイベントと、OS の時計が後ろへ動いた後のイベントは、`_seq` の順と `_emitted_at` の順が違うためである。広がる幅は、そのテナントでこれまでに最も大きかったずれである。それ以外の条件（他の定義列への条件を含む）だけでは、対象パーティションの全体が読む範囲になる。トランザクション内の読み取りでは、読む範囲を競合の判定にも使う（[競合の条件](transactions.ja.md#競合の条件)）。

## Stream のデータを消す

`TRUNCATE STREAM`（および Queue の `TRUNCATE QUEUE`）と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。Stream 自体の削除は、[削除](schema-changes.ja.md#削除)にある。
