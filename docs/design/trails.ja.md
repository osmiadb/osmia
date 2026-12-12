# Trail

Table・Trail・Stream・Queue の関係および名前空間の規則は、[オブジェクトと名前空間](objects.ja.md)にある。列に使える型は[型](types.ja.md)に、オンラインでの変更と削除は[スキーマの変更](schema-changes.ja.md)に、物理構造は[列指向ストレージ](columnar-storage.ja.md)にある。

## `CREATE TRAIL`

Trail は、監査ログ、操作・活動履歴、外部配信やジョブの実行結果、従量課金の利用実績、アプリ内ダッシュボード向けの Wide Events のように、「処理や行動の結果として時間軸に沿って残る確定事実の軌跡」を型付きのまま追記専用で保存し、一覧のページングと時間範囲の集計を高速に行うためのオブジェクトである。

```sql
CREATE TRAIL [IF NOT EXISTS] <trail> (
  { <列の定義>
  | TIME KEY (<列>)
  | DEDUP KEY (<列>, ...)
  | SUBJECT KEY (<列>)
  | <CHECK 制約>
  | LINK <リンク名> (<列>, ...) TO <テーブル>
  | INDEX (<列>) }, ...
) [ TENANT KEY (<列>) ] [ WITH (max_age = <値>) ];

ALTER TRAIL <trail> SET (max_age = <値>);
PURGE SUBJECT <式> FROM <trail>;
```

```sql
CREATE TRAIL order_events (
  tenant_id   tenant_id,
  occurred_at TIMESTAMP DEFAULT NOW(),
  event_id    UUID,
  customer_id UUID,
  order_id    UUID,
  plan        STRING,
  category    STRING,
  tags        Array(STRING),
  amount      DECIMAL(12, 2),
  latency_ms  INT64,
  TIME KEY (occurred_at),
  DEDUP KEY (event_id),
  SUBJECT KEY (customer_id),
  INDEX (order_id),
  INDEX (category),
  INDEX (tags),
  CHECK (amount >= 0)
) TENANT KEY (tenant_id) WITH (
  max_age = '180 days'
);
```

### 宣言と制約の規則

* `CREATE TRAIL` は、**`TIME KEY (<列>)` をちょうど 1 つ必須**とする。
  * `TIME KEY` に指定できる列は `TIMESTAMP`（または `TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)）で `Nullable` でない 1 列に限る。生成列は指定できない。
  * `TIME KEY` は時間パーティションの分割軸、シャード内のテナントごとの物理ソート順 `(time_key, _seq)`、時間範囲プルーニング、および[ページング](api.ja.md#ページング)の基準となる。Trail に対する `ORDER BY` 付きの読み取りにおける同順位の行どうしは、ページングの有無にかかわらずコミット順の内部連番 `_seq`（`ORDER BY` の最後の項と同じ `ASC` または `DESC` の向き）で決定論的にタイブレークする。ページングで補う一意なキーも内部連番 `_seq` であり、キーの順に読める `ORDER BY` は `TIME KEY` の列だけのものである（[書き込み・スナップショット・併合](columnar-storage.ja.md#書き込みスナップショット併合)）。
* `PRIMARY KEY`、`UNIQUE` 制約、`AUTO_INCREMENT` は持たない（指定した場合は `INVALID_REQUEST`）。後置句の `SHARED` は文法上書けない（`SQL_SYNTAX`）。
* **`DEDUP KEY (<列>, ...)`（任意、最大 1 つ）：** 外部 Webhook やテレメトリの再送バッチに対する、事象日単位の重複排除キーを宣言する。
  * 指定できる列は、`BOOL`（および `BOOL` を基底とする名目型）・`TIME KEY` の列・`TENANT KEY` の列を除く、`Nullable` でない比較可能なスカラー型（名目型を含む）の列とする（違反および重複列の指定は `INVALID_REQUEST`、列数の上限 16 の超過および符号化したキー値の 4 KiB 超過は `INVALID_VALUE`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。生成列も非 `Nullable` の比較可能スカラー型であれば指定できる。
  * **事象日スコープの一意性：** 同じテナント（非テナント Trail では Global Shard）かつ **`TIME KEY` の列の値が属する同一 UTC 暦日（`00:00:00Z`〜`23:59:59.999999Z`）** の中で、`DEDUP KEY` のすべての列の値の組が一意であることを保証する。コミット時刻（壁時計）には依存しないため、[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import) で異なる事象日の同一キー行を一括再投入しても衝突しない。
  * 深夜 `00:00:00Z` をまたぐ再送でも重複排除を働かせるには、`TIME KEY` の列に `DEFAULT NOW()` ではなく事象発生時の固定タイムスタンプを渡す。
* **`SUBJECT KEY (<列>)`（任意、最大 1 つ）：** 契約テナントを維持したまま特定のエンドユーザー（個人・被験者）の記録だけを [`PURGE SUBJECT`](#操作の規則) で消去するための対象列を宣言する。
  * 指定できる列は、`BOOL`（および `BOOL` を基底とする名目型）・`TIME KEY` の列・`TENANT KEY` の列を除く、`Nullable` でない比較可能なスカラー型（名目型を含む）の 1 列に限る（違反は `INVALID_REQUEST`）。生成列も非 `Nullable` の比較可能スカラー型であれば指定できる（4 KiB のキー上限は計算後の値に適用する）。
* **リンク（`LINK <リンク名> (<列>, ...) TO <テーブル>`）：** 同じテナント型のテーブル（非テナント Trail では Global Shard の `GLOBAL` テーブル）および `SHARED` テーブルに対して既定の非強制 [`LINK`](tables.ja.md#リンク) を宣言でき、`<別名>.<リンク名>.<列>` や `<別名>.<リンク名>.(...)` のパス記法（対象行が削除済みなら `NULL`）をテーブルとまったく同じ形で使える（[リンクをたどる](expressions.ja.md#リンクをたどる)）。`ENFORCED` は指定できない（指定した場合はエラー `INVALID_REQUEST`。Trail の行は `max_age`・`TRUNCATE TRAIL`・`PURGE` でしか消えないため、強制リンクを持つと親のテーブル行の削除を止め続けるためである）。主キーを持たないため、リンクの対象（`TO` の側）にはならない。
* **索引（`INDEX (<列>)`）：** テーブルと同じ `INDEX (<列>)`（既存 Trail へは `START JOB ALTER TRAIL ... ADD INDEX (<列>)` / `ALTER TRAIL ... DROP INDEX (<列>)`）で、`.cpart` ごとの**パート内転置ビットマップ索引**（辞書＋パート内行オフセット `0 .. total_rows - 1` の Roaring Bitmap）を張れる（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[パーティションとファイル構造](columnar-storage.ja.md#パーティションとファイル構造)）。
  * 索引に指定できる型は、テーブルの `INDEX (<列>)` と同じく、`BOOL` を含む比較可能なスカラー型（名目型を含む）、およびそれを要素とする `Array(T)`（multi-valued index）とする。`JSON`、`Struct`、`Map`、および `TIME KEY` の列には張れない（指定した場合は `INVALID_REQUEST`。1 つの索引値または配列要素値の符号化サイズはテーブルと同じく 4 KiB を上限とする）。
  * この索引は、スカラー列への `=`・`IS NOT DISTINCT FROM`・`IN (<式>, ...)`・`IN (<query>)`・`IS NULL`・`has(<配列式>, <列>)`・範囲比較（`<`、`<=`、`>`、`>=`、`BETWEEN`）、`Array(T)` 列への `has`・`has_any`・`has_all`、および複数索引列の `AND`・`OR`・`NOT` 結合（[`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) で有効になった項を含む）によるパート内行オフセットの絞り込み（遅延実体化）に使い、`ORDER BY` の並べ替えには使われない。読み取りの結果および競合の条件（`(tenant_id, time_key の範囲)`）は変えない。
  * 1 つの Trail あたりの索引数の上限は 64 とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* `TENANT KEY (<列>)`、`DEFAULT <式>`、`CHECK (<条件>)`、`AS (<式>) STORED` はテーブルと同じ規則で宣言できる（ただし `TENANT KEY` の列は `TIME KEY`・`DEDUP KEY`・`SUBJECT KEY` の列と兼ねられない）。
* **`WITH (max_age = <値>)`（保持期間、任意、既定値 `NULL`）：** `TIME KEY` の列を基準にデータを保持する期間を、`WITH` 設定項目（[DDL の設定項目の書き方](schema-changes.ja.md#ddl-の設定項目の書き方)）として宣言する。省略時または `max_age = NULL` のときは自動削除しない。
  * 非 `NULL` の `<値>` は、`INTERVAL` のリテラルと同じ書式の文字列リテラルで、**`'1 day'`（`86,400` 秒）の正の整数倍**（`'1 day'`、`'180 days'` など。[設定値の範囲](limits.ja.md#設定値の範囲)）でなければならない。日未満や端数を含む期間（`'12 hours'`、`'36 hours'`、`'7 days 12 hours'` など）、`0`、または負の値はエラー（`INVALID_VALUE`）とする。
  * Trail は `TIME KEY` の UTC 暦日単位で不変 `.cpart` を分割・一括回収する列指向ストアであり、行ごとの任意の時刻式による削除も列の上書きも行わないため、テーブルの行の `TTL (<timestamp式>)` および列の `TTL (<timestamp式>) SET <式>` は持たない（指定した場合はエラー `INVALID_REQUEST`。[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
  * `TIME KEY` の値が属する UTC 暦日の終端（`23:59:59.999999Z`）が保持期間を過ぎたデータは UTC 暦日単位でバックグラウンド自動削除し、多日併合済みの `.cpart` で先頭側の UTC 暦日の終端が保持期間を過ぎた場合はそのパートの `expired_before_ts` 更新と 24 時間以内の先頭日トリミング書き直しを行う（[保持期限と範囲の削除](columnar-storage.ja.md#保持期限と範囲の削除)）。UTC 暦日の終端を基準に削除するため、保持期限前の行が早く消えることはなく、期限到達から最大 24 時間は行が残って読み取りからも見える。厳密に直近 N 日だけを読み取る場合は `WHERE` 条件で絞り込む。
* オブジェクト種別（`TABLE` と `TRAIL` の違い）、`TENANT KEY`、`TIME KEY`、`DEDUP KEY`、および `SUBJECT KEY` は作成後に変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。`max_age` は `ALTER TRAIL <trail> SET (max_age = <値>)`（無期限化は `SET (max_age = NULL)`）でオンライン変更できる。
* Trail の 1 行の大きさの上限は **1 MiB** とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。添付ファイルのような大きな値はテーブルに保存し、その参照 ID を入れる。

## 操作の規則

* **`INSERT`（`VALUES`、`INSERT ... SELECT`、`FROM unnest($rows)` による一括追記、`ON CONFLICT DO NOTHING`、`RETURNING`）：** テーブルの更新や `EMIT` と同じトランザクションで原子的に確定できる（同一シャード内）。
  * `DEDUP KEY` を宣言した Trail では、重複時に `INSERT`（`ON CONFLICT` なし）は `DEDUP_VIOLATION`（複数行挿入では `rowIndex` 付き）を返し、`INSERT ... ON CONFLICT [ (<dedup列>, ...) ] DO NOTHING` は既存行および同一文内の 2 回目以降の重複行をスキップして実際に追記された行数だけを返す（[upsert](sql.ja.md#upsert)、[エラー](api.ja.md#エラー)）。`DEDUP KEY` のない Trail への `ON CONFLICT`、および Trail への `ON CONFLICT ... DO UPDATE` はエラー（`INVALID_REQUEST`）とする。
* **バックグラウンドの `START JOB [CROSS TENANT] INSERT INTO ... SELECT ...`：** テーブルまたは別の Trail から Trail へ、または Trail からテーブルへ塊に分けて写せる（[バックグラウンドの `INSERT ... SELECT`](jobs.ja.md#バックグラウンドの-insert--select)）。
* **`UPDATE`、`DELETE`（`START JOB [CROSS TENANT]` を含む）：** 禁止する（`INVALID_REQUEST`）。
* **`PURGE SUBJECT <式> FROM <trail>`：** `SUBJECT KEY` を宣言した Trail から、指定した被験者の行を消去する（`SUBJECT KEY` 未宣言の Trail、または Trail 以外のオブジェクトを指定した場合は `INVALID_REQUEST`）。
  * `<式>` は `SUBJECT KEY` の列と同じ型の式とし（[パラメータと型推論](expressions.ja.md#パラメータと型推論)）、評価結果が `NULL` の場合はエラー（`INVALID_VALUE`）とする。
  * `TENANT KEY` を宣言した Trail ではリクエストの `tenant` を指定したトランザクションからのみ実行でき、非テナント Trail では `tenant` を指定しないトランザクション（Global Shard）からのみ実行できる（違反は `INVALID_REQUEST`）。返す件数（`count`）は `0` とする。
  * コミット時点で、それまでに確定していた該当被験者の行および同じトランザクションで先に追記していた未コミットの該当行は読み取りから即座に除外され、同じトランザクションの後続の文や後のトランザクションが追記する行は残る。物理ファイルと Tombstone のバイト列は上限時間（24 時間）以内にディスクから消去する（[保持期限と範囲の削除](columnar-storage.ja.md#保持期限と範囲の削除)、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）。
  * 必要な権限は対象 Trail の `PURGE` 権限とする（`TENANT KEY` Trail でのトランザクション開始可否は [テナント ID を指定できる認証情報](tenants.ja.md#テナント-id-を指定できる認証情報)、権限は [権限](security.ja.md#権限)）。シャードの未回収 Subject Tombstone が上限に達している間は `SERVER_BUSY`、担当シャードが `DISK_FULL` の間は `DISK_FULL` で拒否し、すでに確定済みの `PURGE SUBJECT` の物理消去 Rewrite ステップは `DISK_FULL` 中も予約作業領域を使って継続する（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **`TRUNCATE TRAIL` および `PURGE TENANT`：** コミット時点で読み取りから即座に見えなくなり、物理ファイルは上限時間内にディスクから消去する（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）。
* **競合判定（OCC）：** `DEDUP KEY` を持たない Trail への `INSERT` は読んだ範囲を持たず、他の並行追記と競合しない。`DEDUP KEY` を持つ Trail への追記、`PURGE SUBJECT`、およびトランザクション内の `SELECT` の競合範囲は [競合の条件](transactions.ja.md#競合の条件) にある。

## 指す行の列で集計する

```sql
CREATE TABLE products (
  tenant_id tenant_id,
  id        UUID DEFAULT uuidv7(),
  name      STRING,
  category  STRING,
  PRIMARY KEY (id)
) TENANT KEY (tenant_id);

CREATE TRAIL sale_events (
  tenant_id   tenant_id,
  occurred_at TIMESTAMP DEFAULT NOW(),
  product_id  UUID,
  amount      DECIMAL(12, 2),
  TIME KEY (occurred_at),
  LINK product (product_id) TO products
) TENANT KEY (tenant_id);

WITH by_product AS (
  SELECT e.product_id, e.product.category AS category, sum(e.amount) AS amount
  FROM sale_events AS e
  WHERE e.occurred_at >= $since
  GROUP BY e.product_id
)
SELECT b.category, sum(b.amount) AS revenue
FROM by_product AS b
WHERE b.category IS NOT NULL
GROUP BY b.category
ORDER BY revenue DESC;
```

* 例は、売上の記録を、リンク `product` が指す商品の分類ごとに合計する。`GROUP BY e.product_id` にリンクの構成列が含まれているため、`e.product.category` はグループ（商品）ごとに 1 回だけ読まれ、Trail の行ごとには読まない（[リンクをたどる](expressions.ja.md#リンクをたどる)）。
* `WHERE b.category IS NOT NULL` は、もう存在しない商品の記録を除く。除かなければ、それらの合計は、分類が `NULL` の 1 行になる。
* 読む値は、文を実行した時点の分類である。事象が起きた時点の分類が要る場合は、上の `order_events` の `category` のように、Trail の行に入れる。
* 監査ログや履歴の一覧で、個人情報をテーブル側に分離したまま複数の属性（氏名・メールアドレスなど）をまとめて引くには、2 列以上のスカラーサブクエリ `(SELECT u.name, u.email FROM users AS u WHERE u.id = e.actor_id)`（結果は `Nullable(Struct(...))`、対象ユーザーが削除済みなら `NULL`。[入れ子の結果](expressions.ja.md#入れ子の結果)）を選択リストに書く。`LIMIT` や 1 ページ分の出力行が確定した後に対象キーの昇順でまとめて前方マルチシークされる（[索引の選び方](sql.ja.md#索引の選び方)）。

## Trail のデータを消す

`TRUNCATE TRAIL` と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。被験者単位の消去（`PURGE SUBJECT`）は、[操作の規則](#操作の規則)にある。Trail 自体の削除（`DROP TRAIL`）は、[削除](schema-changes.ja.md#削除)にある。
