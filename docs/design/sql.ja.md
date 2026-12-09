# SQL

この文書は、OsmiaDB の SQL の構文の記法、字句規則、書ける文の全体像と送り方、標準 SQL のスコープ、実行規則、`EXPLAIN`、文の結果と `assert`、および `upsert` を定める。各機能の構文の詳細は、それぞれの仕様書にある。

## 構文の記法

各仕様書は、文の構文を次の記法で書く。

| 記法 | 意味 |
| --- | --- |
| 大文字の語 | キーワード。そのまま書く |
| `<名前>` | 利用者が置き換える部分 |
| `[ ]` | 省略できる部分 |
| `{ A \| B }` | どれか 1 つを選ぶ |
| `, ...` | 直前の要素を、`,` で区切って繰り返せる |

* 構文の後に示す SQL の例は、説明のためのものである。構文と例が食い違う場合は、構文に従う。

## 字句規則

字句規則は標準 SQL に従う。異なる点と、標準が決めていない点は次のとおりである。

* オブジェクトの名前は、小文字で書く。大文字を小文字に読み替えることはしない（[名前の規則](limits.ja.md#名前の規則)）。
* 組み込み関数の名前と組み込みの型の名前は、キーワードと同じく、大文字と小文字を区別しない。
* 文の終わりの `;` は、あってもなくてもよい。

### 予約語

予約語の一覧は [`defs/reservedwords.txtpb`](../../defs/reservedwords.txtpb) にある。予約語は、引用符で囲まなければ名前に使えない。

* 一覧にない語は、キーワードであっても名前に使える。`EMIT` や `VISIBLE` のような OsmiaDB 独自の文のキーワードは、書かれた位置で見分ける。
* 引用符で囲んだ名前は、キーワードとして扱わない。
* 予約語を増やすことは、互換性を壊す変更として扱う（[互換性](operations.ja.md#互換性)）。
* `CROSS`、`INNER`、`JOIN`、`LEFT`、`OFFSET` は、文法のどこにも現れない（[SQL のスコープ](#sql-のスコープ)）。それでも予約語に残す。外した後で構文を足すと、予約語を増やすことになるためである。

## 文の一覧

OsmiaDB は、標準 SQL のクエリ・DML・DDL に加えて、Stream・Consumer・テナント・認証・運用を操作する独自の SQL 文を持つ。文は、区分に分かれる。区分は、文を送れる RPC（[文の送り方](#文の送り方)）と、`EXPLAIN` を付けられるかどうかを決める。文と区分の一覧は [`defs/statements.txtpb`](../../defs/statements.txtpb) にある。

* クエリ：`SELECT` は、テーブル、`FROM <stream>`、`dead_letters()`、`scheduled_events()`、`system.*` ビューを読む。仕様の正本は、[SQL のスコープ](#sql-のスコープ)、[`EXPLAIN`](#explain)、[Stream を読む](streams.ja.md#stream-を読む)、[システムビュー](system-views.ja.md)である。
* テーブル DML：`INSERT` は、`ON CONFLICT` を含む。`INSERT ... SELECT`、`UPDATE`、`DELETE` は、`IN BACKGROUND` を含む。`TRUNCATE TABLE`、`PURGE SUBJECT`、`SET AUTO_INCREMENT` を含む。仕様の正本は、[`upsert`](#upsert)、[テーブル](tables.ja.md#自動採番)、[Append-Only テーブル](tables.ja.md#append-only-テーブル)、[ジョブ](jobs.ja.md)、[テナント](tenants.ja.md#truncate-と-purge)である。
* Stream / Consumer 操作（DML）：`TRUNCATE STREAM`、`TRIGGER SCHEDULE`、`FENCE TENANT`、`UNFENCE TENANT` を含む。仕様の正本は、[Stream](streams.ja.md)、[Consumer](consumers.ja.md)、[Schedule](schedules.ja.md)、[テナント](tenants.ja.md#truncate-と-purge)である。
* DDL：`CREATE / DROP TYPE`、`CREATE / ALTER / DROP TABLE`、`CREATE APPEND ONLY TABLE`、および `CREATE / ALTER / DROP STREAM`（`CREATE / ALTER / DROP CONSUMER`、`CREATE / ALTER / DROP SCHEDULE` を含む）は、`TENANT KEY`、`SHARED`、`LINK`、`TIME KEY`、`DEDUP KEY`、`SUBJECT KEY`、`INDEX`、`TTL`、`IN BACKGROUND` を含む。DDL と認証・権限の文は Meta Raft 専用の `ExecuteTx` トランザクションとして実行し、対話型 `Transaction` やデータ DML とは混ぜられない（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。仕様の正本は、[オブジェクトと名前空間](objects.ja.md)、[型](types.ja.md#名目型)、[テーブル](tables.ja.md)、[Stream](streams.ja.md)、[Consumer](consumers.ja.md)、[Schedule](schedules.ja.md)、[スキーマの変更](schema-changes.ja.md)である。
* 認証・権限：仕様の正本は、[認証と権限](security.ja.md)である。
* 運用制御：仕様の正本は、[状態と操作](jobs.ja.md#状態と操作)、[一時停止](consumers.ja.md#一時停止)、[一時停止](schedules.ja.md#一時停止)、[`system.queries` と `KILL QUERY`](system-views.ja.md#systemqueries-と-kill-query)、[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)である。
* トランザクション制御：`BEGIN` は、`FOR TENANT` を含む。`osmia sql` が解釈する。サーバーに送る文には書けない。仕様の正本は、[テナント](tenants.ja.md#対話型トランザクションでの指定)、[API](api.ja.md)である。

### 文の送り方

文の区分ごとに、送れる RPC と、テナント ID を指定したリクエストで送れるかどうかが決まっている（[gRPC サービス定義](api.ja.md#grpc-サービス定義)）。対応は [`defs/statements.txtpb`](../../defs/statements.txtpb)（`classes`）にある。

* 送れない組み合わせは、エラー（`INVALID_REQUEST`）とする。
* DDL と認証・権限の文をテナント ID を指定したトランザクションに書けない理由は、[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)にある。
* 運用制御の文は、トランザクションではない。実行した時点で効き、取り消せない。
* `Control` には、1 つの文だけを送る。テナント ID と冪等キーは、持たない。
* `Control` の結果が分からない場合は、公式 SDK は、自動ではやり直さない。呼び出し側が、システムビューで状態を確かめる。

## SQL のスコープ

SQL の構文は、OLTP とアプリ内蔵の時系列集計（管理画面・顧客向けレポート・監査ログ）の実務に必要な範囲へ明確に絞る。

日常的に書く SQL と Append-Only テーブル上の時系列集計は素直に書けるようにし、ペタバイト級の全社 BI のような大規模 OLAP は外部の分析基盤へ委ねる。実装を複雑にするものや、実行時間が読めないものは持たない。

| 機能 | 扱い |
| --- | --- |
| 厳格な型定義、名目型（`CREATE TYPE`）、主キー、単一列ビットマップ索引（読み取り時の集合演算結合）、ユニーク制約、`CHECK` 制約、生成列（`STORED`）、`Array(T)` の列への multi-valued index、自動採番、`SHARED` 共有テーブル | 採用（[型](types.ja.md#名目型)、[テーブル](tables.ja.md)、[テナント](tenants.ja.md#テナントなしのデータ)） |
| Append-Only テーブル（`CREATE APPEND ONLY TABLE`、`TIME KEY`、`DEDUP KEY`、`SUBJECT KEY`、`PURGE SUBJECT`、`TTL`）、時系列集計・ギャップ補完（`GROUP BY ... FILL`、`date_trunc`、`time_bucket`、`date_part`、`percentile`）、条件付き集計（`FILTER (WHERE ...)`）、および決定論的スケッチ集計（`approx_count_distinct`、`approx_percentile`） | 採用（[Append-Only テーブル](tables.ja.md#append-only-テーブル)、[時系列バケットの補完（`GROUP BY ... FILL`）](#時系列バケットの補完group-by--fill)、[式と関数](expressions.ja.md)） |
| 演算子、条件式、組み込み関数（`non_null` を含む）、集計関数、ID 生成関数、`last_insert_value()`、静的パラメータ型推論 | 採用（[式と関数](expressions.ja.md)） |
| `SELECT` の基本（`WHERE`、`ORDER BY`、`LIMIT`、`DISTINCT`、`GROUP BY` / `HAVING`）と `FROM unnest(...)` | 採用（[配列を行に展開する](expressions.ja.md#配列を行に展開する)） |
| `OFFSET` | 持たない。結果の分割読み取りは、リクエストのページングで行う（[行の順序](#行の順序)、[ページング](api.ja.md#ページング)） |
| `JOIN`（`INNER`、`LEFT`、`CROSS`、`RIGHT`、`FULL`）と、`FROM` の複数の項目 | 持たない。宣言した関係は `LINK` でたどり、それ以外の関係はサブクエリで読む（下記）。`FROM` に 2 つの項目を書けるのは、配列の列を行に展開する `unnest` だけである（[配列を行に展開する](expressions.ja.md#配列を行に展開する)） |
| サブクエリ（`IN`、`EXISTS`、1 列および 2 列以上のスカラーサブクエリ、`ARRAY(<query>)`。相関するものを含む） | 採用。相関を外して結合に書き換えるような最適化はしない（[入れ子の結果](expressions.ja.md#入れ子の結果)） |
| `WITH`（共通テーブル式） | 再帰しないものだけを採用。木構造は、経路を列に持つ（materialized path）などの設計で表す |
| `UNION` / `UNION ALL`、`INSERT ... SELECT`、`RETURNING`（`INSERT`、`UPDATE`、`DELETE`） | 採用 |
| upsert（`INSERT ... ON CONFLICT`） | 採用（下記） |
| `EXPLAIN` | 採用（[`EXPLAIN`](#explain)） |
| ウィンドウ関数、再帰する `WITH`、`MERGE` | 持たない |
| `UPDATE ... FROM`、`DELETE ... USING` | 持たない。サブクエリで書く |
| `SELECT ... FOR UPDATE` / `SKIP LOCKED` | 持たない。Serializable なのでロックは要らず、キューは Stream で作る |
| ビュー、トリガー、ストアドプロシージャ、ユーザー定義関数、一時テーブル、シーケンス | 持たない。トリガーの役目は `EMIT` と Consumer が担い、ロジックはアプリに置く |
| リンク（`LINK`）と、リンクをたどる `.` および複数項目射影 `.(...)` | 採用（[リンク](tables.ja.md#リンク)、[リンクをたどる](expressions.ja.md#リンクをたどる)） |
| 外部キー（`FOREIGN KEY`、`REFERENCES`） | 持たない。テーブルの間の関係は、リンクで宣言する |
| 塊に分けて実行する、原子的でない更新、削除、挿入 | 採用。`UPDATE`、`DELETE`、`INSERT ... SELECT` に `IN BACKGROUND` を付ける（[バックグラウンドの `UPDATE` と `DELETE`](jobs.ja.md#バックグラウンドの-update-と-delete)、[バックグラウンドの `INSERT ... SELECT`](jobs.ja.md#バックグラウンドの-insert--select)） |

* **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 多くの DB は `JOIN` を持つ。OsmiaDB は持たない。
  * 宣言した関係は、リンクでたどる（[リンクをたどる](expressions.ja.md#リンクをたどる)）。1 つの行と、それを指す行の一覧は、`ARRAY(<query>)` で読む（[入れ子の結果](expressions.ja.md#入れ子の結果)）。宣言していない関係は、`EXISTS`、`IN`、スカラーのサブクエリで読む。そのため、関係の形ごとに、書き方が 1 つになる（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
  * 平らな結合が親の行を子の数だけ繰り返す誤りと、`INNER` と `LEFT` の取り違え（`ON` の条件を `WHERE` に書く誤りを含む）は、書けない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * 代わりに、決まった形のない調査のクエリは長くなる。宣言していない関係から列を読み、合う行のない行を落とす文は、同じ条件を、スカラーのサブクエリと `EXISTS` の両方に書く。
  * `JOIN` を書いた文は、他の持たない構文と同じく、エラー（`SQL_SYNTAX`）とする（[エラー](api.ja.md#エラー)）。

## 実行規則

* 使うキーと索引は、[索引の選び方](#索引の選び方)の規則で文の字面とスキーマから静的に決まる。統計情報から結合順を探索するような、コストに基づくオプティマイザは持たない。実行計画と競合の範囲を予測できるようにするためである。
* パラメータは `?` で位置指定する。
  * 送ったパラメータの数が、文の中の `?` の数と違う場合は、エラー（`INVALID_REQUEST`）とする。文の構文は正しく、リクエストの形が誤っているためである。
* `INSERT`、`INSERT ... SELECT`、および `VALUES` を伴う `EMIT` は、テーブルまたは Stream の名前の後に、書き込む列の一覧を書く。一覧のない文は、エラー（`SQL_SYNTAX`）とする（全通常列が省略可能な Stream で `VALUES` ごと省略する `EMIT` を除く。[`EMIT`](streams.ja.md#emit)）。
* **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 多くの DB は、列の一覧のない `INSERT` を受け付け、値をテーブルの列の順に割り当てる。OsmiaDB は受け付けない。
  * 列の順と数に頼る文は、列を足す（[変更できるもの](schema-changes.ja.md#変更できるもの)の `ADD COLUMN`）と、失敗するか、型が合えば値を別の列へ黙って入れる。列の一覧を書いた文では、列を足した後も、値が別の列へずれない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * 値を列の順に割り当てる形がないので、生成列を飛ばすような、その形のためだけの規則も要らない。
* `INSERT ... VALUES` または `EMIT ... VALUES` の 1 つの組の値の数が、指定した列の数と違う場合は、エラー（`INVALID_REQUEST`）とする。値の数は文法では決まらず、文の形が列の数と合わないという誤りなので、パラメータの数の誤りと同じに扱う。
* 1 つの `SqlStep` には 1 つの文だけを書ける。1 つの文字列に複数の文は書けない。
* 句に書く値は式であり、型の規則に従う。文字列リテラルは、句が期待する型のリテラルとして扱う（[定数リテラルの型](types.ja.md#定数リテラルの型)）。

### 時系列バケットの補完（`GROUP BY ... FILL`）

```sql
SELECT date_trunc('day', occurred_at, 'Asia/Tokyo') AS day,
       count(*) AS events,
       count(*) FILTER (WHERE status = 'ERROR') AS errors,
       coalesce(sum(amount), 0) AS revenue
FROM order_facts
WHERE occurred_at >= ? AND occurred_at < ?
GROUP BY day
FILL FROM ? TO ? STEP '1 day' TIME ZONE 'Asia/Tokyo'
ORDER BY day ASC;
```

* `GROUP BY` のキーが `TIMESTAMP`（または `TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)）の式 1 つだけである `SELECT` では、`GROUP BY <キー>` の直後に `FILL FROM <開始式> TO <終了式> STEP <文字列リテラル> [TIME ZONE <文字列リテラル>]` を書ける（`GROUP BY` が 2 列以上の場合や `TIMESTAMP` 以外の型の場合は `INVALID_REQUEST`）。
* `<開始式>` と `<終了式>` はテーブルの列を参照しない `TIMESTAMP`（または `<キー>` と同じ名目型）の式とする（評価結果が `NULL`、または `<終了式> < <開始式>` の場合は `INVALID_VALUE`）。
* `STEP` には `'<正の整数> {year|quarter|month|week|day|hour|minute|second}[s]'` の形の文字列リテラルを書き、省略可能な `TIME ZONE` には IANA Time Zone Database のタイムゾーン名の文字列リテラル（省略時は `'UTC'`）を書く（リテラル以外は `TYPE_MISMATCH`、書式不正または未知のタイムゾーンは `INVALID_VALUE`）。`GROUP BY` の `<キー>` の式自体が、同じ間隔およびタイムゾーンの `date_trunc` または `time_bucket` でなければならない（不一致は `INVALID_REQUEST`）。
* サーバーは `<開始式>` を指定された `STEP` と `TIME ZONE` のバケット開始時刻へ切り下げた位置から `<終了式>` 未満（半開区間 `[aligned_start, end)`）までの連続バケットを生成する（生成バケット数が上限を超える場合は `SIZE_LIMIT_EXCEEDED`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。入力行が 0 行のバケットでは、各集計関数を空入力値（`count`・`approx_count_distinct` は `0`、その他は `NULL`）として選択リストの式と `HAVING` を評価する。
* **単調時間バケットのストリーミング実行：** 単一テナント（または非テナント）の Append-Only テーブルを読むクエリで、`GROUP BY` が `TIME KEY` の列に対する `date_trunc` または `time_bucket` 1 列である場合、エンジンは `TIME KEY` の昇順に走査してバケット境界をまたぐたびに確定したバケットを順次送出する。この場合、同時に作業メモリに保持するグループ状態は進行中の 1 バケット分のみとなる（他の `GROUP BY` と同じくリクエストの `page_size` ページングの対象外とし、`Query` のストリームで返す）。

### 行の順序

* `ORDER BY` のない文が返す行の順序は、決めない。同じ文でも、索引を足すと順序が変わることがある。主キーの順のような順序を決めると、索引を使うたびに並べ替えが要るためである。
* `ORDER BY` のキーが等しい行どうしの順序も、決めない。ページングでは、サーバーが末尾に一意なキーを補って全順序を決める（[ページング](api.ja.md#ページング)）。
* `LIMIT` は、`ORDER BY` がなくても書ける。返す行の集合は、決めない。行があるかどうかを確かめる場合や、どれでもよい N 行を読む場合に使う。
* `LIMIT` の値が負か `NULL` の場合は、エラー（`INVALID_VALUE`）とする。文の形は正しく、値が行の数として取れる範囲の外にあるためである。
* `OFFSET` は持たない。書いた文は、他の持たない構文と同じく、エラー（`SQL_SYNTAX`）とする（[エラー](api.ja.md#エラー)）。結果を分けて順に読むには、リクエストのページングを使う（[ページング](api.ja.md#ページング)）。
* **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 多くの DB は `OFFSET` を持つ。OsmiaDB は持たない。
  * `OFFSET` は、読み飛ばす行を先頭から走査するため、ページが深くなるほど遅くなる。索引を足しても、速くならない。データが少ないテストでは見えず、データが増えた後に初めて現れ、索引では直せない性能劣化を残さない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * `WHERE` に再開位置の比較を自分で書く方法では、`NULL` の 3 値論理、`ASC` と `DESC` の混在、一意なキーの書き落としによる行の重複と欠落が起き、1 ページ目と 2 ページ目以降で文も分かれる。ページングをリクエストの項目に一本化することで、最初のページも続きのページも、同じ 1 つの文で読めるようにする（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。

### 索引の選び方

文が通常テーブルを読むたびに、使うキーと索引を、文の字面・スキーマ・リクエストのテナント ID 指定の有無だけから、次の規則で決定論的に決める。統計情報やデータの偏りにはよらない。

* 範囲を狭める条件は、`WHERE` の条件の中の次の形のものである。`<式>` は、読むテーブルの列を参照しない式である。外側のクエリの列、パラメータ、リテラルを含められる。
  * 評価するたびに値が変わりうる式（`uuidv7()`、`uuidv4()`、それらを含む式）は、`<式>` に含めない。そのような式との条件は、範囲を狭めない。これらの関数は行ごとに評価し、文で一度だけの値に置き換えないので（[ID の生成](expressions.ja.md#id-の生成)）、範囲の端が 1 つに決まらないためである。
  * 等しい条件：`<列> = <式>`、`<列> IN (<式>, ...)`、`<列> IN (<query>)`、`<列> IS NULL`、`Array(T)` の列への `has`、`has_any`、`has_all`
  * 範囲の条件：`<列>` と `<式>` の `<`、`<=`、`>`、`>=`、`BETWEEN`
  * リンクをまたぐ条件：`<リンクパス>.<列>` に対する上の等しい条件と範囲の条件（`<リンクパス>.<列>` 側と自テーブルのリンク構成列側の双方に使える主キーまたは索引があるとき）
* `<列> IN (<query>)` が範囲を狭めるのは、クエリが外側のクエリを参照せず、評価するたびに新しい値を返す関数（`uuidv7()`、`uuidv4()`）を呼ばない場合である。それ以外の `IN (<query>)` と、`NOT IN (<query>)` は、範囲を狭めない。
  * クエリは、1 回だけ実行する。読み取りは、クエリが返す値ごとに 1 つの範囲を読む。値の集合は、文の作業メモリに数える（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
  * 読んだ範囲には、値ごとの範囲と、クエリが読んだ範囲が入る（[競合の条件](transactions.ja.md#競合の条件)）。
  * 例：`WHERE t.id IN (SELECT tt.task_id FROM task_tags AS tt WHERE tt.tag_id = ?)` は、`tasks` の読み取りを該当タグを持つタスクに狭め、他の単一列ビットマップ条件ともそのまま集合演算で結合する。
* `<式> = <列>` も、`<列> = <式>` と同じに範囲を狭める。`=` の結果は両辺の順によらないので、書き方によって読む範囲が変わらないようにするためである。
* 使うキーと索引は、次の優先順で決める。
  1. **主キーまたは `UNIQUE` 制約による直接引き（全列の等価条件）：** 一番外側の `AND` に主キーの全列に対する単一の `=` 条件がある場合、またはそのテーブルの読み取り（`WHERE` の他の条件および `ORDER BY`）に単一列ビットマップ索引が一切関与せず主キー全列もしくはいずれかの `UNIQUE` 制約全列に対する等しい条件（`=`、`IN`）がある場合は、そのキーだけで直接読む（ビットマップ索引は使わない）。複数の候補がある場合は主キーを優先し、`UNIQUE` 制約どうしでは名前がバイト順で最も前のものを選ぶ。
  2. **単一列ビットマップ索引と主キー範囲（`BitmapPK`）の結合：** 1 に当たらない場合、`WHERE` の条件式（`AND`、`OR`、`NOT` でつながった絞り込み条件）に現れる次の条件をすべて `row_id` のビットマップに対する集合演算（`AND` は積集合、`OR` は和集合、`NOT` は 3 値論理の補集合）で結合して候補の `row_id` を絞る。`OR` の一方の枝に索引のない条件がある場合は、その `OR` 全体は索引で絞らず残余条件として評価する。
     * 単一列ビットマップ索引（明示的な `INDEX (<列>)` と [`LINK` の自動索引](tables.ja.md#リンクの自動索引)を共有した列単位の索引）を持つ列への条件。
     * **主キーへの条件（`BitmapPK`）：** テーブルがビットマップ索引を持つとき、主キーへの `=`、`IN (<式>, ...)`、`IN (<query>)`、範囲条件、および**複合主キーの前方一致条件**も、重複した単一列索引なしにそのまま `row_id` ビットマップとして他のビットマップ条件と結合する。
     * **リンクをまたぐ条件（厳密ビットマップ濃度による双方向適応実行）：** `t.<リンク>.<列>`（多段リンクを含む）に対する索引条件または主キー条件は、参照先テーブル側の候補ビットマップ $B_{\text{target}}$ と自テーブル側の候補ビットマップ $B_{\text{local}}$ の厳密なビット数を実行時に比べ、常に小さい側から評価する（$O(\min(|B_{\text{local}}|, |B_{\text{target}}|))$）。$|B_{\text{target}}|$ が小さいとき（および参照先にビットマップ索引がなく、主キーまたは `UNIQUE` 制約の等価・範囲条件から候補の主キーが直接得られるとき）は自テーブルのリンク構成列の前方ビットマップ（または主キー前方一致）へ引き戻し、$|B_{\text{local}}|$ が小さいときは $B_{\text{local}}$ 側（自テーブル側に他の絞り込み索引がない場合はリンク構成列の索引自身、または `ORDER BY` のキー）からリンク構成列を引いて文内メモ化付きの参照先 `row_id` 所属判定で遅延評価し、`LIMIT` や `page_size` に達した時点で即座に打ち切る。`Nullable` なリンクをまたぐ `NOT (<条件>)` はリンク未設定行と参照先で `UNKNOWN` になる行の両方を除外し、`<リンクパス>.<列> IS NULL` はリンク未設定行と参照先でその列が `NULL` の行の和集合を返す。
     * **`ORDER BY` の索引利用：** `ORDER BY` が単一列ビットマップ索引を持つ列 1 つ、主キーの前方一致（1 列以上がすべて同じ向き `ASC` または `DESC`）、または 1 段のリンク先の単一列索引／主キー先頭列 1 つ（`ORDER BY s.<リンク>.<列> [ASC | DESC] [NULLS FIRST | NULLS LAST]`）である場合、その索引の順で候補を並べ替える。`ORDER BY s.<リンク>.<列>` では、同じ親または同じ値を持つ行どうし、および `NULL` 群（リンク未設定の行と参照先列が `NULL` の行は 1 つの `NULL` 群にまとまる）を自テーブル `S` の主キー順（`ORDER BY` の指定と同じ `ASC` または `DESC` の向き）でタイブレークする。
  3. **主キー・`UNIQUE` 制約の前方一致または全件走査：** 2 で使えるビットマップ索引が 1 つもない場合、一番外側の `AND` の等しい条件と範囲の条件で先頭列から最も長く一致する主キーまたは `UNIQUE` 制約（同じ長さなら主キー、次いで名前がバイト順で前の `UNIQUE` 制約）を走査する。いずれも一致しなければ主キーで全件を走査する（ただし `ORDER BY` が 2 の索引順で読める場合はその順で読む）。
* 選んだキーまたは `ORDER BY` 用の索引の順に沿って走査し、条件に合う行が、主キーを補った `ORDER BY` の順か、その逆順に 1 回ずつ現れる読み取りを、キーの順に読める読み取りと呼ぶ。[ページング](api.ja.md#ページング)は、この読み取りを途中で打ち切り、続きから読める。
* `ORDER BY` と `DISTINCT` が使わない選択リストのリンクパス（`x.(...)` を含む）および相関サブクエリ（スカラーサブクエリ・`ARRAY(<query>)`）は、`LIMIT` またはページングの 1 ページ分の出力行が確定した後に、対象キーの昇順でまとめて前方マルチシークして評価する（[評価の順](expressions.ja.md#評価の順)）。
* 選ぶキーと索引（および `EXPLAIN` の出力）は、文の字面とスキーマと、リクエストがテナント ID を指定しているかどうかだけで静的に決まる。パラメータの値、行の数、実行時のビットマップ濃度の大小には、よらない。そのため、`EXPLAIN` は、同じスキーマの下で、テナント ID の指定の有無が同じどの実行とも、同じキーと範囲を示す（[競合の条件](transactions.ja.md#競合の条件)）。
  * テナント ID を指定していないリクエストの文は、`FROM` で `TENANT KEY` を宣言したテーブルを読むとき、範囲を狭めずに主キーで読む。どのキーも、テナントごとにまとまっているためである。パスの読み取りは、これに当たらない。パスは、パスが始まる行のテナントの中で、1 つのキーを読む（[リンクとテナント](tenants.ja.md#リンクとテナント)）。利用者は、テナント ID を送るかどうかを知っており、`EXPLAIN` がこの読み方を示す。
* 索引やユニーク制約を作ったり消したりすると、すでにある文が使うキーや索引が変わることがある。文が返す行の集合は、変わらない（[索引](tables.ja.md#索引)）。行の順序は、変わることがある（[行の順序](#行の順序)）。

## `EXPLAIN`

```sql
EXPLAIN <文>;
```

```sql
EXPLAIN SELECT * FROM invoices WHERE status = ? ORDER BY id DESC;
EXPLAIN UPDATE orders SET customer_name = ? WHERE customer_id = ? IN BACKGROUND;
```

`EXPLAIN` は、文がテーブルと Stream をどう読むかを返す。使うキーと、競合の判定に入る、読む範囲が分かる（[競合の条件](transactions.ja.md#競合の条件)）。

* [`defs/statements.txtpb`](../../defs/statements.txtpb) で `explain: true` の区分の文に付けられる。それ以外の区分の文には、付けられない。
* 文は、実行しない。そのため、どの文に付けても、クエリとして扱う。`Query` でも送れる（[文の送り方](#文の送り方)）。
* パラメータは、元の文と同じように渡す。必要な権限は、元の文と同じである。
* 文が読むテーブルと Stream ごとに、使用するキー（`PRIMARY_KEY` または `UNIQUE`）および単一列索引（絞り込み用の各索引および `ORDER BY` 用の索引）ごとに 1 行を返す。行は、対象が文に現れる順に並ぶ。1 つの読み取りで `PRIMARY_KEY` と 1 つ以上の単一列索引（`'INDEX'`）を併せて使う場合は、`PRIMARY_KEY` の行を先に置き、その後に `'INDEX'` の行を `key_name`（列名）の UTF-8 バイト順に並べる。サブクエリと `WITH` が読む対象も、含める。
* 行にするのは、テーブルと、`FROM <stream>` の読み取りである。それ以外の読み取りは、行にしない。`dead_letters()`、`scheduled_events()`、システムビュー、`unnest` が、これに当たる。
* 走査しない読み取りも、行にしない。`INSERT` が、キーがまだないことを読んだとみなす場合などである。
* パス（[リンクをたどる](expressions.ja.md#リンクをたどる)）は、行を読むリンク段（例：`t.<リンク>`）ごとに、その段の対象テーブルで使うキーおよび単一列索引の行（同じ段で非主キー列の取得と `WHERE` / `ORDER BY` の単一列索引を併せて使う場合は、上の規則どおり `PRIMARY_KEY` の後に `key_name` 順の `'INDEX'`）を返す。参照先の主キー列だけをたどる段（`t.project.id` や `t.project.(id)`）は対象テーブルを読まないため行を返さない。パスの行は、パスが始まる読み取りの行のすぐ後に置き、1 つの読み取りから始まる異なるリンク段は文に初めて現れる順に並べる。なお、リンクをまたぐ `WHERE` や `ORDER BY` がある場合、起点側の読み取り（`path = 't'`）にもそのリンクが使うキー（主キー前方一致なら `PRIMARY_KEY`、そうでなければ各構成列の `'INDEX'`。ただし単一列の主キー列を含む場合はその列に `PRIMARY_KEY`）が含まれる。
* リンクの検査の読み取り（[リンクの検査](tables.ja.md#リンクの検査)）も、走査しなくても、行にする。検査の行は、他のすべての行の後に置く。親の `DELETE` や主キー更新で子のテーブルのリンクを検査するときは、そのリンクが主キー前方一致なら `PRIMARY_KEY`（`range_columns` はリンクの構成列）の 1 行を、そうでなければ各構成列の `'INDEX'`（`range_columns` はその列。単一列の主キー列を含む場合はその列のみ `PRIMARY_KEY`）を `key_name` 順に返す。検査の読み取りも、競合の判定に入るためである。
* 行にする読み取りがない文では、0 行を返す。
* 結果の列の一覧は [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb)（`EXPLAIN`）にある。

* テーブルでは、`range_columns` は、使うキーの列を、先頭から並べたものである。条件によって範囲を狭めている列までを含む。使うキーとは、`key_type` と `key_name` が示すキーである（単一列索引の `key_type` は `'INDEX'`、`key_name` は列名とし、`ORDER BY` の並べ替えだけに使う索引では `range_columns` を空とする）。
* Append-Only テーブルでは、`key_type` は `'TIME_KEY'`（実装する PR で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) を `'TIME_INDEX'` から更新する）とし、`range_columns` には時間範囲のプルーニングおよび競合判定に使う `TIME KEY` 列を含める。`filter_indexes` は、パート内転置ビットマップ索引の絞り込みに使う索引（[Append-Only テーブル](tables.ja.md#宣言と制約の規則)）である。
* Stream では、`range_columns` は、`_seq`、`_emitted_at`、`_tenant` のうち、条件によって範囲を狭めている列である（[Stream を読む](streams.ja.md#stream-を読む)）。
* トランザクションのテナント ID による絞り込みは、`range_columns` に含めない。その絞り込みは、常に働く（[競合の条件](transactions.ja.md#競合の条件)）。
* `path` は、同じテーブルを 2 回読む文で、どの行がどの読み取りかを示す。

```sql
EXPLAIN SELECT e.name,
               e.manager.name AS manager_name,
               ARRAY(SELECT r.name FROM employees AS r WHERE r.manager_id = e.id) AS reports
        FROM employees AS e
        WHERE e.id = ?;
```

| `object_name` | `key_type` | `key_name` | `range_columns` | `path` |
| --- | --- | --- | --- | --- |
| `employees` | `INDEX` | `manager_id` | `[manager_id]` | `r` |
| `employees` | `PRIMARY_KEY` | `NULL` | `[id]` | `e` |
| `employees` | `PRIMARY_KEY` | `NULL` | `[id]` | `e.manager` |

* 例のテーブルは、[リンク](tables.ja.md#リンク)にある。表は、結果の列の一部である。

## 文の結果

* 各文は、件数を 1 つ返す。行を返す文は、行も返す。
* トランザクションでは、件数を `StepResult` の `count` で返し、行を `rows` で返す（[API](api.ja.md#grpc-サービス定義)）。`Query` RPC は、行だけを返す。`Control` RPC は、どちらも返さない。
* 文ごとの件数と行の定義は [`defs/statements.txtpb`](../../defs/statements.txtpb) にある。

* `INSERT` の `DO NOTHING` と `DO UPDATE` は、[upsert](#upsert)にある。
* `CREATE TOKEN` が返す行は、[DB が発行するトークン](security.ja.md#db-が発行するトークン)にある。
* 結果の列のうち、`AS` がないものの列名は、列への参照、単純な `.` チェーン `a.b.c`（既定名 `c`）、および複数項目射影 `a.b.(...)`（既定名 `b`）ではその末尾の名前とし（[リンクをたどる](expressions.ja.md#リンクをたどる)）、それ以外の式では空の文字列とする。任意の演算式の字面から名前を作ると、同じ意味の文でも書き方によって名前が変わるためである。
* `IN BACKGROUND` を付けた文は、件数を持たない。`job_id`（`UUID`）の列を持つ行を 1 つ返す（[登録](jobs.ja.md#登録)）。`IN BACKGROUND` を付けた `UPDATE`、`DELETE`、`INSERT ... SELECT` と DDL が、これに当たる。
* `UPDATE` では、値が変わらなかった行も数える。`WHERE version = ?` のような条件で更新できたかどうかを、件数で確かめられるようにするためである。

### `assert`

* `assert` は、文の件数に付ける条件である。条件は `count_eq`（ちょうど n）、`count_min`（n 以上）、`count_max`（n 以下）のどれか 1 つとする。
* `assert` は、文を実行した時点の件数で判定する。
* 件数が条件を満たさなければ、トランザクション全体をアボートする（`ASSERTION_FAILED`）。
* 件数を持たない文に `assert` を付けた場合は、エラー（`INVALID_REQUEST`）とする。
* この判定は、文を実行した後に、文の結果で行う。そのため、文そのものが失敗した場合は、文のエラーを返す。件数を持つかどうかを文の結果で決めれば、文の種類から決める規則を別に持たなくてよいためである。
* 条件を持たない `assert` は、エラー（`INVALID_REQUEST`）とする。何も確かめない `assert` は、送り手の誤りであることが多いためである。
* `assert` は、一括トランザクションでも対話型トランザクションでも使える。構造化 `AppendBatch`、`EmitMutation`、および `Settlement` には付けられない。

## upsert

```sql
INSERT INTO counters (tenant_id, name, value) VALUES (?, ?, 1)
ON CONFLICT (name) DO UPDATE SET value = counters.value + excluded.value
RETURNING value;
```

* 構文は `ON CONFLICT (<列>) DO NOTHING` および `ON CONFLICT (<列>) DO UPDATE SET ... [WHERE ...]` とする。挿入しようとした値は `excluded.<列>` で参照する。
* `ON CONFLICT (<列>, ...)` には、通常テーブルでは主キーまたはユニーク制約で宣言した列を、Append-Only テーブルでは `DEDUP KEY` で宣言した列を書く（`DEDUP KEY` を持たない Append-Only テーブルへの `ON CONFLICT`、および Append-Only テーブルへの `DO UPDATE` は `INVALID_REQUEST`）。宣言にないテナントキーや `TIME KEY` の列は加えない。たとえば `TENANT KEY (id)` と `PRIMARY KEY (id)` を宣言したテーブルでは、`ON CONFLICT (id)` と書く。
* 衝突を判定する列は、`DO NOTHING` のときだけ省略できる。省略すると、通常テーブルではどのユニーク制約で衝突しても、Append-Only テーブルでは `DEDUP KEY` で衝突しても無視する。また、Append-Only テーブルの `ON CONFLICT ... DO NOTHING` では、同じ `INSERT` 文の中で同じ事象日・同じ `DEDUP KEY` の行が複数回現れた場合も最初の 1 行だけを挿入し、2 回目以降を無視する。
* `DO UPDATE SET` の式で、既存の行の列とも `excluded` の列とも読める列名には、テーブル名か `excluded` を付ける。付けない場合は、エラー（`INVALID_REQUEST`）とする。どちらの行を読むかを取り違えないようにするためである。
* 挿入しようとした行は、衝突して `DO UPDATE` を実行する場合も、テーブルの行として正しくなければならない。`NULL` を許さない列をすべて与え、`CHECK` 制約を満たす。そうでなければ、文はエラーとなる。行が存在するかどうかで、文が失敗するかどうかが変わらないようにするためである。この行に[自動採番](tables.ja.md#自動採番)で与えた番号は、欠番になる。
* 1 つの `INSERT` 文の中で同じキーの行を複数回更新しようとした場合は、エラー（`INVALID_REQUEST`）とする。
* 返す件数は、[文の結果](#文の結果)にある。
