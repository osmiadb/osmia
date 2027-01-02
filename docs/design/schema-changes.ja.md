# スキーマの変更

## DDL の設定項目の書き方

オブジェクトの保持・容量・配信・発火・検証に関する可変の運用設定と、テーブルの行 TTL は、すべての対象オブジェクト（テーブル、Stream、Queue、Consumer、トークン、トークン発行元）で共通して、作成時も変更時も括弧なしの `SET <項目> = <値>, ...` で書く。値の型は項目ごとに決まっている。

```sql
CREATE TABLE <table> (<列・制約・リンク・索引>, ...) [TENANT KEY (<列>) | SHARED] [SET ttl = <timestamp式>];
ALTER TABLE <table> SET ttl = <timestamp式|NULL>;
CREATE STREAM <stream> [(<列・制約・リンク>, ...) [TENANT KEY (<列>)]] [SET <項目> = <値>, ...];
ALTER STREAM <stream> SET <項目> = <値>, ...;
CREATE QUEUE <queue> [(<列・制約・リンク>, ...) [TENANT KEY (<列>)]] [SET <項目> = <値>, ...];
ALTER QUEUE <queue> SET <項目> = <値>, ...;
CREATE CONSUMER <consumer> ON <stream> [START AT ...] [SET <項目> = <値>, ...];
ALTER CONSUMER <consumer> SET <項目> = <値>, ...;
CREATE TOKEN <トークン> SET <項目> = <値>, ...;
ALTER TOKEN <トークン> SET <項目> = <値>, ...;
CREATE TOKEN ISSUER <発行元> FOR <issuer文字列リテラル> SET <項目> = <値>, ...;
ALTER TOKEN ISSUER <発行元> SET <項目> = <値>, ...;
```

* DDL は 3 層構造に従う。(1) `(...)` 内の構造要素（列、`ADD` / `DROP` / `RENAME` / `ALTER COLUMN`、制約、リンク、索引）、(2) 閉じ括弧の後のスコープ・対象句（`ON <stream>`、`START AT ...`、`FOR '<issuer>'`、`TENANT KEY (<列>)`、`SHARED`）、(3) 括弧なしの `SET <列> = <式>, ...`（`CREATE` と `ALTER` の両方で使い、`system.*` の設定列と 1 対 1 に対応する。`WITH` は CTE の `WITH name AS (...)` 専用とする）。
* 作成する文でも変更する文でも、括弧なしの `SET <項目> = <値>, ...` を書く（空の `SET` と `SET <項目> = DEFAULT` は `SQL_SYNTAX` とする）。`WITH (...)` や括弧付きの `SET (...)` も `SQL_SYNTAX` とする。作成時に書かなかった項目は、既定値になる。項目を 1 つも書かない場合は、`SET` ごと省く（必須項目を持たないテーブル、Stream、Queue、Consumer に限る。必須項目を持つトークン、トークン発行元では `SET` を必須とする）。
* 変更する文では、Meta Shard の `ExecuteCatalogTx` で即座に完了し、`START JOB` は付けられない（`ALTER ... SET` に `START JOB` を付けた場合は `INVALID_REQUEST`）。書かなかった項目は、変わらない。引用符なしの設定名は小文字に畳み込んで照合し、二重引用符付き `"..."` は大文字・小文字を区別して照合する。
* 知らない項目、適用できない項目、または同じ項目の重複を書いた場合は、エラー（`INVALID_REQUEST`）とする。
* 整数は、`5` のように、整数のリテラルで書く。
* 文字列の配列を受け付ける項目（トークン発行元の `roles`。[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)）は、`ARRAY['app_user', 'viewer']` のように文字列リテラルだけを要素とする `ARRAY[...]` で書く（空の配列、文字列リテラル以外の要素、または `NULL` 要素を書いた場合は `INVALID_VALUE` とする）。
* 期間は、`30s` や `7d` のように、引用符なしの単位付き `INTERVAL` リテラルで書く（文字列を渡すと `TYPE_MISMATCH`、型付きリテラル `INTERVAL '...'` を渡すと `SQL_SYNTAX`）。
* 容量（`byte_size`）は、`10GiB` や `100MiB` のように、2 進容量リテラルで書く。単位は `B`、`KiB`、`MiB`、`GiB`、`TiB` のどれかで、大文字と小文字を区別する。数には小数を書ける。バイトの整数にならない場合は、エラー（`INVALID_VALUE`）とする。整数のバイト数や文字列を渡すと `TYPE_MISMATCH` とし、逆に整数の件数設定に容量リテラルを渡しても `TYPE_MISMATCH` とする。
* 時刻は、`TIMESTAMP '2026-01-15T09:00:00+09:00'` のような `TIMESTAMP` リテラル、または `'2026-01-15T09:00:00+09:00'` のような RFC 3339 文字列リテラルで書く。
* 上限を設けない場合、または省略可能な項目を未設定にする場合は、`NULL` と書く。`NULL` を書けるのは、`NULL` を許す項目だけである。

## DDL とトランザクション

即座に完了する DDL と認証・権限の文は、**Meta Shard 専用の単一 RPC `ExecuteCatalogTx`** として確定する（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)、[設計方針](api.ja.md#設計方針)）。1 回の `ExecuteCatalogTx` に複数の DDL や認証・権限の文をまとめて例外なく原子的に確定できる。既存の行を塊に分けて走査・検証・バックフィルする変更（`START JOB ALTER TABLE <テーブル> <操作>`）はトランザクションの中では行わず、ジョブ起動専用の単一 RPC `StartJob` に分離する（[登録](jobs.ja.md#登録)）。どちらもデータプレーンの `ExecuteTx` や対話型 `Transaction` には書けず、**DDL（および認証・権限の文）と、テーブル・Stream・Queue に対するデータ DML も、同じトランザクションに混ぜられない**（誤った RPC で送った場合や混ぜた場合はエラー `INVALID_REQUEST` とする）。

* **理由：** カタログは全シャード共通の Meta Shard に置き、データ行とイベントは Global Shard および各 Tenant Shard の Raft に置く。両者を 1 つのトランザクションで原子的に確定するには 2 相コミット（2PC）が必要になる。Meta Shard 専用の `ExecuteCatalogTx` をデータプレーンの `ExecuteTx` / `Transaction` およびマイグレーション適用の `ApplyMigration` から分離することで、SQL 文のパースによる暗黙の宛先推測やデータ・カタログ用 RPC への台帳フィールドの露出をなくし、`ExecuteTx` と `Transaction` が同じ `SqlStep` 表現とトランザクション意味論を共有できる。
* 同じ DDL トランザクションの中の後の文からは、前の DDL による定義の変更が見える（例：`CREATE TYPE` の直後にその名目型を使うテーブル・Stream・Queue、または `CREATE TABLE` の直後に同じ DDL トランザクション内でそのテーブルへ `LINK` を張る別オブジェクトや `ALTER` を書ける）。
* 他のトランザクションからは、コミットするまで見えない。アボートした場合は、何も残らない。
* **DDL の直後の別トランザクションでのデータ操作：** DDL トランザクションがコミットすると、サーバーは確定した `catalog_version` を応答ヘッダで返す（[gRPC サービス定義](api.ja.md#grpc-サービス定義)）。公式 SDK はこの `catalog_version` を記憶し、直後のデータトランザクションや `Query` に `min_catalog_version` として添付する。Tenant Shard は自分のローカルカタログが `min_catalog_version` 未満であれば Meta Shard から差分を取得して追いついてから実行するため、`CREATE TABLE` の完了直後の別トランザクションでの `INSERT` は確実に成功する。
* **シャード間の段階的スキーマ遷移（Schema Lease）：** 既存行・イベントや索引に影響する DDL（列の削除、テーブル・Stream・Queue の削除、索引や制約の追加）は、Meta Shard がクラスタ内で同時に使用されるカタログ版を隣接する 2 版（`v` と `v+1`）以内に制限する Schema Lease（既定 10 秒）を用いて、`ABSENT → DELETE_ONLY → WRITE_ONLY → PUBLIC`（削除はその逆）の順に安全に遷移させる。
* 権限の変更と、トークンや発行元の削除も、Meta Shard でコミットした後に各ノードの認証キャッシュへ即時伝播する（[権限の変更・失効が効くタイミング](security.ja.md#権限の変更失効が効くタイミング)）。
* DDL と認証・権限の文は、テナント ID を指定したトランザクションには書けない。定義は、どのテナントにも属さないためである。
* トランザクションの上限は、変わらない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。`DROP` で消えるデータは、書き込みの上限に数えない。
  * `DROP` がデータを消すために書く範囲の削除（[領域の回収](#領域の回収)）も、書き込みの上限に数えない。範囲の削除が WAL に書くのは、消すオブジェクトごとに決まった数の範囲の両端のキーだけで、その大きさは消すデータの量によらず小さいためである。
* 既存の行を処理する仕事は、トランザクションの中では行わない。ジョブになる（[変更できるもの](#変更できるもの)）。
* 他のトランザクションとの競合は、[競合の条件](transactions.ja.md#競合の条件)にある。
* 定義の変更を、スキーマの宣言から作って適用する方法は、[マイグレーション](migrations.ja.md)にある。すべてのマイグレーション版は Meta Shard リーダーが専用 RPC `ApplyMigration` で単方向に調整し、Meta Shard カタログ内のマイグレーション台帳（[`system.migrations`](system-views.ja.md#systemmigrations)）へ一貫して記録する（[記録](migrations.ja.md#記録)）。
* 作成する文には `IF NOT EXISTS` を、削除する文には `IF EXISTS` を書ける。オブジェクトの種類の直後に書く（`CREATE TYPE IF NOT EXISTS <型名> AS <基底型>`、`CREATE TABLE IF NOT EXISTS <テーブル>`、`CREATE QUEUE IF NOT EXISTS <queue>`、`DROP STREAM IF EXISTS <stream>`）。
* `IF NOT EXISTS` を付けた文は、同じ名前のオブジェクトがすでにあれば、何もせずに成功する。定義が同じかどうかは比べない。`IF EXISTS` を付けた文は、オブジェクトがなければ、何もせずに成功する。
  * 理由：`IF NOT EXISTS` の役目は、同じ文をもう一度実行しても失敗しないことである。定義を比べるには比べ方の規則が要り、その規則はマイグレーションの道具が持つ（[定義の比べ方](migrations.ja.md#定義の比べ方)）。比べると、同じ規則を 2 か所に持つことになる。
* `IF EXISTS` を付けた文は、オブジェクトの名前空間がない場合も、何もせずに成功する。名前空間がなければ、その中のオブジェクトもないためである。

## 変更できるもの

[`EVENT`](events.ja.md#変更削除権限観測) の即時変更（`ALTER EVENT <event> ...`：`SET` の 3 項目、および下の Stream と同じ範囲の即時オンライン変更。ただし `EVENT` と `TASK` は `LINK` も [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key) も持たず `INVALID_REQUEST` とする）と、[`TASK`](tasks.ja.md#create-task) の即時変更（`ALTER TASK <task> ...`）および既存行の走査・バックフィルを伴うバックグラウンド変更（`START JOB ALTER TASK <task> <操作>`：主キーと中間句を除く列・索引・一意制約・`CHECK` 制約の追加や型変換で、`TABLE` と同じ基準で即時かジョブかが決まる。ただし `TASK` が `ON EVENT` で写している `EVENT` の列の削除・改名・型変更は `DEPENDENTS_EXIST` で拒否する）も、以下の規則に従う。

```sql
ALTER TABLE <テーブル> <操作>;
START JOB ALTER TABLE <テーブル> <操作>;
ALTER STREAM <stream> SET <項目> = <値>, ...;
ALTER STREAM <stream> <操作>;
ALTER QUEUE <queue> SET <項目> = <値>, ...;
ALTER QUEUE <queue> <操作>;
```

| `<操作>` | 内容 |
| --- | --- |
| `ADD COLUMN <列の定義>` | 列を足す。`<列の定義>` はそれぞれの `CREATE` 文と同じ |
| `DROP COLUMN <列>` | 列を消す（テーブルでは、その列自身に設定された単一列索引も一緒に消す） |
| `RENAME TO <名前>` | テーブル、Stream、または Queue の名前を変える |
| `RENAME COLUMN <列> TO <名前>` | 列の名前を変える |
| `ALTER COLUMN <列> SET DEFAULT <式>` | 既定値を変える |
| `ALTER COLUMN <列> DROP DEFAULT` | 既定値をなくす |
| `ALTER COLUMN <列> SET DATA TYPE <型>` | 型を変える |
| `ALTER COLUMN <列> DROP EXPRESSION` | 生成列を、普通の列に変える |
| `ALTER COLUMN <列> ADD FIELD <フィールド> <型>` | `Struct` にフィールドを足す。足したフィールドは、最後のフィールドになる |
| `ALTER COLUMN <列> RENAME FIELD <フィールド> TO <名前>` | フィールドの名前を変える |
| `ALTER COLUMN <列> DROP FIELD <フィールド>` | フィールドを消す |
| `ADD INDEX (<列>)` | 単一列の索引を足す（`ALTER TABLE` のみ） |
| `DROP INDEX (<列>)` | 単一列の索引を消す（`ALTER TABLE` のみ。非主キー前方一致の [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key) または廃止前の `LINK ... ENFORCED` が必要としている列では `DEPENDENTS_EXIST`。`FOREIGN KEY` では `objectType = "CONSTRAINT"`・`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`） |
| `REBUILD INDEX (<列>)` | 単一列の索引を、最新のキーの符号化の版で作り直す（`ALTER TABLE` のみ） |
| `ADD LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)] [ENFORCED]` | リンクを足す（Milestone 58 で廃止。既定の `LINK` はテーブル・Stream・Queue 共通、`ENFORCED` は同一書き込みシャードのテーブル間のみ。[リンク](tables.ja.md#リンク)） |
| `DROP LINK <リンク名>` | リンクを消す（Milestone 58 で廃止。テーブル・Stream・Queue 共通。行の `TTL` の式がたどるリンクでは `DEPENDENTS_EXIST`） |
| `ADD [CONSTRAINT <名前>] UNIQUE (<列>, ...)` | ユニーク制約を足す（`ALTER TABLE` のみ） |
| `ADD [CONSTRAINT <名前>] CHECK (<条件>)` | `CHECK` 制約を足す |
| `ADD [CONSTRAINT <名前>] FOREIGN KEY (<列>, ...) REFERENCES <テーブル> [(<対象列>, ...)]` | 外部キー制約を足す（Milestone 57、`ALTER TABLE` のみ。既存テーブルでは `START JOB ALTER TABLE`、同じ `ExecuteCatalogTx` 内で新規作成した空テーブルでは即時。[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)） |
| `DROP CONSTRAINT <名前>` | 制約（テーブルではユニーク制約・`CHECK` 制約・Milestone 57 の `FOREIGN KEY` 制約、`EVENT`・`TASK`・Stream・Queue では `CHECK` 制約、`TASK` ではユニーク制約も）を消す（他または自テーブルの `FOREIGN KEY`・[`SET ttl`](tables.ja.md#宣言の規則) の `@<table><key>`・旧 `LINK` が指すユニーク制約では `DEPENDENTS_EXIST`。`objectType` と `objectName` は、`FOREIGN KEY` では `"CONSTRAINT"` と `<子スキーマ>.<子テーブル>.<制約名>`、`SET ttl` では `"TABLE"` と `<ttl_schema>.<ttl_table>`、旧 `LINK` では `"LINK"` と `<名前空間>.<テーブル>.<リンク名>`） |
| `REBUILD CONSTRAINT <名前>` | ユニーク制約を、最新のキーの符号化の版で作り直す（`ALTER TABLE` のみ） |
| `SET ttl = <timestamp式>` | テーブルの行の TTL を設定または変更する（`ALTER TABLE` のみ。`FOREIGN KEY` または強制リンクの参照先テーブルでは `DEPENDENTS_EXIST`。[行の TTL](tables.ja.md#行の-ttl)） |
| `SET ttl = NULL` | テーブルの行の TTL を解除して無期限にする（`ALTER TABLE` のみ） |

* 1 つの `ALTER TABLE`、`ALTER STREAM`、または `ALTER QUEUE` に書ける操作は 1 つとする（`ALTER { STREAM | QUEUE } ... SET <項目> = <値>, ...` では設定項目を複数まとめて書ける）。
* **Stream と Queue の変更（すべて物理書き換えなしの即時操作）：** Stream・Queue と DLQ のイベントは不変でありバックグラウンド書き換えジョブ（`START JOB ALTER ...`）を持たないため、`ALTER STREAM` および `ALTER QUEUE` では `.seg` や DLQ の書き換えを伴わずに即座に完了する操作だけを許可する（`START JOB` を付けた場合や対象外の操作を指定した場合は `INVALID_REQUEST`）。
  * `ALTER STREAM ... SET max_age = ..., max_bytes = ..., max_bytes_per_tenant = ..., on_full = ...` および `ALTER QUEUE ... SET ...`：それぞれの `SET` 設定項目をオンライン変更する（[Stream](streams.ja.md#create-stream)、[Queue](queues.ja.md#create-queue)）。
  * `ADD COLUMN <列の定義>`：既存の Stream・Queue には、`Nullable` の通常列（定数または `NOW()` の `DEFAULT` 付きも可）または定数もしくは `NOW()` を `DEFAULT` に持つ非 `Nullable` の通常列だけを追加できる（`uuidv7()` / `uuidv4()` を `DEFAULT` に持つ列と生成列 `AS (...) STORED` は既存の Stream・Queue には追加できない。ただし、同じ `ExecuteCatalogTx` 内で新規作成した空の Stream・Queue に限り制約なく追加できる）。追加前に `.seg`・未可視予約・DLQ にあったイベントは、読み取りと配信の双方で追加時点の既定値（なければ `NULL`、`NOW()` は DDL 実行時刻）を返す。
  * `DROP COLUMN <列>`（`TENANT KEY` の列を除く）、`RENAME TO <名前>`、`RENAME COLUMN <列> TO <名前>`、`ALTER COLUMN <列> { SET DEFAULT <式> | DROP DEFAULT }`（`TENANT KEY` の列への `SET DEFAULT` を除く）、`ALTER COLUMN <列> SET DATA TYPE <型>`（`TENANT KEY` の列を除く。`Nullable` 化、名目型と基底スカラー型の間の `NULL` 可否を変えない変更（ただし `STRING` または `Nullable(STRING)` から `STRING` 基底のテナント型またはその `Nullable` への変更は文字種制約が加わるため既存の Stream・Queue には行えず、同じ `ExecuteCatalogTx` 内で新規作成した空の Stream・Queue に限る）、`DECIMAL` の整数桁拡張）、`ALTER COLUMN <列> DROP EXPRESSION`、`ALTER COLUMN <列> { ADD FIELD <フィールド> <Nullable の型> | RENAME FIELD <フィールド> TO <名前> | DROP FIELD <フィールド> }`、`ADD LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)]`、`DROP LINK <リンク名>`、`DROP CONSTRAINT <名前>`：すぐ終わる変更として即座に適用する（Stream・Queue に `LINK ... ENFORCED` は追加できない）。
  * **購読名と `RENAME TO`：** 有効な `Consume` 購読 `(object_id, kind, <namespace>.<name>)` は、Meta のカタログ上の `<namespace>.<name>` が同じ `(kind, object_id)` を指している間だけ維持される。`ALTER QUEUE <queue> RENAME TO <new_name>` が確定してその対応が崩れると（同じ `ExecuteCatalogTx` 内の `RENAME` に続けて旧名で `CREATE QUEUE` を実行した場合を含む）、旧名を購読していた `Consume` ストリームをエラー（`OBJECT_NOT_FOUND`、`objectType` は `"QUEUE"`、`objectName` は `"<namespace>.<name>"`）で終了する（同じ `ExecuteCatalogTx` 内で `q -> q2 -> q` と元の名前に戻した場合は対応が変わらないため接続を維持する）。
  * `ADD [CONSTRAINT <名前>] CHECK (<条件>)`：次のいずれかの場合に限り即座に追加できる。(a) 同じ `ExecuteCatalogTx` 内で新規作成した空の Stream・Queue である場合、または (b) `<条件>` が**同じ `ExecuteCatalogTx` 内で `ADD COLUMN` した列だけ**を参照しており、それらの列の追加時点の既定値（`origin_default`、なければ `NULL`）に対する 1 回の評価結果が `FALSE` にならない場合（`FALSE` になる場合は `CHECK_VIOLATION`、既存の列を 1 つでも参照する場合は過去イベントの検証を伴うため `INVALID_REQUEST`）。これにより、`ADD COLUMN status STRING DEFAULT 'V1'` と `ADD CHECK (status IN ('V1', 'V2'))` を同じマイグレーションで安全に追加できる。
* `<フィールド>` は、列の型の中の `Struct` のフィールドを、`address.city` のように、`.` で区切った名前の並びで指す。`Array` の要素と `Map` の値の `Struct` は、名前を書かずに通る。たとえば、`Array(Struct(...))` の列では、要素の `Struct` のフィールドを、そのフィールドの名前で指す。
* `REBUILD INDEX (<列>)` は、その列の索引を、最新のキーの符号化の版で作り直す。作り直しの規則は、[キーの符号化の版](architecture.ja.md#キーの符号化の版)にある。
* `START JOB ALTER TABLE` は、バックグラウンドで処理する操作を既存のテーブルに対して行うときにだけ書ける。すぐ終わる操作や、`ExecuteCatalogTx` で送った場合にバックグラウンド処理を要する既存オブジェクトへの操作は、エラー（`INVALID_REQUEST`）とする。

すべての変更はオンラインで行い、書き込みを止めない。

| 分類 | 操作 | 振る舞い |
| --- | --- | --- |
| すぐ終わる | `Nullable` の列の追加、定数または `NOW()` を既定値にした列の追加 | テーブル・Stream・Queue の大きさによらず、すぐ終わる。既存の行とイベントは、足した列の値として、既定値を持つ（既定値のない `Nullable` の列では `NULL`）。`NOW()` の場合は、既存のすべての行とイベントに、DDL を実行した時刻を入れる |
| | 列の削除 | すぐに見えなくなる。行やイベントに残る値の扱いは、[領域の回収](#領域の回収)にある。参照されている列の規則は、[参照されている列](#参照されている列)にある。削除した列の ID の扱いは、[ID の規則](architecture.ja.md#id-の規則)にある |
| | 名目型と、その基底スカラー型の間の、`NULL` の可否を変えない変更（`B` ⇔ `M`、`Nullable(B)` ⇔ `Nullable(M)`。ただし `TENANT KEY` 列と、`STRING` ⇔ `STRING` 基底のテナント型のうち文字種制約が加わる向きを除く） | 行・イベントと索引を書き直さない。物理表現と順序が基底型と同一であるためである（[名目型](types.ja.md#名目型)）。`FOREIGN KEY`・`SET ttl`・`CANCEL IF ABSENT`・旧 `LINK` との型整合検査は、`ExecuteCatalogTx` の終わりで行う（[参照されている列](#参照されている列)） |
| | 既定のリンクの追加（`ENFORCED` なしの `ADD LINK`、Milestone 58 で廃止） | 既存行・イベントの検査を行わず、テーブル・Stream・Queue のすべてで即座に終わる（`START JOB` は付けられない。なお、同じ `ExecuteCatalogTx` 内で新規作成した空のテーブルへの `ADD LINK ... ENFORCED` も、必要な構成列の `INDEX (<列>)` がそろっていれば即座に終わる） |
| | 同じ `ExecuteCatalogTx` 内で新規作成した空のテーブルへの `ADD [CONSTRAINT <名前>] FOREIGN KEY ...`（Milestone 57） | 必要な構成列の `INDEX (<列>)` がそろっていれば、既存の行の検査なしで即座に終わる（`START JOB` は付けられない） |
| | リンクの削除（`DROP LINK`、Milestone 58 で廃止） | カタログからリンク定義を即座に消す（強制リンク `LINK ... ENFORCED` では参照検査も止まる。構成列の `INDEX (<列>)` は自動では消さない。[リンクと索引](tables.ja.md#リンクと索引)） |
| | テーブル・`EVENT`・`TASK`・Stream・Queue・列の名前の変更、既定値の変更、索引の削除、制約（`UNIQUE`・`CHECK`・Milestone 57 の `FOREIGN KEY`）の削除、テーブルの行の `TTL` の設定・変更・解除 | `FOREIGN KEY` の削除（`DROP CONSTRAINT`）は参照検査を即座に止め、構成列の `INDEX (<列>)` は自動では消さない。`TTL` の設定・変更は既存の行をその場で書き換えず、バックグラウンドの期限切れ処理に任せる |
| | `NULL` を許すように変える（`STRING` を `Nullable(STRING)` にする。列に使えない `Nullable(Array(T))` と `Nullable(Map(K, V))` を除く。[`NULL`](types.ja.md#null)） | |
| | `DECIMAL` の桁を広げる（`DECIMAL(12, 2)` を `DECIMAL(18, 2)` にする） | 小数点以下の桁数は変えられない。行・イベントと索引を書き直さないための符号化の規則は、[値の符号化](architecture.ja.md#値の符号化)にある |
| | 生成列を普通の列に変える | 保存済みの値は、そのまま残る。以後の書き込みでは、式を適用しない。列に、値を直接書き込めるようになる |
| | `Nullable` のフィールドの追加（列の `Struct` に使えない `Nullable(Array(T))` と `Nullable(Map(K, V))` を除く。[`NULL`](types.ja.md#null)）、フィールドの名前の変更、フィールドの削除 | 行とイベントを書き直さない。既存の値は、足したフィールドを `NULL` として読む。削除したフィールドと同じ名前のフィールドを、後で足せる。そのフィールドに、削除したフィールドの古い値が現れることはない |
| バックグラウンドで処理する | 索引の作成、ユニーク制約の追加（テーブルのみ） | 作成中も、対象への読み書きは止まらない。完了した時点で、すべての行が索引に入っている。ユニーク制約に違反する行があれば取り消して、エラー（`UNIQUE_VIOLATION`）を返す |
| | `NULL` を許さないように変える、既存列を参照する `CHECK` 制約の追加、`STRING`（または `Nullable(STRING)`）から `STRING` 基底のテナント型（またはその `Nullable`）への変更（テーブルのみ） | 先に `WRITE_ONLY` 段階で新規の違反書き込みを止めてから、その境界 `LSN` 以下の既存の論理有効行を検証する。違反があれば取り消して、エラー（`NOT_NULL_VIOLATION`、`CHECK_VIOLATION`、または `INVALID_VALUE`）を返す |
| | `uuidv7()` か `uuidv4()` を既定値にした列の追加、生成列の追加（既存のテーブルのみ） | 既存の行に値を埋める |
| | 外部キー制約の追加（`ADD [CONSTRAINT <名前>] FOREIGN KEY ...`、Milestone 57、既存のテーブルのみ）および旧強制リンクの追加（`ADD LINK ... ENFORCED`、Milestone 58 で廃止） | 構成列リスト（`TENANT KEY` を除く）が主キーの先頭と一致しない場合は必要な構成列すべての単一列 `INDEX (<列>)` がすでにあることを確かめたうえで（なければ `INVALID_REQUEST`）、既存のすべての行（全構成列が非 `NULL` の行）が参照先の行を指しているか確かめる（[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)）。ない行を指す行があれば取り消して、エラー（`REFERENCE_VIOLATION`）を返す |
| | `AUTO_INCREMENT` の列の追加（既存のテーブルのみ） | 既存の行に、主キーの順に番号を振る。`TENANT KEY` を宣言したテーブルでは、テナントごとに振る。ジョブの間に挿入した行の番号が、間に入ることがある |
| | 索引とユニーク制約の作り直し（既存のテーブルのみ） | 作り直しの間も、テーブルへの読み書きは止まらない。成功したときに、古いものと入れ替える（[キーの符号化の版](architecture.ja.md#キーの符号化の版)） |
| できない | 主キーの変更、`TENANT KEY` の変更、`SHARED` の変更、オブジェクト種別（`TABLE`・`STREAM`・`QUEUE`）の切り替え | 変える操作は、持たない（[主キーと `TENANT KEY`](#主キーと-tenant-key)、[Queue から Stream への移行](queues.ja.md#queue-から-stream-への移行)） |
| | `Nullable` でないフィールドの追加、フィールドの型の変更 | 直接には、変えられない。テーブルでは生成列を使って新しい列に変換する（[列の値を変換する](#列の値を変換する)） |
| | 上記以外の型の変更 | 直接には、変えられない。テーブルでは生成列を使って新しい列に変換する（[列の値を変換する](#列の値を変換する)） |
| | `NULL` を許さず、既定値も、生成の式も、`AUTO_INCREMENT` も持たない列の追加 | 既存のテーブル・Stream・Queue が空でも、足せない（同じ DDL トランザクション内で新規作成した空のオブジェクトを除く）。`DEFAULT` を付けて足す。既定値を残さない場合は、後で `DROP DEFAULT` を実行する |

* 列を足したときにあった行とイベントは、足したときの既定値を、その列の値として返す。カタログは、この既定値を、列の定義に持つ。`SET DEFAULT` と `DROP DEFAULT` は、既存の行とイベントの値を変えない。変わるのは、その後に挿入する行や発行するイベントの既定値だけである。
  * 理由：行やイベントが今の既定値を返すと、`DROP DEFAULT` の後、`NULL` を許さない列で、古い行やイベントが値を持たなくなる。`SET DEFAULT` の後は、古い行やイベントの値が、書き込みなしに一度に変わる。競合も起きず、前のスナップショットでの読み取りと食い違う（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。足したときの既定値を持つことは、列の追加をすぐ終わらせ、既存の値を変えない、ただ 1 つの方法である。

バックグラウンドで処理する操作は、サーバー側では常にジョブを登録して即座に `job_id` を返す（1 回の RPC を数分〜数時間ブロックし続ける同期実行は持たない）。完了まで待ちたい場合は、`osmia migrate up`、`osmia jobs wait`、または公式 SDK のジョブ待機ヘルパーで `system.jobs` を監視する（[ジョブ](jobs.ja.md)）。

| 書き方 | 送る RPC | 振る舞い |
| --- | --- | --- |
| `START JOB ALTER TABLE <テーブル> <操作>` | `StartJob`（1 文単独、`tenant` 未指定） | Meta Shard に DDL ジョブを登録し、`StartJobResponse.job_id` を即座に返す（[登録](jobs.ja.md#登録)）。変更は、ジョブが全シャードで成功したときに効く |
| 同じ `ExecuteCatalogTx` で作った空のテーブル・Stream・Queue に `ALTER ...` を書く | `ExecuteCatalogTx`（他の即時 DDL 文と一緒に書ける） | ジョブにしない。まだ行やイベントが存在しないため、その場で原子的に適用する（`START JOB` は付けられない） |

* バックグラウンドで処理する操作を既存のテーブルに対して行う場合は、`StartJob` RPC で `START JOB ALTER TABLE <テーブル> <操作>` として送ることを必須とする（`ExecuteCatalogTx` で `ALTER TABLE` として送った場合は `INVALID_REQUEST`）。
* 同時に登録できるジョブの数は、[枠](jobs.ja.md#枠)にある。

### 参照されている列

列は、主キー、`TENANT KEY`、索引、リンク（`LINK`、`ENFORCED` を含む）、[`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)、ユニーク制約、`CHECK` 制約、生成列の式、[`TASK`](tasks.ja.md#create-task) の `CANCEL IF ABSENT` と `ON TABLE ... SCHEDULE`、および行の `TTL` の式（リンクの先のテーブルの列を含む）から参照される（Stream と Queue の列は `LINK`、`CHECK` 制約、および生成列の式から参照される）。参照されている列への操作は、次のとおりとする。

| 操作 | 主キーの列、`TENANT KEY` の列 | リンク（`LINK`）、`FOREIGN KEY`、ユニーク制約、`CHECK` 制約、生成列、またはテーブルの `TTL` の式が参照する列 |
| --- | --- | --- |
| `DROP COLUMN` | できない | エラー（`DEPENDENTS_EXIST`）とする。参照しているものを、先に削除する |
| `RENAME COLUMN` | できる（下の `TTL` と `TASK` の例外を除く） | できる。参照しているものは、名前を変えた列を参照し続ける（下の `TTL` と `TASK` の例外を除く） |
| 型の変更 | `TENANT KEY` の列は変えられない。それ以外は `NULL` を許すようには変えられない | 変更の後で、索引、`FOREIGN KEY`、リンク（対象の主キー列との型の一致。名目型とその基底スカラー型の間の `NULL` 可否を変えない切替は同じ DDL トランザクションの終わりで判定する）、生成列、`CHECK` 制約、または `TTL` の式が型の規則に合わなくなる場合は、エラー（`DEPENDENTS_EXIST`）とする |

* 列を削除するときに、その列を参照しているリンク、制約、生成列、またはテーブルの `TTL` を、自動では削除しない。複数の列にまたがるリンクやユニーク制約から、その列だけを外すこともしない。ただし、削除する列自身に設定された単一列索引は、列と一緒に削除する。
* 参照しているものの削除と、列の削除は、同じトランザクションに書けば、同時に確定できる（[DDL とトランザクション](#ddl-とトランザクション)）。
* `AUTO_INCREMENT` を宣言した列も、`NULL` を許すようには変えられない。
* `DROP FIELD` と `RENAME FIELD` にも、`DROP COLUMN` と `RENAME COLUMN` の規則を適用する。フィールドを参照する `CHECK` 制約、生成列、または `TTL` の式がある場合、`DROP FIELD` はエラー（`DEPENDENTS_EXIST`）とする。`RENAME FIELD` の後も、それらは、名前を変えたフィールドを参照し続ける。ただし、`SET ttl` の [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) が読む他テーブルのフィールドの `RENAME FIELD` は、下の `TTL` の規則で拒否する。
* 他または自テーブルの [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)（および廃止前の `LINK`）が指すキー（主キーまたはユニーク制約）の列の型の変更は、エラー（`DEPENDENTS_EXIST`、`FOREIGN KEY` では `objectType = "CONSTRAINT"`・`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）とする。ただし、名目型 `M` とその基底スカラー型 `B` の間の `NULL` の可否を変えない型変更については、1 つの `ExecuteCatalogTx` の中で参照先キー列とそれを指すすべての `FOREIGN KEY`（および `LINK`）構成列を一緒に揃えられ、トランザクションが終わる時点で型が一致していなければエラー（`DEPENDENTS_EXIST`）とする。`FOREIGN KEY` はカタログ上でテーブル ID と列 ID により構造保持されるため、親子いずれのテーブル改名および参照元・参照先の列改名（`RENAME COLUMN`）もそのまま成功して新しい名前へ自動追随する。廃止前の `LINK` も、対象のテーブルと、そのキーの列の名前を変えても、そのテーブルを指し続ける。
* **`TTL` の式が参照するもの（削除・型の変更・改名の `DEPENDENTS_EXIST` 保護）：**
  * 行の `TTL`（[`SET ttl`](tables.ja.md#宣言の規則)）は、自テーブルの列・フィールド・テーブル名の改名（`RENAME COLUMN`・`RENAME FIELD`・`RENAME TO`）に追随し、改名後の名前を参照し続ける（自テーブルを指す `@<self_table><key>` による参照も同じ）。
  * [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) で参照している他テーブルの `DROP TABLE`（同じ `DROP SCHEMA ... CASCADE` で同時に削除される場合を除く）、使用中の候補キー `UNIQUE` 制約の `DROP CONSTRAINT`、参照先の列・`Struct` フィールドの `DROP COLUMN` / `DROP FIELD`（その文の時点で検査する）、型が不一致となる `ALTER COLUMN ... SET DATA TYPE`（単発 DDL はその文の時点、`ExecuteCatalogTx` はコミットの時点で検査する）、ならびに **`@<table><key>` で参照している他テーブルの改名（`RENAME TO`）および他テーブルの参照先のキー列・射影列・フィールドの `RENAME COLUMN` / `RENAME FIELD`** は、すべてエラー（`DEPENDENTS_EXIST`、`objectType = "TABLE"`、`objectName = "<ttl_schema>.<ttl_table>"`）で拒否する（先に `SET ttl = NULL` するか式を変更すれば、同じ `ExecuteCatalogTx` で削除や改名ができる。[宣言の規則](tables.ja.md#宣言の規則)）。
  * 廃止前の `LINK` をたどる `TTL` の式では、たどるリンク、リンクの先のテーブル、およびリンクの先の列の削除（`DROP LINK`、`DROP TABLE`、`DROP COLUMN`）と、式が型の規則に合わなくなる型の変更を、`DEPENDENTS_EXIST`（`objectType = "TABLE"`、`objectName` は `TTL` を持つテーブル）で拒否する（Milestone 58 で廃止）。
* **`TASK` が参照するもの：** [`TASK`](tasks.ja.md#create-task) が参照する親テーブルと列は、削除、改名、型の変更を拒否する。型の変更は、`ON TABLE ... SCHEDULE` の `SCHEDULE` 列と写している列ではどの型への変更も拒否し、`CANCEL IF ABSENT` の親 `PRIMARY KEY` 列と引数にした `TASK` 自身の列では基底型が一致しなくなる変更を拒否する。引数にした `TASK` 自身の列は、`DROP COLUMN` も拒否する（いずれも `DEPENDENTS_EXIST`、`objectType = "TASK"`、`objectName = "<task_schema>.<task>"`）。`CANCEL IF ABSENT` の型の一致は、単発 DDL ではその文の時点、`ExecuteCatalogTx` ではコミットの時点で検査するので、引数の列を写していない `TASK` では、名目型とその基底スカラー型の間の切り替えを、両方の列を 1 つの `ExecuteCatalogTx` で揃えれば、`TASK` を削除せずに行える。
* **行の `TTL` と外部キー制約（および強制リンク）：** `FOREIGN KEY`（または廃止前の `LINK ... ENFORCED`）の対象のテーブルへの `SET ttl = <timestamp式>` はエラー（`DEPENDENTS_EXIST`、`FOREIGN KEY` では `objectType = "CONSTRAINT"`・`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）とし、行の `TTL` を持つテーブルを対象とする `ADD FOREIGN KEY`（または `ADD LINK ... ENFORCED`）はエラー（`INVALID_REQUEST`）とする。理由は[宣言の規則](tables.ja.md#宣言の規則)にある。

### 列の値を変換する

同じ行の他の列から決まる値は、テーブルでは生成列のジョブで作る。ジョブは、テーブルの大きさによらず、「全部か、なし」で終わる。ジョブの間の書き込みにも、式が当たる。

```sql
-- 1. 新しい列を、生成列として足す（StartJob RPC）
START JOB ALTER TABLE accounts ADD COLUMN balance_sen INT64 AS (balance * 100) STORED;

-- 2. ジョブが成功した後で、1 つのトランザクションで入れ替える
ALTER TABLE accounts ALTER COLUMN balance_sen DROP EXPRESSION;
ALTER TABLE accounts DROP COLUMN balance;
ALTER TABLE accounts RENAME COLUMN balance_sen TO balance;
```

* 新しい列を埋めるだけの場合は、1 と `DROP EXPRESSION` だけでよい。
* 型を変える場合は、式に `CAST` を書く。
* 古い列に索引や制約がある場合は、入れ替えの前に、新しい列に同じものを作る。入れ替えのトランザクションで、古いものを消す（[参照されている列](#参照されている列)）。
* `DROP EXPRESSION` の後、列は既定値を持たない。必要なら、同じトランザクションで `SET DEFAULT` を書く。
* 普通の列を、生成列に変える操作は、持たない。
* 入れ替えの前後で、アプリがどちらの意味で読み書きするかは、アプリが決める。
* 他のテーブルの値を使う変換と、大量の削除は、[バックグラウンドの `UPDATE` と `DELETE`](jobs.ja.md#バックグラウンドの-update-と-delete)で行う。

### 主キーと `TENANT KEY`

主キー、`TENANT KEY`（テーブル・Stream・Queue）、および `SHARED` は、オブジェクトを作った後には変えられない。変える操作は、持たない。

* 主キーは行を識別し、`TENANT KEY` と `SHARED` は行・イベントが属するシャードとテナント指定リクエストからの可視性を決める。どれも、オブジェクトを設計するときに決める。
* 変える操作を持たないのは、仕組みの複雑さに見合わないためである。変えるには、処理の間の書き込みを含めて、すべての行を作り直す必要がある。
* 変える必要が出た場合は、新しいテーブルを作り直して行を移す。方法は、変更前後でパーティション（`TENANT KEY` の有無と型）が同じかどうかで分かれる。

#### 同じパーティション内で主キーを変える場合

次の 3 手順は、`notes` と `notes_new` が**同じパーティション**に属する場合（どちらも同じ `TENANT KEY` を持つ場合、またはどちらも `TENANT KEY` を持たない場合）の手順である。1 つのトランザクションや `INSERT ... SELECT` ジョブはパーティションをまたげないため、新しい `TENANT KEY` へ移る場合や別の `TENANT KEY` へ変える場合は、次の「[`TENANT KEY` を変える場合](#tenant-key-を変える場合)」を使う。

たとえば、すでに `TENANT KEY (workspace_id)`、`PRIMARY KEY (id)`、列 `(id, workspace_id, created_at, body)` を持つ `notes` の主キーだけを `(created_at, id)` に変える場合は、次のようにする。

```sql
-- 1. DDL トランザクションで新しいテーブルを作る（既存の notes と同じ TENANT KEY にする）
CREATE TABLE notes_new (
  id           UUID DEFAULT uuidv7(),
  workspace_id workspace_id,
  created_at   TIMESTAMP DEFAULT NOW(),
  body         STRING,
  PRIMARY KEY (created_at, id)
) TENANT KEY (workspace_id);

-- 2. 別のデータトランザクションで行を移す（TENANT KEY がある場合はテナントごとに tenant を指定して実行する）
INSERT INTO notes_new (id, workspace_id, created_at, body)
SELECT id, workspace_id, created_at, body FROM notes;

-- 3. 別の DDL トランザクションで古いテーブルを消し、名前を入れ替える
DROP TABLE notes;
ALTER TABLE notes_new RENAME TO notes;
```

* `TENANT KEY` を持たないテーブルどうしでは、手順 2 を `tenant` を指定せずに実行する。
* 入れ替えをまたいで実行していたトランザクションは、エラーになる（[実行中のトランザクションへの影響](#実行中のトランザクションへの影響)）。
* トランザクションの上限を超えるテーブルの行は、ジョブで写す（[バックグラウンドの `INSERT ... SELECT`](jobs.ja.md#バックグラウンドの-insert--select)。`TENANT KEY` を持つテーブルでは `START JOB CROSS TENANT`、持たないテーブルでは `START JOB`）。ジョブの間、アプリは、新旧の両方に書く。入れ替えは、ジョブが成功した後で、別の DDL トランザクションで行う。

#### `TENANT KEY` を変える場合

`TENANT KEY` を持たないテーブルに `TENANT KEY` を足す場合や、別の `TENANT KEY` へ変える場合は、送信元シャードに置いた `QUEUE`（`notes_sync`）、行ごとの単調増加する版番号（`sync_version`）、移行中だけ使う論理削除列（`deleted`）、および読み取り・書き込み・`ACK` 間で受け渡す [`stamp` / `after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) を使って移す。2 相コミットやシャードを跨ぐ非同期発行は使わず、送信元シャード上の通常の `QUEUE` と、相手シャードへ書きに行って戻るワーカーだけで整合を保つ。

次の例では、`TENANT KEY` を持たない `notes`（列は `id UUID`、`workspace_id STRING`、`body STRING`、主キーは `(id)`）を、`TENANT KEY (workspace_id)` を持つ `notes_new` へ移す。

1. DDL トランザクション（`ExecuteCatalogTx`）で、元の `notes` への `sync_version` 列の追加、新しいテーブル `notes_new`、送信元シャードの `QUEUE`（`notes_sync`）、切り替え状態テーブル `notes_move_state`、および移行ワーカー専用のロールとトークンを作る。続いて別のデータトランザクションで `notes_move_state` に初期行 `(1, FALSE)` を入れる。

```sql
-- DDL トランザクション（ExecuteCatalogTx）
ALTER TABLE notes ADD COLUMN sync_version INT64 DEFAULT 1;
CREATE TENANT TYPE IF NOT EXISTS workspace_id AS STRING;

CREATE TABLE notes_new (
  id           UUID DEFAULT uuidv7(),
  workspace_id workspace_id,
  body         STRING,
  sync_version INT64 DEFAULT 0,
  deleted      BOOL DEFAULT FALSE,
  PRIMARY KEY (id)
) TENANT KEY (workspace_id);

CREATE QUEUE notes_sync (
  workspace_id workspace_id,
  id           UUID,
  sync_version INT64
) SET
  max_delivering = 1000,
  max_defer      = 1000;

CREATE TABLE notes_move_state (
  id    INT64,
  moved BOOL,
  PRIMARY KEY (id)
);

CREATE ROLE notes_migrator;
GRANT SELECT ON TABLE notes TO notes_migrator;
GRANT CONSUME ON QUEUE notes_sync TO notes_migrator;
GRANT ANY TENANT ON TENANT TYPE workspace_id TO notes_migrator;
GRANT SELECT, INSERT, UPDATE ON TABLE notes_new TO notes_migrator;
CREATE TOKEN notes_migrator_token SET
  role   = 'notes_migrator',
  sha256 = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';
```

```sql
-- 別のデータトランザクション（ExecuteTx、tenant 未指定）で切り替え前の状態行を作る
INSERT INTO notes_move_state (id, moved) VALUES (1, FALSE);
```

* **`max_delivering = 1000, max_defer = 1000` の理由：** 既定値（`max_delivering = 16`、`max_defer = 100`）のままでは、宛先テナントが 1 つ `FENCE TENANT` されているだけで `DEFER` 中の項目が処理中枠 `16` を埋め尽くして移行全体の配信が止まり、さらに `DEFER ... DELAY 30s` を `100` 回繰り返すと約 50 分で DLQ に落ちる（[配信と順序](consumers.ja.md#配信と順序)）。
* **権限（`GRANT` / `REVOKE` の `TO` / `FROM` の後には `ROLE` を書かない）：**
  * 移行ワーカー（`notes_migrator`）には上の 4 つの `GRANT` がすべて必須である。任意の宛先テナントを指定して書き込むには `ANY TENANT ON TENANT TYPE workspace_id` が要り、`ON CONFLICT (id) DO UPDATE ... WHERE notes_new.sync_version < excluded.sync_version` が既存の `notes_new.sync_version` を読むため、`notes_new` には `INSERT, UPDATE` だけでなく `SELECT` も要る。
  * アプリケーションのロールにも、手順 2 を始める前に `SELECT ON TABLE notes_move_state` と `EMIT ON QUEUE notes_sync` を付与する。手順 5 で切り替える前に、`notes` と同じ権限を `notes_new` に付与し、1 つのテナントに縛られない認証情報であれば `ANY TENANT ON TENANT TYPE workspace_id` も付与する（旧 `notes` に対する権限は `DROP TABLE notes` で終わる）。
* **`notes_new` の `UNIQUE` 制約：** 論理削除行（`deleted = TRUE`）が残る間、`UNIQUE` 制約を持つ列の値が生きている別行と衝突しうる。移行中は `deleted = TRUE` を書くときに `UNIQUE` 制約の対象列を `NULL` にするか、手順 5(b) で `deleted = TRUE` の行を物理削除してから `START JOB ALTER TABLE notes_new ADD UNIQUE (...)` で制約を足す。
* **次の手順へ進む条件：** この時点ではバックフィルも `notes_sync` ワーカーも起動しない。

2. 古いテーブル `notes` へのすべての書き込み（挿入・更新・削除）を、同じ送信元シャードのトランザクション内で `notes_move_state` の検査（[`assert`](sql.ja.md#assert) で `matched_count = 1`）、`sync_version` の更新、および `EMIT INTO notes_sync` を同時に行う二重記録に切り替える。

```sql
-- 挿入（ExecuteTx、tenant 未指定。1 文目に assert matched_count = 1）
SELECT id FROM notes_move_state WHERE id = 1 AND moved = FALSE;
INSERT INTO notes (id, workspace_id, body, sync_version)
  VALUES ($id, $workspace_id, $body, 1);
EMIT INTO notes_sync (workspace_id, id, sync_version)
  VALUES (CAST($workspace_id AS workspace_id), $id, 1);
```

```sql
-- 更新（ExecuteTx、tenant 未指定。1 文目に assert matched_count = 1）
-- workspace_id が変わるときは、UPDATE の前に旧 workspace_id 宛てに n.sync_version + 1 を出す
SELECT id FROM notes_move_state WHERE id = 1 AND moved = FALSE;
EMIT INTO notes_sync (workspace_id, id, sync_version)
  VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version + 1)
  FROM notes AS n
  WHERE n.id = $id AND n.workspace_id <> $workspace_id;
UPDATE notes
  SET workspace_id = $workspace_id, body = $body, sync_version = sync_version + 1
  WHERE id = $id;
EMIT INTO notes_sync (workspace_id, id, sync_version)
  VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version)
  FROM notes AS n
  WHERE n.id = $id;
```

```sql
-- 削除（ExecuteTx、tenant 未指定。1 文目に assert matched_count = 1）
-- DELETE の前に旧行の workspace_id 宛てに n.sync_version + 1 を出す
SELECT id FROM notes_move_state WHERE id = 1 AND moved = FALSE;
EMIT INTO notes_sync (workspace_id, id, sync_version)
  VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version + 1)
  FROM notes AS n
  WHERE n.id = $id;
DELETE FROM notes WHERE id = $id;
```

* **次の手順へ進む条件：** `sync_version` を更新せず `notes_sync` に発行しない古い書き込み側が 0 になってから、手順 3 を始める。

3. 既存の行を主キーの範囲 `[from_id, to_id)` で区切ったトランザクションごとに `notes_sync` へ流し込み（最後の塊では `AND n.id < $to_id` を外す）、`notes_migrator` トークンを使う移行ワーカーを起動する。

```sql
-- バックフィルの塊ごとのデータトランザクション（ExecuteTx、tenant 未指定）
EMIT INTO notes_sync (workspace_id, id, sync_version)
  VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version)
  FROM notes AS n
  WHERE n.id >= $from_id AND n.id < $to_id
  ORDER BY n.id;
```

`notes_sync` の配信には `stamp` が付かない。ワーカーはすべての配信で次の 3 段階を実行する。

1. 送信元シャードへ `Query` RPC を送って現在行を読み、その応答の `stamp` を控える。
2. 行が存在し、その `workspace_id` が配信の `workspace_id` と一致すれば `(body, current_sync_version, deleted = FALSE)` を、行がないか別の `workspace_id` へ移っていれば `('', delivery.sync_version, deleted = TRUE)` を、配信の `workspace_id` テナントへ `after_stamp`（ワーカー手順 1 の `stamp`）付きで書き、応答の `stamp` を控える。
3. 書き込みが確定したら、ワーカー手順 2 の `stamp` を `after_stamp` に付けて送信元シャードで `ACK ON notes_sync $receipt;` を確定する（宛先テナントが `TENANT_FENCED` であれば `DEFER ON notes_sync $receipt DELAY 30s;` を確定する）。

```sql
-- ワーカー手順 1：送信元シャードで現在行を読む（Query RPC、tenant 未指定。応答の stamp を控える）
SELECT workspace_id, body, sync_version FROM notes WHERE id = $id;
```

```sql
-- ワーカー手順 2：宛先テナントシャードへ条件付き upsert（ExecuteTx、tenant = ('workspace_id', $workspace_id)、after_stamp = ワーカー手順 1 の stamp）
INSERT INTO notes_new (workspace_id, id, body, sync_version, deleted)
  VALUES ($workspace_id, $id, $body, $sync_version, $deleted)
  ON CONFLICT (id) DO UPDATE
  SET body         = excluded.body,
      sync_version = excluded.sync_version,
      deleted      = excluded.deleted
  WHERE notes_new.sync_version < excluded.sync_version;
```

```sql
-- ワーカー手順 3：送信元シャードで決着する（ExecuteTx、tenant 未指定、after_stamp = ワーカー手順 2 の stamp）
ACK ON notes_sync $receipt;
```

```sql
-- 宛先テナントが TENANT_FENCED だった場合の先送り（ExecuteTx、tenant 未指定）
DEFER ON notes_sync $receipt DELAY 30s;
```

* **次の手順へ進む条件：** バックフィルが `notes` の主キーの全範囲を走査し終えていること。

4. `system.tenant_fences` で遮断中の宛先テナントがないことを確かめてから、送信元への書き込みを止め、`notes_sync` を決められた順序で出し切り、ワーカーを止めて `notes_migrator` の書き込み権限を取り消す。

```sql
-- (a) 遮断中の宛先テナントがないことを確かめる（Query RPC、tenant 未指定、monitor または admin ロール）
CROSS TENANT SELECT tenant
  FROM system.tenant_fences
  WHERE tenant_type = 'public.workspace_id'
  LIMIT 1;
```

* 上の `system.tenant_fences` の問い合わせは、(1) `tenant` を省いた `Query` RPC、(2) 先頭の `CROSS TENANT`（通常の `SELECT` は `INVALID_REQUEST`）、(3) `monitor` または `admin` ロール、(4) スキーマ名付きの `'public.workspace_id'`（`'workspace_id'` だけでは遮断中のテナントがあっても 0 行になる）の 4 つがすべて必要である。1 行でも返る間は `moved = TRUE` にしない。

```sql
-- (b) 送信元への書き込みを止める（ExecuteTx、tenant 未指定。1 文目に assert matched_count = 1）
UPDATE notes_move_state SET moved = TRUE WHERE id = 1 AND moved = FALSE;
```

```sql
-- (c) 未決着イベントを先に、DLQ を後に読む（どちらも Query RPC、tenant 未指定）
-- 1 回目：unsettled_events を先に確かめる
SELECT _event_id FROM unsettled_events(notes_sync) LIMIT 1;

-- 2 回目：dead_letters を後に確かめる
SELECT _event_id FROM dead_letters(notes_sync) LIMIT 1;
```

```sql
-- DLQ に項目が残っていた場合だけ再投入する（ExecuteTx、tenant 未指定）
REDRIVE FROM dead_letters(notes_sync);
```

* **(c) の権限と読み取り順序：** (c) は `admin`、または `SELECT, REDRIVE ON QUEUE notes_sync` を持つロールで実行する（`monitor` と `notes_migrator` は `PERMISSION_DENIED` になる）。必ず **`unsettled_events(notes_sync)` を先**に、**`dead_letters(notes_sync)` を後**に読む。逆順にすると、1 回目の読み取りと 2 回目の読み取りの間にイベントが DLQ へ移ったときに両方とも 0 行に見えて取りこぼす。どちらも 0 行になるまで再確認（DLQ があれば `REDRIVE` して再確認）を繰り返す。

```sql
-- (d) すべての notes_sync ワーカーを止めてから、書き込み権限を取り消す（ExecuteCatalogTx）
REVOKE INSERT, UPDATE ON TABLE notes_new FROM notes_migrator;
```

```sql
-- (e) 実行中の移行ワーカーのトランザクションが 0 件であることを確かめる（Query RPC、tenant 未指定、monitor または admin ロール）
SELECT id FROM system.queries WHERE has(role_names, 'notes_migrator');
```

5. アプリケーションを `notes_new` へ切り替え、論理削除の墓標行（`deleted = TRUE`）を物理削除し、補助列・補助テーブル・移行用トークンとロールを片付けてから名前を入れ替える。

* **(a) 切り替え：** アプリケーションの読み書きを `notes_new` へ切り替える。手順 5(b) の物理削除が終わるまでの間は、`SELECT` だけでなく `UPDATE` と `DELETE` にも `WHERE deleted = FALSE` を必ず付ける。また、切り替え前に離脱したテナントへ同じ行を戻す操作は、手順 5(b) の物理削除が終わるまで待つ。

```sql
-- (b) 墓標行を全テナント横断のジョブで物理削除する（StartJob RPC、tenant 未指定）
START JOB CROSS TENANT DELETE FROM notes_new WHERE deleted = TRUE;
```

* ジョブが完了し、`deleted = TRUE` の行が 0 件になったことを確かめる。アプリケーションから `deleted` と `sync_version` の参照を外した後、次の DDL を `ExecuteCatalogTx` で確定する（`DROP ROLE` は参照しているトークンが残っていると失敗するため、必ず `DROP TOKEN` を先に書く）。

```sql
-- (c) 補助列・旧オブジェクト・移行用トークンとロールを消し、名前を入れ替える（ExecuteCatalogTx）
ALTER TABLE notes_new DROP COLUMN deleted;
ALTER TABLE notes_new DROP COLUMN sync_version;
DROP TABLE notes;
DROP QUEUE notes_sync;
DROP TABLE notes_move_state;
DROP TOKEN notes_migrator_token;
DROP ROLE notes_migrator;
ALTER TABLE notes_new RENAME TO notes;
```

この手順が正しい結果を保つための前提は次の 4 つである。

1. 手順 3 を始める前に、すべての書き込み側が手順 2 の二重記録へ移行し終えていること。
2. 削除した主キーの値を再利用しないこと。
3. 手順 5 の切り替え前に、すべてのワーカーを止め、`REVOKE INSERT, UPDATE ON TABLE notes_new FROM notes_migrator;` を確定し、`system.queries` で実行中の移行トランザクションが 0 件であることを確かめたこと。
4. 手順 4 が終わるまで論理削除の墓標行（`deleted = TRUE`）を残すこと。

* **更新→削除（およびテナント移動）：** 削除では `DELETE` の前に `n.sync_version + 1` を出し、他テナントへの移動では `UPDATE` の前に旧 `workspace_id` 宛てに `n.sync_version + 1` を出す。ワーカーがそれを処理するときには元の行が消えているか別テナントへ移っているため、旧テナントに `sync_version + 1` の墓標行（`deleted = TRUE`）が書かれ、遅れて届いた古い `sync_version` の配信は `notes_new.sync_version < excluded.sync_version` を満たさず 0 件更新となる。
* **バックフィルとリアルタイム同期の追い越し：** バックフィルと手順 2 の配信のどちらが先に処理されても、ワーカーは常に送信元の現在行を読んで書き、`notes_new.sync_version < excluded.sync_version` を満たすときだけ上書きする。そのため、古い配信や重複配信が新しい値や墓標行を巻き戻すことはない。
* **[`TASK`](tasks.ja.md#シャードを跨ぐ仕事) を使う構成：** 同じ手順は、Queue の代わりに `CREATE TASK notes_sync`（権限は `GRANT CONSUME ON TASK notes_sync TO notes_migrator`）でも組める。`(workspace_id, id)` を主キーにすると同じ行への重複した更新が 1 行に合流し、出し切りは `_settled_at IS NULL` で確かめられる（[シャードを跨ぐ仕事](tasks.ja.md#シャードを跨ぐ仕事)）。

この手順では `notes_sync` に `(workspace_id, id, sync_version)` だけを入れるため、行本体がイベントの大きさの上限を超えて移せなくなる制約はない。ただし、次の 3 点はアプリが扱う。

* **古いテーブルがすでに別の `TENANT KEY` を持つ場合（複数の送信元パーティション）：** `notes_move_state`（各旧テナントに `(1, FALSE)` の行を入れる）と `notes_sync` をどちらも古い `TENANT KEY` で作り、`notes_sync` には `max_delivering = 1000` ではなく `max_delivering_per_tenant = 1000` を指定する（`TENANT KEY` 付きの Queue に `max_delivering` を指定すると `INVALID_REQUEST` になる）。`notes_migrator` には古いテナント型と新しいテナント型の両方で `ANY TENANT` を付与し、ワーカーは配信の旧テナント区画から現在行を読む。同じ主キーが旧テナント間を移動しうる場合は `sync_version` を全旧テナントをまたいで狭義単調増加させ、手順 4 の凍結（`moved = TRUE`）と出し切りをすべての旧テナントで終えてから `REVOKE` と手順 5 の切り替えを行う。
* **`AUTO_INCREMENT`（[自動採番](tables.ja.md#自動採番)）：** 番号を明示して挿入すれば各宛先テナントのカウンタはその値以上に進む。削除された末尾の番号を再利用しない場合は、切り替え前に `SET AUTO_INCREMENT` で進める。
* **[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)および強制リンク（`LINK ... ENFORCED`）の順序（[リンクの検査](tables.ja.md#リンクの検査)）：** 親のテーブルから子のテーブルの順に移す（または移行の間だけ外部キー制約／強制リンクを外し、後で付け直す）。

## 実行中のトランザクションへの影響

DDL は Meta Shard の Schema Lease により、クラスタ内で同時に使われるカタログ版を隣接する 2 版（`v` と `v+1`）以内に保ちながら段階的に遷移する（[DDL とトランザクション](#ddl-とトランザクション)）。古いカタログ版 `v` で開始したデータトランザクションは、原則としてそのスナップショットの版 `v` で完了でき、スキーマ変更を理由に競合アボートしない。例外は、下の表の行が「競合とする」と定める場合である。遷移段階ごとの振る舞いは次のとおりである。

| 実行中に起きた変更 | 古いカタログ版 `v` で実行していたトランザクション |
| --- | --- |
| 列の追加 | 成功する。追加された列には既定値が入る |
| テーブル・Stream・Queue・列の名前の変更 | 成功する（行・イベントとキーはオブジェクト ID を持つため影響しない） |
| 索引・制約（`UNIQUE`・`CHECK`・Milestone 57 の `FOREIGN KEY`）の追加、非 `Nullable` 化・`STRING` 基底テナント型への型変更検査 | `WRITE_ONLY` 段階を経由してから `PUBLIC` になるため、新旧どちらの版でも整合が保たれる。制約・型違反があれば `UNIQUE_VIOLATION`、`CHECK_VIOLATION`、`REFERENCE_VIOLATION`、`NOT_NULL_VIOLATION`、または `INVALID_VALUE` で失敗する |
| 索引・ユニーク制約の作り直し（`REBUILD`） | 作り直した古い索引や古いユニーク制約を読まなかったトランザクションは、成功する。切り替えをまたいで古い索引や古いユニーク制約を[読み](transactions.ja.md#競合の条件)、書き込んだトランザクションは、競合とする（対話型トランザクションは `TX_CONFLICT` を返す。一括の `ExecuteTx` は、[サーバーがやり直す](transactions.ja.md#一括トランザクションのやり直し)）。読み取りだけのトランザクションは自分のスナップショットの版で成功する |
| 列・テーブル・Stream・Queue の削除 | 列・オブジェクトの削除は `WRITE_ONLY` → `DELETE_ONLY` 段階を経て `ABSENT` になる。削除済みの列・テーブル・Stream・Queue へ書き込むトランザクションは `OBJECT_NOT_FOUND` で失敗し、やり直さない。削除された列・テーブル・Stream・Queue を読み（[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) による参照を含む）、他に書き込んだトランザクションは、競合とする。読み取りだけのトランザクションは自分のスナップショットの版で成功する。削除された列・テーブル・Stream・Queue を読みも書きもしなかったトランザクションは、成功する |
| リンクの追加（Milestone 58 で廃止） | `WRITE_ONLY` 段階を経由して参照検査を有効化してから `PUBLIC` になる。存在しない行を指す書き込みは `REFERENCE_VIOLATION` で失敗する |
| リンクの削除（`DROP LINK`、Milestone 58 で廃止） | `WRITE_ONLY` → `DELETE_ONLY` 段階を経て `ABSENT` になる。削除されたリンクをパスでたどるか削除されたリンクの検査を行い、他に書き込んだトランザクションは、競合とする。読み取りだけのトランザクションは自分のスナップショットの版で成功する |
| `FOREIGN KEY` 制約の削除（`DROP CONSTRAINT`） | 削除された `FOREIGN KEY` の検査を行い、他に書き込んだトランザクションは、競合とする。読み取りだけのトランザクションは自分のスナップショットの版で成功する |
| ユニーク制約の削除（`DROP CONSTRAINT`） | `@<table><unique>(...)` でそのユニーク制約の行を参照し（参照した行が 0 件の場合や引数が `NULL` の場合を含む）、他に書き込んだトランザクションは、競合とする。読み取りだけのトランザクションは自分のスナップショットの版で成功する |
| 名目型の削除（`DROP TYPE`） | 削除された名目型を `CAST` や `unnest` の列型指定で使い、書き込んだトランザクションは、競合とする（`metadata` は `objectType` を `"TYPE"`、`objectName` を `<名前空間>.<型名>` とする）。読み取りだけのトランザクションは自分のスナップショットの版で成功する |
| 既定値の変更と削除、型の変更、フィールドの追加・名前の変更・削除、生成列を普通の列に変える | 変更された部分を使い、書き込んだトランザクションは、競合とする。使う部分は、下記のとおりである。読み取りだけのトランザクションは自分のスナップショットの版で成功する。変更された部分を使わなかったトランザクションは、成功する |

* Meta Shard の DDL コミットと各 Tenant Shard のデータコミットは独立した Raft グループであり、単一のグローバルなコミット順を共有しない。ただし Schema Lease（SH-3）により、どの時点でも隣接する 2 版の定義が互いに矛盾しない遷移段階だけが同時に有効になる。
* 削除された列・テーブル・Stream・Queue・Consumer を読み、他に書き込んだトランザクションを競合とするのは、コミット順に 1 つずつ実行した場合と結果を一致させるためである（[不変条件](architecture.ja.md#不変条件)の TX-3）。そのトランザクションは、削除の後にコミットする。その順で実行すると、その列・テーブル・Stream・Queue・Consumer を読むか書く文（`FROM <stream>`、`scheduled_events()`、`dead_letters()`、`INSERT INTO dead_letters()`、`REDRIVE`、`DELETE FROM dead_letters()` を含む）は、`OBJECT_NOT_FOUND` のエラーになるか、その列のない結果を返す。やり直しは、削除の後のスナップショットから読むので、その順で実行した場合と同じ結果になる。
* 列を読んだ文には、列の名前を書かずに、その列を読んだ文も含める。`SELECT *` と `RETURNING *` の文である。これらの文は、コミット順に実行すると、その列のない結果を返すためである。
* 列を読んだ文には、リンクをたどって、その列を読んだ文も含める。その文は、列の名前を書いている。コミット順に実行すると、列の名前を書いた他の文と同じく、`OBJECT_NOT_FOUND` のエラーになるためである。
* テーブル・Stream・Queue を読んだ文には、読むキーやイベントがなかった文も含める。例は、`WHERE` の条件から、読む範囲が空になる文である。その文も、コミット順に実行すると、`OBJECT_NOT_FOUND` のエラーになるためである。
* 書き込んだトランザクションは、文が使った列の定義の部分を、スナップショットの後のコミットが変えた場合も、競合とする。文が使う部分は、次のとおりである。
  * `INSERT`（`INSERT ... ON CONFLICT` および `INSERT INTO dead_letters()` を含む）と `EMIT` が省いた列の既定値。生成列は除く。
  * 行またはイベントを書く文（`INSERT`、`UPDATE`、`EMIT`）が計算する、生成列の式。
  * 文が読んだ列と書いた列の型。既定値を持つ省いた列と、生成列の型も含める。型には、`Struct` のフィールドを含める。既定値を持たない省いた列の型は、使わない。その列には、どの型でも `NULL` を入れるためである。
* これも、コミット順に 1 つずつ実行した場合と結果を一致させるためである（[不変条件](architecture.ja.md#不変条件)の TX-3）。そのトランザクションは、変更の後にコミットする。その順で実行すると、文は変更の後の定義を使う。`INSERT` や `EMIT` は新しい既定値を入れる。式をなくした列には、値を計算しない。名前を変えたフィールドや削除したフィールドを書く文は、エラーになる。やり直しは、変更の後のスナップショットから読むので、その順で実行した場合と同じ結果になる。
* 文が読んだ列には、文が計算する生成列の式が読む列も含める。その列の型が変わると、式が計算する値も変わるためである。
* 既定値か式だけを使った列が削除された場合は、競合としない。その順で実行すると、文はその列に値を書かず、結果が同じになるためである。
* 競合の `metadata` は、削除された名目型、削除された列・リンク・制約・テーブル・Stream・Queue、または変更された列の、オブジェクトを示す（[エラー](api.ja.md#エラー)）。

## 削除

```sql
DROP { SCHEMA | TYPE | TABLE | STREAM | QUEUE | CONSUMER } [IF EXISTS] <名前> [CASCADE];
```

依存するオブジェクトや、中のオブジェクトが残っている場合の `DROP` は、既定でエラー（`DEPENDENTS_EXIST`）とする。まとめて削除したい場合は `CASCADE` を明示する（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)、[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。行やイベントのようなデータは、残っていてもオブジェクトと一緒に削除する。

| 文 | 既定の振る舞い | `CASCADE` を付けたとき |
| --- | --- | --- |
| `DROP TYPE` | いずれかのテーブル・Stream・Queue の列（`Nullable`・`Array`・`Struct`・`Map` の内側を含む）、トークン発行元（`tenant_type`）、またはテナントのピン留め（`PIN TENANT`）がその型を使っていればエラーとする。使われていなければ削除し、そのテナント型に付与されていた `GRANT ... ON TENANT TYPE` も自動で削除する | 既定と同じ（他のオブジェクトの列を削除しない） |
| `DROP TABLE` | テーブルと、そのテーブルのリンク、索引、および `TTL` を削除する | 既定と同じ。未完了のジョブがある場合だけ異なる（下記） |
| `DROP STREAM` | その Stream に Consumer が残っていればエラーとする。なければ削除し、まだ見えていないイベントの `receipt` は無効になる（送信元シャードの Outbox に残っていたその Stream 宛ての未配送 `EMIT ASYNC INTO` イベントは配送試行時に破棄される） | その Stream の Consumer（その DLQ を含む）も削除する（別の名前空間にあっても削除する） |
| `DROP QUEUE` | Queue とその未決着イベント・未可視イベント・DLQ を削除し、有効だった `receipt` はすべて無効になる（送信元シャードの Outbox に残っていたその Queue 宛ての未配送 `EMIT ASYNC INTO` イベントは配送試行時に破棄される） | 既定と同じ |
| `DROP CONSUMER` | Consumer と、その消費状態・DLQ を削除する。処理中のイベントの `receipt` は無効になる（購読先 Stream のイベント自体は変わらない） | 既定と同じ |
| `DROP SCHEMA` | 中に名目型、テーブル、Stream、Queue、Consumer が残っていればエラーとする。空であれば削除する | 中の名目型、テーブル、Stream、Queue、Consumer のすべてを削除する |

* Consumer または Queue を削除すると（`DROP STREAM ... CASCADE` や `DROP SCHEMA ... CASCADE` で一緒に削除された場合も含む）、その対象を購読している `Consume` ストリームをエラー（`OBJECT_NOT_FOUND`、`objectType` はそれぞれ `"CONSUMER"`・`"QUEUE"`、`objectName` は `"<namespace>.<name>"`）で終了する。
* 既定の名前空間 `public` と予約名前空間 `system` は削除できない。
* 他のテーブルの [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)（`metadata` は `objectType = "CONSTRAINT"`・`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）、他テーブルの [`SET ttl`](tables.ja.md#宣言の規則) 内の [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（`objectType = "TABLE"`・`objectName = "<ttl_schema>.<ttl_table>"`）、または廃止前のリンク（`objectType = "LINK"`・`objectName = "<名前空間>.<オブジェクト>.<リンク名>"`）が指すテーブルの `DROP TABLE` と `DROP SCHEMA` は、カタログ内に存在しない対象テーブルを指す壊れた定義を残さないため、エラー（`DEPENDENTS_EXIST`）とする。その制約・`SET ttl`・リンクを持つオブジェクトを同じ文（`DROP SCHEMA ... CASCADE`）が一緒に削除する場合は、成功する。それ以外では `CASCADE` を付けても同じであり、`CASCADE` は削除対象外のオブジェクトの定義を勝手に書き換えない。他の名前空間のテーブル・`EVENT`・`TASK`・Stream・Queue の列が使っている名目型を含む名前空間の `DROP SCHEMA ... CASCADE` も、同様にエラー（`DEPENDENTS_EXIST`、`metadata` はその列を示す）とする。
  * 理由：オブジェクトを削除する文が、削除対象の外にある別のオブジェクトの定義を黙って変えないようにするためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。指している `FOREIGN KEY`（`ALTER TABLE ... DROP CONSTRAINT`）・`SET ttl`（`ALTER TABLE ... SET ttl = NULL`）・リンク（`DROP LINK`）またはそのオブジェクト・列を先に削除・解除すれば、同じ `ExecuteCatalogTx` で削除できる。
* 未完了のジョブ（**DDL ジョブ、全テナント横断の DML ジョブ、非テナントの DML ジョブ、およびいずれかの Tenant Shard 上の単一テナント DML ジョブのすべて**。[枠](jobs.ja.md#枠)）が枠を使っているテーブル（`INSERT ... SELECT` の読む元と入れる先の両方を含む）や、そのようなオブジェクトを含む名前空間に対する `DROP` は、Meta Shard 上のジョブ記録およびデータシャード単位のテーブル枠リース（[整合性・性能・運用を支える内部設計と周辺部品](architecture.ja.md#整合性性能運用を支える内部設計と周辺部品)）によって検査し、既定でエラー（`JOB_IN_PROGRESS`）とする。`CASCADE` を付けた場合は（[`system.migrations`](migrations.ja.md#記録)に紐付くマイグレーションジョブが枠を使用中のときは `admin` ロールを必須とし）、Meta Shard 上の該当する未完了ジョブ（横断 DML ジョブでは `fence_seq` 停止確認バリアを含む）と各データシャード上の該当する未完了の単一パーティション DML ジョブ（`RUNNING`、`PAUSED`、`FAILED` のすべて）を `KILLED` に遷移させてそのジョブが保持していたすべての枠（削除されない相手側の枠を含む）を解放し、コミット時点で `table_job_lease` を保持していたすべての健全なデータシャードで削除カタログ版の Raft 適用（応答しないシャードがある場合は Schema Lease の満了）を確認してから成功を返す（`JB-3`、[状態と操作](jobs.ja.md#状態と操作)）。
* **[`DROP EVENT`](events.ja.md#変更削除権限観測) と [`DROP TASK`](tasks.ja.md#利用者の文)：**
  * `DROP EVENT [IF EXISTS] <event>` は、`CASCADE` 句を持たず、その `EVENT` を `ON EVENT` で購読している `TASK` が残っていれば `DEPENDENTS_EXIST` で拒否する（同じ `DROP SCHEMA ... CASCADE` で一緒に削除する場合を除く）。
  * `DROP TASK [IF EXISTS] <task> [CASCADE]` は、`TASK` とその行・控え・写し位置・定期発火の記録を削除して有効な `receipt` を失効させ、接続中の `Consume` ストリームを `OBJECT_NOT_FOUND`（`objectType = "TASK"`）で終了する。未完了のジョブが枠を使っている `TASK` は `DROP TABLE` と同じく既定で `JOB_IN_PROGRESS`、`CASCADE` で強制終了して削除する。
  * `ON TABLE ... SCHEDULE` または `CANCEL IF ABSENT` を持つ `TASK` が参照している親テーブルと列の削除・改名・型の変更の拒否は、[`TASK` の規則](tasks.ja.md#create-task)にある。
* 削除したものを取り消す仕組みは持たない。

### 領域の回収

DDL によって削除されたオブジェクトや索引のデータは、Schema Lease の遷移が `ABSENT` に到達したカタログ版を各データシャードが適用するエントリで、ストレージの範囲の削除により回収する。消し方と、それより前のスナップショットからの読み取りは、[スナップショットと範囲の削除](architecture.ja.md#スナップショットと範囲の削除)にある。

* 消す範囲と、消す時点は、次のとおりである。範囲は、[キーの種類](architecture.ja.md#キーの種類)にある。
  * オブジェクトや要素の削除で消えるキーの範囲（テーブルの行、大きな列の値、Row ID 対応表、`ALTER TABLE ... DROP INDEX`・`DROP COLUMN` で一緒に消える単一列索引を含む索引のエントリ、ユニーク制約の削除を含むユニーク制約のエントリ、`DROP COLUMN` を含む `AUTO_INCREMENT` の列のカウンタ、Stream と Queue のセグメントおよび索引、Consumer と Queue の消費状態、およびテーブルの列投影（[列指向ストレージ](columnar-storage.ja.md)の `.cpart` と、その削除と変更の印））。Meta Shard で削除が確定し、Schema Lease の満了を経て `ABSENT` になったカタログ版を各データシャードが適用するエントリで消す。
  * 作り直しが入れ替えた古い索引と古いユニーク制約のエントリ（[キーの符号化の版](architecture.ja.md#キーの符号化の版)）、および失敗または強制終了した DDL ジョブが作っていた途中の索引・制約のエントリ（[ジョブの種類](jobs.ja.md#ジョブの種類)）。同様に、不要化が確定したカタログ版を各データシャードが適用するエントリで消す。
* 各データシャードの範囲削除を「`ABSENT` 遷移の適用エントリ」で決定論的に実行することで、シャード内の全レプリカと復元後の状態が完全に一致し（OP-3）、2 相コミットなしで領域回収を完結できる。
* `TRUNCATE { TABLE | STREAM | QUEUE }` と `PURGE TENANT` は単一シャード内の DML であるため、そのコミットのエントリで即座に範囲を消す（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。消したデータが、ディスク、WAL、バックアップから消えるまでの上限は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)にある。
* 削除した列の値は、行、その大きな列の値のキー、またはイベントの中にあり、1 つの範囲にまとまっていない。そのため、列の削除が消す範囲は、`AUTO_INCREMENT` の列のカウンタだけである。
* テーブルで削除した列の値は、その行を次に書くまで、行と、その大きな列の値のキーに残る。行を書くときは、テーブルにある列の値だけを書く。そのため、削除した列の値は、別のキーに置いた値も、その書き込みで消える。テーブルの列投影の `.cpart` では書き直しで回収されるまで、不変のセグメントである Stream・Queue・DLQ のイベントではセグメント・イベント自体が回収されるまで残り、読み取りと配信では無視される（[消したデータの物理回収](columnar-storage.ja.md#消したデータの物理回収)）。
  * 理由：列の削除を、オブジェクトの大きさによらず、すぐ終わらせるためである（[変更できるもの](#変更できるもの)）。値をすぐに消すには、すべての行とイベントを書き直すことになる。
* 行やイベントを読むときは、読み取り（または配信時点の最新カタログ版）が使う定義にない列の ID の値を、読み飛ばす。ID は使い直さないので（[ID の規則](architecture.ja.md#id-の規則)）、残った値が、別の列の値として現れることはない。
* 削除した列の値は、行やイベントの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）に数えない。行とイベントの入力上限は、書き込む時点で定義にある列の値で確かめる。
  * 理由：数えると、削除した列の値を持つ行で、定義にある列の値が上限に収まる書き込みが、失敗しうる。利用者は、削除した列の値を読むことも、消すこともできないので、その失敗を直せない。数えなければ、既存の行への書き込みが、削除した列のために失敗することはない。行の大きさも、最後に書いたときの大きさを超えないので、行の上限が守るメモリも守られる。
