# テーブル

Table・Stream・Queue の関係および名前空間の規則は、[オブジェクトと名前空間](objects.ja.md)にある。列に使える型は[型](types.ja.md)に、オンラインでの変更と削除は[スキーマの変更](schema-changes.ja.md)にある。

## `CREATE TABLE`

```sql
CREATE TABLE [IF NOT EXISTS] <テーブル> (
  { <列の定義> | <制約の定義> | <リンクの定義> | <索引の定義> }, ...
) [ TENANT KEY (<列>) | SHARED ] [ SET ttl = <timestamp式> ];
```

| 要素・後置句 | 構文 |
| --- | --- |
| `<列の定義>` | `<列> <型> [ DEFAULT <式> \| AUTO_INCREMENT \| AS (<式>) STORED ]` |
| `<制約の定義>` | `[CONSTRAINT <名前>] { PRIMARY KEY (<列>, ...) \| UNIQUE (<列>, ...) \| CHECK (<条件>) \| FOREIGN KEY (<列>, ...) REFERENCES <テーブル> [(<対象列>, ...)] }`（`FOREIGN KEY` は Milestone 57 で導入。[外部キー制約（`FOREIGN KEY`）](#外部キー制約foreign-key)） |
| `<リンクの定義>` | `LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)] [ENFORCED]`（Milestone 58 で廃止し、参照整合性は `FOREIGN KEY`、関連行の参照は [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) に分離する） |
| `<索引の定義>` | `INDEX (<列>)` |
| `[ TENANT KEY (<列>) \| SHARED ]` | クラスタ上の配置と可視性スコープ（`TENANT KEY` は Tenant Shard 分割、`SHARED` は全テナント参照可能な共有マスタ、省略時は非公開の Global Shard） |
| `SET ttl = <timestamp式>` | 行の有効期限（[行の TTL](#行の-ttl)） |

```sql
CREATE TENANT TYPE tenant_id AS STRING;

CREATE TABLE invoices (
  tenant_id  tenant_id,
  id         UUID DEFAULT uuidv7(),
  number     INT64 AUTO_INCREMENT,
  amount     DECIMAL(12, 2),
  status     STRING DEFAULT 'OPEN',
  deleted_at Nullable(TIMESTAMP),
  PRIMARY KEY (id),
  UNIQUE (number),
  CHECK (amount >= 0)
) TENANT KEY (tenant_id);
```

* DDL は、`(...)` 内の構造要素（列・主キー・制約・リンク・索引）、`)` 直後のスコープ句（`TENANT KEY` / `SHARED`）、および括弧なしの末尾設定句 `SET <項目> = <値>, ...`（テーブルでは `SET ttl = <timestamp式>`。Stream・Queue・Consumer・トークン・トークン発行元でも同じ 3 層構造を使う）に分離する。`(...)` の中に `TENANT KEY`、`SHARED`、または行の `TTL (...)` は書かず、`TENANT KEY` と `SHARED` の同時指定や重複指定、および `WITH (...)` は文法上成立しない（`SQL_SYNTAX`）。列を参照して保存・評価される式（`AS (<式>) STORED`、`CHECK (<条件>)`）は、すべて外側のかっこを必須とする形に統一する。
* 列は名前と型を持つ。列は既定で `NULL` を許さず、列の型（および列内の `Struct` のフィールドの型）に `Nullable(Array(T))` と `Nullable(Map(K, V))` は使えない（[NULL](types.ja.md#null)）。
* `DEFAULT <式>` で、挿入時に省略された場合の既定値を宣言できる。既定値には、定数式（[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) を含まない純粋な[ラムダとパイプライン `|>`](expressions.ja.md#func-型とパイプラインとラムダ)を含む）と `uuidv7()`、`uuidv4()`、`NOW()` を使える。同じ行の他の列、サブクエリ、および他テーブルを読む `@<table><key>` は参照できない（`INVALID_REQUEST`）。
* 後置句 `TENANT KEY (<列>)` で、行をテナントに分けるテナントキーを宣言できる。規則は[宣言](tenants.ja.md#宣言)にある。
* 後置句 `SHARED` で、テナントを指定した `Query`（および `CROSS TENANT` クエリ）やトランザクションからも `SELECT` できる共有マスタテーブルを宣言できる。規則は[テナントなしのデータ](tenants.ja.md#テナントなしのデータ)にある。

## 主キー

* すべてのテーブルは、`PRIMARY KEY` を 1 つ持たなければならない。主キーのないテーブルは作れない。
* 主キーは、単一の列でも複数の列（複合主キー）でもよい。
* 主キーに使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。`Nullable` の列は使えない。
* `TENANT KEY` を宣言したテーブルでは、主キーはテナントごとに一意となる（[宣言](tenants.ja.md#宣言)）。
* 主キーの構成は、テーブルを作成した後に変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。
* 主キーの列の値は、`UPDATE` および `INSERT ... ON CONFLICT DO UPDATE` で変更できない。`SET` の左辺に指定した場合は、実行時の値にかかわらずエラー（`INVALID_REQUEST`）とする。`TENANT KEY` の列も同じである（[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
* 主キーの大きさの上限は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。

## 制約

制約には `CONSTRAINT <名前>` で名前を付けられる。省略した場合は DB が自動で名前を付ける。

* 制約は、文ごとに検証する。文が終わった時点の状態が制約を満たしていなければ、その文はエラーになる。文の途中の状態は検証しない。
  * 例：ユニーク制約のある列に対する `UPDATE t SET n = n + 1` は、途中で値が重なっても成功する。
  * DML のジョブでは、塊ごとに検証する（[処理のしかた](jobs.ja.md#処理のしかた)）。
* コミットまで検証を遅らせる仕組み（遅延制約）は持たない。2 つの行の値を入れ替える場合は、1 つの `UPDATE` 文で書く。
* 1 つの文が複数の制約に違反する場合に、どの違反を返すかは定めない。
* `CONSTRAINT` を書かない制約には、DB が次の名前を付ける。`_` で始まる制約の名前は DB が予約するので、ユーザーが付けた名前とは重ならない（[名前の規則](limits.ja.md#名前の規則)、[名前の一意性](objects.ja.md#名前の一意性)）。
  * 主キーは `_pkey` とする。
  * ユニーク制約は、`_` に続けて、制約の列の名前を書いた順に `_` でつなぎ、最後に `_key` を付ける。例：`UNIQUE (tenant_id, email)` は `_tenant_id_email_key` である。
  * `CHECK` 制約は、`_` に続けて、条件が参照する列の名前をテーブルの列の順に `_` でつなぎ、最後に `_check` を付ける。列を参照しない条件は `_check` である。
  * 外部キー制約（Milestone 57 で導入）は、`_` に続けて、参照元の構成列の名前を書いた順に `_` でつなぎ、最後に `_fkey` を付ける。例：`FOREIGN KEY (catalog_id, sku) REFERENCES products (catalog_id, sku)` は `_catalog_id_sku_fkey` である。
  * その名前の制約がすでにある場合は、名前の後に、空いている最も小さい 1 以上の数を付ける。例：`_email_key1`。
  * 付ける名前が名前の長さの上限を超える場合は、エラー（`INVALID_VALUE`）とする。`CONSTRAINT` で名前を付ければ、作れる。
  * 理由：プログラムは、エラーの `constraint` で分岐する。名前を前もって知れるようにするためである。長すぎる名前を切り詰めないのは、切り詰めた名前が別の制約と重なると、名前から制約を予想できなくなるためである。
* 主キーの違反は、エラー（`UNIQUE_VIOLATION`）とする。主キーおよび `UNIQUE` 制約の違反（ならびに Milestone 57 以降の外部キー制約の違反 `REFERENCE_VIOLATION`）は `metadata` に常に `constraint` を持つ（[エラー](api.ja.md#エラー)）。

### ユニーク制約

* `UNIQUE (<列>, ...)` で、列または列の組が一意であることを強制する。
* `CREATE UNIQUE INDEX` は持たない。一意性の強制は、`CREATE TABLE` または `ALTER TABLE` の `UNIQUE` 制約に一本化する（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* ユニーク制約に使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。
* `Nullable` の列を含む場合、複数の `NULL` は互いに異なるとみなし、重複として扱わない（[NULL](types.ja.md#null)）。
* `TENANT KEY` を宣言したテーブルでは、ユニーク制約はテナントごとに一意となる。
* 1 つのテーブルの 2 つのユニーク制約は、同じ列の組（列の順は問わない）を持てない。持たせる場合はエラー（`INVALID_REQUEST`）とする。[候補キー参照関数（`@<table><key>`）](expressions.ja.md#候補キー参照関数tablekey)、[外部キー制約（`FOREIGN KEY`）](#外部キー制約foreign-key)、および[リンク](#リンク)が列の組で指すユニーク制約を 1 つに決めるためである。
* 違反した場合はエラー（`UNIQUE_VIOLATION`）とする。

### `CHECK` 制約

* `CHECK (<条件>)` で、行が満たすべき条件を強制する。
* 条件に書けるのは、同じ行の列と決定論的な式だけとする。`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリ、および他テーブルを読む [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) は使えない（`INVALID_REQUEST`。`@<table><key>` を含まない純粋な[ラムダとパイプライン `|>`](expressions.ja.md#func-型とパイプラインとラムダ)は書ける）。
* 条件の評価結果が `FALSE` の場合に違反とする。`NULL` により評価結果が `UNKNOWN` となった場合は違反としない。違反した場合はエラー（`CHECK_VIOLATION`）とする。
* `STRING` などの業務上の長さの上限は、`CHECK (char_length(name) <= 255)` のように書く（[型の上限](limits.ja.md#型の上限)）。

### 外部キー制約（`FOREIGN KEY`）

Milestone 57 で導入し、書き込み・削除時の参照整合性の強制を標準 SQL の `FOREIGN KEY` 制約に一本化する（従来の `LINK` は Milestone 58 で廃止し、関連行の読み取りは制約の有無に依存しない[候補キー参照関数 `@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)へ直交分離する）。

```sql
-- CREATE TABLE の要素
[CONSTRAINT <名前>] FOREIGN KEY (<列>, ...) REFERENCES <対象テーブル> [(<対象列>, ...)]

-- オンラインの追加・削除
ALTER TABLE <テーブル> ADD [CONSTRAINT <名前>] FOREIGN KEY (<列>, ...) REFERENCES <対象テーブル> [(<対象列>, ...)];
START JOB ALTER TABLE <テーブル> ADD [CONSTRAINT <名前>] FOREIGN KEY (<列>, ...) REFERENCES <対象テーブル> [(<対象列>, ...)];
ALTER TABLE <テーブル> DROP CONSTRAINT <名前>;
```

```text
CREATE TABLE orders (
  workspace_id   workspace_id,
  id             order_id DEFAULT uuidv7(),
  customer_id    customer_id,
  catalog_id     catalog_id,
  sku            STRING,
  assignee_email Nullable(STRING),
  PRIMARY KEY (id),
  FOREIGN KEY (customer_id)     REFERENCES customers (id),
  FOREIGN KEY (catalog_id, sku) REFERENCES products (catalog_id, sku),
  FOREIGN KEY (assignee_email)  REFERENCES users (email),
  INDEX (customer_id),
  INDEX (catalog_id),
  INDEX (sku),
  INDEX (assignee_email)
) TENANT KEY (workspace_id);
```

* **対象オブジェクトと文脈キーワード：**
  * `FOREIGN`・`KEY`・`REFERENCES` は文脈キーワードとし、[予約語](sql.ja.md#予約語)は増やさない。
  * `FOREIGN KEY` を宣言・追加できるのは通常の `TABLE` だけとする。[`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)・Stream・Queue の `CREATE` または `ALTER` に `FOREIGN KEY` を書いた場合は、エラー（`INVALID_REQUEST`）とする。
  * 既存のテーブルに対する追加は `START JOB ALTER TABLE ... ADD [CONSTRAINT <名前>] FOREIGN KEY ...` で既存行（構成列がすべて非 `NULL` の行）をバックグラウンド検証して有効化し、同じ `ExecuteCatalogTx` 内で新規作成した空のテーブルへの追加は即座に完了する（[変更できるもの](schema-changes.ja.md#変更できるもの)）。削除は `ALTER TABLE <テーブル> DROP CONSTRAINT <名前>` で行う。
* **参照先キーと `TENANT KEY` 列の規則：**
  * `(<対象列>, ...)` を省略した場合は対象テーブルの `PRIMARY KEY` の宣言列を宣言順に指す。指定した場合は、対象テーブルの `PRIMARY KEY` またはいずれか 1 つの `UNIQUE` 制約の**宣言列集合**と一致しなければならない（列の並び順は問わず、`(<列>, ...)` の第 `i` 列が `(<対象列>, ...)` の第 `i` 列と 1 対 1 に対応する）。
  * 対象テーブルの `PRIMARY KEY` または `UNIQUE` 制約の宣言に含まれない `TENANT KEY` 列は `(<対象列>, ...)` に含めない（[`ON CONFLICT`](sql.ja.md#upsert) および [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) と同一の規則）。
  * 対象テーブルまたは自テーブルに存在しない列名は `OBJECT_NOT_FOUND`、同じ列名の重複指定・列数の不一致・対象テーブルの主キーでも `UNIQUE` 制約でもない列集合の指定は `INVALID_REQUEST` とする。
* **構成列の型・生成列禁止・非 `Nullable` 循環の禁止：**
  * 参照元の構成列に生成列（`AS (<式>) STORED`）は指定できない（`INVALID_REQUEST`）。
  * 各構成列の基底型（`Nullable` を除いた型。[名目型](types.ja.md#名目型)を含む）は、対応する参照先列の基底型と一致しなければならない（不一致は `TYPE_MISMATCH`。名目型とその基底スカラー型の間の切り替えは `ExecuteCatalogTx` のコミット時点で一括判定し、不整合が残れば `DEPENDENTS_EXIST` とする）。
  * **すべての構成列が非 `Nullable` である `FOREIGN KEY`** だけでテーブル間（自己参照を含む）に循環ができる定義は、最初の行をどの順でも挿入できないため `INVALID_REQUEST` とする（`UNIQUE` 制約を指す `FOREIGN KEY` を含む）。構成列に 1 つでも `Nullable` の列を含む `FOREIGN KEY` は循環を切る。
* **同一合意シャード制限と行の `TTL` との排他：**
  * 2 相コミットや別シャード横断走査を発生させないため、同一合意シャード内のテーブル間（同一テナント型 `T` の `TENANT(T) → TENANT(T)`、`SHARED → SHARED`、`GLOBAL → GLOBAL`、および `GLOBAL → SHARED`）にのみ宣言できる。`TENANT(T) → SHARED`、`SHARED → GLOBAL`、異なるテナント型間、`TENANT ↔ GLOBAL`、および `SHARED → TENANT` はすべて `INVALID_REQUEST` とする（[リンクとテナント](tenants.ja.md#リンクとテナント)）。
  * 行の `TTL`（`SET ttl`）を持つテーブルを参照先とする `FOREIGN KEY` は宣言・追加できない（`INVALID_REQUEST`）。逆に、いずれかの `FOREIGN KEY`（自己参照を含む）の参照先になっているテーブルに `SET ttl = <timestamp式>` を設定することはできない（`DEPENDENTS_EXIST`、`objectType = "CONSTRAINT"`、`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）。自己参照の `FOREIGN KEY` と `SET ttl` を 1 つの `CREATE TABLE` に書いた場合は `INVALID_REQUEST` とする。
* **明示的索引の必須化（自動索引なし）：**
  * `FOREIGN KEY` は暗黙の索引を作成しない。親の削除・キー更新時の子残存検査を全件走査なしで行うため、子テーブルの `TENANT KEY` 列を参照元の構成列リストと子テーブル自身の `PRIMARY KEY` の両方から除いて比べたとき、次のいずれかを満たすことを必須とする（満たさない場合は `INVALID_REQUEST`）。
    1. 除いた後の構成列リスト `(c_1, ..., c_k)` が、除いた後の自テーブルの `PRIMARY KEY` の先頭 `k` 列と順序まで一致している（構成列が `TENANT KEY` 列のみの場合は空リストとなり、追加の `INDEX` なしで満たす）。
    2. 上の 1 に当たらない場合、除いた後のすべての構成列（単一列の `PRIMARY KEY` 列を除く）それぞれに、明示的な単一列ビットマップ索引 `INDEX (<列>)` が宣言されている（`CREATE TABLE` 内での記述順は問わない）。
  * 非主キー前方一致の `FOREIGN KEY` が必要としている `INDEX (<列>)` に対する `ALTER TABLE ... DROP INDEX (<列>)` は `DEPENDENTS_EXIST`（`objectType = "CONSTRAINT"`、`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）で拒否する。先に該当する `FOREIGN KEY` を `DROP CONSTRAINT` すれば削除でき、`DROP CONSTRAINT` 自体は `INDEX (<列>)` を自動削除しない。
* **書き込み・削除時の検査（`RESTRICT` 専用・`MATCH SIMPLE`）・OCC・エラー `metadata`：**
  * 削除・更新動作は `RESTRICT` の 1 種類だけとし、`ON DELETE` / `ON UPDATE` 句および遅延制約は持たない（`SQL_SYNTAX`）。検査は文ごとに文末の状態（DML ジョブでは塊ごと）で行う。
  * **書き込み時の親存在検査（`MATCH SIMPLE`）：** 構成列に **1 つでも `NULL` を含む行**は親存在検査をスキップする。構成列が**すべて非 `NULL`** の行を `INSERT`、`UPDATE`（構成列変更時）、または `ON CONFLICT DO UPDATE` で書くときは、同じテナント区画（非テナントでは対象テーブル）の参照先キーに一致する親行が存在しなければならず、不在なら `REFERENCE_VIOLATION`（`metadata` は制約を持つ子テーブル基準で `objectType = "TABLE"`、`objectName = "<子スキーマ>.<子テーブル>"`、`constraint = "<制約名>"`）を返す。
  * **親行の削除・参照先 `UNIQUE` キー更新・`TRUNCATE TABLE`：** 親行の `DELETE`、および参照先 `UNIQUE` 制約列の値を変更する `UPDATE` / `ON CONFLICT DO UPDATE`（文末時点で変更前の非 `NULL` 値組を持つ行が残らない場合）において、その値組を指す全構成列非 `NULL` の子行が 1 行でも残っていれば `DEPENDENTS_EXIST`（`objectType = "CONSTRAINT"`、`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）を返す。親テーブルの `TRUNCATE TABLE` も、それを指す他のすべての子テーブルを同じトランザクションの前の文で `TRUNCATE TABLE` 済み（かつその後に書き込んでいない）でない限り、同じ `DEPENDENTS_EXIST`（`objectType = "CONSTRAINT"`）で拒否する（`PURGE TENANT` は同一テナント全体を消すため妨げない）。
  * **狭域 OCC：** 親の `PRIMARY KEY` を指す検査では、親テーブルが行番号（Row ID）を持ち親行の `row_id != 0` のとき `row_id_map` キーのみを読取範囲に記録し（親の非キー列 `UPDATE` と競合しない）、それ以外は親の主キーまたは `UNIQUE` 値組範囲を記録する（[競合の条件](transactions.ja.md#競合の条件)）。
* **権限・改名追随・システムビュー・上限：**
  * `FOREIGN KEY` の作成（`CREATE TABLE`・`ADD FOREIGN KEY`）と削除（`DROP CONSTRAINT`）には、子テーブルの作成・変更権限に加えて、参照先テーブルの名前空間に対する `ALTER` 権限を要する。通常の DML 実行時の整合性検査には相手テーブルの権限を要しない（[リンクと権限](security.ja.md#リンクと権限)）。
  * カタログ上はテーブル ID と列 ID で構造保持するため、親子いずれのテーブル改名および参照元・参照先の列改名（`RENAME COLUMN`）もそのまま成功し新名へ自動追随する。一方、他のテーブルの `FOREIGN KEY` が指すテーブルの `DROP TABLE`（同じ `DROP SCHEMA ... CASCADE` で子テーブルも同時削除する場合を除く）、参照先 `UNIQUE` 制約の `DROP CONSTRAINT`、参照元・参照先列の `DROP COLUMN`、および型不一致となる `ALTER COLUMN ... SET DATA TYPE` は `DEPENDENTS_EXIST`（`objectType = "CONSTRAINT"`、`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`）で拒否する。
  * [`system.constraints`](system-views.ja.md#systemconstraints) に `constraint_type = 'FOREIGN_KEY'`（`target_schema`・`target_name`・`target_column_names` 付き）として現れる。1 テーブルあたりの `FOREIGN KEY` 制約は **64 個**まで、1 対象テーブルを指す `FOREIGN KEY` 制約も **64 個**までとし、超過は `INVALID_VALUE` とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
  * **`@<table><key>` との直交性：** `FOREIGN KEY` の有無によって [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) の返り値型（常に `Nullable(Struct(...))`）や読み取り・OCC・`EXPLAIN` 計上は一切変化しない（ただし 1 段の主キー `FOREIGN KEY` かつ参照先に単一列 `INDEX` がある場合は、`ORDER BY` で参照先索引順走査 `key_ordered = TRUE` を利用できる。また、すべての段が `FOREIGN KEY` に対応する参照では、`IS NULL` と `NOT` の条件も参照先の索引で絞れる。[索引の選び方](sql.ja.md#索引の選び方)）。

## リンク

```sql
CREATE TENANT TYPE workspace_id AS UUID;
CREATE TYPE        user_id      AS UUID;
CREATE TYPE project_id   AS UUID;
CREATE TYPE task_id      AS UUID;

CREATE TABLE users (
  tenant_id workspace_id,
  id        user_id DEFAULT uuidv7(),
  name      STRING,
  PRIMARY KEY (id)
) TENANT KEY (tenant_id);

CREATE TABLE projects (
  tenant_id workspace_id,
  id        project_id DEFAULT uuidv7(),
  owner_id  user_id,
  name      STRING,
  status    STRING,
  PRIMARY KEY (id),
  LINK owner (owner_id) TO users ENFORCED,
  INDEX (owner_id)
) TENANT KEY (tenant_id);

CREATE TABLE milestones (
  tenant_id    workspace_id,
  project_id   project_id,
  milestone_no INT64,
  title        STRING,
  PRIMARY KEY (project_id, milestone_no),
  LINK project (project_id) TO projects ENFORCED
) TENANT KEY (tenant_id);

CREATE TABLE tasks (
  tenant_id    workspace_id,
  id           task_id DEFAULT uuidv7(),
  project_id   project_id,
  milestone_no Nullable(INT64),
  assignee_id  Nullable(user_id),
  title        STRING,
  PRIMARY KEY (id),
  LINK project   (project_id)               TO projects   ENFORCED,
  LINK milestone (project_id, milestone_no) TO milestones ENFORCED,
  LINK assignee  (assignee_id)              TO users,
  INDEX (project_id),
  INDEX (milestone_no)
) TENANT KEY (tenant_id);

CREATE TABLE employees (
  tenant_id  workspace_id,
  id         user_id DEFAULT uuidv7(),
  name       STRING,
  manager_id Nullable(user_id),
  PRIMARY KEY (id),
  LINK manager (manager_id) TO employees ENFORCED,
  INDEX (manager_id)
) TENANT KEY (tenant_id);
```

* 要素 `LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)] [ENFORCED]` は、平坦な 1 つ以上の通常列の上に、対象テーブルのキー（主キーまたはユニーク制約）への参照関係（リンク）を宣言する。指される行を親、指す行（またはイベント）を子と呼ぶ。独立した参照用の列型やタプル列は作らず、ID 型の区別は [`CREATE TYPE`](types.ja.md#名目型) で、読み取りパス導出（既定の `LINK`）と参照整合性の強制（`LINK ... ENFORCED`）は `LINK` の加算的な修飾で直交して表す。
  * **既定のリンク（`ENFORCED` なし、テーブル・Stream・Queue 共通）：** 対象テーブル（同じスコープのテーブル、または `SHARED` 共有マスタテーブル。ただし `SHARED` テーブルから非 `SHARED` の `GLOBAL` テーブルへのリンクは不可）への単方向の読み取りパスを宣言する。書き込み時・削除時の存在検査を行わず、読み取り時に `<別名>.<リンク名>` をたどったときだけ、リンクが指すキーで対象テーブルの行を引く（対象行が存在しない場合は未設定と同じく `NULL` に評価する。[リンクをたどる](expressions.ja.md#リンクをたどる)）。
  * **強制リンク（`LINK ... ENFORCED`、テーブルのみ）：** 同一合意シャード内のテーブルどうし（同一テナント型の `TENANT` テーブルどうし、`SHARED` テーブルどうし、`GLOBAL` テーブルどうし、および単一 Global Shard で共に合意される `GLOBAL` テーブルから `SHARED` テーブルへの参照）について、読み取りパスに加えて参照整合性を強制する。DB は書き込み時に指す行があること、および親の削除・リンクが指すキーの値の変更時に指している子が残っていないことを確かめる（[リンクの検査](#リンクの検査)）。リンク全体が主キーの前方一致でない強制リンクでは、構成列の明示的な `INDEX (<列>)` を必須とする（[リンクと索引](#リンクと索引)）。
* **リンクが指すキー：** `TO <テーブル>` の後の列のリストを省くと、リンクは対象テーブルの主キーを指す。列のリストを書くと、リンクは、その列の組を持つ対象テーブルの主キー、またはユニーク制約を指す（列の順は問わない）。リンクの `i` 番目の列は、リストの `i` 番目の列に対応する。
  * リストの列が対象テーブルにない場合はエラー（`OBJECT_NOT_FOUND`）とする。リストに同じ列が 2 回ある場合、リストの列の数がリンクの列の数と違う場合、およびリストの列の組が主キーでもユニーク制約でもない場合はエラー（`INVALID_REQUEST`）とする。
  * ユニーク制約を指すリンクでは、ユニーク制約の列に 1 つでも `NULL` がある対象の行は、どのリンクからも指されない。
  * 例：`users` に `UNIQUE (email)` があれば、`LINK author (author_email) TO users (email) ENFORCED` は、`email` が `author_email` に等しい `users` の行を指す。
  * 理由：外部のシステムが与えるコードや自然キーで行を指したいことがある。主キーを別に持つテーブルでも、ユニーク制約を指せば、子に主キーを複製しなくてよい。
* 文は `<別名>.<リンク名>` を起点に `.` や複数項目射影 `.(...)` で親をたどり（[リンクをたどる](expressions.ja.md#リンクをたどる)）、子の一覧は `ARRAY(<query>)`、0..1 件の関連行はスカラーサブクエリ `(<query>)` で読む（[入れ子の結果](expressions.ja.md#入れ子の結果)）。`SELECT *` および `<table>.*` の出力には列だけが含まれ、`<リンク名>` は含まれない。
* `<リンク名>` は、同じテーブル・Stream・Queue の列名（Stream と Queue では `_` 始まりのシステム列を含む）および他のリンク名と重なってはならない（[名前の一意性](objects.ja.md#名前の一意性)）。
* 複数のリンクが同じ列を共有できる。上の `tasks` では `project` と `milestone` が `project_id` を共有しており、タスクの `project_id` とマイルストーンの `project_id` が食い違う状態を構造で防げる（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。また、子・孫の多階層集約では `PRIMARY KEY (invoice_id, line_no, tax_code)` のように平坦な複合主キーの上に `LINK line (invoice_id, line_no) TO invoice_lines ENFORCED` を宣言することで、同じ親の下の兄弟行が物理的に連続して並び、`WHERE invoice_id = $invoice_id` のような祖先プレフィックス検索・削除も主キー前方一致だけで実行できる。
* テナントとシャードの規則は、[リンクとテナント](tenants.ja.md#リンクとテナント)にある。
* `CREATE TABLE`、`CREATE STREAM`、`CREATE QUEUE`、`ALTER TABLE`、`ALTER STREAM`、`ALTER QUEUE` は、構成列と対象を確かめる。
  * 対象 `<テーブル>` は、すでにある**テーブル**か、その文が作るテーブル自身でなければならない。対象がない場合はエラー（`OBJECT_NOT_FOUND`）、テーブル以外のオブジェクト（Stream・Queue など）を指した場合はエラー（`INVALID_REQUEST`）とする。
  * 構成列 `(<列>, ...)` は、同じオブジェクトの互いに異なる通常列（1 列以上）であり、生成列（`AS (...) STORED`）や Stream・Queue のシステム列は指定できない（`INVALID_REQUEST`）。
  * 構成列の数と並びは、リンクが指すキーの列（列のリストを省いた場合は `PRIMARY KEY` の列、書いた場合はリストの列）の数と並びに 1 対 1 で対応し、各構成列の `Nullable` を除いた型が、対応するキーの列の `Nullable` を除いた型と一致しなければならない（型が違う場合は `TYPE_MISMATCH`、列数が違う場合は `INVALID_REQUEST`）。
* `CHECK` 制約、生成列、および `DEFAULT` は、他の行を読まないためリンクをたどれない。行の `TTL` の期限の式だけは、リンクをたどれる（[宣言の規則](#宣言の規則)）。
* **すべての構成列が `Nullable` でない強制リンク（`LINK ... ENFORCED`）**だけでテーブルの間（自己参照を含む）に循環ができる定義は、エラー（`INVALID_REQUEST`）とする。最初の行をどの順でも挿入できないためである。この規則は、ユニーク制約を指すリンクにも当てはまる。構成列のうち 1 つ以上が `Nullable` であるリンク、または既定の非強制 `LINK`（`ENFORCED` なし）は循環を切る。上の `employees` の `LINK manager` がその例である。
* 1 つのオブジェクトに宣言できるリンクの数と、1 つのテーブルを指すリンクの数には上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。

### リンクの検査

> **移行注記：** 従来の `LINK` は Milestone 57 の間のみ新構文と並存し、Milestone 58 で廃止して[外部キー制約（`FOREIGN KEY`）](#外部キー制約foreign-key)と[候補キー参照関数（`@<table><key>`）](expressions.ja.md#候補キー参照関数tablekey)に一本化する。また [`TASK`](tasks.ja.md)（Milestone 53、Milestone 58 完了後に実装）は `LINK` も `FOREIGN KEY` も一切持たず、親不在時の打ち切りは [`CANCEL IF ABSENT (@<table><pk>(...))`](tasks.ja.md#親がないときcancel-if-absent) で直接記述する。

以下の書き込み時・削除時の検査は、**`TABLE` どうしの強制リンク（`LINK ... ENFORCED`）にのみ適用**する（`ENFORCED` を付けない既定の `LINK` は書き込み・削除の検査を行わない。また、[`TASK`](tasks.ja.md) は `LINK` を持たず、親が消えたら仕事を打ち切る指定は [`TASK` の `CANCEL IF ABSENT`](tasks.ja.md#親がないときcancel-if-absent) で書く）。

* **部分 `NULL` と存在強制：**
  * リンクの構成列のうち **1 つでも `NULL` があれば**、そのリンクは未設定とみなし、対象テーブルの存在検査を行わない。
  * リンクの構成列が **すべて非 `NULL` であれば**、その値の組をリンクが指すキー（主キーまたはユニーク制約）の列に持つ行が対象テーブルに存在しなければならない。存在しない場合はエラー（`REFERENCE_VIOLATION`）とする。値を書く文は、`INSERT`、構成列の値を変える `UPDATE`、`ON CONFLICT DO UPDATE` である。`metadata` の `objectType`（`"TABLE"`）と `objectName`（`<名前空間>.<テーブル>`）はリンクを持つテーブルを、`link` は `<リンク名>` を示す（[エラー](api.ja.md#エラー)）。
* 行の `DELETE` は、その行を指しているリンク（構成列がすべて非 `NULL` で、リンクが指すキーの値の組と一致する行）がどのテーブルにも残っていないことを確かめる。残っている場合はエラー（`DEPENDENTS_EXIST`）とする。
* リンクが指すユニーク制約の列の値を変える `UPDATE` と `ON CONFLICT DO UPDATE` も、文の終わりに、変える前の値の組を持つ行がなければ、その値の組を指しているリンクが残っていないことを確かめる。残っている場合はエラー（`DEPENDENTS_EXIST`）とする。そのため、1 つの `UPDATE` で 2 つの行の値を入れ替える文は、どちらの値の組を指すリンクも壊さずに成功する。変える前の値の組に `NULL` がある場合は、何も確かめない。`objectType` は `"LINK"` であり、`objectName` は残っているリンクを `<名前空間>.<テーブル>.<リンク名>` で示す。
  * プログラムは、オブジェクトの削除と同じに扱う。指している子の行を先に消す（平坦な複合主キーを持つ多階層集約は、`WHERE root_id = $root_id` の主キー前方一致 `DELETE` で子の階層から順に消せる）。
* 検査は `RESTRICT` の 1 種類だけとする。`CASCADE`、`SET NULL`、およびコミットまで遅らせる検査は持たない。
  * 理由：`CASCADE` は文が名指ししない別テーブルの行を暗黙に書き換え、書き込み量と OCC の読取範囲がスキーマ変更だけで予測不能に膨らむ（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。子や孫が大きく育つと、親の 1 行の削除が 1 つの文の書き込みの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超え、親を永久に消せなくなる。また、子のテーブルの `DELETE` 権限を持たないユーザーが、親の削除で子を消せてしまう。どのテーブルをどの順で消すかはアプリケーションのトランザクションに明示する。テーブル間の依存関係はスキーマ宣言の `LINK` にすべて表れるため、アプリケーションや外部の静的検査ツールで削除順を検証できる。
  * 親と一緒に消したい子のテーブルは、既定の非強制 `LINK` で親を指し、親を消すのと同じトランザクションで子を `DELETE` する。子の行が多い場合は、バックグラウンドの定期ジョブで子と親を順に `DELETE` する。
* 検査は、[制約](#制約)と同じく、文ごとに、文が終わった時点の状態で行う。DML のジョブの塊ごとの検査と、1 つの文が複数の規則に違反する場合の規則も、制約と同じである。
  * 例：1 つの `DELETE` で、上司と、その上司を指す部下を、まとめて消せる。
  * 例：トランザクションは、親を、子より前の文で挿入し、子を、親より前の文で削除する。
* 検査が読むキーは、トランザクションの読んだ範囲に入る。リンクの種類ごとに記録するキーと、親の削除・`TRUNCATE TABLE`・`DROP TABLE`・`PURGE TENANT` を子の挿入・更新と並行に実行した場合の結果は、[競合の条件](transactions.ja.md#競合の条件)にある。どの場合も、コミットした状態では、親を欠く子の行は残らず、すべての非 `NULL` リンクが実在する行を指す。
* 検査には、対象のテーブルの権限は要らない（[リンクと権限](security.ja.md#リンクと権限)）。

### 親と大量の子の削除と外部実体の後始末

* 大量の子を持つ親を消す場合は、[`TASK`](tasks.ja.md) に後始末の仕事を先に入れて親を論理的に閉じ、ワーカーが子のテーブルから親のテーブルへ塊ごとに順に削除する（`TASK` は `LINK` も `FOREIGN KEY` も持たず、親を先に閉じてから子を消す仕事であるため `CANCEL IF ABSENT` も付けない）。

```sql
-- 1 つのトランザクション：親を閉じ、後始末の仕事を TASK に入れる
UPDATE app.projects SET status = 'DELETING' WHERE id = $id;
INSERT INTO app.delete_project (project_id) VALUES ($id);

-- ワーカー：子を塊ごとに消す（0 行になるまで繰り返す）
DELETE FROM app.tickets WHERE project_id = $id LIMIT 1000;

-- 最後に親を消す（消し忘れた外部キー制約または強制リンクの子テーブルがあれば DEPENDENTS_EXIST で止まる）
DELETE FROM app.projects WHERE id = $id;
```

* **オブジェクトストレージ（S3 など）の外部実体を持つ行には、行の `TTL` を使わない：** 行の `TTL` で行が先に消えると、外部実体のキーを知る記録が失われて孤児ファイルが残るためである。`DELIVER AT` に期限列を指定した [`TASK`](tasks.ja.md#配り方と親の不在確認) で、ワーカーは期限が来た後、[`system.server`](system-views.ja.md#systemserver) の `backup_restorable_from` が期限より後になるまで `DEFER` し、外部実体を削除してから行を `DELETE` する（待ち方は[退会：Global で決め、引き継いでから消す](tasks.ja.md#退会global-で決め引き継いでから消す)の `ops.erase_files` と同じ）。

### リンクと索引

* リンクの宣言（既定の `LINK` および `LINK ... ENFORCED`）は、暗黙の自動索引を一切作らない。物理的な単一列ビットマップ索引は、すべて明示的な `INDEX (<列>)` によってのみ作成・削除される（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* **既定の非強制 `LINK` と索引：** 構成列への `INDEX (<列>)` は任意とする。選択リストで `<別名>.<リンク名>.<列>` や `.(...)` を引く読み取りは対象テーブルの、リンクが指すキー（`PRIMARY KEY`、またはユニーク制約）を使うため、子側の索引を必要としない。構成列やリンク先の条件（`WHERE t.<リンク>.<列> = ...`）で子オブジェクトを絞り込むクエリを高速化したい列にだけ `INDEX (<列>)` を宣言する（[索引の選び方](sql.ja.md#索引の選び方)）。
* **強制リンク（`LINK ... ENFORCED`）の索引条件：** 親の削除時の `DEPENDENTS_EXIST` 検査を全件走査なしで行うため、`CREATE TABLE` および `ALTER TABLE ... ADD LINK ... ENFORCED` は構成列が次のいずれかを満たすことを必須とし、満たさない場合はエラー（`INVALID_REQUEST`）とする。この判定では、子のテーブルの `TENANT KEY` の列を構成列からも自分の主キーからも除いて比べる。`TENANT KEY` の列は 1 つのテナントの中で常に同じ値であり、索引で行を絞れないためである。たとえば構成列が `TENANT KEY` の列だけの `LINK workspace (workspace_id) TO workspaces ENFORCED` は、`INDEX (workspace_id)` なしで宣言できる。
  1. **リンク全体の主キー前方一致：** リンクの構成列リスト `(c_1, ..., c_k)` が、そのテーブル自身の `PRIMARY KEY` の先頭 `k` 列と順序まで一致している場合。主キーそのものを索引として使うため、追加の `INDEX (<列>)` は要らない（例：上の `milestones` の `LINK project (project_id) TO projects ENFORCED` や、孫テーブル `PRIMARY KEY (invoice_id, line_no, tax_code)` の `LINK line (invoice_id, line_no) TO invoice_lines ENFORCED`）。
  2. **各構成列の単一列ビットマップ索引：** リンクの構成列リストが自テーブルの `PRIMARY KEY` の前方一致でない場合、そのリンクの**すべての構成列**（単一列の `PRIMARY KEY` 列を除く。その列は `PRIMARY_KEY` をそのまま使う）それぞれに、明示的な単一列ビットマップ索引 `INDEX (<列>)`（[索引](#索引)）が宣言されていること（`CREATE TABLE` 内での `LINK ... ENFORCED` と `INDEX (<列>)` の記述順は問わない）。
     * 注意：たとえば `PRIMARY KEY (project_id, id)` のテーブルに `LINK milestone (project_id, milestone_no) TO milestones ENFORCED` を宣言する場合、リンク全体は主キーの前方一致ではないため、先頭列と重なる `project_id` にも `milestone_no` にも `INDEX` が要る。これにより、`milestones` の 1 行削除時の検査を 2 本のビットマップの交差だけで行える。
* 非主キー前方一致の `LINK ... ENFORCED` が必要としている列（単一列の `PRIMARY KEY` 列と `TENANT KEY` の列を除く）に対する `ALTER TABLE ... DROP INDEX (<列>)` は、エラー（`DEPENDENTS_EXIST`、`objectType` は `"LINK"`、`objectName` は `<名前空間>.<テーブル>.<リンク名>`）とする（[変更できるもの](schema-changes.ja.md#変更できるもの)）。先に該当する強制リンクを `DROP LINK` すれば（同じ `ExecuteCatalogTx` 内で `DROP LINK` の後に `DROP INDEX` を並べる場合を含む）削除でき、`DROP LINK` 自体は構成列の `INDEX (<列>)` を自動では消さない。

## 索引

索引は、`CREATE TABLE` の要素 `INDEX (<列>)` で宣言する。既存のテーブルへの追加・削除・作り直しは、`ALTER TABLE` の `ADD INDEX (<列>)`、`DROP INDEX (<列>)`、`REBUILD INDEX (<列>)` で行う（[変更できるもの](schema-changes.ja.md#変更できるもの)）。独立した `CREATE INDEX`、`ALTER INDEX`、`DROP INDEX` 文は持たない（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。

```sql
CREATE TABLE invoices (
  tenant_id  tenant_id,
  id         UUID DEFAULT uuidv7(),
  status     STRING DEFAULT 'OPEN',
  amount     DECIMAL(12, 2),
  created_at TIMESTAMP DEFAULT NOW(),
  tags       Array(STRING),
  ...
  PRIMARY KEY (id),
  INDEX (status),
  INDEX (created_at),
  INDEX (tags)
) TENANT KEY (tenant_id);
```

* 索引は**単一列のみ**とし、名前や `ASC` / `DESC` の並び順指定は持たない。複数列の複合セカンダリ索引は持たない。
  * 理由：列の並び順や向きを覚える負担と、フィルタ列×ソート列の組み合わせ爆発をなくすためである（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。検索や並べ替えに使う列ごとに `INDEX (<列>)` を 1 つ宣言するだけでよい。
* テーブルの索引は、行ごとに DB が内部で付与する密な単調増加整数（Row ID。テーブルとテナントの組ごとに採番し、更新で変わらず、削除後に再利用しない。利用者からは見えない）に対する**ビットマップ索引**として保持する。値から `row_id` の集合を引く向きと、`row_id` から値を引く向きの 2 つを持ち、読み取り時に複数列の条件を集合演算（`AND`、`OR`、`NOT`）で結合し、`ORDER BY` の列の索引で並べ替える（[索引の選び方](sql.ja.md#索引の選び方)）。
* 1 つの列に宣言できる `INDEX (<列>)` は最大 1 つとする。同じ列への重複した `INDEX (<列>)`、および単一列の主キー列への `INDEX (<列>)` はエラー（`INVALID_REQUEST`）とする。複合主キーの各列、および単一列の主キー列を除く [`LINK`](#リンクと索引) の構成列には宣言できる。
* 索引に使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。索引の 1 つの値の大きさの上限（4 KiB）と 1 テーブルあたりの上限（一意制約と合わせて 64）は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
* 索引は、読み取りの速度だけを変え、読み取りの結果および文の受理・拒否を変えない。索引を使った読み取りは、使わない読み取りと同じ結果を返す。ただし、[ページング](api.ja.md#ページング)では、同じスナップショットで全ページを最後までたどった結果が一致する一方、ページの区切れ目と、それに依存する `assert` の成否は異なりうる。
* 使う索引は、文の字面とスキーマだけで決まる。統計情報にはよらない。索引を指定するヒント構文は持たない（[SQL のスコープ](sql.ja.md#sql-のスコープ)）。
* `Array(T)` の列に張った索引は、要素の値ごとにその要素を含む `row_id` のビットマップを持つ（multi-valued index）。`has`、`has_any`、`has_all` の絞り込みに使われ、他の列の条件ともビットマップ集合演算でそのまま結合する。
* 式に対する索引（式索引）と、`WHERE` 句で対象行を絞る部分索引は持たない。計算結果や特定の条件を満たす行だけに索引や一意性を適用したい場合は、[生成列](#生成列)を使う（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* 数千万行に育つ履歴・監査ログ・利用明細も、同じテーブルに入れる。大きく育ったテーブルでは、DB が内部で列指向の投影を保ち、広い時間範囲の集計を速くする（[列指向ストレージ](columnar-storage.ja.md)）。投影は読み取りの結果を変えず、ビットマップ索引と組み合わせて使われる。速度自体は約束せず、1 ページの走査量上限（`64 MiB`）と `system.statement_stats.max_scan_bytes` で観測・制御する。

## 生成列

```sql
-- JSON の中の値を取り出して索引を張る
CREATE TABLE orders (
  id       UUID DEFAULT uuidv7(),
  body     JSON,
  customer STRING AS (body->>'customer_id') STORED,
  tags     Array(STRING) AS (COALESCE(CAST(body->'tags' AS Array(STRING)), ARRAY[])) STORED,
  ...
  PRIMARY KEY (id),
  INDEX (customer),
  INDEX (tags)
);

-- 論理削除された行を除いて一意にする（Nullable の生成列 + UNIQUE）
CREATE TABLE users (
  id           UUID DEFAULT uuidv7(),
  email        STRING,
  deleted_at   Nullable(TIMESTAMP),
  active_email Nullable(STRING) AS (
    CASE WHEN deleted_at IS NULL THEN email ELSE NULL END
  ) STORED,
  PRIMARY KEY (id),
  UNIQUE (active_email)
);
```

* `AS (<式>) STORED` で、同じ行の他の列から計算した値を持つ列を宣言できる。値は書き込みのときに計算して保存する。
* 生成列には、値を直接書き込めない。生成列は、後から普通の列に変えられる（[列の値を変換する](schema-changes.ja.md#列の値を変換する)）。
* 式に使えるのは、同じ行の他の通常列と、決定論的な式・関数（[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) を含まない純粋な[ラムダとパイプライン `|>`](expressions.ja.md#func-型とパイプラインとラムダ)を含む）だけとする。別の生成列の参照（連鎖）、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリ、および他テーブルを読む `@<table><key>` は使えない（`INVALID_REQUEST`）。
* 生成列は主キー、`TENANT KEY`、`AUTO_INCREMENT`、`DEFAULT` には使えない。
* 生成列には索引とユニーク制約を張れる。JSON、`Struct`、`Map` の中の値や配列に索引を張る手段、および特定の条件を満たす行だけを一意にする手段として使う。

## 自動採番

* `AUTO_INCREMENT` を宣言した列は、挿入時に省略すると 1 から 1 ずつ増える値で採番する。
* 宣言できる型は `INT64`、`UINT64`、およびそれらを基底とする[名目型](types.ja.md#名目型)とする。`Nullable` の列には宣言できない。
* `TENANT KEY` を宣言したテーブルでは、テナントごとに 1 から採番する。宣言していないテーブルでは、テーブル全体で採番する。
* 値を明示して `INSERT` できる。明示された値が現在のカウンタ以上であれば、カウンタをその値へ進める（次の自動採番と衝突しないようにする）。
* [`UPDATE`](sql.ja.md#update-と-delete) と、[upsert](sql.ja.md#upsert) の `DO UPDATE` も、行の格納表現が実際に変わり、かつ書いた値が現在のカウンタ以上であれば、`INSERT` と同じくカウンタをその値へ進める（値が変わらない更新ではカウンタを進めない）。
* 明示した `NULL` は値であり、採番の要求ではない。列は `NULL` を許さないので、エラー（`NOT_NULL_VIOLATION`）とする。
* 欠番が生じることがある。番号に穴が空かないことは保証しない。
* 番号は、`INSERT` を実行した時点で決まる。コミットのときではない。そのため、同じトランザクションの後の文から、その番号を使える。
* 番号は、採番した順に大きくなる。コミットした順とは、一致しないことがある。番号の大きい行が、番号の小さい行より先にコミットされることがある。
* そのため、「前回読んだ番号より大きい行を読む」という方法で行を追いかけると、行を読み落とすことがある。追加された行を、もれなく順に処理する場合は、同じトランザクションで `EMIT` し、Consumer または Queue で受け取る（[Stream](streams.ja.md)、[Queue](queues.ja.md)）。
* 一括トランザクションをサーバーがやり直した場合は、やり直すたびに採番し直す。前の試行の番号は、欠番になる。
* 同じトランザクションの後続のステップへ採番した値を渡すには、`RETURNING` と [`SqlStep.step_params`](transactions.ja.md#一括トランザクションの結果)を使う。
* 現在のカウンタ値は [`system.auto_increments`](system-views.ja.md#systemauto_increments) で参照でき、削除された末尾の行の分を含めてカウンタを明示的に先へ進めるには次の文を使う（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import) が採番位置を復元するときにも使う）。

```sql
SET AUTO_INCREMENT ON <テーブル> (<列>) = <式>;
```

```sql
SET AUTO_INCREMENT ON invoices (id) = 1050;
```

  * `<テーブル>` はテーブル、`<列>` は `AUTO_INCREMENT` を宣言した列でなければならず、満たさない場合はエラー（`INVALID_REQUEST`）とする。`TENANT KEY` を宣言したテーブルではテナント ID を指定したトランザクションでそのテナントのカウンタを進め、非テナントテーブル（`GLOBAL` および `SHARED`）ではテナント ID を指定しないトランザクション（Global Shard）で進める（必要な権限は対象テーブルの `INSERT` 権限とする）。
  * `<式>` は `<列>` と同じ型（`INT64`、`UINT64`、またはそれらを基底とする名目型）の式とする。`NULL` が渡った場合は `INVALID_VALUE`、負の値が渡った場合は `VALUE_OUT_OF_RANGE` とする。`<式>` の値が現在のカウンタより大きいときだけカウンタをその値へ進め（同じトランザクションの後続の `INSERT` からはその次の値以降が採番され、コミットで永続化する）、`0` 以上かつ現在のカウンタ以下のときは現在のカウンタを戻さずにそのまま保つ。

## 行の TTL

テーブルでは、期限を過ぎた行を自動で削除する**行の TTL**を宣言できる。セッションや一時トークンの期限切れ削除、ゴミ箱に入れてから一定期間後の完全削除、および料金プランごとの履歴の保持期間に使う。外部ストレージの実体を持つ行の削除と後始末は、[外部ストレージの実体を持つ行の扱い](#外部ストレージの実体を持つ行の扱い)の手順で行う。

```sql
CREATE TABLE sessions (
  tenant_id  tenant_id,
  id         UUID DEFAULT uuidv7(),
  expires_at TIMESTAMP,
  ...
  PRIMARY KEY (id)
) TENANT KEY (tenant_id)
  SET ttl = expires_at;
```

```sql
-- 全テナント共通の料金プラン（この 1 行を更新すれば全テナントの保持期間が変わる）
CREATE TABLE plans (
  plan_code   STRING,
  history_for Nullable(INTERVAL),
  PRIMARY KEY (plan_code)
) SHARED;

CREATE TABLE workspaces (
  workspace_id       workspace_id,
  plan_code          STRING,
  history_overridden BOOL DEFAULT FALSE,
  custom_history_for Nullable(INTERVAL),
  PRIMARY KEY (workspace_id),
  LINK plan (plan_code) TO plans
) TENANT KEY (workspace_id);

-- プランまたはテナントの個別設定で保持期間が決まる利用明細
CREATE TABLE usage_details (
  workspace_id workspace_id,
  charge_id    UUID,
  occurred_at  TIMESTAMP,
  received_at  TIMESTAMP DEFAULT NOW(),
  endpoint     STRING,
  latency_ms   INT64,
  PRIMARY KEY (charge_id),
  LINK workspace (workspace_id) TO workspaces,
  INDEX (occurred_at),
  INDEX (received_at)
) TENANT KEY (workspace_id)
  SET ttl = received_at + CASE
    WHEN workspace.history_overridden THEN workspace.custom_history_for
    ELSE workspace.plan.history_for
  END;
```

### 宣言の規則

* **期限の式（`SET ttl = <timestamp式>`）：**
  * 同じ行の通常列、**定義済みの [`LINK`](#リンク)（Milestone 58 で廃止）または Milestone 57 で導入する[候補キー参照関数 `@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・[パイプライン `|>`・ラムダ `{(...) -> ...}`](expressions.ja.md#func-型とパイプラインとラムダ)で 1 段以上たどった先の通常列**、および決定論的な式を書ける。参照先には同一テナント型の `TENANT` テーブルおよび `SHARED` テーブル（非テナントテーブルからは同一 Global Shard 内の `GLOBAL`・`SHARED` テーブル、`SHARED` テーブルからは `SHARED` テーブルのみ）を指定できる（生成列、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリは `INVALID_REQUEST`。また将来の配列高階関数コールバック内に `@<table><key>` を書くことも、1 行あたりの TTL 評価が配列長 $O(N)$ の KV 読み取りに膨らむのを防ぐため `INVALID_REQUEST` で禁止する）。
    * 理由：保持期間は、料金プランや契約のように行の外で決まることが多い。期限の式が参照先テーブルを読めれば、プランや契約の 1 行を `UPDATE` するだけで、過去の全行の寿命を伸ばしたり縮めたりできる。行ごとに期限の列を持たせて一斉に書き換える必要がない。
    * 引数が自テーブルの `TENANT KEY` 列のみからなる `@<table><key>` およびそこから `SHARED` テーブルへ続く式は、1 テナント内で定数として 1 回だけ評価して巻き上げ、範囲索引変換の対象とする（[索引の選び方](sql.ja.md#索引の選び方)）。
  * 式の型は `TIMESTAMP`、`TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)、またはそれらの `Nullable` でなければならない（それ以外の型は `TYPE_MISMATCH`）。
  * 評価結果が `NULL` の行は、期限切れにならない。参照先の行がない場合も、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（および旧[リンクの評価](expressions.ja.md#リンクをたどる)）の評価結果が `NULL` になるため、期限切れにならない（削除しない側に倒れる）。
    * 無期限は `NULL` で表す。`COALESCE(..., 7d)` のように、`NULL` を短い期間に置き換える式は書かない。参照先の行を誤って消したときに、全行が短い期限で消えるためである。
  * 評価がエラーになる行（演算のオーバーフローによる `VALUE_OUT_OF_RANGE` など）は、無期限とはみなさない。その行だけを処理せずに残し、[処理できない行](#実行と可視性の規則)として運用者に伝える。
  * 1 つのテーブルに宣言できる行の `ttl` は最大 1 つとする（重複して書いた場合は `INVALID_REQUEST`）。
  * 1 つのテーブルを `SET ttl` の `@<table><key>` から参照するテーブルの数には、上限を設けない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
  * 期限の式が参照するすべてのテーブルについて、TTL を宣言・変更するユーザーはそのテーブルの `SELECT` 権限を要する（[権限](security.ja.md#権限)）。宣言の後に行を書き込むユーザーには、参照先の権限を求めない。
  * **DDL 保護規則（`DEPENDENTS_EXIST`）：**
    * 自テーブルの列・フィールド・テーブル名の改名（`RENAME COLUMN`・`RENAME FIELD`・`RENAME TO`）には追随し、改名後の名前を参照し続ける（自テーブルを指す `@<self_table><key>` による参照も同じ）。
    * `@<table><key>` で参照している他テーブルの `DROP TABLE`（同じ `DROP SCHEMA ... CASCADE` で `SET ttl` を持つ自テーブルも同時削除される場合を除く）、その `@<table><key>` が候補キー列組を使用している参照先 `UNIQUE` 制約の `DROP CONSTRAINT`、参照先の列・`Struct` フィールドの `DROP COLUMN` / `DROP FIELD`（その文の時点で検査する）、型が不一致となる `ALTER COLUMN ... SET DATA TYPE`（単発 DDL はその文の時点、`ExecuteCatalogTx` はコミットの時点で検査する）、ならびに **`@<table><key>` で参照している他テーブルの改名（`RENAME TO`）および他テーブルの参照先のキー列・射影列・`Struct` フィールドの `RENAME COLUMN` / `RENAME FIELD`** は、すべてエラー（`DEPENDENTS_EXIST`、`objectType = "TABLE"`、`objectName = "<ttl_schema>.<ttl_table>"`）で拒否する（改名を伴う張り替えは、1 つの `ExecuteCatalogTx` 内で `ALTER TABLE <ttl_table> SET ttl = NULL` → 親テーブルまたは列の改名 → 新名での `ALTER TABLE <ttl_table> SET ttl = ...` の順に明示的に行う。廃止前の `LINK` をたどる `SET ttl` の削除・型変更保護も同様である。[参照されている列](schema-changes.ja.md#参照されている列)）。
* **行の TTL と外部キー制約（および強制リンク）の対象は両立しない：**
  * 他のテーブルまたは自分自身の [`FOREIGN KEY`](#外部キー制約foreign-key)（または廃止前の `LINK ... ENFORCED`）の対象（親）になっているテーブルには、行の TTL を宣言できない（`DEPENDENTS_EXIST`。`FOREIGN KEY` では `objectType = "CONSTRAINT"`・`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`、旧 `LINK ... ENFORCED` では `objectType = "LINK"`・`objectName` は親を指す強制リンク）。逆に、行の TTL を持つテーブルを対象とする `FOREIGN KEY`（または `LINK ... ENFORCED`）は宣言・追加できない（`INVALID_REQUEST`）。
  * 理由：「子が残っている間は親を消させない」外部キー制約と、「時刻が来たら親を自動で消す」行の TTL は矛盾する。両方を許すと、子が残る親の行は期限を過ぎても永久に消えず、処理できない行の警告と期限の遅れの指標（`osmia_table_ttl_oldest_overdue_seconds`）が止まらなくなる。この矛盾を宣言の時点で断つ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。親と一緒に消したい子のテーブルは、`FOREIGN KEY` を付けず、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) で親を読む。親を消すのと同じトランザクションで子を `DELETE` するか、子の行が多い場合は、バックグラウンドの定期ジョブで子と親を順に `DELETE` する。
* **行より先に一部の値だけを消す場合：** 行を残したまま特定の値だけを行より先に消したい場合は、同じ主キーと行の `TTL` を持つ別テーブルに分けて [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（または廃止前の既定の非強制 `LINK`）で参照する（行の `TTL` で背景削除が確定した後は `NULL` として読まれる。期限から確定までは見えるため、厳密に隠すには `WHERE` で期限を絞る）。一度だけの消去や上書きであれば、[`START JOB UPDATE`](jobs.ja.md#バックグラウンドの-update-と-delete) を使う。

上の `usage_details` の期限の式は、`@<table><key>` では次のように書く。

```text
CREATE TABLE usage_details (
  workspace_id workspace_id,
  charge_id    UUID DEFAULT uuidv7(),
  occurred_at  TIMESTAMP,
  received_at  TIMESTAMP DEFAULT NOW(),
  endpoint     STRING,
  latency_ms   INT64,
  PRIMARY KEY (charge_id),
  INDEX (occurred_at),
  INDEX (received_at)
) TENANT KEY (workspace_id)
  SET ttl = workspace_id |> @workspaces<workspace_id> |> {(w) ->
    received_at + CASE
      WHEN w.history_overridden THEN w.custom_history_for
      ELSE w.plan_code |> @plans<plan_code>.history_for
    END
  };
```

### 実行と可視性の規則

* **バックグラウンドでの反映：** 期限を過ぎた行の削除は、担当するデータシャード（`TENANT` テーブルは各 Tenant Shard、`GLOBAL` および `SHARED` テーブルは Global Shard）のリーダーがバックグラウンドで塊に分けてトランザクションとして確定する。期限切れの直後に読み取り側で動的に隠すことはしない。索引・制約・スナップショットとの整合を単純に保つためであり、厳密に期限内の値だけを読むクエリは `WHERE` で絞り込む（例：`WHERE expires_at > NOW()`）。
* **期限の判定：** 期限を過ぎたかどうかは、[時刻](transactions.ja.md#時刻)の 4 で判定する（テストでは仮想時計が進んだ時刻を使う。[開発とテスト](operations.ja.md#開発とテスト)）。期限より前に削除することはない（`JB-5`）。
* **参照先を読む期限の直列化可能性：** 期限の式が [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（廃止前は `LINK`）で参照先（`SHARED` テーブルを含む）を読む場合も、行の削除は、その参照先の値を読んだ通常のトランザクションと同じく直列化可能に確定する（`TX-3`）。プランの `UPDATE` と並行して走った塊は、更新前と更新後のどちらか一方の値だけで判定される。
* **索引・制約の維持：**
  * 行の TTL による削除は、通常の `DELETE` と同じく、その行の索引エントリとユニーク制約エントリを同じトランザクションで削除する。
  * 他のトランザクションと競合した塊は、サーバーが自動でやり直す。
* **処理できない行：**
  * 期限の式の評価がエラーになる行（`VALUE_OUT_OF_RANGE` など）は、その行だけを処理せずに残す。
  * 処理しなかった事実は、監視指標（`osmia_table_ttl_skipped_rows_total`。`reason` は `"value_out_of_range"`、`"division_by_zero"`、`"invalid_value"`、`"not_null_violation"`、`"size_limit_exceeded"`）と `warn` ログ `table_ttl_row_skipped`（シャード・テーブル・理由の組ごとの発生期間に 1 回だけ、テーブル名と理由だけを記録し、主キーや列の値は書かない）で運用者に伝える。原因が解消されれば、その後の走査で処理される。
* **Fence 中のテナントとディスク空き不足時：** [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって遮断されているテナントの行は、処理できない行に数えずに `UNFENCE TENANT` まで処理を保留する。`DISK_FULL` の間は、単一行 tombstone の追記で予約作業領域を圧迫しないよう行の TTL は待機する（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。
* **古い版のバイト列の物理消去：** 行の TTL は単一行の `DELETE` として確定し、確定後の読み取りからは即座に消える。消した行のバイト列は、通常の `UPDATE` と `DELETE` と同じ上限時間のうちにデータディレクトリから消える（[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）。
* **スキーマ変更と観測：** 行の TTL は `ALTER TABLE` でオンラインに追加・変更・解除できる（[変更できるもの](schema-changes.ja.md#変更できるもの)）。宣言は [`system.tables`](system-views.ja.md#systemtables) で、進み具合は [監視指標](operations.ja.md#監視指標) で確認できる。

```sql
ALTER TABLE <テーブル> SET ttl = <timestamp式>;
ALTER TABLE <テーブル> SET ttl = NULL;
```

### 外部ストレージの実体を持つ行の扱い

[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（廃止前は `LINK`）で他のテーブルを読む行の `TTL` は、上の `usage_details` のように外部ストレージの実体を持たない行だけに使う。S3 などの外部ストレージに実体を持つ行では、削除と後始末イベントの発行をアプリが同じトランザクションで行う。

```sql
CREATE QUEUE delete_blob (
  workspace_id workspace_id,
  object_key   STRING
) TENANT KEY (workspace_id);

-- テナント横断で削除を遅らせるグローバル Queue（Global Shard）
CREATE QUEUE blob_gc_delete (
  prefix     Nullable(STRING),
  object_key Nullable(STRING),
  CHECK (
    (prefix IS NOT NULL AND object_key IS NULL)
    OR (prefix IS NULL AND object_key IS NOT NULL)
  )
);

-- テナント解約の仕事を受けるグローバル Queue（Global Shard）
CREATE QUEUE close_workspace (
  workspace_id workspace_id,
  prefix       STRING
);

-- プランに応じて寿命が変わる確定済みの行に、行の TTL は付けない
-- バケット名は行に持たせず、ワーカーの設定から読む
-- リトライ時も含めて予約のたびに新しい file_id を割り当て、object_key を再利用しない
CREATE TABLE attachments (
  workspace_id workspace_id,
  thread_id    thread_id,
  message_id   message_id,
  file_id      file_id,
  object_key   STRING,
  created_at   TIMESTAMP DEFAULT NOW(),
  confirmed_at Nullable(TIMESTAMP),
  PRIMARY KEY (thread_id, message_id, file_id),
  UNIQUE (object_key),
  LINK message (thread_id, message_id) TO messages,
  INDEX (created_at)
) TENANT KEY (workspace_id);
```

```sql
-- 1. 予約行を先に作り、同じトランザクションで未確定用の遅延削除イベントを予約する
--    object_key は <テナント ID>/<ファイル ID> の形にする（リトライ時も新しい file_id を割り当てる）
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  INSERT INTO attachments (thread_id, message_id, file_id, object_key)
    VALUES ($thread_id, $message_id, $file_id, $object_key);
  EMIT INTO delete_blob (object_key)
    VALUES ($object_key)
    VISIBLE AFTER 1h
    NAMED $object_key;
COMMIT;

-- ここでワーカー設定のバケットの object_key へアップロードする

-- 2. 確定のトランザクション（UPDATE と CANCEL の両ステップで変更件数 = 1 を assert し、
--    どちらか一方が 0 件ならトランザクション全体をロールバックする）
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  UPDATE attachments
    SET confirmed_at = NOW()
    WHERE thread_id = $thread_id
      AND message_id = $message_id
      AND file_id = $file_id
      AND confirmed_at IS NULL;
  CANCEL ON delete_blob NAMED $object_key;
COMMIT;

-- 3. 確定済み行の定期後始末（アプリの定期ジョブで DELETE と EMIT を 1 トランザクションにまとめる）
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  DELETE FROM attachments
    WHERE thread_id = $thread_id
      AND message_id = $message_id
      AND file_id = $file_id;
  EMIT INTO delete_blob (object_key)
    VALUES ($object_key);
COMMIT;

-- 4. delete_blob のワーカー
--    QUEUE の配信には stamp が付かないため、先に送信元シャードへ Query を送って stamp を得る
--    （CANCEL を使わない設計では、ここで attachments の行がまだ残っていないか確認する）
SELECT confirmed_at FROM attachments WHERE object_key = $object_key;

--    次に Global Shard へ after_stamp（上の Query の stamp）付きで VISIBLE AFTER 14d を積み、応答の stamp を控える
BEGIN;
  EMIT INTO blob_gc_delete (prefix, object_key)
    VALUES (NULL, $object_key)
    VISIBLE AFTER 14d;
COMMIT;

--    最後に送信元シャードで after_stamp（Global Shard の応答の stamp）付きで ACK する
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  ACK ON delete_blob $receipt;
COMMIT;

-- 5. blob_gc_delete のワーカー（テナントなしトランザクション）
--    ワーカー設定のバケットから prefix 配下の全オブジェクトの全版、または object_key の全版を消してから ACK する
BEGIN;
  ACK ON blob_gc_delete $receipt;
COMMIT;

-- 6. テナントの解約（Global Shard の close_workspace へ解約仕事を積む）
BEGIN;
  EMIT INTO close_workspace (workspace_id, prefix)
    VALUES ('019512ef-0000-7000-8000-000000000001', '019512ef-0000-7000-8000-000000000001/');
COMMIT;

--    close_workspace のワーカーは先にテナントシャードで PURGE TENANT を実行し、その stamp を控える
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  PURGE TENANT;
COMMIT;

--    次に Global Shard で after_stamp（PURGE TENANT の stamp）付きで遅延削除と ACK を 1 トランザクションで確定する
BEGIN;
  EMIT INTO blob_gc_delete (prefix, object_key)
    VALUES ('019512ef-0000-7000-8000-000000000001/', NULL)
    VISIBLE AFTER 14d;
  ACK ON close_workspace $receipt;
COMMIT;

-- 7. 復元後の照合（テナントなしトランザクション）
--    どの行も指していない実体を即座には消さず、VISIBLE AFTER 14d 付きで blob_gc_delete へ積む
BEGIN;
  EMIT INTO blob_gc_delete (prefix, object_key)
    VALUES (NULL, $object_key)
    VISIBLE AFTER 14d;
COMMIT;
```

* **未確定のアップロードの予約と取り消し：** アップロードの前に `confirmed_at` を `NULL` にして予約行を作り、同じトランザクションで `VISIBLE AFTER 1h NAMED <オブジェクトキー>` を付けた遅延削除イベントを `delete_blob` へ積む。アップロード完了後の確定トランザクションでは、`UPDATE` と `CANCEL ON delete_blob NAMED <オブジェクトキー>` を実行し、両方のステップで変更件数が `1` でなければロールバックする（または `delete_blob` のワーカーが実体を消す前に行の有無を確認する）。確定の `UPDATE` または `CANCEL` が `0` 件だった場合はすでに予約が切れているか削除ジョブが動き出しているため、アプリはそのアップロードを失敗として扱う。失敗したアップロードのやり直しを含め、予約のたびに必ず新しい `file_id` を割り当て、`object_key`（`<テナント ID>/<ファイル ID>`）を再利用しない。
* **`PURGE TENANT` との関係：** テナントの `delete_blob` Queue に未処理の予約イベントが残っている間、`FORCE` なしの `PURGE TENANT` は `TENANT_NOT_DRAINED` で拒否される。解約前に予約を取り消すか処理し終えてから実行するか、`PURGE TENANT FORCE` を使う（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。
* **プランに応じて寿命が変わる外部ファイル：** 確定済みの `attachments` 行には行の `TTL` を宣言しない。アプリの定期ジョブが期限切れの行を選び、1 つのトランザクションで `DELETE` と `EMIT INTO delete_blob` を実行する。`INSERT` 時に無条件の遅延削除を積まないのは、確定済みの行の実体を消したり、プラン変更後の期限切れ行の実体を取りこぼしたりするのを防ぐためである。
* **バケット名は行に持たない：** `attachments`、`delete_blob`、`blob_gc_delete`、`close_workspace` はバケット名を持たず、ワーカーが環境設定から読む。そのため、データベースのコピーを開発環境へ持ち込んでも本番バケットを指さない。
* **`--backup-retention` 以上の遅延削除と単一のグローバル Queue：** 実体は行の削除と同時に消さず、`--backup-retention`（既定は `14d`。[バックアップと復元](operations.ja.md#バックアップと復元)）以上待ってから消す。`QUEUE` の配信には `stamp` が付かないため、`delete_blob` のワーカーは先に送信元シャードへ `Query` を送って `stamp` を取得し、`after_stamp` 付きで Global Shard の `blob_gc_delete` へ `VISIBLE AFTER 14d` の仕事を直接積み、その応答の `stamp` を `after_stamp` に付けて送信元シャードの `ACK ON delete_blob` を確定する（テナント側の Queue に遅延を残さないため、`PURGE TENANT` を妨げない。[`stamp` と `after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp)）。`blob_gc_delete` のワーカーは、`prefix` が非 `NULL` ならその接頭辞配下のすべてのオブジェクトのすべての版を消し、そうでなければ `object_key` のすべての版を消してから `ACK` する。すでに消えている対象に対する削除は成功扱いとして `ACK` する。
* **解約時の削除：** 解約したテナント ID を再利用しない前提で、末尾に `/` を付けた接頭辞（`'019512ef-0000-7000-8000-000000000001/'`）を使う。`close_workspace` のワーカーは先にテナントシャードで `PURGE TENANT;` を確定してその `stamp` を受け取り、続けて Global Shard でその `stamp` を `after_stamp` に付けて `EMIT INTO blob_gc_delete ... VISIBLE AFTER 14d;` と `ACK ON close_workspace` を 1 トランザクションで確定する。途中の停止で `ACK` の前に落ちた場合は再配信時に空のテナントへ `PURGE TENANT;` を再実行して完了できるため、外部ストレージの実体だけが取り残されることを防げる。
* **復元後の照合：** `--backup-retention` の期間内の任意の時点へ復元しても、削除した行の実体は遅延の間残っているため、復元した行は実体を失わない。復元後は、外部ストレージの実体とデータベースの行を 1 回突き合わせ、どの行も指していない実体を即座には消さず、`VISIBLE AFTER 14d` 付きで `blob_gc_delete`（`prefix` に `NULL`、`object_key` にキー）へ積む。照合では、先に外部ストレージの実体を列挙し終えてからデータベースの行を読む。

## テーブルのデータを消す

`TRUNCATE TABLE` と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。テーブル自体の削除は、[削除](schema-changes.ja.md#削除)にある。
