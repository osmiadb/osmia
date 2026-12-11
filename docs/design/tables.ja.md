# テーブル

Table・Stream・Queue の関係および名前空間の規則は、[オブジェクトと名前空間](objects.ja.md)にある。列に使える型は[型](types.ja.md)に、オンラインでの変更と削除は[スキーマの変更](schema-changes.ja.md)にある。

## `CREATE TABLE`

```sql
CREATE TABLE [IF NOT EXISTS] <テーブル> (
  { <列の定義> | <制約の定義> | <リンクの定義> | <索引の定義> | TTL (<timestamp式>) }, ...
) [ TENANT KEY (<列>) | SHARED ];
```

| 要素・後置句 | 構文 |
| --- | --- |
| `<列の定義>` | `<列> <型> [ DEFAULT <式> \| AUTO_INCREMENT \| AS (<式>) STORED ] [ TTL (<timestamp式>) SET <式> ]` |
| `<制約の定義>` | `[CONSTRAINT <名前>] { PRIMARY KEY (<列>, ...) \| UNIQUE (<列>, ...) \| CHECK (<条件>) }` |
| `<リンクの定義>` | `LINK <リンク名> (<列>, ...) TO <テーブル> [ENFORCED]` |
| `<索引の定義>` | `INDEX (<列>)` |
| `TTL (<timestamp式>)` | 行の有効期限（1 つの通常テーブルにつき最大 1 つ。[通常テーブルの行の TTL と列の TTL](#通常テーブルの行の-ttl-と列の-ttl)） |
| `[ TENANT KEY (<列>) \| SHARED ]` | クラスタ上の配置と可視性スコープ（`TENANT KEY` は Tenant Shard 分割、`SHARED` は全テナント参照可能な共有マスタ、省略時は非公開の Global Shard） |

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

* DDL は、`CREATE ...`（ストアと更新モデルの種類）、`(...)`（1 パーティション内のタプル構造と行単位の規則：列・主キー・制約・リンク・索引・通常テーブルの行 `TTL`）、`)` 直後のスコープ句（配置・可視性スコープ `TENANT KEY` / `SHARED`）、および末尾の運用設定 `WITH (<項目> = <値>, ...)`（コンテナ全体の保持・容量ポリシー。通常テーブルは持たず、Append-Only テーブル・Stream・Queue が持つ）の 4 層に分離する。`(...)` の中に `TENANT KEY` や `SHARED` は書かず、`TENANT KEY` と `SHARED` の同時指定や重複指定、および通常テーブルでの閉じ括弧後の `TTL` や `WITH (...)` は文法上成立しない（`SQL_SYNTAX`）。列を参照して保存・評価される式（`AS (<式>) STORED`、`CHECK (<条件>)`、行の `TTL (<timestamp式>)`、列の `TTL (<timestamp式>) SET <式>`）は、すべて `(...)` の中で外側のかっこを必須とする形に統一する。
* 列は名前と型を持つ。列は既定で `NULL` を許さず、列の型（および列内の `Struct` のフィールドの型）に `Nullable(Array(T))` と `Nullable(Map(K, V))` は使えない（[NULL](types.ja.md#null)）。
* `DEFAULT <式>` で、挿入時に省略された場合の既定値を宣言できる。既定値には、定数式と `uuidv7()`、`uuidv4()`、`NOW()` を使える。同じ行の他の列は参照できない。
* 後置句 `TENANT KEY (<列>)` で、行をテナントに分けるテナントキーを宣言できる。規則は[宣言](tenants.ja.md#宣言)にある。
* 後置句 `SHARED` で、テナントを指定した `Query`（および `CROSS TENANT` クエリ）やトランザクションからも `SELECT` できる共有マスタテーブルを宣言できる。規則は[テナントなしのデータ](tenants.ja.md#テナントなしのデータ)にある。

## 主キー

* すべてのテーブルは、`PRIMARY KEY` を 1 つ持たなければならない。主キーのないテーブルは作れない。
* 主キーは、単一の列でも複数の列（複合主キー）でもよい。
* 主キーに使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。`Nullable` の列は使えない。
* `TENANT KEY` を宣言したテーブルでは、主キーはテナントごとに一意となる（[宣言](tenants.ja.md#宣言)）。
* 主キーの構成は、テーブルを作成した後に変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。
* 主キーの列の値自体は `UPDATE` で変更できる。ただし `TENANT KEY` の列は変更できない（[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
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
  * その名前の制約がすでにある場合は、名前の後に、空いている最も小さい 1 以上の数を付ける。例：`_email_key1`。
  * 付ける名前が名前の長さの上限を超える場合は、エラー（`INVALID_VALUE`）とする。`CONSTRAINT` で名前を付ければ、作れる。
  * 理由：プログラムは、エラーの `constraint` で分岐する。名前を前もって知れるようにするためである。長すぎる名前を切り詰めないのは、切り詰めた名前が別の制約と重なると、名前から制約を予想できなくなるためである。
* 主キーの違反は、エラー（`UNIQUE_VIOLATION`）とする。通常テーブルの主キーおよび `UNIQUE` 制約の違反は `metadata` に `constraint` を持つ（Append-Only テーブルの `DEDUP KEY` 違反は名前付き制約ではないため `constraint` を付けない。[エラー](api.ja.md#エラー)）。

### ユニーク制約

* `UNIQUE (<列>, ...)` で、列または列の組が一意であることを強制する。
* `CREATE UNIQUE INDEX` は持たない。一意性の強制は、`CREATE TABLE` または `ALTER TABLE` の `UNIQUE` 制約に一本化する（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* ユニーク制約に使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。
* `Nullable` の列を含む場合、複数の `NULL` は互いに異なるとみなし、重複として扱わない（[NULL](types.ja.md#null)）。
* `TENANT KEY` を宣言したテーブルでは、ユニーク制約はテナントごとに一意となる。
* 違反した場合はエラー（`UNIQUE_VIOLATION`）とする。

### `CHECK` 制約

* `CHECK (<条件>)` で、行が満たすべき条件を強制する。
* 条件に書けるのは、同じ行の列と決定論的な式だけとする。`NOW()`、`uuidv7()`、`uuidv4()` やサブクエリは使えない。
* 条件の評価結果が `FALSE` の場合に違反とする。`NULL` により評価結果が `UNKNOWN` となった場合は違反としない。違反した場合はエラー（`CHECK_VIOLATION`）とする。
* `STRING` などの業務上の長さの上限は、`CHECK (char_length(name) <= 255)` のように書く（[型の上限](limits.ja.md#型の上限)）。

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

* 要素 `LINK <リンク名> (<列>, ...) TO <テーブル> [ENFORCED]` は、平坦な 1 つ以上の通常列の上に、対象通常テーブルの主キーへの参照関係（リンク）を宣言する。指される行を親、指す行（またはイベント）を子と呼ぶ。独立した参照用の列型やタプル列は作らず、ID 型の区別は [`CREATE TYPE`](types.ja.md#名目型) で、読み取りパス導出（既定の `LINK`）と参照整合性の強制（`LINK ... ENFORCED`）は `LINK` の加算的な修飾で直交して表す。
  * **既定のリンク（`ENFORCED` なし、通常テーブル・Append-Only テーブル・Stream・Queue 共通）：** 対象通常テーブル（同じスコープの通常テーブル、または `SHARED` 共有マスタテーブル。ただし `SHARED` テーブルから非 `SHARED` の `GLOBAL` テーブルへのリンクは不可）への単方向の読み取りパスを宣言する。書き込み時・削除時の存在検査を行わず、読み取り時に `<別名>.<リンク名>` をたどったときだけ対象テーブルの主キーを引く（対象行が存在しない場合は未設定と同じく `NULL` に評価する。[リンクをたどる](expressions.ja.md#リンクをたどる)）。
  * **強制リンク（`LINK ... ENFORCED`、通常テーブルのみ）：** 同一合意シャード内の通常テーブルどうし（同一テナント型の `TENANT` テーブルどうし、`SHARED` テーブルどうし、`GLOBAL` テーブルどうし、および単一 Global Shard で共に合意される `GLOBAL` 通常テーブルから `SHARED` 通常テーブルへの参照）について、読み取りパスに加えて参照整合性を強制する。DB は書き込み時に指す行があること、および親の削除・主キー変更時に指している子が残っていないことを確かめる（[リンクの検査](#リンクの検査)）。リンク全体が主キーの前方一致でない強制リンクでは、構成列の明示的な `INDEX (<列>)` を必須とする（[リンクと索引](#リンクと索引)）。
* 文は `<別名>.<リンク名>` を起点に `.` や複数項目射影 `.(...)` で親をたどり（[リンクをたどる](expressions.ja.md#リンクをたどる)）、子の一覧は `ARRAY(<query>)`、0..1 件の関連行はスカラーサブクエリ `(<query>)` で読む（[入れ子の結果](expressions.ja.md#入れ子の結果)）。`SELECT *` および `<table>.*` の出力には列だけが含まれ、`<リンク名>` は含まれない。
* `<リンク名>` は、同じテーブル・Stream・Queue の列名（Stream と Queue では `_` 始まりのシステム列を含む）および他のリンク名と重なってはならない（[名前の一意性](objects.ja.md#名前の一意性)）。
* 複数のリンクが同じ列を共有できる。上の `tasks` では `project` と `milestone` が `project_id` を共有しており、タスクの `project_id` とマイルストーンの `project_id` が食い違う状態を構造で防げる（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。また、子・孫の多階層集約では `PRIMARY KEY (invoice_id, line_no, tax_code)` のように平坦な複合主キーの上に `LINK line (invoice_id, line_no) TO invoice_lines ENFORCED` を宣言することで、同じ親の下の兄弟行が物理的に連続して並び、`WHERE invoice_id = $invoice_id` のような祖先プレフィックス検索・削除も主キー前方一致だけで実行できる。
* テナントとシャードの規則は、[リンクとテナント](tenants.ja.md#リンクとテナント)にある。
* `CREATE TABLE`、`CREATE APPEND ONLY TABLE`、`CREATE STREAM`、`CREATE QUEUE`、`ALTER TABLE`、`ALTER STREAM`、`ALTER QUEUE` は、構成列と対象を確かめる。
  * 対象 `<テーブル>` は、すでにある**通常テーブル**か、その文が作る通常テーブル自身でなければならない。対象がない場合はエラー（`OBJECT_NOT_FOUND`）、主キーを持たない Append-Only テーブル・Stream・Queue などを指した場合はエラー（`INVALID_REQUEST`）とする。
  * 構成列 `(<列>, ...)` は、同じオブジェクトの互いに異なる通常列（1 列以上）であり、生成列（`AS (...) STORED`）や Stream・Queue のシステム列は指定できない（`INVALID_REQUEST`）。
  * 構成列の数と並びは、対象テーブルの `PRIMARY KEY` の列の数と並びに 1 対 1 で対応し、各構成列の `Nullable` を除いた型が対応する主キー列の型と一致しなければならない（型が違う場合は `TYPE_MISMATCH`、列数が違う場合は `INVALID_REQUEST`）。
* `CHECK` 制約、生成列、`DEFAULT`、および行・列の `TTL` の式は、他の行を読まないためリンクをたどれない。
* **すべての構成列が `Nullable` でない強制リンク（`LINK ... ENFORCED`）**だけで通常テーブルの間（自己参照を含む）に循環ができる定義は、エラー（`INVALID_REQUEST`）とする。最初の行をどの順でも挿入できないためである。構成列のうち 1 つ以上が `Nullable` であるリンク、または既定の非強制 `LINK`（`ENFORCED` なし）は循環を切る。上の `employees` の `LINK manager` がその例である。
* 1 つのテーブルに宣言できるリンクの数と、1 つのテーブルを指すリンクの数には上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。

### リンクの検査

以下の書き込み時・削除時の検査は、**強制リンク（`LINK ... ENFORCED`）にのみ適用**する（`ENFORCED` を付けない既定の `LINK` は書き込み・削除の検査を行わない）。

* **部分 `NULL` と存在強制：**
  * リンクの構成列のうち **1 つでも `NULL` があれば**、そのリンクは未設定とみなし、対象テーブルの存在検査を行わない。
  * リンクの構成列が **すべて非 `NULL` であれば**、その値の組を主キーに持つ行が対象テーブルに存在しなければならない。存在しない場合はエラー（`REFERENCE_VIOLATION`）とする。値を書く文は、`INSERT`、構成列の値を変える `UPDATE`、`ON CONFLICT DO UPDATE` である。`metadata` の `objectType`（`"TABLE"`）と `objectName`（`<名前空間>.<テーブル>`）はリンクを持つテーブルを、`link` は `<リンク名>` を示す（[エラー](api.ja.md#エラー)）。
* 行の `DELETE` と、行の主キーを変える `UPDATE` は、その行を指しているリンク（構成列がすべて非 `NULL` でその主キーと一致する行）がどのテーブルにも残っていないことを確かめる。残っている場合はエラー（`DEPENDENTS_EXIST`）とする。`objectType` は `"LINK"` であり、`objectName` は残っているリンクを `<名前空間>.<テーブル>.<リンク名>` で示す。
  * プログラムは、オブジェクトの削除と同じに扱う。指している子の行を先に消す（平坦な複合主キーを持つ多階層集約は、`WHERE root_id = $root_id` の主キー前方一致 `DELETE` で子の階層から順に消せる）。
* 検査は `RESTRICT` の 1 種類だけとする。`CASCADE`、`SET NULL`、およびコミットまで遅らせる検査は持たない。
  * 理由：`CASCADE` は文が名指ししない別テーブルの行を暗黙に書き換え、書き込み量と OCC の読取範囲がスキーマ変更だけで予測不能に膨らむ（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。どのテーブルをどの順で消すかはアプリケーションのトランザクションに明示する。テーブル間の依存関係はスキーマ宣言の `LINK` にすべて表れるため、アプリケーションや外部の静的検査ツールで削除順を検証できる。
* 検査は、[制約](#制約)と同じく、文ごとに、文が終わった時点の状態で行う。DML のジョブの塊ごとの検査と、1 つの文が複数の規則に違反する場合の規則も、制約と同じである。
  * 例：1 つの `DELETE` で、上司と、その上司を指す部下を、まとめて消せる。
  * 例：トランザクションは、親を、子より前の文で挿入し、子を、親より前の文で削除する。
* 検査が読むキーは、トランザクションの読んだ範囲に入る（[競合の条件](transactions.ja.md#競合の条件)）。そのため、親の削除と、その親を指す子の挿入を並行に実行すると、競合する。コミットした状態では、すべての非 `NULL` リンクが、実在する行を指す。
* 検査には、対象のテーブルの権限は要らない（[リンクと権限](security.ja.md#リンクと権限)）。

### リンクと索引

* リンクの宣言（既定の `LINK` および `LINK ... ENFORCED`）は、暗黙の自動索引を一切作らない。物理的な単一列ビットマップ索引は、すべて明示的な `INDEX (<列>)` によってのみ作成・削除される（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* **既定の非強制 `LINK` と索引：** 構成列への `INDEX (<列>)` は任意とする。選択リストで `<別名>.<リンク名>.<列>` や `.(...)` を引く読み取りは対象テーブルの `PRIMARY KEY` を使うため、子側の索引を必要としない。構成列やリンク先の条件（`WHERE t.<リンク>.<列> = ...`）で子テーブルを絞り込むクエリを高速化したい列にだけ `INDEX (<列>)` を宣言する（[索引の選び方](sql.ja.md#索引の選び方)）。
* **強制リンク（`LINK ... ENFORCED`）の索引条件：** 親の削除・主キー更新時の `DEPENDENTS_EXIST` 検査を全件走査なしで行うため、`CREATE TABLE` および `ALTER TABLE ... ADD LINK ... ENFORCED` は構成列が次のいずれかを満たすことを必須とし、満たさない場合はエラー（`INVALID_REQUEST`）とする。
  1. **リンク全体の主キー前方一致：** リンクの構成列リスト `(c_1, ..., c_k)` が、そのテーブル自身の `PRIMARY KEY` の先頭 `k` 列と順序まで一致している場合。主キーそのものを索引として使うため、追加の `INDEX (<列>)` は要らない（例：上の `milestones` の `LINK project (project_id) TO projects ENFORCED` や、孫テーブル `PRIMARY KEY (invoice_id, line_no, tax_code)` の `LINK line (invoice_id, line_no) TO invoice_lines ENFORCED`）。
  2. **各構成列の単一列ビットマップ索引：** リンクの構成列リストが自テーブルの `PRIMARY KEY` の前方一致でない場合、そのリンクの**すべての構成列**（単一列の `PRIMARY KEY` 列を除く。その列は `PRIMARY_KEY` をそのまま使う）それぞれに、明示的な単一列ビットマップ索引 `INDEX (<列>)`（[索引](#索引)）が宣言されていること（`CREATE TABLE` 内での `LINK ... ENFORCED` と `INDEX (<列>)` の記述順は問わない）。
     * 注意：たとえば `PRIMARY KEY (project_id, id)` のテーブルに `LINK milestone (project_id, milestone_no) TO milestones ENFORCED` を宣言する場合、リンク全体は主キーの前方一致ではないため、先頭列と重なる `project_id` にも `milestone_no` にも `INDEX` が要る。これにより、`milestones` の 1 行削除時の検査を 2 本のビットマップの交差だけで行える。
* 非主キー前方一致の `LINK ... ENFORCED` が必要としている列（単一列の `PRIMARY KEY` 列を除く）に対する `ALTER TABLE ... DROP INDEX (<列>)` は、エラー（`DEPENDENTS_EXIST`、`objectType` は `"LINK"`、`objectName` は `<名前空間>.<テーブル>.<リンク名>`）とする（[変更できるもの](schema-changes.ja.md#変更できるもの)）。先に該当する強制リンクを `DROP LINK` すれば（同じ `ExecuteCatalogTx` 内で `DROP LINK` の後に `DROP INDEX` を並べる場合を含む）削除でき、`DROP LINK` 自体は構成列の `INDEX (<列>)` を自動では消さない。

## 索引

索引は、`CREATE TABLE`（および `CREATE APPEND ONLY TABLE`）の要素 `INDEX (<列>)` で宣言する。既存のテーブルへの追加・削除・作り直しは、`ALTER TABLE` の `ADD INDEX (<列>)`、`DROP INDEX (<列>)`、`REBUILD INDEX (<列>)` で行う（[変更できるもの](schema-changes.ja.md#変更できるもの)）。独立した `CREATE INDEX`、`ALTER INDEX`、`DROP INDEX` 文は持たない（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。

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
* 通常テーブルの索引は、行ごとに DB が内部で付与する密な単調増加整数（Row ID。テーブルとテナントの組ごとに採番し、更新で変わらず、削除後に再利用しない。利用者からは見えない）に対する**ビットマップ索引**として保持する。値から `row_id` の集合を引く向きと、`row_id` から値を引く向きの 2 つを持ち、読み取り時に複数列の条件を集合演算（`AND`、`OR`、`NOT`）で結合し、`ORDER BY` の列の索引で並べ替える（[索引の選び方](sql.ja.md#索引の選び方)）。
* 1 つの列に宣言できる `INDEX (<列>)` は最大 1 つとする。同じ列への重複した `INDEX (<列>)`、および単一列の主キー列への `INDEX (<列>)` はエラー（`INVALID_REQUEST`）とする。複合主キーの各列、および単一列の主キー列を除く [`LINK`](#リンクと索引) の構成列には宣言できる。
* 索引に使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。索引の 1 つの値の大きさの上限（4 KiB）と 1 テーブルあたりの上限（一意制約と合わせて 64）は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
* 索引は、読み取りの速度だけを変え、読み取りの結果および文の受理・拒否を変えない。索引を使った読み取りは、使わない読み取りと同じ結果を返す。
* 使う索引は、文の字面とスキーマだけで決まる。統計情報にはよらない。索引を指定するヒント構文は持たない（[SQL のスコープ](sql.ja.md#sql-のスコープ)）。
* `Array(T)` の列に張った索引は、要素の値ごとにその要素を含む `row_id` のビットマップを持つ（multi-valued index）。`has`、`has_any`、`has_all` の絞り込みに使われ、他の列の条件ともビットマップ集合演算でそのまま結合する。
* 式に対する索引（式索引）と、`WHERE` 句で対象行を絞る部分索引は持たない。計算結果や特定の条件を満たす行だけに索引や一意性を適用したい場合は、[生成列](#生成列)を使う（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* 通常テーブルのビットマップ索引は、1 テナント・1 テーブルあたりおおむね **100 万行程度**までの業務テーブルを主な想定規模とする。1 テナントで数千万〜1 億行を超える履歴・時系列データには、[Append-Only テーブル](#append-only-テーブル)を使う。速度自体は約束せず、1 ページの走査量上限（`64 MiB`）と `system.statement_stats.max_scan_bytes` で観測・制御する。
* Append-Only テーブルに張る索引の規則（パート内転置ビットマップ索引）は、[Append-Only テーブル](#宣言と制約の規則)にある。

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
* 式に使えるのは、同じ行の他の通常列と、決定論的な関数だけとする。別の生成列の参照（連鎖）、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリは使えない。
* 生成列は主キー、`TENANT KEY`、`AUTO_INCREMENT`、`DEFAULT` には使えない。
* 生成列には索引とユニーク制約を張れる。JSON、`Struct`、`Map` の中の値や配列に索引を張る手段、および特定の条件を満たす行だけを一意にする手段として使う。

## 自動採番

* `AUTO_INCREMENT` を宣言した列は、挿入時に省略すると 1 から 1 ずつ増える値で採番する。
* 宣言できる型は `INT64`、`UINT64`、およびそれらを基底とする[名目型](types.ja.md#名目型)とする。`Nullable` の列には宣言できない。
* `TENANT KEY` を宣言したテーブルでは、テナントごとに 1 から採番する。宣言していないテーブルでは、テーブル全体で採番する。
* 値を明示して `INSERT` できる。明示された値が現在のカウンタ以上であれば、カウンタをその値へ進める（次の自動採番と衝突しないようにする）。
* `UPDATE` と、[upsert](sql.ja.md#upsert) の `DO UPDATE` も、書いた値が現在のカウンタ以上であれば、`INSERT` と同じくカウンタをその値へ進める。
* 明示した `NULL` は値であり、採番の要求ではない。列は `NULL` を許さないので、エラー（`NOT_NULL_VIOLATION`）とする。
* 欠番が生じることがある。番号に穴が空かないことは保証しない。
* 番号は、`INSERT` を実行した時点で決まる。コミットのときではない。そのため、同じトランザクションの後の文から、その番号を使える。
* 番号は、採番した順に大きくなる。コミットした順とは、一致しないことがある。番号の大きい行が、番号の小さい行より先にコミットされることがある。
* そのため、「前回読んだ番号より大きい行を読む」という方法で行を追いかけると、行を読み落とすことがある。追加された行を、もれなく順に処理する場合は、同じトランザクションで `EMIT` し、Consumer または Queue で受け取る（[Stream](streams.ja.md)、[Queue](queues.ja.md)）。
* 一括トランザクションをサーバーがやり直した場合は、やり直すたびに採番し直す。前の試行の番号は、欠番になる。
* 同じトランザクションの中で直前に挿入した値を取得するには、[`last_insert_value()`](expressions.ja.md#直前の挿入値の取得)を使う。
* 現在のカウンタ値は [`system.auto_increments`](system-views.ja.md#systemauto_increments) で参照でき、削除された末尾の行の分を含めてカウンタを明示的に先へ進めるには次の文を使う（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import) が採番位置を復元するときにも使う）。

```sql
SET AUTO_INCREMENT ON <テーブル> (<列>) = <式>;
```

```sql
SET AUTO_INCREMENT ON invoices (id) = 1050;
```

  * `<テーブル>` は通常テーブル、`<列>` は `AUTO_INCREMENT` を宣言した列でなければならず、満たさない場合はエラー（`INVALID_REQUEST`）とする。`TENANT KEY` を宣言したテーブルではテナント ID を指定したトランザクションでそのテナントのカウンタを進め、非テナントテーブル（`GLOBAL` および `SHARED`）ではテナント ID を指定しないトランザクション（Global Shard）で進める（必要な権限は対象テーブルの `INSERT` 権限とする）。
  * `<式>` は `<列>` と同じ型（`INT64`、`UINT64`、またはそれらを基底とする名目型）の式とする。`NULL` が渡った場合は `INVALID_VALUE`、負の値が渡った場合は `VALUE_OUT_OF_RANGE` とする。`<式>` の値が現在のカウンタより大きいときだけカウンタをその値へ進め（同じトランザクションの後続の `INSERT` からはその次の値以降が採番され、コミットで永続化する）、`0` 以上かつ現在のカウンタ以下のときは現在のカウンタを戻さずにそのまま保つ。

## 通常テーブルの行の TTL と列の TTL

通常テーブルでは、期限を過ぎた行を自動で削除する**行の TTL**と、行を残したまま特定の列の値だけを明示的な置換値で上書きする**列の TTL**を宣言できる。セッションや一時トークンの期限切れ削除、および注文や監査の行を残したまま住所・IP アドレスなどの個人情報だけを一定期間後に消去する用途に使う。

```sql
CREATE TABLE sessions (
  tenant_id  tenant_id,
  id         UUID DEFAULT uuidv7(),
  expires_at TIMESTAMP,
  ...
  PRIMARY KEY (id),
  TTL (expires_at)
) TENANT KEY (tenant_id);
```

```sql
-- 列の TTL の宣言例（CREATE TABLE の列定義）
address STRING           TTL (shipped_at + INTERVAL '90 days') SET ''
memo    Nullable(STRING) TTL (created_at + INTERVAL '30 days') SET NULL
tags    Array(STRING)    TTL (created_at + INTERVAL '30 days') SET ARRAY[]
```

### 宣言の規則

* **期限の式（`TTL (<timestamp式>)`）：**
  * 行の TTL と列の TTL のどちらにも、外側のかっこ `(...)` を必須とし、同じ行の通常列と決定論的な式だけを書ける。生成列、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリ、リンクをたどるパスは書けない（`INVALID_REQUEST`）。
  * 式の型は `TIMESTAMP`、`TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)、またはそれらの `Nullable` でなければならない（それ以外の型は `TYPE_MISMATCH`）。
  * 評価結果が `NULL` の行または列は、期限切れにならない。たとえば `shipped_at` が `NULL` の間は `shipped_at + INTERVAL '90 days'` が `NULL` になり、上書きされない。
  * 1 つの通常テーブルに宣言できる行の `TTL (<timestamp式>)` は最大 1 つとし（2 つ以上書いた場合は `INVALID_REQUEST`）、行の TTL と複数の列の TTL を同時に宣言できる。
* **列の TTL の置換値（`SET <式>`）：**
  * 置換値には、その列の型に一致する定数式を書く。列参照、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリは書けない（`INVALID_REQUEST`）。型が合わない場合は `TYPE_MISMATCH` とする。
  * `Nullable` でない列に `SET NULL` は書けない（`TYPE_MISMATCH`）。
  * 暗黙のゼロ値や `DEFAULT` を流用せず、必ず `SET <式>` で明示する。`DATE` や `UUID` などの型で意図しない値に置き換わるのを防ぎ、`INSERT` 時に省略を許さない列にも列の TTL を宣言できるようにするためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* **列の TTL を宣言できない列：**
  * 主キーの列、`TENANT KEY` の列、`AUTO_INCREMENT` の列、生成列（`AS (...) STORED`）、および強制リンク（[`LINK ... ENFORCED`](#リンク)）の構成列のうち `Nullable` でない列には宣言できない（`INVALID_REQUEST`）。強制リンクの構成列のうち `Nullable` の列には `SET NULL` だけを書ける（期限切れ時にリンクを未設定にする。`ENFORCED` を付けない既定の `LINK` の構成列には存在強制がないため任意の定数置換値を宣言できる）。
  * `UNIQUE` 制約に含まれる列には `SET NULL` だけを書ける。`NULL` 以外の定数では 2 行目の期限切れで必ず重複するため、宣言の時点でエラー（`INVALID_REQUEST`）とする。
  * その列だけを参照する `CHECK` 制約があり、置換値で必ず `FALSE` になる場合は、宣言の時点でエラー（`INVALID_REQUEST`）とする。

### 実行と可視性の規則

* **バックグラウンドでの反映：** 期限を過ぎた行の削除と列の上書きは、担当するデータシャード（`TENANT` テーブルは各 Tenant Shard、`GLOBAL` および `SHARED` テーブルは Global Shard）のリーダーがバックグラウンドで塊に分けてトランザクションとして確定する。期限切れの直後に読み取り側で動的に隠すことはしない。索引・制約・スナップショットとの整合を単純に保つためであり、厳密に期限内の値だけを読むクエリは `WHERE` で絞り込む。
* **期限の判定：** 期限を過ぎたかどうかは、リーダーの時刻で判定する（テストでは仮想時計が進んだ時刻を使う。[開発とテスト](operations.ja.md#開発とテスト)）。期限より前に削除または上書きすることはない（`JB-5`）。
* **行の TTL と列の TTL が重なった場合：** 同じ行で行の TTL も期限切れになっている場合は、列の上書きではなく行ごと削除する。
* **索引・生成列・制約の維持：**
  * 行の TTL による削除は、通常の `DELETE` と同じく、その行の索引エントリとユニーク制約エントリを同じトランザクションで削除する。
  * 列の TTL による上書きは、通常の `UPDATE` と同じく、その列を参照する生成列を再計算し、関連する索引とユニーク制約を同じトランザクションで更新する。
  * すでに列の値が置換値と等しく、参照する生成列も一致している行は、再度上書きしない。
  * 他のトランザクションと競合した塊は、サーバーが自動でやり直す。
* **リンクの順序と処理できない行：**
  * 行の TTL ワーカーは、テーブル間の [`LINK`](#リンク) の依存グラフ（DAG）に従い、参照元（子）から参照先（親）の順でテーブルを処理する。また、自己参照リンクを持つテーブルでは、同じ塊の中で同時に期限切れになっている行どうしの参照を一括で検査してまとめて削除する。これにより、同時に期限切れになった親子や自己参照木の行で不要なスキップ警告が出ない。
  * それでも期限切れでない行や別テーブルのリンクがまだ指している行（`DEPENDENTS_EXIST`）、および列の TTL で上書きした後の行が複数列にまたがる `CHECK` 制約や生成列の `UNIQUE` 制約に違反する場合（`CHECK_VIOLATION`、`UNIQUE_VIOLATION`）は、制約を破らないためその行をスキップする。
  * スキップした事実は、監視指標（`osmia_table_ttl_skipped_rows_total`）と `warn` ログ（テーブル名と理由だけを記録し、主キーや列の値は書かない）で運用者に伝える。原因が解消されれば、その後の走査で処理される。
* **Fence 中のテナントとディスク空き不足時・領域回収：** [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって遮断されているテナントの行は、スキップ警告や `osmia_table_ttl_skipped_rows_total` に数えずに `UNFENCE TENANT` まで処理を保留する。`DISK_FULL` の間も、行の TTL による削除は容量を空ける操作として継続する。列の TTL による上書きは `DISK_FULL` の間は待機する。削除または上書きされた古い値がディスク・WAL・バックアップから消える上限は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)に従う。
* **スキーマ変更と観測：** 行の TTL と列の TTL は `ALTER TABLE` でオンラインに追加・変更・解除できる（[変更できるもの](schema-changes.ja.md#変更できるもの)）。宣言は [`system.tables`](system-views.ja.md#systemtables) と [`system.columns`](system-views.ja.md#systemcolumns) で、進み具合は [監視指標](operations.ja.md#監視指標) で確認できる。

## Append-Only テーブル

Append-Only テーブルは、売上明細、課金イベント、監査ログ、配信履歴、Wide Events のような「過去に起きた確定事実」を型付きのまま追記専用で保存し、時間範囲の絞り込みと集計を高速に行うためのテーブルである。物理構造は [列指向ストレージ](columnar-storage.ja.md) に置く。

```sql
CREATE APPEND ONLY TABLE [IF NOT EXISTS] <テーブル> (
  { <列の定義>
  | TIME KEY (<列>)
  | DEDUP KEY (<列>, ...)
  | SUBJECT KEY (<列>)
  | <CHECK 制約>
  | LINK <リンク名> (<列>, ...) TO <テーブル>
  | INDEX (<列>) }, ...
) [ TENANT KEY (<列>) ] [ WITH (max_age = <値>) ];

ALTER TABLE <テーブル> SET (max_age = <値>);
PURGE SUBJECT <式> FROM <テーブル>;
```

```sql
CREATE APPEND ONLY TABLE order_facts (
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

* `CREATE APPEND ONLY TABLE` は、**`TIME KEY (<列>)` をちょうど 1 つ必須**とする。
  * `TIME KEY` に指定できる列は `TIMESTAMP`（または `TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)）で `Nullable` でない 1 列に限る。生成列は指定できない。
  * `TIME KEY` は時間パーティションの分割軸、シャード内のテナントごとの物理ソート順 `(time_key, _seq)`、時間範囲プルーニング、および[ページング](api.ja.md#ページング)の基準となる。ページングで補う一意なキーは、コミット順の内部連番 `_seq` である。キーの順に読める `ORDER BY` は、`TIME KEY` の列だけのものである（[書き込み・スナップショット・併合](columnar-storage.ja.md#書き込みスナップショット併合)）。
* `PRIMARY KEY`、`UNIQUE` 制約、`AUTO_INCREMENT` は持たない（指定した場合は `INVALID_REQUEST`）。後置句の `SHARED` は文法上書けない（`SQL_SYNTAX`）。
* **`DEDUP KEY (<列>, ...)`（任意、最大 1 つ）：** 外部 Webhook やテレメトリの再送バッチに対する、事象日単位の重複排除キーを宣言する。
  * 指定できる列は、`BOOL`（および `BOOL` を基底とする名目型）・`TIME KEY` の列・`TENANT KEY` の列を除く、`Nullable` でない比較可能なスカラー型（名目型を含む）の列とする（違反および重複列の指定は `INVALID_REQUEST`、列数の上限 16 の超過は `INVALID_VALUE`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。生成列も非 `Nullable` の比較可能スカラー型であれば指定できる。
  * **事象日スコープの一意性：** 同じテナント（非テナントテーブルでは Global Shard）かつ **`TIME KEY` の列の値が属する同一 UTC 暦日（`00:00:00Z`〜`23:59:59.999999Z`）** の中で、`DEDUP KEY` のすべての列の値の組が一意であることを保証する。コミット時刻（壁時計）には依存しないため、[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import) で異なる事象日の同一キー行を一括再投入しても衝突しない。
  * 深夜 `00:00:00Z` をまたぐ再送でも重複排除を働かせるには、`TIME KEY` の列に `DEFAULT NOW()` ではなく事象発生時の固定タイムスタンプを渡す。
* **`SUBJECT KEY (<列>)`（任意、最大 1 つ）：** 契約テナントを維持したまま特定のエンドユーザー（個人・被験者）の事実データだけを [`PURGE SUBJECT`](#操作の規則) で消去するための対象列を宣言する。
  * 指定できる列は、`BOOL`（および `BOOL` を基底とする名目型）・`TIME KEY` の列・`TENANT KEY` の列を除く、`Nullable` でない比較可能なスカラー型（名目型を含む）の 1 列に限る（違反は `INVALID_REQUEST`）。
* **リンク（`LINK <リンク名> (<列>, ...) TO <テーブル>`）：** 同じテナント型の通常テーブル（非テナント表では Global Shard の `GLOBAL` 通常テーブル）および `SHARED` 通常テーブルに対して既定の非強制 [`LINK`](#リンク) を宣言でき、`<別名>.<リンク名>.<列>` や `<別名>.<リンク名>.(...)` のパス記法（対象行が削除済みなら `NULL`）を通常テーブルとまったく同じ形で使える（[リンクをたどる](expressions.ja.md#リンクをたどる)）。`ENFORCED` は指定できない（指定した場合はエラー `INVALID_REQUEST`。Append-Only テーブルの行は `max_age`・`TRUNCATE`・`PURGE` でしか消えないため、強制リンクを持つと親の通常テーブル行の削除を止め続けるためである）。主キーを持たないため、リンクの対象（`TO` の側）にはならない。
* **索引（`INDEX (<列>)`）：** 通常テーブルと同じ `INDEX (<列>)`（既存テーブルへは `ALTER TABLE ... ADD INDEX (<列>) IN BACKGROUND` / `DROP INDEX (<列>)`）で、`.cpart` ごとの**パート内転置ビットマップ索引**（辞書＋パート内行オフセット `0 .. total_rows - 1` の Roaring Bitmap）を張れる（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[パーティションとファイル構造](columnar-storage.ja.md#パーティションとファイル構造)）。
  * 索引に指定できる型は、`BOOL`（および `BOOL` を基底とする名目型）を除く比較可能なスカラー型（名目型を含む）、およびそれを要素とする `Array(T)`（multi-valued index）とする。`JSON`、`Struct`、`Map`、および `TIME KEY` の列には張れない（指定した場合は `INVALID_REQUEST`）。
  * この索引は、スカラー列への `=`・`IS NOT DISTINCT FROM`・`IN (<式>, ...)`・`IN (<query>)`・`IS NULL`・`has(<配列式>, <列>)`・範囲比較（`<`、`<=`、`>`、`>=`、`BETWEEN`）、`Array(T)` 列への `has`・`has_any`・`has_all`、および複数索引列の `AND`・`OR`・`NOT` 結合（[`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) で有効になった項を含む）によるパート内行オフセットの絞り込み（遅延実体化）に使い、`ORDER BY` の並べ替えには使われない。読み取りの結果および競合の条件（`(tenant_id, time_key の範囲)`）は変えない。
  * 1 テーブルあたりの索引数の上限は通常テーブルと同じく 64 とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* `TENANT KEY (<列>)`、`DEFAULT <式>`、`CHECK (<条件>)`、`AS (<式>) STORED` は通常テーブルと同じ規則で宣言できる。
* **`WITH (max_age = <値>)`（保持期間、任意、既定値 `NULL`）：** `TIME KEY` の列を基準にデータを保持する期間を、`WITH` 設定項目（[DDL の設定項目の書き方](schema-changes.ja.md#ddl-の設定項目の書き方)）として宣言する。省略時または `max_age = NULL` のときは自動削除しない。
  * 非 `NULL` の `<値>` は、`INTERVAL` のリテラルと同じ書式の文字列リテラルで、**`'1 day'`（`86,400` 秒）の正の整数倍**（`'1 day'`、`'180 days'` など。[設定値の範囲](limits.ja.md#設定値の範囲)）でなければならない。日未満や端数を含む期間（`'12 hours'`、`'36 hours'`、`'7 days 12 hours'` など）、`0`、または負の値はエラー（`INVALID_VALUE`）とする。
  * Append-Only テーブルは `TIME KEY` の UTC 暦日単位で不変 `.cpart` を分割・一括回収する列指向ストアであり、行ごとの任意の時刻式による削除も列の上書きも行わないため、行の `TTL (<timestamp式>)`、列の `TTL (<timestamp式>) SET <式>`、および `ALTER TABLE ... SET TTL` / `DROP TTL` は持たない（指定した場合はエラー `INVALID_REQUEST`。[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
  * `TIME KEY` の値が保持期限を過ぎたデータは UTC 暦日単位でバックグラウンド自動削除し、多日併合済みの `.cpart` で先頭日だけが保持期限を過ぎた場合は論理期限下限の更新と 24 時間以内の先頭日トリミング書き直しを行う（[保持期限と範囲の削除](columnar-storage.ja.md#保持期限と範囲の削除)）。UTC 暦日単位の削除であるため、期限到達から最大 24 時間は行が残って読み取りからも見える。厳密に直近 N 日だけを読み取る場合は `WHERE` 条件で絞り込む。
* `APPEND ONLY` の有無、`TENANT KEY`、`TIME KEY`、`DEDUP KEY`、および `SUBJECT KEY` は作成後に変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。`max_age` は `ALTER TABLE <テーブル> SET (max_age = <値>)`（無期限化は `SET (max_age = NULL)`）でオンライン変更できる。
* Append-Only テーブルの 1 行の大きさの上限は **1 MiB** とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。添付ファイルのような大きな値は通常テーブルに保存し、その参照 ID を入れる。

### 操作の規則

* **`INSERT`（`VALUES`、`INSERT ... SELECT`、`ON CONFLICT DO NOTHING`、`RETURNING`）および構造化 `AppendBatch`：** 通常テーブルの更新や `EMIT` と同じトランザクションで原子的に確定できる（同一シャード内）。
  * `DEDUP KEY` を宣言したテーブルでは、重複時に `INSERT`（`ON CONFLICT` なし）と `AppendBatch`（`on_conflict = ON_CONFLICT_ERROR`、既定）は `UNIQUE_VIOLATION` を返し、`INSERT ... ON CONFLICT [ (<dedup列>, ...) ] DO NOTHING` と `AppendBatch`（`on_conflict = ON_CONFLICT_DO_NOTHING`）は既存行および同一文・同一バッチ内の 2 回目以降の重複行をスキップして実際に追記された行数だけを返す（[upsert](sql.ja.md#upsert)、[設計方針](api.ja.md#設計方針)）。`DEDUP KEY` のない Append-Only テーブルへの `ON CONFLICT`、および Append-Only テーブルへの `ON CONFLICT ... DO UPDATE` はエラー（`INVALID_REQUEST`）とする。
* **バックグラウンドの `INSERT ... SELECT IN BACKGROUND`：** 通常テーブルまたは別の Append-Only テーブルから Append-Only テーブルへ、または Append-Only テーブルから通常テーブルへ塊に分けて写せる（[バックグラウンドの `INSERT ... SELECT`](jobs.ja.md#バックグラウンドの-insert--select)）。
* **`UPDATE`、`DELETE`（`IN BACKGROUND` を含む）：** 禁止する（`INVALID_REQUEST`）。
* **`PURGE SUBJECT <式> FROM <テーブル>`：** `SUBJECT KEY` を宣言した Append-Only テーブルから、指定した被験者の行を消去する（未宣言または通常テーブルは `INVALID_REQUEST`）。
  * `<式>` は `SUBJECT KEY` の列と同じ型の式とし（[パラメータと型推論](expressions.ja.md#パラメータと型推論)）、評価結果が `NULL` の場合はエラー（`INVALID_VALUE`）とする。
  * `TENANT KEY` を宣言したテーブルではリクエストの `tenant` を指定したトランザクションからのみ実行でき、非テナントテーブルでは `tenant` を指定しないトランザクション（Global Shard）からのみ実行できる（違反は `INVALID_REQUEST`）。返す件数（`count`）は `0` とする。
  * コミット時点で、それまでに確定していた該当被験者の行および同じトランザクションで先に追記していた未コミットの該当行は読み取りから即座に除外され、同じトランザクションの後続の文（および構造化 `AppendBatch`）や後のトランザクションが追記する行は残る。物理ファイルと Tombstone のバイト列は上限時間（24 時間）以内にディスクから消去する（[保持期限と範囲の削除](columnar-storage.ja.md#保持期限と範囲の削除)、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）。
  * 必要な権限は対象テーブルの `PURGE` 権限（`TENANT KEY` テーブルではそのテナント型の `ANY TENANT` も必要）とし、テナントに縛られた JWT からの実行は常に `PERMISSION_DENIED` で拒否する（[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。ノードが `DISK_FULL` の間は `DISK_FULL` で拒否し、シャードの未回収 Subject Tombstone が上限に達している間は `SERVER_BUSY` を返す（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **`TRUNCATE TABLE` および `PURGE TENANT`：** 通常テーブルと同じく使える。コミット時点で読み取りから即座に見えなくなり、物理ファイルは上限時間内にディスクから消去する（[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）。
* **競合判定（OCC）：** `DEDUP KEY` を持たないテーブルへの `INSERT` と構造化 `AppendBatch` は読んだ範囲を持たず、他の並行追記と競合しない。`DEDUP KEY` を持つテーブルへの追記、`PURGE SUBJECT`、およびトランザクション内の `SELECT` の競合範囲は [競合の条件](transactions.ja.md#競合の条件) にある。

### 指す行の列で集計する

```sql
CREATE TABLE products (
  tenant_id tenant_id,
  id        UUID DEFAULT uuidv7(),
  name      STRING,
  category  STRING,
  PRIMARY KEY (id)
) TENANT KEY (tenant_id);

CREATE APPEND ONLY TABLE sale_facts (
  tenant_id   tenant_id,
  occurred_at TIMESTAMP DEFAULT NOW(),
  product_id  UUID,
  amount      DECIMAL(12, 2),
  TIME KEY (occurred_at),
  LINK product (product_id) TO products
) TENANT KEY (tenant_id);

WITH by_product AS (
  SELECT f.product_id, f.product.category AS category, sum(f.amount) AS amount
  FROM sale_facts AS f
  WHERE f.occurred_at >= $since
  GROUP BY f.product_id
)
SELECT b.category, sum(b.amount) AS revenue
FROM by_product AS b
WHERE b.category IS NOT NULL
GROUP BY b.category
ORDER BY revenue DESC;
```

* 例は、売上の事実を、リンク `product` が指す商品の分類ごとに合計する。`GROUP BY f.product_id` にリンクの構成列が含まれているため、`f.product.category` はグループ（商品）ごとに 1 回だけ読まれ、事実の行ごとには読まない（[リンクをたどる](expressions.ja.md#リンクをたどる)）。
* `WHERE b.category IS NOT NULL` は、もう存在しない商品の事実を除く。除かなければ、それらの合計は、分類が `NULL` の 1 行になる。
* 読む値は、文を実行した時点の分類である。事実が起きた時点の分類が要る場合は、上の `order_facts` の `category` のように、事実の行に入れる。
* 監査ログや履歴の一覧で、個人情報を通常テーブル側に分離したまま複数の属性（氏名・メールアドレスなど）をまとめて引くには、2 列以上のスカラーサブクエリ `(SELECT u.name, u.email FROM users AS u WHERE u.id = f.actor_id)`（結果は `Nullable(Struct(...))`、対象ユーザーが削除済みなら `NULL`。[入れ子の結果](expressions.ja.md#入れ子の結果)）を選択リストに書く。`LIMIT` や 1 ページ分の出力行が確定した後に対象キーの昇順でまとめて前方マルチシークされる（[索引の選び方](sql.ja.md#索引の選び方)）。

## テーブルのデータを消す

`TRUNCATE TABLE` と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。テーブル自体の削除は、[削除](schema-changes.ja.md#削除)にある。
