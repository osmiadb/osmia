# テーブル

Table・Stream・Queue・Schedule の関係および名前空間の規則は、[オブジェクトと名前空間](objects.ja.md)にある。列に使える型は[型](types.ja.md)に、オンラインでの変更と削除は[スキーマの変更](schema-changes.ja.md)にある。

## `CREATE TABLE`

```sql
CREATE TABLE [IF NOT EXISTS] <テーブル> (
  { <列の定義> | <制約の定義> | <リンクの定義> | <索引の定義> | <削除フック> }, ...
) [ TENANT KEY (<列>) | SHARED ] [ SET ttl = <timestamp式> ];
```

| 要素・後置句 | 構文 |
| --- | --- |
| `<列の定義>` | `<列> <型> [ DEFAULT <式> \| AUTO_INCREMENT \| AS (<式>) STORED ] [ TTL (<timestamp式>) SET <式> ]` |
| `<制約の定義>` | `[CONSTRAINT <名前>] { PRIMARY KEY (<列>, ...) \| UNIQUE (<列>, ...) \| CHECK (<条件>) }` |
| `<リンクの定義>` | `LINK <リンク名> (<列>, ...) TO <テーブル> [(<列>, ...)] [ENFORCED]` |
| `<索引の定義>` | `INDEX (<列>)` |
| `<削除フック>` | `ON DELETE [<名前>] EMIT INTO <queue_or_stream> [ (<宛先列>, ...) VALUES (<式>, ...) ] [ ORDERING KEY (<式>) ] [ HEADERS (<式>) ] [ WHERE (<条件>) ]`（[行の削除で発行するイベント](#行の削除で発行するイベントon-delete-emit-into)） |
| `[ TENANT KEY (<列>) \| SHARED ]` | クラスタ上の配置と可視性スコープ（`TENANT KEY` は Tenant Shard 分割、`SHARED` は全テナント参照可能な共有マスタ、省略時は非公開の Global Shard） |
| `SET ttl = <timestamp式>` | 行の有効期限（[行の TTL と列の TTL](#行の-ttl-と列の-ttl)） |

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

* DDL は、`(...)` 内の構造要素（列・主キー・制約・リンク・索引・列の `TTL`・削除フック）、`)` 直後のスコープ句（`TENANT KEY` / `SHARED`）、および括弧なしの末尾設定句 `SET <項目> = <値>, ...`（テーブルでは `SET ttl = <timestamp式>`。Stream・Queue・Consumer・Schedule・トークン・トークン発行元でも同じ 3 層構造を使う）に分離する。`(...)` の中に `TENANT KEY`、`SHARED`、または行の `TTL (...)` は書かず、`TENANT KEY` と `SHARED` の同時指定や重複指定、および `WITH (...)` は文法上成立しない（`SQL_SYNTAX`）。列を参照して保存・評価される式（`AS (<式>) STORED`、`CHECK (<条件>)`、列の `TTL (<timestamp式>) SET <式>`、削除フックの `ORDERING KEY (<式>)`・`HEADERS (<式>)`・`WHERE (<条件>)`）は、すべて外側のかっこを必須とする形に統一する。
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
  * その名前の制約がすでにある場合は、名前の後に、空いている最も小さい 1 以上の数を付ける。例：`_email_key1`。
  * 付ける名前が名前の長さの上限を超える場合は、エラー（`INVALID_VALUE`）とする。`CONSTRAINT` で名前を付ければ、作れる。
  * 理由：プログラムは、エラーの `constraint` で分岐する。名前を前もって知れるようにするためである。長すぎる名前を切り詰めないのは、切り詰めた名前が別の制約と重なると、名前から制約を予想できなくなるためである。
* 主キーの違反は、エラー（`UNIQUE_VIOLATION`）とする。主キーおよび `UNIQUE` 制約の違反は `metadata` に常に `constraint` を持つ（[エラー](api.ja.md#エラー)）。

### ユニーク制約

* `UNIQUE (<列>, ...)` で、列または列の組が一意であることを強制する。
* `CREATE UNIQUE INDEX` は持たない。一意性の強制は、`CREATE TABLE` または `ALTER TABLE` の `UNIQUE` 制約に一本化する（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* ユニーク制約に使える型は、[型の一覧と能力](types.ja.md#型の一覧と能力)に従う。
* `Nullable` の列を含む場合、複数の `NULL` は互いに異なるとみなし、重複として扱わない（[NULL](types.ja.md#null)）。
* `TENANT KEY` を宣言したテーブルでは、ユニーク制約はテナントごとに一意となる。
* 1 つのテーブルの 2 つのユニーク制約は、同じ列の組（列の順は問わない）を持てない。持たせる場合はエラー（`INVALID_REQUEST`）とする。リンクが列の組で指すユニーク制約を 1 つに決めるためである（[リンク](#リンク)）。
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
* `CHECK` 制約、生成列、`DEFAULT`、および列の `TTL` の置換値は、他の行を読まないためリンクをたどれない。行と列の `TTL` の期限の式だけは、リンクをたどれる（[宣言の規則](#宣言の規則)）。
* **すべての構成列が `Nullable` でない強制リンク（`LINK ... ENFORCED`）**だけでテーブルの間（自己参照を含む）に循環ができる定義は、エラー（`INVALID_REQUEST`）とする。最初の行をどの順でも挿入できないためである。この規則は、ユニーク制約を指すリンクにも当てはまる。構成列のうち 1 つ以上が `Nullable` であるリンク、または既定の非強制 `LINK`（`ENFORCED` なし）は循環を切る。上の `employees` の `LINK manager` がその例である。
* 1 つのオブジェクトに宣言できるリンクの数と、1 つのテーブルを指すリンクの数には上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。

### リンクの検査

以下の書き込み時・削除時の検査は、**強制リンク（`LINK ... ENFORCED`）にのみ適用**する（`ENFORCED` を付けない既定の `LINK` は書き込み・削除の検査を行わない）。

* **部分 `NULL` と存在強制：**
  * リンクの構成列のうち **1 つでも `NULL` があれば**、そのリンクは未設定とみなし、対象テーブルの存在検査を行わない。
  * リンクの構成列が **すべて非 `NULL` であれば**、その値の組をリンクが指すキー（主キーまたはユニーク制約）の列に持つ行が対象テーブルに存在しなければならない。存在しない場合はエラー（`REFERENCE_VIOLATION`）とする。値を書く文は、`INSERT`、構成列の値を変える `UPDATE`、`ON CONFLICT DO UPDATE` である。`metadata` の `objectType`（`"TABLE"`）と `objectName`（`<名前空間>.<テーブル>`）はリンクを持つテーブルを、`link` は `<リンク名>` を示す（[エラー](api.ja.md#エラー)）。
* 行の `DELETE` は、その行を指しているリンク（構成列がすべて非 `NULL` で、リンクが指すキーの値の組と一致する行）がどのテーブルにも残っていないことを確かめる。残っている場合はエラー（`DEPENDENTS_EXIST`）とする。
* リンクが指すユニーク制約の列の値を変える `UPDATE` と `ON CONFLICT DO UPDATE` も、文の終わりに、変える前の値の組を持つ行がなければ、その値の組を指しているリンクが残っていないことを確かめる。残っている場合はエラー（`DEPENDENTS_EXIST`）とする。そのため、1 つの `UPDATE` で 2 つの行の値を入れ替える文は、どちらの値の組を指すリンクも壊さずに成功する。変える前の値の組に `NULL` がある場合は、何も確かめない。`objectType` は `"LINK"` であり、`objectName` は残っているリンクを `<名前空間>.<テーブル>.<リンク名>` で示す。
  * プログラムは、オブジェクトの削除と同じに扱う。指している子の行を先に消す（平坦な複合主キーを持つ多階層集約は、`WHERE root_id = $root_id` の主キー前方一致 `DELETE` で子の階層から順に消せる）。
* 検査は `RESTRICT` の 1 種類だけとする。`CASCADE`、`SET NULL`、およびコミットまで遅らせる検査は持たない。
  * 理由：`CASCADE` は文が名指ししない別テーブルの行を暗黙に書き換え、書き込み量と OCC の読取範囲がスキーマ変更だけで予測不能に膨らむ（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。子や孫が大きく育つと、親の 1 行の削除が 1 つの文の書き込みの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超え、親を永久に消せなくなる。また、子のテーブルの `DELETE` 権限を持たないユーザーが、親の削除で子を消せてしまう。どのテーブルをどの順で消すかはアプリケーションのトランザクションに明示する。テーブル間の依存関係はスキーマ宣言の `LINK` にすべて表れるため、アプリケーションや外部の静的検査ツールで削除順を検証できる。
  * 親と一緒に消したい子のテーブルは、既定の非強制 `LINK` で親を指し、親に[削除フック](#行の削除で発行するイベントon-delete-emit-into)を宣言して、そのワーカーで子を消す。子の行が少ないと分かっている場合は、1 つのトランザクションに子と親の `DELETE` を並べる。
* 検査は、[制約](#制約)と同じく、文ごとに、文が終わった時点の状態で行う。DML のジョブの塊ごとの検査と、1 つの文が複数の規則に違反する場合の規則も、制約と同じである。
  * 例：1 つの `DELETE` で、上司と、その上司を指す部下を、まとめて消せる。
  * 例：トランザクションは、親を、子より前の文で挿入し、子を、親より前の文で削除する。
* 検査が読むキーは、トランザクションの読んだ範囲に入る（主キーを指すリンクでの `row_id_map` の記録と主キーのキーへのフォールバックの条件、およびユニーク制約を指すリンクの記録範囲は、[競合の条件](transactions.ja.md#競合の条件)にある）。そのため、`row_id_map` を記録したときは、親行のキー以外の列の並行 `UPDATE` と競合しない。親の削除（同じ主キーの `DELETE` と `INSERT` による作り直しを含む）・`TRUNCATE TABLE`・`DROP TABLE`・`PURGE TENANT` と、その親を指す子の挿入・更新を並行に実行すると、`row_id_map` を記録したときも主キーのキーへフォールバックしたときも、競合（`TX_CONFLICT`）するか参照整合性エラー（`REFERENCE_VIOLATION` / `DEPENDENTS_EXIST`）になる。コミットした状態では、親を欠く子の行は残らず、すべての非 `NULL` リンクが実在する行を指す。
* 検査には、対象のテーブルの権限は要らない（[リンクと権限](security.ja.md#リンクと権限)）。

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
* 式に使えるのは、同じ行の他の通常列と、決定論的な関数だけとする。別の生成列の参照（連鎖）、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリは使えない。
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

## 行の TTL と列の TTL

テーブルでは、期限を過ぎた行を自動で削除する**行の TTL**と、行を残したまま特定の列の値だけを明示的な置換値で上書きする**列の TTL**を宣言できる。セッションや一時トークンの期限切れ削除、ゴミ箱に入れてから一定期間後の完全削除、料金プランごとの履歴の保持期間、および注文や利用明細の行を残したまま生の本文・IP アドレスなどの列値を一定期間後に消去・マスクする用途に使う。行の TTL で消える行の後始末（S3 の実体や従属テーブルの削除）は、[削除フック](#行の削除で発行するイベントon-delete-emit-into)で行う。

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
-- 列の TTL の宣言例（CREATE TABLE の列定義）
address STRING           TTL (shipped_at + 90d) SET ''
memo    Nullable(STRING) TTL (created_at + 30d) SET NULL
tags    Array(STRING)    TTL (created_at + 30d) SET ARRAY[]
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
  raw_body     Nullable(BYTES)  TTL (received_at + 1d) SET NULL,
  client_ip    Nullable(STRING) TTL (received_at + 7d) SET NULL,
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

* **期限の式（行の `SET ttl = <timestamp式>` および列の `TTL (<timestamp式>)`）：**
  * 列の TTL には外側のかっこ `(...)` を必須とし、行の TTL と列の TTL のどちらにも、同じ行の通常列、**定義済みの [`LINK`](#リンク) を 1 段以上たどった先の通常列**、および決定論的な式を書ける。たどれるリンクは、既定の非強制 `LINK`、`LINK ... ENFORCED`、および `SHARED` テーブルへのリンクのすべてである（上の `usage_details` の `workspace.plan.history_for`）。生成列、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリは書けない（`INVALID_REQUEST`）。
    * 理由：保持期間は、料金プランや契約のように行の外で決まることが多い。期限の式がリンク先を読めれば、プランや契約の 1 行を `UPDATE` するだけで、過去の全行の寿命を伸ばしたり縮めたりできる。行ごとに期限の列を持たせて一斉に書き換える必要がない。
  * 式の型は `TIMESTAMP`、`TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)、またはそれらの `Nullable` でなければならない（それ以外の型は `TYPE_MISMATCH`）。
  * 評価結果が `NULL` の行または列は、期限切れにならない。たとえば `shipped_at` が `NULL` の間は `shipped_at + 90d` が `NULL` になり、上書きされない。リンク先の行がない場合も、通常の[リンクの評価](expressions.ja.md#リンクをたどる)と同じくパスの値が `NULL` になるため、期限切れにならない（削除もマスクもしない側に倒れる）。
    * 無期限は `NULL` で表す。`COALESCE(workspace.plan.history_for, 7d)` のように、`NULL` を短い期間に置き換える式は書かない。リンク先の行を誤って消したときに、全行が短い期限で消えるためである。
  * 評価がエラーになる行（演算のオーバーフローによる `VALUE_OUT_OF_RANGE` など）は、無期限とはみなさない。その行だけを処理せずに残し、[処理できない行](#実行と可視性の規則)として運用者に伝える。
  * 1 つのテーブルに宣言できる行の `ttl` は最大 1 つとし（重複して書いた場合は `INVALID_REQUEST`）、行の TTL と複数の列の TTL を同時に宣言できる。
  * 期限の式がたどるすべてのテーブルについて、TTL を宣言・変更するユーザーはそのテーブルの `SELECT` 権限を要する（[権限](security.ja.md#権限)）。宣言の後に行を書き込むユーザーには、たどり先の権限を求めない。
  * 期限の式が参照するリンク、リンク先のテーブル、およびリンク先の列の削除と非互換な変更は、`ENFORCED` の有無にかかわらずエラー（`DEPENDENTS_EXIST`）とする（[変更できるもの](schema-changes.ja.md#変更できるもの)）。
* **行の TTL と強制リンクの対象は両立しない：**
  * 他のテーブルまたは自分自身の `LINK ... ENFORCED` の対象（親）になっているテーブルには、行の TTL を宣言できない（`DEPENDENTS_EXIST`。`objectType` は `"LINK"`、`objectName` は親を指している強制リンク）。逆に、行の TTL を持つテーブルを対象とする `LINK ... ENFORCED` は宣言できない（`INVALID_REQUEST`）。
  * 行を消さない列の TTL は、強制リンクの対象のテーブルにも宣言できる。
  * 理由：「子が残っている間は親を消させない」強制リンクと、「時刻が来たら親を自動で消す」行の TTL は矛盾する。両方を許すと、子が残る親の行は期限を過ぎても永久に消えず、処理できない行の警告と期限の遅れの指標（`osmia_table_ttl_oldest_overdue_seconds`）が止まらなくなる。この矛盾を宣言の時点で断つ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。親と一緒に消したい子のテーブルの扱いは、[リンクの検査](#リンクの検査)にある。
* **列の TTL の置換値（`SET <式>`）：**
  * 置換値には、その列の型に一致する定数式を書く。列参照、リンクをたどるパス、`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリは書けない（`INVALID_REQUEST`）。型が合わない場合は `TYPE_MISMATCH` とする。
  * `Nullable` でない列に `SET NULL` は書けない（`TYPE_MISMATCH`）。
  * 暗黙のゼロ値や `DEFAULT` を流用せず、必ず `SET <式>` で明示する。`DATE` や `UUID` などの型で意図しない値に置き換わるのを防ぎ、`INSERT` 時に省略を許さない列にも列の TTL を宣言できるようにするためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* **列の TTL を宣言できない列：**
  * 主キーの列、`TENANT KEY` の列、`AUTO_INCREMENT` の列、生成列（`AS (...) STORED`）、および強制リンク（[`LINK ... ENFORCED`](#リンク)）の構成列のうち `Nullable` でない列には宣言できない（`INVALID_REQUEST`）。強制リンクの構成列のうち `Nullable` の列には `SET NULL` だけを書ける（期限切れ時にリンクを未設定にする。`ENFORCED` を付けない既定の `LINK` の構成列には存在強制がないため任意の定数置換値を宣言できる）。
  * `UNIQUE` 制約に含まれる列には `SET NULL` だけを書ける。`NULL` 以外の定数では 2 行目の期限切れで必ず重複するため、宣言の時点でエラー（`INVALID_REQUEST`）とする。
  * その列だけを参照する `CHECK` 制約があり、置換値で必ず `FALSE` になる場合は、宣言の時点でエラー（`INVALID_REQUEST`）とする。

### 実行と可視性の規則

* **バックグラウンドでの反映：** 期限を過ぎた行の削除と列の上書きは、担当するデータシャード（`TENANT` テーブルは各 Tenant Shard、`GLOBAL` および `SHARED` テーブルは Global Shard）のリーダーがバックグラウンドで塊に分けてトランザクションとして確定する。期限切れの直後に読み取り側で動的に隠すことはしない。索引・制約・スナップショットとの整合を単純に保つためであり、厳密に期限内の値だけを読むクエリは `WHERE` で絞り込む（例：`WHERE expires_at > NOW()`）。
* **期限の判定：** 期限を過ぎたかどうかは、[時刻](transactions.ja.md#時刻)の 4 で判定する（テストでは仮想時計が進んだ時刻を使う。[開発とテスト](operations.ja.md#開発とテスト)）。期限より前に削除または上書きすることはない（`JB-5`）。
* **リンク先を読む期限の直列化可能性：** 期限の式がリンク先（`SHARED` テーブルを含む）を読む場合も、行の削除と列の上書きは、そのリンク先の値を読んだ通常のトランザクションと同じく直列化可能に確定する（`TX-3`）。プランの `UPDATE` と並行して走った塊は、更新前と更新後のどちらか一方の値だけで判定される。
* **同じ行の評価と適用の順序：**
  * 同じ行の行の TTL とすべての列の TTL は、変更前の同じ行の状態で判定する。
  * 行の TTL が期限切れであれば、列の上書きをせずに行ごと削除する。テーブルに[削除フック](#行の削除で発行するイベントon-delete-emit-into)があれば、同じトランザクションでイベントを発行する。
  * 行が残る場合は、期限を過ぎたすべての列の TTL を 1 回の更新としてまとめて置き換えてから、生成列を計算し直し、`CHECK` 制約とユニーク制約を検査する。複数の列を同時に検査する `CHECK` 制約が、列を 1 つずつ置き換える途中の状態で違反にならないようにするためである。
* **索引・生成列・制約の維持：**
  * 行の TTL による削除は、通常の `DELETE` と同じく、その行の索引エントリとユニーク制約エントリを同じトランザクションで削除する。
  * 列の TTL による上書きは、通常の `UPDATE` と同じく、その列を参照する生成列を再計算し、関連する索引とユニーク制約を同じトランザクションで更新する。
  * すでに列の値が置換値と等しく、参照する生成列も一致している行は、再度上書きしない。
  * 他のトランザクションと競合した塊は、サーバーが自動でやり直す。
* **処理できない行：**
  * 次の行は、制約や上限を破らないため、その行だけを処理せずに残す。期限の式の評価がエラーになる行（`VALUE_OUT_OF_RANGE` など）。列の TTL で上書きした後の行が複数列にまたがる `CHECK` 制約や生成列の `UNIQUE` 制約に違反する行（`CHECK_VIOLATION`、`UNIQUE_VIOLATION`）。`SHARED` テーブルの列の TTL で値が大きくなり、インスタンスの `1 GiB` 上限（`shared_data_size`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超える行（同じ塊の中の縮小・同サイズ置換行はそのまま適用する）。削除フックのイベントを作れないか、発行先が満杯の行（[イベントを作れない場合](#イベントを作れない場合)）。
  * 処理しなかった事実は、監視指標（`osmia_table_ttl_skipped_rows_total`。`reason` は `"value_out_of_range"`、`"check_violation"`、`"unique_violation"`、`"not_null_violation"`、`"size_limit_exceeded"`、`"shared_data_size"`、`"buffer_full"`、`"division_by_zero"`、`"invalid_value"`、`"dependents_exist"`）と `warn` ログ `table_ttl_row_skipped`（シャード・テーブル・理由の組ごとの発生期間に 1 回だけ、テーブル名と理由だけを記録し、主キーや列の値は書かない）で運用者に伝える。原因が解消されれば、その後の走査で処理される。
* **Fence 中のテナントとディスク空き不足時：** [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって遮断されているテナントの行は、処理できない行に数えずに `UNFENCE TENANT` まで処理を保留する。`DISK_FULL` の間は、単一行 tombstone の追記で予約作業領域を圧迫しないよう行の TTL と列の TTL のどちらも待機する（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。
* **古い版のバイト列の物理消去：** 行の TTL と列の TTL は単一行の `DELETE` および `UPDATE` として確定し、確定後の読み取りからは即座に消える。消した行と上書き前の列の値のバイト列は、通常の `UPDATE` と `DELETE` と同じ上限時間のうちにデータディレクトリから消える（[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）。列の TTL でマスクした個人情報を、専用の消去の文なしにディスクから消すためである。
* **スキーマ変更と観測：** 行の TTL と列の TTL は `ALTER TABLE` でオンラインに追加・変更・解除できる（[変更できるもの](schema-changes.ja.md#変更できるもの)）。宣言は [`system.tables`](system-views.ja.md#systemtables) と [`system.columns`](system-views.ja.md#systemcolumns) で、進み具合は [監視指標](operations.ja.md#監視指標) で確認できる。

```sql
ALTER TABLE <テーブル> SET ttl = <timestamp式>;
ALTER TABLE <テーブル> SET ttl = NULL;
ALTER TABLE <テーブル> ALTER COLUMN <列> SET TTL (<timestamp式>) SET <定数式>;
ALTER TABLE <テーブル> ALTER COLUMN <列> DROP TTL;
```

## 行の削除で発行するイベント（`ON DELETE EMIT INTO`）

テーブルの要素 `ON DELETE EMIT INTO` は、行単位の削除で消える行ごとに、その行の列の値から Queue または Stream のイベントを同じトランザクションで発行する。手動の `DELETE` と行の TTL による削除のどちらで消えても、S3 などの外部ストレージの実体、外部の検索索引、および従属テーブルの行の後始末を取りこぼさないために使う。

```sql
<テーブルの要素> ::=
  ON DELETE [<名前>] EMIT INTO <queue_or_stream>
    [ ( <宛先列>, ... ) VALUES ( <式>, ... ) ]
    [ ORDERING KEY (<式>) ]
    [ HEADERS (<式>) ]
    [ WHERE (<条件>) ]
```

```sql
ALTER TABLE <テーブル> ADD ON DELETE [<名前>] EMIT INTO <queue_or_stream>
  [ ( <宛先列>, ... ) VALUES ( <式>, ... ) ]
  [ ORDERING KEY (<式>) ]
  [ HEADERS (<式>) ]
  [ WHERE (<条件>) ];
ALTER TABLE <テーブル> DROP ON DELETE <名前>;
```

```sql
CREATE QUEUE delete_blob (
  workspace_id workspace_id,
  object_key   STRING
) TENANT KEY (workspace_id);

-- テナント横断で削除を遅らせるグローバル Queue（EMIT ASYNC INTO は VISIBLE AFTER を取れず、
-- テナントの Queue に待つイベントがあると PURGE TENANT を止めるため 2 段にする）
CREATE QUEUE blob_gc_intake (
  prefix     Nullable(STRING),
  object_key Nullable(STRING),
  CHECK (
    (prefix IS NOT NULL AND object_key IS NULL)
    OR (prefix IS NULL AND object_key IS NOT NULL)
  )
);

CREATE QUEUE blob_gc_delete (
  prefix     Nullable(STRING),
  object_key Nullable(STRING),
  CHECK (
    (prefix IS NOT NULL AND object_key IS NULL)
    OR (prefix IS NULL AND object_key IS NOT NULL)
  )
);

CREATE QUEUE cleanup_thread (
  workspace_id workspace_id,
  thread_id    thread_id
) TENANT KEY (workspace_id);

-- ゴミ箱から 30 日、または最終更新からプランの保持期間で消えるスレッド
CREATE TABLE threads (
  workspace_id   workspace_id,
  thread_id      thread_id,
  last_active_at TIMESTAMP DEFAULT NOW(),
  trashed_at     Nullable(TIMESTAMP),
  ...
  PRIMARY KEY (thread_id),
  LINK workspace (workspace_id) TO workspaces,
  INDEX (last_active_at),
  ON DELETE EMIT INTO cleanup_thread (thread_id) VALUES (thread_id)
) TENANT KEY (workspace_id)
  SET ttl = CASE
    WHEN trashed_at IS NOT NULL THEN trashed_at + 30d
    ELSE last_active_at + workspace.plan.history_for
  END;

-- 従属テーブルは非強制 LINK で親を指す
CREATE TABLE messages (
  workspace_id workspace_id,
  thread_id    thread_id,
  message_id   message_id,
  body         STRING,
  PRIMARY KEY (thread_id, message_id),
  LINK thread (thread_id) TO threads
) TENANT KEY (workspace_id);

-- アップロード前に予約行を作り、未確定のまま期限が切れた行も削除フックで後始末する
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
  INDEX (created_at),
  ON DELETE EMIT INTO delete_blob (object_key)
    VALUES (object_key)
) TENANT KEY (workspace_id)
  SET ttl = CASE
    WHEN confirmed_at IS NULL THEN created_at + 1h
    ELSE NULL
  END;
```

```sql
-- 1. 予約行を先に作り、オブジェクトをアップロードしてから確定する
--    object_key は <テナント ID>/<ファイル ID> の形にする（リトライ時も新しい file_id を割り当てる）
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  INSERT INTO attachments (thread_id, message_id, file_id, object_key)
    VALUES ($thread_id, $message_id, $file_id, $object_key);
COMMIT;
-- ここでワーカー設定のバケットの object_key へアップロードする
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  UPDATE attachments
    SET confirmed_at = NOW()
    WHERE thread_id = $thread_id
      AND message_id = $message_id
      AND file_id = $file_id
      AND confirmed_at IS NULL;
COMMIT;

-- 2. delete_blob のワーカー（テナント指定トランザクション）
--    グローバルの blob_gc_intake へ非同期で渡し、テナントの Queue には待機を残さない
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  EMIT ASYNC INTO blob_gc_intake (object_key)
    VALUES ($object_key);
  ACK ON delete_blob $receipt;
COMMIT;

-- 3. blob_gc_intake のワーカー（テナントなしトランザクション）
--    VISIBLE AFTER に --backup-retention 以上の期間（既定は 14d）を指定する
BEGIN;
  EMIT INTO blob_gc_delete (prefix, object_key)
    VALUES ($prefix, $object_key)
    VISIBLE AFTER 14d;
  ACK ON blob_gc_intake $receipt;
COMMIT;

-- 4. blob_gc_delete のワーカー（テナントなしトランザクション）
--    ワーカー設定のバケットから prefix 配下の全オブジェクトの全版、または object_key の全版を消してから ACK する
BEGIN;
  ACK ON blob_gc_delete $receipt;
COMMIT;

-- 5. テナントの解約（テナント指定トランザクション）
--    PURGE TENANT を先に、EMIT ASYNC INTO を後に並べて 1 トランザクションで確定する
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  PURGE TENANT;
  EMIT ASYNC INTO blob_gc_intake (prefix)
    VALUES ('019512ef-0000-7000-8000-000000000001/');
COMMIT;

-- 6. 復元後の照合（テナントなしトランザクション）
--    どの行も指していない実体を即座には消さず、blob_gc_intake へ積む
BEGIN;
  EMIT INTO blob_gc_intake (object_key)
    VALUES ($object_key);
COMMIT;
```

* 例では、`threads` の行が `DELETE` または行の TTL で消えると `cleanup_thread` に仕事が積まれる。そのワーカーは、同じテナントのトランザクションで `attachments` と `messages` の該当行を `DELETE` して `ACK` する。`attachments` の各行の削除（手動の `DELETE` でも未確定のまま期限切れになった行の TTL でも）は、同じトランザクションで `delete_blob` に削除の仕事を積む。
* **予約を先に作るアップロード手順と `object_key` の非再利用：** アップロードの前に `confirmed_at` を `NULL` にして予約行を作り、そのあと外部ストレージへアップロードしてから `confirmed_at` を更新する。失敗したアップロードのやり直しを含め、予約のたびに必ず新しい `file_id` を割り当てる。1 つの `object_key`（`<テナント ID>/<ファイル ID>`）は生涯を通じて 1 つの行だけに属させ、再利用しない。`UNIQUE (object_key)` は同じテナント内の生存している 2 行が同じ `object_key` を共有することを防ぐが、期限切れや削除で消えた行の `object_key` の再利用までは防げないため、非再利用の規則が引き続き要る（再利用すると、最初の予約の期限切れで積まれた遅延削除が、後から確定した新しい実体を消す）。アップロードが途中で終わって確定されなかった予約行は 1 時間で行の TTL により消え、削除フックが `object_key` の後始末を積む。確定の `UPDATE` の更新行数が 0 だった場合はすでに予約が切れているため、アプリはそのアップロードを失敗として扱う（アップロード済みの実体も、予約切れで積まれた遅延削除がすべての版ごと消す）。
* **バケット名は行に持たない：** `attachments`、`delete_blob`、`blob_gc_intake`、`blob_gc_delete` はバケット名を持たず、ワーカーが環境設定から読む。そのため、データベースのコピーを開発環境へ持ち込んでも本番バケットを指さない。
* **`--backup-retention` 以上の遅延削除と 2 段のグローバル Queue：** 実体は行の削除と同時に消さず、`--backup-retention`（既定は `14d`。[バックアップと復元](operations.ja.md#バックアップと復元)）以上待ってから消す。`delete_blob` のワーカーは仕事を `EMIT ASYNC INTO` でテナントなしの `blob_gc_intake` へ渡して `ACK` し、`blob_gc_intake` のワーカーはそれを `VISIBLE AFTER` 付きで `blob_gc_delete` へ出し直して `ACK` する。2 段に分けるのは、`EMIT ASYNC INTO` が `VISIBLE AFTER` を取れず（[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）、テナントの Queue に待つイベントがあると `FORCE` なしの `PURGE TENANT` を止めるためである（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。`blob_gc_delete` のワーカーは、`prefix` が非 `NULL` ならその接頭辞配下のすべてのオブジェクトのすべての版を消し、そうでなければ `object_key` のすべての版を消してから `ACK` する。1 つの `object_key` を再利用しないため、確定前にアップロードをやり直して残った古い版も含めて取りこぼしなく消せる。すでに消えている対象に対する削除は成功扱いとして `ACK` する（復元後の照合などで同じ `object_key` が重複して積まれても安全に処理できる）。
* **解約時の原子的な削除：** 解約したテナント ID を再利用しない前提で、末尾に `/` を付けた接頭辞（`'019512ef-0000-7000-8000-000000000001/'`）を使い、`PURGE TENANT` と `EMIT ASYNC INTO blob_gc_intake (prefix)` を 1 つのトランザクションで送る。途中の停止で外部ストレージの実体だけが残ることを防ぎ、実体も遅延の間は保持される。`PURGE TENANT` は実行時点のトランザクション内状態を検査するため、`EMIT ASYNC INTO` を先に書くと未配送の Outbox として `TENANT_NOT_DRAINED` で失敗する。必ず `PURGE TENANT` を先に置く。他に未完了イベントや未配送の Outbox が残っている場合は、処理し終えてから実行するか `PURGE TENANT FORCE` を使う（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。
* **復元後の照合：** `--backup-retention` の期間内の任意の時点へ復元しても、削除した行の実体は遅延の間残っているため、復元した行は実体を失わない。復元後は、外部ストレージの実体とデータベースの行を 1 回突き合わせ、どの行も指していない実体（復元時点より後にアップロードされた実体、および復元時点より前に行が削除されて `--backup-retention` の遅延待ちになっている実体）を即座には消さず、`blob_gc_intake`（`object_key` 列）へ積む。これにより、復元直後に `--backup-retention` の期間内のより古い時点へ復元し直しても、その時点の行が指す実体を失わない。照合では、先に外部ストレージの実体を列挙し終えてからデータベースの行を読む（どのアップロードも実体のアップロード前に予約行をコミットしているため、列挙の時点ですでに存在した実体は、復元で予約行が巻き戻された場合と、その行がすでに削除された場合を除き、後続の読み込みに必ず行が現れる）。

### 宣言の規則

* **名前：** `<名前>` は、同じテーブルの削除フックの中で一意とする。省略した場合は、制約と同じく `_` で始まる名前を DB が付ける。名前は `_<宛先名>_emit` とし、宛先がテーブルと別の名前空間にある場合は `_<宛先の名前空間>_<宛先名>_emit` とする。その名前がすでにある場合は、名前の後に、空いている最も小さい 1 以上の数を付ける（[制約](#制約)）。1 つのテーブルに宣言できる削除フックの数には上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **宛先：** 宛先は、テーブルと同じパーティションスコープの Queue または Stream に限る。
  * `TENANT KEY (<列>)` のテーブルからは、同じテナント型の `TENANT KEY` を宣言した Queue または Stream へ発行する。宛先の `TENANT KEY` の列には削除される行のテナント ID が入るため、列の並びに書かなくてよい。
  * `GLOBAL` と `SHARED` のテーブルからは、グローバル Queue またはグローバル Stream へ発行する。
  * スコープが合わない宛先、および Queue と Stream 以外のオブジェクトはエラー（`INVALID_REQUEST`）とし、宛先がない場合はエラー（`OBJECT_NOT_FOUND`）とする。
* **式：** `VALUES`、`ORDERING KEY`、`HEADERS`、`WHERE` の式には、削除される行の通常列と保存済みの生成列（`AS (...) STORED`）、定数、および決定論的な演算子と関数だけを書ける。`NOW()`、`uuidv7()`、`uuidv4()`、サブクエリ、リンクをたどるパスは書けない（`INVALID_REQUEST`）。発行されるイベントが、削除された行の値だけで決まるようにするためである。
* **条件：** `WHERE (<条件>)` を書いた場合は、削除される行で条件が `TRUE` のときだけ発行する。`FALSE` と `UNKNOWN`（`NULL`）のときは発行しない。
* **列の並び：** `(<宛先列>, ...) VALUES (<式>, ...)` を省いた場合は、すべての列を省いた [`EMIT INTO`](streams.ja.md#emit) と同じく評価する（宛先が `0` 列か、すべての列が省略可能な場合に限る）。省いた列の `DEFAULT`、生成列の計算、非 `NULL` と `CHECK` 制約の検査も、`EMIT INTO` と同じ規則に従う。
* **権限：** `CREATE TABLE` と `ALTER TABLE ... ADD ON DELETE` には、テーブルを作成・変更する権限に加えて、宛先の `EMIT` 権限が要る。宣言の後に行を削除するユーザーには、テーブルの `DELETE` 権限だけを求める（[権限](security.ja.md#権限)）。
* **依存の保護：** 削除フックが参照する列は `RENAME COLUMN` に追従する。参照する列の `DROP COLUMN` と非互換な型の変更はエラー（`DEPENDENTS_EXIST`）とする。宛先の `DROP`、宛先の参照される列の非互換な変更、および宛先への必須列の追加も、エラー（`DEPENDENTS_EXIST`、`objectType` は `"TABLE"`、`objectName` は削除フックを持つテーブル）とする（[変更できるもの](schema-changes.ja.md#変更できるもの)、[削除](schema-changes.ja.md#削除)）。
* **書き込み時の検証：** 削除フックの式は、削除される行の値と定数だけで決まる。そのため、行を削除したときにイベントを作れるかどうかは、行を書いた時点で決まる。削除フックを持つテーブルに行を `INSERT` または `UPDATE` する文（`INSERT ... ON CONFLICT DO UPDATE` と列の TTL による上書きを含む）は、テーブルの生成列と `CHECK` 制約を検査した後に、書いた行で削除フックのイベントを作ってみる。`WHERE` の評価、`WHERE` が `TRUE` の場合の `VALUES`・`ORDERING KEY`・`HEADERS` の評価、宛先の既定値と生成列の計算、宛先の `NULL` を許さない列と `CHECK` 制約の検査、イベントの大きさの上限、および行の削除に伴う書き込みと一致するすべての削除フックのイベントの合計の大きさ（`64 MiB`、超過は `SIZE_LIMIT_EXCEEDED`、`limit = "row_delete_writes"`。`ON ROW ERROR SKIP` で行単位に捕捉できる。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）である。作れない場合は、その書き込みをそのエラー（`VALUE_OUT_OF_RANGE`、`DIVISION_BY_ZERO`、`NOT_NULL_VIOLATION`、`CHECK_VIOLATION`、`INVALID_VALUE`、`SIZE_LIMIT_EXCEEDED`）で失敗させる。`metadata` には、テーブル（`objectType` は `"TABLE"`、`objectName`）、削除フックの名前（`onDelete`）、および宛先（`target`）を付ける（[エラー](api.ja.md#エラー)）。
  * 理由：テーブルの行は 1 つ 32 MiB まで書けるが、イベントは 1 件 1 MiB までである。書き込みを受け付けてしまうと、削除するとイベントを作れず、決して消せない行が残る。誤りは、最初の書き込みで分かるほうがよい（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * 既存のテーブルへの `ADD ON DELETE` は、既存の行でもイベントを作れることを確かめるバックグラウンドの処理である（[変更できるもの](schema-changes.ja.md#変更できるもの)）。
* 宣言の一覧は [`system.on_delete_emits`](system-views.ja.md#systemon_delete_emits) で見られる。

### 発行する操作と発行しない操作

| 操作 | 削除フック |
| --- | --- |
| `DELETE`（`ExecuteTx`、対話型の `Transaction`） | 発行する |
| DML のジョブ（`START JOB [CROSS TENANT] DELETE`） | 発行する（塊ごとのトランザクションで） |
| 行の TTL による削除 | 発行する |
| `INSERT`、`UPDATE`、`INSERT ... ON CONFLICT DO UPDATE`、列の TTL による上書き | 発行しない |
| `PURGE TENANT [FORCE]`、`TRUNCATE TABLE`、`DROP TABLE` | 発行しない |

* 発行は、行の削除と同じシャードの同じトランザクションで確定する。1 つの文で複数の行が消える場合は、消える行ごとに、宣言した順に発行する。
* **範囲とコンテナの削除は発行しない：** `PURGE TENANT`、`TRUNCATE TABLE`、`DROP TABLE` は、行を 1 つずつ読まずに範囲を一括で消す操作である。削除フックのあるテーブルに行が残っていても止めず、発行もしない（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。
  * 理由：解約したテナントの消去を、テーブルを列挙せずに 1 文で、行数によらない時間で終わらせるためである。行ごとに発行すれば、大口のテナントほど消去が終わらなくなる。
  * 外部ストレージと併用する場合の手順は、[行の削除で発行するイベント（`ON DELETE EMIT INTO`）](#行の削除で発行するイベントon-delete-emit-into)の例に従う。
* **挿入と更新のフックは持たない：** 単一テナントの復元（[`osmia import --replace`](cli.ja.md#osmia-export-と-osmia-import)）や一括更新のジョブで意図しない発行が大量に起き、業務の分岐が DDL に漏れ出すためである。挿入と更新に伴うイベントは、アプリがトランザクションの中で明示的に `EMIT` する（[データベース内での業務ロジックの実行](../non-goals.ja.md#データベース内での業務ロジックの実行)）。
### イベントを作れない場合

イベントを発行できないまま、行だけが消えることはない。発行できない原因は、宛先の満杯と、イベントを作れないことの 2 つである。後者は、書き込み時の検証で防ぐが、宛先の列の追加などで後から起きることがある。DLQ は宛先と同じ列と制約と上限を持つため、作れないイベントの退避先には使わない。

| 原因 | `DELETE`（`ExecuteTx`、`Transaction`） | DML のジョブの `DELETE` | 行の TTL |
| --- | --- | --- | --- |
| 宛先の Queue（または `on_full = 'REJECT'` の Stream）が `max_bytes` か `max_bytes_per_tenant` に達している | トランザクション全体を `BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED` で失敗させる | 塊を一時的な失敗として、サーバーがやり直す（[処理のしかた](jobs.ja.md#処理のしかた)） | 行を消さずに残し（`reason = "buffer_full"`）、空きができたら消す |
| イベントを作れない（式の評価のエラー、宛先の `NULL` を許さない列か `CHECK` 制約の違反、イベントの大きさの上限） | トランザクション全体をそのエラーで失敗させる | 塊をそのエラーで失敗させ、ジョブは `FAILED` になる | 行を消さずに残す（`reason` はエラーの種類）。削除フックを消すか、行を直せば、その後の走査で消す |

## テーブルのデータを消す

`TRUNCATE TABLE` と `PURGE TENANT` は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。どちらも[削除フック](#行の削除で発行するイベントon-delete-emit-into)を発行しない。テーブル自体の削除は、[削除](schema-changes.ja.md#削除)にある。
