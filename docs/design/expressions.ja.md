# 式と関数

この文書は、SQL の式で使える演算子、条件式、評価の順、組み込み関数を定める。暗黙の型変換の禁止、`NULL` の 3 値論理、各型の算術規則は[型](types.ja.md)にある。式が計算する値の大きさの上限は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。

## 演算子

### 算術・比較・論理

演算子と対象型の一覧は [`defs/operators.txtpb`](../../defs/operators.txtpb) にある。

* 日時と期間の演算を含む、型ごとの算術の規則は、[型](types.ja.md#各型の詳細仕様)にある。
* `NULL` 判定の規則は、[`NULL`](types.ja.md#null) にある。

### 文字列・バイト列の演算子

一覧は [`defs/operators.txtpb`](../../defs/operators.txtpb)（`string`）にある。

### JSON の演算子

一覧は [`defs/operators.txtpb`](../../defs/operators.txtpb)（`json`）にある。

* `->` と `->>` の右辺は、オブジェクトの単一キーを表す文字列リテラルに限る。配列の要素や複雑なパスには `json_query` と `json_value` を使う。
* 右辺の文字列は、キーそのものであり、パスではない。`doc->'a.b'` は、`a.b` という 1 つのキーの値を返す。`json_query(doc, '$."a.b"')` と同じ意味である。
* **原則の例外（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）：** `json_query` / `json_value` と同じ目的の演算子を持つのは、単一キーの取り出しを生成列やクエリで頻繁に書き、広く定着した記法で簡潔に書ける実益が大きいためである（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）。

### 配列の添字

* `arr[i]` で `Array(T)`（または `Nullable(Array(T))`）の `i` 番目の要素を取り出す。添字 `i` は `INT64`（または `Nullable(INT64)`）で、1 から数える。
* `arr` または `i` が `NULL` の場合は、`NULL` を返す（`arr` と `i` のいずれかが `Nullable` または `NULL` であれば、結果の型は `Nullable(T)` とする）。
* `arr` も `i` も `NULL` でなく、`i < 1` または `i > length(arr)` の場合は、エラー（`VALUE_OUT_OF_RANGE`）とする。

### フィールドの参照

* `col.field` または `t.col.field` で、`Struct` の列のフィールドを取り出す。`col.a.b` のように続けて書けば、入れ子の `Struct` のフィールドを取り出せる。式の結果の `Struct` には、`(<式>).field` と書く。
* 先頭の名前が、`FROM` のテーブル（名前または別名）と、列の両方に当たる場合は、エラー（`INVALID_REQUEST`）とする。どちらかを黙って選ぶことはしない。テーブルに、どの列とも違う別名を付けて、その別名で修飾して書く。たとえば、テーブル `t` に `Struct` の列 `t` があれば、`FROM t AS x` として、`x.t.a` と書く。テーブルの名前で修飾しても、その名前がまた列に当たるためである。
* `Struct` の型にないフィールドの名前を書いた場合は、エラー（`TYPE_MISMATCH`）とする。フィールドは、カタログのオブジェクトではなく、型の一部だからである。
* 結果の型は、フィールドの型とする。`Nullable(Struct(...))` のフィールドを取り出した結果の型は、フィールドの型を `Nullable` で包んだ型（すでに `Nullable(T)` であればそのまま `Nullable(T)`）とし、`Struct` が `NULL` ならフィールドが `Array(T)` や `Map(K, V)` である場合を含め常に `NULL` を返す（空の配列や空の `Map` には変換しない。[`NULL`](types.ja.md#null)）。

### リンクをたどる

> **移行注記：** `LINK` をたどるパス参照は Milestone 57 の間のみ新構文と並存し、Milestone 58 で廃止して次節の[候補キー参照関数（`@<table><key>`）](#候補キー参照関数tablekey)および[`Func` 型とパイプラインとラムダ](#func-型とパイプラインとラムダ)に一本化する（`Struct` / `Nullable(Struct)` に対する `.col` および複数項目射影 `x.(...)` はそのまま共通規則として残る）。

```sql
SELECT t.id,
       t.project.name,
       t.project.(id, name, owner.(id, name)) AS project,
       t.milestone.(milestone_no, title)      AS milestone
FROM tasks AS t
WHERE t.project.status = 'ACTIVE'
ORDER BY t.project.name ASC
LIMIT 50;
```

* `<起点>.<リンク名>.<列>` は、[`LINK`](tables.ja.md#リンク)（`LINK ... ENFORCED` を含む）が指す親のテーブルの行を読み、その列を返す。`<起点>` は `FROM` のテーブル・Stream（別名またはオブジェクト名、`unsettled_events(<consumer|queue>)`・`scheduled_events(<stream|queue>)`・`dead_letters(<consumer|queue>)` を含み、これらのテーブル値関数で別名を省略したときの既定名は引数対象のオブジェクト名。`REDRIVE FROM dead_letters(...) [AS <別名>]` と `DELETE FROM dead_letters(...) [AS <別名>]` を含む）または前の段のリンクである。`<起点>.<リンク名>` 単体は値ではなく、後ろに `.<列>`、`.<次のリンク名>...`、または下記の複数項目射影 `.(...)` を続けて書く。例のテーブルは、[リンク](tables.ja.md#リンク)にある。
* `e.manager.manager.name` のように、`.` でリンクをたどる段の並びを、パスと呼ぶ。対象の `Struct` の列には、`t.project.address.city` のようにフィールドの参照を続けられる。
* 名前は、`Struct` のフィールドと同じ規則で解決する（[フィールドの参照](#フィールドの参照)）。テーブル内の列とリンクの名前は同じ範囲で一意であるため（[名前の一意性](objects.ja.md#名前の一意性)）、`t.<名前>` が `Struct` 列とリンクのどちらであるかは一意に決まる。先頭の名前が、`FROM` の名前と列の両方に当たる場合は、エラー（`INVALID_REQUEST`）とする。対象のテーブルの列でもリンクでもない名前は、エラー（`OBJECT_NOT_FOUND`）とする。
* **単純な `.` チェーンの既定の出力列名：** `SELECT` や `RETURNING` の選択リストで `AS` を省略したとき、`a.b.c` のような単純な `.` チェーン（リンクのたどり、`Struct` のフィールド参照、またはその組み合わせ）の出力列名は、末尾の名前 `c` とする。
* **単一項目の結果の型、部分 `NULL` の短絡、および対象行の不在判定：**
  * **強制リンク（`LINK ... ENFORCED`）**であり、かつ構成列がすべて `Nullable` でない段からは、指す行が必ず存在するため、結果の型は対象列の型そのものとする。
  * 既定の非強制リンク（`ENFORCED` なしの `LINK`）の段、または構成列に 1 つでも `Nullable` の列がある強制リンクの段からは、`Nullable(Struct(...))` のフィールドを取り出す場合と同じ規則で結果の型を `Nullable` に持ち上げる（`Array(T)` は `Nullable(Array(T))`、`Map(K, V)` は `Nullable(Map(K, V))`、すでに `Nullable` ならそのまま）。実行時に構成列のうち **1 つでも `NULL` があれば**リンクは未設定であり、さらに既定の非強制リンクでは全構成列が非 `NULL` でも**対象テーブルに、リンクが指すキー（主キーまたはユニーク制約）の列にその値の組を持つ行が存在しなければ**不在とみなし、いずれも対象列の型にかかわらず `NULL` に短絡する。非強制リンクまたは `Nullable` の段の後は、それより後の段もすべてこの規則に従う。
  * **参照先のキー列へたどる段：** 強制リンク（`LINK ... ENFORCED`）で `t.project.id` や `t.milestone.project_id` のようにリンクが指すキー（主キー、またはユニーク制約を指すリンクではその制約）の列そのものへたどる段は、自テーブルの構成列に値があり親の存在も保証されているため参照先のテーブルを読まない（複合リンクに `Nullable` の構成列がある場合は、全構成列が非 `NULL` かを判定し、1 列でも `NULL` なら `NULL` に短絡する）。一方、既定の非強制リンク（`ENFORCED` なし）では対象行が削除済みかどうかで `t.assignee.id IS NULL` や `t.assignee.(id)` の結果が変わるため、リンクが指すキーの列だけへたどる場合でも（全構成列が非 `NULL` であれば）**必ず対象テーブルにそのキー（主キー、またはリンクが指すユニーク制約）の値の組を持つ行があるかを確認**し、不在なら `NULL` を返す。
* **複数項目射影 `x.(<項目>, ...)`（`LINK` および `Struct` 共通）：**
  * リンクのパス（`<起点>.<リンク名>`）または `Struct` 型（`Nullable(Struct(...))` を含む）の式 `x` に対して、`x.(a, b AS alias, sub.(c, d))` の形で複数の項目をまとめて 1 つの `Struct` に射影できる。`FROM` のテーブル名や別名そのものには付けられない（`t.(id, name)` は `INVALID_REQUEST`）。
  * `.(...)` の各 `<項目>` には、`x` を起点とする相対パス（`<名前>[.<名前>...]`）または入れ子の複数項目射影（`<名前>[.<名前>...].(<項目>, ...)`）だけを 1 つ以上並べ、任意で `AS <別名>` を付けられる。`x` 起点の相対パス以外の任意の演算式やサブクエリは書けない（必要な場合は `STRUCT(...)` またはスカラーサブクエリを使う）。
  * 生成される `Struct` の各フィールド名は、`AS <別名>` があれば `<別名>`、なければその項目の末尾の名前（`a.b` なら `b`、`sub.(c, d)` なら `sub`）とする。同じ `.(...)` の中でフィールド名が重複する場合はエラー（`INVALID_REQUEST`）とする。選択リストの最外周に `t.project.(...)` を `AS` なしで書いたときの既定の出力列名も、`project`（`.(` の直前の名前）とする。
  * `x` が非 `Nullable` の強制リンク（`LINK ... ENFORCED` で全構成列が非 `Nullable` かつ途中に非強制リンクや `Nullable` の段もない）または非 `Nullable` の `Struct` であれば、結果の型は `Struct(...)` とする。`x` が既定の非強制リンクを含むパス、`Nullable` の構成列を含むリンク、または `Nullable(Struct(...))` であれば、結果の型は `Nullable(Struct(...))` とし、`x` が未設定・対象行不在・または `NULL` のときは値全体を `NULL` へ短絡させる。`x` が強制リンクのパスであり、射影する項目がリンクが指すキーの列だけの場合（例：`t.project.(id)`）は、単一項目の参照先のキー列たどりと同じく参照先のテーブルを読まない（既定の非強制リンクでは対象テーブルにそのキーの値の組を持つ行があるかを確認し、不在なら `NULL` とする）。
* **読み取りと実行計画：**
  * 同じ起点行からの同じリンク段（例：`t.project.name`、`t.project.status`、`t.project.(id, name)`）は 1 回の読み取りにまとめられ、選択リストのパスは出力が確定した行についてキー昇順の前方マルチシークで一括取得する（[索引の選び方](sql.ja.md#索引の選び方)）。
  * `WHERE` と `ORDER BY` に書いたリンクパスの索引利用の規則は、[索引の選び方](sql.ja.md#索引の選び方)にある。
  * 実際に読んだキーの範囲はトランザクションの読んだ範囲に入り（[競合の条件](transactions.ja.md#競合の条件)）、読んだ範囲の記録の上限に数える（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。`EXPLAIN` への現れ方は [`EXPLAIN`](sql.ja.md#explain) にある。
* リンクをたどる段のうち行を読む段は、SQL の文の入れ子の段に数える（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* `GROUP BY` のキーにリンクの**すべての構成列**が含まれている場合は、そのリンクから始まるパス（複数項目射影を含む）を選択リスト、`HAVING`、`ORDER BY` に書ける。グループごとに 1 回評価する。
* パスは、読むすべてのテーブルの `SELECT` の権限が要る（[リンクと権限](security.ja.md#リンクと権限)）。
* DML のジョブの規則では、行を読むパスは対象のテーブルの読み取りとして数える（[書ける文](jobs.ja.md#書ける文)、[文の形](jobs.ja.md#文の形)）。
* **原則の例外（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）：** `t.project.name` や `t.project.(id, name)` は別のテーブルを読むが、`Struct` のフィールド参照と同じ記法を使う。スキーマの `LINK` が対象を宣言し、`EXPLAIN` が読み取りを示し、権限の検査がパスを示すので読み取りは隠れない。`Struct` でも `LINK` でも名前付きの部分を取り出す記法を 1 つに揃えるためである（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。

### 候補キー参照関数（`@<table><key>`）

Milestone 57 で導入し、対象テーブルの `PRIMARY KEY` または `UNIQUE` 制約の列組から対象行 `Nullable(Struct(...))` を引く静的な式専用関数として定義する（書き込み・削除時の参照整合性を強制する `FOREIGN KEY`［[制約](tables.ja.md#制約)］とは完全に直交する）。

```text
-- 直接呼び出し（単一キー・複合キー）
@customers<id>(o.customer_id)
@products<catalog_id, sku>(o.catalog_id, o.sku)
@billing.orders<order_id>(order_id)

-- パイプライン呼び出し
o.customer_id |> @customers<id>
(o.catalog_id, o.sku) |> @products<catalog_id, sku>

-- 射影との組み合わせ
@customers<id>(o.customer_id).name
@customers<id>(o.customer_id).(id, name, status)
o.customer_id |> @customers<id>.company_id |> @companies<id>.name
```

* **構文と参照対象オブジェクト：**
  * 形式は `@[<schema>.]<table><<k1>, ..., <km>>` とする（`m >= 1`、各識別子は引用符囲み可。`<schema>` 省略時は既定の名前空間 `public` を指す）。
  * 参照対象に指定できるのは通常の **`TABLE` のみ**とする。[`TASK`](tasks.ja.md)・[`EVENT`](events.ja.md)・Stream・Queue を `@` の対象に指定した場合はバインド時に `INVALID_REQUEST` とする。
  * `@<table><k1, ..., km>` 自体は `Func((T1, ..., Tm) -> Nullable(Struct(...)))` 型の式であり、`(<e1>, ..., <em>)` による直接呼び出し、`|>` によるパイプライン適用、`FROM ... LET`（[実行規則](sql.ja.md#実行規則)）による束縛、および `.col` / `.(...)` による後置射影合成の対象になる。
* **静的キー解決と `TENANT KEY` 列の規則：**
  * バインド時に、列集合 `{k1, ..., km}` が対象テーブルの `PRIMARY KEY` またはいずれか 1 つの `UNIQUE` 制約の**宣言列集合**と完全一致することを検証する（`<...>` 内の列の記述順は問わない。呼び出しの第 `i` 引数は `k_i` に対応する）。
    * 対象テーブルに存在しない列名を書いた場合：`OBJECT_NOT_FOUND`。
    * 同じ列名を重複指定した場合、引数の個数が `m` と一致しない場合、または `{k1, ..., km}` が対象テーブルの主キーでも `UNIQUE` 制約でもない場合：`INVALID_REQUEST`。
  * **`TENANT KEY` 列の扱い（[`ON CONFLICT`](sql.ja.md#upsert) と同一）：** `<...>` には対象テーブルの `PRIMARY KEY` または `UNIQUE` 制約で**宣言した列**だけを書く。宣言に含まれない `TENANT KEY` 列は加えない（例：`TENANT KEY (workspace_id)` と `PRIMARY KEY (id)` を持つ `orders` は `@orders<id>(...)`、`TENANT KEY (workspace_id)` と `PRIMARY KEY (workspace_id)` を持つ 1 テナント 1 行の `workspaces` は `@workspaces<workspace_id>(...)` と書く）。
* **テナント・スコープ隔離と権限：**
  * テナント指定（`tenant = (T, id)`）の文および `CROSS TENANT` クエリの `TENANT(T)` 行から `@target<...>` を呼ぶ場合：
    * `target` が同じテナント型 `T` の `TENANT(T)` テーブルであれば、そのテナント区画内のみを物理隔離して読む。別テナントにのみ存在するキー値を渡した場合も `TENANT_MISMATCH` にはせず、通常の `SELECT` と同じく不在（`NULL`）を返す。
    * `target` が `SHARED` テーブルであれば、自ノードのローカル参照ミラー `RefKV` を 1 点引きする。
  * 非テナント文（Global Shard）からは `GLOBAL` テーブルおよび `SHARED` テーブルを参照でき、`SHARED` テーブルの [`SET ttl`](tables.ja.md#宣言の規則) からは `SHARED` テーブルのみを参照できる。異なるテナント型のテーブルへの参照、テナント指定文からの非公開 `GLOBAL` テーブルへの参照、非テナント文、`GLOBAL` / `SHARED` テーブルの `SET ttl`、および `CROSS TENANT` クエリの `TENANT(T)` 以外の行からの `TENANT` テーブルへの参照、および `SHARED` テーブルの `SET ttl` から非 `SHARED` の `GLOBAL` テーブルへの参照は、すべてバインド時に `INVALID_REQUEST` とする（[リンクとテナント](tenants.ja.md#リンクとテナント)）。
  * 文が参照するすべての対象テーブルについて `SELECT` 権限を要する（`SET ttl` では宣言・変更するユーザーにのみ要求し、その後の行書き込みユーザーには要求しない）。
* **返り値型・`NULL` 短絡・存在読み取り計上：**
  * **返り値型：** `FOREIGN KEY` の有無にかかわらず、常に **`Nullable(Struct(...))`** とする。フィールドは対象テーブルの `SELECT *` と同じ宣言順の全有効列（`STORED` 生成列を含み、`_` 始まりのシステム列を除く）とする。
  * **`NULL` と不在の扱い：**
    * 引数 `e1, ..., em` のうち **1 つでも `NULL`** に評価された場合、対象テーブルの KV 読み取りも OCC 読取範囲および [`Watch`](api.ja.md#watch-とウォーターマーク) の記録も一切行わず、ただちに `NULL` を返す。
    * 引数がすべて非 `NULL` であっても、対象キーの行が存在しない場合（および `UNIQUE` 制約を指す参照で対象行側のキー列に `NULL` を含む場合）は `NULL` を返す（このとき不在の主キー点または `UNIQUE` 値組範囲は OCC 読取範囲と `Watch` に記録される）。
    * 親行の存在確認は `@customers<id>(o.customer_id) IS [NOT] NULL` と書く。`@<table><key>(...)` は `.id` のようなキー列のみの参照を含め、`FOREIGN KEY` の有無によらず常に文の入れ子を **1 段**消費し、[`EXPLAIN`](sql.ja.md#explain) に **1 行**出力する（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **1,000 列のテーブル上限と実体化 `Struct`（256 フィールド／16 段）の検査境界：**
  * `@<table><key>(...)` が作る行値は、下の 5 つの境界で値として実体化される場合を除き、テーブル自身の上限（最大 `1,000` 列、各列の型深さ最大 `16` 段）に従う。`.col`・`.(...)`・`IS [NOT] NULL`・`non_null`・`CASE`・`COALESCE`・`FROM ... LET`・ラムダ仮引数などを含む、下の実体化境界に当たらないすべての式では、中間の行値を実体化しない。
  * 次の 5 つの境界で**値として実体化される `Struct`** に対してのみ、`256` フィールドおよび型深さ `16` 段の上限（[型の上限](limits.ja.md#型の上限)）を検査し、超過時はバインド時に `INVALID_VALUE` とする。
    1. `SELECT` または `RETURNING` の出力列。
    2. `ARRAY(...)` または 2 列以上のスカラーサブクエリの要素。
    3. `STRUCT(...)` または複数項目射影 `x.(...)` の構築結果。
    4. 比較演算（`=`・`IS [NOT] DISTINCT FROM`・`[NOT] IN`）、`GROUP BY`、または `DISTINCT` の被演算子。
    5. `JSON` への変換の入力。
  * 無射影の `SELECT @customers<id>(o.customer_id)`（フィールド数が 256 以下かつ型深さが 16 段以下のテーブル）は `SELECT *` と同じく許容し、意図せぬ全列露出の注意喚起は [`osmia lint`](cli.ja.md#osmia-lint) の警告として扱う。
* **記述禁止場所と後続の高階関数エフェクト境界：**
  * `CHECK` 制約、`STORED` 生成列、および `DEFAULT` 式の中で `@<table><key>` を書いた場合は `INVALID_REQUEST` とする（`@<table><key>` を含まない純粋なラムダ・`|>` のみ許可）。
  * `INSERT`・`UPDATE`・`DELETE`・`EMIT`・および [`TASK`](tasks.ja.md#利用者の文) の文（`CANCEL TASK`・`REDRIVE TASK`・`DISMISS TASK` を含む）の `RETURNING` 句において、コミット確定まで値が定まらない列（`_seq`、`_emitted_at`、`_visible_at`、`_caused_by`、`_dead_lettered_at`、およびコミット時確定の `TASK` 節目列）またはそれに依存する式を `@<table><key>(...)` のキー引数に渡すことは、競合検査完了後に別行を読むことになるため `INVALID_REQUEST` とする。
  * 将来の配列高階関数（`array_map`・`array_filter`・`array_all`・`array_any`・`array_filter_map`）を導入する際のエフェクト境界は次の 3 点に固定する。(1) `CHECK`・`STORED` 生成列・`DEFAULT` では `Func` 展開後に `@<table><key>` が 1 つも残らない純粋式のみ許可（残れば `INVALID_REQUEST`）、(2) `SET ttl` では配列高階関数のコールバック内の `@<table><key>` を `INVALID_REQUEST` で禁止、(3) 通常のクエリ・DML ではコールバック内の `@<table><key>` も `ARRAY(SELECT ...)` 内と同じく文の入れ子を 1 段消費し `EXPLAIN` に読み取り行を出力する。

### `Func` 型とパイプラインとラムダ

Milestone 57 で、コンパイル時インライン展開専用の式型 `Func`、`Func` 専用のパイプライン演算子 `|>`、`Func` 上の後置射影合成 `.col` / `.(...)`、およびインライン関数（ラムダ）`{(<param>, ...) -> <expr>}` を導入する。

* **内部式専用型 `Func((T1, ..., Tm) -> R)`（`m >= 1`）：**
  * SQL の `<型>` 構文には `Func` を表すキーワードを持たない。列の型、パラメータの型、`CAST(... AS ...)`、または高階のユーザーラムダ仮引数型に関数型を書いた場合は `SQL_SYNTAX` とする。
  * `SELECT` / `RETURNING` の出力列、`ARRAY[...]`・`MAP[...]`・`STRUCT(...)` の要素やフィールド、比較演算、`GROUP BY`、または `ORDER BY` の対象として未適用の `Func` 値をそのまま置くことはできない（`TYPE_MISMATCH`）。
  * 自己再帰および相互再帰は持たない。第 1 段階（Milestone 57）で `Func` を消費できる位置は、`@<table><key>(...)` の直接呼び出しと `|>` の右辺の 2 か所に限定する。
* **呼び出し構文の 3 名前空間完全分離：**

| 種別 | 呼び出し構文 | 規則 |
| --- | --- | --- |
| 組み込みスカラー関数 | `ident(<args>)` のみ | `\|>` の右辺には置けない。組み込み関数名は予約語にせず大文字・小文字非区別を維持するため、将来の組み込み関数追加で既存の列名や `LET` 変数名が壊れない |
| テーブル候補キー参照 | `@<table><k>(<args>)` または `lhs \|> @<table><k>` | 先頭の `@` により組み込み関数・識別子と構文上完全に分離する |
| ユーザー定義 `Func`（無名ラムダ・`LET` 束縛） | `lhs \|> func` のみ | 無名ラムダの即時関数呼び出し `{(...) -> ...}(...)` および `LET` 変数の関数呼び出し形 `f(...)` は持たない（どちらも `SQL_SYNTAX`。`f(...)` は組み込み関数の呼び出しとして解決し、`LET` の変数名を参照しない）。無名ラムダを `LET` へ括り出しても適用側の構文が変わらない |

* **パイプライン演算子 `lhs |> func_expr`：**
  * **結合性と優先順位：** 左結合とし、文字列連結 `||` および算術演算子（`*`・`/`・`%`・`+`・`-`）より低く、比較演算子（`=`・`!=`・`<`・`<=`・`>`・`>=`）・`[NOT] IN`・`[NOT] BETWEEN`・`[NOT] LIKE`・`IS [NOT] NULL`・`IS [NOT] DISTINCT FROM` より高い。
  * **右辺と組左辺の規則：** `func_expr` は `Func` 型の式でなければならない（非 `Func` 値は `TYPE_MISMATCH`；`$x |> trim()` のような通常関数へのパイプ適用は持たない）。右辺が **2 引数以上の `Func`** である `|>` の直接の左辺には組 `(<e1>, <e2>, ...)`（要素数上限 `256` 個、超過は `INVALID_VALUE`）を書ける。1 引数 `Func` の左辺に組を書いた場合、または組の要素数と仮引数個数が一致しない場合は `TYPE_MISMATCH` とする。
* **後置射影合成 `.col` / `.(<項目>, ...)`：**
  * `.col` および `.(<項目>, ...)` は、`Struct` / `Nullable(Struct)` 値だけでなく、**返り値が `Struct(...)` または `Nullable(Struct(...))` である任意の `Func` 型の式**（`@<table><k>`、`LET` 束縛済み `Func`、ラムダ）に対する後置合成演算子として働く。
  * 優先順位は `|>` より高い（`o.customer_id |> find_customer.name` は `o.customer_id |> (find_customer.name)` と解析される）。
  * 合成後の型は値への射影と同じく、`Func(Args -> Struct(...))` の射影結果（フィールドまたは部分 `Struct` の型 `T`）は `Func(Args -> T)`（非 `Nullable` を保持）、`Func(Args -> Nullable(Struct(...)))` の射影結果（型 `T`）は `Func(Args -> Nullable(T))`（`T` がすでに `Nullable` なら 1 重のまま平坦化）となる。これにより `@customers<id>.name`、`find_customer.name`、`f.addr.city`、`f.(id, name)`、`LET customer_name = @customers<id>.name` が括弧なしで成立する。
* **ラムダ `{(<param>, ...) -> <expr>}`：**

```text
-- 型注釈省略（|> の左辺から型推論、NULL 短絡）
o.customer_id |> @customers<id> |> {(c) -> c.name}

-- 型注釈付き（引数ごとの NULL 短絡／非短絡の切り替え）
(o.price, o.discount) |> {(price DECIMAL(12, 2), discount Nullable(DECIMAL(12, 2))) ->
  price - COALESCE(discount, 0)
}
```

  * **構文と仮引数型：** 引数は **1 個以上必須**とし、0 引数 `{() -> ...}` は `SQL_SYNTAX` とする。各 `<param>` は `<ident>`（型注釈省略）または `<ident> <型>`（型注釈付き）とし、1 つのラムダ内で型注釈の有無を混在させた場合は `SQL_SYNTAX` とする（`{ ... -> ... }` 内に閉じるため JSON 演算子 `->` / `->>` と衝突しない）。仮引数の `<型>` は [`CAST`](types.ja.md#明示的な型変換cast) と同じ**式許容型**とし、`Nullable(Array(T))` および `Nullable(Map(K, V))` を許可し、`Nullable(Nullable(T))`・`Array(Nullable(T))`・`Map(K, Nullable(V))` は `SQL_SYNTAX` とする。
  * **`NULL` 短絡と返り値 `Nullable` 化の統一規則（4 原則）：**
    1. **型注釈省略引数（`{(x) -> ...}`）：** 実引数の型が `T` でも `Nullable(T)` でも、本体内の `x` の型は常に非 `Nullable` の `T` とし、実行時に実引数が `NULL` なら本体を評価せず `NULL` を返す。
    2. **非 `Nullable` 型注釈引数（`{(x T) -> ...}`）：** 実引数として `T` または `Nullable(T)` を受け入れ、実行時に実引数が `NULL` なら本体を評価せず `NULL` を返す。
    3. **`Nullable` 型注釈引数（`{(x Nullable(T)) -> ...}`）：** その引数位置では短絡せず、`NULL` をそのまま本体へ渡す。
    4. **返り値型：** 短絡対象となる非 `Nullable` 仮引数位置に 1 つでも `Nullable` な実引数が渡された場合、または本体 `<expr>` 自身の型が `Nullable` の場合にのみ返り値を `Nullable` で包む（すでに `Nullable` なら 1 重のまま平坦化する）。それ以外は本体の非 `Nullable` 型をそのまま保つ。
  * **値呼び（Call-by-Value）・レキシカル捕捉・集計禁止・スコープ衝突規則：**
    * 実引数式は 1 回の適用につき高々 1 回だけ評価して仮引数へ束縛し、本体内の複数箇所の参照は常に同一の値を共有する（例：`uuidv7() |> {(id) -> STRUCT(id AS primary_id, id AS trace_id)}` の 2 フィールドは同一の UUID になる）。
    * ラムダ本体は、記述位置で可視な `FROM` テーブル／別名・列・先行する `FROM ... LET` 束縛・外側ラムダ仮引数・`$<名前>` パラメータをレキシカルに捕捉できる（再帰不可）。
    * ラムダ本体の中に集計関数（`SUM`・`COUNT` を含む [`defs/functions.txtpb`](../../defs/functions.txtpb) の全 `aggregate` 関数）は書けない（`INVALID_REQUEST`。[評価の順](#評価の順)の「集計関数は短絡より先に全行で評価する」原則との衝突を防ぐためである）。集計結果を外からパイプで流す `SUM(o.amount) |> {(total) -> total * 1.1}` は書ける。
    * **仮引数名の衝突・シャドーイング規則：** ラムダ仮引数名が、同一ラムダ内の他の仮引数名、外側のラムダ仮引数名、可視な `LET` 変数名、または可視な `FROM` 範囲名（別名があれば別名、なければテーブル名）のいずれかと一致する場合は `INVALID_REQUEST` とする。一方、可視な `FROM` テーブルの列名との一致は**許容**し、本体内の無修飾 `<param>` はラムダ仮引数を指し、`FROM` テーブル側の同名列は `<範囲名>.<列名>`（例：`o.price`、別名なしなら `orders.price`）で参照する（将来の `ALTER TABLE ... ADD COLUMN` で既存のラムダが壊れないようにするためである。`FROM` と同一句スコープに置かれる `FROM ... LET` 変数側の列衝突禁止は[実行規則](sql.ja.md#実行規則)を参照）。

### `Map` の参照

* `m[k]` で、`Map(K, V)`（または `Nullable(Map(K, V))`）のキー `k` の値を取り出す。`k` の型は `K`（または `Nullable(K)`）である。例：`attrs['color']`。
* 結果の型は、常に `Nullable(V)` とする。キーがない場合、または `m` もしくは `k` が `NULL` の場合は、`NULL` を返す。`0` や `''`、空の配列、空の `Map` のような既定値は返さない。キーや `Map` がないことを隠さないためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* `Map` の要素の数、キーの有無、キーの一覧は、関数で調べる。一覧は [`defs/functions.txtpb`](../../defs/functions.txtpb)（`length` と `map`）にある。たとえば、`CHECK (length(attrs) <= 20)` で、要素の数を限れる。

### 優先順位

優先順位と結合の向きは [`defs/operators.txtpb`](../../defs/operators.txtpb)（`levels`）にある。先頭の段にあるものほど強く結び付き、同じ段の演算子は結合の向きの順に適用する。

* 「結合しない」演算子は、かっこなしで続けて書けない。`a < b < c` はエラー（`SQL_SYNTAX`）とする。

## 条件式

| 式 | 規則 |
| --- | --- |
| `CASE WHEN <条件> THEN <値> ... [ELSE <値>] END` | 最初に `TRUE` になった分岐の値を返す。`ELSE` を省略してどれも一致しない場合は `NULL` とする。全分岐の `Nullable` を除いた型は一致しなければならない |
| `CASE <式> WHEN <値> THEN <値> ... [ELSE <値>] END` | `<式> = <値>` で順に比較する（`NULL` との比較は `UNKNOWN` になり一致しない） |
| `COALESCE(e1, e2, ...)` | 引数を左から評価し、最初の `NULL` でない値を返す。すべて `NULL` なら `NULL` とする。全引数の `Nullable` を除いた型は一致しなければならない |
| `NULLIF(a, b)` | `a = b` が `TRUE` なら `NULL`、そうでなければ `a` を返す。`a` と `b` の `Nullable` を除いた型は一致しなければならない |

### 組の `[NOT] IN`

```sql
SELECT * FROM order_lines
WHERE (order_id, line_no) IN ((1, 1), (1, 2), (2, 1));

SELECT * FROM shipments AS s
WHERE (s.warehouse, s.sku) IN (SELECT r.warehouse, r.sku FROM recalls AS r);
```

* `(<式>, <式>, ...)` は、2 個以上の式の組である。組は、`[NOT] IN` の左辺、左辺が組の `[NOT] IN (<式>, ...)` の一覧の要素、および Milestone 57 以降の **2 引数以上の `Func` を右辺に持つパイプライン演算子 `|>` の直接の左辺**（[`Func` 型とパイプラインとラムダ](#func-型とパイプラインとラムダ)。1 引数 `Func` の左辺や引数個数不一致は `TYPE_MISMATCH`）にだけ書ける。それ以外の場所に書いた組は、エラー（`INVALID_REQUEST`）とする。
* 組の式は 256 個までとする。257 個以上の組は、エラー（`INVALID_VALUE`）とする（[型の上限](limits.ja.md#型の上限)）。
* 一覧の要素は、どれも左辺と同じ数の式の組である。組でない要素、式の数が左辺と違う組、および列の数が左辺の式の数と違う `<query>` は、エラー（`INVALID_REQUEST`）とする。
* 同じ位置の式（`<query>` では同じ位置の列）は、`=` のオペランドと同じ規則で型をそろえる。比べられない型の組み合わせは、エラー（`TYPE_MISMATCH`）とする。
* 2 つの組は、位置ごとの `=` を `AND` でつないだ 3 値論理で比べる。どこかの位置が `FALSE` なら `FALSE`、そうでなくどこかの位置が `UNKNOWN` なら `UNKNOWN`、すべての位置が `TRUE` なら `TRUE` である。`IN` と `NOT IN` は、この比べ方で、値の並びの `[NOT] IN` と同じ規則に従う（[`NULL`](types.ja.md#null)）。
  * 例：`(5, 9) NOT IN ((1, NULL))` は `TRUE` である。`5 = 1` が `FALSE` なので、組の比較は `FALSE` になる。`(1, 9) NOT IN ((1, NULL))` は `UNKNOWN` である。`1 = 1` が `TRUE` で、`9 = NULL` が `UNKNOWN` なので、組の比較は `UNKNOWN` になる。
  * 理由：組の中の `NULL` は、その位置の比較だけを `UNKNOWN` にする。ほかの位置で値が違う組は、`NULL` があっても一致しないことが決まる。
* 組の `IN` が読む範囲を狭める規則は、[索引の選び方](sql.ja.md#索引の選び方)にある。

## 入れ子の結果

```sql
SELECT t.id,
       (SELECT d.body, d.updated_at
        FROM task_details AS d
        WHERE d.task_id = t.id)                AS detail,
       ARRAY(SELECT tt.tag.id, tt.tag.name, tt.tag.color
             FROM task_tags AS tt
             WHERE tt.task_id = t.id
             ORDER BY tt.tag.name ASC)         AS tags,
       ARRAY(SELECT s.seq, s.title, s.done
             FROM subtasks AS s
             WHERE s.task_id = t.id
             ORDER BY s.seq ASC)               AS subtasks
FROM tasks AS t
WHERE t.id = $id;
```

* **スカラーサブクエリ `(<query>)`（0..1 件）：**
  * クエリは外側のクエリを参照できる。実行結果が 2 行以上になった場合は、エラー（`VALUE_OUT_OF_RANGE`）とする。
  * 選択リストの列が 1 つで型が `T` の場合は、結果の型を `Nullable(T)`（`T` がすでに `Nullable` なら `T`）とし、0 行のときは常に `NULL`、1 行のときはその列の値を返す。
  * 選択リストの列が 2 つ以上の場合は、`ARRAY(<query>)`（0..N 件）の 0..1 双対として、結果の型を **`Nullable(Struct(<名前> T, ...))`** とする。0 行のときは `NULL`、1 行のときは各列をフィールドに持つ `Struct` を返す。1 対 1 の子テーブルや `SHARED` 共有マスタから複数列をまとめて引く用途にそのまま使える。
* **配列サブクエリ `ARRAY(<query>)`（0..N 件）：**
  * クエリの行から配列を作る。クエリは外側のクエリを参照できる。
  * 選択リストの列が 1 つで、その型が `T` の場合は、結果の型を `Array(T)` とする。列が 2 つ以上の場合は、`Array(Struct(<名前> T, ...))` とする。
  * 列が 1 つで、その型が配列の要素になれない型（`Nullable`、`Array`、`JSON`）の場合は、エラー（`TYPE_MISMATCH`）とする（[配列](types.ja.md#配列arrayt)）。列が 2 つ以上の場合は、それぞれの列が `Struct` のフィールドになるので、どの型でもよい。
  * 行のないクエリは、空の配列を返す。
  * 要素の順は、クエリの `ORDER BY` で決まる。`ORDER BY` がなければ、文の行と同じく、順は決めない（[行の順序](sql.ja.md#行の順序)）。
* **2 列以上のスカラーサブクエリと `ARRAY(<query>)` に共通のフィールド名規則：** フィールドの名前は、列の名前、単純な `.` チェーンや複数項目射影の既定末尾名（[リンクをたどる](#リンクをたどる)）、または `AS` の後の名前である。名前のない列がある場合、または同じ名前の列が 2 つある場合は、エラー（`INVALID_REQUEST`）とする。
* リンクを逆向きにたどる専用構文は持たない。1 対多・多対多の子の一覧は `ARRAY(<query>)` で、1 対 1 の関連行や子の件数・合計はスカラーサブクエリ `(<query>)` で書く。
  * 理由：1 つの子のテーブルが同じ親を指すリンクを 2 つ持つと逆向きの名前が 2 つ要り、絞り込み・順・件数にもそれぞれ新しい句が要る。`(<query>)` と `ARRAY(<query>)` はそれらをすでに持つ（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* サブクエリが組み立てる `Struct` や配列は式が計算する値であり、組み立てる間に保持する行は文の作業メモリに数える。どちらの上限も、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
* 結果は、Protobuf では `StructValue`（または `StructValue` を要素に持つ `ArrayValue`）で返す。フィールドの名前と型は、`Column.type` にある（[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)）。

## 評価の順

式は、次の規則で評価したものとして扱う。「評価しない」とは、その式のエラーが起きない、という意味である。

| 式 | 規則 |
| --- | --- |
| `CASE` | `WHEN` を上から順に評価する。一致した後の `WHEN` と、選ばれなかった分岐の値は、評価しない |
| `COALESCE` | 引数を左から評価する。最初の `NULL` でない値より後ろの引数は、評価しない |
| `AND` | 左辺を先に評価する。左辺が `FALSE` なら、右辺を評価しない |
| `OR` | 左辺を先に評価する。左辺が `TRUE` なら、右辺を評価しない |
| `AGG(...) FILTER (WHERE <条件>)` | `<条件>` を先に評価する。`<条件>` が `FALSE` または `NULL` なら、集計関数の引数式を評価しない |

```sql
-- どれも、x = 0 の行で失敗しない
SELECT CASE WHEN x = 0 THEN 0 ELSE 10 / x END FROM t;
SELECT * FROM t WHERE x <> 0 AND 10 / x > 1;
SELECT 10 / x FROM t WHERE x <> 0;
```

* `WHERE` で除かれた行については、他の句の式を評価しない。
* `UPDATE` と `DELETE` で `ORDER BY` と `LIMIT` が選ばなかった行については、`SET`、`RETURNING`、生成列、`CHECK` 制約の式を評価せず、自動採番もしない（[`UPDATE` と `DELETE`](sql.ja.md#update-と-delete)）。`ORDER BY` の式は、`WHERE` を通ったすべての行について評価する。
* 1 つの `SELECT` の選択リストの項目のうち、`ORDER BY` と `DISTINCT` が使わないものは、`LIMIT` または[ページング](api.ja.md#ページング)の 1 ページが返す行についてだけ評価する。サブクエリ、`ARRAY(<query>)`、パスも、これに従う。
  * 他の行について、それらのエラーは起きない。それらが読む範囲も、トランザクションの読んだ範囲に入らない（[競合の条件](transactions.ja.md#競合の条件)）。
  * 理由：読む量と読んだ範囲が、候補の行の数で増えず、実行のしかたにもよらず、文だけで決まるようにするためである。
* 定数だけの式も、同じ規則に従う。`CASE WHEN x > 0 THEN x ELSE 1 / 0 END` は、`ELSE` が選ばれた行があるときだけ、失敗する。
* この規則は、`CHECK` 制約と生成列の式にも当てはまる。
* 文の検査のエラー（文法、名前、型）は、この規則の対象ではない。評価の前に、文の全体について起きる。
* `AND` と `OR` の順を保証するのは、条件を前に置いて、後ろの式を守る書き方を、そのまま使えるようにするためである。条件の順を入れ替える最適化は、しない（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。

次のことは、保証しない。

* 集計関数の引数は、`CASE` の分岐の中に書いても、`WHERE` を通ったすべての行について評価する。集計は、`CASE` より先に計算するためである。
  * 例：`CASE WHEN min(n) > 0 THEN avg(a / n) END` は、`n = 0` の行があれば失敗する。`avg(CASE WHEN n > 0 THEN a / n END)` と書けば、失敗しない。
* 結果に要らない式のエラーが、必ず起きるとは限らない。
  * 例：`WHERE 10 / x > 1 AND y = 5` で、`y` の索引で除かれた行は、`10 / x` を評価しない。その行が `x = 0` でも、失敗しない。

## スカラー関数

組み込みのスカラー関数の一覧と型は [`defs/functions.txtpb`](../../defs/functions.txtpb) にある。特に断りのない限り、引数のいずれかが `NULL` の場合は `NULL` を返す。

### `NULL` の剥がし（`non_null`）

```sql
SELECT t.id, non_null(t.assignee_id) AS assignee_id
FROM tasks AS t
WHERE t.assignee_id IS NOT NULL;
```

* `non_null(<式>)` は、`Nullable(T)` 型の式を受け取り、非 `Nullable` の `T` 型として値を返す。`Nullable` でない型の式を渡した場合はエラー（`TYPE_MISMATCH`）とする。
* 評価した結果が `NULL` であった場合は、エラー（`NOT_NULL_VIOLATION`。列の制約違反ではないため `metadata` の `objectType`、`objectName`、`column` は付けない）とする。
* [評価の順](#評価の順)が保証する短絡評価（`WHERE` での絞り込み、`AND` / `OR` の左辺、`CASE` の分岐条件）と組み合わせることで、事前条件で `NULL` を除外した式の結果型を静的に非 `Nullable` の `T` へ確定させる用途に使う。

### 文字列とバイト列

* `lower` と `upper` が使う Unicode のデータは、[組み込みのデータ](operations.ja.md#組み込みのデータ)にある。

### 数値

* `round` と `round_half_even` の `s` には、整数リテラルを書く。それ以外の式を書いた場合は、エラー（`TYPE_MISMATCH`）とする。`s` は結果の型を決めるので、文を検査するときに値が決まっている必要があるためである。
* `s` は 0 以上 38 以下とする。範囲の外は、エラー（`VALUE_OUT_OF_RANGE`）とする。
* 結果の型の全体の桁数を 38 とするのは、`s` が `s0` より大きい場合に、`DECIMAL(p, s)` では整数部の桁が収まらないためである。
* `FLOAT64` の `x` は、文字列にした形（[文字列との変換](types.ja.md#文字列との変換)）の 10 進数を `s` 桁に丸め、その数に最も近い `FLOAT64` を返す。たとえば、`round(2.675e0, 2)` は `2.68` を返す。
  * 理由：`2.675e0` の 2 進数の値は、`2.675` より少し小さい。値そのものを丸めると、見えている数と違う向きに丸まるためである。

### 時刻

```sql
-- 運用調査：現地タイムゾーンの日時・時間帯で絞り込む（列を裸のまま保つため索引が効く）
SELECT id, created_at
FROM orders
WHERE created_at >= parse_timestamp('2026-12-11 12:00', 'Asia/Tokyo')
  AND created_at <  parse_timestamp('2026-12-11 13:00', 'Asia/Tokyo');

-- アプリケーション：DATE パラメータとタイムゾーンパラメータから 1 日の半開区間を作る
SELECT id, created_at
FROM orders
WHERE created_at >= to_timestamp($target_date, $tz)
  AND created_at <  to_timestamp($target_date + 1d, $tz);
```

* `NOW()` が返す時刻の決まり方、OS の時計が狂ったときの振る舞い、テスト時の仮想時計の振る舞いは、[時刻](transactions.ja.md#時刻)にある。
* DML のジョブの中の `NOW()` は、[処理のしかた](jobs.ja.md#処理のしかた)にある。
* 評価した瞬間の時刻を返す関数と、コミットした時刻を行に書き込む機能は持たない。変更をコミット順に追いかける場合は Stream を使う。
* 名目型の引数と結果の型は、[名目型](types.ja.md#名目型)にある。
* タイムゾーンを引数 `tz` に取る関数（`to_date`、`to_timestamp`、`parse_timestamp`、および `TIMESTAMP` に対する `date_trunc`・`date_part`。実装する Milestone で [`defs/functions.txtpb`](../../defs/functions.txtpb) と [`defs/operators.txtpb`](../../defs/operators.txtpb) に反映する）では、`tz` に任意の `STRING` の式（文字列リテラル、パラメータ `$<名前>`、列参照など）を書ける。`tz` にはバイナリに含めたタイムゾーンの規則（[組み込みのデータ](operations.ja.md#組み込みのデータ)）にある IANA Time Zone Database の名前（例：`'Asia/Tokyo'`、`'UTC'`）を指定し、`'+09:00'` のような固定オフセット表記は受け付けない（[cron 式](types.ja.md#cron-式)のタイムゾーンと指定方法を 1 つに揃える。[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。知らない名前はエラー（`INVALID_VALUE`）とする（文字列リテラルの場合は文の検査時に、それ以外の式の場合は評価時に判定する）。
* **`to_date(ts, tz)`（`TIMESTAMP, STRING` → `DATE`）：** 瞬間 `ts` がタイムゾーン `tz` のグレゴリオ暦で属する日付を返す。現地暦の年が `9999` を超える場合（例：`TIMESTAMP '9999-12-31T23:59:59.999999Z'` を `'Asia/Tokyo'` で変換した場合）はエラー（`VALUE_OUT_OF_RANGE`）とする。
* **`to_timestamp(d, tz)`（`DATE, STRING` → `TIMESTAMP`）：** タイムゾーン `tz` で暦日 `d` が始まる瞬間（`00:00:00`。夏時間の切り替えで `00:00:00` が存在しない日は、その日の最初に存在する瞬間）を返す。結果が `TIMESTAMP` の値域を超える場合（例：`DATE '0001-01-01'` を `'Asia/Tokyo'` で変換した場合）はエラー（`VALUE_OUT_OF_RANGE`）とする。第 1 引数の型が `DATE` に 1 つに定まるため、`to_timestamp('2026-12-11', 'Asia/Tokyo')` の文字列リテラルは `DATE` リテラルとして扱われ、`$<名前>` も `DATE` に推論される（[定数リテラルの型](types.ja.md#定数リテラルの型)）。
* **`parse_timestamp(s, tz)`（`STRING, STRING` → `TIMESTAMP`）：** 曖昧さのない表記揺れを許容して日時文字列 `s` を解釈し、瞬間を返す。
  * `s` と `tz` のいずれも `NULL` でない場合、`s` にオフセットが含まれているかどうかにかかわらず常にまず `tz` が既知の IANA タイムゾーン名であることを検証し、不正ならエラー（`INVALID_VALUE`）とする（オフセット付きの入力だけでテストしたときに `tz` の綴り誤りが隠れないようにするためである）。
  * `s` は前後の ASCII 空白（`' '`、`\t`、`\r`、`\n`）を除いたうえで、次の構成を受け付ける。
    * **日付部（必須）：** 4 桁の年を先頭に置く `YYYY-M-D` または `YYYY/M/D`（月と日は `1`〜`2` 桁、同じ文字列内の区切り文字は `-` か `/` の一方に揃える。存在しない暦日は `INVALID_VALUE`）。
    * **時刻部（省略可）：** 日付部の直後に `T`、`t`、または 1 つ以上の ASCII スペースを挟んで `H:MM`（秒は `00` とする）または `H:MM:SS[.f...]`（時は `1`〜`2` 桁、分と秒は `2` 桁、小数部は `1`〜`9` 桁で 7 桁目以降はマイクロ秒に切り捨てる。秒が `60` のうるう秒は `INVALID_VALUE`）。
    * **オフセット部（時刻部があるときのみ省略可）：** 時刻部の末尾（0 個以上の ASCII スペースを挟んでよい）に `Z`、`z`、`±hh:mm`、`±hhmm`、または `±hh`（`hh` は `00`〜`23`、`mm` は `00`〜`59`）。
  * オフセット部がある場合は、そのオフセットが表す瞬間を返す。オフセット部がなく時刻部がある場合は、`tz` における現地時刻として瞬間を求め、夏時間の切り替え等で現地時刻が存在しない場合または 2 回ある場合はエラー（`INVALID_VALUE`）とする。時刻部がない（日付部のみの）場合は、`to_timestamp` と同じ規則で `tz` におけるその日が始まる瞬間を返す（日付部のみにオフセットを付けた文字列は `INVALID_VALUE`）。
  * 上記以外の表記（2 桁の年、`MM/DD/YYYY` や `DD/MM/YYYY` のように年が先頭にない日付、`PST` や `CST` のような英字タイムゾーン略称など）はエラー（`INVALID_VALUE`）とし、求まった瞬間が `TIMESTAMP` の値域を超える場合はエラー（`VALUE_OUT_OF_RANGE`）とする。
* **`date_trunc` と `date_part`：** 第 1 引数 `unit` には文字列リテラルだけを書ける（それ以外の式は `TYPE_MISMATCH`、知らない `unit` は `INVALID_VALUE`）。`'week'` は ISO 8601 の月曜始まり、`'dow'` は ISO 8601 の曜日（月曜 `1`〜日曜 `7`）とする。
  * **`TIMESTAMP` に対する形（3 引数、`tz` 必須）：** `date_trunc(unit, ts, tz)`（結果型 `TIMESTAMP`、`unit` は `'year'`・`'quarter'`・`'month'`・`'week'`・`'day'`・`'hour'`・`'minute'`・`'second'`）は `ts` を `tz` の暦における `unit` の開始時刻（`00:00:00` が存在しない日はその日の最初に存在する瞬間）へ切り捨て、結果が `TIMESTAMP` の値域を超える場合はエラー（`VALUE_OUT_OF_RANGE`）とする。`date_part(unit, ts, tz)`（結果型 `INT64`、`unit` は `'year'`・`'quarter'`・`'month'`・`'day'`・`'hour'`・`'minute'`・`'second'`・`'dow'`）は `tz` の暦における要素を返す。`TIMESTAMP` に対して `tz` を省略する 2 引数の形は持たない。
  * **`DATE` に対する形（2 引数、`tz` なし）：** `date_trunc(unit, d)`（結果型 `DATE`、`unit` は `'year'`・`'quarter'`・`'month'`・`'week'`）は `d` をその `unit` の開始日に切り捨て（値域外は `VALUE_OUT_OF_RANGE`）、`date_part(unit, d)`（結果型 `INT64`、`unit` は `'year'`・`'quarter'`・`'month'`・`'day'`・`'dow'`）は `d` の要素を返す。
* **`add_months(d, months)`（`DATE, INT64` → `DATE`）：** 暦日 `d` を `months` か月（負数も可）ずらした日付を返す。移動先の月に同じ日が存在しない場合は、その月の末日に丸める（例：`add_months(DATE '2026-01-31', 1)` は `DATE '2026-02-28'`）。結果が `DATE` の値域を超える場合はエラー（`VALUE_OUT_OF_RANGE`）とする。
* **`time_bucket(width, ts [, origin])`：** `width` が 0 以下の場合はエラー（`INVALID_VALUE`）とする。結果が `TIMESTAMP` の値域を超える場合はエラー（`VALUE_OUT_OF_RANGE`）とする。
* **索引の範囲条件：** `WHERE to_date(col, 'Asia/Tokyo') = DATE '2026-12-11'` のように列を関数で包んだ条件を、エンジンが裏で範囲条件へ書き換えて索引に当てることはしない（[索引の選び方](sql.ja.md#索引の選び方)）。上の例のように列を裸のまま左辺に置き、右辺の境界値を `parse_timestamp` または `to_timestamp` で表すことで、走査範囲・[`EXPLAIN`](sql.ja.md#explain)・競合範囲が文面と 1 対 1 に一致する。

### `SCHEDULE`

[`SCHEDULE`](types.ja.md#schedule) 型の値を組み立て、切り替え、検査する純粋関数を提供する（実装する Milestone で [`defs/functions.txtpb`](../../defs/functions.txtpb) に加える）。いずれの関数も引数のどれかが `NULL` なら `NULL` を返す。

* **`cron(expr, tz)`（`STRING, STRING` → `SCHEDULE`）：** 5 欄の [cron 式](types.ja.md#cron-式) `expr` と IANA タイムゾーン名 `tz` から稼働中の `SCHEDULE` 値を返す（最小間隔 1 分未満、書けない式、未知のタイムゾーンは `INVALID_VALUE`）。
* **`every(interval)`（`INTERVAL` → `SCHEDULE`）：** `1m` 以上 `365d` 以下の期間 `interval` から稼働中の `SCHEDULE` 値を返す（範囲外は `INVALID_VALUE`）。
* **`schedule_pause(s)` / `schedule_resume(s)`（`SCHEDULE` → `SCHEDULE`）：** 規則を保ったまま停止状態（`PAUSED `）へ切り替える、または稼働状態へ戻す。
* **`schedule_is_paused(s)`（`SCHEDULE` → `BOOL`） / `schedule_kind(s)`（`SCHEDULE` → `STRING`）：** 停止中かどうか、および種類（`'CRON'` または `'EVERY'`）を返す。
* **`schedule_next(s, ts)`（`SCHEDULE, TIMESTAMP` → `Nullable(TIMESTAMP)`）：** 稼働中の `'CRON'` 値について瞬間 `ts` より後の最初の予定時刻を返す。停止中の値および `'EVERY'` 値では `NULL` を返す（[`SCHEDULE`](types.ja.md#schedule)）。

### `JSON`

`json_value`、`json_query`、`json_exists`、`json_object`、`json_array` は、SQL:2016 の関数の名前を使う。引数の書き方と意味は、[`defs/functions.txtpb`](../../defs/functions.txtpb)（`json`）とこの節が定める。`json_contains`、`json_set`、`json_remove` は、標準にない関数である。パスには、SQL/JSON path の一部を使う（[パス](#パス)）。

* 読む関数の結果は[読む関数の結果](#読む関数の結果)に、包含は[包含](#包含)に、書き換える関数の規則は [`json_set`](#json_set) と [`json_remove`](#json_remove) にある。
* `json_object` の値、`json_array` の要素、`json_set` の `value` に渡した SQL の `NULL` は、JSON の `null` として格納する（式全体を `NULL` にはしない）。
* これらの値引数には、`STRING` 以外のキーを持つ `Map` を除く、すべての型を渡せる。`BOOL` は真偽値、数値型は JSON 数値、`STRING` は文字列、`UUID`・`TIMESTAMP`・`DATE`・`INTERVAL` は[文字列との変換](types.ja.md#文字列との変換)の形の文字列、`BYTES` は Base64 の文字列（RFC 4648 の標準の文字と、`=` の詰め物を使う）、`JSON` はそのまま、`Array(T)` は JSON 配列として格納する。`Struct` は、フィールドの名前をキーにした JSON オブジェクトとして、`Map(STRING, V)` は JSON オブジェクトとして格納する。[名目型](types.ja.md#名目型)は、その基底スカラー型と同じ形で格納する。

#### パス

* `path` は `STRING` の式である。次の 3 つを並べて書く。

| 書き方 | 意味 |
| --- | --- |
| `$` | 文書の全体。パスの先頭に必ず書く |
| `.<キー>` または `."<キー>"` | オブジェクトの、そのキーの値 |
| `[<n>]` | 配列の `n` 番目の要素。0 から数える |

* `.<キー>` と書けるのは、キーが ASCII の英字、数字、`_` だけからなり、数字で始まらない場合である。それ以外のキーは `."<キー>"` と書く。`"` の中は、JSON の文字列と同じ規則でエスケープする。
* `<n>` は、0 以上の 10 進数の整数で書く。
* パスに空白は書けない。
* これ以外の書き方（`[*]`、`.*`、`..`、`last`、`[1 to 3]`、`?()` のフィルタ、`.size()` などのメソッド、`lax` と `strict`）は使えない。使った場合と、パスの書き方が誤っている場合は、エラー（`INVALID_VALUE`）とする。
* そのため、1 つのパスが指す値は、多くても 1 つである。
* パスは、書いたとおりにたどる。次の場合は「一致しない」とし、エラーにはしない。
  * オブジェクトでない値に `.<キー>` を使った。
  * そのキーがない。
  * 配列でない値に `[<n>]` を使った。
  * `n` が要素の数以上である。
* **原則の例外（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** SQL/JSON path の既定の動作（lax）は、配列を自動で開き、配列でない値を配列とみなす。OsmiaDB は、これをしない。パスが指す値が、文書の形によって黙って変わるのを避けるためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* `Array(T)` の添字は 1 から数える（[配列の添字](#配列の添字)）。パスの `[<n>]` は、SQL/JSON path の規則に合わせて 0 から数える。

#### 読む関数の結果

| パスが指す値 | `json_value` | `json_query` | `json_exists` |
| --- | --- | --- | --- |
| 文字列 | 文字列の中身。引用符を付けず、エスケープを解く | その値 | `TRUE` |
| 数値 | 書かれたままの形の文字列 | その値 | `TRUE` |
| `true`、`false` | `'true'`、`'false'` | その値 | `TRUE` |
| `null` | `NULL` | JSON の `null` | `TRUE` |
| オブジェクト、配列 | `NULL` | その値 | `TRUE` |
| 一致しない | `NULL` | `NULL` | `FALSE` |

* `json_value` が `NULL` を返す場合は 3 つあり、結果からは区別できない。区別するには、`json_exists` か `json_query` を使う。

#### 包含

`json_contains(doc, candidate)` は、`doc` が `candidate` を包含するかを返す。包含は、2 つの値の種類の組み合わせごとに決める。

| `doc` と `candidate` | 包含する条件 |
| --- | --- |
| どちらもオブジェクト | `candidate` のすべてのキーが `doc` にある。かつ、それぞれのキーで、`doc` の値が `candidate` の値を包含する |
| どちらも配列 | `candidate` のすべての要素について、それを包含する要素が `doc` にある。順序と重複は問わない |
| どちらもスカラー（文字列、数値、`true`、`false`、`null`） | 2 つの値が `=` で等しい（[`JSON`](types.ja.md#json)） |
| 上記以外 | 包含しない |

* どのオブジェクトも `{}` を包含する。どの配列も `[]` を包含する。
* 配列は、スカラーを包含しない。配列の中に値があるかを調べるときは、`candidate` も配列で書く。
* 例：`json_contains(body, '{"items":[{"sku":"x"}]}')` は、`items` の配列の中に、`sku` が `"x"` のオブジェクトがあれば `TRUE` を返す。
* 例：`json_contains(JSON '[1,2]', '[2]')` は `TRUE` を返す。`json_contains(JSON '[1,2]', '2')` は `FALSE` を返す。

#### `json_set`

`json_set(doc, path, value)` は、`doc` の `path` の位置を `value` にした、新しい `JSON` を返す。パスを先頭からたどり、最後の位置に `value` を置く。

| たどる先 | あるとき | ないとき |
| --- | --- | --- |
| オブジェクトのキー（`.<キー>`） | 途中なら、その値へ進む。最後なら、値を置き換える | キーを足す。途中なら、空のオブジェクトを値にして進む |
| 配列の要素（`[<n>]`） | 途中なら、その値へ進む。最後なら、値を置き換える | エラー（`INVALID_VALUE`） |

* オブジェクトでない値に `.<キー>` を使った場合と、配列でない値に `[<n>]` を使った場合は、エラー（`INVALID_VALUE`）とする。JSON の `null` も、オブジェクトや配列としては扱わない。
* 配列を伸ばすことはしない。
* パスが `$` だけの場合は、`value` を JSON にした値を返す。
* 例：`json_set(JSON '{}', '$.a.b', 1)` は `{"a":{"b":1}}` を返す。

#### `json_remove`

`json_remove(doc, path)` は、`doc` から `path` の位置の値を除いた、新しい `JSON` を返す。

* パスがオブジェクトのキーに一致した場合は、そのキーと値を除く。
* パスが配列の要素に一致した場合は、その要素を除く。後ろの要素は、前に詰める。
* パスが一致しない場合は、`doc` をそのまま返す。エラーにはしない。除きたい値がすでにないので、求めた結果と同じだからである。
* パスが `$` だけの場合は、エラー（`INVALID_VALUE`）とする。
* 例：`json_remove(JSON '{"a":1,"b":2}', '$.a')` は `{"b":2}` を返す。`json_remove(JSON '["a","b","c"]', '$[1]')` は `["a","c"]` を返す。

### 配列

一覧は [`defs/functions.txtpb`](../../defs/functions.txtpb)（`array`）にある。`has`、`has_any`、`has_all` で非 `NULL` の配列と非 `NULL` の要素（`NULL` フィールドを含む `Struct` 要素を含む）を比べるときの要素一致は、`=` 比較の評価結果が `TRUE` になるときに限り一致とし、`FALSE` または `UNKNOWN` のときは不一致（`FALSE`）とする。

### ID の生成

```sql
CREATE TABLE orders (
  id     UUID DEFAULT uuidv7(),
  amount DECIMAL(12, 2),
  PRIMARY KEY (id)
);
```

一覧は [`defs/functions.txtpb`](../../defs/functions.txtpb)（`id`）にある。

* どちらの値も、関数を評価した時点で決まる。コミットのときではない。
* `uuidv7()` の値は、インスタンス全体で、生成した順に大きくなる。同時に実行する文の間でも、OS の時計が戻っても、同じである。コミットした順とは、一致しないことがある。行を追いかける処理には、自動採番と同じ注意が当てはまる（[自動採番](tables.ja.md#自動採番)）。
* リーダーが替わっても、再起動しても、新しい値は、コミットしたトランザクションが書いたどの値よりも大きい。後から挿入した行のキーが大きくなり、新しい値が保存したキーと等しくならないようにするためである。
* クライアントに返しただけの値は、この約束に含めない。`Query`、書き込みのない一括、コミットしなかったトランザクションが返した値である。OS の時計が戻った状態で再起動すると、その後の値が、それより小さくなることがある。利用者は、これに頼らない。
* 一括トランザクションをサーバーがやり直した場合は、やり直すたびに新しい値になる。

文は、関数を呼ぶ場所ごとに、次の回数だけ評価する。評価するたびに、新しい値を返す。

| 呼ぶ場所 | 評価する回数 |
| --- | --- |
| 列の `DEFAULT` | 既定値を使う行またはイベントごとに 1 回 |
| `INSERT ... VALUES`、`EMIT ... VALUES` の値 | `VALUES` の組ごとに 1 回 |
| `SELECT` の選択リスト（`INSERT ... SELECT` を含む）、`RETURNING` | 文が出す行ごとに 1 回 |
| `UPDATE` の `SET` | 変える行ごとに 1 回 |
| `EMIT` の句 | 出すイベントごとに 1 回 |
| `uuidv7()` か `uuidv4()` を既定値にした列を足す `ALTER TABLE` | 値を埋める既存の行ごとに 1 回 |
| 上にない場所（`WHERE`、集計関数の引数など） | その式を評価する行ごとに 1 回。評価するかどうかは、[評価の順](#評価の順)に従う |

* サブクエリの中の呼び出しは、サブクエリを外側の行ごとに評価したものとして数える。外側のクエリの列を参照しないサブクエリでも、同じである。
* 1 つの文に書いた複数の呼び出しは、同じ行でも、それぞれ別の値を返す。ただし、Milestone 57 の[値呼びラムダ `e |> {(x) -> ...}`](#func-型とパイプラインとラムダ) または行ローカル束縛 `FROM ... LET x = e`（[実行規則](sql.ja.md#実行規則)）で 1 つの束縛変数 `x` に評価結果を束縛し、同じ行の中で `x` を複数回参照した場合は、`e` の評価は到達時に 1 回だけ行われて同じ UUID 値を共有する（一方、`@<table><key>(uuidv7())` のようにインライン引数に `uuidv7()` / `uuidv4()` を直接書いた複数の呼び出しは共通部分式集約を行わず、それぞれ別に評価する）。
* 呼び出しを、計画の段階で一度だけ評価して定数に置き換えることはしない。置き換えると、多くの行に同じ値が入り、主キーでは違反になり、一意でない列では誤りが黙って残るためである。

## 集計関数

一覧と各関数の型・規則は [`defs/functions.txtpb`](../../defs/functions.txtpb)（`aggregate`）にある。

* **条件付き集計（`FILTER (WHERE <条件>)`）：**
  * すべての集計関数呼び出し（`count(*)` および `DISTINCT` 付きを含む）の直後に `FILTER (WHERE <条件>)` を書ける。`<条件>` の型は `BOOL` または `Nullable(BOOL)` でなければならず（それ以外は `TYPE_MISMATCH`）、`<条件>` の中に集計関数は書けない（`INVALID_REQUEST`）。
  * `<条件>` が `TRUE` になった行だけを集計器へ渡し、`FALSE` または `NULL` の行では引数式を評価しない（[評価の順](#評価の順)）。条件を満たす行が 0 行のときは、その集計関数の空入力の結果（`count` と `approx_count_distinct` は `0`、それ以外は `NULL`）を返す。
  * **原則の例外（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）：** `CASE WHEN` でも多くの条件付き集計を書けるが、`count(CASE WHEN cond THEN 1 ELSE 0 END)` のように `ELSE 0` が非 `NULL` として全行数えられてしまう誤用を防ぎ、`count(*)` や複数列の `percentile`・`approx_percentile` に対する条件絞り込みを列バッチ（`ColBatch`）の選択ビットマスクへ直接対応させるため、SQL 標準の `FILTER` 句を採用する（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* **厳密パーセンタイル（`percentile(x, p)`）：**
  * `p` には `0.0` 以上 `1.0` 以下の定数リテラルだけを書ける。範囲外は `VALUE_OUT_OF_RANGE`、リテラル以外は `TYPE_MISMATCH` とする。
  * `percentile` が保持する値は、1 つの文の作業メモリの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）に数える。近似アルゴリズムは使わず、同じ入力から常に同じ値を返す。
* **決定論的スケッチ集計（`approx_count_distinct(x)`、`approx_percentile(x, p)`）：**
  数千万〜1 億行規模のテーブル上で作業メモリ上限（`64 MiB`）を超えずにユニーク数とパーセンタイルを算出するため、行の入力順・バッチ区切り・`CROSS TENANT` のシャード分割に一切依存しない**完全可換（結合順序不変）かつビット単位で決定論的**なスケッチ関数を提供する（実装する PR で [`defs/functions.txtpb`](../../defs/functions.txtpb) に加える）。
  * **`approx_count_distinct(x)`（結果型 `INT64`、空入力 `0`）：** `=` 比較を持つ任意の型の式を受け取り、`NULL` を無視する。各値を型ごとの正規化バイト列（`-0.0` は `+0.0`、`DECIMAL` と `JSON` 数値は末尾ゼロを除いた正規 10 進表現、`Map` はキー昇順）に変換したうえで固定シード `xxHash64(seed = 0)` と精度 $p = 14$（$16,384$ レジスタ、標準誤差 約 0.81%）の HyperLogLog で推定値を返す（ユニークなレジスタトークンが `2,048` 個以下の間は Sparse 表現、超過時に Dense 表現へ決定論的に昇格する）。
  * **`approx_percentile(x, p)`（結果型 `Nullable(FLOAT64)`、空入力 `NULL`）：** `x` は `INT64`・`UINT64`・`DECIMAL`・`FLOAT64`、`p` は `0.0` 以上 `1.0` 以下の定数リテラルとする。`NULL` を無視し、非 `NULL` の値に `NaN` または `±Inf` が含まれた場合はエラー（`INVALID_VALUE`）とする。動的ビン折りたたみによるマージ順序依存を排除するため、`x` を最近接偶数丸めで変換した IEEE 754 `FLOAT64`（`-0.0` は `+0.0`）の `0.0` をバケット `0`、非ゼロ値の `(符号 1bit, 指数 11bit, 仮数上位 6bit)` を順序保存の整数バケット ID（`[-131071, +131071]`、相対ビン幅 $2^{-6} = 1.5625\%$）へ静的に写像して件数を加算し、あわせて厳密な `min(x)` と `max(x)` を保持する。`p = 0.0` は厳密な `min(x)`、`p = 1.0` は厳密な `max(x)` を返し、中間の `p` は対象ランクが入るバケットの幾何中点を `[min(x), max(x)]` に収めた値を返す。

## パラメータと型推論

* 名前付きパラメータ `$<名前>`（[実行規則](sql.ja.md#実行規則)）の型（`Array`・`Struct`・`Map` の内部要素の型、および[名目型](types.ja.md#名目型)を含む）は、実行時に送られたパラメータ値からではなく、**SQL の文の字面とスキーマの静的文脈だけから**決定する。
* `$<名前>` の型は、置かれた位置の文脈または同じ演算・関数・構文の他の引数から、完全な型が 1 つに定まるすべての場所で双方向（左辺・右辺の順を問わない）に推論する。
  * 列への書き込み：`INSERT ... VALUES` および最上位の `INSERT ... SELECT`（Table、および [`INSERT INTO dead_letters(<target>)`](consumers.ja.md#直接投入) の定義列と書き込み可能なシステム列を含む。`SELECT` では選択リストの `$<名前>` が挿入先の列へそのまま対応する場合）、`EMIT ... VALUES`、`UPDATE ... SET`（`SET OPTIONAL` を含む）、および `ON CONFLICT DO UPDATE` の対象列の型。
  * 句が型を固定する位置：`LIMIT`（`INT64`）、`ORDER BY SWITCH $<名前>`（`STRING`）、条件の位置（`WHERE`、`FILTER (WHERE ...)`、`HAVING`、`OPTIONAL (<条件>)`、`CASE WHEN`、`AND`、`OR`、`NOT`：`BOOL`）、`GROUP BY ... FILL FROM <開始> TO <終了> STEP ... [TIME ZONE <tz>]`（`<開始>` と `<終了>` は `GROUP BY` キーと同じ `TIMESTAMP` またはその名目型、`<tz>` は `date_trunc` の第 3 引数と同じく `STRING` を受け取る組み込みスカラー関数の引数として扱う）、`SET AUTO_INCREMENT`（対象列の型）、`FENCE TENANT REPLACE <式>`（`UUID`）、`ALTER CLUSTER { PIN | UNPIN } TENANT <型名> <式>`・`DROP OUTBOX { FROM | TO } TENANT <型名> <式>`（いずれも文中の `<型名>` のテナント型）、`EMIT` の各句、`ACK` / `NAK` / `DEFER` / `TERM` / `CANCEL`、`PAUSE / RESUME / KILL JOB`、`KILL QUERY`、`KILL WATCH`、`TRIGGER SCHEDULE ... AT`、`ALTER CLUSTER` のその他の引数。
  * 演算子・述語・添字・関数：比較演算子（`=`、`!=`、`<`、`<=`、`>`、`>=`）、`[NOT] BETWEEN`、`[NOT] IN (<式>, ...)`、`[NOT] IN (<query>)`、`IS [NOT] DISTINCT FROM`、`[NOT] LIKE` / `ESCAPE`（`STRING`）、`||`、相手側の型から `$<名前>` の型が 1 つに決まる算術演算（`+`、`-`、`*`、`/`、`%`。`TIMESTAMP - $x`・`DATE - $x`（`TIMESTAMP` や `DATE` を基底とする名目型の場合を含む）のように複数の型候補がある位置や桁数が定まらない `DECIMAL` は `CAST` が要る）、`arr[$i]`（`INT64`）、`map[$k]`・`map_contains_key(map, $k)`（キー型 `K`）、配列関数 `has(arr, elem)`・`has_any(a, b)`・`has_all(a, b)`（`has($arr, col)` の逆向き推論を含む）、および引数型が 1 つに決まる組み込み関数。
  * 複数の枝や要素の型を揃える構文：`CASE`、`COALESCE`、`NULLIF`、`ARRAY[...]`、`MAP[...]`、`UNION [ALL]` で対応する他の枝・要素・列の型。
  * 明示的な型指定：`CAST($<名前> AS <型>)`、および下記の `FROM unnest($<名前>) AS u(col1 T1, ...)`。
* **同一文内の同名パラメータの単一化：**
  * 1 つの文の中に同じ `$<名前>` が複数回現れる場合、それらは実行時に同じ 1 つの入力値を共有し、すべての出現位置から推論された基底の型は一致しなければならない（異なる名目型どうし、異なる桁数の固定 `DECIMAL` どうし、または互換でない型の間にまたがる場合はバインド時に `TYPE_MISMATCH` とする。一方の位置が比較演算で任意の `DECIMAL` 桁数を受け付け、もう一方の位置が列への代入や `CAST` で具体的な `DECIMAL(p, s)` を要求する場合は、`DECIMAL(p, s)` に単一化する）。
  * 同様に、一方の位置が基底スカラー型 `B` を受け取る組み込みスカラー関数の引数（[名目型](types.ja.md#名目型)。名目型の制約が他になければ `B` に定まる）で、もう一方の位置が名目型 `M`（基底型 `B`）に定まる位置である場合は、`M` に単一化する。名目型の位置と基底型 `B` に定まる列や代入の位置にまたがる場合は、`TYPE_MISMATCH` とする。
  * 同じ `$<名前>` が必須位置（`OPTIONAL` の外）と `OPTIONAL` の内の両方に現れる場合、そのパラメータは必須パラメータ（$P_{\text{req}}$。[オプショナルな条件と代入（`OPTIONAL`）](sql.ja.md#オプショナルな条件と代入optional)）となり、省略はできない。
* **`$<名前>` の `NULL` 許容と `CAST($<名前> AS <型>)`：**
  * 式の文脈から基底の型 `T` が推論された `$<名前>` は、`Array(T)` や `Map(K, V)` を含むすべての型で、実行時に `null_value` を渡せるよう `Nullable(T)`（`T` がすでに `Nullable` なら `T`）として扱う。列への書き込み位置（`INSERT` や `EMIT` の `VALUES ($x)`、`SET [OPTIONAL] col = $x` 等）では、`null_value` は `NULL` の書き込みとなり、非 `Nullable` 列（`Array` や `Map` の列を含む）では実行時に `NOT_NULL_VIOLATION` となる（[`osmia query check`](cli.ja.md#osmia-query-check) が生成する型付きコードでは、3 値論理の比較や配列・`Map` 述語での意図しない `NULL` 入力事故を防ぐため比較・`has*`・非 `Nullable` 列書き込み文脈の入力型を非 `Nullable` に絞り、`IS [NOT] DISTINCT FROM` や `Nullable` 列への書き込みなどで明示的に意味がある場合だけ `Nullable` を開く）。
  * `CAST($<名前> AS <型>)` は、`$<名前>` 自身の静的な型を `<型>` に直接固定する（1 か所でも `CAST($<名前> AS <型>)` があれば他の出現位置とも `<型>` で整合しなければならず、`<型>` が `Nullable(...)` でない限り `null_value` は `TYPE_MISMATCH` となり、リクエストのパラメータ値も `<型>` に対応する `Value` フィールドで送る。たとえば `STRING` として送ったパラメータを SQL 側で `BYTES` へ変換したい場合は、`CAST(CAST($raw AS STRING) AS BYTES)` と書く）。
* **曖昧な `$<名前>` と要素型未確定の空配列クラッシュ防止：**
  * 静的文脈からも明示的な型指定からも型（`DECIMAL(p, s)` の桁数や、配列・マップ・`STRUCT(...)` の要素型を含む）が 1 つに定まらない `$<名前>` は、**実行時に非空の配列や値が渡された場合であっても、常にバインド時にエラー（`TYPE_MISMATCH`）とする**。
  * 理由：実行時の要素値から型を補うと、開発時に非空配列 `[1, 2]` で通っていた文が、本番で空配列 `[]` を受け取った瞬間にだけ型不明で失敗する時限爆弾になるためである（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* **`Func`・パイプライン `|>`・ラムダにおける双方向型推論と 2 パス `$<名前>` 単一化（Milestone 57）：**
  * **型注釈省略の可否：** 外側の適用箇所（`|>` の右辺、および将来の配列高階関数引数）から仮引数の期待型が与えられる位置ではラムダの全仮引数の型注釈を省略できる。期待型が与えられない未適用位置（`FROM ... LET f = {(...) -> ...}`）では全仮引数に型注釈を必須とし、省略時は `TYPE_MISMATCH` とする。
  * **右→左の期待型伝播：** `lhs |> func`（`lhs` が組の場合は各要素位置 `i` ごと）において、右辺 `func` の第 `i` 仮引数型が静的に定まっている場合（[`@<table><k>`](#候補キー参照関数tablekey)、型注釈付きラムダ、`LET` 束縛済み `Func`）、その仮引数型を左辺第 `i` 式の期待型とする。これにより `$<名前>` の型推論、[定数リテラルの期待型解決](types.ja.md#定数リテラルの型)（`UUID` 位置の文字列リテラルや `DECIMAL(12, 2)` 位置の整数リテラルを含む）、および `NULL` リテラルの型解決が通常の関数引数と同様に機能する。推論された `$<名前>` は SQL 実行上は上と同じく `null_value` を許容し（非 `Nullable` 仮引数位置に `NULL` が渡れば短絡して `NULL` になる）、[`osmia query check`](cli.ja.md#osmia-query-check) が生成する型では非 `Nullable` 仮引数位置の `$<名前>` を非 `Nullable` に絞り、`Nullable(T)` 仮引数位置の `$<名前>` のみ `Nullable` を開く。
  * **左→右の推論と 2 パス単一化：** 右辺が型注釈省略ラムダである `lhs |> {(x, ...) -> ...}` では、単一パスの局所判定で即座に失敗させず、次の 2 パスで解決する。
    1. **パス 1：** 文内の他の型確定位置（比較・列代入・`CAST`・型確定 `Func` 適用を含む）から、同名の `$<名前>` の基底型を文中の出現順を問わず先に単一化する。
    2. **パス 2：** 左辺第 `i` 式の確定した基底型からラムダの第 `i` 仮引数型を推論する。この時点でなお型未確定の `$<名前>` または生の `NULL` リテラルである場合は `TYPE_MISMATCH` とする（型注釈省略ラムダの本体の内側から逆向きに左辺 `$<名前>` の型を推論することは行わない）。

## テーブル値関数

`FROM` 句でテーブルのように読める関数である。一覧は [`defs/functions.txtpb`](../../defs/functions.txtpb)（`table`）にある。

* `unsettled_events` が返す未決着可視イベントの列は [未決着イベントを読む](consumers.ja.md#未決着イベントを読む) に、`dead_letters` が返す列は [DLQ のイベントの列](consumers.ja.md#dlq-のイベントの列) に、`scheduled_events` が読むイベントは [Stream を読む](streams.ja.md#stream-を読む) にある。

### 配列を行に展開する

```sql
-- テーブルの配列列を横に展開する（2 項目の FROM）
SELECT tag, count(*) AS n
FROM articles AS a, unnest(a.tags) AS tag
GROUP BY tag
ORDER BY n DESC
LIMIT 20;

-- 構造体配列パラメータを単独で展開して一括挿入・一括発行する（INSERT / EMIT 直結時は列の型を省略可）
INSERT INTO task_tags (task_id, tag_id)
SELECT u.task_id, u.tag_id
FROM unnest($items) AS u(task_id, tag_id);

EMIT INTO billing.invoice_paid (invoice_id, amount)
  VALUES (u.invoice_id, u.amount)
  ORDERING KEY u.ord_key
  FROM unnest($events) AS u(invoice_id, amount, ord_key);

-- 単独の SELECT で構造体配列パラメータを展開する（列の型を明示）
SELECT u.code, u.qty
FROM unnest($rows) AS u(code STRING, qty INT64);
```

* `unnest` は、次の 2 つの形で `FROM` 句に書ける。`FROM` に 2 つの項目を書けるのは 2 つ目の形だけであり、それ以外の複数項目の `FROM` や `JOIN` は持たない（[SQL のスコープ](sql.ja.md#sql-のスコープ)）。
* いずれの形でも、`<式>` の型は `Nullable` でない `Array(T)` でなければならない。`Nullable(Array(T))`（[`@<table><key>`](#候補キー参照関数tablekey)・非強制 `LINK`・`Nullable(Struct)` をたどった配列、1 列スカラーサブクエリの結果など）をそのまま渡した場合は、不在を黙って 0 行に潰さないようエラー（`TYPE_MISMATCH`）とする（不在を 0 行として展開する場合は `unnest(COALESCE(<式>, ARRAY[]))` と明示し、不在を許さない場合は `unnest(non_null(<式>))` と書く。また単独の `FROM unnest($<名前>) ...` では `$<名前>` の静的な型自体が非 `Nullable` の `Array(...)` に固定され、実行時の `null_value` は `TYPE_MISMATCH` となる）。
  1. **単独の `FROM unnest(<式>) [AS <別名>[(<列> [<型>], ...)]]`（1 項目の `FROM`）：**
     * パラメータ `$<名前>`、配列リテラル、または相関サブクエリ内での外側のクエリの配列式を行集合へ展開する。複数行の一括 `INSERT ... SELECT`・一括 `EMIT ... FROM` やパラメータ配列との照合に使う。列リスト `(<列> [<型>], ...)` を付けた形の後ろに 2 項目目の `, unnest(...)` は続けられない（`SQL_SYNTAX`）。
     * `AS <別名>(<列1> [<型1>], <列2> [<型2>], ...)` で **2 列以上**を宣言した場合、`<式>` の型は `Array(Struct(<列1> <型1>, <列2> <型2>, ...))` となり、各要素のフィールドが `<別名>.<列i>` として展開される。
     * **1 列**だけを宣言した場合（`AS <名前>`、または `AS <別名>(<列1> [<型1>])`）は、`<式>` がすでに 1 フィールドの `Array(Struct(<列1> <型1>))` である場合、または `<式>` がパラメータ `$<名前>` で `<型1>` が `Array` の要素になれない型（`Nullable(...)`・`Array(...)`・`JSON`）である場合を除き、平坦な配列 `Array(<型1>)` として 1 列に展開する。後者のパラメータ `$<名前>` の型は 1 フィールドの `Array(Struct(<列1> <型1>))` となり、入れ子の深さが 16 階層を超える場合はエラー（`INVALID_VALUE`）とする（[型の上限](limits.ja.md#型の上限)）。`AS "<別名>"` のように引用符で囲んだ別名が `Struct` のフィールド名の規則（[名前の規則](limits.ja.md#名前の規則)）を満たさない場合でも、SQL の結果列名はそのまま保ち、内部の 1 フィールド名には `_col0` を使う。`AS` を省略したときの列名は `unnest` とする。
     * カッコ内の `<型i>` は、すべての列に書くか、すべての列で省略するかのどちらかとする（一部だけ省略した場合は `SQL_SYNTAX`）。`<型i>` を省略できるのは、そのクエリが `INSERT INTO { <テーブル> | dead_letters(<consumer|queue>) } (<対象列>, ...) SELECT ... FROM unnest($<名前>) AS <別名>(<列>, ...)` の最上位 `SELECT`、または `EMIT [ASYNC] INTO <stream|queue> (<対象列>, ...) VALUES (...) ... FROM unnest($<名前>) AS <別名>(<列>, ...)` の `FROM` であり、各 `<別名>.<列i>` が挿入先・発行先の列（または `EMIT` の型が固定された句）へそのまま渡されて型が一意に逆推論できる場合（または `<式>` 自体の静的な型がすでに定まっている場合）に限る。それ以外で `$<名前>` の要素型が定まらない場合はエラー（`TYPE_MISMATCH`）とする（[パラメータと型推論](#パラメータと型推論)）。
  2. **テーブルの横展開 `FROM <項目>, unnest(<式>) [AS <名前>]`（2 項目の `FROM`）：**
     * `<式>` は前の `<項目>` の列（および外側のクエリの列）を読める。サブクエリと `ARRAY(<query>)` は書けない（書いた場合は `SQL_SYNTAX`）。引数がサブクエリなら任意のテーブルを結ぶ `JOIN` と同じになるためである。
     * 結果は、前の項目の行ごとに配列の要素を 1 つずつ並べた行である。`AS` を省略したときの列名は `unnest` とする。配列が空の行は結果に現れない（その行も残すには配列のまま選択リストで読む）。
* `unnest` を使うクエリは、1 項目・2 項目のどちらの形でもリクエストのカーソルページング（`page_size > 0`。[ページング](api.ja.md#ページング)）の対象外とする。バックグラウンドの `START JOB [CROSS TENANT] INSERT INTO ... SELECT ...`（[文の形](jobs.ja.md#文の形)）では、単独 1 項目の `FROM unnest(...)` は書けず、読む元のテーブルの配列列を展開する 2 項目の `FROM <読む元>, unnest(<式>)` だけを書ける。
