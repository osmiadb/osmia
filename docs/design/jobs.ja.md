# ジョブ

この文書は、サーバーがバックグラウンドで実行するジョブを定める。ジョブの種類、登録、バックグラウンドの `UPDATE` と `DELETE`、バックグラウンドの `INSERT ... SELECT`、状態と操作を扱う。どの DDL がジョブになるかは[変更できるもの](schema-changes.ja.md#変更できるもの)に、`system.jobs` の列は[`system.jobs`](system-views.ja.md#systemjobs)に、マイグレーションでの扱いは[`osmia migrate up`](migrations.ja.md#osmia-migrate-up)にある。

## ジョブの種類

ジョブは、既存の行を処理する仕事を、塊に分けて実行する。1 つの塊は、1 つのトランザクションである。すべてのジョブは、データトランザクション（`ExecuteTx` / `Transaction`）およびカタログトランザクション（`ExecuteCatalogTx`）とは分離されたジョブ起動専用の単一 RPC `StartJob` で登録し、登録後の状態操作はジョブ制御専用の単一 RPC `ControlJob` で行う（[設計方針](api.ja.md#設計方針)）。

| 種類 | 所属する Raft グループ | 登録する文（`StartJob` RPC） | 変更が効く時点 | 失敗または強制終了したとき |
| --- | --- | --- | --- | --- |
| DDL のジョブ | Meta Shard（各データシャードのバックフィル・検証を Schema Lease 経由で調整する） | `tenant` を指定せずに送った `START JOB ALTER TABLE <テーブル> <操作>` | 全データシャードのバックフィル・検証が完了し、Meta Shard で `PUBLIC` へ切り替わったとき。一度に効く | 作成途中の索引や制約のデータを各シャードから破棄する。定義は、変更前のままである |
| DML のジョブ（単一テナント・非テナント） | 対象の 1 データシャード（`tenant` 指定ありなら担当 Tenant Shard、`tenant` 省略なら Global Shard） | `START JOB { UPDATE ... \| DELETE ... \| INSERT INTO ... SELECT ... }` | 塊が確定するたびに、その分が効く | 確定した塊は、そのまま残る。戻せない |
| DML のジョブ（全テナント横断） | Meta Shard（各 Tenant Shard が単一テナントごとの塊を実行し、進捗をその塊と同じトランザクションで確定する） | `TENANT KEY` を宣言したテーブルに対し、`tenant` を指定せずに送った `START JOB CROSS TENANT { UPDATE ... \| DELETE ... \| INSERT INTO ... SELECT ... }` | 塊が確定するたびに、その分が効く | 確定した塊は、そのまま残る。戻せない |

* DML のジョブは、全体としては原子的でない。途中の状態が、他のトランザクションから見える。
* DDL のジョブは Meta Shard が全体の進捗とスキーマ段階（`DELETE_ONLY → WRITE_ONLY → 全シャードのバックフィル → PUBLIC`）を管理する。DDL のジョブ、全テナント横断の DML のジョブ、および単一テナントの DML のジョブはいずれも、ジョブ実行中にシャードの移動、分割、`PIN TENANT`、`UNPIN TENANT` が起きても、新しいシャード構成で残りの範囲を継続する（単一テナント DML ジョブでは保持期間内の終了記録も対象テナントと一緒に新しい担当シャードへ移る）。

## 登録

* `StartJob` は、`START JOB` で始まる文を 1 つだけ受け付け、登録が確定した時点で `StartJobResponse` の `job_id`（`UUID`）と `replayed`（`bool`）を返す（[gRPC サービス定義](api.ja.md#grpc-サービス定義)。Meta Shard に登録するジョブでは応答ヘッダに確定した `x-osmia-catalog-version` も返す）。
* `START JOB` の文を `ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、`Query`、`ControlJob`、または `Control` で送った場合、ならびに `StartJob` に `START JOB` 以外の文（または複数の文）を送った場合は、エラー（`INVALID_REQUEST`）とする（[文の送り方](sql.ja.md#文の送り方)）。
* **先頭トークンと `tenant` による宛先シャードの一意決定：** 入口ノードと CLI は、カタログを引くことなく文の先頭トークンと `StartJobRequest.tenant` の有無だけから宛先シャードを決定する。
  * `START JOB ALTER TABLE ...` および `START JOB CROSS TENANT ...`：常に Meta Shard へ送る。リクエストに `tenant` を指定した場合はエラー（`INVALID_REQUEST`）とする。
  * `START JOB { UPDATE | DELETE | INSERT } ...`（`CROSS TENANT` なし）：リクエストに `tenant` を指定した場合はその担当 Tenant Shard へ送り、`tenant` を省略した場合は Global Shard へ送る（対象が `TENANT KEY` を宣言したテーブルであるにもかかわらず `CROSS TENANT` も `tenant` も指定しなかった場合は、全テナント横断にはならず Global Shard が `INVALID_REQUEST` で拒否する）。
* 文の検査は、登録の時点で行う。文法、名前、型、権限、文の形の規則、枠を確かめる。DML のジョブの直列化した `params` は `1 MiB` までとし、超える場合は登録前に `SIZE_LIMIT_EXCEEDED`（`limit = "job_params"`）で拒否する（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。`tenant` を指定したリクエストに空でない `fence_token` を付けた場合、または指定されたテナントが [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって遮断中である場合は、対象テナントが現在遮断中であり、かつリクエストの `fence_token` が現在の有効な遮断トークンと一致するときだけ登録を受け付け（ジョブ記録にはその SHA-256 ダイジェストだけを保持し、平文は残さない）、未遮断時に空でない `fence_token` を付けた場合および遮断中に省略または不一致の場合はエラー（`TENANT_FENCED`）とする（`tenant` 未設定のリクエストに空でない `fence_token` を指定した場合は `INVALID_REQUEST`、正規形式違反は `INVALID_VALUE`）。
* `StartJobRequest` には `idempotency_key` と `idempotency_ttl` を指定でき、登録を確定するシャード（Meta Shard、Global Shard、または対象テナントの担当 Tenant Shard）の冪等キー空間にコミットと同時に記録する（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。記録済みのキーで同じ `StartJobRequest`（`tag` を除く）が届いた場合は、ジョブがすでに終了していても二重に登録せず、最初の `job_id` に `replayed = true` を付けて返す（別の種類の RPC または中身の違うリクエストで再利用した場合は `IDEMPOTENCY_KEY_REUSED`。マイグレーションファイルからのジョブ登録と台帳記録は Meta Shard リーダー宛ての [`ApplyMigration`](migrations.ja.md#記録) で行う）。
* `StartJobRequest.dry_run = true` を指定した場合は、対象シャードの最新スナップショットの上で遮断状態・構文・型・権限・パラメータ・文の形の規則・枠の空きをすべて検査し、Journal への提案も枠リース取得も行わずに空の `job_id` を返す（`dry_run = true` に空でない `idempotency_key` を併用した場合は `INVALID_REQUEST`）。
* DDL・DML のどちらも、サーバー側の RPC でジョブ完了まで数分〜数時間待ち続ける同期実行は持たない。完了を待つには、`osmia jobs wait <id>`、`osmia migrate up`、または公式 SDK のジョブ待機ヘルパーで `system.jobs` を監視する。

### 枠

同時に持てる未完了のジョブの数は、次のとおりである。

| 種類 | 枠 | 未完了とする状態 |
| --- | --- | --- |
| DDL のジョブ | 同じテーブル（または [`TASK`](tasks.ja.md)）に 1 件（Meta Shard で管理） | `RUNNING`、`PAUSED` |
| DML のジョブ（単一テナント・非テナント） | 同じ対象（テーブルまたは `TASK`）と、同じテナント ID（または非テナント対象）の組に 1 件（担当データシャードで管理し、シャード単位のオブジェクト枠リースを Meta Shard と連携する） | `RUNNING`、`PAUSED`、`FAILED` |
| DML のジョブ（全テナント横断） | 同じ対象（テーブルまたは `TASK`）の全テナント枠に 1 件（Meta Shard で管理。同じ対象のどの単一テナント DML のジョブとも排他） | `RUNNING`、`PAUSED`、`FAILED` |

* 枠が埋まっているときの登録は、エラー（`JOB_IN_PROGRESS`）とする。
* 全テナント横断の DML のジョブが未完了の間は、同じ対象に対する単一テナントの DML のジョブも登録できない（`JOB_IN_PROGRESS`）。同じ対象のいずれかのテナントに未完了の単一テナント DML のジョブがある間も、全テナント横断の DML のジョブは登録できない（`JOB_IN_PROGRESS`）。
* 未完了のジョブ（DDL ジョブ、全テナント横断の DML ジョブ、非テナントの DML ジョブ、および単一テナントの DML ジョブのすべて）が枠を使っているテーブルや、そのようなオブジェクトを含む名前空間に対する `DROP TABLE` / `DROP SCHEMA` は、既定でエラー（`JOB_IN_PROGRESS`）とし、`CASCADE` を付けた場合は該当する未完了のジョブをすべて `KILLED` にして関連する枠を解放してから削除する（[削除](schema-changes.ja.md#削除)）。
* DDL の枠と DML の枠は、別である。DML のジョブがあるテーブルにも、DDL のジョブを登録できる。逆も同じである。
* `INSERT ... SELECT` のジョブが使う枠は、[枠、テナント、権限](#枠テナント権限)にある。
* 失敗した DML のジョブは、枠を空けない。同じ文をもう一度登録して、同じ行を 2 回処理するのを防ぐためである。続けるか、強制終了する（[状態と操作](#状態と操作)）。
* **シャードおよびインスタンスあたりの未完了ジョブ総数上限と実行公平性：** 多数のテナントやテーブルにまたがって未完了のジョブが際限なく登録されてメモリとカタログを圧迫するのを防ぐため、同時に保持できる未完了の単一パーティション DML ジョブ数は **1 シャードあたり最大 `1,000` 件**、Meta Shard が管理する未完了ジョブ（DDL ジョブ・全テナント横断 DML ジョブ・マイグレーション起動の非テナント DML ジョブの合計）は **インスタンス全体で最大 `64` 件** とする（上限に達しているときの新規登録は `SIZE_LIMIT_EXCEEDED`、`limit = "unfinished_jobs"` で断る。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。各シャードのジョブワーカーは **シャードあたり同時実行チャンク数 `1`（直列）** で動き、実行可能なジョブ（単一テナント・横断ジョブの各テナント分・DDL バックフィル）の間をラウンドロビンで 1 チャンクずつ進めることで、特定のテナントの大量ジョブが通常の OLTP トランザクションや他テナントのジョブを飢餓状態にしない。

## バックグラウンドの `UPDATE` と `DELETE`

```sql
START JOB [CROSS TENANT] UPDATE <テーブル> [AS <別名>] SET <列> = <式>, ... [WHERE <条件>];
START JOB [CROSS TENANT] DELETE FROM <テーブル> [AS <別名>] [WHERE <条件>];
```

```sql
-- 全テナント横断で、他のテーブルの値から列を埋める
START JOB CROSS TENANT UPDATE orders
SET customer_name = (SELECT name FROM customers WHERE customers.id = orders.customer_id)
WHERE customer_name IS NULL;

-- 単一テナントまたは非テナントテーブルで、古い行を大量に消す
START JOB DELETE FROM audit_logs WHERE created_at < NOW() - 90d;
```

トランザクションの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超える量の更新と削除は、`START JOB`（全テナント横断では `START JOB CROSS TENANT`）を付けて `StartJob` RPC で送り、DML のジョブとして実行する。サーバーが、テーブルを主キーの範囲で塊に分け、塊ごとに別のトランザクションで文を実行する。

* 同じ行の他の列から決まる値を作る場合は、この文ではなく、生成列を使う。生成列のジョブは、「全部か、なし」で終わる（[列の値を変換する](schema-changes.ja.md#列の値を変換する)）。

### 書ける文

* 対象は、1 つのテーブル、または 1 つの [`TASK`](tasks.ja.md#利用者の文) である。Stream、[`EVENT`](events.ja.md)、Consumer、Queue、Schedule、および `dead_letters()` には使えない。
* **`TASK` を対象とするジョブ：**
  * DDL ジョブとして `START JOB ALTER TASK <task> <操作>`（Meta Shard 宛て、`tenant` 省略）を、DML ジョブとして `START JOB [CROSS TENANT]` を付けた `UPDATE <task>`・終結済み行の `DELETE FROM <task>`・`INSERT INTO <task> ... SELECT ...`・および専用 3 文 `CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK` を登録できる（枠の排他と `system.jobs` の `object_type = 'TASK'` はテーブルと同じ規則に従い、必要な権限は各文の権限＋対象 `TASK` の `JOB` 権限である）。
  * `TASK` を対象とする DML ジョブの塊が稼働枠の上限（`BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED`）または行状態の不整合（`DELETE` や `DISMISS TASK` での `INVALID_STATE` など）に当たった場合は、自動再試行で回し続けず、**その塊を適用しないままジョブを `'FAILED'` で止める**。容量や対象行を整理した後に `RESUME JOB` を送ると、止まった塊から再開する。
* `WHERE` と `SET` の中に、他のテーブルを読むサブクエリ、パラメータ（`$<名前>`）、および [`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) を書ける（ただし `START JOB [CROSS TENANT] UPDATE ...` で登録時にすべての `SET` 代入項が省略された場合は、何も書き換えないジョブを作らないため `INVALID_REQUEST` とする）。`WHERE` は省略できる。
* 次のものは、書けない。
  * 主キーの列および `TENANT KEY` の列への代入（通常の `UPDATE` と同じく `INVALID_REQUEST`。[主キー](tables.ja.md#主キー)）。
  * 対象のテーブル自身を読むサブクエリ、`WITH`、および [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)。結果が、塊の境目によって変わるためである（`@<table><key>` は、引く先のテーブルの読み取りとして数える）。
  * `ORDER BY`、`LIMIT`、`RETURNING`（`INVALID_REQUEST`）。ジョブは塊ごとに文を当てるので、すべての行の順序も、選ぶ行の数も、返す行もないためである。
* `INSERT ... SELECT` の規則は、[バックグラウンドの `INSERT ... SELECT`](#バックグラウンドの-insert--select)にある。それ以外の `INSERT` と、`EMIT` には、`START JOB` を付けられない。
* 実行の前に、次の方法で確かめられる。
  * `StartJobRequest.dry_run = true` で送ると、DDL・単一パーティション DML・全テナント横断 DML のすべてについて、ジョブを登録せずに文と権限と枠の空きが通るかどうかが分かる。
  * 実行計画は、`EXPLAIN` で見られる（`EXPLAIN START JOB ...`）。
  * 対象の行は、同じ条件の `SELECT`（全テナント横断では `CROSS TENANT SELECT`）で見られる。

### 処理のしかた

* 1 つの塊は、常に 1 つのデータシャードの 1 つのパーティション（Tenant Shard の単一テナント、または Global Shard）の中に閉じる。1 つの塊が複数のテナントやシャードにまたがることはない。
* 同じテナント（または非テナントテーブル）の中では、塊は、主キーの小さいほうから順に、1 つずつ確定する。全テナント横断の DML のジョブで、異なるテナントを処理する順序は、定めない。
* 塊の境目は、定めない。サーバーが、それぞれの塊がトランザクションの上限に収まるように決める。
* 1 つの塊は、1 つのトランザクションで、次のことを行う。
  1. その時点までにコミットされた、最新の状態を読む。
  2. その範囲の行に、文を当てる。
  3. 制約を検証する。
  4. 行の変更と、ジョブが進んだ位置を、同時に確定する。
* 1 つのジョブは、それぞれの行（`TENANT KEY` を宣言したテーブルではテナント ID と主キーの組、非テナントテーブルでは主キー）を、多くても 1 回だけ処理する。サーバーによるやり直し、再起動、リーダーの交代、シャードの移動・分割・ピン留め変更、一時停止と再開、失敗と再開があっても、同じである。
* ジョブが成功した場合、ジョブの間ずっと存在し、他のトランザクションが書き換えなかった行には、文を、ちょうど 1 回当てている。
* ジョブの間に、他のトランザクションが書き込んだ行は、次のように扱う。

| 他のトランザクションがしたこと | ジョブの扱い |
| --- | --- |
| 行を足した（新しいテナントの行を含む） | そのテナントと主キーの位置が、まだ処理していない範囲にあれば、処理する。処理が済んだ範囲にあれば、処理しない |
| 行を消した | 処理しない |
| 行を書き換えた | その行の塊が読んだ時点の状態に、文を当てる |
| 特定のテナントに `PURGE TENANT` を実行した | 全テナント横断の DML のジョブは止まらない。そのテナントの未処理の行は消えているため処理されず、実行中だったそのテナントの塊があれば競合してやり直したうえで飛ばす。そのテナントで一時停止または失敗していたジョブを再開した場合も、そのテナントを飛ばして次へ進む |

* `NOW()` は、すべての塊で、ジョブを登録したコミットの時刻を返す。条件の境目が、ジョブの途中で動かないようにするためである。`uuidv7()` と `uuidv4()` は、行ごとに新しい値を返す。
* 他のトランザクションと競合した塊は、サーバーがやり直す。競合によって、ジョブが失敗することはない。
* 制約は、塊ごとに検証する（[制約](tables.ja.md#制約)）。全体としては制約を満たす文が、1 つの塊では違反することがある。
  * 例：ユニーク制約のある列に対する `START JOB UPDATE t SET n = n + 1` は、塊の境目で値が重なり、失敗する。
* エラーを無視して、残りの塊を続ける設定は、持たない。エラーにはキーの値を書かないので、飛ばした行を、後から特定できないためである（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。
* ジョブが進んだ位置は、見せない。主キーの値が、テーブルを読めない人にも見えるためである。そのため、ジョブを強制終了した後で、どの行が変わったかを、DB は答えられない。

### テナントと権限

* `TENANT KEY` を宣言したテーブルに対する DML のジョブは、次の 2 つの方法で登録できる。
  * **単一テナントの DML のジョブ：** `StartJobRequest.tenant` に対象テナントを指定し、`CROSS TENANT` を付けない `START JOB { UPDATE | DELETE | INSERT INTO ... SELECT ... }` を `StartJob` で送る。そのテナントの行だけを対象とし、担当 Tenant Shard の中で動く。
  * **全テナント横断の DML のジョブ：** `StartJobRequest.tenant` を省略し、`START JOB CROSS TENANT { UPDATE | DELETE | INSERT INTO ... SELECT ... }` を `StartJob` で送る。すべてのテナントの行を対象とし、塊ごとにその塊のテナントを指定した単一テナントのトランザクションとして各担当 Tenant Shard の中で動く。
* `TENANT KEY` を宣言していない非テナントテーブル（`GLOBAL` および `SHARED`）に対する DML のジョブは、`StartJobRequest.tenant` を省略し、`CROSS TENANT` を付けない `START JOB { UPDATE | DELETE | INSERT INTO ... SELECT ... }` を `StartJob` で送る（Global Shard で動く。非テナント対象に `CROSS TENANT` を付けた場合、または `TENANT KEY` 対象に `CROSS TENANT` も `tenant` も付けなかった場合はエラー `INVALID_REQUEST` とする）。
* `TENANT KEY` を宣言したテーブル（および [`TASK`](tasks.ja.md#利用者の文)）に対する DML のジョブ（単一テナント・全テナント横断のどちらも）のサブクエリ・`WITH`・[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（および廃止前のリンクパス）で読めるのは、同じテナント型の `TENANT KEY` テーブル（常にその塊のテナントの行だけを読む）と、`SHARED` を宣言した共有テーブルだけである。`GLOBAL` テーブルや異なるテナント型のオブジェクトを読む文は、エラー（`INVALID_REQUEST`）とする。`SHARED` テーブルを読む塊の読み取り一貫性と競合検査は、通常のトランザクションと同じ規則（[読み取りの一貫性](transactions.ja.md#読み取りの一貫性)、[競合の条件](transactions.ja.md#競合の条件)）に従う。
* 非テナント対象（`GLOBAL` テーブル・`SHARED` テーブル・グローバル `TASK`）を対象とする DML のジョブはすべて単一の Global Shard 内で動くため、サブクエリ・`WITH`・[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（および廃止前のリンクパス）で `GLOBAL` テーブル・`SHARED` テーブルを読める（`TENANT KEY` オブジェクトを読む文は `INVALID_REQUEST`）。
* 必要な権限は、`START JOB` を付けない同じ DML 文と同じ対象権限に加えて、DML ジョブ枠を占有するすべての対象テーブル（`UPDATE` / `DELETE` の対象テーブル、および `INSERT ... SELECT` の入れる先と `FROM` 先頭の読む元の両方）の **`JOB` 権限**（[権限](security.ja.md#権限)）である。`TENANT KEY` オブジェクトを対象とする全テナント横断 DML ジョブ（およびテナント非束縛認証情報での単一テナント DML ジョブ）ではそのテナント型に対する `ANY TENANT` 権限も要り、単一テナント `(T, id)` に縛られた JWT では `StartJobRequest.tenant = (T, id)` を指定した単一テナント DML ジョブのみを登録できる（足りない場合やスコープ外は `PERMISSION_DENIED`）。登録のときと、塊ごとに確かめる。

## バックグラウンドの `INSERT ... SELECT`

```sql
START JOB [CROSS TENANT] INSERT INTO <入れる先> (<列>, ...)
SELECT ... FROM <読む元> [, unnest(<式>)] [LET <名前> = <式>, ...] [WHERE <条件>]
[ON CONFLICT ...];
```

```sql
-- 全テナント横断で、行を新しいテーブルに写す
START JOB CROSS TENANT INSERT INTO notes_new (id, workspace_id, body)
SELECT id, workspace_id, body FROM notes
ON CONFLICT (id) DO NOTHING;

-- 単一テナントまたは非テナントテーブルで、他のテーブルを集計して新しいテーブルを埋める
START JOB INSERT INTO customer_stats (customer_id, order_count)
SELECT customers.id, (SELECT count(*) FROM orders WHERE orders.customer_id = customers.id)
FROM customers;
```

トランザクションの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超える量の行を、既存の行から作る場合は、`INSERT ... SELECT` に `START JOB`（全テナント横断では `START JOB CROSS TENANT`）を付けて `StartJob` RPC で送り、DML のジョブとして実行する。サーバーが、読む元のテーブルをキーの範囲で塊に分け、塊ごとに別のトランザクションで文を実行する。

* 読む元の対象は、`FROM` の最初の項目のテーブルである。`FROM` の 2 つ目の項目は、読む元の行の配列を展開する `unnest` だけである（[配列を行に展開する](expressions.ja.md#配列を行に展開する)）。そのため、結果のどの行も、読む元の 1 つの行から作られる。
* この文は、行を写す。動いているテーブルを移す文ではない。ジョブの間に読む元へ書き込まれた行の扱いは、[読む元と入れる先](#読む元と入れる先)にある。

### 文の形

* `FROM` の最初の要素は、テーブルとする。単独の `unnest`、Stream、Queue、Consumer、`unsettled_events()`、`scheduled_events()`、`dead_letters()`、システムビューは、書けない。
* 他のテーブルを読むサブクエリと `WITH`、パラメータ、`ON CONFLICT` を書ける。`WHERE` は省略できる。
* 次のものは、書けない。
  * 入れる先のテーブルを読むこと。読む元と入れる先が同じオブジェクトである文を含む。入れた行を、後の塊が読むためである。[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) は、引く先のテーブルの読み取りとして数える。
  * 最上位の `GROUP BY`、`HAVING`、集計関数、`DISTINCT`、`ORDER BY`、`LIMIT`、`UNION`。結果が、塊の境目によって変わるためである。サブクエリの中には、書ける。
  * `VALUES`。分ける行が、ないためである。
  * `RETURNING`、[`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip)。
* 実行の前に確かめる方法は、`UPDATE` と `DELETE` のジョブと同じである（[書ける文](#書ける文)）。

### 読む元と入れる先

* 塊の進め方は、`UPDATE` と `DELETE` のジョブと同じである（[処理のしかた](#処理のしかた)）。読む元の主キーの順で塊を区切る。
* ジョブが成功した場合、読む元の行のうち、ジョブの間ずっと存在し、他のトランザクションが書き換えなかった行には、文を、ちょうど 1 回当てている。
* ジョブの間に、他のトランザクションが読む元に書き込んだ行は、次のように扱う。

| 他のトランザクションがしたこと | 入れる先 |
| --- | --- |
| まだ処理していない範囲に、行を足した | 入る |
| 処理が済んだ範囲に、行を足した | 入らない |
| 写す前に、行を書き換えた | 書き換えた後の値が入る |
| 写す前に、行を消した | 入らない |
| 写した後で、行を書き換えた、または消した | 写した時点のまま残る |

* 入れる先に同じキーの行がある場合は、`ON CONFLICT` に従う（[upsert](sql.ja.md#upsert)）。`ON CONFLICT` がなければ、その塊は失敗する（`UNIQUE_VIOLATION`）。
* 1 つの文の中で同じキーの行を複数回更新した場合のエラー（[upsert](sql.ja.md#upsert)）は、塊ごとに判定する。
* 動いているテーブルを移す場合は、ジョブの間、アプリが、読む元と入れる先の両方に、同じトランザクションで書く。ジョブには、`ON CONFLICT ... DO NOTHING` を付ける。
* 自動採番と `uuidv7()` の値は、塊を実行した時点で決まる。
* ジョブを強制終了した場合、確定した塊が入れた行は、入れる先に残る。

### 枠、テナント、権限

* ジョブは、読む元の枠と、入れる先の枠の、両方を使う（[枠](#枠)）。どちらかが埋まっているときの登録は、エラー（`JOB_IN_PROGRESS`）とする。
  * そのため、ジョブが未完了の間は、読む元にも、入れる先にも、別の DML のジョブを登録できず、どちらの対象も `CASCADE` なしでは `DROP TABLE` できない（`JOB_IN_PROGRESS`）。一方の対象に `DROP TABLE ... CASCADE` を実行すると、そのジョブは `KILLED` となり、残った相手側の枠も解放される。
* 入れる先には [`TASK`](tasks.ja.md) も書ける（`TENANT KEY` の組み合わせは下のテーブルと同じ規則に従う）。読む元はテーブルだけであり、[`EVENT`](events.ja.md) から入れるときは普通のトランザクションで分けて実行する。
* 読む元と入れる先の組み合わせは、1 つの塊が単一シャードへの書き込みに閉じる次の 2 通りのどれかでなければならない（それ以外は `INVALID_REQUEST`）。
  1. 読む元と入れる先がどちらも**同じテナント型**を `TENANT KEY` に宣言したテーブルである（各 Tenant Shard 内で動く）。
  2. 読む元と入れる先がどちらも非テナントテーブル（`GLOBAL` テーブルまたは `SHARED` テーブル）である（単一の Global Shard 内で動くため、`GLOBAL` と `SHARED` の間の写し替えもそのまま行える）。
* 同じテナント型を `TENANT KEY` に宣言したオブジェクトどうしのジョブを `START JOB CROSS TENANT INSERT INTO ... SELECT ...` として登録する場合は、各行を同じテナントへ写すことを文の検査時点で確かめる。入れる先の `TENANT KEY` の列は、列の一覧で省略する（塊のテナント ID が自動で入る）か、列の一覧に書いて対応する `SELECT` の式で読む元の `TENANT KEY` の列を直接参照するかのどちらかでなければならず、それ以外の式を書いた文はエラー（`INVALID_REQUEST`）とする。空の DB で動かす `osmia migrate validate` でもテナントの取り違えを静的に検出するためである。
* サブクエリと `WITH` で読めるテーブルの規則と、必要な権限（全テナント横断では `ANY TENANT` を含む）は、[テナントと権限](#テナントと権限)と同じである。

## 状態と操作

```sql
{ PAUSE | RESUME | KILL } JOB <式>;
```

```sql
SELECT * FROM system.jobs WHERE id = $job_id;
PAUSE JOB $job_id;
RESUME JOB $job_id;
KILL JOB $job_id;
```

* `<式>` は、ジョブの ID を表す `UUID` の式である（`NULL` は `INVALID_VALUE`）。
* これらの文は、ジョブ制御（`job_control`）の文であり、専用の `ControlJob` RPC で送る（`Control` を含む他の RPC で送った場合、または `ControlJob` にジョブ制御以外の文を送った場合は `INVALID_REQUEST`。[文の送り方](sql.ja.md#文の送り方)）。応答 `ControlJobResponse` は操作完了時点の `state` と、その呼び出しで状態が遷移したかどうかを表す `changed` を返す（[gRPC サービス定義](api.ja.md#grpc-サービス定義)）。
* **`ControlJobRequest.tenant` による宛先スコープの一意決定：**
  * `ControlJobRequest.tenant` に `(T, id)` を指定した場合は、その担当 Tenant Shard へ直接転送し、当該テナント `(T, id)` の単一テナント DML ジョブだけを対象とする（他のシャードへは問い合わせず、非テナントジョブや別テナントのジョブ ID はスコープ外として `OBJECT_NOT_FOUND` とする）。
  * `ControlJobRequest.tenant` を省略した場合は、非テナント領域（Meta Shard の DDL ジョブおよび全テナント横断 DML ジョブ、ならびに Global Shard の非テナント DML ジョブ）だけを対象とし、Tenant Shard へのファンアウトは一切行わない（単一テナント DML ジョブの ID は `OBJECT_NOT_FOUND` とする。Meta Shard と Global Shard の一方に対象 ID のジョブが存在すればその結果を返し、一方に存在せず他方が `LEADER_UNAVAILABLE` で未確認の場合は誤って不在とせず `LEADER_UNAVAILABLE` を返し、両方で不在を確認できたときだけ `OBJECT_NOT_FOUND` とする）。

| 状態 | 意味 |
| --- | --- |
| `RUNNING` | 動いている |
| `PAUSED` | 一時停止している |
| `SUCCEEDED` | 成功して、終わった |
| `FAILED` | エラーで止まった。DML のジョブは、続けられる。DDL のジョブは、終わっている |
| `KILLED` | `KILL JOB` または `DROP ... CASCADE` で、終わった。復元のときに終わることもある（下の項目） |

| 操作 | 遷移する状態（`changed = true`） | すでに目標状態（`changed = false`） | 拒否する状態（`INVALID_STATE`） |
| --- | --- | --- | --- |
| `PAUSE JOB` | `RUNNING` → 処理中の塊を終えて停止バリアを確認し、`state = 'PAUSED'` | `PAUSED`（未完了の停止バリアがあれば完了を確認して `state = 'PAUSED'`） | `FAILED`（DML・DDL とも）、`SUCCEEDED`、`KILLED` |
| `RESUME JOB` | `PAUSED`、または DML ジョブの `FAILED` → 止まった位置から続け、`state = 'RUNNING'` | `RUNNING`、または `SUCCEEDED`（直前の再開後に完了した場合を含む。現在の状態を `state` に返す） | DDL ジョブの `FAILED`、`KILLED` |
| `KILL JOB` | `RUNNING`、`PAUSED`、または DML ジョブの `FAILED` → 処理中の塊を終えて停止バリアと枠解放を確認し、`state = 'KILLED'` | `KILLED`（未完了の停止バリアと枠解放があれば完了を確認して `state = 'KILLED'`） | `SUCCEEDED`、DDL ジョブの `FAILED` |

* 操作できるのは、宛先スコープに到達可能な認証情報（`ControlJobRequest.tenant = (T, id)` 指定時はテナント型 `T` の `ANY TENANT` を持つテナント非束縛認証情報または `(T, id)` に縛られた JWT、`tenant` 省略時はテナント非束縛認証情報。スコープ外は入口で `PERMISSION_DENIED`）のうち、`admin` ロールを持つもの、またはそのジョブが記録した対象オブジェクト ID／名前空間 ID に対する登録・実行権限（DDL ジョブでは対象名前空間の `ALTER` 権限で `ANY TENANT` や `JOB` は不要。DML ジョブでは枠占有対象の DML 権限＋`JOB` 権限、横断 DML ジョブではそのテナント型の `ANY TENANT` を含み、対象オブジェクトが `DROP` された後の終了済みジョブ照合では名前空間の `ALL`／`DROP` 権限、名前空間削除後は `admin` にフォールバックする。ただし[`system.migrations`](migrations.ja.md#記録)に紐付くマイグレーションジョブの操作は `admin` ロールのみ）を現在持つものであり、登録したトークン本人かどうか（所有者）にはよらない（対象権限を持っていれば `system.jobs` の `SELECT` 権限がなくても操作でき、オブジェクトの `RENAME` やトークンの入れ替え後も同じロールで続けて操作できる）。入口のスコープ検査を通過した認証情報では、宛先スコープ内にその ID のジョブが存在しない場合は `OBJECT_NOT_FOUND` とし、ジョブが存在するが操作に必要な権限を持たない場合は、そのスコープの `system.jobs` を読む権限（明示 `GRANT SELECT ON TABLE system.jobs`、`monitor`、または `admin`）を持つとき `PERMISSION_DENIED`、持たないとき存在しない ID と同じく `OBJECT_NOT_FOUND` とする（[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）。
* `ControlJobRequest.tenant` に空でない `fence_token` を指定した場合（正規形式違反は `INVALID_VALUE`、`tenant` 未設定時は `INVALID_REQUEST`）は、対象テナントが現在もその `fence_token` で遮断中でなければ（未遮断時を含め）`TENANT_FENCED` で拒否する。対象テナントが [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって遮断中である場合、進行を止める `PAUSE JOB` と `KILL JOB` は `fence_token` を省略しても（および担当シャードの [`DISK_FULL`](operations.ja.md#ディスクの空きと書き込みの失敗) 中も）受け付ける。これに対し、遮断中のテナントに対する `RESUME JOB` はリクエストの `fence_token` が現在の有効な遮断トークンと一致するときだけ受け付け（すでに `RUNNING` または `SUCCEEDED` で `changed = false` を返す場合を含め、省略または不一致は `TENANT_FENCED`、担当シャードの `DISK_FULL` 中は拒否）、再開するジョブ記録にその SHA-256 ダイジェストを束縛する。
* `PAUSE JOB` と `KILL JOB` は、単一シャードのジョブではそのシャードの Raft 確定を、全テナント横断ジョブおよび DDL ジョブでは健全な対象データシャードの Raft 確定停止バリアと不応答シャードの Schema Lease（10 秒）満了を確認してから成功を返すため、成功応答の後（`changed = true` と `changed = false` の両方を含む）に応答シャードでチャンクが確定したり不応答シャードで新規チャンクが提案されたりすることはない（`JB-3`）。
* DML のジョブは、塊がエラーになると、`FAILED` になる。失敗した塊は、何も適用されない。確定した塊は、そのまま残る。原因を直して `RESUME JOB` を実行すると、失敗した塊から続く。一方、DDL のジョブは対象シャードが `DISK_FULL` になった場合は `FAILED` で破棄せず空き容量の回復を自動待機する（待機中の `PAUSE JOB` および `KILL JOB` は受け付ける）。
  * DML ジョブのエラーの例：制約の違反、権限の `REVOKE`、文が使う列やサブクエリ参照先テーブルの削除、対象テナントの `FENCE TENANT` による遮断（`TENANT_FENCED`）、ディスクの空きの不足。
  * テナントごとの塊を実行している途中で失敗した DML のジョブでは、`system.jobs` の `failed_tenant_type` と `failed_tenant` にその塊のテナントの型と ID を記録する（[`system.jobs`](system-views.ja.md#systemjobs)）。行の主キーや列の値は記録しない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。`RESUME JOB` で再開したとき、および `KILL JOB` で強制終了したときは、`error`、`failed_tenant_type`、`failed_tenant` は `NULL` に戻る。
* 枠を使っているテーブルまたはその名前空間に対して `DROP TABLE ... CASCADE` または `DROP SCHEMA ... CASCADE` が実行された場合は（マイグレーション紐付きジョブが枠を使用中のときは `admin` ロールを必須とし）、Meta Shard 上の未完了ジョブおよび各データシャード上の未完了の単一パーティション DML ジョブ（`RUNNING`、`PAUSED`、`FAILED` のすべて）を `KILLED` に遷移させてすべての枠を解放し、健全な対象データシャードの Raft 適用バリア（不応答シャードは Schema Lease の満了）を満たしてから成功を返す（`JB-3`、[削除](schema-changes.ja.md#削除)）。
* DDL のジョブが失敗または強制終了された場合は、作成途中の索引や制約のデータを自動で破棄し、変更前のスキーマ状態を保つ。
* ジョブの状態と、どこまで処理したかを永続化する。サーバーが再起動しても、続きから自動で再開する。高可用性構成では、リーダーが替わっても新しいリーダーで続く。
* バックアップから復元した DB（`osmia restore`）および物理複製した DB（`osmia clone`）では、未完了の **DDL ジョブと DML ジョブの双方**（および対応する `system.migrations` の状態）が `'PAUSED'` になる（さらに `osmia restore`・`osmia clone`・`--quiesce` で起動したインスタンスでは、`RESUME BACKGROUND` まで全ジョブのチャンク実行が静止する。[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)）。復元・複製した DB で、スキーマ変更や行の変更が裏で勝手に進行して復元時点の状態（`OP-2`）を変えてしまうのを防ぐためである。
* ただし、復元した時点の状態が次のどちらかに当たる未完了の DML ジョブは、`'PAUSED'` でなく `'KILLED'` になる。確定した塊は、そのまま残る。`osmia restore`、`osmia clone`、復元したディレクトリの[引き継ぎ](operations.ja.md#引き継ぎ)で、同じである。
  * 枠を使うテーブル（`INSERT ... SELECT` では、読む元と入れる先の両方）のどれかが、もうない。再開しても動かせないためである。
  * 単一テナントまたは非テナントのジョブが枠を使うテーブルのどれかで、未完了の全テナント横断の DML ジョブも枠を使っている（そのジョブ自身が上の条件で `'KILLED'` になる場合を除く）。1 つのテーブルの枠を、2 つのジョブが同時に使うことを防ぐためである（[枠](#枠)）。
* ジョブは、通常のトランザクションを優先して動く。通常のトランザクションが混んでいるときは、ジョブが遅くなる。ジョブの速さを決める設定は、持たない。
* ジョブは、登録した認証情報のロールの権限で動く。権限は塊ごとに確かめ、途中で `REVOKE` されたら、ジョブを失敗として止める。
* ジョブを見られる範囲と、操作できる範囲は、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)にある。
* **終了したジョブ記録の保持期間と容量上限：** DML のジョブが終了状態（`'SUCCEEDED'` または `'KILLED'`）に遷移するときは、同じコミットで実行用のパラメータ値と再開用の主キー位置を取り除き、[`system.jobs`](system-views.ja.md#systemjobs) の表示と `ControlJob` の収束判定に必要な正規化済み `statement` とメタデータだけを残す。終了状態に達したジョブの記録（`'SUCCEEDED'`、`'KILLED'`、および再開を持たない DDL ジョブの `'FAILED'`。再開可能な DML ジョブの `'FAILED'` は未完了枠であり保持対象外）は、終了時刻から **`14 日`**、かつ **1 シャード（Meta Shard・Global Shard・各 Tenant Shard）あたり最大 `128 MiB`** の範囲で保持し、期間または容量を超えた古い終了記録から自動削除する（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。マイグレーション（[`ApplyMigration`](migrations.ja.md#記録)）から登録されたすべてのジョブは Meta Shard が親ジョブ記録を持ち、状態遷移と同じ Meta Shard コミットで [`system.migrations`](system-views.ja.md#systemmigrations) の状態を更新するため、終了記録の回収後も `osmia migrate status` や `osmia migrate up` の判定が変わることはない。現在のジョブ数と記録容量は `osmia_jobs` と `osmia_job_records_bytes` で監視できる（[監視指標](operations.ja.md#監視指標)）。
* CLI では、`osmia jobs` で一覧を見られ、`osmia jobs wait <id>` で進み具合を表示しながら完了を待てる。`--tenant <型名>:<ID>` を指定したときはそのテナントの単一テナント DML ジョブをモード ① の `Query`（遮断中のテナントでは `--fence-token` を添付可）で読み、`--tenant` を省略した既定では公式 SDK の `WaitJob` と同じくモード ② の `Query`（`SELECT ... FROM system.jobs`）で Meta Shard と Global Shard の非テナントジョブだけを読む（Tenant Shard へのファンアウトを行わず、`SELECT ON TABLE system.jobs` 権限だけで待機できる）。全パーティションのジョブを横断して一覧するときは `osmia jobs --cross-tenant`（モード ③ の `CROSS TENANT SELECT ... FROM system.jobs`、`monitor` または `admin` ロールが必要。`--tenant`・`--fence-token`・`osmia jobs wait` との併用、および `--tenant` なしでの `--fence-token` 指定は終了コード `3` のエラー）を使う。
