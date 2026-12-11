# API

OsmiaDB は、**gRPC（Protobuf）を正規プロトコル**とし、**HTTP/JSON（Connect プロトコル）を補助口**として提供する。公式 SDK が担う自動やり直し・リース延長・型正規化などのクライアント契約は[公式 SDK の契約](sdk.ja.md)にある。

## 設計方針

1. **データプレーンの完全同型な 2 つの RPC（`ExecuteTx` ≅ `Transaction`）とメタプレーン RPC（`ExecuteCatalogTx` / `Control`）の分離（[トランザクション](transactions.ja.md)）：**
   * **単一パーティションのデータトランザクション（`ExecuteTx` と `Transaction`）：** 一括トランザクションは `ExecuteTx`（単一 RPC）で、対話型トランザクションは `Transaction`（gRPC 双方向ストリーム）で提供する。両者は**完全に同型**であり、同じ単一ステップ表現 `TxStep`（SQL 文 `SqlStep`、構造化 `AppendBatch`、構造化 `EmitMutation`、DLQ 直接投入用の構造化 `DeadLetterMutation`（[DLQ](consumers.ja.md#dlq)）、対象を明示した決着・取り消しの `Settlement` の `oneof` と、任意の件数条件 [`Assertion`](sql.ja.md#assert)）を共有する。`ExecuteTx` で送れるステップ列は例外なく `Transaction` でも 1 ステップずつ送れ、`CommitTx` にも最終往復に同乗させる任意の `repeated TxStep steps` を添えられる（専用の `CommitTx.settlements` や `settlementIndex` は持たない）。
   * **Meta Shard カタログトランザクション（`ExecuteCatalogTx`）：** DDL、認証・権限の文、全テナント横断の `IN BACKGROUND` DML ジョブ登録、および Meta Shard カタログ内のマイグレーション記録（`MigrationRecord migration`。[記録](migrations.ja.md#記録)）は、データプレーンの `ExecuteTx` に相乗りさせず専用の単一 RPC `ExecuteCatalogTx`（HTTP/JSON 対応、事前検証用の `bool dry_run` 付き）で送る。これにより、リクエスト内の SQL をパースして宛先 Raft グループを推測する暗黙ルーティングと、データ用 RPC への管理台帳フィールドの露出を構造的になくす。公式 SDK は、対話型データトランザクションを関数として受け取り、競合時に自動でやり直す API（例：`db.Transaction(ctx, func(tx) error)`）を主な入り口とする。
2. **単一順序の `TxStep` による SQL 文と構造化ステップの統一：**
   `EMIT`、`CANCEL`、`ACK` / `NAK` / `DEFER` / `TERM`、および Append-Only テーブルへの追記（`AppendBatch`）は、SQL 文のステップ（`TxStep.sql`）としても構造化ステップ（`TxStep.append`、`TxStep.emit`、`TxStep.dead_letter`、`TxStep.settle`）としても任意の順序で混在させて送れる。
   * **原則の例外（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）：** SQL では `EMIT ... FROM`、`INSERT ... SELECT`、`RETURNING`、CLI で自然に書け、構造化ステップではバイナリ列を含むイベント、実行時に件数が決まる `receipt` の決着、大量行のバッチ追記を SQL 文字列の組み立てやエスケープなしに型安全かつ高スループットに扱えるためである（HTTP/JSON の補助口の利用者も JSON オブジェクトのまま送れる）。
   * **実行順序と可視性の一貫性：** `ExecuteTxRequest.steps` の各ステップは送られた配列順（`0, 1, ...`）にそのまま実行され、対話型 `Transaction` で同じ順に `TxStep` を 1 つずつ送った場合とまったく同じトランザクション内可視性と結果を持つ。したがって、構造化 `AppendBatch` が追記した行は同じトランザクションの後続の `SELECT` や `EMIT ... FROM` から直ちに読め、構造化 `Settlement` の `Cancel` を構造化 `EmitMutation` の前に置けば同じ `NAMED` イベントを取り消してから再発行でき、[`assert`](sql.ja.md#assert) も件数を持つすべてのステップに同じ規則で付けられる。
   * 構造化 `EmitMutation` は、`EMIT` 文の `FROM` 句と `RETURNING` 句以外の句に対応する（`target` で対象 Stream または Queue を指定し、`columns` と `values` で非生成列に値を渡し、`async`（`bool`）は [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) に、`visible_at` は `VISIBLE AT` に、`visible_after` は `VISIBLE AFTER` に対応する。`async = false` の既定では `TENANT KEY` 対象の `TENANT KEY` 列を省略したときにトランザクションのテナント ID を補い、`async = true` では任意の Stream・Queue（`TENANT KEY` 付きおよびグローバル）を対象にでき、`TENANT KEY` 付きを対象とするときは `TENANT KEY` 列の明示指定を必須とする。省略された列への `DEFAULT` 適用、生成列の自動計算、`columns` の重複・生成列指定・要素数不一致に対する `INVALID_REQUEST`、および権限・型・`NOT NULL`・`CHECK` 制約・大きさの上限の検証は SQL の `EMIT` と同じ規則に従う）。
   * 構造化 `AppendBatch` は、Append-Only テーブルへの複数行の一括追記に対応する（通常テーブルを指定した場合はエラー `INVALID_REQUEST`）。省略された列には `DEFAULT`（およびテナント付きトランザクションの `TENANT KEY` 列にはトランザクションのテナント ID、生成列は自動計算）を適用し、権限・型・`NOT NULL`・`CHECK` 制約・`DEDUP KEY`・テナント一致・大きさの上限は SQL の `INSERT` と同じ規則で検証する。
     * 任意の `on_conflict`（既定の `ON_CONFLICT_ERROR`、または `DEDUP KEY` を宣言したテーブルでのみ指定できる `ON_CONFLICT_DO_NOTHING`。実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）を持つ。`ON_CONFLICT_ERROR` で重複した行は `UNIQUE_VIOLATION`（`stepIndex` と `rowIndex` 付き）とし、`ON_CONFLICT_DO_NOTHING` では重複行をスキップして実際に追記された行数を `AppendResult.count` に返す（`DEDUP KEY` のないテーブルに `ON_CONFLICT_DO_NOTHING` を指定した場合は `INVALID_REQUEST`）。
     * `columns` に重複した列名や生成列を指定した場合、または各 `Row` の値の数が `columns` の数と一致しない場合はエラー（`INVALID_REQUEST`）とする。
     * `rows` が空の場合も、テーブルの存在・権限・`columns`・`on_conflict` の妥当性を検証したうえで `count = 0` を返す。
3. **Consumer および Queue の購読専用ストリーム：**
   Consumer および Queue の購読は同一 gRPC サービス上の双方向ストリーム `Consume`（開始メッセージ `SubscribeInit.target` に対象の Consumer 名または Queue 名を指定）で提供する。HTTP/2 の多重化により 1 本の TCP 接続で複数の Consumer・Queue を並列に処理でき、クライアントが送るクレジットで配信量を制御する。公式 SDK は処理中の自動リース延長（`EXTEND`）と Graceful Shutdown を標準提供する。
4. **読み取り専用 RPC、HTTP/JSON の対応範囲、認証：**
   * `Query` RPC は、読み取り専用である。どの文をどの RPC で送れるかは、[文の送り方](sql.ja.md#文の送り方)にある。
   * HTTP/JSON 補助口は単一 RPC（`ExecuteTx`、`ExecuteCatalogTx`、`Settle`、`Control`、`GetServerInfo`）とサーバーストリーミングの `Query` に対応する。双方向ストリーム（`Transaction`、`Consume`）は gRPC 専用とする。
   * 認証トークンは gRPC メタデータまたは HTTP ヘッダの `Authorization: Bearer <token>` で渡す（[認証の方式](security.ja.md#認証の方式)）。
   * リクエストには、`traceparent` ヘッダ（W3C Trace Context）を付けられる（[エラーとログの突き合わせ](errors-and-logs.ja.md#エラーとログの突き合わせ)）。
   * `x-osmia-min-catalog-version` ヘッダは、`ExecuteTx`、`Transaction`、`Query` に加え、`ExecuteCatalogTx`、`Consume`、`Control` でも指定できる。10 進の非負整数として不正な値は `INVALID_VALUE`、追いつき中に Meta Shard へ到達できない場合は `LEADER_UNAVAILABLE` を返す。
   * 複数シャードにまたがる `SettleRequest` で一部シャードが処理済み・別シャードが到達不能となった場合、実行済み操作があるため RPC 全体を `UNAVAILABLE` で失敗させず、失敗した要素の `SettleResult.error_reason` に `LEADER_UNAVAILABLE` を返す。

## gRPC サービス定義

サービスの定義は [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) にある。

* `QueryRequest`、`SqlStep`、`ControlRequest` の `params` は `repeated Value` ではなく `map<string, Value>`（キーは先頭の `$` を除いたパラメータ名）を持ち、キーの不在で未指定（Omitted）、`null_value` で明示的な `NULL`、各型のフィールドで値を表す（HTTP/JSON の補助口でも標準の JSON オブジェクト `"params": {"status": ...}` へそのまま変換され、種類未設定の空オブジェクト `{}`・未知キー・必須キー不在は `INVALID_REQUEST` とする。[実行規則](sql.ja.md#実行規則)。実装する変更で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* `ExecuteTxRequest.steps`（`repeated TxStep`）、`TransactionRequest.execute`（`TxStep`）、および対話型コミット同乗用の `CommitTx.steps`（`repeated TxStep`）は `oneof kind { SqlStep sql; AppendBatch append; EmitMutation emit; DeadLetterMutation dead_letter; Settlement settle; }` と任意の `Assertion assert` を持ち、`ExecuteTxResponse` と `CommitTxResult` はどちらも完全に同型な `{ repeated TxStepResult results; bool replayed; }`（`CommitTxResult.emits` は持たない）として、`TransactionResponse.step`（`TxStepResult`）と同じく各ステップに対応する `StepResult`・`AppendResult`・`EmitResult`・`DeadLetterResult`・`SettleStepResult` を返す。`ExecuteTxRequest` は事前検証用の `bool dry_run`（[一括トランザクションの結果](transactions.ja.md#一括トランザクションの結果)）を持ち、Meta Shard 専用の `ExecuteCatalogTxRequest` は `repeated SqlStep statements`・`idempotency_key` / `idempotency_ttl`・`tag`・`bool dry_run`・任意の `MigrationRecord migration`（[記録](migrations.ja.md#記録)）を持って `ExecuteCatalogTxResponse { repeated StepResult results; bool replayed; }` を返し、`ControlResponse` は `uint64 count`（[文の結果](sql.ja.md#文の結果)）を持つ（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* `ExecuteTxRequest`、`BeginTx`、`QueryRequest`、および `DeliveredMessage` の `tenant` は単なる `string` ではなく `TenantKey { string type = 1; string id = 2; }`（`type` は `<schema>.<type>`、`id` は正規化済みの [テナント ID](tenants.ja.md#テナント-id)。テナントなしの Global Shard 操作や `CROSS TENANT` クエリでは未設定）を持つ。また `QueryRequest`、`BeginTx`、および `ExecuteTxRequest` は、単一テナント遮断時の操作用の `string fence_token`（[`FENCE TENANT` と `UNFENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)。`tenant` 未設定のリクエストに空でない `fence_token` を指定した場合は `INVALID_REQUEST`）を持つ。`EmitResult` は `optional uint64 seq`・`optional google.protobuf.Timestamp emitted_at`・`optional google.protobuf.Timestamp visible_at`・`bool queued_in_outbox`・`repeated string caused_by`（`EMIT ASYNC INTO` または `EmitMutation.async = true` で Outbox に積まれた場合は `queued_in_outbox = true` とし、`seq` と `visible_at` は未設定とする。対話型トランザクションの途中応答 `TransactionResponse.step` ではコミット時確定の `seq`・`emitted_at`・`visible_at`・`caused_by` を未設定または空とし、`ExecuteTxResponse.results` と `CommitTxResult.results` では確定値を返す。[一括トランザクションの結果](transactions.ja.md#一括トランザクションの結果)、[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）を持ち、`DeadLetterResult` の `seq` も `optional uint64 seq`（途中応答では未設定）とする（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* `EmitMutation`、`SubscribeInit`、`DeadLetterMutation`、およびトランザクション内の `Settlement` は、いずれも対象オブジェクト名を `string target`（`EmitMutation` と `Settlement.Cancel` では `<stream>` または `<queue>`、`SubscribeInit`・`DeadLetterMutation`・決着の `Settlement` では `<consumer>` または `<queue>`）で指定する。`EmitMutation` と `DeadLetterMutation` は `columns`（`repeated string`）と `values`（`repeated Value`）を持ち（`EmitMutation` はさらに `bool async` を持つ）、`DeliveredMessage` は `columns`（`repeated Column`）と `values`（`repeated Value`）、型付きの Schedule・因果属性（`optional string schedule`、`optional google.protobuf.Timestamp scheduled_at`、`optional string schedule_trigger`、`repeated string caused_by`。[Stream を読む](streams.ja.md#stream-を読む)）、および `defer_count`（`uint64`：先送りした回数）を持ち、`deliver_count` は先送り後の再配信を除いた配信回数を運ぶ（`Settlement` と `SettleAction` は `Defer` を持つ。実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。

## `Query` の結果

`Query` は、1 つのスナップショットを読み、行を分けて返す（複数シャードにまたがる `CROSS TENANT` の横断 `Query` は各シャード内のスナップショットを読み、シャード間の厳密な同一瞬間スナップショットは約束しない。[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)）。

* 行の後にエラーが届いた場合、それまでに届いた行は、そのスナップショットの結果の先頭の部分である。結果は、完全ではない。例は、`SNAPSHOT_EXPIRED`、`QUERY_KILLED`、後の行の評価のエラー、接続の切断である。
* サーバーは、送った行を取り消せない。続きが要る場合は、アプリが、受け取った最後のキーから新しいクエリを始めるか、[ページング](#ページング)を使う。新しいクエリは、別のスナップショットを読む。
* サーバーは、gRPC のフロー制御に従う。クライアントが読むのを止めると、サーバーは走査を止める。
* 公式 SDK がやり直す時点は、[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)にある。

## ページング

`QueryRequest` と `SqlStep` は `page_size`（`uint32`）と `page_token`（`string`）を持ち、`QueryResponse`（最後のフレーム）と `StepResult` は `next_page_token`（`string`）と `prev_page_token`（`string`）を持つ（ページングを作る Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。

* `page_size` が `0`（省略）のときは、ページングを行わない。`page_size` が `0` で `page_token` が空でない場合は、エラー（`INVALID_REQUEST`）とする。
* `page_size` は、結果を切るだけである。`page_size` を受け付けるかどうかは、文の形だけで決まり、索引の有無によらない。1 つのスナップショットの中でページを順にたどって得る行の並びは、同じ文を `page_size` なしで実行し、`ORDER BY` の末尾に一意なキーを補った結果と同じである。
* `page_size` に `1` 以上を指定できるのは、次の条件をすべて満たす `SELECT`（および、その `SELECT` に付けた [`EXPLAIN`](sql.ja.md#explain)）に限る。満たさない文は、行があるかどうかによらず、エラー（`INVALID_REQUEST`）とする。
  * 最上位に `ORDER BY` があり、最上位に `LIMIT`、`GROUP BY`、`HAVING`、集計関数、`DISTINCT`、`UNION` / `UNION ALL`、`unnest` がない。
  * `FROM` が読む対象が、1 つの通常テーブル、1 つの Append-Only テーブル、`FROM <stream>`、`FROM <consumer>`、`FROM <queue>`、`scheduled_events()`、`dead_letters()`、`completed_events()` のどれかである（`WITH` のクエリを `FROM` で読む文、システムビュー、`FROM` のない `SELECT` には使えない。`WHERE` や選択リストのサブクエリおよび `WITH` は書ける。なお `FROM <consumer>`・`FROM <queue>`・`completed_events()` は `Query` RPC 専用である）。
  * 対象がリクエストの時点で 1 つのパーティション（単一テナントまたは Global Shard）に定まっていること。リクエストで `tenant` を指定して読む同じ `TENANT TYPE` の `TENANT KEY` テーブル・Stream・Queue・Consumer（`scheduled_events()`・`dead_letters()`・`completed_events()` を含む）または `SHARED` テーブル、ならびに `tenant` を省略した通常の `Query` / トランザクションから読む非テナントテーブル（`GLOBAL`・`SHARED`）およびグローバル Stream・グローバル Queue・グローバル Consumer（およびそれらを対象とするテーブル値関数）がこれに当たる（`CROSS TENANT` クエリには `page_size > 0` を指定できず、`INVALID_REQUEST` とする。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）。
  * `EXPLAIN <SELECT>` に `page_size` と `page_token` を付けた場合は、対象の `<SELECT>` についてページングの検査を行い、`EXPLAIN` 自身の行はページングせずにすべて返し、`next_page_token` と `prev_page_token` は空にする。
* **一意な順序の自動補完：** サーバーは、`ORDER BY` のキーの末尾に、対象の一意なキーを補い、全順序を確定させる。補うキーの向きは、`ORDER BY` の最後の項（[`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) では選ばれた分岐の最後の項）と同じ向きである。すでにその `ORDER BY`（または分岐）にある列は、補わない。選択リストに `ORDER BY` の列や一意なキーを含める必要はない。
  * 一意なキーは、通常テーブルでは主キーである。他の対象の一意なキーは、[宣言と制約の規則](tables.ja.md#宣言と制約の規則)（Append-Only テーブル）、[Stream を読む](streams.ja.md#stream-を読む)（`FROM <stream>` と `scheduled_events()`）、[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)（`FROM <consumer>` と `FROM <queue>`）、[DLQ](consumers.ja.md#dlq)（`dead_letters()`）、[完了したイベントの記録と因果リンク](consumers.ja.md#完了したイベントの記録と因果リンク)（`completed_events()`）にある。
  * 補うキーの向きを、読むのに使うキーによらずに決めるのは、索引を作ったり消したりしても、ページの行の並びが変わらないようにするためである。
* **トークンの性質と検証：** `page_token`、`next_page_token`、`prev_page_token` は不透明な文字列であり、中身に意味はなく、利用者は解釈しない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)のデータの値として扱う）。
  * トークンは、境界の論理的なキー値、次のページと前のページのどちらを指すか、およびクエリの指紋（コメント・末尾の `;`・字句間の空白・キーワードと組み込み関数名と組み込みの型名の大文字小文字だけを正規化し、名前付きパラメータ名とリテラルの型および値を保った SQL 文、パラメータ名の UTF-8 バイト順に並べたパラメータの状態と値（未指定の省略可能パラメータは `NULL` や空文字列とは異なる専用の印で記録する）、`tenant`）を持つ。ストレージのファイル名、オフセット、カタログの内部 ID（テーブル ID や索引 ID）は含めない。コンパクション、シャードの移動・分割、索引の追加や削除、境界の行そのものの削除が起きても、有効なまま続きから再開でき、途中で `OPTIONAL` 条件の省略有無や `ORDER BY SWITCH` のソート分岐ラベルを変えた場合は指紋不一致（`INVALID_VALUE`）で確実に検出される。
  * 形式が正しくない `page_token`、またはクエリの指紋が一致しない `page_token` を渡した場合は、エラー（`INVALID_VALUE`）とする。
  * 正順の要求（`page_token` が空、または `next_page_token` を指定）では、範囲の正順の終端に達したときだけ `next_page_token` を空にする。`prev_page_token` は、`page_token` が空の初回では空とし、`next_page_token` を指定した回では返した最初の行の手前（返した行が `0` 行のときは、渡された `page_token` の境界を含む手前）を指すトークンを返す（逆方向への走査は行わない）。
  * 逆順の要求（`prev_page_token` を指定）では、境界の手前の行を、境界に近い方から最大 `page_size` 行選び、文が宣言した `ORDER BY` の順で返す（そのために持つ行は、文の作業メモリに数える。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。範囲の逆順の終端（先頭）に達したときだけ `prev_page_token` を空にし、`next_page_token` は返した最後の行の次（返した行が `0` 行のときは、渡された `prev_page_token` の境界を含む次）を指すトークンを返す。
* **1 ページの件数と走査上限：** 1 ページが返す行は、最大 `page_size` 行である（`StepResult.count` は、そのページが返した行の数になる）。
  * キーの順に読める読み取り（通常テーブルは[索引の選び方](sql.ja.md#索引の選び方)、他の対象は上の一意なキーと同じ場所にある）では、1 ページの走査量を上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)の `64 MiB`）で打ち切る。ただし、1 つのエントリまたは行を処理する前には打ち切らない。範囲の終端より前に上限に達した場合は、エラーにせず、そこまでに見つかった行（`0` 行を含む、`page_size` 以下の行）と、最後に走査した位置の続きのトークンを返す。
  * キーの順に読めない読み取りでは、条件に合う行をすべて読み、そのうち境界より後（逆順の要求では手前）の最大 `page_size` 行を返す。途中までの結果がないので、走査量の上限では打ち切らない。この読み取りは、`page_size` のない文と同じ上限に従う（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。並べ替えのために持つ行は、`page_size` 行と、続きがあるかを確かめるための 1 行までであり、条件に合う行の数とともに増えない。
  * どちらの読み取りも、同じ行を同じ順で返す。違うのは、読む量だけである。索引を足すと、キーの順に読めるようになることがある。
  * キーの順に読める読み取りで、上限に達する前に `page_size` 行が揃ったときは、キーの走査を 1 エントリだけ先へ進めて範囲内に未走査のエントリがあるかを確かめる。その先読みエントリについては残余の `WHERE` 条件も選択リストの式も評価せず、`ORDER BY` が使わない選択リストの式は、そのページが返す行についてだけ評価する（[評価の順](expressions.ja.md#評価の順)）。残りのエントリが後のページの `WHERE` で除かれた場合は、その後のページが `0` 行と空のトークンを返して終わる。
  * 最終ページ以外で常に `page_size` 行が返ることは約束しない。続きがあるかどうかは、`next_page_token`（逆順では `prev_page_token`）が空かどうかだけで判定する。
* **スナップショット：** 単発の `Query` のページングは、ページごとにその時点の最新のスナップショットを読み、ページを返し終えたら解放する。複数のページを 1 つのスナップショットに固定して読むには、対話型トランザクション（`Transaction`）の中で `SqlStep` に `page_size` と `page_token` を渡す（一括トランザクション `ExecuteTx` の `SqlStep` も、そのトランザクションのスナップショットを読む。[トランザクション](transactions.ja.md)）。

## `tag`

`tag` は、アプリのどの処理が送ったリクエストかを表す名前である（例：`checkout.create_order`）。文の統計と、実行中のクエリの一覧で、絞り込みと集計に使う（[文の統計](system-views.ja.md#文の統計)）。

* `Query`、一括トランザクション、対話型トランザクションに、1 つずつ付けられる。省略できる。
* トランザクションの中の文は、そのトランザクションの `tag` を引き継ぐ。文ごとには付けられない。文は、文の形で見分けられるためである。
* `tag` は、リクエストの項目として渡す。SQL のコメントには書かない。コメントに意味を持たせると、コメントを消したときに統計のまとまり方が変わるためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* 書式は、[名前の規則](limits.ja.md#名前の規則)にある。合わない場合は、エラー（`INVALID_VALUE`）とする。切り詰めたり、文字を置き換えたりはしない。
* `tag` には、処理の種類を表す名前を入れる。利用者の ID やリクエストの ID のように、リクエストごとに変わる値は入れない。種類が増えすぎた分は、文の統計で「その他」にまとまる（[区切りと上限](system-views.ja.md#区切りと上限)）。
* `tag` は、実行の結果を変えない。冪等キーで比べるリクエストの中身にも含めない（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。

## テスト用サービス

`--in-memory` で起動したインスタンスでのみ有効になるテスト専用サービスを提供する（[開発とテスト](operations.ja.md#開発とテスト)）。通常起動のサーバーでは拒否する（`INVALID_STATE`）。

サービスの定義は [`proto/osmia/v1/test_service.proto`](../../proto/osmia/v1/test_service.proto) にある。

* `delta` が 0 以下の場合、ない場合、`google.protobuf.Duration` として正しくない場合、仮想時計を timestamp の範囲の外まで進める場合は、エラー（`INVALID_VALUE`）とする。

## 型の Protobuf 表現

SQL の型と `Value` のフィールドの対応は [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) にある。各型の意味と制約は[型](types.ja.md)にある。

* `UUID` の標準形式は、[`UUID`](types.ja.md#uuid) にある。
* 名目型（[名目型](types.ja.md#名目型)）は、`Value` では基底スカラー型と同じフィールドを使い、結果の `Column.type` では `<schema>.<type>`（および `Nullable(<schema>.<type>)`、`Array(<schema>.<type>)` など）の形で送る。
* `Array` と `Map` においても、`Value` の `null`（`NullValue`）はコレクション自体の不在（`NULL`）を、要素が 0 個の `array_value` / `map_value` は空のコレクション（`ARRAY[]` / `MAP[]`）をそれぞれ表し、両者を暗黙に同一視しない（[`NULL`](types.ja.md#null)）。式の評価結果が不在になりうるコレクション列では、結果の `Column.type` は `Nullable(Array(...))` または `Nullable(Map(...))` となる。
* `StructValue` は、フィールドの名前を持たない。フィールドの名前と型は、結果の `Column.type` の型の名前で送る。例：`Struct(id INT64, name Nullable(STRING))`。型の名前は、SQL で型を書く形と同じである。値ごとに名前を送らないのは、型に一度書けば足りるためである。
* `StructValue` の値の数が、フィールドの数と違う場合は、エラー（`TYPE_MISMATCH`）とする。
* サーバーが返す `MapValue` の要素は、キーの昇順に並ぶ（[`Map`](types.ja.md#map)）。サーバーは、どの順に並んだ `MapValue` も受け付ける。

HTTP/JSON の補助口では、Protobuf の標準の JSON 変換規則に従う。この規則では、`INT64` と `UINT64` の値は JSON の文字列（例：`"42"`）になる。JavaScript の数値では 2⁵³ を超える整数を正確に表せないためである。

## エラー

gRPC の標準のステータスコードに `google.rpc.ErrorInfo` を添えて返す（Google AIP-193 の方式）。

* サーバーが返すエラーは、[`defs/reasons.txtpb`](../../defs/reasons.txtpb) にある `reason`（`reasons`）または `reason` を持たない gRPC コード（`without_reason`）のどれかである。`reason` を持たないエラーには、`google.rpc.ErrorInfo` を添えない。
* 1 つの `reason` は、常に同じ gRPC コードで返す。対応と公式 SDK のやり直しの分類は [`defs/reasons.txtpb`](../../defs/reasons.txtpb) だけに書く。他の仕様書は、エラーを `reason` で示す。
* `reason` は、呼び出し側の対処が変わる単位で分ける。プログラムを直すしかない誤り（書き方、型、定義）は少数の `reason` にまとめ、細目は `message` と `metadata` で伝える。
* `reason` と `metadata` の項目は、利用者がプログラムで分岐に使える。追加はするが、意味の変更、削除、分割はしない（[互換性](operations.ja.md#互換性)）。`message` は人が読むための文であり、変わることがある。
* `message` の規則と、エラーの大きさの上限は、[エラーの規則](errors-and-logs.ja.md#エラーの規則)にある。
* 各仕様書が「できない」「使えない」「書けない」と定めたことを、文やリクエストに書いた場合は、`INVALID_REQUEST` を返す。別の `reason` を返す場合は、その場所に書く。
* 各仕様書が「持たない」と定めた構文、型（`VARCHAR(255)` のような長さ指定付きの型など）、関数を文に書いた場合は、`SQL_SYNTAX` を返す。文法にないためである。仕様書にない関数の名前を書いた場合も、同じである（引数を持たない未定義の型名は、[名目型](types.ja.md#名目型)の解決により `OBJECT_NOT_FOUND` になる）。別の `reason` を返す場合は、その場所に書く。


* `CANCELLED` の結果が分からない場合があるのは、Journal がエントリを受け取った後は、リクエストを止めてもエントリの確定は止まらないためである（[責務と、その境界](architecture.ja.md#責務とその境界)）。

各エラーの詳しい規則は、次の節にある。

* `TX_CONFLICT`：[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)
* `QUERY_KILLED`：[`KILL QUERY`](system-views.ja.md#systemqueries-と-kill-query)
* `ASSERTION_FAILED`：[`assert`](sql.ja.md#assert)
* `RECEIPT_INVALID`：[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term)
* `IDEMPOTENCY_KEY_REUSED`：[冪等キー](transactions.ja.md#冪等キーidempotency_key)
* `REFERENCE_VIOLATION`：[リンクの検査](tables.ja.md#リンクの検査)、[リンクとテナント](tenants.ja.md#リンクとテナント)
* `DEPENDENTS_EXIST`：[削除](schema-changes.ja.md#削除)、[参照されている列](schema-changes.ja.md#参照されている列)、[リンクの検査](tables.ja.md#リンクの検査)、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)、[認証情報の管理](security.ja.md#認証情報の管理)
* `JOB_IN_PROGRESS`：[枠](jobs.ja.md#枠)
* `TENANT_FENCED`：[`FENCE TENANT` と `UNFENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)（`FAILED_PRECONDITION`、公式 SDK は自動でやり直さない。実装する PR で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に加える）
* `TENANT_NOT_DRAINED`：[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)（`FAILED_PRECONDITION`、公式 SDK は自動でやり直さない。当該テナントに未完了イベントが残っている状態での `FORCE` なしの `PURGE TENANT` で返し、`metadata` の `pendingCategory`（`'pending'`、`'dlq'`、`'scheduled'`、`'outbox'` のいずれか）と `pendingCount` で最初に見つかった未完了分類と件数を伝える。実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に加える）
* `NAMED_EVENT_EXISTS`：[時刻指定のイベント](streams.ja.md#時刻指定のイベント)
* `TYPE_MISMATCH`：[暗黙の型変換の禁止](types.ja.md#暗黙の型変換の禁止)
* `TENANT_MISMATCH`：[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)
* `BUFFER_FULL`、`TENANT_QUOTA_EXCEEDED`：[`CREATE STREAM`](streams.ja.md#create-stream)、[`CREATE QUEUE`](queues.ja.md#create-queue)、[再投入](consumers.ja.md#再投入)、[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)（旧 `STREAM_FULL` は Stream と Queue 共通の `BUFFER_FULL` に改名し、実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) の `retired` へ移す）
* `DISK_FULL`：[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)
* `TX_TOO_LARGE`、`SNAPSHOT_EXPIRED`、`SIZE_LIMIT_EXCEEDED`：[大きさと時間の上限](limits.ja.md#大きさと時間の上限)
* `SERVER_BUSY`：[上限を超えたときのエラー](limits.ja.md#上限を超えたときのエラー)
* `ISSUER_KEYS_UNAVAILABLE`：[認証の失敗](security.ja.md#認証の失敗)
* `UNAUTHENTICATED` のやり直し：[接続・認証・機能レベル](sdk.ja.md#接続認証機能レベル)
* `UNIMPLEMENTED`：[途中の版の規則](../roadmap.ja.md#途中の版の規則)

一覧にない gRPC コードと `reason` の組を、公式 SDK がやり直すかどうかは、[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)にある。

`metadata` の項目の一覧は [`defs/reasons.txtpb`](../../defs/reasons.txtpb)（`metadata_fields`）にある。値はすべて文字列で、番号は 10 進数で書く。当てはまらない項目は付けない。

* `objectType` の値は、`system.*` システムビューおよび [`EXPLAIN`](sql.ja.md#explain) の `object_type` と大文字・小文字の変換なしに 1 対 1 で一致する `UPPER_SNAKE_CASE`（`"SCHEMA"`、`"TYPE"`、`"TABLE"`、`"STREAM"`、`"QUEUE"`、`"CONSUMER"`、`"SCHEDULE"`、`"COLUMN"`、`"LINK"`、`"INDEX"`、`"CONSTRAINT"`、`"ROLE"`、`"TOKEN"`、`"TOKEN_ISSUER"`、`"JOB"`、`"QUERY"`、`"NODE"`）に統一する。
* `objectName` は、インスタンス内で一意に定まる正規の修飾形で統一する（識別子は `.` を含まないため曖昧にならない。[名前の規則](limits.ja.md#名前の規則)）。
  * インスタンス直下の対象（`SCHEMA`、`ROLE`、`TOKEN`、`TOKEN_ISSUER`、`JOB`、`QUERY`、`NODE`）：`<名前>`
  * 名前空間に属する対象（`TYPE`、`TABLE`、`STREAM`、`QUEUE`、`CONSUMER`、`SCHEDULE`）：`<名前空間>.<名前>`
  * カタログの子要素（`COLUMN`、`LINK`、`INDEX`、`CONSTRAINT`。`INDEX` は索引を張った列の名前を使う）：`<名前空間>.<親オブジェクト>.<名前>`（トランザクションや `DEPENDENTS_EXIST` の検査は複数の名前空間にまたがるため、親の名前空間も常に含める。なお、`WITH` 句などのカタログに属さないクエリ別名に対して存在しない列を参照した `OBJECT_NOT_FOUND` では、`objectName` は付けず `objectType = "COLUMN"` と `sqlOffset` で位置を示す）
* 旧 `table` メタデータキーは廃止し（実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) の `retired` へ移す）、対象オブジェクトを持つすべての制約・参照・バッファ系のエラーも `objectType` と `objectName` で統一して名指しする（実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に反映する）。
  * `UNIQUE_VIOLATION`：`objectType = "TABLE"`、`objectName = "<名前空間>.<テーブル>"`、および通常テーブルの主キー・`UNIQUE` 制約違反では `constraint`（Append-Only テーブルの `DEDUP KEY` 違反は [`system.constraints`](system-views.ja.md#systemconstraints) の名前付き制約ではないため `constraint` を付けない）。
  * `CHECK_VIOLATION`：`objectType`（`"TABLE"`、`"STREAM"`、または `"QUEUE"`）、`objectName = "<名前空間>.<名前>"`、`constraint`。
  * `NOT_NULL_VIOLATION`：`objectType`（`"TABLE"`、`"STREAM"`、または `"QUEUE"`）、`objectName = "<名前空間>.<名前>"`、`column`（[`non_null(<式>)`](expressions.ja.md#null-の剥がしnon_null) の評価結果が `NULL` になった場合は列の違反ではないため 3 つとも付けない）。
  * `REFERENCE_VIOLATION`：`objectType = "TABLE"`、`objectName = "<名前空間>.<テーブル>"`（`LINK ... ENFORCED` を持つ側のテーブル）、`link`。
  * `NAMED_EVENT_EXISTS`、`BUFFER_FULL`、`TENANT_QUOTA_EXCEEDED`：対象が Stream または Queue の場合は `objectType`（`"STREAM"` または `"QUEUE"`）と `objectName`（`<名前空間>.<名前>`）を付ける。[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) が送信元 Outbox の保持上限に達した `TENANT_QUOTA_EXCEEDED` または `BUFFER_FULL` では、特定の 1 つの Stream・Queue の上限ではないため `objectType` と `objectName` を付けず `limit = "outbox"` を付ける。
* 対話型トランザクションでは、`stepIndex` を付けない。文を 1 つずつ送るためである。
* `stepIndex` を文の構文解析とパラメータのエラーにも付けるのは、どちらも位置が 1 つの文に決まるためである。
* 削除されたテーブルや列に書き込んだトランザクションが、コミットで受け取る `OBJECT_NOT_FOUND`（[実行中のトランザクションへの影響](schema-changes.ja.md#実行中のトランザクションへの影響)）には、`stepIndex` を付けない。このエラーは、文を実行したときではなく、すべての文を実行した後のコミットで起きるためである。そのテーブルや列に書いた文が、2 つ以上あることもある。
* `sqlOffset` は、エラーの位置がその文の中で分かる場合に付ける。バイト数で数えるのは、文が UTF-8 のバイト列として届き、どのクライアントでも同じ位置を指すためである。行と列の組は、タブと行の終わりの規則が要るため、使わない。
* `SQL_SYNTAX` の `message` は、位置にあるトークンの種類を書き、トークンの文字列は書かない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。CLI と公式 SDK は、自分が持つ文の写しと `sqlOffset` から、位置を示す。
* `TX_CONFLICT` の `metadata` は、競合した読み取りを名指しする。サーバーと公式 SDK がやり直すため、競合は時間としてしか見えず、開発者はどの読み取りを直せばよいか分からないためである。
* 読み取りは、[`EXPLAIN`](sql.ja.md#explain) の行と同じ項目で名指しする。対象（`objectType`、`objectName`）、使ったキー（`keyType`、`keyName`）、範囲を狭めた列（`rangeColumns`）、パス（`path`）である。開発者が、エラーの項目と、その文の `EXPLAIN` の行を、同じ名前で突き合わせられるようにするためである。キーの値は書かない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。
* 競合した読み取りが 2 つ以上ある場合は、そのうち最初に実行したステップの読み取りを 1 つだけ名指しする。ステップの順は、トランザクションがステップを実行した順（一括トランザクションでは `ExecuteTxRequest.steps` の配列順）である。すべてを書くと、エラーの大きさの上限を超えることがあるためである。そのステップを直した後も競合すれば、次の読み取りが分かる。
* 一括トランザクション（`ExecuteTx` および `ExecuteCatalogTx`）では、SQL ステップと構造化ステップの別なく、常にリクエスト内の 0 始まりの位置を `stepIndex` で示す（対話型 `CommitTx.steps` に同乗させたステップでエラーが起きた場合も、その `CommitTx.steps` 内の 0 始まりの位置を `stepIndex` で示す。構造化 `AppendBatch` 内の特定の行の検証・書き込みエラーでは、あわせて `rows` 内の 0 始まりの位置を `rowIndex` に付ける。旧 `appendIndex`・`emitIndex`・`settlementIndex` は `TxStep` への統合と同時に [`defs/reasons.txtpb`](../../defs/reasons.txtpb) から退役させる）。リクエストのどのステップを直せばよいかが 1 つの項目で分かる。対話型トランザクションの `TransactionRequest.execute` と `TX_CONFLICT` には、`stepIndex` を付けない。アプリは途中の結果を見て次のステップを選ぶので、通し番号からはコードのどの箇所かが分からないためである。読み取りの項目で、ステップが分かる。
* `EXPLAIN` が行を返す読み取り（走査、パス、リンクの検査）では、項目の値は、その行の値と同じである。`EXPLAIN` が `NULL` を返す項目は、付けない。
* 文が書く行のキーの読み取りは、`EXPLAIN` が行を返さないが、名指しする。`INSERT`（および `DEDUP KEY` を持つ Append-Only テーブルへの構造化 `AppendBatch`）が、キーがまだないこと（または重複スキップ時にすでにキーがあること）を読んだとみなす読み取り（[競合の条件](transactions.ja.md#競合の条件)）などである。`keyType` は通常テーブルでは `PRIMARY_KEY` か `UNIQUE`、Append-Only テーブルでは `DEDUP_KEY` とし、`rangeColumns` はそのキーのすべての列である。`path` は付けない。同じキーの行を、2 つのトランザクションが同時に書いたことが分かる。
* イベントの名前の読み取りも、`EXPLAIN` が行を返さないが、名指しする。`NAMED` を付けた `EMIT`（SQL と構造化 `Emit`）と、名前を指定した `CANCEL` が、その名前のまだ見えていないイベントを読んだとみなす読み取り（[競合の条件](transactions.ja.md#競合の条件)）である。`objectType` は `"STREAM"` または `"QUEUE"`、`objectName` はその対象オブジェクト（`<名前空間>.<名前>`）、`keyType` は `EVENT_NAME` である。`keyName`、`rangeColumns`、`path` は付けない。同じ名前のイベントを、2 つのトランザクションが同時に出したか取り消したことが分かる。
* 文が使った定義を、後からコミットした DDL が変えたために競合した場合は、`objectType` と `objectName` だけを付ける。キーを読んでいないためである。項目がそれだけであることで、行の取り合いではなく、スキーマの変更が原因だと分かる。
* `ExecuteCatalogTx` が行う DDL・認証と権限・横断 DML ジョブ登録の読み取り（[競合の条件](transactions.ja.md#競合の条件)の、変える定義と条件）と、冪等キーの記録の読み取りは、名指ししない。`ExecuteCatalogTx` は一括 RPC であり、サーバーがやり直すため、`TX_CONFLICT` が届くことはまれだからである。`stepIndex` は付ける。
* conflict history が上限のためにエントリを捨てたなど、読んだ範囲への書き込みを確かめられずに競合とした場合は、読み取りの項目を付けない。競合した読み取りがないためである。
* `rangeColumns` は、列の名前を `,` でつないだ 1 つの文字列である。`metadata` の値は、すべて文字列だからである。列の名前は `,` を含まない（[名前の規則](limits.ja.md#名前の規則)）。条件が範囲を狭めない読み取りでは、空の文字列を付ける。項目がないことと区別し、全件の走査であることを示すためである。
* `ErrorInfo` の `domain` は、常に `osmiadb` とする。
* サーバーは、実行していないことが確実な場合にだけ `UNAVAILABLE` を返す。
* 公式 SDK は、利用者が `idempotency_key` を付けていなければ自動で付ける。これにより、結果が分からない場合でも安全にやり直せる。
* HTTP/JSON の補助口では、Connect の標準の対応表に従って HTTP のステータスに変換する。
