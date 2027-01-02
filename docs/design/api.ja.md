# API

OsmiaDB は、**gRPC（Protobuf）を正規プロトコル**とし、**HTTP/JSON（Connect プロトコル）を補助口**として提供する。公式 SDK が担う自動やり直し・期限延長・型正規化などのクライアント契約は[公式 SDK の契約](sdk.ja.md)にある。

## 設計方針

1. **データプレーンの 2 つの RPC（`ExecuteTx` と `Transaction`）とメタ・マイグレーション・ジョブ・運用制御 RPC（`ExecuteCatalogTx` / `ApplyMigration` / `StartJob`・`ControlJob` / `Control`）の分離（[トランザクション](transactions.ja.md)、[マイグレーション](migrations.ja.md)、[ジョブ](jobs.ja.md)）：**
   * **単一パーティションのデータトランザクション（`ExecuteTx` と `Transaction`）：** 一括トランザクションは `ExecuteTx`（単一 RPC）で、対話型トランザクションは `Transaction`（gRPC 双方向ストリーム）で提供する。両者は同じ単一ステップ表現 `SqlStep`（SQL 文 `sql`、3 値状態の `map<string, Value> params`、`ExecuteTxRequest.steps` で先行ステップの結果列を `$<名前>` へ結線する `map<string, StepRef> step_params`、任意のページング指定 `page_size` / `page_token`、および任意の 2 軸件数条件 [`Assertion`](sql.ja.md#assert)（`matched` / `changed` の各 `CountBound`：`op` と `count` / `param` / `param_len`））、読み取り専用スナップショット指定 `bool read_only`（[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)）、因果読取下限 `string min_watermark`（[`Watch` とウォーターマーク](#watch-とウォーターマーク)）、およびステップ結果表現 `StepResult`（`matched_count`・`changed_count`・`rows`・ページングトークン・`row_errors`・`returned_row_indices`）を共有する。データプレーンで `step_params` とコミットのときに決まる列の `RETURNING` および `stepIndex` が存在するのは `ExecuteTx` だけであり、対話型トランザクションの `TransactionRequest.execute` は `step_params` とコミットのときに決まる `RETURNING` 項目を `INVALID_REQUEST` で拒否し、応答を待たずに `BeginTx`・`execute`・`CommitTx` / `RollbackTx` を続けて送れる（[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。
   * **Meta Shard カタログトランザクション（`ExecuteCatalogTx`）とマイグレーション適用（`ApplyMigration`）：** 即座に完了する DDL と認証・権限の文は Meta Shard 専用の単一 RPC `ExecuteCatalogTx`（HTTP/JSON 対応、事前検証用の `bool dry_run` 付き）で送り、Meta Shard カタログ内のマイグレーション台帳への版適用・ベースライン記録・未適用ファイル列の連続オーバーレイ検証はすべて Meta Shard リーダー宛ての単一 RPC `ApplyMigration`（gRPC / HTTP/JSON 両対応。[記録](migrations.ja.md#記録)）に分離する。これにより、リクエスト内の SQL をパースして宛先 Raft グループを推測する暗黙ルーティングと、データ・カタログ・ジョブ用 RPC への管理台帳フィールドの露出、およびマイグレーション専用の双方向ストリーム RPC を構造的になくす。公式 SDK は、対話型データトランザクションを関数として受け取り、競合時に自動でやり直す API（例：`db.Transaction(ctx, opts, func(tx) (T, error))`）を主な入り口とする。
   * **バックグラウンドジョブ起動と状態操作（`StartJob` と `ControlJob`）：** 複数のトランザクション（塊）に分けて非同期に進む DDL のジョブ（`START JOB ALTER TABLE ...`）および DML のジョブ（単一パーティションの `START JOB ...` と全テナント横断の `START JOB CROSS TENANT ...`）の登録は、同期・原子的なデータトランザクション（`ExecuteTx` / `Transaction`）にもカタログトランザクション（`ExecuteCatalogTx`）にも混ぜず、専用の単一 RPC `StartJob`（HTTP/JSON 対応、冪等キーおよび事前検証用の `bool dry_run` 付き）で 1 文ずつ送る（[登録](jobs.ja.md#登録)）。これにより、`ExecuteTx` / `Transaction` の全テーブル DML がその場で件数と可視性を確定する純粋なデータ操作に揃い、`ExecuteCatalogTx` から 1 文単独制約の特例が消え、先頭トークンと `tenant` の有無だけでカタログ参照なしに宛先シャード（Meta Shard / Global Shard / 担当 Tenant Shard）が一意に決まる。あわせて、登録済みジョブの状態操作（`{ PAUSE | RESUME | KILL } JOB <式>`）も `tenant` を持たないインスタンス・クラスタ運用制御の `Control` から分離し、`StartJob` やジョブ待機と同じ任意の `TenantKey tenant` を持つ単一 RPC `ControlJob`（HTTP/JSON 対応、`ControlJobResponse { string state; bool changed; }`）で送る（[状態と操作](jobs.ja.md#状態と操作)）。単一テナント DML ジョブの状態操作を担当 Tenant Shard 1 つに閉じ、無関係な Tenant Shard への全シャード横断ファンアウトを構造的になくすためである。
2. **トランザクション内操作の `SqlStep` への一本化（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）：**
   テーブルへの単発・一括挿入（`INSERT INTO ... SELECT ... FROM unnest($rows)`）、イベントの発行（`EMIT [ASYNC] INTO ... [FROM unnest($events)]`）、DLQ への直接投入（[`INSERT INTO dead_letters(<consumer|queue>)`](consumers.ja.md#直接投入)）、Schedule の手動発火（[`TRIGGER SCHEDULE`](schedules.ja.md#手動発火trigger-schedule)）、ならびに配信の決着と未可視予約の取り消し（[`ACK / NAK / DEFER / TERM ON <consumer|queue|schedule>`](consumers.ja.md#ack--nak--defer--term)、[`CANCEL ON <stream|queue> { RECEIPT | NAMED }`](streams.ja.md#cancel)）は、すべて単一パーティションのトランザクション（`ExecuteTx` または `Transaction`）内の `SqlStep` に統一する。並立する構造化変異メッセージも、状態遷移を送る別系統の非トランザクション決着 RPC も持たない。
   * バイナリ列や大量行・複数イベントのバッチデータも、SQL 文字列の組み立てやエスケープを一切行わず、`SqlStep.params` の型付き Protobuf `Value`（`bytes_value` や `Array(Struct(...))`。[配列を行に展開する](expressions.ja.md#配列を行に展開する)）でそのまま渡せる（HTTP/JSON の補助口でも標準の JSON オブジェクトとして送れる）。すべての文が本物の SQL であるため、`RETURNING`、[`assert`](sql.ja.md#assert)、[`system.statement_stats`](system-views.ja.md#systemstatement_stats) の正規化、および [`osmia query check`](cli.ja.md#osmia-query-check) の静的検証が例外や擬似構文なしに一貫して働く。
   * **実行順序と可視性の一貫性：** `ExecuteTxRequest.steps` の各 `SqlStep` は送られた配列順（`0, 1, ...`）にそのまま実行され、対話型 `Transaction` で同じ順に `SqlStep` を 1 つずつ送った場合とまったく同じトランザクション内可視性と結果を持つ（たとえば `CANCEL ON <target> { RECEIPT | NAMED }` を `EMIT` の前に置けば同じ `NAMED` イベントを取り消してから再発行でき、[`assert`](sql.ja.md#assert) も件数を持つすべての文に同じ規則で付けられる）。
3. **Consumer、Queue、および Schedule の購読ストリームと単一パーティションのリアルタイム期限延長（`Extend`）：**
   * Consumer、Queue、および Schedule の購読は同一 gRPC サービス上の双方向ストリーム `Consume`（開始メッセージ `SubscribeInit.target` に対象の Consumer 名、Queue 名、または Schedule 名を指定、単一テナント限定購読時は `SubscribeInit.tenant` に対象テナントを指定）で提供する。HTTP/2 の多重化により 1 本の TCP 接続で複数の Consumer・Queue・Schedule を並列に処理でき、クライアントが送るクレジットで配信量を制御する。
   * 進行中の処理がコミット前に期限だけをリアルタイムに延ばす期限延長は、トランザクションに含めず単一パーティション・単一 `receipt` の単一 RPC `Extend`（`ExtendRequest.tenant` と、配信期限延長 `delivery` または未可視 `VISIBLE AFTER` 予約延長 `scheduled` を明示する `oneof target`）で提供する。1 リクエストを 1 パーティション・1 期限に閉じることで、`receipt` の中身を覗かない `tenant` ルーティング、カタログに基づく事前の静的権限判定、および全 RPC 共通の単一エラーモデル（部分成功なし）を保つ。公式 SDK は処理中の自動期限延長と Graceful Shutdown を標準提供する。
4. **読み取り専用 RPC（`Query` と `Watch`）、HTTP/JSON の対応範囲、認証：**
   * `Query` RPC と `Watch` RPC は、読み取り専用である。どの文をどの RPC で送れるかは、[文の送り方](sql.ja.md#文の送り方)および[`Watch` とウォーターマーク](#watch-とウォーターマーク)にある。
   * 使える RPC は、プロトコルによって次の 3 段に分かれる。
     * gRPC（HTTP/2）は、すべての RPC に対応する。
     * HTTP/JSON 補助口（Connect プロトコル。HTTP/1.1 と HTTP/2 の両方）は、単一 RPC（`ExecuteTx`［`read_only = true` の読み取り専用一括を含む］、`ExecuteCatalogTx`、`ApplyMigration`、`StartJob`、`ControlJob`、`Extend`、`Control`、`GetServerInfo`）と、単方向サーバーストリーミングの `Query`、`Watch`、および `Clone` に対応する。サーバーストリーミングの応答は、Connect のストリーミングの形式で送る。
     * 双方向ストリーム（`Transaction`、`Consume`）は、gRPC 専用とする。HTTP/2 で gRPC 以外のプロトコルを使って呼ぶと、`UNIMPLEMENTED` で断る。`reason` は付けない。HTTP/1.1 で呼ぶと、HTTP の状態 505 で断る。どちらの場合も、リクエストは実行しない。
   * 認証トークンは gRPC メタデータまたは HTTP ヘッダの `Authorization: Bearer <token>` で渡す（[認証の方式](security.ja.md#認証の方式)）。
   * リクエストには、`traceparent` ヘッダ（W3C Trace Context）を付けられる（[エラーとログの突き合わせ](errors-and-logs.ja.md#エラーとログの突き合わせ)）。
   * `x-osmia-min-catalog-version` ヘッダは、`ExecuteTx`、`Transaction`、`Query`、`Watch` に加え、`ExecuteCatalogTx`、`ApplyMigration`、`StartJob`、`ControlJob`、`Consume`、`Extend`、`Control` でも指定できる。10 進の非負整数として不正な値は `INVALID_VALUE`、追いつき中に Meta Shard へ到達できない場合は `LEADER_UNAVAILABLE` を返す。応答ヘッダの `x-osmia-catalog-version` は、`ExecuteCatalogTx`・`ApplyMigration`（`dry_run = true` では検証基点の版）および Meta Shard に登録する `StartJob` では確定した `catalog_version` を返し、`Query`・`ExecuteTx`（`read_only = true` を含む）・`Transaction`（`BeginTx` の開始応答時点）ではその読み取りまたはスナップショットが使う `catalog_version`（`CROSS TENANT` クエリおよび Meta Shard のシステムビューを読む `Query` では計画に使った Meta Shard の `catalog_version`）を返す。

## gRPC サービス定義

サービスの定義は [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) にある。

* `QueryRequest`、`WatchRequest`、`SqlStep`、`StartJobRequest`、`ControlJobRequest`、`ControlRequest` の `params` は `repeated Value` ではなく `map<string, Value>`（キーは先頭の `$` を除いたパラメータ名）を持ち、キーの不在で未指定（Omitted）、`null_value` で明示的な `NULL`、各型のフィールドで値を表す（HTTP/JSON の補助口でも標準の JSON オブジェクト `"params": {"status": ...}` へそのまま変換され、種類未設定の空オブジェクト `{}`・未知キー・必須キー不在は `INVALID_REQUEST` とする。[実行規則](sql.ja.md#実行規則)。実装する変更で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* `ExecuteTxRequest.steps`（`repeated SqlStep`）および `TransactionRequest.execute`（`SqlStep`）はすべて `SqlStep`（任意の `Assertion assert` 付き）に統一し、`ExecuteTxResponse` は `{ repeated StepResult results; bool replayed; string watermark; string stamp; }`、`CommitTx` は `{ string after_stamp; }`、`CommitTxResult` は `{ bool replayed; string watermark; string stamp; }`（旧 `ExecuteTxRequest` の `appends`・`emits`・`settlements`、構造化メッセージ `AppendBatch`・`AppendResult`・`EmitMutation`・`EmitResult`・`Settlement`、および `CommitTxResult.emits` は廃止する）として、`ExecuteTxResponse.results` と `TransactionResponse.step` は各ステップの `StepResult` を、`ExecuteTxResponse.watermark` と `CommitTxResult.watermark` は確定コミット位置（`read_only = true` または `dry_run = true` では読んだスナップショット位置）の `watermark` を、`ExecuteTxResponse.stamp` と `CommitTxResult.stamp` は確定コミットまたは読んだ各スナップショット（Tenant Shard での `SHARED` 参照投影を含む）の最大論理時刻の署名付き ASCII 文字列 [`stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) を返す。`StepResult` は `count`・`columns`・`rows`・ページングトークンに加え、Row-Indexed な `INSERT`（テーブルおよび `dead_letters()`）または `EMIT` に `RETURNING` を付けたときに各結果行の元の 0 始まり入力位置を返す `repeated uint32 returned_row_indices`（[文の結果](sql.ja.md#文の結果)）と、[`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文でスキップされた入力行の失敗を返す `repeated RowError row_errors`（`RowError { uint32 row_index = 1; string reason = 2; string message = 3; map<string, string> metadata = 4; }`）を持つ。`ExecuteTxRequest` は読み取り専用スナップショット指定 `bool read_only`（[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)）と事前検証用の `bool dry_run`（[一括トランザクションの結果](transactions.ja.md#一括トランザクションの結果)）を持ち、Meta Shard 専用の `ExecuteCatalogTxRequest` は `repeated SqlStep statements`・`idempotency_key` / `idempotency_ttl`・`tag`・`bool dry_run` を持って `ExecuteCatalogTxResponse { repeated StepResult results; bool replayed; }` を返す。マイグレーション専用の単一 RPC `ApplyMigration` は `ApplyMigrationRequest { repeated MigrationEntry entries; bool baseline; bool dry_run; repeated uint64 retired_killed_versions; string tag; }`（各 `MigrationEntry` は `uint64 version`・`string name`・`string checksum`・`repeated string statements` を持ち、通常適用では `entries` 1 件、`baseline = true` または `dry_run = true` では版昇順の 1 件以上を受け付け、両フラグの同時指定は `INVALID_REQUEST` とする）を受け取り、Meta Shard リーダーで版順序・チェックサム・禁止構文・スキーマ遷移を検証して単方向に調整し、`ApplyMigrationResponse { string state; string job_id; }` を返す（[記録](migrations.ja.md#記録)）。ジョブ起動専用の `StartJobRequest` は任意の `TenantKey tenant`・`string fence_token`・`string sql`・`map<string, Value> params`・`idempotency_key` / `idempotency_ttl`・`tag`・`bool dry_run` を持って `StartJobResponse { string job_id; bool replayed; }` を返し（Meta Shard に登録するジョブでは応答ヘッダに `x-osmia-catalog-version` も返す。[登録](jobs.ja.md#登録)）、ジョブ状態操作専用の `ControlJobRequest` は任意の `TenantKey tenant`・`string fence_token`・`string sql`・`map<string, Value> params` を持って `ControlJobResponse { string state; bool changed; }` を返し（[状態と操作](jobs.ja.md#状態と操作)）、`ControlResponse` は `uint64 count` と `bool changed`（[文の結果](sql.ja.md#文の結果)）を持つ（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* `ExecuteTxRequest`、`BeginTx`、`QueryRequest`、`WatchRequest`、`StartJobRequest`、`ControlJobRequest`、`SubscribeInit`、`ExtendRequest`、および `DeliveredMessage` の `tenant` は単なる `string` ではなく `TenantKey { string type = 1; string id = 2; }`（`type` は `<schema>.<type>`、`id` は正規化済みの [テナント ID](tenants.ja.md#テナント-id)。テナントなしの Global Shard 操作、`CROSS TENANT` クエリ、Meta Shard へ送る `START JOB ALTER TABLE` / `START JOB CROSS TENANT`、非テナントジョブを対象とする `ControlJob`、および全テナント共通購読の `SubscribeInit` では未設定）を持つ。また `QueryRequest`、`WatchRequest`、`BeginTx`、`ExecuteTxRequest`、`StartJobRequest`、および `ControlJobRequest` は、単一テナント遮断時の操作用の `string fence_token`（[`FENCE TENANT` と `UNFENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)。`tenant` 未設定のリクエストに空でない `fence_token` を指定した場合は `INVALID_REQUEST`）を持ち、`ExecuteTxRequest` と `BeginTx` は読み取り専用スナップショットを固定する `bool read_only`（[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)。`read_only = true` に `dry_run = true` または空でない `idempotency_key`、`idempotency_ttl`、`idempotency_fingerprint` を併用した場合は `INVALID_REQUEST`）を持ち、`BeginTx` は同一スコープ内の異なる対話型操作や Consumer 間で同じ `idempotency_key` を使った誤用を検出するための任意の `bytes idempotency_fingerprint`（0〜64 バイト。`idempotency_key` が空のリクエストに空でない値を指定した場合は `INVALID_REQUEST`、64 バイト超過は `INVALID_VALUE`。[冪等キー](transactions.ja.md#冪等キーidempotency_key)）を持つ（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* 単一パーティションの `QueryResponse`（最後のフレーム）、`ExecuteTxResponse`、および `CommitTxResult` はスナップショットまたは確定コミットの位置を表す不透明な `string watermark` を返し、すべての `QueryResponse`（最後のフレーム、`CROSS TENANT` クエリおよび `system.*` クエリを含む）、`ExecuteTxResponse`（0 行書込・`read_only = true`・`dry_run = true` を含む）、および `CommitTxResult` は署名付き ASCII 文字列 `string stamp`（先頭 `83` バイトが歴史プレフィックスであり、先頭 `83` バイトが一致する `stamp` どうしは ASCII `<` / `>` で順序比較できる。[シャードを跨ぐ順序（`stamp` と `after_stamp`）](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp)）を返す。`QueryRequest`・`ExecuteTxRequest`・`BeginTx` はその位置以上での読み取り・スナップショット開始を指定する任意の `string min_watermark` を持つ。`Watch` RPC（`rpc Watch(WatchRequest) returns (stream WatchResponse)`）の `WatchRequest` は任意の `TenantKey tenant`・`string fence_token`・`string sql`・`map<string, Value> params`・`uint32 page_size`・`string page_token`・任意の基準位置 `string after_watermark`・任意の `string tag` を持ち、`WatchResponse` は状態 `WatchState state`（`WATCH_STATE_WATCHING`、`WATCH_STATE_HEARTBEAT`、`WATCH_STATE_CHANGED`）と `string watermark`（`WATCH_STATE_HEARTBEAT` の値は決めていない）を持つ（[`Watch` とウォーターマーク](#watch-とウォーターマーク)。実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。
* `SubscribeInit` は対象オブジェクト名を `string target`（`<consumer>`、`<queue>`、または `<schedule>`）で、任意の単一テナント絞り込みを `TenantKey tenant`（[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）で指定する。`ConsumeResponse` は `oneof result { SubscribeResult subscribed = 1; DeliveredMessage message = 2; }` を持つ。`SubscribeInit` に続く `x-osmia-min-catalog-version` の追いつき、対象の存在確認（`OBJECT_NOT_FOUND`）、パーティション軸の検査（`INVALID_REQUEST`）、`Scope ∩ Role` の権限検査（`PERMISSION_DENIED`）、およびワーカー登録（`worker_count`）がすべて完了した直後に、サーバーは `PullCredit` の到着を待たずに `ConsumeResponse.subscribed`（`SubscribeResult { string target; uint64 max_deliver; }`）を 1 回だけ返す。`SubscribeResult.target` は正規修飾名 `<namespace>.<name>`、`max_deliver` は購読時点の設定値である。`SubscribeResult` は応答ヘッダに `x-osmia-catalog-version` を付けずに即座に送出し、単一テナントの `SubscribeInit.tenant` が `FENCE TENANT` 中であっても購読確立と `SubscribeResult` の送信は成功する（配信自体は `UNFENCE TENANT` まで止める）。旧 `Settle` RPC（`SettleRequest`・`SettleAction`・`SettleResponse`・`SettleResult`）は廃止し、トランザクション外のリアルタイム期限延長は単一パーティション・単一 `receipt` の `Extend` RPC（`ExtendRequest { TenantKey tenant; string receipt; oneof target { string delivery; string scheduled; } }` → 空の `ExtendResponse {}`。`delivery` は `<consumer>`、`<queue>`、または `<schedule>`、`scheduled` は `<stream>` または `<queue>`）で送る。`DeliveredMessage` は `columns`（`repeated Column`）と `values`（`repeated Value`）、型付きの因果属性（`repeated string caused_by`。[Stream を読む](streams.ja.md#stream-を読む)）、Schedule のティックだけが持つ属性（`optional google.protobuf.Timestamp scheduled_at`、`optional string trigger`。Stream と Queue のイベントでは未設定。[ティックの中身](schedules.ja.md#ティックの中身)）、`defer_count`（`uint64`：先送りした回数）、および `max_deliver`（`uint64`：その配信を決定した時点の購読対象の `max_deliver`。[receipt](consumers.ja.md#receipt)）を持ち、`deliver_count` は先送り後の再配信を除いた配信回数を運ぶ。

* **[`TASK`](tasks.ja.md)・[`EVENT`](events.ja.md)・[`after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) で加わる RPC とフィールド（実装する各 Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）：**
  * **因果書込下限の `after_stamp`：** `ExecuteTxRequest` と `CommitTx` は任意の因果書込下限 `string after_stamp`（`read_only = true` または `dry_run = true` では `INVALID_REQUEST`、署名検証後に `+1 µs` がナノ秒境界を超える端値は `INVALID_VALUE`）を受け付ける（[シャードを跨ぐ順序（`stamp` と `after_stamp`）](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp)）。
  * **貸出証明の `guards` と `guards_held`：** `ExecuteTxRequest` と `BeginTx` に `repeated Guard guards`（`{ string task; string receipt; }`、最大 `100` 件、超過は `SIZE_LIMIT_EXCEEDED`、`read_only = true` では `INVALID_REQUEST`）を追加し、書き込みが 0 件でもコミット時点で有効性を検証する。`ExecuteTxResponse` と `CommitTxResult` には `optional bool guards_held` を追加する（付与する条件と冪等再生時の値は[冪等キーとの関係](tasks.ja.md#冪等キーとの関係)および [`receipt` と `guards`](tasks.ja.md#receipt-と-guards) にある）。
  * **`Pull`・`Renew` と `Consume` の拡張：** 単発取得の単一 RPC `Pull(PullRequest) returns (PullResponse)`（gRPC / HTTP/JSON 両対応。`task`、任意の `TenantKey tenant`、`TaskRole role`［`WORK` | `COMPENSATE`］、`max_tasks` `1..100`、`max_wait` `0s..30s`、任意の `fence_token` を受け取り、貸出コミットの `stamp` と貸出タスク一覧を `64 MiB` 以内で返す）およびリーダーメモリ専用の単一 RPC `Renew(RenewRequest) returns (RenewResponse)`（gRPC / HTTP/JSON 両対応。`{ task, tenant, receipt, fence_token }` を `1..1,000` 件受け取り 1 件ごとの成否を返す）を追加し、`Consume` の `SubscribeInit` にも `TASK` 用の `role`（`WORK` | `COMPENSATE`）と任意の `fence_token`（`tenant` 指定必須、`FENCE TENANT` のみを通過し `PAUSE TASK` / `PAUSE BACKGROUND` は迂回しない。`TASK` 以外の対象で `COMPENSATE` または空でない `fence_token` を指定した場合は `INVALID_REQUEST` とする）および貸出メッセージの `stamp` を追加する（[`Pull`・`Consume`・`Renew`](tasks.ja.md#pullconsumerenew)）。

## `Query` の結果

`Query` は、1 つのスナップショットを読み、行を分けて返す（複数シャードにまたがる `CROSS TENANT` の横断 `Query` は各シャード内のスナップショットを読み、シャード間の厳密な同一瞬間スナップショットは約束しない。[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)）。

* 行の後にエラーが届いた場合、それまでに届いた行は、そのスナップショットの結果の先頭の部分である。結果は、完全ではない。例は、`SNAPSHOT_EXPIRED`、`QUERY_KILLED`、後の行の評価のエラー、接続の切断である。
* サーバーは、送った行を取り消せない。続きが要る場合は、アプリが、受け取った最後のキーから新しいクエリを始めるか、[ページング](#ページング)を使う。新しいクエリは、別のスナップショットを読む。
* サーバーは、gRPC のフロー制御に従う。クライアントが読むのを止めると、サーバーは走査を止める。
* 公式 SDK がやり直す時点は、[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)にある。

## `Watch` とウォーターマーク

`Watch` は、単一パーティションの決定論的な `SELECT` が読んだ OCC キー範囲と参照オブジェクト定義を登録し、その結果を変えうる**最初の確定した変更**が適用された時点で無効化通知（新しい `watermark`）を 1 件返して正常終了する単方向サーバーストリーミング RPC である（サーバー側での SQL の自動再実行や行データの配信は行わず、2 回目以降の変化でも [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・`LINK`・サブクエリ・`LIMIT` の参照先変化による偽陰性を起こさないよう、通知を受けたクライアントが `Query` で最新状態を読み直して次の `Watch` を張る。[状態変化の通知と再読取の一貫性](../guarantees.ja.md#状態変化の通知と再読取の一貫性)、[トランザクション API](sdk.ja.md#トランザクション-api)）。

* **受け付ける文と拒否する文：**
  * 送れるのは、単一パーティション（リクエストの `tenant` を指定するモード ① の Tenant Shard、または `tenant` を省略するモード ② の Global Shard。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）で実行する読み取り専用の `SELECT` 1 文（`WITH`・サブクエリ・集合演算・[`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional)・[`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch)・[`GROUP BY ... FILL`](sql.ja.md#時系列バケットの補完group-by--fill)・[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（全引数非 `NULL` 時の不在キー範囲および参照先テーブルのカタログ `name`・`descriptor` キーを含む。引数に `NULL` を含む呼び出しは読取 0 件）・[`|>` / `{(...) -> ...}`](expressions.ja.md#func-型とパイプラインとラムダ)・[`FROM ... LET`](sql.ja.md#行ローカル束縛from--let)・[`LINK`](expressions.ja.md#リンクをたどる)・`SHARED` テーブル参照・`page_size` と `page_token` による 1 ページ分の監視を含む）に限る。
  * 対象として参照できるのは、テーブル、実装する各 Milestone 以降の [`FROM <event>`](events.ja.md#event-を読む) および [`FROM <task>`](tasks.ja.md#システム列)（貸出の列を除く）、ならびに [`FROM <stream>`](streams.ja.md#stream-を読む)、[`scheduled_events(<stream|queue>)`](streams.ja.md#時刻指定のイベント)、および [`dead_letters(<consumer|queue|schedule>)`](consumers.ja.md#dlq) である。必要な権限とテナント検査は、同じ文を `Query` で送る場合と同じである（[権限](security.ja.md#権限)、[テナント ID を指定できる認証情報](tenants.ja.md#テナント-id-を指定できる認証情報)）。
  * 次の文や参照を含むリクエストは、偽陰性または単一パーティション境界からの逸脱を防ぐため、すべてエラー（`INVALID_REQUEST`）とする。
    1. `SELECT` 以外の文（`EXPLAIN` を含む）。
    2. `CROSS TENANT [EXCLUDING FENCED] <query>`（全テナント横断読み取り）。
    3. OCC の競合履歴を持たない読み取り面：[`unsettled_events(<consumer|queue>)`](consumers.ja.md#未決着イベントを読む)、および `system.*` システムビュー（`system.auto_increments` を含む `system` 名前空間のすべてのビュー）。
    4. 実時間の経過や呼び出しごとに値が変わる関数：`NOW()`、`uuidv7()`、`uuidv4()`。
    5. **順序が結果の行集合または配列要素値に影響しうる非決定的なクエリ：** 文中のすべての `ARRAY(<query>)` の `<query>`、および `EXISTS (<query>)` 直下の正の整数リテラル `LIMIT` を除くすべての非ゼロ `LIMIT` を持つ `<query>`（最上位で `page_size > 0` を指定した場合はサーバーが一意なキーを自動補完するため自動的に満たす）について、静的に高々 1 行（`FROM` なし、定数 `LIMIT 0`、`GROUP BY` なしの集計、または 2 項目の `, unnest(...)` を伴わない単一ベースオブジェクトの最上位 `WHERE` 必須 `AND` 項での一意キー全列 `=` 固定）でもなく、かつ `ORDER BY`（[`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) ではすべての `WHEN` 分岐。最上位 `WHERE` の必須 `AND` 項で `=` 固定された列と合わせて判定する）が対象の一意な順序（2 項目の `, unnest(...)` を伴わない単一ベースオブジェクトではテーブルおよび `TASK` の `PRIMARY KEY`［DB が付ける `_seq` を含む］、全構成列が非 `NULL` 確定の `UNIQUE` 制約、`FROM <event>` の `_seq`、`FROM <stream>` / `scheduled_events()` の `_seq` または `_event_id`、`dead_letters()` の `_event_id` のいずれか。`WITH` の共通テーブル式を読む `<query>` ではその定義クエリの出力列に一意に射影された一意キー、`GROUP BY` では全グループキー式、`SELECT DISTINCT`・`UNION [ALL]`・1 項目の `unnest`・2 項目の `, unnest(...)` では全選択リスト式）を含まないもの。
* **ウォーターマーク（`watermark` / `min_watermark` / `after_watermark`）：**
  * `watermark` は、`page_token` や `receipt` と同じく不透明な ASCII 文字列であり、利用者は中身を解釈しない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)のデータの値として扱う）。内部には **DB の身元**（DB の ID、歴史の番号、歴史の ID の 3 つ。別の DB と、同じ DB の別の歴史とを見分ける値である。[歴史](operations.ja.md#歴史)）、対象パーティションの識別子（モード ① の `(tenant_type, tenant_id)` またはモード ② の Global Shard）、担当データシャードの位置・ローカル `RefKV` の参照位置（`SHARED` テーブルを参照した場合）・ローカルカタログ版・シャード配置の世代（`epoch`）・チェックサムを保持する。
  * 単一データシャードのスナップショットを読む `Query`（モード ① のすべての `Query`、およびモード ② のうち非テナントのユーザーオブジェクトまたは `system.auto_increments` だけを読む `Query`）、ならびに `ExecuteTx` と `CommitTx` は、応答にそのスナップショットまたは確定コミットの `watermark` を返す。複数シャードや複数ノードを集約する `Query`（`CROSS TENANT` クエリ、および上記以外のモード ② `system.*` ビューを読む `Query`）では `watermark` は空文字列とする。
  * 形式が正しくないトークンを `min_watermark` または `after_watermark` に渡した場合は、エラー（`INVALID_VALUE`）とする。形式が正しいトークンは、まず DB の身元を今のサーバーと比べ、次にパーティション（`tenant` の型・ID、または `tenant` 省略の区別）をリクエストと比べる。身元の 3 つの値のどれかが違えば、パーティションが違っていても専用エラー（`WATERMARK_INVALID`）とし、身元が同じでパーティションが違えばエラー（`INVALID_VALUE`）とする。単一データシャードのスナップショットを持たない上記の `Query` に空でない `min_watermark` を渡した場合は、エラー（`INVALID_REQUEST`）とする。
    * 理由：トークンが持つテナント型は内部の番号であり、1 つの歴史の中でだけ意味を持つ。前の歴史のトークンでは、同じテナントでも番号が違うことがある。
  * `WATERMARK_INVALID` は、`metadata` の `watermarkCause` に次のどれかを付ける。番号と ID の値は、`message` にも `metadata` にも書かない。
    * `different_database`：DB の ID が違う。または、DB の ID と歴史の番号が同じで、歴史の ID が違う。
    * `server_newer`：DB の ID が同じで、歴史の番号はサーバーのほうが大きい。`osmia takeover` の後に、その前のトークンを送った場合が、これに当たる。`watermark` を付けずに最初から読み直せば、続けられる。
    * `server_older`：DB の ID が同じで、歴史の番号はサーバーのほうが小さい。
    * `server_newer` は、番号の大小だけを表す。サーバーの歴史が、トークンの歴史の続きであることは示さない。
  * 単一パーティションの `Query`・`ExecuteTx`・`BeginTx` に `min_watermark` を指定した場合、入口ノードと実行するレプリカ／リーダーはローカルの `ShardMap` 世代（`epoch`）・担当データシャード（およびトークンまたは文が `SHARED` テーブルに関わる場合はローカル `RefKV`）・カタログ版がその位置以上に適用されてからスナップショットを開く（シャードの分割や移動で同一 DB ID のまま `epoch` が進んでいる場合は、移動元の遮断位置以降を引き継いだ新しいシャードの最新スナップショットを読むため、異なるシャード間の生 `LSN` 数値は比較しない。[読み取りの一貫性](transactions.ja.md#読み取りの一貫性)）。
* **二段階の実行とストリームの振る舞い：**
  1. **初回評価（第 1 段階）：** レプリカは `Query` と同じ一貫性バリア（`ReadIndex`、および文が `SHARED` テーブルを参照する場合は同時存在確認付きの `RefReadIndex`。`after_watermark` 指定時はその位置・`epoch`・カタログ版以上への適用追いつき後）で最新スナップショット $W_{\text{now}}$ を開き、出力行を捨てながら文をバインド・走査して、読んだデータキー範囲（担当シャードの範囲と `SHARED` テーブルの範囲）およびバインド時に参照したカタログの `name`・`descriptor` キーを記録する（`after_watermark` 指定時に $W_{\text{after}}$ から $W_{\text{now}}$ へのカタログ進行によって対象オブジェクトや列が削除されておりバインドが `OBJECT_NOT_FOUND` になった場合は、認証・スコープ・遮断状態および SQL 内の現存するすべての参照オブジェクトの `SELECT` 権限を検査して通過すれば、エラーとせずただちに `WATCH_STATE_CHANGED(watermark = W_now)` を 1 件返して正常終了する）。記録の大きさが上限（`256 KiB`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超えた場合は `TX_TOO_LARGE`（`metadata` の `limit = "watch_read_record"`）で終了する。走査が終わった時点でスナップショットはただちに解放し、待機中に古い版のデータを保持し続けることはない。
  2. **待機枠への原子的登録と隙間照合（第 2 段階への引き渡し）：** スナップショット解放後、インメモリの待機枠（上限は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）への仮登録とその時点の公開済み適用位置 $W_{\text{reg}}$（担当シャード・`RefKV`・ローカルカタログ版）の取得を原子的に行い、まず最新の認証・スコープ・遮断状態・現存参照オブジェクトの `SELECT` 権限を再確認し（失効・遮断があれば仮登録を解除して対応するエラーを返す）、続けて基準位置 $W_{\text{base}}$（`after_watermark` 指定時は $W_{\text{after}}$、未指定時は $W_{\text{now}}$）から $W_{\text{reg}}$ までの区間 $(W_{\text{base}}, W_{\text{reg}}]$ の `CommitHistory`（および `RefCommitHistory`）を照合する。その区間に記録した読取範囲と交差する書き込み（テーブルの `TTL`、Stream・Queue の時刻指定イベント可視化と保持上限削除、DLQ の `dead_letter_max_age` 削除、`TRUNCATE`、`PURGE TENANT` を含む）もしくは参照オブジェクトの定義変更・名前の入れ替え（`DROP` 後の同名再 `CREATE` や `RENAME TO` により $W_{\text{base}}$ から $W_{\text{reg}}$ まで同一の内部 `object_id` かつ同一定義で連続存在しなかった場合を含む）があるとき、シャードの `epoch` が変わっているとき、文が `SHARED` テーブルを参照しているのに $W_{\text{after}}$ に `RefKV` 位置が含まれていないとき、または履歴を残す時間（330 秒）、シャードの上限（`128 MiB`）、ノードの上限、もしくはスナップショット適用によって $(W_{\text{base}}, W_{\text{reg}}]$ の履歴をすべてたどれないときは、仮登録を解除してただちに `WATCH_STATE_CHANGED`（`watermark = W_reg`）を 1 件返してストリームを正常終了する（隙間 $(W_{\text{base}}, W_{\text{reg}}]$ に変更がなければ初回走査から待機登録完了までの間も取りこぼしがゼロであることが保証される）。
  3. **変更待機と完了（第 2 段階）：** 上の照合で無変化が確認された後にのみ `WATCH_STATE_WATCHING`（`watermark = W_reg`）を 1 件返して監視の成立を伝える。変化がない間は経路上のプロキシの無通信切断を防ぐため 30 秒ごとに `WATCH_STATE_HEARTBEAT`（`watermark` の値は決めていない。クライアントは使わない）を送り、登録した範囲（カタログの `name`・`descriptor` キーを含む）と交差する確定エントリ・レプリカのスナップショット適用（`InstallSnapshot` または `RefSnapshot`）のいずれかが最初に適用・公開された時点で `WATCH_STATE_CHANGED`（`watermark` はその適用済み位置）を 1 件返して登録を解除し、ストリームを正常終了する。フレームをストリームへ送出する直前にはそのノードの最新の認証・スコープ・遮断状態・および現存する参照オブジェクトの `SELECT` 権限を再確認し、失効または遮断が適用済みであれば保留中の `WATCH_STATE_CHANGED` を破棄して下記の失効・遮断エラーを優先して返す（参照オブジェクトが `DROP` で削除されたことによる変化では、残存する他の参照オブジェクトの権限失効がない限り `PERMISSION_DENIED` とせず `WATCH_STATE_CHANGED` を返し、再読取の `Query` で `OBJECT_NOT_FOUND` を返させる）。
* **待機中の切断条件：**
  * **権限・認証の失効：** 待機中に `REVOKE` によって現存する参照オブジェクトの必要な読み取り権限（またはテナント非束縛認証情報における対象テナント型の `ANY TENANT`）を失った場合は `PERMISSION_DENIED` で、トークンまたは発行元の削除・変更（`DROP / ALTER TOKEN`、`DROP / ALTER TOKEN ISSUER`）や有効期限到来（静的トークンの `expires_at`、JWT の `exp`）が起きた場合は `UNAUTHENTICATED` で、ただちにストリームを切る（[権限の変更・失効が効くタイミング](security.ja.md#権限の変更失効が効くタイミング)）。
  * **テナントの遮断：** 対象テナントで [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)（`REPLACE` / `FORCE` による更新、または `UNFENCE` による空でない `fence_token` の失効を含む）が適用され、リクエストの `fence_token` が現在の遮断状態と一致しなくなった場合は、ただちに `TENANT_FENCED` でストリームを切る。
  * **運用者による強制終了：** [`KILL WATCH`](system-views.ja.md#systemwatches-と-kill-watch) で終了された場合は `QUERY_KILLED` を返す。
  * **サーバー停止・レプリカ疎通喪失：** ノードが `SIGTERM` / `SIGINT` で停止を始めるとき（[起動と設定](operations.ja.md#起動と設定)）、または実行レプリカが担当データシャード・Meta Shard（カタログ同期）・もしくは `SHARED` テーブル参照時の Global Shard のリーダーとの疎通を選挙タイムアウトを超えて失ったとき（[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)）は、古い状態や古い権限キャッシュのまま無音で留まらないよう `LEADER_UNAVAILABLE` でストリームを切る（公式 SDK は最新の `watermark` を `after_watermark` に添えて別レプリカへ自動でつなぎ直す）。

## ページング

`QueryRequest` と `SqlStep` は `page_size`（`uint32`）と `page_token`（`string`）を持ち、`QueryResponse`（最後のフレーム）と `StepResult` は `next_page_token`（`string`）と `prev_page_token`（`string`）を持つ（ページングを作る Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。

* `page_size` が `0`（省略）のときは、ページングを行わない。`page_size` が `0` で `page_token` が空でない場合は、エラー（`INVALID_REQUEST`）とする。
* `page_size` は、結果を切るだけである。`page_size` を受け付けるかどうかは、文の形だけで決まり、索引の有無によらない。1 つのスナップショットの中でページを順にたどって得る行の並びは、同じ文を `page_size` なしで実行し、`ORDER BY` の末尾に一意なキーを補った結果と同じである。
* `page_size` に `1` 以上を指定できるのは、次の条件をすべて満たす `SELECT`（および、その `SELECT` に付けた [`EXPLAIN`](sql.ja.md#explain)）に限る。満たさない文は、行があるかどうかによらず、エラー（`INVALID_REQUEST`）とする。
  * 最上位に `ORDER BY` があり、最上位に `LIMIT`、`GROUP BY`、`HAVING`、集計関数、`DISTINCT`、`UNION` / `UNION ALL`、`unnest` がない。
  * `FROM` が読む対象が、1 つのテーブル、実装する各 Milestone 以降の [`FROM <event>`](events.ja.md#event-を読む)・[`FROM <task>`](tasks.ja.md#システム列)、または `FROM <stream>`、`unsettled_events()`、`scheduled_events()`、`dead_letters()` のどれかである（`WITH` のクエリを `FROM` で読む文、システムビュー、`FROM` のない `SELECT` には使えない。`WHERE` や選択リストのサブクエリおよび `WITH` は書ける。なお `unsettled_events()`、および貸出の列を参照する `FROM <task>` は `Query` RPC および `read_only = true` の読み取り専用トランザクション専用である）。
  * 対象がリクエストの時点で 1 つのパーティション（単一テナントまたは Global Shard）に定まっていること。リクエストで `tenant` を指定して読む同じ `TENANT TYPE` の `TENANT KEY` テーブル・`EVENT`・`TASK`・Stream・Queue・Consumer（`unsettled_events()`・`scheduled_events()`・`dead_letters()` を含む）または `SHARED` テーブル、ならびに `tenant` を省略した通常の `Query` / トランザクションから読む非テナントテーブル（`GLOBAL`・`SHARED`）、グローバル `EVENT`・グローバル `TASK`・グローバル Stream・グローバル Queue・グローバル Consumer、および Schedule（およびそれらを対象とするテーブル値関数）がこれに当たる（`CROSS TENANT` クエリには `page_size > 0` を指定できず、`INVALID_REQUEST` とする。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）。
  * `EXPLAIN <SELECT>` に `page_size` と `page_token` を付けた場合は、対象の `<SELECT>` についてページングの検査を行い、`EXPLAIN` 自身の行はページングせずにすべて返し、`next_page_token` と `prev_page_token` は空にする。
* **一意な順序の自動補完：** サーバーは、`ORDER BY` のキーの末尾に、対象の一意なキーを補い、全順序を確定させる。補うキーの向きは、`ORDER BY` の最後の項（[`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) では選ばれた分岐の最後の項）と同じ向きである。すでにその `ORDER BY`（または分岐）にある列は、補わない。選択リストに `ORDER BY` の列や一意なキーを含める必要はない。
  * 一意なキーは、テーブルでは主キー、`EVENT` では `_seq`、`TASK` では主キー（DB が付ける `_seq` を含む）である。他の対象の一意なキーは、[Stream を読む](streams.ja.md#stream-を読む)（`FROM <stream>` と `scheduled_events()`）、[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)（`unsettled_events()`）、[DLQ](consumers.ja.md#dlq)（`dead_letters()`）にある。
  * 補うキーの向きを、読むのに使うキーによらずに決めるのは、索引を作ったり消したりしても、ページの行の並びが変わらないようにするためである。
* **トークンの性質と検証：** `page_token`、`next_page_token`、`prev_page_token` は不透明な文字列であり、中身に意味はなく、利用者は解釈しない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)のデータの値として扱う）。
  * トークンは、境界の論理的なキー値、次のページと前のページのどちらを指すか、およびクエリの指紋（コメント・末尾の `;`・字句間の空白・キーワードと組み込み関数名と組み込みの型名の大文字小文字だけを正規化し、名前付きパラメータ名とリテラルの型および値を保った SQL 文、パラメータ名の UTF-8 バイト順に並べたパラメータの状態と値（未指定の省略可能パラメータは `NULL` や空文字列とは異なる専用の印で記録する）、`tenant`、[DB の身元](#watch-とウォーターマーク)）を持つ。ストレージのファイル名、オフセット、カタログの内部 ID（テーブル ID や索引 ID）は含めない。コンパクション、シャードの移動・分割、索引の追加や削除、境界の行そのものの削除が起きても、有効なまま続きから再開でき、途中で `OPTIONAL` 条件の省略有無や `ORDER BY SWITCH` のソート分岐ラベルを変えた場合は指紋不一致（`INVALID_VALUE`）で確実に検出される。`osmia restore`、`osmia clone`、`osmia takeover` で DB の身元が変わる前のトークンも、指紋不一致になる。
  * [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・`|>`・`{(...) -> ...}`・[`FROM ... LET`](sql.ja.md#行ローカル束縛from--let) は、SQL 文の一部として同じ規則で正規化して指紋に含める。`FROM ... LET` は、起点テーブルの行の集合と、順序を一意にするために補うキーを変えないため、`page_size > 0` で使える。
  * 形式が正しくない `page_token`、またはクエリの指紋が一致しない `page_token` を渡した場合は、エラー（`INVALID_VALUE`）とする。
  * 正順の要求（`page_token` が空、または `next_page_token` を指定）では、範囲の正順の終端に達したときだけ `next_page_token` を空にする。`prev_page_token` は、`page_token` が空の初回では空とし、`next_page_token` を指定した回では返した最初の行の手前（返した行が `0` 行のときは、渡された `page_token` の境界を含む手前）を指すトークンを返す（逆方向への走査は行わない）。
  * 逆順の要求（`prev_page_token` を指定）では、境界の手前の行を、境界に近い方から最大 `page_size` 行選び、文が宣言した `ORDER BY` の順で返す（そのために持つ行は、文の作業メモリに数える。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。範囲の逆順の終端（先頭）に達したときだけ `prev_page_token` を空にし、`next_page_token` は返した最後の行の次（返した行が `0` 行のときは、渡された `prev_page_token` の境界を含む次）を指すトークンを返す。
* **1 ページの件数と走査上限：** 1 ページが返す行は、最大 `page_size` 行である（`StepResult.matched_count` は、そのページが返した行の数になる。`step_params` を併用するステップでは、`step_params` の解決・統合後のパラメータ値でクエリの指紋を計算する）。
  * キーの順に読める読み取り（テーブルは[索引の選び方](sql.ja.md#索引の選び方)、他の対象は上の一意なキーと同じ場所にある）では、1 ページの走査量を上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)の `64 MiB`）で打ち切る。ただし、1 つのエントリまたは行を処理する前には打ち切らない。範囲の終端より前に上限に達した場合は、エラーにせず、そこまでに見つかった行（`0` 行を含む、`page_size` 以下の行）と、最後に走査した位置の続きのトークンを返す。
  * キーの順に読めない読み取りでは、条件に合う行をすべて読み、そのうち境界より後（逆順の要求では手前）の最大 `page_size` 行を返す。途中までの結果がないので、走査量の上限では打ち切らない。この読み取りは、`page_size` のない文と同じ上限に従う（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。並べ替えのために持つ行は、`page_size` 行と、続きがあるかを確かめるための 1 行までであり、条件に合う行の数とともに増えない。
  * 同じスナップショットで全ページを最後までたどった結果は、どちらの読み取りも同じ行を同じ順で返す（1 ページごとの一致は約束しない）。読む量やページの区切れ目（`64 MiB` の走査量の上限による打ち切りや、次項の先読みによる末尾の `0` 行ページの有無を含む）は異なりうる。索引を足すと、キーの順に読めるようになることがある。
  * キーの順に読める読み取りで、上限に達する前に `page_size` 行が揃ったときは、キーの走査を 1 エントリだけ先へ進めて範囲内に未走査のエントリがあるかを確かめる。その先読みエントリについては残余の `WHERE` 条件も選択リストの式も評価せず、`ORDER BY` が使わない選択リストの式は、そのページが返す行についてだけ評価する（[評価の順](expressions.ja.md#評価の順)）。残りのエントリが後のページの `WHERE` で除かれた場合は、その後のページが `0` 行と空のトークンを返して終わる。
  * 最終ページ以外で常に `page_size` 行が返ることは約束しない。続きがあるかどうかは、`next_page_token`（逆順では `prev_page_token`）が空かどうかだけで判定する。`64 MiB` の走査量の上限でページが打ち切られた場合も、次の 3 つは必ず保たれる（打ち切り位置自体は[直列実行の比較](transactions.ja.md#トランザクション)に含めない）。
    * 打ち切られたページが返す行は、入力の境界から見たスナップショット時点（コミットするトランザクションではコミット時点）の結果の先頭部分（`prev_page_token` による逆順の走査では末尾部分）である。
    * 空の続きのトークン（正順の `next_page_token`、逆順の `prev_page_token`）が、条件に合う行を隠すことはない。
    * 同じスナップショット（トランザクション内）で続きのトークンを最後までたどれば、残りの条件に合う行をすべて 1 回ずつ読み、書き込みトランザクションでは打ち切り位置の直後の隙間に対する並行書き込みとの競合も検出される。
  * `64 MiB` の走査量の上限で打ち切られうるページの行数に対して、[`assert`](sql.ja.md#assert) に依存しないこと。打ち切り位置は実行によって変わりうる。そのため、打ち切られたページでは、条件に合う行が残っていても `assert`（例：`matched_count = 0` の不在検査や上限条件の `BOUND_OP_MAX`）が成立してコミットしてしまう場合と、逆に `ASSERTION_FAILED`（例：`BOUND_OP_EQ` や `BOUND_OP_MIN`）になる場合の両方が起こりうる。
* **スナップショット：** 単発の `Query` のページングは、ページごとにその時点の最新のスナップショットを読み、ページを返し終えたら解放する。複数のページを 1 つのスナップショットに固定して読むには、対話型トランザクション（`Transaction`。`unsettled_events()`・`system.auto_increments` を含む読み取りでは `BeginTx.read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)）の中で `SqlStep` に `page_size` と `page_token` を渡す（一括トランザクション `ExecuteTx` の `SqlStep` も、そのトランザクションのスナップショットを読む。[トランザクション](transactions.ja.md)）。

## `tag`

`tag` は、アプリのどの処理が送ったリクエストかを表す名前である（例：`checkout.create_order`）。文の統計と、実行中のクエリの一覧で、絞り込みと集計に使う（[文の統計](system-views.ja.md#文の統計)）。

* `Query`、`Watch`、一括トランザクション（`ExecuteTx`・`ExecuteCatalogTx`）、対話型トランザクション（`Transaction`）、マイグレーション適用（`ApplyMigration`）、およびジョブ起動（`StartJob`）に、1 つずつ付けられる。省略できる。
* トランザクションの中の文は、そのトランザクションの `tag` を引き継ぐ。文ごとには付けられない。文は、文の形で見分けられるためである。
* `tag` は、リクエストの項目として渡す。SQL のコメントには書かない。コメントに意味を持たせると、コメントを消したときに統計のまとまり方が変わるためである（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* 書式は、[名前の規則](limits.ja.md#名前の規則)にある。合わない場合は、エラー（`INVALID_VALUE`）とする。切り詰めたり、文字を置き換えたりはしない。
* `tag` には、処理の種類を表す名前を入れる。利用者の ID やリクエストの ID のように、リクエストごとに変わる値は入れない。種類が増えすぎた分は、文の統計で「その他」にまとまる（[区切りと上限](system-views.ja.md#区切りと上限)）。
* `tag` は、実行の結果を変えない。冪等キーで比べるリクエストの中身にも含めない（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。

## `Clone` RPC

`Clone`（`rpc Clone(CloneRequest) returns (stream CloneResponse)`）は、稼働中のサーバーから全シャードの整合チェックポイントと追従 WAL を単方向サーバーストリーミングで取得する RPC である（[`osmia clone`](cli.ja.md#osmia-clone)、[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)）。

* 必要な権限はテナントに縛られていない認証情報の `admin` ロールであり、テナントに縛られた JWT や非 `admin` の認証情報は `PERMISSION_DENIED` で断る（[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）。
* `CloneResponse` は、`CloneHeader`、`CloneShardBegin`、`CloneFileChunk`（`offset`、`data`、`eof`、`crc32c`）、`CloneWalChunk`（`offset`、`data`、`eof`、`crc32c`）、および `CloneComplete`（`cut_lsns`、`cut_time_unix_nano`）の `oneof part` で構成する。ファイル本体と WAL エントリはどちらもチャンク分割して転送するため、トランザクション上限（`64 MiB`）のエントリも単一メッセージ上限を圧迫せずに送れる。
* 同時実行上限と中断条件は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)と[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)にある。実行中に別の `Clone` を受けた場合は `SERVER_BUSY` で断る。

## テスト用サービス

`--in-memory` で起動したインスタンスでのみ有効になるテスト専用サービスを提供する（[開発とテスト](operations.ja.md#開発とテスト)）。通常起動のサーバーでは拒否する（`INVALID_STATE`）。

サービスの定義は [`proto/osmia/v1/test_service.proto`](../../proto/osmia/v1/test_service.proto) にある。

* `delta` が 0 以下の場合、ない場合、`google.protobuf.Duration` として正しくない場合、仮想時計を timestamp の範囲の外まで進める場合は、エラー（`INVALID_VALUE`）とする。
* 境界応答と期限延長拒否の注入には `AddBoundaryRule`、`RemoveBoundaryRule`、`ListBoundaryRules`、`ClearBoundaryRules` を使う。いずれも `--in-memory` で起動したインスタンスでのみ許可し（通常起動では `INVALID_STATE`）、`--auth` 有効時は `admin` ロールを必要とする（`PERMISSION_DENIED`）。
* 注入できる効果は、`TxConflictInjection`（コミット前に `TX_CONFLICT`）、`CommitUnknownInjection`（`BEFORE_COMMIT` または `AFTER_COMMIT` で `COMMIT_RESULT_UNKNOWN`）、`ExtendBlockInjection`（`delivery` または `scheduled` の `(target, tenant)` に一致する `Extend` を `LEADER_UNAVAILABLE` で拒否）の 3 種である。読み取り専用および `dry_run` のトランザクション（`BeginTx.read_only = true` を含む）と、記録済み冪等キーの再生にはトランザクション境界ルールは一致しない。
* `ExtendBlockInjection` は、構文検査とテナントスコープ認可の後に、`delivery` / `scheduled` の対象存在確認、オブジェクトごとの `CONSUME` / `EMIT` 権限検査、`TENANT_FENCED` 検査より前で `LEADER_UNAVAILABLE` を返す。
* `spec`、`count`、`effect` が未設定の場合や、`*_UNSPECIFIED`（`0`）の列挙値が渡された場合は `INVALID_REQUEST` とする。`times == 0`、`unlimited == false`、`rule_id == 0`、および `tenant`・`tag`・`delivery`・`scheduled` の不正な構文は `INVALID_VALUE` とし、スキーマ修飾のない対象名・テナント型名は `public.<名前>` に正規化する。`RemoveBoundaryRule` で存在しない `rule_id` を指定した場合は、`objectType` メタデータなしの `OBJECT_NOT_FOUND` を返す。
* ルールは `rule_id` の昇順で評価し、各評価点では最初に一致した未消費ルール 1 件だけ（`skip` 期間中の通過も含む）のカウンタを更新して適用する。使い切ったルールは `exhausted = true` のまま削除または `ClearBoundaryRules` まで残る。`ClearBoundaryRules` は全ルールを削除するが、`rule_id` の単調増加は戻さない。
* 1 インスタンスあたりに登録できるルール数（使い切ったルールを含む）には上限があり（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）、超過時は `SIZE_LIMIT_EXCEEDED`（`metadata` の `limit = "test_boundary_rules"`）で拒否する。

## 型の Protobuf 表現

SQL の型と `Value` のフィールドの対応は [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) にある。各型の意味と制約は[型](types.ja.md)にある。

* `UUID` の標準形式は、[`UUID`](types.ja.md#uuid) にある。
* 名目型（[名目型](types.ja.md#名目型)）は、`Value` では基底スカラー型と同じフィールドを使い、結果の `Column.type` では `<schema>.<type>`（および `Nullable(<schema>.<type>)`、`Array(<schema>.<type>)` など）の形で送る。
* `Array` と `Map` においても、`Value` の `null`（`NullValue`）はコレクション自体の不在（`NULL`）を、要素が 0 個の `array_value` / `map_value` は空のコレクション（`ARRAY[]` / `MAP[]`）をそれぞれ表し、両者を暗黙に同一視しない（[`NULL`](types.ja.md#null)）。式の評価結果が不在になりうるコレクション列では、結果の `Column.type` は `Nullable(Array(...))` または `Nullable(Map(...))` となる。
* `StructValue` は、フィールドの名前を持たない。フィールドの名前と型は、結果の `Column.type` の型の名前で送る。例：`Struct(id INT64, name Nullable(STRING))`。型の名前は、SQL で型を書く形と同じである。値ごとに名前を送らないのは、型に一度書けば足りるためである。
* `StructValue` の値の数が、フィールドの数と違う場合は、エラー（`TYPE_MISMATCH`）とする。
* サーバーが返す `MapValue` の要素は、キーの昇順に並ぶ（[`Map`](types.ja.md#map)）。サーバーは、どの順に並んだ `MapValue` も受け付ける。

* **[`SCHEDULE`](types.ja.md#schedule) 型の Protobuf / JSON 表現：** `Value` に専用フィールド `string schedule_value` を持ち、常に正規形の文字列（例：`"CRON_TZ=Asia/Tokyo 0 9 * * 1"`、`"@every 1m30s"`、`"PAUSED @every 15m"`）で受け渡す（結果の `Column.type` は `"SCHEDULE"` となる。不正な文字列は `INVALID_VALUE`）。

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
* `QUERY_KILLED`：[`KILL QUERY`](system-views.ja.md#systemqueries-と-kill-query)、[`KILL WATCH`](system-views.ja.md#systemwatches-と-kill-watch)
* `ASSERTION_FAILED`：[`assert`](sql.ja.md#assert)（`FAILED_PRECONDITION`、公式 SDK は自動でやり直さない。`metadata` には文が持つ件数に応じて `matchedCount`・`changedCount`、および複数ステップ RPC では `stepIndex` を 10 進数文字列で付け、解決後の目標パラメータ値は `message` に書かない）
* `INVALID_STATE`：実行時の状態や件数の前提が満たされない場合（例：`StepRef.column` が参照した先行ステップの結果行数が `0` または `2` 以上だった場合。`stepIndex` には参照元の消費ステップの位置を付け、セルの値は `message` に書かない）
* `RECEIPT_INVALID`：[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term)
* `WATERMARK_INVALID`：[`Watch` とウォーターマーク](#watch-とウォーターマーク)、[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)
* `IDEMPOTENCY_KEY_REUSED`：[冪等キー](transactions.ja.md#冪等キーidempotency_key)
* `REFERENCE_VIOLATION`：[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)、[リンクの検査](tables.ja.md#リンクの検査)、[リンクとテナント](tenants.ja.md#リンクとテナント)
* `DEPENDENTS_EXIST`：[削除](schema-changes.ja.md#削除)、[参照されている列](schema-changes.ja.md#参照されている列)、[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)、[リンクの検査](tables.ja.md#リンクの検査)、[行の TTL](tables.ja.md#行の-ttl)、[親がないとき（`CANCEL IF ABSENT`）](tasks.ja.md#親がないときcancel-if-absent)、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)、[認証情報の管理](security.ja.md#認証情報の管理)
* `JOB_IN_PROGRESS`：[枠](jobs.ja.md#枠)
* `TENANT_FENCED`：[`FENCE TENANT` と `UNFENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)（`FAILED_PRECONDITION`、公式 SDK は自動でやり直さない。現在有効な遮断により拒否された場合は `metadata` に `tenantType`・`tenant`・現在の公開 `fenceId` を付け、未遮断テナントに対する空でない `fence_token` や `FENCE TENANT REPLACE` の不一致では `fenceId` を付けない。実装する PR で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に加える）
* `TENANT_NOT_DRAINED`：[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)（`FAILED_PRECONDITION`、公式 SDK は自動でやり直さない。当該テナントに未完了イベントが残っている状態での `FORCE` なしの `PURGE TENANT` で返し、`metadata` の `pendingCategory`（`'pending'`、`'dlq'`、`'scheduled'`、`'outbox'` のいずれか）と `pendingCount` で最初に見つかった未完了分類と件数を伝える。実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に加える）
* `NAMED_EVENT_EXISTS`：[時刻指定のイベント](streams.ja.md#時刻指定のイベント)
* `TYPE_MISMATCH`：[暗黙の型変換の禁止](types.ja.md#暗黙の型変換の禁止)
* `TENANT_MISMATCH`：[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)
* `BUFFER_FULL`、`TENANT_QUOTA_EXCEEDED`：[`CREATE STREAM`](streams.ja.md#create-stream)、[`CREATE QUEUE`](queues.ja.md#create-queue)、[Schedule](schedules.ja.md)、[再投入](consumers.ja.md#再投入)、[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)（旧 `STREAM_FULL` は Stream と Queue 共通の `BUFFER_FULL` に改名し、実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) の `retired` へ移す）
* `DISK_FULL`：[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)
* `TX_TOO_LARGE`、`SNAPSHOT_EXPIRED`、`SIZE_LIMIT_EXCEEDED`：[大きさと時間の上限](limits.ja.md#大きさと時間の上限)
* `SERVER_BUSY`：[上限を超えたときのエラー](limits.ja.md#上限を超えたときのエラー)
* `ISSUER_KEYS_UNAVAILABLE`：[認証の失敗](security.ja.md#認証の失敗)
* `UNAUTHENTICATED` のやり直し：[接続・認証・機能レベル](sdk.ja.md#接続認証機能レベル)
* `UNIMPLEMENTED`：[途中の版の規則](../roadmap.ja.md#途中の版の規則)

一覧にない gRPC コードと `reason` の組を、公式 SDK がやり直すかどうかは、[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)にある。

`metadata` の項目の一覧は [`defs/reasons.txtpb`](../../defs/reasons.txtpb)（`metadata_fields`）にある。値はすべて文字列で、番号は 10 進数で書く。当てはまらない項目は付けない。

* `objectType` の値は、`system.*` システムビューおよび [`EXPLAIN`](sql.ja.md#explain) の `object_type` と大文字・小文字の変換なしに 1 対 1 で一致する `UPPER_SNAKE_CASE`（`"SCHEMA"`、`"TYPE"`、`"TABLE"`、`"STREAM"`、`"QUEUE"`、`"CONSUMER"`、`"SCHEDULE"`、`"COLUMN"`、`"LINK"`、`"INDEX"`、`"CONSTRAINT"`、`"ROLE"`、`"TOKEN"`、`"TOKEN_ISSUER"`、`"JOB"`、`"QUERY"`、`"NODE"`、`"SHARD"`）に統一する。
* `objectName` は、インスタンス内で一意に定まる正規の修飾形で統一する（識別子は `.` を含まないため曖昧にならない。[名前の規則](limits.ja.md#名前の規則)）。
  * インスタンス直下の対象（`SCHEMA`、`ROLE`、`TOKEN`、`TOKEN_ISSUER`、`JOB`、`QUERY`、`NODE`、`SHARD`）：`<名前>`
  * 名前空間に属する対象（`TYPE`、`TABLE`、`STREAM`、`QUEUE`、`CONSUMER`、`SCHEDULE`）：`<名前空間>.<名前>`
  * カタログの子要素（`COLUMN`、`LINK`、`INDEX`、`CONSTRAINT`。`INDEX` は索引を張った列の名前を使う）：`<名前空間>.<親オブジェクト>.<名前>`（トランザクションや `DEPENDENTS_EXIST` の検査は複数の名前空間にまたがるため、親の名前空間も常に含める。なお、`WITH` 句などのカタログに属さないクエリ別名に対して存在しない列を参照した `OBJECT_NOT_FOUND` では、`objectName` は付けず `objectType = "COLUMN"` と `sqlOffset` で位置を示す）
* 旧 `table` メタデータキーは廃止し（実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) の `retired` へ移す）、対象オブジェクトを持つすべての制約・参照・バッファ系のエラーも `objectType` と `objectName` で統一して名指しする（実装する Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に反映する）。
  * `UNIQUE_VIOLATION`：`objectType = "TABLE"`、`objectName = "<名前空間>.<テーブル>"`、`constraint`（テーブルの主キーまたは `UNIQUE` 制約の名前）。
  * `CHECK_VIOLATION`：`objectType`（`"TABLE"`、`"STREAM"`、または `"QUEUE"`）、`objectName = "<名前空間>.<名前>"`、`constraint`。
  * `NOT_NULL_VIOLATION`：`objectType`（`"TABLE"`、`"STREAM"`、または `"QUEUE"`）、`objectName = "<名前空間>.<名前>"`、`column`（[`non_null(<式>)`](expressions.ja.md#null-の剥がしnon_null) の評価結果が `NULL` になった場合は列の違反ではないため 3 つとも付けない）。
  * `REFERENCE_VIOLATION`（子テーブルへの書き込みで参照先の行がない場合）：`objectType = "TABLE"`、`objectName = "<子スキーマ>.<子テーブル>"`、`constraint = "<制約名>"`（[`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)）。廃止前の `LINK ... ENFORCED` では、`constraint` の代わりに `link` を返す（`link` は Milestone 58 で `defs/reasons.txtpb` の `retired` へ移す）。
  * `DEPENDENTS_EXIST`（参照する子の行がある親の行の `DELETE` と参照先 `UNIQUE` キーの `UPDATE`、`TRUNCATE TABLE`、および DDL の拒否）：参照元に応じて次の値を返す。
    * `FOREIGN KEY`：`objectType = "CONSTRAINT"`、`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`。
    * [`SET ttl`](tables.ja.md#宣言の規則) の `@<table><key>`：`objectType = "TABLE"`、`objectName = "<ttl_schema>.<ttl_table>"`。
    * `TASK`（[`CANCEL IF ABSENT`](tasks.ja.md#親がないときcancel-if-absent)、`ON TABLE ... SCHEDULE`）：`objectType = "TASK"`、`objectName = "<task_schema>.<task>"`。
    * 廃止前の `LINK`：`objectType = "LINK"`（Milestone 58 で廃止する）。
  * `NAMED_EVENT_EXISTS`、`BUFFER_FULL`、`TENANT_QUOTA_EXCEEDED`：対象が Stream、Queue、または Schedule の場合（Consumer での本体外 `REDRIVE` が購読先 Stream の容量上限に達した場合のその購読先 Stream、および `UNPIN TENANT` での移動先シャード上限超過を含む）は `objectType`（`"STREAM"`、`"QUEUE"`、または `"SCHEDULE"`）と `objectName`（`<名前空間>.<名前>`）を付ける。[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) が送信元 Outbox の保持上限に達した `TENANT_QUOTA_EXCEEDED` または `BUFFER_FULL` では、特定の 1 つの Stream・Queue の上限ではないため `objectType` と `objectName` を付けず `limit = "outbox"` を付ける。
* 対話型トランザクション（`Transaction`）および単一文 RPC（`Query`、`Watch`、`StartJob`、`ControlJob`、`Control`）では、どのエラーにも `stepIndex` を付けない。対話型トランザクションでは文を 1 つずつ送るためである（複数の `SqlStep` を配列で送る `ExecuteTxRequest.steps` および `ExecuteCatalogTxRequest.statements` では下記のとおり `stepIndex` を付ける）。
* `stepIndex` を文の構文解析とパラメータのエラーにも付けるのは、どちらも位置が 1 つの文に決まるためである。
* 削除されたテーブルや列に書き込んだトランザクションが、コミットで受け取る `OBJECT_NOT_FOUND`（[実行中のトランザクションへの影響](schema-changes.ja.md#実行中のトランザクションへの影響)）には、`stepIndex` を付けない。このエラーは、文を実行したときではなく、すべての文を実行した後のコミットで起きるためである。そのテーブルや列に書いた文が、2 つ以上あることもある。
* `sqlOffset` は、エラーの位置がその文の中で分かる場合に付ける。バイト数で数えるのは、文が UTF-8 のバイト列として届き、どのクライアントでも同じ位置を指すためである。行と列の組は、タブと行の終わりの規則が要るため、使わない。
* `SQL_SYNTAX` の `message` は、位置にあるトークンの種類を書き、トークンの文字列は書かない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。CLI と公式 SDK は、自分が持つ文の写しと `sqlOffset` から、位置を示す。
* `TX_CONFLICT` の `metadata` は、競合した読み取りを名指しする。サーバーと公式 SDK がやり直すため、競合は時間としてしか見えず、開発者はどの読み取りを直せばよいか分からないためである。
* 読み取りは、[`EXPLAIN`](sql.ja.md#explain) の行と同じ項目で名指しする。対象（`objectType`、`objectName`）、使ったキー（`keyType`、`keyName`）、範囲を狭めた列（`rangeColumns`）、パス（`path`）である。開発者が、エラーの項目と、その文の `EXPLAIN` の行を、同じ名前で突き合わせられるようにするためである。キーの値は書かない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。
* 競合した読み取りが 2 つ以上ある場合は、そのうち最初に実行したステップの読み取りを 1 つだけ名指しする。ステップの順は、トランザクションがステップを実行した順（一括トランザクションでは `ExecuteTxRequest.steps` の配列順）である。すべてを書くと、エラーの大きさの上限を超えることがあるためである。そのステップを直した後も競合すれば、次の読み取りが分かる。
* 一括トランザクション（`ExecuteTx` および `ExecuteCatalogTx`）では、常にリクエスト内の 0 始まりの位置を `stepIndex` で示す（旧 `appendIndex`・`emitIndex`・`settlementIndex` は `SqlStep` への一本化と同時に [`defs/reasons.txtpb`](../../defs/reasons.txtpb) から退役させる）。さらに、複数組の `VALUES` または単独の `FROM unnest($<名前>)`（`WHERE`・`GROUP BY`・`HAVING`・`ORDER BY`・`LIMIT`・`DISTINCT`・`UNION` を持たない入力配列直結の形）を用いた `INSERT`（テーブルおよび [`dead_letters()`](consumers.ja.md#直接投入)）と `EMIT` において、特定の入力行・イベントの検証、評価、または制約違反（`TYPE_MISMATCH`、`INVALID_VALUE`、`VALUE_OUT_OF_RANGE`、`DIVISION_BY_ZERO`、`SIZE_LIMIT_EXCEEDED`、`NOT_NULL_VIOLATION`、`CHECK_VIOLATION`、`UNIQUE_VIOLATION`、`TENANT_MISMATCH`、`REFERENCE_VIOLATION`、`NAMED_EVENT_EXISTS`）で文が失敗した場合は、`VALUES` の組または `unnest($<名前>)` の入力配列における 0 始まりの位置を `rowIndex` に併せて付ける（対話型 `TransactionRequest.execute` でも `rowIndex` は付ける。[`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文でも、SQL 実行前の `params` 型検査および `step_params` の平坦な `Array(T)` 射影で実行時に `NULL` セルが見つかったときの `TYPE_MISMATCH` では文全体が失敗して `rowIndex` を付ける）。一方、`ON ROW ERROR SKIP` を付けた文で SQL 実行時の行単位エラーが捕捉された場合は RPC を失敗させず、各行の失敗を `StepResult.row_errors`（位置は `RowError.row_index` に格納し、`RowError.metadata` にはその `reason` に定めたメタデータのうち `stepIndex` と `rowIndex` を除くすべてのキーを入れる。[エラーの規則](errors-and-logs.ja.md#エラーの規則)）に格納して返す。リクエストのどのステップのどの入力要素を直せばよいかがそのまま分かる。対話型トランザクション（`Transaction`）のエラーおよび `TX_CONFLICT` には、`stepIndex` を付けない。アプリは途中の結果を見て次のステップを選ぶので、通し番号からはコードのどの箇所かが分からないためである。読み取りの項目で、ステップが分かる。
* `EXPLAIN` が行を返す読み取り（走査、`@<table><key>` 参照、旧リンクパス、`FOREIGN KEY` / リンクの検査）では、項目の値は、その行の値と同じである。`EXPLAIN` が `NULL` を返す項目（`FOREIGN KEY` の書き込み・削除検査行の `path = NULL` を含む）は、付けない。Milestone 57 の `@<table><key>` および `FROM ... LET` の読み取りにおける `TX_CONFLICT.metadata.path` は、[`EXPLAIN.path`](sql.ja.md#explain) と**単一の共通関数**で生成する（値 `LET` 集約時は `<LET 変数名>`、インライン時は `public` スキーマ省略形 `@<table><...>` または非 `public` の `@<schema>.<table><...>`、定数リテラルを `?` にマスクし `$<名前>` は保持、末尾 `'...'` を含め `512` バイト以内の UTF-8 文字境界で切り詰め）。
* 文が書く行のキーの読み取りは、`EXPLAIN` が行を返さないが、名指しする。`INSERT` が、キーがまだないことを読んだとみなす読み取り（[競合の条件](transactions.ja.md#競合の条件)）などである。`keyType` は `PRIMARY_KEY` か `UNIQUE` とし、`rangeColumns` はそのキーのすべての列である。`path` は付けない。同じキーの行を、2 つのトランザクションが同時に書いたことが分かる。
* イベントの名前の読み取りも、`EXPLAIN` が行を返さないが、名指しする。`NAMED` を付けた `EMIT` と、名前を指定した `CANCEL`（`CANCEL ON <target> NAMED <式>`）が、その名前のまだ見えていないイベントを読んだとみなす読み取り（[競合の条件](transactions.ja.md#競合の条件)）である。`objectType` は `"STREAM"` または `"QUEUE"`、`objectName` はその対象オブジェクト（`<名前空間>.<名前>`）、`keyType` は `EVENT_NAME` である。`keyName`、`rangeColumns`、`path` は付けない。同じ名前のイベントを、2 つのトランザクションが同時に出したか取り消したことが分かる。
* 文が使った定義を、後からコミットした DDL が変えたために競合した場合は、`objectType` と `objectName` だけを付ける。キーを読んでいないためである。項目がそれだけであることで、行の取り合いではなく、スキーマの変更が原因だと分かる。
* `ExecuteCatalogTx` が行う DDL・認証と権限の読み取り（[競合の条件](transactions.ja.md#競合の条件)の、変える定義と条件）、`StartJob` が行うジョブ枠の検査、および冪等キーの記録の読み取りは、名指ししない。`ExecuteCatalogTx` と `StartJob` は単一 RPC であり、サーバーがやり直すため、`TX_CONFLICT` が届くことはまれだからである。`ExecuteCatalogTx` には `stepIndex` を付け、`StartJob` には付けない。
* conflict history が時間または上限のためにエントリを捨てた場合や、対話型 `Transaction` の初回 `SHARED` テーブル参照時に `BeginTx` 後の `SHARED` 更新を検知した場合など、特定の読んだ範囲への書き込みを名指しせずに競合とした場合は、読み取りの項目を付けない。
* `rangeColumns` は、列の名前を `,` でつないだ 1 つの文字列である。`metadata` の値は、すべて文字列だからである。列の名前は `,` を含まない（[名前の規則](limits.ja.md#名前の規則)）。条件が範囲を狭めない読み取りでは、空の文字列を付ける。項目がないことと区別するためである。
* `ErrorInfo` の `domain` は、常に `osmiadb` とする。
* サーバーは、実行していないことが確実な場合にだけ `UNAVAILABLE` を返す。
* 公式 SDK は、書き込みトランザクションと `StartJob` で利用者が `idempotency_key` を付けていなければ自動で付ける。これにより、結果が分からない場合でも安全にやり直せる（[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)）。
* **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) で加わるエラー `metadata`（実装する各 Milestone で [`defs/reasons.txtpb`](../../defs/reasons.txtpb) に反映する）：**
  * `objectType` に `"EVENT"` と `"TASK"` を追加する（`UNIQUE_VIOLATION`・`CHECK_VIOLATION`・`NOT_NULL_VIOLATION`・`BUFFER_FULL`・`TENANT_QUOTA_EXCEEDED`・`DEPENDENTS_EXIST`・`OBJECT_NOT_FOUND`・`OBJECT_ALREADY_EXISTS`・`TX_CONFLICT` 等で正規修飾名 `<名前空間>.<名前>` とともに返す）。
  * `RECEIPT_INVALID`：貸出中の本処理に `CANCEL TASK` が入って `'CANCELLING'` になっている行が `ACK`・`guards`・`Renew` を行った場合は、`metadata` に `receiptCause = "cancel_requested"` を付ける（[`receipt` と `guards`](tasks.ja.md#receipt-と-guards)）。
  * `TENANT_NOT_DRAINED`：`pendingCategory` に `TASK` と `EVENT` の分類 `'active'`・`'dead'`・`'unexpanded'` を追加する（[`FENCE TENANT` と `PURGE TENANT`](tasks.ja.md#fence-tenant-と-purge-tenant)）。
  * `WATERMARK_INVALID`：[`after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) の DB 身元・歴史不一致でも `watermarkCause`（`different_database` / `server_newer` / `server_older`）を返す。
  * `EXPLAIN` および `TX_CONFLICT` の `keyType`：`TASK` の主キー点読み（`CANCEL IF ABSENT` の親主キー点読みを含む）は `PRIMARY_KEY` を、`TASK` の未終結状態索引を使う範囲走査は専用の論理探索名を返す（名前は実装する Milestone で `defs/` に定める）。
* HTTP/JSON の補助口では、Connect の標準の対応表に従って HTTP のステータスに変換する。
