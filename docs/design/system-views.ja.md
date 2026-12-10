# システムビュー

システムビューは、予約された読み取り専用の名前空間 `system` に配置する仮想テーブルである。標準の `SELECT` クエリで参照でき、主要な監視指標は `/metrics`（Prometheus 形式）からも取得できる（[監視指標](operations.ja.md#監視指標)）。

* `system` 名前空間はシステムが予約しており、オブジェクトの作成・変更・削除や `DROP SCHEMA system` はできない（[オブジェクトと名前空間](objects.ja.md#インスタンスと名前空間)）。
* 全体集計のビューとテナント別のビューを分けることで、`SUM()` による二重計上を防ぐ。
* 各ビューの列の定義は [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) にある。
* 認証情報ごとの閲覧権限と見える行の範囲は、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)にある。

## サーバー・クラスタ

### `system.server`

常に 1 行を返す。


* `tzdata_version` のタイムゾーンの規則と、`unicode_version` の Unicode のデータは、[組み込みのデータ](operations.ja.md#組み込みのデータ)にある。
* `disk_space_low` の見込みは、[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)にある。
* `--in-memory` での起動は、[開発とテスト](operations.ja.md#開発とテスト)にある。
* `memory_limit_bytes` の上限は、[メモリの上限](operations.ja.md#メモリの上限)にある。
* インスタンス全体のバックグラウンド静止状態は `background_paused`（`BOOL`。[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)）で、Outbox 配送の一時停止状態は `outbox_paused`（`BOOL`。[Outbox の一時停止と手動破棄](streams.ja.md#outbox-の一時停止と手動破棄)）で返す（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.cluster`

クラスタの各ノードにつき 1 行を返す。単一ノード構成では自ノードの 1 行を返す（[高可用性構成](high-availability.ja.md)）。


* 各ノードの `disk_free_bytes` は、[ディスクの空き](high-availability.ja.md#ディスクの空き)にある。

### `system.shards`

クラスタ内の各シャード（Meta、Shared Shard、Shard 0、および各 Data Shard）の配置ごとに 1 行を返す（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。

このビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。`pinned_tenant_type`（`Nullable(STRING)`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `pinned_tenant` が専用シャードを持つテナントの型と ID を示すため、他の認証情報にテナントの存在が分からないようにするためである。


### `system.settings`

答えたノードの、有効なサーバーの設定項目ごとに 1 行を返す（[起動と設定](operations.ja.md#起動と設定)）。高可用性構成では、リクエストを受け付けた入口ノードの設定を返す。


* `--admin-token` は、含めない。秘密の値だからである（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。

## テーブル・スキーマ

### `system.schemas`

名前空間ごとに 1 行を返す。`public` と `system` も含む。

### `system.migrations`

Meta Raft のカタログに記録されたマイグレーションの版ごとに 1 行を返す（[記録](migrations.ja.md#記録)）。

* 列は、`version`（`UINT64`）、`name`（`STRING`）、`checksum`（`STRING`）、`state`（`STRING`：`'APPLYING'`、`'APPLIED'`、`'RUNNING'`、`'PAUSED'`、`'FAILED'`、`'KILLED'`）、`applied_at`（`TIMESTAMP`）、`job_id`（`Nullable(UUID)`）であり、閲覧範囲は `authenticated`（テナントに縛られた JWT からは閲覧不可。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.types`

名目型（[テナント型](types.ja.md#テナント型)を含む）ごとに 1 行を返す（[名目型](types.ja.md#名目型)）。

* 列は、`schema_name`（`STRING`）、`type_name`（`STRING`）、`base_type`（`STRING`）、`is_tenant`（`BOOL`、`CREATE TENANT TYPE` で定義された型なら `TRUE`）であり、閲覧範囲は `authenticated`（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（`is_tenant` は実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.tables`

テーブルごとに 1 行を返す。

* `TENANT KEY` を宣言したテーブルでは、列名を `tenant_key_column`（`Nullable(STRING)`）で、その列のテナント型名を `tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、未宣言時は `NULL`）で返し、`SHARED` を宣言した通常テーブルかどうかは `is_shared`（`BOOL`）で返す（`tenant_type` は実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
* Append-Only テーブルの `TIME KEY` 列名は `time_key_column`（`Nullable(STRING)`、通常テーブルでは `NULL`。実装する PR で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) の `time_index_column` から更新する）で、`DEDUP KEY` を宣言している場合は構成列名の一覧を `dedup_key_columns`（`Array(STRING)`、未宣言または通常テーブルでは空配列）で、`SUBJECT KEY` を宣言している場合は列名を `subject_key_column`（`Nullable(STRING)`、未宣言または通常テーブルでは `NULL`）で返す。
* 通常テーブルの行の `TTL` および Append-Only テーブルの `TTL` の式は、`ttl_expr`（`Nullable(STRING)`、設定がなければ `NULL`）で返す。Append-Only テーブルの `TTL` 期間は `ttl_interval` でも返す。

### `system.table_tenants`

`TENANT KEY` を宣言したテーブルとテナントの組ごとに 1 行を返す。テナントは `tenant_type`（`STRING`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `tenant`（`STRING`）で表す。

### `system.tenant_fences`

[`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって現在遮断されているテナントごとに 1 行を返す。`fence_token` の値自体は表示しない。

* 列は、`tenant_type`（`STRING`、`<schema>.<type>`）、`tenant`（`STRING`）、`fenced_at`（`TIMESTAMP`）、`token_name`（`Nullable(STRING)`）、`token_issuer_name`（`Nullable(STRING)`）、`subject`（`Nullable(STRING)`）であり、閲覧範囲は `tenant`（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。


### `system.columns`

テーブルの列ごとに 1 行を返す。

* 名目型を使う列の `data_type` は、`<schema>.<type>`（および `Nullable(<schema>.<type>)`、`Array(<schema>.<type>)` など）の形で返す（[名目型](types.ja.md#名目型)）。
* 列の `TTL` を宣言している列では、期限の式を `ttl_expr`（`Nullable(STRING)`）、置換値の式を `ttl_set_expr`（`Nullable(STRING)`）で返す（設定がなければどちらも `NULL`）。

### `system.auto_increments`

[自動採番](tables.ja.md#自動採番)（`AUTO_INCREMENT`）を宣言した列について、カウンタが `1` 以上に進んでいる組ごとに 1 行を返す（非テナントテーブルでは `tenant` は `NULL` となり、まだ一度も採番していない組の行は返さない）。

* 列は、`schema_name`（`STRING`）、`table_name`（`STRING`）、`column_name`（`STRING`）、`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、非テナントテーブルでは `NULL`）、`tenant`（`Nullable(STRING)`）、`last_value`（`UINT64`）であり、閲覧範囲は `tenant`（`tenant IS NULL` の行は対象テーブルの `SELECT` 権限、`monitor`、または `admin` を持つテナント非束縛の認証情報に表示。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。


### `system.indexes`

テーブルが保持する単一列のセカンダリ索引ごとに 1 行を返す。索引は名前を持たず、`(schema_name, table_name, column_name)` で一意に識別する。

* `column_name` は索引が張られた列の名前、`multi_valued` は `Array(T)` の列に対する索引かどうか、`key_encoding_version`（`Nullable(UINT64)`、Append-Only テーブルでは `NULL`）は[キーの符号化の版](architecture.ja.md#キーの符号化の版)を返す。
* 明示の `INDEX (<列>)` だけでなく、リンク全体が主キーの先頭と一致しない強制リンク（`LINK ... ENFORCED`）が自動維持する単一列ビットマップ索引（および両者で共有される 1 本の索引）も含める（[リンクの自動索引](tables.ja.md#リンクの自動索引)）。明示の宣言によるかどうかを `is_explicit`（`BOOL`）で、`LINK ... ENFORCED` により維持されているかどうかを `is_link_auto`（`BOOL`）で返す（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.links`

通常テーブル・Append-Only テーブル・Stream に宣言されたリンク（既定の `LINK` および `LINK ... ENFORCED`）ごとに 1 行を返す（[リンク](tables.ja.md#リンク)）。

* 列は、`schema_name`（`STRING`）、`source_kind`（`STRING`：`'TABLE'`、`'APPEND_ONLY_TABLE'`、または `'STREAM'`）、`table_name`（`STRING`：リンク元のテーブルまたは Stream の名前）、`link_name`（`STRING`）、`column_names`（`Array(STRING)`）、`target_schema`（`STRING`）、`target_name`（`STRING`）、`is_enforced`（`BOOL`：`LINK ... ENFORCED` なら `TRUE`、既定の非強制 `LINK` なら `FALSE`）であり、閲覧範囲は `authenticated`（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（`source_kind` と `is_enforced` は実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.constraints`

テーブルの制約（主キー・ユニーク制約・`CHECK` 制約）ごとに 1 行を返す。


* `key_encoding_version` の版は、[キーの符号化の版](architecture.ja.md#キーの符号化の版)にある。

## Stream・Consumer・Schedule

### `system.streams`

Stream ごとに 1 行を返す。

* `TENANT KEY` を宣言した Stream では、列名を `tenant_key_column`（`Nullable(STRING)`）で、テナント型名を `tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、グローバル Stream ではどちらも `NULL`）で返す（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
* `scheduled_event_count` は、その Stream に保持している、まだ見えていない時刻指定イベントの件数である。`next_scheduled_at` は、そのうち最も早く見えるようになる時刻であり、予約がなければ `NULL` とする（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)）。Consumer は常に Stream 全体を購読するため、`unmatched_count` と `oldest_unmatched_age` は持たない（実装する変更で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) から除く）。

### `system.stream_tenants`

Stream とテナントの組ごとに 1 行を返す。`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `tenant`（`Nullable(STRING)`）を持ち、グローバル Stream のイベントはどちらも `NULL` となる。

* `scheduled_event_count` と `next_scheduled_at` は、その Stream とテナントの組に属する未可視イベントの件数と、次に可視になる時刻である。

### `system.stream_columns`

Stream に定義された列ごとに 1 行を返す（[`CREATE STREAM`](streams.ja.md#create-stream)）。

* 列は、`schema_name`（`STRING`）、`stream_name`（`STRING`）、`column_name`（`STRING`）、`ordinal_position`（`UINT64`、定義順で `1` から始まる番号）、`data_type`（`STRING`）、`is_nullable`（`BOOL`）、`default_expr`（`Nullable(STRING)`）、`generated_expr`（`Nullable(STRING)`）であり、閲覧範囲は `authenticated`（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（実装する変更で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.stream_constraints`

Stream の `CHECK` 制約ごとに 1 行を返す（[`CREATE STREAM`](streams.ja.md#create-stream)）。

* 列は、`schema_name`（`STRING`）、`stream_name`（`STRING`）、`constraint_name`（`STRING`）、`check_expr`（`STRING`）であり、閲覧範囲は `authenticated`（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）とする（実装する変更で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.consumers`

Consumer ごとに 1 行を返す。


* `state` の `'PAUSED'` は、[一時停止](consumers.ja.md#一時停止)にある。

* 設定項目の意味は、[`CREATE CONSUMER`](consumers.ja.md#create-consumer)にある（`filter` は持たず、`max_inflight_per_tenant` はグローバル Stream の Consumer では `NULL`、`max_inflight` は `TENANT KEY` Stream の Consumer では `NULL`、`max_defer` は `UINT64`、`completed_max_age` は `INTERVAL`、`completed_max_size` は `UINT64` で返す。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。`start_at` は、作成のときにだけ働くので、列を持たない。

### `system.consumer_tenants`

Consumer とテナントの組ごとに 1 行を返す。`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `tenant`（`Nullable(STRING)`）を持ち、グローバル Stream の Consumer ではどちらも `NULL` となる。

### `system.inflight`

処理中のイベントごとに 1 行を返す（[イベントの状態](consumers.ja.md#イベントの状態)）。

* テナントは `tenant_type`（`Nullable(STRING)`）と `tenant`（`Nullable(STRING)`）で返し、グローバル Stream のイベントではどちらも `NULL` となる。`deliver_count` は先送り後の再配信を除いた配信回数を、`defer_count`（`UINT64`）は `DEFER` で先送りした回数を返し、`state` は先送り待ちのイベントについて `'DEFERRED'` を返す（`ack_deadline_at` は次に配信される時刻を示す。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

### `system.outbox`

[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) によって送信元シャードに保持されている未配送の Outbox イベントが 1 件以上ある送信元・宛先 Stream・宛先テナントの組ごとに 1 行を返す。宛先テナントの ID が現れるため、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。

* 列は、`shard_id`（`UINT64`）、`source_tenant_type`（`Nullable(STRING)`）、`source_tenant`（`Nullable(STRING)`）、`dest_stream_schema`（`STRING`）、`dest_stream_name`（`STRING`）、`dest_tenant_type`（`Nullable(STRING)`）、`dest_tenant`（`Nullable(STRING)`）、`pending_count`（`UINT64`）、`pending_bytes`（`UINT64`）、`oldest_emitted_at`（`TIMESTAMP`）、`last_error_reason`（`Nullable(STRING)`、直近の配送試行が一時待機となった理由。未失敗なら `NULL`）とする（Shared Shard または Shard 0 が送信元、もしくはグローバル Stream が宛先の場合は該当する `*_tenant_type` と `*_tenant` が `NULL`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.schedules`

Schedule ごとに 1 行を返す（[Schedule](schedules.ja.md)）。

* 列は、`schema_name`、`schedule_name`、`stream_schema`、`stream_name`、`cron`、`time_zone`、`state`（`'ACTIVE'` または `'PAUSED'`）、`paused_at`、`next_at`、`blocked_reason`（`'STREAM_FULL'`、`'DISK_FULL'`、または `NULL`）、`last_scheduled_at`、`skipped_count` である。
* `state` の `'PAUSED'` は、[一時停止](schedules.ja.md#一時停止)にある。`skipped_count` が数える、出さなかった回は、[出す規則](schedules.ja.md#出す規則)にある。


## ジョブ・実行中クエリ

### `system.jobs`

ジョブごとに 1 行を返す（[ジョブ](jobs.ja.md)）。

* 高可用性構成では、入口ノードが Meta Raft（DDL のジョブと全テナント横断の DML のジョブ）、Shared Shard（`SHARED` テーブルの DML のジョブ）、Shard 0（非 `SHARED` 非テナントテーブルの DML のジョブ）、および各 Data Shard（単一テナントの DML のジョブ）へ並列に問い合わせて集約して返す。
* DML のジョブの `statement` の形は、[文の形](#文の形)にある。
* `tenant_type`（`Nullable(STRING)`、`<schema>.<type>`）と `tenant`（`Nullable(STRING)`）は、登録したトランザクションに指定されたテナントの型と ID である。DDL のジョブ、非テナントの DML のジョブ、および全テナント横断の DML のジョブではどちらも `NULL` となる。
* `failed_tenant_type`（`Nullable(STRING)`）と `failed_tenant`（`Nullable(STRING)`）は、DML のジョブがテナントごとの塊の実行中にエラーで `FAILED` になったときの、その塊のテナントの型と ID である。`state` が `'FAILED'` でないとき、DDL のジョブ、非テナントの DML のジョブ、およびテナントの塊に入る前のエラー（テーブルや列の削除、権限の取り消し、ディスクの空き不足）ではどちらも `NULL` となる（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.queries` と `KILL QUERY`

現在実行中の `Query`・一括トランザクション・対話型トランザクションごとに 1 行を返す。

* テナントを指定した実行では `tenant_type`（`Nullable(STRING)`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `tenant`（`Nullable(STRING)`）を返し、未指定の実行ではどちらも `NULL` とする。
* `tag` は、[`tag`](api.ja.md#tag)にある。
* `token_issuer_name` の発行元は、[`system.token_issuers`](#systemtoken_issuers)にある。
* `statement` と `statement_truncated` の形と上限は、[文の形](#文の形)にある。一括トランザクションをサーバーが自動でやり直した場合は、今の試行の文になる（[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)）。

```sql
KILL QUERY <式>;
```

```sql
SELECT * FROM system.queries;
KILL QUERY $query_id;
```

* `<式>` は、実行 ID を表す `UUID` の式である。
* `system.queries` の読み取りは、高可用性構成では入口ノードがクラスタ内の全ノードへ並列に問い合わせて集約して返す。
* `KILL QUERY` は、運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。高可用性構成では、入口ノードが対象クエリを実行しているノードへ転送して強制終了する。
* `KILL QUERY` で、実行中の `Query` またはトランザクションを強制終了できる。終了されたクライアントには `QUERY_KILLED` を返し、トランザクションはアボートする。
* 同じ認証情報（[認証情報の見分け方](security.ja.md#認証情報の見分け方)）が開始したものだけが見えて強制終了できる。`admin` はすべてを見て強制終了でき、`monitor` はすべてを閲覧できる。見えないものを名指しした場合のエラーは、[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)にある。

## 文の統計

### `system.statement_stats`

実行した SQL 文および構造化トランザクションステップ（`TxStep`）を集計して返す。`tag`、文の形、10 分の区切り、結果（`grpc_code` と `reason`）の組ごとに 1 行を返す。個々の実行の記録をログに出さない理由は、[伝える手段](errors-and-logs.ja.md#伝える手段)にある。

このビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。


* `tag` は、[`tag`](api.ja.md#tag)にある。
* `reason` は、[エラー](api.ja.md#エラー)にある。
* `max_time_trace_id` で、ログと突き合わせる（[エラーとログの突き合わせ](errors-and-logs.ja.md#エラーとログの突き合わせ)）。
* `total_count` が足し合わせる件数は、[文の結果](sql.ja.md#文の結果)にある。
* `max_value_bytes`、`max_memory_bytes`、`max_scan_bytes`（ページングの 1 ページの最大走査バイト数）を比べる上限は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。

```sql
-- 直近 1 時間で、実行時間の合計が大きい文
SELECT tag, statement, sum(execution_count), sum(total_time_us)
FROM system.statement_stats
WHERE period_start >= NOW() - INTERVAL '1 hour'
GROUP BY tag, fingerprint, statement
ORDER BY sum(total_time_us) DESC
LIMIT 20;

-- 1 つの処理が実行した文と、その失敗
SELECT statement, reason, sum(execution_count)
FROM system.statement_stats
WHERE tag = 'checkout.create_order' AND period_start >= NOW() - INTERVAL '1 day'
GROUP BY fingerprint, statement, reason;
```

### 数え方

* 対象は、`Query`、`ExecuteTx`、`Transaction`（`CommitTx.steps` を含む）、および `ExecuteCatalogTx` で実行したすべてのステップ（SQL 文に加え、構造化 `AppendBatch`・`EmitMutation`・`DeadLetterMutation`・`Settlement` を含む）である。構造化ステップも同じ基準で数えることで、高スループットの追記やイベント発行・決着が `statement_stats` の観測から抜け落ちる死角をなくす。`Control` と `Settle`（トランザクション外 RPC）は、ここでは数えない。
* 一括トランザクションをサーバーが自動でやり直した場合は、やり直した実行も数える（[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)）。競合の多い文が、回数と時間に表れるようにするためである。
* 実行時間は、サーバーが文の実行を始めてから終えるまでの時間である。コミットの時間は含まない。`Query` では、結果を返し終えるまでを含む。
* 失敗として数えるのは、文の実行で起きた失敗だけである。コミットのときの失敗（`TX_CONFLICT` など）は、1 つの文に結び付かないので数えない。
* `grpc_code` と `reason` の値は、[`osmia_rpc_requests_total`](operations.ja.md#監視指標) のラベルと同じ意味である。

### 文の形

文の形は、文を次のように正規化したものである。

* リテラルを `?` に置き換える。型付きリテラル（`DATE '...'` など）は、全体を `?` に置き換える。名前付きパラメータ（`$<名前>`）、`TRUE`、`FALSE`、`NULL` は置き換えない（そのため、[`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) や [`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) を持つ文も、実行時のパラメータ省略やソート分岐ラベルの値にかかわらず 1 つの文の形にまとまる）。
* 要素がリテラルとパラメータだけのリスト（`IN (...)`、`ARRAY[...]`）は、要素の数にかかわらず `?, ...` と書く。`INSERT ... VALUES` または `EMIT ... VALUES` に同じ形の組が続く場合は、2 組目からを `...` と書く。
* キーワード（`OPTIONAL` や `SWITCH` などの文脈キーワードを含む）、組み込み関数の名前、組み込みの型の名前を、大文字にそろえる。
* コメントと、文の終わりの `;` を除く。字句の間の空白を 1 つにする。
* **構造化 `TxStep` の正規化形：** SQL を経由しない構造化ステップは、対応する正規操作形に変換して `fingerprint` と `statement` に入れる。
  * `AppendBatch`：`APPEND INTO <名前空間>.<テーブル> (<列>, ...)`（`ON_CONFLICT_DO_NOTHING` のときは末尾に ` ON CONFLICT DO NOTHING`）
  * `EmitMutation`：`EMIT INTO <名前空間>.<stream> (<列>, ...)`（`async = true` のときは `EMIT ASYNC INTO ...`）
  * `DeadLetterMutation`：`DEAD_LETTER INTO <名前空間>.<consumer> (<列>, ...)`
  * `Settlement`：`{ ACK | NAK | DEFER | TERM } ON <名前空間>.<consumer> ?`（`delay` / `reason` 付きでは ` DELAY ?` / ` REASON ?` を続ける）または `CANCEL ON <名前空間>.<stream> ?`

正規化した文は、次のように列に入れる。

* `fingerprint` は、正規化した文のハッシュである。
* `statement` には、正規化した文の先頭を、上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）まで入れる。切り詰めた場合は、`statement_truncated` を `TRUE` にする。

### 区切りと上限

* 区切りは 10 分で、UTC の時刻に合わせる。進行中の区切りも返す。
* 1 つの区切りで記録する `tag` と文の形の組の数には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限を超えてから初めて現れた組の実行は、「その他」の行にまとめる。黙って捨てない（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* 「その他」の行は、`tag`、`fingerprint`、`statement` が `NULL` である。
* 保持する期間と容量には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。容量の上限を超えた場合は、期間に満たなくても、古い区切りから消す。

### 保存

* 集計は、各シャードのリーダー（フォロワー／Learner での `Query` を含む場合は担当シャードのリーダーへ集計）が 1 分ごとに確定エントリとして保存する（[責務と、その境界](architecture.ja.md#責務とその境界)）。読み取り時は入口ノードが各シャードの統計を集約して返す。再起動のあとも、リーダーが替わったあとも残る。
* リーダーのプロセスが突然止まった場合は、保存していない最大 1 分ぶんが失われる。
* `DISK_FULL` で書き込みを断っている間は、保存しない（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。その間に終わった区切りは残らない。進行中の区切りは、ビューで見える。

## テナントの統計

### `system.tenant_stats`

テナントごとの稼働量と負荷を、10 分の区切りごとに集計して返す。専用シャードへ切り出す高負荷テナント（[`ALTER CLUSTER PIN TENANT`](high-availability.ja.md#メンバー変更とリーダー移譲)）の特定と、テナント別の利用量の取得に使う。

このビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。上限を超えた分を「その他」の行にまとめるため、テナントに縛られたトークンから自分の行の有無で同じシャードの他テナントの規模が推測されたり、自分の負荷が黙って少なく見えたりするのを防ぐためである。

* `(period_start, is_other, tenant_type, tenant)` の組ごとに 1 行を返す。リクエストに `tenant` を指定した場合や、トランザクションの中から読んだ場合でも、Shared Shard・Shard 0・すべての Data Shard を合わせたすべての行を返す。並べ替えや集約を付けない読み取りは、行を溜めずに返すため、保持量が上限に達していても文の作業メモリの上限を超えない。
* その区切りの中で該当する操作が 1 件もないテナント（および操作がないテナントなしと「その他」）は、行を持たない。
* テナントなしの操作（Shared Shard、Shard 0、およびテナントを指定しない横断 `Query`）は、`tenant_type` と `tenant` がともに `NULL`、`is_other` が `FALSE` の 1 行にまとめる。
* Data Shard で区切りの上限を超えたテナントの操作は、`tenant_type` と `tenant` がともに `NULL`、`is_other` が `TRUE` の「その他」の行にまとめる。Shared Shard と Shard 0 はテナントなしの操作だけを扱うため、それらから `is_other` が `TRUE` の行が生じることはない。
* 列は次のとおりである（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加え、`operator` の `title` にも反映する）。
  * `period_start`（`TIMESTAMP`）：区切りの開始時刻。
  * `tenant_type`（`Nullable(STRING)`）：テナント型名（`<schema>.<type>`）。テナントなしの行と「その他」の行では `NULL`。
  * `tenant`（`Nullable(STRING)`）：テナント ID。テナントなしの行と、「その他」の行（`is_other` が `TRUE`）では `NULL`。
  * `is_other`（`BOOL`）：1 シャードの 1 区切りの上限を超えたテナントをまとめた「その他」の行かどうか。個別のテナントの行とテナントなしの行では `FALSE`。
  * `query_count`（`UINT64`）：区切りの中で終わった読み取り専用 `Query` の数。
  * `tx_commit_count`（`UINT64`）：区切りの中でコミットしたトランザクションの数（コミットした DML のジョブの塊を含む）。
  * `tx_abort_count`（`UINT64`）：区切りの中でコミットせずに終わったトランザクションの数（失敗または中断した DML のジョブの塊を含む）。
  * `tx_conflict_count`（`UINT64`）：区切りの中で検出した競合の数（サーバーが自動でやり直した一括トランザクションと DML のジョブの塊の競合を含む）。
  * `execution_time_us`（`UINT64`）：`Query` とトランザクション（やり直した試行と DML のジョブの塊を含む）の実行時間の合計（マイクロ秒）。
  * `scan_bytes`（`UINT64`）：`Query` とトランザクション（やり直した試行と DML のジョブの塊を含む）が走査したバイト数の合計（バイト）。
  * `write_bytes`（`UINT64`）：コミットしたトランザクション（コミットした DML のジョブの塊を含む）が書き込んだバイト数の合計（バイト）。
  * `emitted_event_count`（`UINT64`）：送信元のコミットで確定した `EMIT` イベント（`EMIT ASYNC INTO`、構造化 `EmitMutation`、`TRIGGER SCHEDULE`、および Schedule の自動発火を含む）の件数。
  * `delivered_event_count`（`UINT64`）：Consumer が配信したイベント（再配信を含む）の件数。
  * `settled_event_count`（`UINT64`）：コミットしたトランザクションと `Settle` で適用した決着（`ACK`、`NAK`、`DEFER`、`TERM`）の件数。

```sql
-- 直近 10 分の区切りで、実行時間の合計が大きいテナント
SELECT tenant_type,
       tenant,
       sum(execution_time_us),
       sum(scan_bytes),
       sum(write_bytes),
       sum(tx_conflict_count)
FROM system.tenant_stats
WHERE NOT is_other AND tenant IS NOT NULL AND period_start >= NOW() - INTERVAL '10 minutes'
GROUP BY tenant_type, tenant
ORDER BY sum(execution_time_us) DESC
LIMIT 20;
```

### テナントの統計の数え方

* 対象は、Shared Shard・Shard 0・各 Data Shard で実行した読み取り専用 `Query`、一括トランザクション（構造化 `AppendBatch`・`EmitMutation`・`DeadLetterMutation`・`Settlement` を含む）、対話型トランザクション（`CommitTx.steps` を含む）、DML のジョブの塊、Schedule の自動発火、Consumer の配信、および `Settle` である。DML のジョブの塊（全テナント横断の DML のジョブが各シャードで実行するテナントごとの塊を含む）は、その塊が対象とするテナント（非テナントテーブルの DML のジョブの塊は `tenant` が `NULL`、`is_other` が `FALSE`）に数える。
* Meta Raft で実行する DDL・認証・権限のトランザクションと全テナント横断の DML のジョブの登録・進行管理、`Control` で送った文、および通常テーブル・Append-Only テーブル・Stream・DLQ のバックグラウンドの期限切れ削除は、数えない。休止しているテナントがバックグラウンドの期限切れ削除だけで行を持たないようにするためである。
* 認証の失敗、リクエスト開始時の権限不足（`PERMISSION_DENIED`）、スナップショットを取る前の `SERVER_BUSY`、`LEADER_UNAVAILABLE`、`TENANT_FENCED`、リクエストの形式やテナント ID の規則違反、および冪等キーの記録済みの応答を返した再生（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）は、数えない。権限のない呼び出しが偽のテナント ID を送って区切りの記録枠を埋めるのを防ぐためである。
* `PURGE TENANT` をコミットしたトランザクション自身と、そのコミットより前のスナップショットで開始していたそのテナントの操作は、コミットの後に終わっても数えない。消したテナントの行が、進行中だった操作の完了で再び現れないようにするためである。
* どの区切り（`period_start`）に数えるかは、担当シャードのリーダーの時刻で決める。コミットしたトランザクション（DML のジョブの塊を含む）、Schedule の自動発火、Consumer の配信、および `Settle` の決着は、確定エントリのコミット時刻が属する区切りに一括で数える。読み取り専用 `Query`（スナップショットを取った後に途中で失敗したものを含む）とコミットせずに終わったトランザクションは、取得したスナップショットのリーダー時刻に実行の経過時間を足した完了時刻が属する区切りに一括で数える。
* 一括トランザクション（および DML のジョブの塊）をサーバーが自動でやり直した場合は、途中の競合を `tx_conflict_count` に数え、やり直した試行の実行時間と走査量も `execution_time_us` と `scan_bytes` に足し合わせる。`tx_commit_count` と `tx_abort_count` は最終結果で 1 回だけ数え、`write_bytes`、`emitted_event_count`、`settled_event_count` はコミットした最終試行の分だけを数える。
* `execution_time_us` は、サーバーが `Query`、一括トランザクションの各試行、対話型トランザクションの各ステップ、DML のジョブの各塊を実行していた時間の合計である。対話型トランザクションでクライアントの次の要求を待つ時間、Consumer がイベントを待つ時間、およびコミットの確定を待つ時間は含まない。
* `scan_bytes` は、ページングの有無にかかわらず、`Query` とトランザクションの文がストレージから読んだ量を、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)の走査量と同じ対象と単位で足し合わせた値である。テナント ID を指定したリクエストが `SHARED` テーブルを読んだ分もそのテナントに数え、システムビューの読み取りは `0` とする。
* `write_bytes` は、コミットしたトランザクション（DML のジョブの塊を含む）について、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)のトランザクションの書き込みと同じ数え方で数える（`TRUNCATE` と `PURGE TENANT` が消す量は含めない）。`Settle` はトランザクションではないため `write_bytes` には含めず、適用した `ACK`・`NAK`・`DEFER`・`TERM` の件数を `receipt` が属するテナント（テナントなしのイベントは `tenant` が `NULL`、`is_other` が `FALSE`）の `settled_event_count` に数える。
* Schedule の自動発火は、`tenant` が `NULL`、`is_other` が `FALSE` の行の `emitted_event_count` にだけ数える（`TRIGGER SCHEDULE` は Shard 0 のトランザクションとして数える）。Consumer の配信は、配信したイベントが属するテナント（テナントなしのイベントは `tenant` が `NULL`、`is_other` が `FALSE`）の `delivered_event_count` に数える。
* テナント ID を指定しない横断 `Query` は、Shard 0 の `tenant` が `NULL`、`is_other` が `FALSE` の行に、`query_count` をリクエスト全体で 1 回、`execution_time_us` と `scan_bytes` を実行したすべてのシャードの合計で数える。システムビューを読むために入口ノードが他のノードへ送る内部の転送は、`query_count` に数えない。

### テナントの統計の区切りと上限

* 区切りは 10 分で、UTC の時刻に合わせる。進行中の区切りも返す。最も新しい区切りの開始時刻より保持期間（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超えて古い区切りは返さず、消す。
* 1 つの Data Shard が 1 つの区切りで個別に記録するテナントの数には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限に達した後にそのシャードのその区切りで初めて現れたテナントの操作は、「その他」の行（`tenant` が `NULL`、`is_other` が `TRUE`）にまとめる。すでにその区切りで記録されているテナントの操作は、引き続きそのテナントの行に足し合わせる。
* 保持する期間と、1 シャードあたりの容量には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。容量の上限を超えたシャードでは、期間に満たなくても、古い区切りからその区切りのすべての行をまとめて消す。
* 上限の判定と容量による古い区切りの消去はシャードごとに行う。そのため、区切りの途中でシャードの分割や `UNPIN TENANT` が起きた場合は同じテナントのその区切りの一部が「その他」の行と個別の行に分かれることがあり、一部のシャードだけが容量の上限に達した場合は古い区切りに他のシャードの行だけが残ることがある。

### テナントの統計の保存と消去

* 集計は、Shared Shard・Shard 0・各 Data Shard のリーダーが 1 分ごとに確定エントリとして保存する。フォロワーまたは Read-only Learner で実行した単一シャード `Query` の集計は、実行したノードだけが数えて担当シャードのリーダーへ送って合算する（プロキシとして転送しただけの入口ノードは数えない）。
* シャードの分割や `PIN TENANT`・`UNPIN TENANT` でテナントが別のシャードへ移るときは、移動元のリーダーが未保存の集計を保存してから切り替え、保存済みのそのテナントの統計行も一緒に移動先シャードへ移し、切替後に移動元シャードから範囲の削除で消す（分割前のシャードの「その他」の行は、分割後の下位バケット区間のシャードだけが引き継ぐ）。読み取り時は、入口ノードが 1 つの `ShardMap` の `epoch` に基づき、Shared Shard と Shard 0 のテナントなしの行、各 Data Shard がその `epoch` で担当するテナントの行（保存済みとリーダーの未保存分）、および全 Data Shard の「その他」の行を区切りごとに足し合わせた行を返す。そのため、移動元の範囲の削除が完了する前でも二重に数えられず、専用シャードを `UNPIN TENANT` で廃止しても Shard 0 に記録した横断 `Query` の統計は失われない。
* リーダーのプロセス、または `Query` を実行したフォロワー／Read-only Learner がリーダーへ送る前に突然止まった場合（リーダーへ届かない間にリーダーが替わった場合を含む）は、まだ保存していない最大 1 分ぶんが失われる。
* `DISK_FULL` で書き込みを断っている間の振る舞いは、[保存](#保存)と同じである。
* `PURGE TENANT` は、そのテナントの保存済みのすべての区切りの行と、進行中の未保存の集計を、そのコミットで範囲の削除により消す（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。消した行は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)の上限の対象になる。過去に「その他」の行へ合算されていた数値は、テナント ID を持たないため変わらない。

## ノードの指標の履歴

### `system.node_metrics`

クラスタの各ノードの資源と稼働量の推移を、固定幅の時間の区切りごとに返す。外部の時系列データベースを置かない環境で、運用者と [`osmia ui`](cli.ja.md#osmia-ui) が過去の推移を調べるためのビューである。

このビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。

* 高可用性構成では、入口ノードがクラスタ内の全ノードへ並列に問い合わせて集約して返す。応答しないノードの行は含めず、応答したノードの行だけを返す（どのノードが応答していないかは [`system.cluster`](#systemcluster) の `healthy` で分かる）。
* 列は次のとおりである（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
  * `node_id`（`STRING`）：ノードの ID（[`system.cluster`](#systemcluster) の `node_id` と同じ値）。
  * `resolution`（`STRING`）：区切りの幅。`'1m'`（1 分）または `'10m'`（10 分）。
  * `period_start`（`TIMESTAMP`）：区切りの開始時刻。
  * `cpu_seconds`（`Nullable(FLOAT64)`）：区切りの中でプロセスが使った CPU 時間（秒）。Linux で返し、他の OS では `NULL`（[監視指標](operations.ja.md#監視指標)）。
  * `resident_memory_bytes`（`Nullable(UINT64)`）：区切りの中のプロセスの常駐メモリの最大値（バイト）。Linux で返し、他の OS では `NULL`。
  * `memory_limit_bytes`（`Nullable(UINT64)`）：Go のランタイムのメモリの上限（バイト）。上限がない場合は `NULL`（[メモリの上限](operations.ja.md#メモリの上限)）。
  * `disk_free_bytes`（`Nullable(UINT64)`）：区切りの中のデータディレクトリの空き容量の最小値（バイト）。`--in-memory` では `NULL`。
  * `disk_write_stop_bytes`（`UINT64`）：書き込みを断る空き容量の閾値（バイト）。
  * `rpc_ok_count`（`UINT64`）：区切りの中で `OK` で終わった RPC の数。
  * `rpc_error_count`（`UINT64`）：区切りの中で `OK` 以外で終わった RPC の数。
  * `tx_commit_count`（`UINT64`）：このノードがリーダーを務めるシャードで、区切りの中でコミットしたトランザクションの数。
  * `tx_conflict_count`（`UINT64`）：このノードがリーダーを務めるシャードで、区切りの中で検出した競合の数（一括トランザクションの自動やり直しを含む）。
  * `commitlog_fsync_max_us`（`UINT64`）：区切りの中のノード共有 CommitLog の 1 回の `fsync` の最大時間（マイクロ秒。`fsync` がなかった区切りと `--in-memory` では `0`）。
  * `storage_write_stall_us`（`UINT64`）：区切りの中で KV Store と Columnar Store の書き込みがフラッシュや併合を待った時間の合計（マイクロ秒）。
  * `backup_pending_wal_bytes`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の未送信 WAL の合計の最大値（バイト）。
  * `backup_lag`（`Nullable(INTERVAL)`）：このノードがリーダーを務めるシャードの、区切りの中のバックアップ送信遅延の最大値。バックアップを設定していない場合は `NULL`。
  * `consumer_lag_count`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の Consumer の未処理イベント数の合計の最大値。
  * `dead_letter_count`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の DLQ イベント数の合計の最大値。

```sql
-- 直近 24 時間のクラスタ全体のコミット数・競合数と、ノード間の最小ディスク空き容量
SELECT period_start,
       sum(tx_commit_count),
       sum(tx_conflict_count),
       min(disk_free_bytes)
FROM system.node_metrics
WHERE resolution = '1m' AND period_start >= NOW() - INTERVAL '24 hours'
GROUP BY period_start
ORDER BY period_start ASC;
```

### 区切りと数え方

* 区切りは UTC の時刻に合わせる。`'1m'` は直近 24 時間（最大 1,440 区切り）、`'10m'` は直近 14 日（最大 2,016 区切り）を保持する。進行中の区切りも返す。最も新しい区切りの開始時刻より保持期間を超えて古い区切りは消す。区切りの数の上限が固定であるため、メモリとファイルの大きさは入力やデータの量とともに増えない。
* 増え続ける量（`cpu_seconds`、`rpc_ok_count`、`rpc_error_count`、`tx_commit_count`、`tx_conflict_count`、`storage_write_stall_us`）は、区切りごとの増分を記録する。区切りの途中で再起動した場合は、保存済みの同じ区切りの値に足し合わせる。
* 時点の量（`resident_memory_bytes`、`memory_limit_bytes`、`disk_free_bytes`、`disk_write_stop_bytes`、`backup_pending_wal_bytes`、`backup_lag`、`consumer_lag_count`、`dead_letter_count`）は、`'1m'` の区切りが終わる時点で測る。進行中の `'1m'` の区切りでは、読み取った時点の今の値を返す。`'10m'` の区切りは、そこに含まれる `'1m'` の区切りの値（進行中の `'1m'` を含む）を集約する（`disk_free_bytes` は最小値、それ以外は最大値）。
* シャードに関わる量（`tx_commit_count`、`tx_conflict_count`、`backup_pending_wal_bytes`、`backup_lag`、`consumer_lag_count`、`dead_letter_count`）は、その時点でこのノードがリーダーを務めるシャードの分だけを数える。高可用性構成で全ノードの行を足し合わせたときに、レプリカ間で重複しないようにするためである（[監視指標](operations.ja.md#監視指標)）。
* `system.node_metrics` だけを読む内部の転送は、`rpc_ok_count` と `rpc_error_count` に数えない。

### 指標の履歴の保存

* 各ノードは、自分の履歴をデータディレクトリの中のノード固有のファイルに保つ。Journal、チェックポイント、状態の要約、バックアップ（`--backup-url`）には含めない。`osmia restore` で復元した DB は、空の履歴から始まる。
* 1 分の区切りが終わるごと、および 1 回目の `SIGTERM` または `SIGINT` で終了するとき（WAL を書き切った後）に、一時ファイルへ書いて `fsync` し、名前を変えてディレクトリを `fsync` して保存する（[起動と設定](operations.ja.md#起動と設定)、[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。起動のときに残っていた一時ファイルは消す。
* `--in-memory` で起動した場合は、ファイルを書かず、メモリにだけ保つ（[開発とテスト](operations.ja.md#開発とテスト)）。
* プロセスが突然止まった場合（2 回目の `SIGTERM` / `SIGINT` を含む）は、まだ保存していない最大 1 分ぶんが失われる。
* `DISK_FULL` で書き込みを断っている間は、ファイルを更新しない（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。メモリ上では更新を続け、空き容量が戻った後の次の保存でまとめて書き出す。
* ファイルの形式は、後から項目を足しても古いバイナリが読み飛ばせる前方互換な形式とし、チェックサムを付ける。書き込み・`fsync` の失敗と時間切れ、および保存済みファイルのチェックサム不一致・読み取り I/O エラーは、確定済みのデータと同じくプロセスを止める（[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)）。

## 認証・権限

以下のビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。

### `system.tokens`

DB が発行したトークンごとに 1 行を返す（[DB が発行するトークン](security.ja.md#db-が発行するトークン)）。トークンの値自体は表示しない。


### `system.token_issuers`

登録済みの外部 JWT 発行元ごとに 1 行を返す（[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)。固定のテナント型 `tenant_type` とクレーム名 `tenant_type_claim` の列を実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。


### `system.roles`

ロールごとに 1 行を返す（[権限](security.ja.md#権限)）。


### `system.grants`

`GRANT` で与えた権限ごとに 1 行を返す（[権限](security.ja.md#権限)。`ON TENANT TYPE <型名>` で付与した権限は `object_type = 'TENANT_TYPE'`、`object_schema` と `object_name` にそのテナント型の名前空間と型名を入れて返す）。


* 1 つの `GRANT` に複数の権限を書いた場合は、権限ごとに 1 行になる。
* 組み込みのロールが持つ権限は、このビューに現れない。内容は[組み込みのロール](security.ja.md#組み込みのロール)にある。
* ロールに含めた別のロール（`GRANT <ロール> TO <ロール>`）は、このビューに現れない。[`system.roles`](#systemroles) に現れる。
* ロールが実際に使える権限は、そのロールの行と、`system.roles` の `inherited_roles` にあるロールの行を、合わせたものである。
