# システムビュー

システムビューは、予約された読み取り専用の名前空間 `system` に配置する仮想テーブルである。標準の `SELECT` クエリで参照でき、主要な監視指標は `/metrics`（Prometheus 形式）からも取得できる（[監視指標](operations.ja.md#監視指標)）。

* `system` 名前空間はシステムが予約しており、オブジェクトの作成・変更・削除や `DROP SCHEMA system` はできない（[オブジェクトと名前空間](objects.ja.md#インスタンスと名前空間)）。
* Meta Shard の静的なカタログ定義ビュー（`system.tables`、`system.streams`、`system.queues`、`system.consumers`、`system.schedules`、`system.token_issuers` など）と、データシャードや各ノードの稼働状態を集約する `system.*_stats` ビュー、およびテナント別の `system.*_tenants` ビューを構造的に分離する。これにより、定義の取得がデータシャードや他ノードへのファンアウトを起こさず、かつ全体集計とテナント別の `SUM()` 二重計上を防ぐ。
* 各ビューの実行モード（モード ① `tenant` 指定、モード ② `tenant` 省略通常 SQL、モード ③ `CROSS TENANT <query>`。なお `system.*` ビューを参照するクエリへの `EXCLUDING FENCED` 指定はすべて `INVALID_REQUEST`）と送れる RPC（単一シャードの読み取り専用スナップショットでも読める `system.auto_increments` のモード ①・② を除き、すべて読み取り専用の `Query` RPC 専用であり、書き込みトランザクションからはすべての `system.*` が `INVALID_REQUEST`）は[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)に、必要な権限（`TN-3` による全か無かの静的判定）は[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)にある。
* 各ビューの列の定義は [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) にある。

## サーバー・クラスタ

### `system.server`

常に 1 行を返す。


* `tzdata_version` のタイムゾーンの規則と、`unicode_version` の Unicode のデータは、[組み込みのデータ](operations.ja.md#組み込みのデータ)にある。
* `disk_space_low` の見込みは、[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)にある。
* `--in-memory` での起動は、[開発とテスト](operations.ja.md#開発とテスト)にある。
* `memory_limit_bytes` の上限は、[メモリの上限](operations.ja.md#メモリの上限)にある。
* インスタンス全体のバックグラウンド静止状態は `background_paused`（`BOOL`。[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)）で、Outbox 配送の一時停止状態は `outbox_paused`（`BOOL`。[Outbox の一時停止と手動破棄](streams.ja.md#outbox-の一時停止と手動破棄)）で返す。
* インスタンスの DB の ID は `database_id`（`UUID`）で、いまの歴史の番号と ID は `history_number`（`UINT64`）・`history_id`（`UUID`）（[歴史](operations.ja.md#歴史)）で、バックアップの遅れ・恒久停止理由・現在戻せる時刻の範囲は `backup_lag`・`backup_halt_reason`（`'HISTORY_CONFLICT'`、`'DESTINATION_MISSING'`、`'DESTINATION_IN_USE'`、または正常・再試行中・未設定の `NULL`）・`backup_restorable_from`・`backup_restorable_to`（[バックアップと復元](operations.ja.md#バックアップと復元)）で返す。

### `system.cluster`

クラスタの各ノードにつき 1 行を返す。単一ノード構成では自ノードの 1 行を返す（[高可用性構成](high-availability.ja.md)）。


* 各ノードの `disk_free_bytes` は、[ディスクの空き](high-availability.ja.md#ディスクの空き)にある。

### `system.shards`

クラスタ内の 3 種類のシャード（`shard_kind = 'META'` の `'meta'`、`shard_kind = 'GLOBAL'` の `'global'`、および `shard_kind = 'TENANT'` の各 Tenant Shard `'shard_1'`, `'shard_2'`, ...）の配置ごとに 1 行を返す（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。

* `pinned_tenant_type`（`Nullable(STRING)`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `pinned_tenant` は、専用シャードを持つテナントの型と ID を示す（閲覧権限は[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)に従う）。


### `system.settings`

答えたノードの、有効なサーバーの設定項目ごとに 1 行を返す（[起動と設定](operations.ja.md#起動と設定)）。高可用性構成では、リクエストを受け付けた入口ノードの設定を返す。


* `--admin-token` は、含めない。秘密の値だからである（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。

## テーブル・スキーマ

### `system.schemas`

名前空間ごとに 1 行を返す。`public` と `system` も含む。

### `system.migrations`

Meta Shard のカタログに記録されたマイグレーションの版ごとに 1 行を返す（[記録](migrations.ja.md#記録)）。

* 列は、`version`（`UINT64`）、`name`（`STRING`）、`checksum`（`STRING`）、`state`（`STRING`：`'APPLYING'`、`'APPLIED'`、`'RUNNING'`、`'PAUSED'`、`'FAILED'`、`'KILLED'`）、`attempt`（`UINT64`）、`applied_at`（`TIMESTAMP`）、`job_id`（`Nullable(UUID)`）である（スキーマカタログ定義ビュー。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.types`

名目型（[テナント型](types.ja.md#テナント型)を含む）ごとに 1 行を返す（[名目型](types.ja.md#名目型)）。

* 列は、`schema_name`（`STRING`）、`type_name`（`STRING`）、`base_type`（`STRING`）、`is_tenant`（`BOOL`、`CREATE TENANT TYPE` で定義された型なら `TRUE`）である（`is_tenant` は実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.tables`

Meta Shard のカタログに定義されたテーブルごとに 1 行を返す（データシャードへの問い合わせを行わない静的な定義ビューである。行数と容量の稼働集計は [`system.table_stats`](#systemtable_stats) で返し、実装する Milestone で旧 `table_kind`・`time_index_column`・`ttl_interval`・`row_count`・`size_bytes`・`is_shared`・`tenant_column` を [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) から除く）。

* 列は、`schema_name`（`STRING`）、`table_name`（`STRING`）、`scope`（`STRING`：`'TENANT'`、`'GLOBAL'`、または `'SHARED'`）、`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、`scope = 'TENANT'` 以外では `NULL`）、`tenant_key_column`（`Nullable(STRING)`、`scope = 'TENANT'` 以外では `NULL`）、および行の `TTL` の式 `ttl`（`Nullable(STRING)`、未設定では `NULL`）である。

### `system.table_stats`

テーブルごとの全体稼働集計（行数と容量）を 1 行ずつ返す（クラスタ・全体稼働ビュー。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`table_name`（`STRING`）、`scope`（`STRING`：`'TENANT'`、`'GLOBAL'`、または `'SHARED'`）、`row_count`（`UINT64`：推定行数）、`size_bytes`（`UINT64`：テーブル本体と索引の合計バイト数。`scope = 'TENANT'` では全 Tenant Shard の合計、`scope` が `'GLOBAL'` または `'SHARED'` では Global Shard の値）である。

### `system.table_tenants`

`TENANT KEY` を宣言したテーブルとテナントの組ごとに 1 行を返す（テナント別パーティションビュー：モード ① の `tenant = (T, id)` 指定、またはモード ③ の `CROSS TENANT <query>` で読む）。テナントは非 `NULL` の `tenant_type`（`STRING`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `tenant`（`STRING`）で表す。

### `system.tenant_fences`

[`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって現在遮断されているテナントごとに 1 行を返す。秘密の `fence_token` の値やハッシュは表示せず、現在の遮断世代を一意に識別する公開 `fence_id` を返す。

* 列は、`tenant_type`（`STRING`、`<schema>.<type>`）、`tenant`（`STRING`）、`fence_id`（`UUID`：現在の遮断世代の公開 ID。`FENCE TENANT REPLACE <式>` の照合値および `TENANT_FENCED` の `metadata.fenceId` と一致する）、`fenced_at`（`TIMESTAMP`）、`token_name`（`Nullable(STRING)`）、`token_issuer_name`（`Nullable(STRING)`）、`subject`（`Nullable(STRING)`）である（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
* テナント横断専用運用ビューであり、`tenant` を省略した `Query` RPC の `CROSS TENANT <query>` でのみ参照できる（Fence 中のテナントがあっても `TENANT_FENCED` にはならず全行を返す。`EXCLUDING FENCED` を付けた場合は他の `system.*` ビューと同じく `INVALID_REQUEST` とする。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。


### `system.columns`

テーブル・Stream・Queue に宣言された列ごとに 1 行を返す（Stream と Queue の `_` で始まるイベントシステム列は含めない）。

* 列は、`schema_name`（`STRING`）、`object_type`（`STRING`：`'TABLE'`、`'STREAM'`、または `'QUEUE'`）、`object_name`（`STRING`）、`column_name`（`STRING`）、`ordinal_position`（`UINT64`、定義順で `1` から始まる番号）、`data_type`（`STRING`。名目型を使う列では `<schema>.<type>`、`Nullable(<schema>.<type>)`、`Array(<schema>.<type>)` などの形で返す。[名目型](types.ja.md#名目型)）、`is_nullable`（`BOOL`）、`default_expr`（`Nullable(STRING)`）、`generated_expr`（`Nullable(STRING)`）、`auto_increment`（`BOOL`：テーブルの `AUTO_INCREMENT` 列のみ `TRUE`、それ以外は `FALSE`）である（旧 `table_name` の廃止と `object_type`・`object_name`・`is_nullable` の追加は、実装する各 Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

### `system.auto_increments`

[自動採番](tables.ja.md#自動採番)（`AUTO_INCREMENT`）を宣言した列について、カウンタが `1` 以上に進んでいる組ごとに 1 行を返す（非テナントテーブルでは `tenant` は `NULL` となり、まだ一度も採番していない組の行は返さない）。

* 列は、`schema_name`（`STRING`）、`table_name`（`STRING`）、`column_name`（`STRING`）、`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、非テナントテーブルでは `NULL`）、`tenant`（`Nullable(STRING)`）、`last_value`（`UINT64`）である（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
* デュアルパーティション状態ビューであり、モード ①（`tenant = (T, id)` 指定）では担当 Tenant Shard 上のそのテナントの採番カウンタだけを、モード ②（`tenant` 省略・通常 SQL）では Global Shard 上の非テナントテーブル（`GLOBAL` および `SHARED`）の採番カウンタ（`tenant_type IS NULL` かつ `tenant IS NULL`）だけを、モード ③（`Query` RPC の `CROSS TENANT <query>`。`EXCLUDING FENCED` 指定は `INVALID_REQUEST`）では Global Shard と全 Tenant Shard（遮断中テナントを含む）を合わせた全行を返す。モード ① とモード ② に限り、[`osmia export`](cli.ja.md#osmia-export-と-osmia-import) などがテーブル行と同一の単一シャードスナップショット上で読めるよう `Query` RPC に加えて `read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)（`ExecuteTx` および `Transaction`）の中からも参照できる（書き込みトランザクションでは OCC 追跡外の読み取りによる `TX-3` 違反を防ぐため `INVALID_REQUEST` とし、テーブルごとの暗黙の行絞り込みは行わない。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。


### `system.indexes`

テーブルに宣言された単一列のセカンダリ索引（`INDEX (<列>)`）ごとに 1 行を返す。索引は名前を持たず、`(schema_name, object_type, object_name, column_name)` で一意に識別する。

* 列は、`schema_name`（`STRING`）、`object_type`（`STRING`：`'TABLE'`）、`object_name`（`STRING`）、`column_name`（`STRING`：索引が張られた列の名前）、`multi_valued`（`BOOL`：`Array(T)` の列に対する索引かどうか）、`key_encoding_version`（`UINT64`：[キーの符号化の版](architecture.ja.md#キーの符号化の版)）である（旧 `table_name`・`is_explicit`・`is_link_auto` の廃止、`object_type`・`object_name` の追加、および `key_encoding_version` を `NULL` にしないことは、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

### `system.links`

> **移行注記：** `system.links` は Milestone 57 の並存期間中のみ維持し（`EVENT` と `TASK` は `LINK` を持たないため行を返さない）、`LINK` を撤去する Milestone 58 で廃止して [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) の `retired` に移す。`FOREIGN KEY` 制約は下の [`system.constraints`](#systemconstraints) に統合する。

テーブル・Stream・Queue に宣言されたリンク（既定の `LINK` および `LINK ... ENFORCED`）ごとに 1 行を返す（[リンク](tables.ja.md#リンク)）。

* 列は、`schema_name`（`STRING`）、`object_type`（`STRING`：`'TABLE'`、`'STREAM'`、または `'QUEUE'`）、`object_name`（`STRING`：リンク元のテーブル・Stream・Queue の名前）、`link_name`（`STRING`）、`column_names`（`Array(STRING)`）、`target_schema`（`STRING`）、`target_name`（`STRING`：対象のテーブルの名前）、`is_enforced`（`BOOL`：`LINK ... ENFORCED` なら `TRUE`、既定の非強制 `LINK` なら `FALSE`）、`target_column_names`（`Array(STRING)`：リンクが指す対象のテーブルのキー（主キーまたはユニーク制約）の列。`column_names` の順に対応する）である（旧 `table_name` の廃止と `object_type`・`object_name`・`is_enforced` の追加は、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

### `system.constraints`

テーブル・[`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)・Stream・Queue の制約（主キー・ユニーク制約・`CHECK` 制約、および Milestone 57 で加わるテーブルの[外部キー制約 `FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)）ごとに 1 行を返す。

* 列は、`schema_name`（`STRING`）、`object_type`（`STRING`：`'TABLE'`、`'EVENT'`、`'TASK'`、`'STREAM'`、または `'QUEUE'`。`'FOREIGN_KEY'` は `'TABLE'` のみ）、`object_name`（`STRING`）、`constraint_name`（`STRING`）、`constraint_type`（`STRING`：`'PRIMARY_KEY'`、`'UNIQUE'`、`'CHECK'`、または Milestone 57 で追加する `'FOREIGN_KEY'`）、`column_names`（`Array(STRING)`：`'PRIMARY_KEY'`・`'UNIQUE'`・`'FOREIGN_KEY'` では参照元テーブルの構成列の定義順の配列、`'CHECK'` では空配列 `[]`）、`check_expr`（`Nullable(STRING)`：`'CHECK'` では条件式、`'PRIMARY_KEY'`・`'UNIQUE'`・`'FOREIGN_KEY'` では `NULL`）、`key_encoding_version`（`Nullable(UINT64)`：`'PRIMARY_KEY'` と `'UNIQUE'` の[キーの符号化の版](architecture.ja.md#キーの符号化の版)、`'CHECK'` と `'FOREIGN_KEY'` では `NULL`）、ならびに Milestone 57 で追加する `target_schema`（`Nullable(STRING)`：`'FOREIGN_KEY'` では参照先テーブルのスキーマ名、それ以外では `NULL`）、`target_name`（`Nullable(STRING)`：`'FOREIGN_KEY'` では参照先テーブル名、それ以外では `NULL`）、`target_column_names`（`Array(STRING)`：`'FOREIGN_KEY'` では `column_names` と 1 対 1 に対応する参照先テーブルの列名配列で、`REFERENCES <table>` の対象列省略時も解決済みの親 `PRIMARY KEY` 列名を展開格納する。`'FOREIGN_KEY'` 以外では非 `Nullable` コレクション規約に従い空配列 `[]`）である（実装する各 Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

* [`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) を実装する各 Milestone 以降、`system.columns` と `system.constraints` は `object_type` が `'EVENT'`・`'TASK'` の行も返し、`system.indexes` と `system.auto_increments` は `TASK` の行も返す（`system.auto_increments` では `table_name` に `TASK` の名前が入る。`EVENT` と `TASK` は `LINK` を持たないため `system.links` に行を持たない）。

## EVENT・TASK・Stream・Queue・Consumer・Schedule

### `system.events`

Meta Shard のカタログに定義された [`EVENT`](events.ja.md) ごとに 1 行を返す（データシャードへの問い合わせを行わない静的な定義ビューである。稼働集計は [`system.event_stats`](#systemevent_stats) で返し、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`event_name`（`STRING`）、`scope`（`STRING`：`'TENANT'` または `'GLOBAL'`）、`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、グローバル `EVENT` では `NULL`）、`tenant_key_column`（`Nullable(STRING)`、グローバル `EVENT` では `NULL`）、`max_age`（`Nullable(INTERVAL)`）、`max_bytes`（`Nullable(UINT64)`）、`max_bytes_per_tenant`（`Nullable(UINT64)`）である。

### `system.event_stats`

[`EVENT`](events.ja.md) ごとの全体稼働集計を 1 行ずつ返す（クラスタ・全体稼働ビュー。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`event_name`（`STRING`）、`scope`（`STRING`：`'TENANT'` または `'GLOBAL'`）、`event_count`（`UINT64`）、`size_bytes`（`UINT64`）、`utilization_pct`（`Nullable(FLOAT64)`：`max_bytes` に対する使用率で、上限なしなら `NULL`）である。

### `system.event_tenants`

`TENANT KEY` を宣言した [`EVENT`](events.ja.md) とテナントの組ごとに 1 行を返す（テナント別パーティションビュー：モード ① の `tenant = (T, id)` 指定、またはモード ③ の `CROSS TENANT <query>` で読む。グローバル `EVENT` の全体集計は [`system.event_stats`](#systemevent_stats) で返すため `tenant IS NULL` の行は持たず、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`event_name`（`STRING`）、`tenant_type`（`STRING`、`<schema>.<type>`）、`tenant`（`STRING`）、`event_count`（`UINT64`）、`size_bytes`（`UINT64`）、`utilization_pct`（`Nullable(FLOAT64)`：`max_bytes_per_tenant` に対する使用率で、上限なしなら `NULL`）である。

### `system.tasks`

Meta Shard のカタログに定義された [`TASK`](tasks.ja.md) ごとに 1 行を返す（データシャードへの問い合わせを行わない静的な定義ビューである。一時停止状態、各枠の稼働集計、写しや発火の進行状況は [`system.task_stats`](#systemtask_stats) および [`system.task_tenants`](#systemtask_tenants) で返し、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* `schema_name`、`task_name`、`scope`（`'TENANT'` または `'GLOBAL'`）、`tenant_type`、`tenant_key_column`、投入経路と上流対象・配り方（`ON EVENT`・`ON TABLE ... SCHEDULE`・`ON SCHEDULE`・`DELIVER AT`・`ORDERING KEY`・`DELIVERING KEY`）、`cancel_if_absent`（`Array(STRING)`：未指定時は空配列 `[]`、指定時は [`CANCEL IF ABSENT`](tasks.ja.md#親がないときcancel-if-absent) の `_last_error` と同一の共通フォーマッタによる正規化文字列 `'@<schema>.<table><<k1>, ...>(<col1>, ...)'` を宣言順で格納）、および [`CREATE TASK`](tasks.ja.md#create-task) の `SET` 設定項目と 1 対 1 に対応する設定列を持つ（作成時専用の `START AT` は列を持たない）。

### `system.task_stats`

[`TASK`](tasks.ja.md) ごとの一時停止状態と全体稼働集計を 1 行ずつ返す（クラスタ・全体稼働ビュー。個別の行の明細は対象の `SELECT` 権限で守られた `FROM <task>` で参照し、列の定義は実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 一時停止状態（`'ACTIVE'` / `'PAUSED'`、`paused_at`）、各 `_state` および貸出中（元の期限切れ待ち件数を含む）の件数、稼働枠・失敗保護枠・終結履歴枠の保持バイト数と使用率（失敗保護枠は `100%` 超を含む）、進行停止理由 `blocked_reason`（`'FAILED_FULL'`・`'BUFFER_FULL'`・`'DISK_FULL'` 等）、最も古い待機・`'FAILED'`・`'DEAD'` の経過時間、止まっている `ORDERING KEY` の数、探り配信中の範囲の数、定期発火・写しの `skipped_count` と直近のスキップ理由（`'MISSED'`・`'STILL_RUNNING'`・`'TOO_LARGE'`）、`ON EVENT` 写しの遅れと理由別欠け件数・範囲、および `ON SCHEDULE` の次回予定時刻 `next_at` を返す。

### `system.task_tenants`

`TENANT KEY` を宣言した [`TASK`](tasks.ja.md) とテナントの組ごとに 1 行を返す（テナント別パーティションビュー：モード ① の `tenant = (T, id)` 指定、またはモード ③ の `CROSS TENANT <query>` で読む。グローバル `TASK` の全体集計は [`system.task_stats`](#systemtask_stats) で返すため `tenant IS NULL` の行は持たず、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* `schema_name`、`task_name`、`tenant_type`、`tenant` ごとに、状態別件数、元の期限切れ待ち件数、稼働枠・失敗保護枠のテナント別保持バイト数と使用率、`blocked_reason`、最も古い待機・`'FAILED'`・`'DEAD'` の経過時間、止まっている `ORDERING KEY` の数、探り配信中の範囲の数、`skipped_count`、および `ON EVENT` 写しの遅れと理由別（`max_age` 期限切れと `TRUNCATE EVENT`）の欠け件数・`_seq` 範囲を返す（[設定と容量](tasks.ja.md#設定と容量)、[`ON EVENT` の写し方](tasks.ja.md#on-event-の写し方)）。

### `system.streams`

Meta Shard のカタログに定義された Stream ごとに 1 行を返す（データシャードへの問い合わせを行わない静的な定義ビューである。稼働集計は [`system.stream_stats`](#systemstream_stats) で返し、実装する Milestone で旧 `retention`・`cron*`・`event_count`・`size_bytes`・`utilization_pct`・`unmatched_*`・`scheduled_event_count`・`next_scheduled_at` を [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) から除く）。

* 列は、`schema_name`（`STRING`）、`stream_name`（`STRING`）、`scope`（`STRING`：`'TENANT'` または `'GLOBAL'`）、`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`、グローバル Stream では `NULL`）、`tenant_key_column`（`Nullable(STRING)`、グローバル Stream では `NULL`）、`max_age`（`Nullable(INTERVAL)`）、`max_bytes`（`Nullable(UINT64)`）、`max_bytes_per_tenant`（`Nullable(UINT64)`）、`on_full`（`STRING`：`'REJECT'` または `'DROP_OLDEST'`）である。

### `system.stream_stats`

Stream ごとの全体稼働集計を 1 行ずつ返す（クラスタ・全体稼働ビュー。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`stream_name`（`STRING`）、`scope`（`STRING`：`'TENANT'` または `'GLOBAL'`）、`event_count`（`UINT64`）、`size_bytes`（`UINT64`）、`utilization_pct`（`Nullable(FLOAT64)`）、`scheduled_event_count`（`UINT64`：保持している未可視の時刻指定イベントの件数）、`next_scheduled_at`（`Nullable(TIMESTAMP)`：そのうち最も早く可視になる時刻、予約がなければ `NULL`。[時刻指定のイベント](streams.ja.md#時刻指定のイベント)）である。

### `system.stream_tenants`

`TENANT KEY` を宣言した Stream とテナントの組ごとに 1 行を返す（テナント別パーティションビュー：モード ① の `tenant = (T, id)` 指定、またはモード ③ の `CROSS TENANT <query>` で読む）。グローバル Stream の全体集計は [`system.stream_stats`](#systemstream_stats) で返すため、このビューは `tenant IS NULL` の行を持たず、非 `NULL` の `tenant_type`（`STRING`、`<schema>.<type>`）と `tenant`（`STRING`）を持つ（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

* `scheduled_event_count` と `next_scheduled_at` は、その Stream とテナントの組に属する未可視イベントの件数と、次に可視になる時刻である。

### `system.queues`

Meta Shard のカタログに定義された Queue ごとに 1 行を返す（[`CREATE QUEUE`](queues.ja.md#create-queue)。静的な定義ビューであり、一時停止状態と稼働集計は [`system.queue_stats`](#systemqueue_stats) で返す）。

* 列は、`schema_name`（`STRING`）、`queue_name`（`STRING`）、`scope`（`STRING`：`'TENANT'` または `'GLOBAL'`）、`tenant_type`（`Nullable(STRING)`）、`tenant_key_column`（`Nullable(STRING)`）、および設定列（`max_bytes` `Nullable(UINT64)`、`max_bytes_per_tenant` `Nullable(UINT64)`、`max_delivering_per_tenant` `Nullable(UINT64)`、`max_delivering` `Nullable(UINT64)`、`ack_wait` `INTERVAL`、`max_deliver` `UINT64`、`max_defer` `UINT64`、`retry_delay_min` `INTERVAL`、`retry_delay_max` `INTERVAL`、`dead_letter_max_age` `Nullable(INTERVAL)`、`dead_letter_max_bytes` `Nullable(UINT64)`、`dead_letter_max_bytes_per_tenant` `Nullable(UINT64)`）である。

### `system.queue_stats`

Queue ごとの一時停止状態と全体稼働集計を 1 行ずつ返す（クラスタ・全体稼働ビュー。バッファ保持に関わる列は [`system.stream_stats`](#systemstream_stats) と、配信・DLQ に関わる列は [`system.consumer_stats`](#systemconsumer_stats) と 1 対 1 で一致する。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`queue_name`（`STRING`）、`scope`（`STRING`：`'TENANT'` または `'GLOBAL'`）、`state`（`STRING`：`'ACTIVE'` または `'PAUSED'`。[一時停止](queues.ja.md#一時停止)）、`paused_at`（`Nullable(TIMESTAMP)`）、`worker_count`（`UINT64`）、`pending_count`（`UINT64`）、`inflight_count`（`UINT64`：処理中合計 `delivering_count + retry_waiting_count + deferred_count`）、`delivering_count`（`UINT64`：現在配信中の件数）、`retry_waiting_count`（`UINT64`：再配信待ちの件数）、`deferred_count`（`UINT64`：`DEFER` 先送り待ちの件数）、`size_bytes`（`UINT64`）、`utilization_pct`（`Nullable(FLOAT64)`：`max_bytes` に対する使用率 `0..100` で上限なしなら `NULL`）、`oldest_pending_age`（`Nullable(INTERVAL)`）、`blocked_ordering_key_count`（`UINT64`）、`scheduled_event_count`（`UINT64`）、`next_scheduled_at`（`Nullable(TIMESTAMP)`）、`dead_letter_count`（`UINT64`）、`dead_letter_size_bytes`（`UINT64`）、`dead_letter_held_bytes`（`UINT64`：DLQ の容量の上限が数える容量。[DLQ](consumers.ja.md#dlq)）、`dead_letter_dropped_count`（`UINT64`：`dead_letter_max_age`、`dead_letter_max_bytes_per_tenant`、または `dead_letter_max_bytes` により DLQ から自動削除された累計件数）である。

### `system.queue_tenants`

`TENANT KEY` を宣言した Queue とテナントの組ごとに 1 行を返す（テナント別パーティションビュー：モード ① の `tenant = (T, id)` 指定、またはモード ③ の `CROSS TENANT <query>` で読む）。グローバル Queue の全体集計は [`system.queue_stats`](#systemqueue_stats) で返すため `tenant IS NULL` の行は持たない。バッファ保持に関わる列は [`system.stream_tenants`](#systemstream_tenants) と、配信・DLQ に関わる列は [`system.consumer_tenants`](#systemconsumer_tenants) と 1 対 1 で一致する。

* 列は、`schema_name`（`STRING`）、`queue_name`（`STRING`）、`tenant_type`（`STRING`、`<schema>.<type>`）、`tenant`（`STRING`）、`pending_count`（`UINT64`）、`inflight_count`（`UINT64`）、`delivering_count`（`UINT64`）、`retry_waiting_count`（`UINT64`）、`deferred_count`（`UINT64`）、`size_bytes`（`UINT64`）、`utilization_pct`（`Nullable(FLOAT64)`：`max_bytes_per_tenant` に対する使用率 `0..100` で上限なしなら `NULL`）、`oldest_pending_age`（`Nullable(INTERVAL)`）、`blocked_ordering_key_count`（`UINT64`）、`scheduled_event_count`（`UINT64`）、`next_scheduled_at`（`Nullable(TIMESTAMP)`）、`dead_letter_count`（`UINT64`）、`dead_letter_size_bytes`（`UINT64`）、`dead_letter_held_bytes`（`UINT64`：DLQ の容量の上限がそのテナントについて数える容量）である。

### `system.consumers`

Meta Shard のカタログに定義された Consumer ごとに 1 行を返す（データシャードへの問い合わせを行わない静的な定義ビューである。一時停止状態と稼働集計は [`system.consumer_stats`](#systemconsumer_stats) で返し、実装する Milestone で旧稼働列と `state`・`paused_at`・`filter` を [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) から移す）。

* 設定項目の列は [`CREATE CONSUMER`](consumers.ja.md#create-consumer) の `SET` 設定リストと 1 対 1 に対応する（`filter` は持たず、`max_delivering_per_tenant` はグローバル Stream の Consumer では `NULL`、`max_delivering` は `TENANT KEY` Stream の Consumer では `NULL`、`max_defer` は `UINT64`、DLQ の容量上限は `dead_letter_max_bytes`・`dead_letter_max_bytes_per_tenant`（`Nullable(UINT64)`）で返す。作成時専用の `START AT` は列を持たない）。

### `system.consumer_stats`

Consumer ごとの一時停止状態と全体稼働集計を 1 行ずつ返す（クラスタ・全体稼働ビュー。個別の未決着・処理中イベントの明細は `system.*` には置かず、対象の `SELECT` 権限で守られた型付き読み取り面 [`unsettled_events(<consumer|queue>)`](consumers.ja.md#未決着イベントを読む) で参照する。旧 `lag_count`・`blocked_ordering_keys` および `system.inflight` は廃止し、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

* 列は、`schema_name`（`STRING`）、`consumer_name`（`STRING`）、`stream_schema`（`STRING`）、`stream_name`（`STRING`）、`state`（`STRING`：`'ACTIVE'` または `'PAUSED'`。[一時停止](consumers.ja.md#一時停止)）、`paused_at`（`Nullable(TIMESTAMP)`）、`worker_count`（`UINT64`）、`pending_count`（`UINT64`：`oldest_pending_age` が `NULL` のときは `0`）、`inflight_count`（`UINT64`）、`delivering_count`（`UINT64`）、`retry_waiting_count`（`UINT64`）、`deferred_count`（`UINT64`）、`oldest_pending_age`（`Nullable(INTERVAL)`）、`blocked_ordering_key_count`（`UINT64`）、`dropped_unconsumed_count`（`UINT64`）、`dead_letter_count`（`UINT64`）、`dead_letter_size_bytes`（`UINT64`：DLQ のイベントの容量）、`dead_letter_held_bytes`（`UINT64`：DLQ の容量の上限が数える容量。DLQ のイベントと、`REDRIVE` で戻されてまだ決着していないイベントの容量の合計。[DLQ](consumers.ja.md#dlq)）、`dead_letter_dropped_count`（`UINT64`）である。

### `system.consumer_tenants`

`TENANT KEY` を宣言した Stream を購読する Consumer とテナントの組ごとに 1 行を返す（テナント別パーティションビュー：モード ① の `tenant = (T, id)` 指定、またはモード ③ の `CROSS TENANT <query>` で読む）。グローバル Stream の Consumer の全体集計は [`system.consumer_stats`](#systemconsumer_stats) で返すため `tenant IS NULL` の行は持たず、非 `NULL` の `tenant_type`（`STRING`、`<schema>.<type>`）と `tenant`（`STRING`）を持ち、待機状態のイベント数と決着待ちの順序キー数 `pending_count`・`blocked_ordering_key_count`、`inflight_count` の状態別内訳 `delivering_count`・`retry_waiting_count`・`deferred_count`、および DLQ のテナント別件数とバイト数 `dead_letter_count`・`dead_letter_size_bytes` と DLQ の容量の上限がそのテナントについて数える容量 `dead_letter_held_bytes` を含む（旧 `lag_count` と `blocked_ordering_keys` は廃止し、実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

### `system.outbox`

[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) によって送信元シャードに保持されている未配送の Outbox イベントが 1 件以上ある送信元・宛先オブジェクト（Stream または Queue）・宛先テナントの組ごとに 1 行を返す（テナント横断専用運用ビューであり、`tenant` を省略した `Query` RPC の `CROSS TENANT <query>` でのみ全データシャードを横断して参照できる。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。

* 列は、`shard_id`（`STRING`：`'global'`、`'shard_1'` など）、`source_tenant_type`（`Nullable(STRING)`）、`source_tenant`（`Nullable(STRING)`）、`target_type`（`STRING`：`'STREAM'` または `'QUEUE'`）、`target_schema`（`STRING`）、`target_name`（`STRING`）、`target_tenant_type`（`Nullable(STRING)`）、`target_tenant`（`Nullable(STRING)`）、`pending_count`（`UINT64`）、`pending_bytes`（`UINT64`）、`oldest_emitted_at`（`TIMESTAMP`）、`last_error_reason`（`Nullable(STRING)`、直近の配送試行が一時待機となった理由。未失敗なら `NULL`）とする（Global Shard が送信元、もしくはグローバル Stream・グローバル Queue が宛先の場合は該当する `*_tenant_type` と `*_tenant` が `NULL`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.schedules`

Meta Shard のカタログに定義された Schedule ごとに 1 行を返す（[`CREATE SCHEDULE`](schedules.ja.md#create-schedule)。静的な定義ビューであり、一時停止状態、発火の進み具合、および稼働集計は [`system.schedule_stats`](#systemschedule_stats) で返す）。

* 列は、`schema_name`（`STRING`）、`schedule_name`（`STRING`）、および設定列（`cron` `STRING`、`time_zone` `STRING`、`max_bytes` `UINT64`、`max_delivering` `UINT64`、`ack_wait` `INTERVAL`、`max_deliver` `UINT64`、`max_defer` `UINT64`、`retry_delay_min` `INTERVAL`、`retry_delay_max` `INTERVAL`、`dead_letter_max_age` `Nullable(INTERVAL)`、`dead_letter_max_bytes` `Nullable(UINT64)`）である。設定列は `SET` の項目と 1 対 1 に対応する。

### `system.schedule_stats`

Schedule ごとの一時停止状態、発火の進み具合、および全体稼働集計を 1 行ずつ返す（クラスタ・全体稼働ビュー。配信・DLQ に関わる列は [`system.queue_stats`](#systemqueue_stats) の同じ名前の列と同じ意味を持つ。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 列は、`schema_name`（`STRING`）、`schedule_name`（`STRING`）、`state`（`STRING`：`'ACTIVE'` または `'PAUSED'`。[一時停止](schedules.ja.md#一時停止)）、`paused_at`（`Nullable(TIMESTAMP)`）、`next_at`（`Nullable(TIMESTAMP)`：次の予定の時刻。過去の時刻は、積めずに待っていることを表す）、`blocked_reason`（`Nullable(STRING)`：`'BUFFER_FULL'`、`'DISK_FULL'`、または `NULL`）、`last_scheduled_at`（`Nullable(TIMESTAMP)`：最後に数えた予定の時刻）、`skipped_count`（`UINT64`：[自動発火の規則](schedules.ja.md#自動発火の規則)が数える出さなかった回の累計）、`last_skip_reason`（`Nullable(STRING)`：最後に出さなかった回の理由。`'MISSED'`、`'STILL_RUNNING'`、または出さなかった回がなければ `NULL`）、`worker_count`（`UINT64`）、`pending_count`（`UINT64`）、`inflight_count`（`UINT64`：処理中合計 `delivering_count + retry_waiting_count + deferred_count`）、`delivering_count`（`UINT64`）、`retry_waiting_count`（`UINT64`）、`deferred_count`（`UINT64`）、`size_bytes`（`UINT64`）、`utilization_pct`（`FLOAT64`：`max_bytes` に対する使用率 `0..100`）、`oldest_pending_age`（`Nullable(INTERVAL)`）、`dead_letter_count`（`UINT64`）、`dead_letter_size_bytes`（`UINT64`）、`dead_letter_dropped_count`（`UINT64`）である。

## ジョブ・実行中クエリ

### `system.jobs`

ジョブごとに 1 行を返す（[ジョブ](jobs.ja.md)。デュアルパーティション状態ビューであり、登録した認証情報本人だけに行を絞ることはしない）。

* 実行モードに応じて対象範囲が次のように一意に決まる（[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。
  * **モード ①（`tenant = (T, id)` 指定の通常 `Query`）：** 担当 Tenant Shard にだけ問い合わせ、そのテナント `(T, id)` の単一テナント DML ジョブをすべて返す（当該テナントに縛られた JWT からも、付与ロールが `SELECT ON TABLE system.jobs`・`monitor`・`admin` のいずれかを持っていればそのまま参照できる）。
  * **モード ②（`tenant` 省略の通常 `Query`）：** Meta Shard（DDL のジョブ、全テナント横断の DML のジョブ、およびマイグレーションとして登録された非テナント DML のジョブ）および Global Shard（通常の `StartJob` で登録された非テナントのテーブルの DML のジョブ）にだけ問い合わせ、`tenant IS NULL` の非テナントジョブを重複なくすべて返す（Tenant Shard へのファンアウトは行わない）。
  * **モード ③（`tenant` 省略・`Query` RPC の `CROSS TENANT <query>`）：** Meta Shard・Global Shard・全 Tenant Shard へ並列に問い合わせて集約し、クラスタ内のすべてのジョブを返す。
* DML のジョブの `statement` の形は、[文の形](#文の形)にある。
* DML のジョブ（および `START JOB ALTER` による DDL のジョブ）の `object_type` は `'TABLE'`（[`TASK`](tasks.ja.md) のジョブを実装する Milestone 以降は `'TABLE'` または `'TASK'`）である。`tenant_type`（`Nullable(STRING)`、`<schema>.<type>`）と `tenant`（`Nullable(STRING)`）は、登録した `StartJob` リクエストに指定されたテナントの型と ID である。DDL のジョブ、非テナントの DML のジョブ、および全テナント横断の DML のジョブではどちらも `NULL` となる。
* `failed_tenant_type`（`Nullable(STRING)`）と `failed_tenant`（`Nullable(STRING)`）は、DML のジョブがテナントごとの塊の実行中にエラーで `FAILED` になったときの、その塊のテナントの型と ID である。`state` が `'FAILED'` でないとき、DDL のジョブ、非テナントの DML のジョブ、およびテナントの塊に入る前のエラー（オブジェクトや列の削除、権限の取り消し、ディスクの空き不足）ではどちらも `NULL` となる（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

### `system.queries` と `KILL QUERY`

現在スナップショットを保持して実行中の `Query`・`Watch` の初回評価（`kind = 'WATCH'`）・一括トランザクション（`ExecuteTx`・`ExecuteCatalogTx`）・対話型トランザクション（`Transaction`）・ジョブ登録リクエスト（`StartJob`）ごとに 1 行を返す（スナップショットを解放して変更待機に移った `Watch` は [`system.watches`](#systemwatches-と-kill-watch) に現れる）。

* テナントを指定した実行では `tenant_type`（`Nullable(STRING)`、`<schema>.<type>`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）と `tenant`（`Nullable(STRING)`）を返し、未指定の実行ではどちらも `NULL` とする。
* `tag` は、[`tag`](api.ja.md#tag)にある。
* `token_issuer_name` の発行元は、[`system.token_issuers`](#systemtoken_issuers)にある。
* `statement` と `statement_truncated` の形と上限は、[文の形](#文の形)にある。一括トランザクションをサーバーが自動でやり直した場合は、今の試行の文になる（[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)）。
* `state` は、席を待っていて、どの部分も計算していない文を `'WAITING'` とする。

```sql
KILL QUERY <式>;
```

```sql
SELECT * FROM system.queries;
KILL QUERY $query_id;
```

* `<式>` は、実行 ID を表す `UUID` の式である。
* `system.queries` はクラスタ・全体稼働ビュー（モード ② の通常 `Query` 専用）であり、高可用性構成では入口ノードがクラスタ内の全ノードへ並列に問い合わせ、認証情報による絞り込みを行わずに実行中の全行を集約して返す（必要な権限は `SELECT ON TABLE system.queries`、`monitor`、または `admin`。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。
* `KILL QUERY` は、運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。高可用性構成では、入口ノードが対象クエリを実行しているノードへ転送して強制終了する。
* `KILL QUERY` で、実行中の `Query` またはトランザクションを強制終了できる。終了されたクライアントには `QUERY_KILLED` を返し、トランザクションはアボートする（呼び出し元のクライアント自身が自分の実行中リクエストを中断するときは、gRPC ストリームのキャンセルを使う）。
* `KILL QUERY` を実行できるのは `admin` ロールを持つテナント非束縛の認証情報だけとする。`admin` でない認証情報（テナントに縛られた JWT、`monitor`、`system.queries` の閲覧権限を持たない認証情報のすべて）からの実行は、他ノードへの問い合わせや実行 ID の存在確認を行わずに入口で一律に `PERMISSION_DENIED` とする（[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）。テナント非束縛の `admin` が実行したとき（`<式>` が `NULL` の場合は `INVALID_VALUE`）は、該当する実行中のクエリまたはトランザクションを終了できた場合は `ControlResponse.changed = true`、クラスタ内の全ノードが応答しどのノードにもその実行 ID がすでに存在しなかった場合（直前に正常終了・アボート済み、または再送）はエラーとせず `changed = false` で成功を返す（応答したノードで見つからず、かつ応答しないノードがある場合は未確認として `LEADER_UNAVAILABLE` を返す）。

### `system.watches` と `KILL WATCH`

初回評価を終えてスナップショットを解放し、現在変更の通知を待機している [`Watch`](api.ja.md#watch-とウォーターマーク) ごとに 1 行を返す（スナップショットを保持して走査中のクエリを見つける `system.queries` が、長時間の変更待機ストリームで埋もれないように分離する）。

* クラスタ・全体稼働ビュー（モード ② の通常 `Query` 専用）であり、高可用性構成では入口ノードがクラスタ内の全ノードへ並列に問い合わせ、認証情報による絞り込みを行わずに待機中の全行を集約して返す（必要な権限は `SELECT ON TABLE system.watches`、`monitor`、または `admin`。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。
* 列は次のとおりである（データの値やリテラル・ウォーターマークは含めない。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
  * `id`（`UUID`）：この `Watch` 実行の ID。
  * `node_id`（`STRING`）：待機を保持しているノードの ID（[`system.cluster`](#systemcluster) の `node_id` と同じ値）。
  * `shard_id`（`STRING`）：監視しているデータシャードの ID（`'global'`、`'shard_1'` など）。
  * `tenant_type`（`Nullable(STRING)`）：テナントを指定した `Watch` では `<schema>.<type>`、未指定では `NULL`。
  * `tenant`（`Nullable(STRING)`）：テナント ID。未指定では `NULL`。
  * `tag`（`Nullable(STRING)`）：リクエストの [`tag`](api.ja.md#tag)。未指定では `NULL`。
  * `role_names`（`Array(STRING)`）、`token_name`（`Nullable(STRING)`）、`token_issuer_name`（`Nullable(STRING)`）、`subject`（`Nullable(STRING)`）：`system.queries` の同名の列と同じ認証情報の項目。
  * `started_at`（`TIMESTAMP`）：`Watch` リクエストを受け付けた時刻。
  * `fingerprint`（`STRING`）、`statement`（`STRING`）、`statement_truncated`（`BOOL`）：[文の形](#文の形)で正規化した SQL 文のハッシュと先頭文字列。
  * `read_record_bytes`（`UINT64`）：保持している読取範囲の記録のバイト数（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)の `256 KiB` と同じ数え方）。
  * `reads_shared`（`BOOL`）：`SHARED` テーブルの読取範囲を含むかどうか。

```sql
KILL WATCH <式>;
```

```sql
SELECT * FROM system.watches;
KILL WATCH $watch_id;
```

* `<式>` は、`system.watches.id` を表す `UUID` の式である。
* `KILL WATCH` は運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)。実装する Milestone で [`defs/statements.txtpb`](../../defs/statements.txtpb) に加える）。高可用性構成では、入口ノードが対象の `Watch` を保持しているノードへ転送して強制終了し、終了されたクライアントには `QUERY_KILLED` を返す。
* `KILL WATCH` を実行できるのは `admin` ロールを持つテナント非束縛の認証情報だけとする。`admin` でない認証情報（テナントに縛られた JWT、`monitor`、`system.watches` の閲覧権限を持たない認証情報のすべて）からの実行は、他ノードへの問い合わせや実行 ID の存在確認を行わずに入口で一律に `PERMISSION_DENIED` とする（[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）。テナント非束縛の `admin` が実行したとき（`<式>` が `NULL` の場合は `INVALID_VALUE`）は、該当する待機中の `Watch` を終了できた場合は `ControlResponse.changed = true`、クラスタ内の全ノードが応答しどのノードにもその実行 ID がすでに存在しなかった場合（直前に通知完了・切断済み、または再送）はエラーとせず `changed = false` で成功を返す（応答したノードで見つからず、かつ応答しないノードがある場合は未確認として `LEADER_UNAVAILABLE` を返す）。

## 文の統計

### `system.statement_stats`

実行した SQL 文を集計して返す。`tag`、文の形、10 分の区切り、結果（`grpc_code` と `reason`）の組ごとに 1 行を返す。個々の実行の記録をログに出さない理由は、[伝える手段](errors-and-logs.ja.md#伝える手段)にある。

* 閲覧に必要な権限は[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)に従う。
* `tag` は、[`tag`](api.ja.md#tag)にある。
* `reason` は、[エラー](api.ja.md#エラー)にある。
* `max_time_trace_id` で、ログと突き合わせる（[エラーとログの突き合わせ](errors-and-logs.ja.md#エラーとログの突き合わせ)）。
* `total_matched_count` と `total_changed_count`（`UINT64`）が足し合わせる件数と、`row_error_count`（`UINT64`：`StepResult.row_errors` の要素数の合計。`ON ROW ERROR SKIP` を持たない文では常に `0`。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）が足し合わせるスキップ行数は、[文の結果](sql.ja.md#文の結果)および[行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip)にある。
* `max_value_bytes`、`max_memory_bytes`、`max_scan_bytes`（ページングの 1 ページの最大走査バイト数）、`max_page_order_key_bytes`（ページングの 1 行の `ORDER BY` キーの最大バイト数）、`max_write_bytes`、`max_read_record_bytes` を比べる上限は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。

```sql
-- 直近 1 時間で、実行時間の合計が大きい文
SELECT tag, statement, sum(execution_count), sum(total_time_us)
FROM system.statement_stats
WHERE period_start >= NOW() - 1h
GROUP BY tag, fingerprint, statement
ORDER BY sum(total_time_us) DESC
LIMIT 20;

-- 1 つの処理が実行した文と、その失敗
SELECT statement, reason, sum(execution_count)
FROM system.statement_stats
WHERE tag = 'checkout.create_order' AND period_start >= NOW() - 1d
GROUP BY fingerprint, statement, reason;
```

### 数え方

* 対象は、`Query`、`Watch`（初回評価の SQL 走査）、`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、および `StartJob` で実行したすべての SQL 文である。すべてのトランザクション操作とジョブ起動が SQL 文に統一されているため、一括追記・イベント発行・未可視予約取り消し・DLQ 直接投入・決着・ジョブ登録も例外なく同じ規則で集計される。`Control`、`ControlJob`、および `Extend`（トランザクション外 RPC）は、ここでは数えない。
* 一括トランザクションをサーバーが自動でやり直した場合は、やり直した実行も数える（[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)）。競合の多い文が、回数と時間に表れるようにするためである。
* 実行時間は、サーバーが文の実行を始めてから終えるまでの時間である。コミットの時間は含まない。`Query` では結果を返し終えるまでを含み、`Watch` では初回評価を終えてスナップショットを閉じるまで（`total_matched_count` と `total_changed_count` はともに `0`）とし、その後の変更待機の時間は含まない。重い文が席を待つ時間を含む。
* 失敗として数えるのは、文の実行で起きた失敗だけである（[`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文が行エラーを `StepResult.row_errors` に捕捉して完了した場合は、`grpc_code = "OK"`・`reason = NULL` の成功実行として `execution_count` に 1、`total_matched_count` に `StepResult.matched_count`、`total_changed_count` に `StepResult.changed_count`、`row_error_count` に `len(StepResult.row_errors)` を足す）。コミットのときの失敗（`TX_CONFLICT` など）は、1 つの文に結び付かないので数えない。
* `grpc_code` と `reason` の値は、[`osmia_rpc_requests_total`](operations.ja.md#監視指標) のラベルと同じ意味である。

### 文の形

文の形は、文を次のように正規化したものである。

* リテラルを `?` に置き換える。型付きリテラル（`DATE '...'` など）は、全体を `?` に置き換える。名前付きパラメータ（`$<名前>`）、`TRUE`、`FALSE`、`NULL` は置き換えない（そのため、[`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) や [`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) を持つ文も、実行時のパラメータ省略やソート分岐ラベルの値にかかわらず 1 つの文の形にまとまる）。
* 要素がリテラルとパラメータだけのリスト（`IN (...)`、`ARRAY[...]`）は、要素の数にかかわらず `?, ...` と書く。`INSERT ... VALUES`（`INSERT INTO dead_letters(...) VALUES` を含む）または `EMIT ... VALUES` に同じ形の組が続く場合は、2 組目からを `...` と書く。
* キーワード（`OPTIONAL`、`SWITCH`、`ROW`、`ERROR`、`SKIP`、ならびに Milestone 57 の `LET`、`FOREIGN`、`KEY`、`REFERENCES` などの文脈キーワードを含む）、組み込み関数の名前、組み込みの型の名前を、大文字にそろえる。
* コメントと、文の終わりの `;` を除く。字句（[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・`|>`・`{(...) -> ...}` の各トークンを含む）の間の空白を 1 つにする。

正規化した文は、次のように列に入れる。

* `fingerprint` は、正規化した文のハッシュである。
* `statement` には、正規化した文の先頭を、上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）まで入れる。切り詰めた場合は、`statement_truncated` を `TRUE` にする。

### 区切りと上限

* 区切りは 10 分で、UTC の時刻に合わせる。進行中の区切りも返す。
* 1 つの区切りで記録する `tag` と文の形の組の数には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限を超えてから初めて現れた組の実行は、「その他」の行にまとめる。黙って捨てない（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* 「その他」の行は、`tag`、`fingerprint`、`statement` が `NULL` である。
* 保持する期間と容量には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。容量の上限を超えた場合は、期間に満たなくても、古い区切りから消す。

### 保存

* 集計は、各シャードのリーダー（フォロワー／Read-only Learner での `Query`、`Watch` 初回評価、および `read_only = true` の読み取り専用トランザクションを含む場合は担当シャードのリーダーへ送って合算）が 1 分ごとに確定エントリとして保存する（[責務と、その境界](architecture.ja.md#責務とその境界)）。読み取り時は入口ノードが各シャードの統計を集約して返す。再起動のあとも、リーダーが替わったあとも残る。
* リーダーのプロセスが突然止まった場合は、保存していない最大 1 分ぶんが失われる。
* `DISK_FULL` で書き込みを断っている間は、保存しない（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。その間に終わった区切りは残らない。進行中の区切りは、ビューで見える。

## テナントの統計

### `system.tenant_stats`

テナントごとの稼働量と負荷を、10 分の区切りごとに集計して返す。専用シャードへ切り出す高負荷テナント（[`ALTER CLUSTER PIN TENANT`](high-availability.ja.md#メンバー変更とリーダー移譲)）の特定と、テナント別の利用量の取得に使う。

上限を超えた分をシャードごとの「その他」の行にまとめるため、単一テナント視点では自分の負荷の一部が欠けて見えたり同じシャードの他テナントの規模が推測されたりする。そのため、このビューはテナント横断専用運用ビューとし、`tenant` を省略した `Query` RPC の `CROSS TENANT <query>` でのみ参照できる（`monitor` または `admin` ロールが要り、モード ①・モード ② およびトランザクション内の参照は `INVALID_REQUEST` とする。[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。

* `(period_start, is_other, tenant_type, tenant)` の組ごとに 1 行を返し、Global Shard とすべての Tenant Shard を合わせたすべての行を返す。並べ替えや集約を付けない読み取りは、行を溜めずに返すため、保持量が上限に達していても文の作業メモリの上限を超えない。
* その区切りの中で該当する操作が 1 件もないテナント（および操作がないテナントなしと「その他」）は、行を持たない。
* テナントなしの操作（Global Shard、および `CROSS TENANT` クエリ）は、`tenant_type` と `tenant` がともに `NULL`、`is_other` が `FALSE` の 1 行にまとめる。
* Tenant Shard で区切りの上限を超えたテナントの操作は、`tenant_type` と `tenant` がともに `NULL`、`is_other` が `TRUE` の「その他」の行にまとめる。Global Shard はテナントなしの操作だけを扱うため、そこから `is_other` が `TRUE` の行が生じることはない。
* 列は次のとおりである（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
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
  * `emitted_event_count`（`UINT64`）：送信元のコミットで確定した `EMIT` イベント（`EMIT ASYNC INTO`、`TRIGGER SCHEDULE`、および Schedule の自動発火を含む）の件数。
  * `delivered_event_count`（`UINT64`）：Consumer、Queue、および Schedule が配信したイベント（再配信を含む）の件数。
  * `settled_event_count`（`UINT64`）：コミットしたトランザクションで適用した決着（`ACK`、`NAK`、`DEFER`、`TERM`）の件数。

```sql
-- 直近 10 分の区切りで、実行時間の合計が大きいテナント
CROSS TENANT SELECT tenant_type,
                    tenant,
                    sum(execution_time_us),
                    sum(scan_bytes),
                    sum(write_bytes),
                    sum(tx_conflict_count)
FROM system.tenant_stats
WHERE NOT is_other AND tenant IS NOT NULL AND period_start >= NOW() - 10m
GROUP BY tenant_type, tenant
ORDER BY sum(execution_time_us) DESC
LIMIT 20;
```

### テナントの統計の数え方

* 対象は、Global Shard・各 Tenant Shard で実行した読み取り専用 `Query`、`Watch` の初回評価（`execution_time_us` と `scan_bytes` に初回評価分だけを計上し、`query_count` と変更待機時間は含めない）、一括トランザクション、対話型トランザクション、DML のジョブの塊、Schedule の自動発火、および Consumer・Queue・Schedule の配信である。DML のジョブの塊（全テナント横断の DML のジョブが各シャードで実行するテナントごとの塊を含む）は、その塊が対象とするテナント（非テナントオブジェクトの DML のジョブの塊は `tenant` が `NULL`、`is_other` が `FALSE`）に数える。
* Meta Shard で実行する DDL・認証・権限のトランザクションと全テナント横断の DML のジョブの登録・進行管理、`Control` および `ControlJob` で送った文、`Extend` で送った期限延長、およびテーブル・Stream・DLQ のバックグラウンドの期限切れ削除は、数えない。休止しているテナントがバックグラウンドの期限切れ削除だけで行を持たないようにするためである。
* 認証の失敗、リクエスト開始時の権限不足（`PERMISSION_DENIED`）、スナップショットを取る前の `SERVER_BUSY`、`LEADER_UNAVAILABLE`、`TENANT_FENCED`、リクエストの形式やテナント ID の規則違反、および冪等キーの記録済みの応答を返した再生（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）は、数えない。権限のない呼び出しが偽のテナント ID を送って区切りの記録枠を埋めるのを防ぐためである。
* `PURGE TENANT` をコミットしたトランザクション自身と、そのコミットより前のスナップショットで開始していたそのテナントの操作は、コミットの後に終わっても数えない。消したテナントの行が、進行中だった操作の完了で再び現れないようにするためである。
* どの区切り（`period_start`）に数えるかは、担当シャードのリーダーの OS の時計で決める（[時刻](transactions.ja.md#時刻)の 2）。コミットしたトランザクション（DML のジョブの塊と決着を含む）、Schedule の自動発火、および Consumer・Queue・Schedule の配信は、確定エントリのコミット時刻が属する区切りに一括で数える。読み取り専用 `Query`（スナップショットを取った後に途中で失敗したものを含む）とコミットせずに終わったトランザクションは、スナップショットを取得した時刻に実行の経過時間を足した完了時刻が属する区切りに一括で数える。
* 一括トランザクション（および DML のジョブの塊）をサーバーが自動でやり直した場合は、途中の競合を `tx_conflict_count` に数え、やり直した試行の実行時間と走査量も `execution_time_us` と `scan_bytes` に足し合わせる。`tx_commit_count` と `tx_abort_count` は最終結果で 1 回だけ数え、`write_bytes`、`emitted_event_count`、`settled_event_count` はコミットした最終試行の分だけを数える。
* `execution_time_us` は、サーバーが `Query`、一括トランザクションの各試行、対話型トランザクションの各ステップ、DML のジョブの各塊を実行していた時間の合計である。対話型トランザクションでクライアントの次の要求を待つ時間、Consumer がイベントを待つ時間、およびコミットの確定を待つ時間は含まない。
* `scan_bytes` は、ページングの有無にかかわらず、`Query` とトランザクションの文がストレージから読んだ量を、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)の走査量と同じ対象と単位で足し合わせた値である。テナント ID を指定したリクエストが `SHARED` テーブルを読んだ分もそのテナントに数え、システムビューの読み取りは `0` とする。
* `write_bytes` は、コミットしたトランザクション（DML のジョブの塊を含む）について、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)のトランザクションの書き込みと同じ数え方で数える（`TRUNCATE` と `PURGE TENANT` が消す量は含めない）。コミットしたトランザクションの中で適用した `ACK`・`NAK`・`DEFER`・`TERM` の件数は、そのトランザクションの対象テナント（テナントなしの Global Shard トランザクションでは `tenant` が `NULL`、`is_other` が `FALSE`）の `settled_event_count` に数える。
* Schedule の自動発火は、`tenant` が `NULL`、`is_other` が `FALSE` の行の `emitted_event_count` にだけ数える（`TRIGGER SCHEDULE` は Global Shard のトランザクションとして数える）。Consumer・Queue・Schedule の配信は、配信したイベントが属するテナント（テナントなしのイベントは `tenant` が `NULL`、`is_other` が `FALSE`）の `delivered_event_count` に数える。
* **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) の計上と休止テナント保護：** `EMIT INTO <event>` で確定したイベント件数は `emitted_event_count` に、`TASK` のワーカーへの貸出件数（本処理・補償・再配信を含む）は `delivered_event_count` に、コミットしたトランザクションで適用した `TASK` の決着（`ACK`・`NAK`・`DEFER`・`TERM`）は `settled_event_count` に数え、`TASK` を対象とする DML ジョブの塊は該当テナント（Global では `tenant IS NULL`）のトランザクションとして数える。一方、`TASK` の `ON EVENT` 背景写しと定期自動発火、WAL を書かない `Renew`、ならびに `EVENT` の背景 `max_age` 削除と `TASK` の `dead_max_age` / `settled_max_*` 背景削除は、休止しているテナントが背景処理や期限切れ削除だけで行を持たないよう `system.tenant_stats` に数えない。
* `CROSS TENANT` クエリは、Global Shard の `tenant` が `NULL`、`is_other` が `FALSE` の行に、`query_count` をリクエスト全体で 1 回、`execution_time_us` と `scan_bytes` を実行したすべてのシャードの合計で数える。システムビューを読むために入口ノードが他のノードへ送る内部の転送は、`query_count` に数えない。

### テナントの統計の区切りと上限

* 区切りは 10 分で、UTC の時刻に合わせる。進行中の区切りも返す。保持期間（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を過ぎた区切りは返さず、消す。過ぎたかどうかは、[時刻](transactions.ja.md#時刻)の 4 で決める。
* 1 つの Tenant Shard が 1 つの区切りで個別に記録するテナントの数には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限に達した後にそのシャードのその区切りで初めて現れたテナントの操作は、「その他」の行（`tenant` が `NULL`、`is_other` が `TRUE`）にまとめる。すでにその区切りで記録されているテナントの操作は、引き続きそのテナントの行に足し合わせる。
* 保持する期間と、1 シャードあたりの容量には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。容量の上限を超えたシャードでは、期間に満たなくても、古い区切りからその区切りのすべての行をまとめて消す。
* 上限の判定と容量による古い区切りの消去はシャードごとに行う。そのため、区切りの途中でシャードの分割や `UNPIN TENANT` が起きた場合は同じテナントのその区切りの一部が「その他」の行と個別の行に分かれることがあり、一部のシャードだけが容量の上限に達した場合は古い区切りに他のシャードの行だけが残ることがある。

### テナントの統計の保存と消去

* 集計は、Global Shard・各 Tenant Shard のリーダーが 1 分ごとに確定エントリとして保存する。フォロワーまたは Read-only Learner で実行した単一シャード `Query`・`Watch` 初回評価・および `read_only = true` の読み取り専用トランザクションの集計は、実行したノードだけが数えて担当シャードのリーダーへ送って合算する（プロキシとして転送しただけの入口ノードは数えない）。
* シャードの分割や `PIN TENANT`・`UNPIN TENANT` でテナントが別のシャードへ移るときは、移動元のリーダーが未保存の集計を保存してから切り替え、保存済みのそのテナントの統計行も一緒に移動先シャードへ移し、切替後に移動元シャードから範囲の削除で消す（分割前のシャードの「その他」の行は、分割後の下位バケット区間のシャードだけが引き継ぐ）。読み取り時は、入口ノードが 1 つの `ShardMap` の `epoch` に基づき、Global Shard のテナントなしの行、各 Tenant Shard がその `epoch` で担当するテナントの行（保存済みとリーダーの未保存分）、および全 Tenant Shard の「その他」の行を区切りごとに足し合わせた行を返す。そのため、移動元の範囲の削除が完了する前でも二重に数えられず、専用シャードを `UNPIN TENANT` で廃止しても Global Shard に記録した `CROSS TENANT` クエリの統計は失われない。
* リーダーのプロセス、または `Query` を実行したフォロワー／Read-only Learner がリーダーへ送る前に突然止まった場合（リーダーへ届かない間にリーダーが替わった場合を含む）は、まだ保存していない最大 1 分ぶんが失われる。
* `DISK_FULL` で書き込みを断っている間の振る舞いは、[保存](#保存)と同じである。
* `PURGE TENANT` は、そのテナントの保存済みのすべての区切りの行と、進行中の未保存の集計を、そのコミットで範囲の削除により消す（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。消した行は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)の上限の対象になる。過去に「その他」の行へ合算されていた数値は、テナント ID を持たないため変わらない。

## ノードの指標の履歴

### `system.node_metrics`

クラスタの各ノードの資源と稼働量の推移を、固定幅の時間の区切りごとに返す。外部の時系列データベースを置かない環境で、運用者と [`osmia ui`](cli.ja.md#osmia-ui) が過去の推移を調べるためのビューである。

* クラスタ・全体稼働ビューであり、閲覧に必要な権限は[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)に従う。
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
  * `storage_write_stall_us`（`UINT64`）：区切りの中で、書き込みが、Journal に入る前に、チェックポイントかフラッシュを待った時間の合計（マイクロ秒）。
  * `backup_pending_wal_bytes`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の未送信 WAL の合計の最大値（バイト）。
  * `backup_lag`（`Nullable(INTERVAL)`）：このノードがリーダーを務めるシャードの、区切りの中のバックアップ送信遅延の最大値。バックアップを設定していない場合は `NULL`。
  * `delivery_pending_count`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の Consumer および Queue の待機イベント数（`pending_count`）の合計の最大値。
  * `delivery_inflight_count`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の Consumer および Queue の処理中イベント数（`inflight_count`）の合計の最大値。
  * `dead_letter_count`（`UINT64`）：このノードがリーダーを務めるシャードの、区切りの中の Consumer および Queue の DLQ イベント数の合計の最大値。

```sql
-- 直近 24 時間のクラスタ全体のコミット数・競合数と、ノード間の最小ディスク空き容量
SELECT period_start,
       sum(tx_commit_count),
       sum(tx_conflict_count),
       min(disk_free_bytes)
FROM system.node_metrics
WHERE resolution = '1m' AND period_start >= NOW() - 24h
GROUP BY period_start
ORDER BY period_start ASC;
```

### 区切りと数え方

* 区切りは UTC の時刻に合わせる。`'1m'` は直近 24 時間（最大 1,440 区切り）、`'10m'` は直近 14 日（最大 2,016 区切り）を保持する。進行中の区切りも返す。保持期間を過ぎた区切り（[時刻](transactions.ja.md#時刻)の 4）と、最大の数を超えた分の古い区切りは消す。区切りの数の上限が固定であるため、メモリとファイルの大きさは入力やデータの量とともに増えない。
* 増え続ける量（`cpu_seconds`、`rpc_ok_count`、`rpc_error_count`、`tx_commit_count`、`tx_conflict_count`、`storage_write_stall_us`）は、区切りごとの増分を記録する。区切りの途中で再起動した場合は、保存済みの同じ区切りの値に足し合わせる。
* 時点の量（`resident_memory_bytes`、`memory_limit_bytes`、`disk_free_bytes`、`disk_write_stop_bytes`、`backup_pending_wal_bytes`、`backup_lag`、`delivery_pending_count`、`delivery_inflight_count`、`dead_letter_count`）は、`'1m'` の区切りが終わる時点で測る。進行中の `'1m'` の区切りでは、読み取った時点の今の値を返す。`'10m'` の区切りは、そこに含まれる `'1m'` の区切りの値（進行中の `'1m'` を含む）を集約する（`disk_free_bytes` は最小値、それ以外は最大値）。
* シャードに関わる量（`tx_commit_count`、`tx_conflict_count`、`backup_pending_wal_bytes`、`backup_lag`、`delivery_pending_count`、`delivery_inflight_count`、`dead_letter_count`）は、その時点でこのノードがリーダーを務めるシャードの分だけを数える。高可用性構成で全ノードの行を足し合わせたときに、レプリカ間で重複しないようにするためである（[監視指標](operations.ja.md#監視指標)）。
* `system.node_metrics` だけを読む内部の転送は、`rpc_ok_count` と `rpc_error_count` に数えない。

### 指標の履歴の保存

* 各ノードは、自分の履歴をデータディレクトリの中のノード固有のファイルに保つ。Journal、チェックポイント、状態の要約、バックアップ（`--backup-url`）には含めない。`osmia restore` で復元した DB は、空の履歴から始まる。
* 1 分の区切りが終わるごと、および 1 回目の `SIGTERM` または `SIGINT` で終了するとき（WAL を書き切った後）に、一時ファイルへ書いて `fsync` し、名前を変えてディレクトリを `fsync` して保存する（[起動と設定](operations.ja.md#起動と設定)、[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。起動のときに残っていた一時ファイルは消す。
* `--in-memory` で起動した場合は、ファイルを書かず、メモリにだけ保つ（[開発とテスト](operations.ja.md#開発とテスト)）。
* プロセスが突然止まった場合（2 回目の `SIGTERM` / `SIGINT` を含む）は、まだ保存していない最大 1 分ぶんが失われる。
* `DISK_FULL` で書き込みを断っている間は、ファイルを更新しない（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。メモリ上では更新を続け、空き容量が戻った後の次の保存でまとめて書き出す。
* ファイルの形式は、後から項目を足しても古いバイナリが読み飛ばせる前方互換な形式とし、チェックサムを付ける。書き込み・`fsync` の失敗と時間切れ、および保存済みファイルのチェックサム不一致・読み取り I/O エラーは、確定済みのデータと同じくプロセスを止める（[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)）。

## 認証・権限

以下のビューの閲覧に必要な権限は[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)に従う。

### `system.tokens`

登録済みの[静的トークン](security.ja.md#静的トークン)ごとに 1 行を返す。トークンの平文値は保持せず表示しない。

* 列は、`name`（`STRING`）、`role`（`STRING`）、`sha256`（`STRING`：トークン平文値の SHA-256 ダイジェストの小文字 16 進数 64 桁）、`created_at`（`TIMESTAMP`）、`expires_at`（`Nullable(TIMESTAMP)`）、`last_used_at`（`Nullable(TIMESTAMP)`）の 6 列とする。


### `system.token_issuers`

Meta Shard のカタログに登録された外部 JWT 発行元（`TOKEN ISSUER`）ごとに 1 行を返す（[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)。他ノードへの問い合わせを行わない静的な認証カタログ定義ビューであり、各ノードの JWKS 取得状態は [`system.token_issuer_stats`](#systemtoken_issuer_stats) で返す）。

* 列は、`name`（`STRING`）、`issuer`（`STRING`、`FOR <issuer文字列リテラル>` の値）、`jwks_url`（`STRING`）、`audience`（`STRING`）、`subject`（`Nullable(STRING)`）、`roles`（`Array(STRING)`）、`role_claim`（`Nullable(STRING)`）、`tenant_type`（`Nullable(STRING)`）、`tenant_claim`（`Nullable(STRING)`）の 9 列とする（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映する）。

### `system.token_issuer_stats`

登録済みの外部 JWT 発行元（`TOKEN ISSUER`）とクラスタ内の各ノードの組ごとに、公開鍵セット（JWKS）の取得状態を 1 行ずつ返す（クラスタ・全体稼働ビュー。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。

* 高可用性構成では、[`system.node_metrics`](#systemnode_metrics) と同じく入口ノードがクラスタ内の全ノードへ並列に問い合わせ、応答したすべてのノードの行を集約して返す（入口ノード以外の鍵取得障害も [`osmia ui`](cli.ja.md#osmia-ui) や監視クエリから漏れなく検知できる）。
* 列は、`name`（`STRING`：`system.token_issuers` の `name`）、`node_id`（`STRING`：[`system.cluster`](#systemcluster) の `node_id`。`--node-id` 未指定の単一ノードでは `'local'`）、`jwks_fetch_failing`（`BOOL`：そのノードにおける当該発行元の直近 JWKS 取得が失敗中か）、`jwks_fetched_at`（`Nullable(TIMESTAMP)`：そのノードで最後に JWKS 取得が成功した時刻。未成功なら `NULL`）の 4 列とする。


### `system.roles`

ロールごとに 1 行を返す（[権限](security.ja.md#権限)）。


### `system.grants`

`GRANT` で与えた権限ごとに 1 行を返す（[権限](security.ja.md#権限)。`object_type` には `'QUEUE'`、`'SCHEDULE'`、および `ON TENANT TYPE <型名>` で付与した `'TYPE'` を含む）。


* 1 つの `GRANT` に複数の権限を書いた場合は、権限ごとに 1 行になる。
* 組み込みのロールが持つ権限は、このビューに現れない。内容は[組み込みのロール](security.ja.md#組み込みのロール)にある。
* ロールに含めた別のロール（`GRANT <ロール> TO <ロール>`）は、このビューに現れない。[`system.roles`](#systemroles) に現れる。
* ロールが実際に使える権限は、そのロールの行と、`system.roles` の `inherited_roles` にあるロールの行を、合わせたものである。
