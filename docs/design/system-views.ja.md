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

### `system.cluster`

クラスタの各ノードにつき 1 行を返す。単一ノード構成では自ノードの 1 行を返す（[高可用性構成](high-availability.ja.md)）。


* 各ノードの `disk_free_bytes` は、[ディスクの空き](high-availability.ja.md#ディスクの空き)にある。

### `system.shards`

クラスタ内の各シャード（Meta、Shard 0、および各 Data Shard）の配置ごとに 1 行を返す（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。

このビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。`pinned_tenant` が、専用のシャードを持つテナントの ID を示すので、他の認証情報に、テナントの存在が分からないようにするためである。


### `system.settings`

答えたノードの、有効なサーバーの設定項目ごとに 1 行を返す（[起動と設定](operations.ja.md#起動と設定)）。高可用性構成では、リクエストを受け付けた入口ノードの設定を返す。


* `--admin-token` は、含めない。秘密の値だからである（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。

## テーブル・スキーマ

### `system.schemas`

名前空間ごとに 1 行を返す。`public` と `system` も含む。


### `system.tables`

テーブルごとに 1 行を返す。

* 通常テーブルの行の `TTL` の式は、`ttl_expr`（`Nullable(STRING)`）で返す（設定がなければ `NULL`）。Append-Only テーブルの `TTL` 期間は `ttl_interval` で返す。

### `system.table_tenants`

`TENANT KEY` を宣言したテーブルとテナントの組ごとに 1 行を返す。


### `system.columns`

テーブルの列ごとに 1 行を返す。

* 列の `TTL` を宣言している列では、期限の式を `ttl_expr`（`Nullable(STRING)`）、置換値の式を `ttl_set_expr`（`Nullable(STRING)`）で返す（設定がなければどちらも `NULL`）。


### `system.indexes`

テーブルに宣言された単一列のセカンダリ索引ごとに 1 行を返す。索引は名前を持たず、`(schema_name, table_name, column_name)` で一意に識別する。

* `column_name` は索引が張られた列の名前、`multi_valued` は `Array(T)` の列に対する索引かどうか、`key_encoding_version`（`Nullable(UINT64)`、Append-Only テーブルでは `NULL`）は[キーの符号化の版](architecture.ja.md#キーの符号化の版)を返す。`REF` 列の自動索引は `system.columns` で識別し、このビューには含めない。

### `system.constraints`

テーブルの制約（主キー・ユニーク制約・`CHECK` 制約）ごとに 1 行を返す。


* `key_encoding_version` の版は、[キーの符号化の版](architecture.ja.md#キーの符号化の版)にある。

## Stream・Consumer・Schedule

### `system.streams`

Stream ごとに 1 行を返す。


* `scheduled_event_count` は、その Stream に保持している、まだ見えていない時刻指定イベントの件数である。`next_scheduled_at` は、そのうち最も早く見えるようになる時刻であり、予約がなければ `NULL` とする（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)）。

### `system.stream_tenants`

Stream とテナントの組ごとに 1 行を返す。テナントなしのイベントは `tenant IS NULL` となる。

* `scheduled_event_count` と `next_scheduled_at` は、その Stream とテナントの組に属する未可視イベントの件数と、次に可視になる時刻である。

### `system.consumers`

Consumer ごとに 1 行を返す。


* `state` の `'PAUSED'` は、[一時停止](consumers.ja.md#一時停止)にある。

* 設定項目の意味は、[`CREATE CONSUMER`](consumers.ja.md#create-consumer)にある。`start_at` は、作成のときにだけ働くので、列を持たない。

### `system.consumer_tenants`

Consumer とテナントの組ごとに 1 行を返す。テナントなしのイベントは `tenant IS NULL` となる。


### `system.inflight`

処理中のイベントごとに 1 行を返す（[イベントの状態](consumers.ja.md#イベントの状態)）。

### `system.schedules`

Schedule ごとに 1 行を返す（[Schedule](schedules.ja.md)）。

* 列は、`schema_name`、`schedule_name`、`stream_schema`、`stream_name`、`cron`、`time_zone`、`type`、`state`（`'ACTIVE'` または `'PAUSED'`）、`paused_at`、`next_at`、`blocked_reason`（`'STREAM_FULL'`、`'DISK_FULL'`、または `NULL`）、`last_scheduled_at`、`skipped_count` である。
* `state` の `'PAUSED'` は、[一時停止](schedules.ja.md#一時停止)にある。`skipped_count` が数える、出さなかった回は、[出す規則](schedules.ja.md#出す規則)にある。


## ジョブ・実行中クエリ

### `system.jobs`

ジョブごとに 1 行を返す（[ジョブ](jobs.ja.md)）。


* DML のジョブの `statement` の形は、[文の形](#文の形)にある。

### `system.queries` と `KILL QUERY`

現在実行中の `Query`・一括トランザクション・対話型トランザクションごとに 1 行を返す。


* `tag` は、[`tag`](api.ja.md#tag)にある。
* `token_issuer_name` の発行元は、[`system.token_issuers`](#systemtoken_issuers)にある。
* `statement` と `statement_truncated` の形と上限は、[文の形](#文の形)にある。一括トランザクションをサーバーが自動でやり直した場合は、今の試行の文になる（[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)）。

```sql
KILL QUERY <式>;
```

```sql
SELECT * FROM system.queries;
KILL QUERY ?;
```

* `<式>` は、実行 ID を表す `UUID` の式である。
* `system.queries` の読み取りは、高可用性構成では入口ノードがクラスタ内の全ノードへ並列に問い合わせて集約して返す。
* `KILL QUERY` は、運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。高可用性構成では、入口ノードが対象クエリを実行しているノードへ転送して強制終了する。
* `KILL QUERY` で、実行中の `Query` またはトランザクションを強制終了できる。終了されたクライアントには `QUERY_KILLED` を返し、トランザクションはアボートする。
* 同じ認証情報（[認証情報の見分け方](security.ja.md#認証情報の見分け方)）が開始したものだけが見えて強制終了できる。`admin` はすべてを見て強制終了でき、`monitor` はすべてを閲覧できる。見えないものを名指しした場合のエラーは、[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)にある。

## 文の統計

### `system.statement_stats`

実行した SQL 文を集計して返す。`tag`、文の形、10 分の区切り、結果（`grpc_code` と `reason`）の組ごとに 1 行を返す。SQL の文ごとの記録をログに出さない理由は、[伝える手段](errors-and-logs.ja.md#伝える手段)にある。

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

* 対象は、`Query`、一括トランザクション、対話型トランザクションで実行した SQL 文である。構造化 `EmitMutation` と `Settlement` は、文ではないので数えない。`Control` で送った文も、数えない。
* 一括トランザクションをサーバーが自動でやり直した場合は、やり直した実行も数える（[一括トランザクションのやり直し](transactions.ja.md#一括トランザクションのやり直し)）。競合の多い文が、回数と時間に表れるようにするためである。
* 実行時間は、サーバーが文の実行を始めてから終えるまでの時間である。コミットの時間は含まない。`Query` では、結果を返し終えるまでを含む。
* 失敗として数えるのは、文の実行で起きた失敗だけである。コミットのときの失敗（`TX_CONFLICT` など）は、1 つの文に結び付かないので数えない。
* `grpc_code` と `reason` の値は、[`osmia_rpc_requests_total`](operations.ja.md#監視指標) のラベルと同じ意味である。

### 文の形

文の形は、文を次のように正規化したものである。

* リテラルを `?` に置き換える。型付きリテラル（`DATE '...'` など）は、全体を `?` に置き換える。`TRUE`、`FALSE`、`NULL` は置き換えない。
* 要素がリテラルとパラメータだけのリスト（`IN (...)`、`ARRAY[...]`）は、要素の数にかかわらず `?, ...` と書く。`VALUES` に同じ形の行が続く場合は、2 行目からを `...` と書く。
* キーワード、組み込み関数の名前、型の名前を、大文字にそろえる。
* コメントと、文の終わりの `;` を除く。字句の間の空白を 1 つにする。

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

## 認証・権限

以下のビューは、`admin` と `monitor` ロールだけが閲覧できる（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。

### `system.tokens`

DB が発行したトークンごとに 1 行を返す（[DB が発行するトークン](security.ja.md#db-が発行するトークン)）。トークンの値自体は表示しない。


### `system.token_issuers`

登録済みの外部 JWT 発行元ごとに 1 行を返す（[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)）。


### `system.roles`

ロールごとに 1 行を返す（[権限](security.ja.md#権限)）。


### `system.grants`

`GRANT` で与えた権限ごとに 1 行を返す（[権限](security.ja.md#権限)）。


* 1 つの `GRANT` に複数の権限を書いた場合は、権限ごとに 1 行になる。
* 組み込みのロールが持つ権限は、このビューに現れない。内容は[組み込みのロール](security.ja.md#組み込みのロール)にある。
* ロールに含めた別のロール（`GRANT <ロール> TO <ロール>`）は、このビューに現れない。[`system.roles`](#systemroles) に現れる。
* ロールが実際に使える権限は、そのロールの行と、`system.roles` の `inherited_roles` にあるロールの行を、合わせたものである。
