# CLI

サーバーと CLI は 1 つのバイナリ `osmia` にまとめる（[起動と設定](operations.ja.md#起動と設定)）。引数なしで実行するとサーバーとして起動し、サブコマンドで CLI の操作を行う。

## コマンドの一覧

### リモート操作コマンド

公開している gRPC API（`osmia ready` は公開している HTTP エンドポイント [`/readyz`](operations.ja.md#エンドポイントと認証)）のみを使い、稼働中のサーバーに対して実行する。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`remote_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia sql`：[`osmia sql`](#osmia-sql)
  * `osmia ui`：[`osmia ui`](#osmia-ui)
  * `osmia migrate up`：[`osmia migrate up`](migrations.ja.md#osmia-migrate-up)
  * `osmia migrate status`：[`osmia migrate status`](migrations.ja.md#osmia-migrate-status)
  * `osmia schema inspect`：[`osmia schema inspect`](migrations.ja.md#osmia-schema-inspect)
  * `osmia export`、`osmia import`：[`osmia export` と `osmia import`](#osmia-export-と-osmia-import)（マイグレーションを作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）
  * `osmia jobs`、`osmia jobs wait`：[ジョブ](jobs.ja.md)
  * `osmia dlq redrive`：[再投入](consumers.ja.md#再投入)
  * `osmia dlq delete`：[削除](consumers.ja.md#削除)
  * `osmia cluster add`、`osmia cluster remove`、`osmia cluster transfer-leader`、`osmia cluster pin-tenant`、`osmia cluster unpin-tenant`、`osmia cluster add-learner`、`osmia cluster remove-learner`：[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)
  * `osmia finalize`：[アップグレード](operations.ja.md#アップグレード)
  * `osmia ready`：[`osmia ready`](#osmia-ready)（認証と権限を作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）

### ローカル操作コマンド

データディレクトリを直接操作するため、同じバイナリ内のストレージエンジンを使用する。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`local_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia status`、`osmia upgrade-check`：[アップグレード](operations.ja.md#アップグレード)
  * `osmia restore`：[バックアップと復元](operations.ja.md#バックアップと復元)
  * `osmia create-admin-token`：[最初の管理者](security.ja.md#最初の管理者)

* バックアップと任意時点への完全な復元（Stream のイベント、Consumer の配信状態、DLQ、トークンを含む）は、物理的なチェックポイントと WAL を使う `osmia restore` に一本化する。稼働中のサーバーから定義・マイグレーションの記録・テーブルの行を空の DB へ写すには [`osmia export` と `osmia import`](#osmia-export-と-osmia-import) を使い、アドホックなクエリ結果の抽出には [`osmia sql --format json`](#osmia-sql) を使う。`osmia schema inspect` が出力するのは定義だけであり、行とイベントは出力しない。

### ファイルだけを使うコマンド

サーバーにも、データディレクトリにも、触れない。同じバイナリの中のエンジンを、メモリだけで動かす（[全体の形](migrations.ja.md#全体の形)）。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`file_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia migrate diff`：[`osmia migrate diff`](migrations.ja.md#osmia-migrate-diff)
  * `osmia migrate new`：[手で書くファイル](migrations.ja.md#手で書くファイル)
  * `osmia migrate rebase`：[`osmia migrate rebase`](migrations.ja.md#osmia-migrate-rebase)
  * `osmia migrate validate`：[`osmia migrate validate`](migrations.ja.md#osmia-migrate-validate)

* これらのコマンドは、リモート操作コマンド共通のオプションも、ローカル操作コマンド共通のオプションも、使わない。

### バイナリだけを使うコマンド

サーバーにも、データディレクトリにも、ファイルにも、触れない。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`binary_commands`）にある。

* `osmia version` の仕様は、[`osmia version`](#osmia-version)にある。

## 共通オプションと環境変数

優先順位はサーバー設定と同じく、コマンドラインフラグ、環境変数の順とする。

### リモート操作コマンド共通

一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`remote_options`）にある。

* **TLS と平文の選択：**
  * `--addr` のホストがループバックアドレス（`127.0.0.0/8`、`::1`）または `localhost` の場合は、`--tls-ca` を指定したときだけ TLS（指定した CA でサーバー証明書を検証）を使い、指定しないときは平文で接続する。
  * `--addr` のホストがそれ以外の場合は、既定で TLS（`--tls-ca` を指定したときはその CA、指定しないときは OS が信頼する CA でサーバー証明書を検証）を使い、`--insecure` を指定したときだけ平文で接続する。
  * `--tls-ca` と `--insecure`（`true`）を同時に指定した場合は、終了コード `3` のエラーとする。
* `--tag` が付ける `tag` は、[`tag`](api.ja.md#tag)にある。

### ローカル操作コマンド共通

一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`local_options`）にある。

## `osmia sql`

```sh
# 対話シェルを起動する
osmia sql --addr 10.0.0.11:7600

# 1 文だけ実行して JSON Lines で出力する
osmia sql -c "SELECT * FROM system.tables" --format json

# ファイルから実行する
osmia sql -f schema.sql
```

* **対話モード：** 引数なしで端末に接続しているときに起動する。`BEGIN [FOR TENANT '...']`、`COMMIT`、`ROLLBACK` で対話型トランザクションを操作できる。途中で終了または切断した場合は、未コミットのトランザクションをロールバックする。
  * **編集と補完：** 複数行の編集、構文ハイライト、および入力補完（SQL の予約語、組み込み関数、`system` 名前空間のビュー、および接続先から取得できたテーブル・列・Stream・Consumer・Schedule の名前）を行う。接続先のオブジェクト名と列名の取得には公開している読み取り専用の `Query` だけを使い、対話中のトランザクションとは独立に実行する。システムビューを読む権限がない場合や一時的な失敗が起きた場合はエラーにせず、静的な候補だけで補完を続ける。
  * **中断（`SIGINT`）：** 入力中に `SIGINT` を受けた場合は現在の入力を取り消してプロンプトへ戻る。文の実行中に `SIGINT` を受けた場合は、その実行を中断してプロンプトへ戻る（セッションは終了しない）。対話型トランザクションの中で実行を中断した場合は、そのトランザクションをロールバックし、ロールバックした旨を標準エラー出力へ書く。
  * **履歴：** 対話モードの入力履歴はセッション内で検索・再利用でき、既定では `$XDG_STATE_HOME/osmia/sql_history`（`$XDG_STATE_HOME` が未設定または空の場合はホームディレクトリ配下の `.local/state/osmia/sql_history`）へ所有者のみ読み書き可能（権限 `0600`）なファイルとして保存する。履歴ファイルへ書き込めない環境（読み取り専用のファイルシステムやホームディレクトリ未設定など）では、起動を止めずにセッション内だけで履歴を保持する。`--no-history` を指定した場合は、履歴ファイルの読み込みも書き込みも行わない（非対話モードで `--no-history` を指定した場合は終了コード `3` のエラーとする）。
  * **プロンプトと色の抑止：** プロンプトには、対話型トランザクションの開閉状態と指定中のテナント ID を表示する。環境変数 `NO_COLOR` が空でない値で設定されている場合は、ANSI カラーを出力しない。
* **非対話モード：** `-c "<SQL>"`、`-f <ファイル>`、または標準入力から SQL を読み込んで実行する。文の途中で失敗した場合は即座に非ゼロで終了する。非対話モードでは、プロンプト、ANSI カラー、構文ハイライト、補完用のクエリ、および履歴ファイルの読み書きを行わない。
* **運用制御の文：** `Control` で送る（[文の送り方](sql.ja.md#文の送り方)）。トランザクションの中（`BEGIN` の後）には、書けない。
* **DDL のトランザクション：** テナント ID を指定しないトランザクション（`FOR TENANT` も `--tenant` もない `BEGIN`）の最初の文が DDL または認証・権限の文の場合は、`COMMIT` までの文をサーバーへ送らずに持ち、`COMMIT` で 1 回の `ExecuteTx` にまとめて原子的に確定する（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。各文の結果は、`COMMIT` のときに書く。`ROLLBACK` では、何も送らない。
  * このトランザクションに DDL と認証・権限の文以外の文（クエリ、データ DML、運用制御の文）を書いた場合は、`COMMIT` を待たずにその文でエラーとし、トランザクションをロールバックする。
  * 最初の文が DDL と認証・権限の文以外のトランザクションと、テナント ID を指定したトランザクションは、対話型トランザクション（`Transaction`）で送る。その中の DDL と認証・権限の文は、サーバーのエラー（`INVALID_REQUEST`）になる。
* **ページング：** 既定（`--page-size` 省略）では、`Query` ストリーム（1 つのスナップショット、gRPC フロー制御）を使う。`--page-size <n>`（1 以上の整数。1 未満は終了コード `3` のエラー）を指定した場合は、`SELECT`（および `SELECT` に対する `EXPLAIN`）に[ページング](api.ja.md#ページング)を使う（対話型トランザクションの `BEGIN` の中では `SqlStep` に `page_size` を付けて同じスナップショット上をたどる）。対話モードのトランザクション外ではスクロールに応じて 1 ページずつ `Query` RPC を完結させてスナップショットを解放し、非対話モードでは `next_page_token` が空になるまでページごとに最新のスナップショットを取り直しながら連続出力する（5 分を超える大量データの抽出に使う）。`--page-token` を指定しない場合、`ORDER BY` によらずページングを受け付けない形の `SELECT`（最上位に `LIMIT`、`GROUP BY`、`HAVING`、集計関数、`DISTINCT`、`UNION` / `UNION ALL`、`unnest` のどれかがある文、`FROM` のない文、およびシステムビューか `WITH` のクエリを `FROM` で読む文）と、それに付けた `EXPLAIN` は、エラーにせず、ページングなしで実行する。そのほかの `SELECT` は、`ORDER BY` がない場合も含めて、ページングを使う。`--page-token <token>` をあわせて指定すると、1 つの文の実行をそのトークンの位置から開始する（`--page-size` なしで `--page-token` を指定した場合や、複数の文を含む入力に `--page-token` を指定した場合は終了コード `3` のエラーとする）。
* **出力形式：** `--format table` は人向けの表形式、`--format json` は 1 行 1 レコードの JSON Lines 形式で標準出力へ書き出す。エラーや進捗表示は標準エラー出力へ書く。
* `--format json` の値は、`json_object` が値を JSON にする対応（[JSON](expressions.ja.md#json)）で書く。`STRING` 以外のキーを持つ `Map` は、キーの JSON の値を文字列にしたものをキーとするオブジェクトにする（`INT64` の `1` は `"1"`、`BYTES` は Base64）。
* `--format json` のオブジェクトのキーは、列の名前である。ただし、名前が空の列（[文の結果](sql.ja.md#文の結果)）と、それより前の列と同じ名前の列は、名前の後に `_` と列の位置（1 から数える）を付けたものをキーとする。そのキーがほかの列のキーと同じになる場合は、同じでなくなるまで `_` と列の位置をさらに付ける。たとえば、`SELECT id, id, count(*)` のキーは、`id`、`id_2`、`_3` になる。同じ行のキーが重ならないので、JSON の読み手が値を失わない。
* 数値は、型の文字列の形のとおり、すべての桁を書く。そのため、出力は正確である。ただし、JSON の数値を 64 ビットの浮動小数点数にする読み手は、大きな `DECIMAL`、`INT64`、`UINT64` の桁を失うことがある。そのような値を文字列として読むには、クエリの中で `STRING` に `CAST` する。
* `--format table` の値の書き方と表の見た目（罫線、列の型の表示、端末幅に応じた縦表示への自動切り替え、実行時間の表示）、構文ハイライトの配色、補完の候補の出し方とキー操作、および履歴ファイルの内部形式は約束しない（[互換性](operations.ja.md#互換性)）。

## `osmia ui`

```sh
# 読み取り専用の WebUI を起動する（既定の待ち受けは http://127.0.0.1:7680）
osmia ui --addr 10.0.0.11:7600

# 空いているポートで起動し、待ち受け先を JSON で出力する
osmia ui --listen 127.0.0.1:0 --format json
```

稼働中のサーバーまたはクラスタの状態と推移をブラウザで閲覧するための、読み取り専用の WebUI をローカル HTTP サーバーとして起動する（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。

* **DB サーバーとの分離：** DB サーバー本体には WebUI を同居させない。サーバーの攻撃表面を増やさず、プライベートネットワークやプライベート CA（`--tls-ca`）を使う本番環境でも、ブラウザに証明書や認証トークンを渡さずに閲覧できるようにするためである。チーム共用の常設画面が必要な場合は、`monitor` ロールのトークンだけを渡した `osmia ui` プロセスを認証プロキシの後ろに置く。
* **通信と権限：** 公開している gRPC API（`GetServerInfo` と読み取り専用の `Query`）だけを使い、`system` 名前空間のビューだけを読む。書き込みや運用制御の RPC（`ExecuteTx`、`Transaction`、`Settle`、`Consume`、`Control`）は送らない。起動時にサーバーへ接続し、`monitor` または `admin` ロールでシステムビューを読めることを確かめる。接続できない場合、認証に失敗した場合、権限が足りない場合は、終了コード `1` で終了する。
* **オプション：** リモート操作コマンド共通オプションと、`--listen <アドレス>`（既定値：`127.0.0.1:7680`）を受け付ける。
  * `--listen` のホストは IP アドレスで書く。`localhost` のような名前は、終了コード `3` のエラーとする。ポートに `0` を指定した場合は、OS が空いているポートを選ぶ。
  * インスタンス全体を閲覧するコマンドであるため、`--tenant`（`OSMIA_TENANT`）を指定した場合は終了コード `3` のエラーとする。フラグでない引数も終了コード `3` のエラーとする。
* **起動出力と終了：** 待ち受けを始めたら、`--format json` では `address`（`<host>:<port>`）と `url`（`http://<host>:<port>`）を持つ 1 つの JSON オブジェクトを 1 行で標準出力へ書く。`--format table` の表示文面は約束しない。起動後にサーバーが一時的に応答しなくなった場合（再起動やリーダー交代など）はプロセスを止めず、画面上にエラーを表示して回復後に再開する。`SIGTERM` または `SIGINT` を受けたら、待ち受けと接続を閉じて終了コード `0` で終了する。
* **HTTP の安全性と秘密の保護：** ブラウザからは `GET` と `HEAD` だけを受け付け、それ以外のメソッドはステータスコード `405` で断る。`Host` ヘッダが待ち受けアドレスと一致しないリクエストおよびクロスサイトの取得（`Sec-Fetch-Site: cross-site`）はステータスコード `403` で断る。`--token` の値は `osmia ui` プロセス内だけで保持し、ブラウザへ送らない。テーブルの行、Stream のイベント、DLQ の中身などのデータの値は取得・表示しない。
* **表示する内容：** 次の 5 つの領域を、操作ボタンを持たない読み取り専用の画面として表示する。画面の見た目、HTML / CSS / JavaScript、およびブラウザ向けの HTTP パスの形は約束しない（[互換性](operations.ja.md#互換性)）。
  * **ホーム：** 要注意の状態（応答しないノード、リーダー不在シャード、ディスク空きの不足と見込み、バックアップ遅延、JWKS 取得失敗、接続ワーカーが `0` で未処理イベントがある Consumer、DLQ のイベント）の要約、および選択した期間（直近 1 時間・24 時間・14 日）の資源・稼働量の推移（[`system.node_metrics`](system-views.ja.md#systemnode_metrics)）と上位の文の統計。
  * **クラスタ・サーバー：** バージョンとアップグレード（`finalized`）の状態、バックアップの遅延、外部 JWT 発行元の鍵取得状態（[`system.server`](system-views.ja.md#systemserver)、[`system.token_issuers`](system-views.ja.md#systemtoken_issuers)）、ノードごとの死活・資源・ディスク空き（[`system.cluster`](system-views.ja.md#systemcluster)）、シャードごとのリーダー・レプリカ・分割・ピン留めの状態（[`system.shards`](system-views.ja.md#systemshards)）。
  * **クエリ：** 実行中のクエリとトランザクション（[`system.queries`](system-views.ja.md#systemqueries-と-kill-query)）、および期間内の文の統計（[`system.statement_stats`](system-views.ja.md#systemstatement_stats)）。
  * **イベント・定期実行：** Schedule の状態・前回と次回の予定時刻・スキップ数・送り先 Stream と一致する Consumer（[`system.schedules`](system-views.ja.md#systemschedules)）、Consumer の接続ワーカー数・未処理数・最古の待ち時間・順序キー待ち・DLQ 件数と大きさ（[`system.consumers`](system-views.ja.md#systemconsumers)）、Stream の使用率・時刻指定の予約イベント・どの Consumer にも一致しないイベント（[`system.streams`](system-views.ja.md#systemstreams)）。
  * **データ・テナント・ジョブ：** テーブルごとの行数・大きさ・`TTL` 設定（[`system.tables`](system-views.ja.md#systemtables)）、テナントごとのテーブル容量と Consumer の待ち・DLQ（[`system.table_tenants`](system-views.ja.md#systemtable_tenants)、[`system.consumer_tenants`](system-views.ja.md#systemconsumer_tenants)）、バックグラウンドのジョブの進捗（[`system.jobs`](system-views.ja.md#systemjobs)）。

## `osmia export` と `osmia import`

```sh
# 稼働中の開発 DB から、新しく起動した --in-memory サーバーへ丸ごと写す
osmia export | osmia import --addr 127.0.0.1:17600

# 特定のテナントに絞って写す（定義・記録の表・共有テーブルは含まれる）
osmia export --tenant tenant_42 | osmia import --addr 127.0.0.1:17600

# ファイルに書き出し、ファイルから読み込む
osmia export > seed.jsonl
osmia import --addr 127.0.0.1:17600 -f seed.jsonl
```

稼働中のサーバーから公開している gRPC API だけを使って定義・マイグレーションの記録・テーブルの行を読み出し、空の DB へそのままアプリを動かせる状態で写す。開発中の DB から作業用の [`--in-memory`](operations.ja.md#開発とテスト) インスタンスへ状態を写す用途、特定のテナントの不具合を手元で再現する用途、および結合テストの初期データをファイルとして保存・投入する用途を担う。災害復旧のためのバックアップ手段ではない（[ローカル操作コマンド](#ローカル操作コマンド)）。

### 写すものと写さないもの

* **写すもの：**
  * [`osmia schema inspect`](migrations.ja.md#osmia-schema-inspect) が出力するすべての定義（名前空間、ロール、通常テーブル、Append-Only テーブル、Stream、Consumer、Schedule、権限）と、Consumer および Schedule の一時停止の状態（[一時停止](consumers.ja.md#一時停止)、[一時停止](schedules.ja.md#一時停止)）
  * マイグレーションの記録の表（[記録](migrations.ja.md#記録)）と、その行（投入先には `job_id` を `NULL` として書く）
  * `TENANT KEY` を宣言していない共有テーブルのすべての行
  * `TENANT KEY` を宣言したテーブルの行。`--tenant` を指定した場合はそのテナントの行だけを、省略した場合はすべてのテナントの行を写す
* **写さないもの：**
  * トークン、トークンの発行元
  * 組み込みのロール、`system` の名前空間
  * Consumer の `start_at`
  * Stream のイベント（まだ見えていない時刻指定イベントと DLQ のイベントを含む）、Consumer の配信状態、Schedule の最後に数えた予定の時刻、冪等キー、ジョブの記録、文の統計、ノードの指標の履歴
  * 削除された行によって最大の行の値より先へ進んでいた分の[自動採番](tables.ja.md#自動採番)のカウンタ（投入先のカウンタは、投入した行の最大値まで進む）

### `osmia export`

* 出力は、`--format` の値にかかわらず、1 行 1 JSON オブジェクト（JSON Lines）のストリームとして標準出力へ書き出す。エラーや進捗表示は標準エラー出力へ書く。
* ストリームの先頭に開始の行を書き、すべての出力が終わったときにだけ末尾へ完了の行を書く。途中で失敗した場合は完了の行を書かずに即座に終了コード `1` で終了する。
* 実行を始める前に、未完了（`RUNNING` または `PAUSED`）の DDL のジョブがないこと、および記録の表がある場合はすべての行の状態が `APPLIED`（[記録](migrations.ja.md#記録)）であることを確かめる。満たさない場合は、何も適用されていない途中の定義や移行途中の行を写さないため、エラー（終了コード `1`）とする。
* **スナップショットの一貫性：** 定義はシステムビューから読む。共有テーブル（記録の表を含む）の行は、テナント ID を指定しない 1 つの対話型トランザクションのスナップショット上で[ページング](api.ja.md#ページング)を用いて読み取り、コミットせずに閉じる。`TENANT KEY` を宣言したテーブルの行は、テナントごとにそのテナント ID を指定した 1 つの対話型トランザクションのスナップショット上でページングを用いて読み取り、コミットせずに閉じる。共有テーブル内および各テナント内の読み取りがそれぞれ単一のスナップショットに固定され、[リンク](tables.ja.md#リンク)はテナントや共有テーブルをまたがない（[リンクとテナント](tenants.ja.md#リンクとテナント)）ため、並行の書き込みがあってもリンクの整合性は保たれる。
* **値の表現と順序：** 列の型と値を精度の欠損なく保持する（`BYTES` は Base64 で符号化する）。[生成列](tables.ja.md#生成列)の値は出力しない（投入先で再計算される）。通常テーブルの行は、非 `Nullable` のリンクの依存順に従って親のテーブルから先に出力する。`Nullable` のリンクによる循環（自己参照を含む）がある場合は、そのリンク列を `NULL` として行を先に出力し、参照先の行を出力した後に同じスナップショットからリンク列の更新行を出力する。これにより、`osmia import` はストリームを先頭から 1 回読むだけでメモリに行を溜めずに投入できる。
* **必要な権限：** システムビュー（ロールと権限のビューを含む）を読む権限、共有テーブル（記録の表を含む）と対象の `TENANT KEY` テーブルの `SELECT` 権限、および `TENANT KEY` テーブルが 1 つ以上ある場合は対話型トランザクションにテナント ID を指定するための `ANY TENANT` 権限（`--tenant` を省略した場合は [`system.table_tenants`](system-views.ja.md#systemtable_tenants) から全テナントを読む権限も）を要する。

### `osmia import`

* `-f <ファイル>`、または端末でない標準入力から、`osmia export` が出力したストリームを読み込んで適用する。`-f` を指定せず標準入力が端末である場合、`-f` 以外の独自フラグや位置引数を渡した場合、または `--tenant`（環境変数 `OSMIA_TENANT` を含む）を指定した場合は、終了コード `3` のエラーとする。
* **空の DB の検査：** 適用を始める前に、接続先の DB が空であることを確かめる。空であるとは、組み込みの名前空間（`public` と `system`）以外の名前空間がなく、テーブル、Stream、Consumer、Schedule、および `GRANT` が 1 つもなく、組み込みのロール以外のロールがない状態を指す（[最初の管理者](security.ja.md#最初の管理者)のトークンなど、既存のトークンとトークンの発行元はあってよい）。空でない場合は、既存の DB を誤って書き換える事故を防ぐため、何も書き込まずに終了コード `1` で終了する。
* **入力の検証と上限：** 先頭の開始の行がない場合、形式が不正な場合、1 行が `64 MiB` を超える場合、または末尾の完了の行を読む前に入力が終わった場合は、終了コード `1` のエラーとする。パイプ（`osmia export | osmia import`）で前段の `osmia export` が途中で失敗した場合も、完了の行がないため必ず非ゼロで終了する。
* **適用の順序と途中失敗：** 定義を DDL の一括トランザクションで作成し（テーブル間の相互の `Nullable` リンクは同じ DDL トランザクション内の `ALTER TABLE ... ADD COLUMN` で作成する。[変更できるもの](schema-changes.ja.md#変更できるもの)）、一時停止していた Consumer と Schedule を `Control` で一時停止にしたうえで、記録の表・共有テーブル・各テナントの行を[大きさと時間の上限](limits.ja.md#大きさと時間の上限)に収まる塊に分けて一括トランザクション（パラメータ付き `INSERT` / `UPDATE` と構造化 `AppendBatch`）で書き込む。複数のトランザクションに分けて実行するため、途中で失敗した場合は即座に終了コード `1` で終了し、それまでに確定した定義や行は残る。やり直す場合は、空の DB に対して最初から実行し直す。
* **必要な権限：** ロールまたは `GRANT` を含む場合は `admin` ロールを要する。それ以外の場合は、含まれる定義を作成する権限、一時停止の運用制御を行う権限、対象のテーブルへの `INSERT`（循環する `Nullable` リンクがある場合は `UPDATE` も）の権限、およびテナントの行を含む場合は `ANY TENANT` 権限を要する。

## `osmia ready`

```sh
# ローカルで待ち受けているサーバーの準備完了を確かめる
osmia ready

# アドレスとプライベート CA を指定して確かめる
osmia ready --addr 10.0.0.11:7600 --tls-ca /etc/osmia/ca.crt
```

```yaml
# Docker Compose（シェルや curl のない最小イメージでは CMD 配列形式で指定する）
healthcheck:
  test: ["CMD", "osmia", "ready"]
```

稼働中のサーバーの [`/readyz`](operations.ja.md#エンドポイントと認証) に HTTP（または HTTPS）の `GET` を送り、このノードがリクエストを受け付けられる状態かを終了コードで返す（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。コンテナ内部でコマンドを実行するヘルスチェック（Docker Compose や ALB なしのコンテナ実行基盤）や、起動待ちスクリプトで使う。

* **応答と終了コード：** ステータスコード `200` が返った場合は、`--format` の値にかかわらず標準出力にも標準エラー出力にも何も書かずに終了コード `0` で終了する。`200` 以外の応答（起動中の `503` や `3xx` のリダイレクトを含む）、接続の失敗、TLS 証明書の検証の失敗、または時間切れの場合は、理由を標準エラー出力へ書いて終了コード `1` で終了する。リダイレクトには従わない。
* **時間切れ：** 1 回の確認は、接続から応答を受け取るまでで 5 秒で打ち切る。
* **接続先とオプション：** `--addr`、`--tls-ca`、`--insecure` は[リモート操作コマンド共通](#リモート操作コマンド共通)に従う。`/readyz` は認証を要しないため、`--token`（`OSMIA_TOKEN`）と `--tag`（`OSMIA_TAG`）が指定されていてもリクエストには送らない（同じ環境変数を設定したまま後続の `osmia migrate up` などの前段で呼び出せるよう、エラーにはしない）。ノード全体を確かめるコマンドであるため、`--tenant`（`OSMIA_TENANT`）を指定した場合は終了コード `3` のエラーとする。独自フラグやフラグでない引数も終了コード `3` のエラーとする。

## `osmia version`

```sh
# 人が読む形で表示する
osmia version

# JSON で出力する
osmia version --format json
```

* 設定を読まない。設定ファイルも、`--format` と `OSMIA_FORMAT` 以外の環境変数も、読まない。ディスク、イメージの中、デプロイに失敗した環境にあるバイナリでも、どのビルドかを答えられるようにするためである。
* 受け付けるフラグは、`--format` だけである。それ以外のフラグと、フラグでない引数は、エラーとする。終了コードは `3` である（[安全規則と終了コード](#安全規則と終了コード)）。
* 出力の項目は、次の表のとおりである。

| 項目 | 内容 |
| --- | --- |
| `version` | バージョン（[バージョンの付け方](operations.ja.md#バージョンの付け方)） |
| `feature_level` | このバイナリが持つ、最も新しい機能レベル |
| `format_version` | このバイナリが書く、最も新しいディスクフォーマットの版 |
| `commit` | ビルドしたコミット。分からない場合は `unknown` |
| `go_version` | ビルドに使った Go の版（例：`go1.26.1`）。Unicode のデータの版は、Go の版で決まる |
| `tzdata_version` | バイナリに含めたタイムゾーンの規則の版（[組み込みのデータ](operations.ja.md#組み込みのデータ)） |
| `unicode_version` | バイナリに含めた Unicode のデータの版 |

* `--format json` は、表の項目を持つ 1 つの JSON オブジェクトを、1 行で標準出力へ書く。`feature_level` と `format_version` は数、それ以外は文字列である。

## 安全規則と終了コード

* 影響が大きい対人操作（`osmia dlq redrive`、`osmia dlq delete`、`osmia finalize`、`osmia cluster remove`）は、対象や影響内容を表示して確認プロンプトを求める。
* `--dry-run` に対応するコマンド（`osmia dlq redrive`、`osmia dlq delete`）は、対象件数と内訳を表示するだけで実行せずに終了する。`osmia migrate up` の `--dry-run` は、実行して取り消す（[`osmia migrate up`](migrations.ja.md#osmia-migrate-up)）。
* 非対話環境（スクリプトや CI）では確認プロンプトを自動で承認せずエラー終了する。確認を省略する場合は `--yes` を明示する。
* 終了コードの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`exit_codes`）にある。

* 終了コード `2` の規則は、[終了コード](errors-and-logs.ja.md#終了コード)にある。
