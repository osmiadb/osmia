# CLI

サーバーと CLI は 1 つのバイナリ `osmia` にまとめる（[起動と設定](operations.ja.md#起動と設定)）。引数なしで実行するとサーバーとして起動し、サブコマンドで CLI の操作を行う。

## コマンドの一覧

### リモート操作コマンド

公開している gRPC API のみを使い、稼働中のサーバーに対して実行する。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`remote_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia sql`：[`osmia sql`](#osmia-sql)
  * `osmia ui`：[`osmia ui`](#osmia-ui)
  * `osmia migrate up`：[`osmia migrate up`](migrations.ja.md#osmia-migrate-up)
  * `osmia migrate status`：[`osmia migrate status`](migrations.ja.md#osmia-migrate-status)
  * `osmia schema inspect`：[`osmia schema inspect`](migrations.ja.md#osmia-schema-inspect)
  * `osmia jobs`、`osmia jobs wait`：[ジョブ](jobs.ja.md)
  * `osmia dlq redrive`：[再投入](consumers.ja.md#再投入)
  * `osmia dlq delete`：[削除](consumers.ja.md#削除)
  * `osmia cluster add`、`osmia cluster remove`、`osmia cluster transfer-leader`、`osmia cluster pin-tenant`、`osmia cluster unpin-tenant`、`osmia cluster add-learner`、`osmia cluster remove-learner`：[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)
  * `osmia finalize`：[アップグレード](operations.ja.md#アップグレード)

### ローカル操作コマンド

データディレクトリを直接操作するため、同じバイナリ内のストレージエンジンを使用する。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`local_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia status`、`osmia upgrade-check`：[アップグレード](operations.ja.md#アップグレード)
  * `osmia restore`：[バックアップと復元](operations.ja.md#バックアップと復元)
  * `osmia create-admin-token`：[最初の管理者](security.ja.md#最初の管理者)

* 論理ダンプ・インポート専用のコマンド（SQL ダンプ等）は持たない。バックアップと復元は物理的なチェックポイントと WAL を使う `osmia restore` に一本化し、アドホックなデータ抽出には `osmia sql --format json` を使う。`osmia schema inspect` が出力するのは、定義だけである。行とイベントは、出力しない。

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
* **非対話モード：** `-c "<SQL>"`、`-f <ファイル>`、または標準入力から SQL を読み込んで実行する。文の途中で失敗した場合は即座に非ゼロで終了する。
* **運用制御の文：** `Control` で送る（[文の送り方](sql.ja.md#文の送り方)）。トランザクションの中（`BEGIN` の後）には、書けない。
* **ページング：** 既定（`--page-size` 省略）では、`Query` ストリーム（1 つのスナップショット、gRPC フロー制御）を使う。`--page-size <n>`（1 以上の整数。1 未満は終了コード `3` のエラー）を指定した場合は、`SELECT`（および `SELECT` に対する `EXPLAIN`）に[ページング](api.ja.md#ページング)を使う（対話型トランザクションの `BEGIN` の中では `SqlStep` に `page_size` を付けて同じスナップショット上をたどる）。対話モードのトランザクション外ではスクロールに応じて 1 ページずつ `Query` RPC を完結させてスナップショットを解放し、非対話モードでは `next_page_token` が空になるまでページごとに最新のスナップショットを取り直しながら連続出力する（5 分を超える大量データの抽出に使う）。`--page-token <token>` をあわせて指定すると、1 つの文の実行をそのトークンの位置から開始する（`--page-size` なしで `--page-token` を指定した場合や、複数の文を含む入力に `--page-token` を指定した場合は終了コード `3` のエラーとする）。
* **出力形式：** `--format table` は人向けの表形式、`--format json` は 1 行 1 レコードの JSON Lines 形式で標準出力へ書き出す。エラーや進捗表示は標準エラー出力へ書く。
* `--format json` の値は、`json_object` が値を JSON にする対応（[JSON](expressions.ja.md#json)）で書く。`STRING` 以外のキーを持つ `Map` は、キーの JSON の値を文字列にしたものをキーとするオブジェクトにする（`INT64` の `1` は `"1"`、`BYTES` は Base64）。
* 数値は、型の文字列の形のとおり、すべての桁を書く。そのため、出力は正確である。ただし、JSON の数値を 64 ビットの浮動小数点数にする読み手は、大きな `DECIMAL`、`INT64`、`UINT64` の桁を失うことがある。そのような値を文字列として読むには、クエリの中で `STRING` に `CAST` する。
* `--format table` の値の書き方は約束しない。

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
