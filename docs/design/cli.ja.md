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
  * `osmia clone --from <アドレス>`：[`osmia clone`](#osmia-clone)
  * `osmia jobs`、`osmia jobs wait`：[ジョブ](jobs.ja.md)
  * `osmia dlq redrive`：[再投入](consumers.ja.md#再投入)
  * `osmia dlq delete`：[削除](consumers.ja.md#削除)
  * `osmia cluster add`、`osmia cluster remove`、`osmia cluster transfer-leader`、`osmia cluster pin-tenant`、`osmia cluster unpin-tenant`、`osmia cluster add-learner`、`osmia cluster remove-learner`：[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)
  * `osmia auth sync`：[`osmia auth`](#osmia-auth)（外部の JWT を作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）
  * `osmia finalize`：[アップグレード](operations.ja.md#アップグレード)
  * `osmia ready`：[`osmia ready`](#osmia-ready)

### ローカル操作コマンド

データディレクトリを直接操作するため、同じバイナリ内のストレージエンジンを使用する。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`local_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia status`、`osmia upgrade-check`：[アップグレード](operations.ja.md#アップグレード)
  * `osmia restore`：[バックアップと復元](operations.ja.md#バックアップと復元)
  * `osmia takeover`：[`osmia takeover`](#osmia-takeover)
  * `osmia clone`：[`osmia clone`](#osmia-clone)（`--from` にサーバーアドレスまたは停止中データディレクトリを取り、`--data-dir` に静止状態の新しいデータディレクトリを作る）
  * `osmia create-admin-token`：[最初の管理者](security.ja.md#最初の管理者)

* バックアップからの任意時点への完全な復元は `osmia restore` で行い、復元したディレクトリで同じ送り先のバックアップを続けるには [`osmia takeover`](#osmia-takeover) を使う。`--backup-url` を経由せずに稼働中サーバーまたは停止中データディレクトリから静止状態（`background_paused = TRUE`）の独立インスタンスを丸ごと複製する用途には [`osmia clone`](#osmia-clone) を使う。稼働中のサーバーから定義・マイグレーションの記録・テーブルの行を空の DB へ論理的に写す用途、および一時復元・複製したインスタンスから特定のテナントだけを書き出して稼働中の DB へ上書き復元する用途には [`osmia export` と `osmia import`](#osmia-export-と-osmia-import) を使い、アドホックなクエリ結果の抽出には [`osmia sql --format json`](#osmia-sql) を使う。`osmia schema inspect` が出力するのは定義だけであり、行とイベントは出力しない。

### ファイルだけを使うコマンド

サーバーにも、データディレクトリにも、触れない。同じバイナリの中のエンジンを、メモリだけで動かす（[全体の形](migrations.ja.md#全体の形)）。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`file_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia migrate diff`：[`osmia migrate diff`](migrations.ja.md#osmia-migrate-diff)
  * `osmia migrate new`：[手で書くファイル](migrations.ja.md#手で書くファイル)
  * `osmia migrate rebase`：[`osmia migrate rebase`](migrations.ja.md#osmia-migrate-rebase)
  * `osmia migrate validate`：[`osmia migrate validate`](migrations.ja.md#osmia-migrate-validate)
  * `osmia fmt`：[`osmia fmt`](#osmia-fmt)（マイグレーションを作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）
  * `osmia lint`：[`osmia lint`](#osmia-lint)（マイグレーションを作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）
  * `osmia auth check`：[`osmia auth`](#osmia-auth)（マイグレーションを作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）
  * `osmia query check`：[`osmia query check`](#osmia-query-check)（静的クエリ検証を作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）

* これらのコマンドは、リモート操作コマンド共通のオプションも、ローカル操作コマンド共通のオプションも、使わない。

### バイナリだけを使うコマンド

サーバーにも、データディレクトリにも、ファイルにも、触れない。コマンドの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`binary_commands`）にある。

* 各コマンドの仕様は、次の節にある。
  * `osmia auth keygen`：[`osmia auth`](#osmia-auth)（テナントの遮断を作る Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）
  * `osmia version`：[`osmia version`](#osmia-version)
  * `osmia help`：[`osmia help`](#osmia-help)

## 共通オプションと環境変数

優先順位はサーバー設定と同じく、コマンドラインフラグ、環境変数の順とする。

### リモート操作コマンド共通

一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`remote_options`）にある。

* **TLS と平文の選択：**
  * `--addr` のホストがループバックアドレス（`127.0.0.0/8`、`::1`）または `localhost` の場合は、`--tls-ca` を指定したときだけ TLS（指定した CA でサーバー証明書を検証）を使い、指定しないときは平文で接続する。
  * `--addr` のホストがそれ以外の場合は、既定で TLS（`--tls-ca` を指定したときはその CA、指定しないときは OS が信頼する CA でサーバー証明書を検証）を使い、`--insecure` を指定したときだけ平文で接続する。
  * `--tls-ca` と `--insecure`（`true`）を同時に指定した場合は、終了コード `3` のエラーとする。
* `--tenant [<型名>:]<ID>`（環境変数 `OSMIA_TENANT`）は、リクエストの `tenant`（`TenantKey`）を指定する。`<型名>` は `<名前空間>.<型名>`（`.` を省略した場合は `public.<型名>` として解決する。[`CREATE TENANT TYPE`](types.ja.md#テナント型)）、`<ID>` はそのテナント型の [テナント ID](tenants.ja.md#テナント-id) である。値は最初の `:` で `<型名>` と `<ID>` に分ける。`<型名>`・`<ID>` のいずれかが空の値は、終了コード `3` のエラーとする。`:` がない値は `<ID>` だけとし、`type` を空にした `TenantKey` を送る（インスタンスのテナント型がちょうど 1 つのときに使える。[テナント ID](tenants.ja.md#テナント-id)）。そのため、`:` を含むテナント ID には `<型名>:` を付ける。
* `--fence-token <値>`（環境変数 `OSMIA_FENCE_TOKEN`）は、[`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) で遮断した単一テナントを操作するリクエスト（`Query`・`ExecuteTx`・`Transaction`・`StartJob`・`ControlJob`）の `fence_token` を指定する。空でない値が正規形式（`osmia_fence_<43文字>`）を満たさない場合は、送信前に終了コード `3` のエラーとする。単一テナントのリクエストを送らないコマンド（`--tenant` を指定しない `osmia jobs` / `osmia jobs wait` や `--cross-tenant` 指定時を含む）、および自身で遮断トークンを生成して管理するコマンド（[`osmia export` と `osmia import`](#osmia-export-と-osmia-import)）に指定した場合も、終了コード `3` のエラーとする（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。
* `--tag` が付ける `tag` は、[`tag`](api.ja.md#tag)にある。

* **`osmia restore` の既定静止と `osmia takeover` の `stamp` / `TASK` `receipt` 無効化：** `osmia restore` は既定で `background_paused = TRUE` のデータディレクトリを作成し、`osmia restore` の `--quiesce` フラグは持たない（サーバー起動の `osmia --quiesce` は維持する）。`osmia takeover` は既定では静止起動にしないが、歴史の切り替えに伴い Meta Shard の `stamp` 署名鍵を作り直し、前の歴史の `stamp` を無効化する。前の歴史の `TASK` の `receipt` 無効化は、`TASK` 配信を実装する Milestone で行う（計画：[ロードマップ](../roadmap.ja.md)）（[バックアップと復元](operations.ja.md#バックアップと復元)、[引き継ぎ](operations.ja.md#引き継ぎ)）。

### ローカル操作コマンド共通

一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`local_options`）にある。

* [`osmia takeover`](#osmia-takeover) は、この一覧のオプションを取らない。同じ名前の `--data-dir` を、自分のフラグとして持つ。

## `osmia sql`

```sh
# 対話シェルを起動する
osmia sql --addr 10.0.0.11:7600

# 1 文だけ実行して JSON Lines で出力する
osmia sql -c "SELECT * FROM system.tables" --format json

# ファイルから実行する
osmia sql -f schema.sql
```

* **対話モード：** 引数なしで端末に接続しているときに起動する。`BEGIN [CATALOG | [READ ONLY] [FOR TENANT [<型名>] '<ID>']]`（`<型名>` は `<名前空間>.<型名>`、または `public` を補う `<型名>`。省いた場合は `type` を空にして送る。[対話型トランザクションでの指定](tenants.ja.md#対話型トランザクションでの指定)）、`COMMIT`、`ROLLBACK` でトランザクションを操作できる。途中で終了または切断した場合は、未コミットのトランザクションをロールバックする。
  * **編集と補完：** 複数行の編集、構文ハイライト、および入力補完（SQL の予約語、組み込み関数、`system` 名前空間のビュー、および接続先から取得できた名目型・テーブル・`EVENT`・`TASK`・Stream・Queue・列・制約名（`PRIMARY KEY`・`UNIQUE`・`FOREIGN KEY` を含む。`@<table><key>` の候補キー列組補完にも用いる）・旧リンク・Consumer・Schedule の名前。旧リンクと `system.links` は Milestone 58 で廃止）を行う。接続先のオブジェクト名・列名・制約名の取得には、テナントを指定しない読み取り専用の `Query`（Meta Shard のスキーマカタログ定義ビューのみを参照し、データシャードへファンアウトしない）だけを使い、対話中のトランザクションとは独立に実行する。システムビューを読む権限がない場合（テナントに縛られた JWT を含む）や一時的な失敗が起きた場合はエラーにせず、静的な候補だけで補完を続ける。
  * **中断（`SIGINT`）と対話トランザクションのアボート状態：** 入力中に `SIGINT` を受けた場合は現在の入力だけを取り消してプロンプトへ戻る（開いているトランザクションは維持する）。文の実行中に `SIGINT` を受けた場合は、その実行を中断してプロンプトへ戻る（セッションは終了しない）。対話モードのトランザクション（`BEGIN [READ ONLY]`・`BEGIN [READ ONLY] FOR TENANT`・`BEGIN CATALOG`）の中で文がエラーになった場合、または文の実行中に `SIGINT` を受けて中断した場合は、サーバー上の `Transaction` ストリームをただちに閉じてスナップショットを解放（`BEGIN CATALOG` では溜めた文を破棄）してその旨を標準エラー出力へ書いたうえで、黙ってトランザクション外の自動コミット状態へ戻さず**アボート済みトランザクション状態**へ遷移する。アボート済みトランザクション状態の間は、`ROLLBACK`（正常にブロックを閉じて通常プロンプトへ戻る）または `COMMIT`（アボートによりロールバックされた旨のエラーを標準エラー出力へ書いてブロックを閉じ、通常プロンプトへ戻る）が入力されるまで、後続のすべての文をサーバーへ一切送らずにエラーとして拒否する。これにより、複数行を貼り付けたときに途中の文が失敗しても残りの文が単発で自動コミットされる事故を防ぐ。
  * **履歴：** 対話モードの入力履歴はセッション内で検索・再利用でき、既定では `$XDG_STATE_HOME/osmia/sql_history`（`$XDG_STATE_HOME` が未設定または空の場合はホームディレクトリ配下の `.local/state/osmia/sql_history`）へ所有者のみ読み書き可能（権限 `0600`）なファイルとして保存する。履歴ファイルへ書き込めない環境（読み取り専用のファイルシステムやホームディレクトリ未設定など）では、起動を止めずにセッション内だけで履歴を保持する。`--no-history` を指定した場合は、履歴ファイルの読み込みも書き込みも行わない（非対話モードで `--no-history` を指定した場合は終了コード `3` のエラーとする）。
  * **プロンプトと色の抑止：** プロンプトには、対話型トランザクションの状態（通常・開いている状態・アボート済み状態）と指定中のテナント（型と ID）を表示する。環境変数 `NO_COLOR` が空でない値で設定されている場合は、ANSI カラーを出力しない。
* **非対話モード：** `-c "<SQL>"`、`-f <ファイル>`、または標準入力から SQL を読み込んで実行する。文の途中で失敗した場合は即座に非ゼロで終了する。非対話モードでは、プロンプト、ANSI カラー、構文ハイライト、補完用のクエリ、および履歴ファイルの読み書きを行わない。
* **運用制御・ジョブ制御の文：** 運用制御は `Control`、ジョブ制御（`{ PAUSE | RESUME | KILL } JOB`）は `ControlJob` で送る（[文の送り方](sql.ja.md#文の送り方)）。トランザクションの中（`BEGIN` の後、および `BEGIN CATALOG` の後）には、書けない。
* **データトランザクション・カタログトランザクション・`--tenant` の明示的な分離：**
  * `--tenant` を指定していないセッションでは、`BEGIN [READ ONLY]` で単一 Global Shard の対話型 `Transaction`（`GLOBAL` テーブル・`SHARED` テーブル・グローバル Stream・グローバル Queue・グローバル Consumer・Schedule、および `READ ONLY` 指定時は `unsettled_events()`・`system.auto_increments` を含む読み取り専用スナップショット）を、`BEGIN [READ ONLY] FOR TENANT [<型名>] '<ID>'` で指定テナントの担当 Tenant Shard の対話型 `Transaction` を、最初の文を覗き見せずに即座に開始する。その中に DDL や認証・権限の文、`START JOB`、`CROSS TENANT` クエリ（`READ ONLY` 指定時は書き込み文も）を書いた場合は `INVALID_REQUEST` となる。
  * `--tenant` を指定したセッションはその単一テナント専用に固定され、`BEGIN [READ ONLY]` はそのテナントの `Transaction` を開始する。誤操作を防ぐため、`--tenant` 指定セッションでは `CROSS TENANT` クエリ、`START JOB ALTER TABLE`、`START JOB CROSS TENANT`、インスタンス・クラスタ単位の運用制御（`Control`）、`BEGIN CATALOG`、別テナントを指す `BEGIN [READ ONLY] FOR TENANT`、および `--tenant` と `<型名>` の有無が違う `BEGIN [READ ONLY] FOR TENANT`（同じテナントを指すかどうかは、サーバーがテナント型を決めるまで分からないため）を送信前にエラーとして拒否する（単一テナントの `StartJob` および `ControlJob` はその `tenant` を添えて実行できる）。
  * 複数の即座に完了する DDL や認証・権限の文を 1 回で原子的に確定したいときは、`BEGIN CATALOG;` を明示する（`--tenant` との併用はエラー）。`ExecuteCatalogTx` はトランザクション末尾で全体の整合を検査する単一 RPC（[参照されている列](schema-changes.ja.md#参照されている列)、[組み込みのロール](security.ja.md#組み込みのロール)）であるため、`osmia sql` は各文の入力時点で組み込みパーサによる構文・上限・カタログ非依存の静的規則（[`osmia lint`](#osmia-lint) の `--declaration` なしと同じ検査）および文の区分（即座に完了する DDL・認証と権限の文のみを許し、データ DML・`SELECT`・`START JOB`・`ControlJob`・`Control`・`EXPLAIN`・入れ子の `BEGIN` は `INVALID_REQUEST` とする）をその場で検査してクライアント側で溜め、`COMMIT` で 1 回の `ExecuteCatalogTx` として送って各文の結果を出力する。1 文も溜めずに `COMMIT` した空の `BEGIN CATALOG; COMMIT;` は `ExecuteCatalogTx` と同じく `INVALID_REQUEST` とし、`COMMIT` 時のエラーはサーバーが返す `stepIndex` と `sqlOffset` を手元の文と突き合わせて該当する文と位置を表示する（`ROLLBACK` では何も送らずに破棄し、途中の検査でエラーになった場合は対話モードでは上のアボート済みトランザクション状態へ遷移し、非対話モードでは即座に非ゼロで終了する）。
  * `BEGIN` の外で単発の文を実行するときは、文の区分に応じて `Query`（通常の `SELECT` / `EXPLAIN`、および `--tenant` なしでの `CROSS TENANT` クエリ）、`Control`（`--tenant` なしでの運用制御）、`ControlJob`（`{ PAUSE | RESUME | KILL } JOB`。`--tenant` 指定時はその単一テナント DML ジョブとして `tenant` を添えて送り、省略時は非テナントジョブとして送る）、`ExecuteCatalogTx`（即座に完了する DDL・認証と権限）、`StartJob`（`START JOB` で始まるジョブ起動文。`--tenant` 指定時は単一テナント DML ジョブとしてその `tenant` を添えて送り、省略時は先頭トークンに応じて Meta Shard または Global Shard へ送って `job_id` を出力する）、または `ExecuteTx`（`--tenant` なしでは Global Shard、`--tenant` 指定では担当 Tenant Shard）で送る。
  * `--fence-token <値>`（`OSMIA_FENCE_TOKEN`）を指定したセッションでは、`--tenant [<型名>:]<ID>` 指定時の単一テナント向け `Query`・`ExecuteTx`・`Transaction`（`BeginTx`）・`StartJob`・`ControlJob`、および `--tenant` 未指定時の `BEGIN [READ ONLY] FOR TENANT [<型名>] '<ID>'` にその `fence_token` を添付する。`fence_token` を持たない操作（`Control`、`ExecuteCatalogTx` / `BEGIN CATALOG`、`START JOB ALTER TABLE`、`START JOB CROSS TENANT`、`CROSS TENANT` クエリ、および `--tenant` 未指定時の `BEGIN [READ ONLY]` や単発文）は、`fence_token` を誤って無関係な操作と組み合わせないよう送信前にエラーとして拒否する。
* **名前付きパラメータ（`-p <名前>=<式>` / `--param <名前>=<式>`）：** 文の名前付きパラメータ `$<名前>` に値を与える。何度でも指定でき、`-p` と `--param` は同じパラメータの集まりに加わる。最初の `=` の前が名前で、名前は先頭の `$` を付けずに[名前の規則](limits.ja.md#名前の規則)のとおりに書く。`<式>` には定数だけを書ける。定数は、`NULL`、真偽値、数値（前に `-` を付けたものを含む）、文字列、`X'...'`、型付きリテラル、名目型でないスカラー型への `CAST(<定数> AS <型>)`、および定数を並べた `ARRAY[...]`・`STRUCT(...)`・`MAP[...]` である。列、パラメータ、関数、演算子、および副問い合わせを含む式は書けない。値の型は、[定数リテラルの型](types.ja.md#定数リテラルの型)のとおりに式の形で決まり、送り先の列の型には合わせない（[暗黙の型変換の禁止](types.ja.md#暗黙の型変換の禁止)）。たとえば `-p id=1` は `INT64` の値を送るので、`UINT64` の列には `-p 'id=CAST(1 AS UINT64)'` と書く（`-p id=1` は `TYPE_MISMATCH` になる）。
  * `=` のない値、規則に合わない名前、2 回以上与えた名前、および定数でない式は、何も送らずに終了コード `3` のエラーとする。非対話モードでは、すべての文が構文解析できるときに、どの文も参照しないパラメータも終了コード `3` のエラーとする。構文解析できない文がある場合は、そのまま送り、サーバーが構文のエラー（`SQL_SYNTAX`）を返す。
  * 各文には、その文が参照するパラメータだけを `params` に入れて送る（[実行規則](sql.ja.md#実行規則)は、文が参照しないパラメータを `INVALID_REQUEST` とする）。与えなかったパラメータは未指定（Omitted）として送る。`ExecuteCatalogTx` で送る文には、パラメータを送らない。エラーの出力には、パラメータの値を書かない。
  * 対話モードでは、文の途中でない行に、次のコマンドを書ける。`\param <名前> <式>` はパラメータを設定する（`<式>` の後の `;` は省いてもよい）。`\unset <名前>` はパラメータを取り除き、`\unset *` はすべてを取り除く。`\params` は設定中のパラメータを標準エラー出力へ書く。コマンドの誤りは標準エラー出力へ書き、セッションは続ける。
* **ページング：** 既定（`--page-size` 省略）では、`Query` ストリーム（1 つのスナップショット、gRPC フロー制御）を使う。`--page-size <n>`（1 以上の整数。1 未満は終了コード `3` のエラー）を指定した場合は、`SELECT`（および `SELECT` に対する `EXPLAIN`）に[ページング](api.ja.md#ページング)を使う（対話型トランザクションの `BEGIN` の中では `SqlStep` に `page_size` を付けて同じスナップショット上をたどる）。対話モードのトランザクション外ではスクロールに応じて 1 ページずつ `Query` RPC を完結させてスナップショットを解放し、非対話モードでは `next_page_token` が空になるまでページごとに最新のスナップショットを取り直しながら連続出力する（5 分を超える大量データの抽出に使う）。対話モードでは、`0` 行で進む向きのトークンが空でないページ（走査量の上限で打ち切ったページ）を表示せず、すぐにそのトークンのページを読む。進む向きの最後のページが `0` 行のときは空の結果を表示し、逆向きのページへ戻れる。`--page-token` を指定しない場合、[ページングの条件](api.ja.md#ページング)のうち最上位の句と `FROM` が読む対象の条件を、`ORDER BY` があることを除いて満たさない `SELECT` と、それに付けた `EXPLAIN` は、エラーにせず、ページングなしで実行する。そのほかの `SELECT` は、`ORDER BY` がない場合も含めて、ページングを使う。`--page-token <token>` をあわせて指定すると、1 つの文の実行をそのトークンの位置から開始する（`--page-size` なしで `--page-token` を指定した場合や、複数の文を含む入力に `--page-token` を指定した場合は終了コード `3` のエラーとする）。
* **出力形式：** `--format table` は人向けの表形式、`--format json` は 1 行 1 レコードの JSON Lines 形式で結果行（`SELECT`、`EXPLAIN`、および `RETURNING` の行）を標準出力へ書き出す。列を持たない文では、`StepResult` が `matched_count` または `changed_count` を持つ文（[文の結果](sql.ja.md#文の結果)）は `--format json` で `{"matched_count":<M>,"changed_count":<C>}`、`--format table` で `matched_count` を持つ文は `matched <M>, changed <C>`、`changed_count` だけを持つ文は `changed <C>` を書き出す。どちらの軸も持たない文（`ExecuteCatalogTx` の DDL、`TRUNCATE TABLE`、`ACK`、`FENCE TENANT` など）は `--format json` で `{}`（1 文につき 1 JSON レコード）、`--format table` で文の種類（構文解析できない場合は `OK`）を書き出す。`Control` RPC で `ControlResponse.count` を持つ文（`DROP OUTBOX`）は `--format json` で `{"count":<N>}`、`--format table` で `count <N>` を書き出す。列を持つ結果は、行が `0` 件でも件数の要約を出さない。エラーや進捗表示は標準エラー出力へ書く。[`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文の `StepResult.row_errors` が空でない場合は、`RETURNING` の有無にかかわらず各 `RowError` を標準エラー出力へ書き（`--format json` では `{"row_index":...,"reason":...,"message":...,"metadata":...}` を 1 行 1 JSON オブジェクトで出力し、`--format table` では人向けの要約を表示する）、文自体は成功（非対話モードの終了コード `0`）として扱う。
* `--format json` の値は、`json_object` が値を JSON にする対応（[JSON](expressions.ja.md#json)）で書く。`STRING` 以外のキーを持つ `Map` は、キーの JSON の値を文字列にしたものをキーとするオブジェクトにする（`INT64` の `1` は `"1"`、`BYTES` は Base64）。
* `--format json` のオブジェクトのキーは、列の名前である。ただし、名前が空の列（[文の結果](sql.ja.md#文の結果)）と、それより前の列と同じ名前の列は、名前の後に `_` と列の位置（1 から数える）を付けたものをキーとする。そのキーがほかの列のキーと同じになる場合は、同じでなくなるまで `_` と列の位置をさらに付ける。たとえば、`SELECT id, id, count(*)` のキーは、`id`、`id_2`、`_3` になる。同じ行のキーが重ならないので、JSON の読み手が値を失わない。
* 数値は、型の文字列の形のとおり、すべての桁を書く。そのため、出力は正確である。ただし、JSON の数値を 64 ビットの浮動小数点数にする読み手は、大きな `DECIMAL`、`INT64`、`UINT64` の桁を失うことがある。そのような値を文字列として読むには、クエリの中で `STRING` に `CAST` する。
* **表示タイムゾーン（`--tz <タイムゾーン>` / 環境変数 `OSMIA_TZ`、既定値：`UTC`）：** `--format table` で `TIMESTAMP` の値（`Nullable`・`Array`・`Struct`・`Map` の内部を含む）を人が読む表として整形するときにだけ使うクライアント側のタイムゾーンを、バイナリに含めたタイムゾーンの規則（[組み込みのデータ](operations.ja.md#組み込みのデータ)）にある IANA Time Zone Database の名前で指定する（知らない名前を指定した場合は終了コード `3` のエラーとする）。対話モードでは、サーバーに送らないクライアント側の操作でセッション中の表示タイムゾーンを切り替えられる。サーバーへ送るリクエストや SQL の評価（リテラル・`CAST`・関数）、および `--format json` の出力（常に UTC の `Z` 表記）には一切影響しない。
* `--format table` では、`system.*` の `byte_size` 列を直接射影した列を 2 進単位（`B`、`KiB`、`MiB`、`GiB`、`TiB`）で表示する。`--format json` では、そのまま正確な `UINT64` として出力する。
* `--format table` のその他の値の書き方と表の見た目（罫線、列の型の表示、端末幅に応じた縦表示への自動切り替え、実行時間の表示）、対話モードのクライアント側操作の形、構文ハイライトの配色、補完の候補の出し方とキー操作、および履歴ファイルの内部形式は約束しない（[互換性](operations.ja.md#互換性)）。

## `osmia ui`

```sh
# 読み取り専用の WebUI を起動する（既定の待ち受けは http://127.0.0.1:7680）
osmia ui --addr 10.0.0.11:7600

# 空いているポートで起動し、待ち受け先を JSON で出力する
osmia ui --listen 127.0.0.1:0 --format json
```

稼働中のサーバーまたはクラスタの状態と推移をブラウザで閲覧するための、読み取り専用の WebUI をローカル HTTP サーバーとして起動する（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。

* **DB サーバーとの分離：** DB サーバー本体には WebUI を同居させない。サーバーの攻撃表面を増やさず、プライベートネットワークやプライベート CA（`--tls-ca`）を使う本番環境でも、ブラウザに証明書や認証トークンを渡さずに閲覧できるようにするためである。チーム共用の常設画面が必要な場合は、`monitor` ロールのトークンだけを渡した `osmia ui` プロセスを認証プロキシの後ろに置く。
* **通信と権限：** 公開している gRPC API（`GetServerInfo` と読み取り専用の `Query`）だけを使い、`system` 名前空間のビューだけを読む。書き込み・ジョブ起動と制御・運用制御の RPC（`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、`StartJob`、`ControlJob`、`Extend`、`Consume`、`Control`）は送らない。起動時にサーバーへ接続し、テナントに縛られていない `monitor` または `admin` ロールでシステムビューを読めることを確かめる。接続できない場合、認証に失敗した場合、権限が足りない場合は、終了コード `1` で終了する。
* **オプション：** リモート操作コマンド共通オプションと、`--listen <アドレス>`（既定値：`127.0.0.1:7680`）を受け付ける。
  * `--listen` のホストは IP アドレスか `localhost` で書く。`localhost` 以外の名前は、終了コード `3` のエラーとする。`localhost` の扱いは、サーバーの `--listen` と同じである（[起動と設定](operations.ja.md#起動と設定)）。ポートに `0` を指定した場合は、OS が空いているポートを選ぶ。
  * インスタンス全体を閲覧するコマンドであるため、`--tenant`（`OSMIA_TENANT`）または `--fence-token`（`OSMIA_FENCE_TOKEN`）を指定した場合は終了コード `3` のエラーとする。フラグでない引数も終了コード `3` のエラーとする。
* **起動出力と終了：** 待ち受けを始めたら、`--format json` では `address`（`<host>:<port>`）と `url`（`http://<host>:<port>`）を持つ 1 つの JSON オブジェクトを 1 行で標準出力へ書く。`--format table` の表示文面は約束しない。起動後にサーバーが一時的に応答しなくなった場合（再起動やリーダー交代など）はプロセスを止めず、画面上にエラーを表示して回復後に再開する。`SIGTERM` または `SIGINT` を受けたら、待ち受けと接続を閉じて終了コード `0` で終了する。
* **HTTP の安全性と秘密の保護：** ブラウザからは `GET` と `HEAD` だけを受け付け、それ以外のメソッドはステータスコード `405` で断る。`Host` ヘッダが待ち受けアドレスと一致しないリクエストおよびクロスサイトの取得（`Sec-Fetch-Site: cross-site`）はステータスコード `403` で断る。`--token` の値は `osmia ui` プロセス内だけで保持し、ブラウザへ送らない。テーブルの行、Stream・Queue・Schedule のイベント、DLQ の中身などのデータの値は取得・表示しない。
* **時刻の表示タイムゾーン：** 画面上の時刻（`TIMESTAMP`）の表示を、ブラウザ側で `UTC` と現地タイムゾーン（IANA Time Zone Database の名前）の間で切り替えられる（サーバーへの問い合わせ自体は変えない）。
* **表示する内容：** 次の 5 つの領域を、操作ボタンを持たない読み取り専用の画面として表示する。画面の見た目、HTML / CSS / JavaScript、およびブラウザ向けの HTTP パスの形は約束しない（[互換性](operations.ja.md#互換性)）。
  * **ホーム：** 要注意の状態（応答しないノード、リーダー不在シャード、ディスク空きの不足と見込み、バックアップ遅延、JWKS 取得失敗、接続ワーカーが `0` で未処理イベントがある Consumer または Queue、DLQ のイベント）の要約、および選択した期間（直近 1 時間・24 時間・14 日）の資源・稼働量の推移（[`system.node_metrics`](system-views.ja.md#systemnode_metrics)）と上位の文の統計。
  * **クラスタ・サーバー：** バージョンとアップグレード（`finalized`）の状態、バックアップの遅延、外部 JWT 発行元の定義とノード別鍵取得状態（[`system.server`](system-views.ja.md#systemserver)、[`system.token_issuers`](system-views.ja.md#systemtoken_issuers)、[`system.token_issuer_stats`](system-views.ja.md#systemtoken_issuer_stats)）、ノードごとの死活・資源・ディスク空き（[`system.cluster`](system-views.ja.md#systemcluster)）、シャードごとのリーダー・レプリカ・分割・ピン留めの状態（[`system.shards`](system-views.ja.md#systemshards)）。
  * **クエリ：** 実行中のクエリとトランザクション（[`system.queries`](system-views.ja.md#systemqueries-と-kill-query)）、および期間内の文の統計（[`system.statement_stats`](system-views.ja.md#systemstatement_stats)）。
  * **イベント・定期実行：** Schedule の設定・状態・前回と次回の予定時刻・スキップ数とその理由・未決着のティック・DLQ 件数（[`system.schedules`](system-views.ja.md#systemschedules)、[`system.schedule_stats`](system-views.ja.md#systemschedule_stats)）、Queue および Consumer の設定・状態・接続ワーカー数・未処理数・最古の待ち時間・順序キー待ち・DLQ 件数と大きさ（[`system.queues`](system-views.ja.md#systemqueues)、[`system.queue_stats`](system-views.ja.md#systemqueue_stats)、[`system.consumers`](system-views.ja.md#systemconsumers)、[`system.consumer_stats`](system-views.ja.md#systemconsumer_stats)）、Stream の設定・使用率・時刻指定の予約イベント・パーティション横断の非同期 Outbox の滞留（[`system.streams`](system-views.ja.md#systemstreams)、[`system.stream_stats`](system-views.ja.md#systemstream_stats)、`CROSS TENANT` で読む [`system.outbox`](system-views.ja.md#systemoutbox)）。
  * **データ・テナント・ジョブ：** テーブルごとのスコープ・`TTL` 設定と行数・大きさ（[`system.tables`](system-views.ja.md#systemtables)、[`system.table_stats`](system-views.ja.md#systemtable_stats)）、`CROSS TENANT` で読むテナントごとの遮断状態・テーブルの容量・Queue と Consumer の待ちと DLQ・稼働量と負荷の統計（[`system.tenant_fences`](system-views.ja.md#systemtenant_fences)、[`system.table_tenants`](system-views.ja.md#systemtable_tenants)、[`system.queue_tenants`](system-views.ja.md#systemqueue_tenants)、[`system.consumer_tenants`](system-views.ja.md#systemconsumer_tenants)、[`system.tenant_stats`](system-views.ja.md#systemtenant_stats)）、および全パーティションのバックグラウンドのジョブの進捗（`CROSS TENANT` で読む [`system.jobs`](system-views.ja.md#systemjobs)）。

* **`osmia ui` と `osmia sql` における [`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md) 対応：** 各システムビューと構文が加わる Milestone で、`osmia sql` の対話補完および `osmia ui` の「イベント・定期実行」「データ・テナント・ジョブ」領域は `system.events*`・`system.tasks*`（`'FAILED'` / `'DEAD'` の滞留、失敗保護枠の使用率、最も古い待機・`'FAILED'` の経過時間、`ON EVENT` の遅れと欠け、`ON SCHEDULE` / `ON TABLE ... SCHEDULE` のスキップ数を含む）を対象に含める（`EVENT`・`TASK` の行データの値は取得・表示しない）。

## `osmia export` と `osmia import`

```sh
# 稼働中の開発 DB から、新しく起動した --in-memory サーバーへ丸ごと写す
osmia export | osmia import --addr 127.0.0.1:17600

# 特定のテナントに絞って写す（定義・マイグレーションの記録・非テナントテーブルは含まれる）
osmia export --tenant workspace_id:tenant_42 | osmia import --addr 127.0.0.1:17600

# ファイルに書き出し、ファイルから読み込む
osmia export > seed.jsonl
osmia import --addr 127.0.0.1:17600 -f seed.jsonl

# 一時復元した DB から特定テナント（予約イベント・DLQ 含む）を書き出し、稼働中の本番 DB で上書き復元する
osmia export --addr 127.0.0.1:17600 --tenant workspace_id:tenant_42 --include-events > tenant_42.jsonl
osmia import --addr 10.0.0.11:7600 --tenant workspace_id:tenant_42 --replace --dry-run -f tenant_42.jsonl
osmia import --addr 10.0.0.11:7600 --tenant workspace_id:tenant_42 --replace -f tenant_42.jsonl
```

稼働中のサーバーから公開している gRPC API だけを使って定義・マイグレーションの記録・テーブルの行（および `--include-events` 指定時は未可視の時刻指定イベントと DLQ のイベント）を読み出し、空の DB へそのままアプリを動かせる状態で写すか、稼働中の DB の単一テナントの永続データを上書き置換する。開発中の DB から作業用の [`--in-memory`](operations.ja.md#開発とテスト) インスタンスへ状態を写す用途、特定のテナントの不具合を手元で再現する用途、結合テストの初期データをファイルとして保存・投入する用途、および [`osmia restore`](operations.ja.md#バックアップと復元) で一時復元したインスタンスから単一テナントのデータだけを稼働中のクラスタへ論理置換する用途を担う。インスタンス全体の災害復旧や配信途上の未決着イベント・Outbox・`receipt` までそのまま複製する手段ではない（それらには物理チェックポイントを用いる `osmia restore` と [`osmia clone`](#osmia-clone) を使う）。

### 写すものと写さないもの

* **写すもの：**
  * [`osmia schema inspect`](migrations.ja.md#osmia-schema-inspect) が出力するすべての定義（名前空間、ロール、名目型、テーブル、Stream、Queue、Consumer、Schedule、権限）と、Consumer・Queue・Schedule の一時停止の状態（[一時停止](consumers.ja.md#一時停止)、[一時停止](queues.ja.md#一時停止)、[一時停止](schedules.ja.md#一時停止)）
  * Meta Shard のマイグレーションの記録（[`system.migrations`](system-views.ja.md#systemmigrations)、[記録](migrations.ja.md#記録)。投入先には `ApplyMigration` のベースライン記録として `job_id` を `NULL`、`state` を `'APPLIED'` で記録する）
  * `TENANT KEY` を宣言していない非テナントテーブル（`GLOBAL` および `SHARED`）のすべての行（`osmia export --no-global-data` を指定した場合を除く。また `osmia import --tenant <型名>:<ID> --replace` では投入しない）
  * `TENANT KEY` を宣言したテーブルの行。`--tenant <型名>:<ID>` を指定した場合はそのテナント型・テナント ID の行だけを、省略した場合はすべてのテナント型・すべてのテナントの行を写す
  * 対象テーブルの[自動採番](tables.ja.md#自動採番)のカウンタの現在値（削除された末尾の行によって最大の行の値より先へ進んでいた分を含む）
  * `osmia export` に `--include-events` を指定した場合に限り（かつ `osmia import` で `--drop-events` を指定しない場合）、次の 2 種類の静止イベント（`--tenant` を指定した場合はそのテナントのイベントだけを、省略した場合はテナントなしのイベントを含むすべてのイベントを写す）。
    1. Consumer および Queue の [DLQ](consumers.ja.md#dlq) のイベント（`dead_letters(<consumer|queue>)`）
    2. Stream および Queue のまだ見えていない[時刻指定のイベント](streams.ja.md#時刻指定のイベント)（`scheduled_events(<stream|queue>)`）
    * 投入先では `_event_id`、`_seq`、`_emitted_at`、`_dead_lettered_at`、および未可視イベントの `_receipt` は新しく採番され、`_caused_by` と生成列の値は引き継がない。一方、`NAMED` の `_name`、未可視イベントの `_visible_at`、`_ordering_key`、`_headers`、非生成列の値、および DLQ の `_dead_letter_reason`・`_last_error`・`_deliver_count`・`_redrive_count`・`_defer_count` は保たれる（業務テーブル等に保存していた旧 `receipt` 文字列、および `VISIBLE AFTER` 由来の `EXTEND` は引き継がれない）
* **写さないもの：**
  * トークン、トークン発行元
  * 組み込みのロール、`system` の名前空間
  * Consumer の `START AT`
  * Stream に保持されている可視イベントログ（`FROM <stream>`。長期事実の保持・復元にはテーブルを使う）、Consumer および Queue の配信途上の未決着可視イベント（`unsettled_events(<consumer|queue>)`。時間差の単一テナント置換で過去の処理中ジョブを再実行して外部 API 呼び出しや他テナントへの `EMIT ASYNC INTO` を二重発火させないため論理移送の対象外とし、完全複製には [`osmia clone`](#osmia-clone) / `osmia restore` を使う。なお `--include-events` を指定しない場合は、未可視の時刻指定イベントと DLQ イベントも写さない）、パーティション横断の非同期 Outbox（[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）の未排出・未確定イベントと重複排除記録、有効な配信 `receipt`、Schedule の未決着のティック・DLQ・最後に数えた予定の時刻、冪等キー、ジョブの記録、文の統計、テナントの統計、ノードの指標の履歴

* **[`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)・[`SCHEDULE`](types.ja.md#schedule) 値型の扱い（[ロードマップ](../roadmap.ja.md#milestone-37マイグレーション)）：** `osmia export` と `osmia import` を実装する Milestone 37 は旧配信の最終撤去後に開始し、定義の対象を `TABLE`・`EVENT`・`TASK`（`SCHEDULE` 型の列を含む）に揃える。`EVENT` および `TASK` の行データを論理書き出し・単一テナント上書き置換でどう扱うかの細目は、Milestone 37 を計画するときに仕様に定める。

### `osmia export`

* リモート操作コマンド共通オプション（ただし `--fence-token` / `OSMIA_FENCE_TOKEN` の指定は終了コード `3` のエラー）に加え、`--include-events` と `--no-global-data`（`--tenant` 指定時のみ有効。非テナントテーブル・`SHARED` テーブルのデータ行およびテナントなしのイベントを読み出さず出力しない。`--tenant` なしで指定した場合は終了コード `3` のエラー）を受け付ける。それ以外の独自フラグや位置引数を渡した場合は、終了コード `3` のエラーとする。
* 出力は、`--format` の値にかかわらず、1 行 1 JSON オブジェクト（JSON Lines）のストリームとして標準出力へ書き出す。エラーや進捗表示は標準エラー出力へ書く。
* ストリームの先頭に開始の行（`--tenant`、`--include-events`、`--no-global-data` の指定内容を含む）を書き、すべての出力が終わったときにだけ末尾へ完了の行を書く。途中で失敗した場合は完了の行を書かずに即座に終了コード `1` で終了する。
* 実行を始める前に、未完了（`RUNNING` または `PAUSED`）の DDL のジョブがないこと、および [`system.migrations`](system-views.ja.md#systemmigrations) のすべての行の状態が `APPLIED`（[記録](migrations.ja.md#記録)）であることを確かめる。満たさない場合は、何も適用されていない途中の定義や移行途中の行を写さないため、エラー（終了コード `1`）とする。
* **スナップショットとカタログ版の一貫性：** 定義とマイグレーションの記録（[`system.migrations`](system-views.ja.md#systemmigrations)）はシステムビューから読み、すべての定義クエリの応答ヘッダ `x-osmia-catalog-version` が同一の版 $V$ であることを確かめる（読み出し途中で DDL がコミットされて版が変わった場合は完了の行を書かずに終了コード `1` で終了する）。`--tenant` を省略した全量書き出しにおける対象テナント集合の発見では、テナント別の `system.*_tenants` ビューに加えて `CROSS TENANT` の [`system.auto_increments`](system-views.ja.md#systemauto_increments) も参照し、現在の行とイベントが `0` 件で自動採番カウンタだけが進んでいるテナントも漏れなく含める。`GLOBAL` テーブル・`SHARED` テーブルの行、それらの自動採番カウンタ（`system.auto_increments`）、および `--include-events` 指定時のテナントなしの DLQ イベント・予約イベントは、`x-osmia-min-catalog-version: V` を添えたテナント未指定（Global Shard）の 1 つの[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)（`BeginTx.read_only = true`）の上で[ページング](api.ja.md#ページング)を用いて読み取り、閉じる。`TENANT KEY` を宣言したテーブルの行、そのテナントの自動採番カウンタ、および `--include-events` 指定時のそのテナントの DLQ イベント・予約イベントは、テナントごとに `x-osmia-min-catalog-version: V` を添えたそのテナント指定の 1 つの読み取り専用の対話型トランザクション（`BeginTx.read_only = true`）のスナップショット上でページングを用いて読み取り、閉じる。いずれかのシャードの `BeginTx` 応答ヘッダ `x-osmia-catalog-version` が $V$ より先に進んでいた場合も、定義とデータの版ずれを防ぐため完了の行を書かずに終了コード `1` で終了する。`BeginTx.read_only = true` は読んだ範囲の記録（`4 MiB` 上限）を持たず並行ワーカーとも競合しないため、大量のページがあっても同一スナップショット上で整合して読み出せる。
* **値の表現と順序：** 列の型と値を精度の欠損なく保持する（`BYTES` は Base64 で符号化する）。[生成列](tables.ja.md#生成列)（テーブル・Stream・Queue のすべての生成列）の値は出力しない（投入先で再計算される）。テーブルの行は、構成列がすべて非 `Nullable` の[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)（および廃止前の強制リンク）の依存順に従って親のテーブルから先に出力し、`Nullable` の構成列を含む `FOREIGN KEY`（または強制リンク）による循環がある場合も構成列を `NULL` に改変せず真の行値をそのまま 1 回だけ出力する（`--include-events` 指定時は DLQ イベントを `ORDER BY _dead_lettered_at ASC`、時刻指定イベントを `ORDER BY _visible_at ASC` の順で出力する）。
* **必要な権限：** 参照するシステムビュー（スキーマカタログ定義ビュー、一時停止状態を読む `system.*_stats`、`system.roles`・`system.grants`、`system.jobs`、および [`system.auto_increments`](system-views.ja.md#systemauto_increments)）を読む権限（`--tenant` を省略した場合はテナント別のシステムビューを `CROSS TENANT` で横断参照するため `monitor` または `admin` ロール）、読み出す非テナントテーブルと対象の `TENANT KEY` テーブルの `SELECT` 権限、`--include-events` を指定した場合は全 Stream・全 Queue・全 Consumer の `SELECT` 権限、ならびにテナントの行またはイベントを読む場合は対象の `TENANT TYPE`（`--tenant` 省略時は定義されているすべての `TENANT TYPE`）に対する `ANY TENANT` 権限を要する。

### `osmia import`

* `osmia import` は、空の DB へ全体を写す既定のモードと、稼働中の DB の 1 つのテナントのデータを上書き置換する `--tenant <型名>:<ID> --replace` モードを持つ。どちらのモードでも自身で遮断を管理するため `--fence-token`（`OSMIA_FENCE_TOKEN`）を指定した場合は終了コード `3` のエラーとし、位置引数を渡した場合、または下にない独自フラグを渡した場合も終了コード `3` のエラーとする。
  * **既定のモード（`--replace` なし）：** `-f <ファイル>`、または端末でない標準入力から読む。あわせて任意の `--drop-events` または `--skip-overdue-scheduled`（両者の同時指定は終了コード `3` のエラー）を受け付ける。`-f` を指定せず標準入力が端末である場合、または `--tenant`（環境変数 `OSMIA_TENANT` を含む）・`--dry-run`・`--yes`・`--discard-incoming-outbox` のいずれかを指定した場合は、終了コード `3` のエラーとする。`osmia export --no-global-data` が出力したストリームは、非テナントテーブルの行を欠くため終了コード `1` のエラーとする。
  * **単一テナントの上書き置換モード（`--tenant <型名>:<ID> --replace`）：** `--tenant <型名>:<ID>`、`--replace`、および `-f <ファイル>` の 3 つをすべて必須とする（`--tenant` と `--replace` の片方だけを指定した場合、または `-f` を省略した場合は終了コード `3` のエラーとする。パイプ入力の途中切断で本番テナントを消去する事故を防ぐため、標準入力からの読み込みは受け付けない）。あわせて `--dry-run`、`--yes`、`--drop-events`、`--skip-overdue-scheduled`（`--drop-events` との同時指定は終了コード `3` のエラー）、`--discard-incoming-outbox` を受け付ける。`osmia export` で `--include-events` を付け忘れたファイルで本番テナントの予約イベント・DLQ イベントを誤って全消去する事故を防ぐため、入力ファイルの開始行が `--include-events` なしである場合に `--drop-events` を明示していなければ終了コード `1` のエラーとする（`--drop-events` を指定した場合は、入力ファイル内のイベントの有無にかかわらずイベントを一切投入せず、行と自動採番カウンタだけを復元する）。
* **入力の検証と上限：** 先頭の開始の行がない場合、形式が不正な場合、JSON Lines の 1 行が `256 MiB` を超える場合（最大 `32 MiB` のテーブル行を Base64・JSON エスケープした表現を余裕をもって収める上限）、または末尾の完了の行を読む前に入力が終わった場合は、終了コード `1` のエラーとする。パイプ（`osmia export | osmia import`）で前段の `osmia export` が途中で失敗した場合も、完了の行がないため必ず非ゼロで終了する。
* **既定のモードの検査と適用：**
  * **空の DB の検査：** 適用を始める前に、接続先の DB が空であることを確かめる（スキーマに循環する [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key) または強制リンク `LINK ... ENFORCED` が含まれる場合は、後の制約／リンク追加ジョブが完了できるよう接続先の `system.server.background_paused` が `FALSE` であることも確かめる）。空であるとは、組み込みの名前空間（`public` と `system`）以外の名前空間がなく、名目型、テーブル、Stream、Queue、Consumer、Schedule、および `GRANT` が 1 つもなく、組み込みのロール以外のロールがない状態を指す（[最初の管理者](security.ja.md#最初の管理者)のトークンなど、既存のトークンとトークン発行元はあってよい）。満たさない場合は、何も書き込まずに終了コード `1` で終了する。
  * **適用の順序と途中失敗：** 定義を `ExecuteCatalogTx` で作成し（テーブル間または自己参照で循環を閉じる `FOREIGN KEY`［および廃止前の `LINK ... ENFORCED`］、ならびに投入途中のバックグラウンド消去を防ぐためテーブルの行の `TTL` のみここでは除き、必要な構成列 `INDEX` は作成しておく）、マイグレーションの記録を `ApplyMigration`（`baseline = true`）で記録し、投入途中の配信や自動発火を防ぐため全 Consumer・Queue・Schedule を `Control` で一時停止にしたうえで、非テナントテーブル（`GLOBAL` および `SHARED`。Global Shard の `ExecuteTx`）・各テナントの行（担当 Tenant Shard の `ExecuteTx`、`INSERT INTO ... SELECT ... FROM unnest(...)`）・自動採番カウンタ（`SET AUTO_INCREMENT`）を `64 MiB` 以内の塊に分けて書き込み、除いていた循環 `FOREIGN KEY`（または `LINK ... ENFORCED`）があれば `StartJob`（`START JOB ALTER TABLE ... ADD [CONSTRAINT <名前>] FOREIGN KEY ...`）で追加・完了待機して参照整合性を確定させ、`--drop-events` 未指定でイベントが含まれる場合は DLQ イベント（`INSERT INTO dead_letters(...) SELECT ... FROM unnest(...)`）と時刻指定イベント（`--skip-overdue-scheduled` 指定時は適用開始時点のサーバー時刻 `SELECT NOW()` 以前の `_visible_at` を持つイベントを除く。`EMIT INTO ... VISIBLE AT ... NAMED ... FROM unnest(...)`）を書き込み、除いていたテーブルの行の `TTL` があれば `ExecuteCatalogTx`（`ALTER TABLE ... SET ttl = ...`）で設定し、最後に元 DB で稼働状態（`'ACTIVE'`）だった Consumer・Queue・Schedule を再開する。複数のトランザクションに分けて実行するため、途中で失敗した場合は即座に終了コード `1` で終了し、それまでに確定した定義や行は残る。やり直す場合は、空の DB に対して最初から実行し直す。
  * **必要な権限：** ロール、`GRANT`、またはマイグレーションの記録を含む場合は `admin` ロールを要する。それ以外の場合は、含まれる定義を作成する権限、一時停止・再開の運用制御を行う権限、対象のテーブルへの `INSERT` の権限、イベントを含む場合は対象 Stream・Queue の `EMIT` と対象 Consumer・Queue の `INSERT` 権限、およびテナントの行またはイベントを含む場合は対象のすべての `TENANT TYPE` に対する `ANY TENANT` 権限を要する。
* **単一テナントの上書き置換モード（`--tenant <型名>:<ID> --replace`）の検査と適用：**
  * **Meta Shard および Global Shard 不変の保証：** 接続先の定義、Consumer・Queue・Schedule の一時停止状態、マイグレーションの記録（[`system.migrations`](system-views.ja.md#systemmigrations)）、`GLOBAL` テーブル、`SHARED` テーブル、およびテナントなしのイベントは一切変更しない（`--discard-incoming-outbox` を指定した場合の `DROP OUTBOX TO TENANT <型名> '<ID>'` を除き、DDL、`Control`、マイグレーション記録更新、およびテナント未指定の書き込みトランザクションを送らない）。ファイル内に他のテナントや他のテナント型、または Global Shard の行が含まれていても書き込みには使わない。ただし、ファイルが特定のテナントを指定した `osmia export --tenant <別の型または ID>` で作られたものであり、正規化した `<型名>:<ID>` と一致しない場合は終了コード `1` のエラーとする（テナント型やテナント ID の付け替えは行わない）。
  * **事前の 2 パス検査：** 接続先へ書き込みを始める前に、`-f <ファイル>` を末尾の完了の行まで通読して入力の完結性を確かめるとともに、接続先の状態を検査する。次のいずれかに反する場合は、何も書き込まずに理由を出力して終了コード `1` で終了する。
    1. 接続先に未完了（`RUNNING` または `PAUSED`）の DDL のジョブがなく、`system.migrations` のすべての行が `APPLIED` であり、ファイル内のマイグレーションの記録のすべての版が同じ `checksum` で接続先の `system.migrations` に存在し、事前検査で取得したカタログ版 $V$ と `x-osmia-min-catalog-version: V` 付きで開いた読み取り専用スナップショット（`BeginTx.read_only = true`）の `x-osmia-catalog-version` が一致していること（検査中に並行 DDL で版が進んだ場合は破壊前に終了コード `1` で止める）。
    2. ファイル内のすべての `TENANT KEY` テーブルが接続先に同じ `TENANT KEY` 列・同じ主キー列で存在し、ファイル内の非生成列がすべて接続先に互換な型（同一の型、同一基底スカラーの名目型との間の変更、`DECIMAL` の桁の拡張、`Nullable` 化のいずれか）の非生成列として存在し、ファイル内で生成列だった列が接続先で非生成列に変わっておらず、接続先にだけある列が `Nullable`・`DEFAULT`・生成列・`AUTO_INCREMENT` のいずれかであり、接続先の行上限（`32 MiB`）・キーと索引値の `4 KiB` 上限・一意制約（主キー、`UNIQUE`）・[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)（および廃止前の強制リンク `LINK ... ENFORCED`）と `CHECK` 制約についてすべての行が投入可能であること（循環する `Nullable` の `FOREIGN KEY` / 強制リンク構成列を一時的に `NULL` にすると `CHECK` 制約が `FALSE` になる行が含まれる場合は、その参照強連結成分が単一テーブル内かつ 1 文 `64 MiB` 以内の `INSERT` に収まること。複数テーブル間または `64 MiB` 超の `CHECK` 拘束循環がある場合は破壊前に拒否する）。
    3. `--drop-events` を指定しておらずファイル内に時刻指定イベントまたは DLQ イベントが含まれる場合、対象のすべての Stream・Queue・Consumer が接続先に存在し（Consumer の購読先 Stream も一致し）、対象 Stream・Queue についてファイル内の非生成列がすべて接続先に互換な型の非生成列として存在し、ファイル内で生成列だった列が接続先で非生成列に変わっておらず、接続先にだけある列が `Nullable`・`DEFAULT`・生成列のいずれかであり、各イベントが `1 MiB` およびヘッダ上限（`16 KiB`・`64` 個）と `CHECK` 制約・`NAMED` 一意性・時刻指定イベントの `_visible_at` 上限（接続先の現在時刻から `365d` 以内。[設定値の範囲](limits.ja.md#設定値の範囲)）を満たし、かつ投入する当該テナントの時刻指定イベント合計容量が接続先の `max_bytes_per_tenant` および担当シャードの `max_bytes` 空き容量を超えないこと。
  * **`--dry-run` と確認プロンプト：** 事前検査を通過した後、接続先の対象テナントの現在の状態（テーブルの行数・容量、消去される未決着可視イベント件数、未可視イベント件数、DLQ 件数、当該テナントが送り元となっている未排出送信 Outbox 件数（適用時に破棄される件数）と宛先となっている未排出受信 Outbox 件数（`--discard-incoming-outbox` 指定時のみ破棄される件数）、既存の Fence 状態と `fence_id`）と、ファイルから投入する件数（すでに `_visible_at` が接続先サーバーの現在時刻 `SELECT NOW()` 以前となっており解除直後に可視化される時刻指定イベント件数、およびファイル内の `SHARED` テーブル主キーのうち接続先の `SHARED` テーブルに存在しない件数の注意を含む）を集計する。`--dry-run` を指定した場合はこの集計結果を出力（`--format json` では 1 つの JSON オブジェクトを 1 行で標準出力へ出力）して何も書き込まずに終了コード `0` で終了する。`--dry-run` を指定しない場合は、[安全規則と終了コード](#安全規則と終了コード)に従って確認プロンプトを求める（`--yes` で省略可）。
  * **隔離（Tenant Fence）と複数トランザクションの適用：** 適用は、対象テナントの担当 Tenant Shard 上で他の通信と配信（および非同期 Outbox の送受信）を遮断する [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) を用いて行う。適用開始時にクライアント側で正規形式の `fence_token`（`osmia_fence_<43文字>`）を生成し、対象テナントを指定した最初の 1 回の一括トランザクションにその `fence_token` と `x-osmia-min-catalog-version: V` を添えて、事前検査時点で未遮断だった場合は `FENCE TENANT`、既存遮断の引継ぎだった場合はその `fence_id` を指定した `FENCE TENANT REPLACE $fence_id` と、`PURGE TENANT FORCE` を原子的に確定する（他の保守者が並行して遮断を開始・交代していた場合は `TENANT_FENCED` で安全に停止し、応答の `x-osmia-catalog-version` が $V$ から変化していた場合も後続バッチへ進む前に停止する）。`--discard-incoming-outbox` を指定した場合は続けて `Control` で [`DROP OUTBOX TO TENANT <型名> '<ID>'`](streams.ja.md#outbox-の一時停止と手動破棄) を実行して他シャード上に残っている当該テナント宛ての古い未確定 Outbox イベントを破棄する。その後、対象テナントの行（単一テーブルの `CHECK` 拘束循環は同一 `INSERT` 文で一括投入し、それ以外の `Nullable` の `FOREIGN KEY` / 強制リンク循環は `-f` をシークして `NULL` 挿入→参照先挿入→`UPDATE` で解決する）・自動採番カウンタ（`SET AUTO_INCREMENT`）、および `--drop-events` 未指定時は DLQ イベントと時刻指定イベント（`--skip-overdue-scheduled` 指定時は適用開始時点のサーバー時刻 `SELECT NOW()` 以前の `_visible_at` を持つイベントを除く）を `64 MiB` 以内の塊に分けて同じ `fence_token`・`x-osmia-min-catalog-version: V`・冪等キー付きの一括トランザクションで順に書き込み（途中でカタログ版が $V$ から変化した場合は終了コード `1` で停止し）、最後に `UNFENCE TENANT` を確定して遮断を解く。
  * **並行アクセスと途中失敗時の振る舞い：** `FENCE TENANT` から `UNFENCE TENANT` が確定するまでの間、`fence_token` を持たない当該テナントへの `Query`・トランザクション・既定の `CROSS TENANT` クエリは `TENANT_FENCED` で拒否され、当該テナントの Consumer・Queue 配信・非同期 Outbox の送受信・テーブルのバックグラウンド `TTL` は一時停止する（他のテナントと Global Shard は影響を受けない）。途中で失敗または中断した場合は `UNFENCE TENANT` を送らずに終了コード `1` で終了するため、中途半端なデータがアプリや Consumer に露出することはない。回復するには、同じコマンドを再実行して観測した `fence_id` に対する `FENCE TENANT REPLACE` と `PURGE TENANT FORCE` からやり直すか、対象テナントと新しく生成した `--fence-token` を指定した `osmia sql` で `FENCE TENANT FORCE`・`PURGE TENANT FORCE`・`UNFENCE TENANT` を実行する（データを空のまま遮断だけ解除する場合は `UNFENCE TENANT FORCE` で解除できる）。
  * **必要な権限：** `monitor` ロール（または `admin` ロール。事前検査と `--dry-run` でカタログ定義ビュー・`system.migrations`・`system.jobs` に加え、`system.outbox`・`system.tenant_fences`・`system.queue_tenants`・`system.consumer_tenants` を `CROSS TENANT` で横断参照するため）、対象 `TENANT TYPE` に対する `ANY TENANT`・`FENCE`・`PURGE` 権限（`--discard-incoming-outbox` 指定時の `DROP OUTBOX TO TENANT` もこの `ANY TENANT` と `PURGE` で実行できる）、対象の `TENANT KEY` テーブルへの `INSERT`（循環する `Nullable` の `FOREIGN KEY` または強制リンクがある場合はテーブルの `UPDATE` も）の権限、ファイル内に `SHARED` テーブルの行が含まれる場合はその `SHARED` テーブルの `SELECT` 権限、時刻指定イベントを投入する場合は対象 Stream・Queue の `EMIT` 権限、ならびに DLQ イベントを投入する場合は対象 Consumer・Queue の `INSERT` 権限を要する（したがって `--discard-incoming-outbox` 指定時も含め、`GRANT monitor TO <ロール>` を付与したテナント運用ロールだけで実行でき、`admin` ロールや DDL の権限は要しない）。

## `osmia clone`

```sh
# 稼働中のサーバーから静止状態（background_paused = TRUE）の物理クローンを作る
osmia clone --from 10.0.0.11:7600 --data-dir ./osmia-staging

# 停止中のローカルデータディレクトリから静止状態の物理クローンを作る
osmia clone --from ./osmia-data --data-dir ./osmia-investigate
```

バックアップストレージ（`--backup-url`）を介さずに、稼働中のサーバーまたは停止中のデータディレクトリから物理チェックポイントと WAL を写し、**新しい DB ID・単一ノード構成・`background_paused = TRUE`・トークンとトークン発行元が空**の独立したデータディレクトリを作成する（[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)）。トークン（`system.tokens`）とトークン発行元（`system.token_issuers`）は複製先で空に初期化されるため、元の環境の認証情報が複製先で通ることはなく、認証有効で起動したときは[最初の管理者](security.ja.md#最初の管理者)の規則で新しい `admin` トークンを登録したうえで [`osmia auth sync`](#osmia-auth) によりその環境の認証マニフェスト（`auth.toml`）を同期できる。可視化済みの Stream・Queue イベント、Consumer・Queue の配信位置、DLQ を含む全データとスキーマはそのまま複製され、起動後に [`RESUME BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製) を実行するまで自律バックグラウンド処理は一切走らない（`OP-4`）。

* `--from <値>` と `--data-dir <ディレクトリ>` を必須とする。`<ディレクトリ>` がすでに存在し、空でも `lost+found` などの空のシステムディレクトリだけでもない場合（途中で止まった復元か複製が残したものを除く）は、既存のデータを壊さないため終了コード `1` で失敗する。失敗した複製は起動可能なデータを `--data-dir` に残さない。
* `--from` が `/` を含まない `<host>:<port>` 形式（ホストが空でなく、ポートが `1`〜`65535` の整数）の接続先アドレスであるかをローカルパス判定より先に検査し、該当する場合は[リモート操作コマンド共通](#リモート操作コマンド共通)の接続・TLS・`--token` オプションを使って接続し（`admin` ロールを要し、`--tenant` または `--fence-token` の指定は終了コード `3` のエラー）、稼働中のサーバーを止めずに全シャードの整合チェックポイントと追従 WAL を取得する。それに該当せず、`/`、`.`、`..` を含むか既存のディレクトリパスである場合はローカルパスとして扱い、コピー元でサーバーが起動していないこと（データディレクトリロックが取得できること）を確かめてオフライン複製する（`<host>:<port>` と同じ名前のローカルディレクトリを指定する場合は `./` を付ける）。どちらにも該当しない場合は終了コード `3` のエラーとする。

## `osmia takeover`

```sh
osmia takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data --dry-run
osmia takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data
osmia takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data --expected-history 1 --yes --format json
```

止まっているデータディレクトリを、バックアップの送り先の新しい現役にする。何が起きるか、何を捨てるか、途中で止まったときにどうなるかは、[引き継ぎ](operations.ja.md#引き継ぎ)にある。

* **フラグ：**
  * `--to <URL>`（必須）：バックアップの送り先。途中で止まった引き継ぎの続きでは、前と同じ送り先を指定する（[進み方と、やめ方](operations.ja.md#進み方とやめ方)）。
  * `--data-dir <ディレクトリ>`（必須）：引き継ぐデータディレクトリ。
  * `--expected-history <番号>`（`1` 以上の整数。`--yes` には必須）：確認の画面の `Current history` と比べる。違えば、何も書かずに終了コード `1` で断る。途中で止まった引き継ぎの続きと、終わった引き継ぎの再実行では、引き継ぐ前の番号と比べる。そのため、同じコマンドをそのまま繰り返せる。
  * `--allow-local-changes`：復元した後にクライアントの書き込みがあったデータディレクトリを、その変更ごと引き継ぐ（[引き継げるデータディレクトリ](operations.ja.md#引き継げるデータディレクトリ)）。切り替えの記録を送ることを手元に残した引き継ぎの続きでは、要らない。
  * `--dry-run`：調べるだけで終わる。確認の画面と同じ内容を、結果として書く。送り先には何も書かない。データディレクトリの DB の中身、引き継ぎの状態、まだ送っていない WAL も変えない。途中で止まった引き継ぎがあるときも同じである。そのときの `Current history` と `previous_history_number` は、引き継ぐ前の番号である。いまの状態と、もう一度実行するとどうなるかも書く（`--format json` では `stderr` に書く）。
  * `--yes`：確認を省略する。
  * `--format <table|json>`（既定値 `table`）：結果の形式。
* **フラグは、すべてコマンドラインだけで受け付ける。** `OSMIA_DATA_DIR`、`OSMIA_BACKUP_URL`、`OSMIA_FORMAT` などの環境変数からは読まない。別の用途で設定した値で、違う送り先やデータディレクトリを引き継がないためである。S3 の認証情報は、標準の設定から読む（[バックアップと復元](operations.ja.md#バックアップと復元)）。
* 確認の画面、質問、進み具合は `stderr` に、結果は `stdout` に書く。
* 確認の画面は、次の項目を示す。
  * `Discarded in backup`：送り先にある変更のうち、捨てる範囲。なければ `nothing` とする。あれば、その始まりと終わりの時刻を示す。書き込みがない間も時刻は進むので、範囲の中に変更が少ししかないこともある。
  * `Parent history`：親の歴史の番号と、切り口の時刻。切り口が、戻せない区間の中にあるときは、その時刻へは戻せないことも示す。
  * `Base upload needed`：送る量と、送らずに使う量。

```text
# 1. 復元したディレクトリ
Database:             019412a4-7c1b-7000-8000-112233445566
Source directory:     restored directory (./osmia-recovered, no client writes since the restore)
Destination:          s3://my-bucket/prod
Current history:      1
Parent history:       1 (cut at 2026-12-28T14:00:00Z, 10 shards)
New history:          2
Discarded in backup:  nothing
Base upload needed:   184 KiB across 10 shards (1.17 GiB reused from the parent base)
NOTE:                 writes that the current server has not sent, and writes that it accepts until it sees the takeover and stops, will be lost.
Proceed with takeover from history 1 to history 2? [y/N]: y
Uploading initial base for history 2: 184 KiB / 184 KiB (10/10 shards)... done
Switching active history... done
took over backup destination for database 019412a4-7c1b-7000-8000-112233445566 as history 2 (history id 7f3c21d0-9b6e-4a52-8c11-d2a0e4c5b617, parent history 1, cut at 2026-12-28T14:00:00Z)

# 2. 写しとぶつかった本番のディレクトリ（変わるところだけ）
Source directory:     existing database directory (/var/lib/osmia/data, currently history 1)
Parent history:       1 (this directory's last confirmed backup, at 2026-12-28T14:10:05.004Z)
New history:          2 (includes local state in this directory up to 2026-12-28T14:18:42.911Z)
Discarded in backup:  everything after 2026-12-28T14:10:05.004Z, up to 2026-12-28T14:15:09.330Z
WARNING:              discarded writes cannot be restored after the takeover, and the other writer will stop with exit code 3 when it sees the takeover.

# 3. 切り口を持たないとき（変わるところだけ）
Parent history:       none (this directory's last confirmed backup is no longer kept)
Discarded in backup:  everything from 2026-12-14T14:20:00Z, up to 2026-12-28T14:15:09.330Z
WARNING:              no time before this takeover can be restored afterwards.
took over backup destination for database 019412a4-7c1b-7000-8000-112233445566 as history 2 (history id 7f3c21d0-9b6e-4a52-8c11-d2a0e4c5b617, no parent history; no time before this takeover can be restored)

# 4. 送っている間に現役が記録を書き、やり直すとき（stderr）
the current server closed old backups and took the next number of the log; starting again (try 2, 2026-12-28T15:20:11Z). To let the takeover finish, stop the current server
the point of the parent history was closed in the meantime; going on without a parent history

# 5. --allow-local-changes を付けて、復元した後に書き込みがあったディレクトリを引き継ぐとき（変わるところだけ）
Source directory:     restored directory (./osmia-rollback, changed by a client since 2026-12-28T15:02:11.480Z)
```

復元した後にクライアントの書き込みがあったディレクトリを、`--allow-local-changes` なしで指定したときは、`--dry-run` でも、次のエラーを出して終了コード `1` で終わる。

```text
osmia: data directory "./osmia-rollback" was changed by a client after the restore (first change at 2026-12-28T15:02:11.480Z)
  To take over with these changes:
    osmia takeover --to 's3://my-bucket/prod' --data-dir './osmia-rollback' --allow-local-changes
  To take over without them, restore again into a new directory.
```

`--format json` は、次の形の 1 行を書く。

```json
{"database_id":"019412a4-7c1b-7000-8000-112233445566","previous_history_number":1,"history_number":2,"history_id":"7f3c21d0-9b6e-4a52-8c11-d2a0e4c5b617","parent_history_number":1,"source_kind":"existing","cut_time":"2026-12-28T14:10:05.004Z","shard_count":10,"discarded_from":"2026-12-28T14:10:05.004Z","discarded_to":"2026-12-28T14:15:09.330Z","uploaded_bytes":113665638,"reused_bytes":1138166333,"local_changes":false,"first_local_change":null,"dry_run":false}
```

* `source_kind` は、`"restored"`（復元したディレクトリ）か `"existing"`（本番だったディレクトリ）である。
* `local_changes` は、復元した後にクライアントの書き込みがあったディレクトリで `true`、それ以外で `false` とする。`first_local_change` は、その最初の時刻とし、`local_changes` が `false` のときは `null` とする。
* 切り口を持たないときは、`parent_history_number` と `cut_time` を `null` とする。捨てるものがないときは、`discarded_from` と `discarded_to` を `null` とする。
* `--dry-run` のときは、`history_id` を `null` とし、`uploaded_bytes` と `reused_bytes` を見込みの量とする。まだ歴史の ID を決めていないためである。切り替えの記録を送ることを手元に残した引き継ぎでは、`--dry-run` でも決まった ID を書く。

| 結果 | 終了コード |
| --- | --- |
| 引き継ぎが終わった。途中で止まった引き継ぎの続きが終わったとき、終わった引き継ぎを最初の起動の前にもう一度実行したとき、`--dry-run` で引き継げると分かったときを含む | `0` |
| 引き継がなかった。確認への `N`、`SIGINT` と `SIGTERM`、使用中または対象外の `--data-dir`、`--allow-local-changes` がないときの復元した後の書き込み、復元元や前に使った送り先との不一致、いまの歴史の不一致、続きでの `--to` の不一致、`--expected-history` の不一致、別のデータディレクトリの引き継ぎ、送り先に届かないとき、`--dry-run` で引き継げないと分かったときを含む | `1` |
| 引き継いだかどうかが、まだ分からない。同じコマンドをもう一度実行する必要がある | `1` |
| フラグか URL の誤り。必須のフラグがないとき、`--yes` に `--expected-history` がないとき、`--dry-run` と `--yes` を同時に指定したとき、標準入力が端末でないのに `--yes` も `--dry-run` もないときを含む | `3` |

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

稼働中のサーバーの [`/readyz`](operations.ja.md#エンドポイントと認証) に HTTP（または HTTPS）の `GET` を送り、このノードがリクエストを受け付けられる状態かを終了コードで返す。コンテナ内部でコマンドを実行するヘルスチェック（Docker Compose や ALB なしのコンテナ実行基盤）や、起動待ちスクリプトで使う。

* **応答と終了コード：** ステータスコード `200` が返った場合は、`--format` の値にかかわらず標準出力にも標準エラー出力にも何も書かずに終了コード `0` で終了する。`200` 以外の応答（起動中の `503` や `3xx` のリダイレクトを含む）、接続の失敗、TLS 証明書の検証の失敗、または時間切れの場合は、理由を標準エラー出力へ書いて終了コード `1` で終了する。リダイレクトには従わない。
* **時間切れ：** 1 回の確認は、接続から応答を受け取るまでで 5 秒で打ち切る。
* **接続先とオプション：** `--addr`、`--tls-ca`、`--insecure` は[リモート操作コマンド共通](#リモート操作コマンド共通)に従う。`/readyz` は認証を要しないため、`--token`（`OSMIA_TOKEN`）と `--tag`（`OSMIA_TAG`）が指定されていてもリクエストには送らない（同じ環境変数を設定したまま後続の `osmia migrate up` などの前段で呼び出せるよう、エラーにはしない）。ノード全体を確かめるコマンドであるため、`--tenant`（`OSMIA_TENANT`）または `--fence-token`（`OSMIA_FENCE_TOKEN`）を指定した場合は終了コード `3` のエラーとする。独自フラグやフラグでない引数も終了コード `3` のエラーとする。

## `osmia fmt`

```sh
# ディレクトリ配下の .sql ファイルを整形して上書きする
osmia fmt .

# 書き換えずに未整形のファイルがないかを確かめる
osmia fmt --check schema.sql migrations/

# 標準入力から読んで整形した SQL を標準出力へ書く
osmia fmt - < query.sql
```

SQL のファイルまたは標準入力を読み、決まった形に整形する（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。サーバーにも、データディレクトリにも、触れない。

* **対象と引数：**
  * ファイルまたはディレクトリのパスを 1 つ以上渡した場合は、それらを対象とする。ディレクトリはその下を再帰的にたどり、`.` で始まる名前のファイルとディレクトリを除いた `.sql` ファイルを名前の順に扱う。ファイルを直接指定した場合は、拡張子にかかわらず扱う。シンボリックリンクは、直接引数に渡したものだけを対象とし、ディレクトリをたどる途中で見つけたものはたどらない。
  * `-` を渡した場合、またはパスを省略して標準入力が端末でない場合は、標準入力から SQL を読む。
  * `-` と他のパスを同時に渡した場合、パスを省略して標準入力が端末である場合、または `--check` 以外のフラグを渡した場合は、終了コード `3` のエラーとする。設定ファイルや環境変数は読まない。
* **整形の規則：**
  * インデントや予約語の書き方などを変える設定やフラグは持たない（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。`;` で区切られた複数の文、コメントだけの入力、空の入力も受け付ける。
  * 整形の前後で、各文の構文木と、すべてのコメント（`--` と `/* ... */`）の中身および順序を保つ。
  * 整形した結果にもう一度 `osmia fmt` を実行しても、出力のバイト列は変わらない。
  * [`osmia migrate diff`](migrations.ja.md#osmia-migrate-diff) と [`osmia schema inspect`](migrations.ja.md#osmia-schema-inspect) が出力する SQL は、`osmia fmt` で整形した形になる。
  * DDL の `SET` 句は `<列> = <式>` を単一空白で書き、`=` の縦揃えを行わない。設定が 1 行に収まる場合は単一行とし、複数行にする場合は 2 スペース字下げする。異なる設定グループ（`SettingGroup`）に属する隣接項目の間には空行を 1 行入れる。
  * その他の空白、改行、予約語の大文字と小文字などの具体的な整形の形は、リリースによって変わることがある（[互換性](operations.ja.md#互換性)）。
* **出力と `--check`：**
  * 標準入力を読む場合：`--check` を指定しないときは、整形後の SQL を標準出力へ書いて終了コード `0` で終了する。`--check` を指定したときは、入力が整形後の結果と一致すれば標準出力へ何も書かずに終了コード `0`、異なれば `<stdin>` と標準出力へ書いて終了コード `1` で終了する。
  * パスを指定した場合：`--check` を指定しないときは、整形によって中身が変わるファイルだけを書き換える。書き換えは同じディレクトリに一時ファイルを作ってから置き換え、元のファイルの権限を保つ（すでに整形済みのファイルには書き込まず、途中で失敗しても元のファイルを壊さない）。`--check` を指定したときは、どのファイルも書き換えず、整形が必要なファイルのパスを 1 行に 1 つずつ標準出力へ書き、1 つ以上あれば終了コード `1`、すべて整形済みなら終了コード `0` で終了する。
* **上限とエラー：**
  * 1 つの入力（1 ファイルまたは標準入力）は `64 MiB` までとし、各文は [SQL の文と入れ子の上限](limits.ja.md#大きさと時間の上限)に従う。
  * ファイルの読み書きの失敗、1 入力 `64 MiB` の超過、または字句・構文の誤りや文の上限の超過がある場合は、そのファイルを書き換えず、位置（パスまたは `<stdin>`、行、列）と理由を標準エラー出力へ書く（リテラルなどのデータの値は書かない。[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。複数のファイルを扱うときは残りのファイルも続け、1 つでも失敗があれば終了コード `1` で終了する。

## `osmia lint`

```sh
# SQL ファイルの構文と静的な規則を検査する
osmia lint queries.sql

# スキーマの宣言と照らし合わせて名前と型まで検査する
osmia lint --declaration schema.sql queries/

# 標準入力の SQL を検査し、結果を JSON Lines で受け取る
osmia lint --declaration schema.sql --format json - < query.sql
```

SQL のファイルまたは標準入力を静的に検査する（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。サーバーにも、データディレクトリにも、触れない。

* **対象とオプション：**
  * 対象のパス、ディレクトリ走査、`-`、および標準入力の扱いは [`osmia fmt`](#osmia-fmt) と同じとする。どの入力も書き換えない。
  * 受け付けるフラグは `--declaration <パス>` と `--format <table|json>`（環境変数 `OSMIA_FORMAT`。既定値は標準出力が端末なら `table`、それ以外は `json`）だけとする。それ以外のフラグ、`table` と `json` 以外の `--format` の値、`-` とパスの同時指定、またはパスを省略して標準入力が端末である場合は、終了コード `3` のエラーとする。設定ファイルや、`OSMIA_FORMAT` 以外の環境変数は読まない。
* **検査の範囲：**
  * **`--declaration` を指定しない場合：** 字句・構文の誤り、[SQL の文と入れ子の上限](limits.ja.md#大きさと時間の上限)の超過、ならびにカタログなしで決まる誤り（組み込み型の型パラメータの誤り、存在しない組み込み関数名や引数の数の不一致、Row-Indexed でない `INSERT` / `EMIT` や `START JOB INSERT` への [`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) 指定を含む文ごとの句の組み合わせの違反、名前付きパラメータ `$<名前>` と [`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) ラベルの名前の規則違反、制御パラメータ集合が空になる [`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) 項）を検査する。
  * **`--declaration <パス>` を指定した場合：** 上の検査に加え、指定した[スキーマの宣言](migrations.ja.md#スキーマの宣言)（1 つのファイル、または `.sql` ファイルを置いたディレクトリ）をメモリ上の空のカタログへ読み込み（[1 つの定義とカタログ全体の上限](limits.ja.md#大きさと時間の上限)を含む）、各文の名前解決（名前空間、[名目型](types.ja.md#名目型)、テーブル、列、制約（[`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key) を含む）、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) と [`FROM ... LET`](sql.ja.md#行ローカル束縛from--let)、廃止前の[リンク](tables.ja.md#リンク)、Stream、Queue、Consumer、Schedule、ロール、トークンおよびトークン発行元の参照ロールとテナント型、システムビュー）と、式・演算子・関数・代入・`EMIT`・制約の型の整合性（[パラメータと型推論](expressions.ja.md#パラメータと型推論)を含む）を検査する。宣言自体に SQL の誤りがある場合は、同じ出力形式で宣言の誤りを出力して終了コード `1` で終了する。
  * 複数の文を含む 1 つの入力（1 ファイルまたは標準入力）では、先頭から順に検査し、`--declaration` を指定している場合は妥当な DDL をその入力用のカタログの写しへ反映したうえで後続の文を検査する。異なるファイルの間ではカタログの変更を引き継がない。
  * リクエストの `tenant` 指定、認証情報と権限、パラメータの実行時の値、および既存の行やイベントの有無に依存するエラーは検査せず、どの有効なリクエストとしても成立しない文（[主キー](tables.ja.md#主キー)または [`TENANT KEY` 列](tenants.ja.md#読み書きできる範囲)への `UPDATE` / `ON CONFLICT DO UPDATE` の代入、通常 SQL での異なる `TENANT TYPE` の `TENANT KEY` オブジェクトや非テナント専用オブジェクト（`GLOBAL` オブジェクト・モード ② 専用 `system.*` ビュー）との混在、通常 SQL でのテナント横断専用運用ビュー（`system.tenant_fences`・`system.tenant_stats`・`system.outbox`）の参照、横断対象（`TENANT` オブジェクトまたはモード ③ 対応 `system.*` ビュー）を参照しない `CROSS TENANT` クエリや `CROSS TENANT` クエリでの `GLOBAL` オブジェクト・モード ② 専用 `system.*` ビュー混在、非テナント対象に対する `START JOB CROSS TENANT` やすぐ終わる DDL・`ALTER STREAM`・`ALTER QUEUE` に対する `START JOB`、`TENANT KEY` Stream・Queue に対する `TENANT KEY` 列を省いた `EMIT ASYNC INTO`、`EMIT ASYNC INTO` への `VISIBLE AT` / `VISIBLE AFTER` / `NAMED` 指定、`SHARED` テーブルへの書き込みと `TENANT KEY` オブジェクトの混在など）だけを誤りとする。
* **上限、出力、終了コード：**
  * 1 つの入力（宣言と検査対象の各ファイルまたは標準入力）は `64 MiB` までとする。ファイルの読み取りの失敗または 1 入力 `64 MiB` の超過があった場合は、理由を標準エラー出力へ書き、残りのファイルがあれば続けたうえで終了コード `1` で終了する。
  * 問題（誤りおよび警告）がなく、ファイルの読み取りの失敗もない場合は、標準出力にも標準エラー出力にも何も書かずに終了コード `0` で終了する。
  * SQL の誤り（文・定義・カタログの上限超過を含む）が見つかった場合は、すべての対象を検査したうえで結果を標準出力へ書き、終了コード `1` で終了する。また、`SELECT` や `RETURNING` の出力列で `.col` や `.(...)` を伴わずに対象テーブル行の `Struct` 全体をそのまま露出する無射影の [`@<table><key>(...)`](expressions.ja.md#候補キー参照関数tablekey) は、SQL 実行上は `SELECT *` と同じく許容されるため誤りとはせず、意図せぬ全列露出に対する警告として標準出力へ出力する（警告のみで誤りが 0 件の場合は終了コード `0` とする）。これは開発中に手元で使う静的検査の出力であり、サーバーの応答の警告（[警告を返さない](errors-and-logs.ja.md#警告を返さない)）ではない。どの出力文面にもリテラルなどのデータの値は含めない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。
  * `--format json` では、見つかった問題ごとに次の項目を持つ 1 つの JSON オブジェクトを 1 行（JSON Lines）で標準出力へ書く。`--format table` の表示文面は約束しない（[互換性](operations.ja.md#互換性)）。

| 項目 | 型 | 内容 |
| --- | --- | --- |
| `path` | 文字列 | ファイルのパス（標準入力は `"<stdin>"`） |
| `offset` | 数 | その入力の先頭からの 0 始まりのバイト位置（特定の位置に決まらない場合は `0`） |
| `line` | 数 | 1 始まりの行番号（`\n` ごとに 1 増える） |
| `column` | 数 | その行の先頭からの 1 始まりのバイト位置 |
| `severity` | 文字列 | `"error"`（誤り）か `"warning"`（警告） |
| `reason` | 文字列 | 対応するエラーの [`reason`](api.ja.md#エラー)。警告では空の文字列 |
| `message` | 文字列 | 誤りまたは警告の説明（文面は約束しない） |

## `osmia query check`

```sh
# カレントディレクトリの schema.sql と queries.toml を静的に検証する
osmia query check

# スキーマとマニフェスト群を指定し、型付き SDK 生成用の正規 JSON IR を出力する
osmia query check --schema schema.sql --queries queries/ --format json > queries.ir.json
```

[スキーマの宣言](migrations.ja.md#スキーマの宣言)と TOML 形式のクエリマニフェストを読み込み、同じバイナリ内の SQL エンジンとカタログをメモリだけで動かして、型・競合範囲・カーソルページング・イベント購読・最小権限の 5 つを行データなしで静的に証明し、各言語の公式 SDK コード生成器が入力とする正規 JSON IR を出力する（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。サーバーにも、データディレクトリにも、触れない。

* **対象とオプション：**
  * 受け付けるフラグは `--schema <パス>`（既定値：`./schema.sql`。1 つのファイル、または `.sql` ファイルを置いたディレクトリ）、`--queries <パス>`（既定値：`./queries.toml`。1 つの `.toml` ファイル、または `.toml` ファイルを置いたディレクトリ。ディレクトリは `.` で始まる名前とシンボリックリンクを除いて再帰的に名前の順でたどる）、および `--format <table|json>`（環境変数 `OSMIA_FORMAT`。既定値は標準出力が端末なら `table`、それ以外は `json`）だけとする。それ以外のフラグや位置引数は終了コード `3` のエラーとし、設定ファイルや他の環境変数は読まない。
* **クエリマニフェスト（`queries.toml`）：**
  * SQL のコメントに意味を持たせない原則（[`tag`](api.ja.md#tag)、[スキーマの宣言](migrations.ja.md#スキーマの宣言)）を守り、一括トランザクションの複数文・`assert` や `ROLE` / `TENANT` 契約まで表現できるよう、未知フィールドを拒否する厳格な TOML v1.0.0 で記述する（SQL 自体はインラインの `sql` またはマニフェストからの相対パス `sql_file` のどちらでも置けるため、`sql_file` に置いた純粋な `.sql` は [`osmia fmt`](#osmia-fmt) と [`osmia lint --declaration`](#osmia-lint) をそのまま通る。`sql` と `sql_file` の同時指定、`..` を含むパス・絶対パス・シンボリックリンク、または 2 文以上を含む `sql_file` は拒否する）。
  * 最上位には `version = 1`、任意の `[defaults]`（`role`、`tenant`、`tenant_scoped`）、および公開 RPC に対応する 7 種類の操作配列 `[[query]]`（`Query`）、`[[batch_tx]]`（`ExecuteTx`）、`[[interactive_tx]]`（`Transaction`）、`[[catalog_tx]]`（`ExecuteCatalogTx`）、`[[job]]`（`StartJob`）、`[[job_control]]`（`ControlJob`）、`[[control]]`（`Control`）を置く。
  * 各操作の `name` は `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$`（2〜16 階層、各階層 63 バイト以内、全体 255 バイト以内）とし、[`tag`](api.ja.md#tag) を持つ RPC（`Query`、`Watch`、`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、`StartJob`）ではエスケープなしでそのままリクエストの `tag` になる。マニフェスト全体での `name` の重複、および `_` と `.` を畳んで `PascalCase` / `camelCase` にした生成識別子の衝突（トランザクション内の `steps` の `step` 名および `optional_groups` 名の衝突を含む）はエラーとする。
  * `[[query]]` は `name`、`role`、`tenant`（宣言済みの [`CREATE TENANT TYPE`](types.ja.md#テナント型) を指す `"<名前空間>.<型名>"`、またはテナントなしの `"none"`）、任意の `tenant_scoped`（`bool`、既定値 `false`。認証情報のスコープがその単一テナントに縛られた JWT での実行を想定するかどうかを表し、`tenant` にテナント型を指定したときだけ `true` にできる）、任意の `watchable`（`bool`、既定値 `false`。同じクエリ定義から [`Watch`](api.ja.md#watch-とウォーターマーク) およびライブ再読取ラッパーも生成し、`Watch` の静的制約を併せて証明するかどうかを表す）、`sql` / `sql_file`、共起する省略可能パラメータを 1 つの生成構造体へ束ねる任意の `optional_groups`（`{ "<グループ名>" = ["<param>", ...] }`）、`paginated`、および明示オプトイン（`allow_unindexed_page`、`allow_unindexed_page_branches`、`allow_residual_optional`、および `watchable = true` のときだけ指定できる `allow_full_scan`）を持つ（全テナント横断スキャンは SQL 文先頭の `CROSS TENANT` 自体が明示宣言となるため外付けの `allow_cross_tenant_scan` は持たず、`CROSS TENANT` クエリでは `tenant = "none"`・`tenant_scoped = false`・`paginated = false`・`watchable = false` を検証する。また `watchable = false` の通常 `[[query]]` は読取範囲を記録しないため `allow_full_scan` を指定できず、指定した場合はエラーとする）。
  * `[[batch_tx]]` は `name`、`role`、`tenant`（`"<名前空間>.<型名>"`、または Global Shard を指す `"none"`）、任意の `tenant_scoped`、任意の `read_only`（`bool`、既定値 `false`。[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)）、任意の `idempotency_ttl`（`read_only = true` との併用は不可）、および `ExecuteTxRequest.steps` と 1 対 1 に対応する単一の順序付き配列 `steps` を持つ。各要素は `step`（ステップ名）、`sql` / `sql_file`、任意の `bind`（厳格な TOML v1.0.0 で複数行記述できるインラインテーブル配列 `bind = [ { ... }, ... ]`。各要素はステップ内で一意かつその文に存在する `param` と、外部引数名を束ねる `{ param, arg }`・先行ステップの単一行 1 列を束ねる `{ param, step, column }`・先行ステップの `0..N` 行の 1 列以上を配列で束ねる `{ param, step, columns }` の 3 形式のうちちょうど 1 つを持ち、`bind` に書かない SQL パラメータは既定で `arg = "<param>"` として扱う）、任意の `assert`（`{ matched_eq | matched_min | matched_max, changed_eq | changed_min | changed_max }`。`matched_*` と `changed_*` はそれぞれ高々 1 つとし、各値は非負整数リテラル、または 1 キーのインラインテーブル `{ param = "<param>" }`・`{ param_len = "<param>" }` のいずれかとする）、`optional_groups`、`paginated`、および明示オプトイン（`allow_unsubscribed_emit`、`allow_full_scan`、`allow_wide_index_conflict`、`allow_residual_optional`、`allow_unindexed_page`、`allow_unindexed_page_branches`。`read_only = true` では `SELECT` のみを受け付け、前 3 つの書き込み競合オプトインは指定不可）を持つ（すべてのデータ操作と決着・`CANCEL ON <target> { RECEIPT | NAMED }` が対象明示の SQL 文に統一されているため、ステップ種別 `kind` や外付けの対象ヒントは持たない）。
  * `[[interactive_tx]]` は `name`、`role`、`tenant`、任意の `tenant_scoped`、任意の `read_only`（`bool`、既定値 `false`。[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)）、任意の `idempotency_ttl`（`read_only = true` との併用は不可）、およびそのトランザクションで生成ハンドルから `TransactionRequest.execute` として呼び出せる閉じたステップ集合 `steps`（1 つ以上を必須とし、5 つの静的証明は `steps` 全体に適用する。項目は `[[batch_tx]]` の `steps` から `bind` を除いたもの。`bind` は `[[interactive_tx]].steps` および他の非一括操作では拒否する。`read_only = true` では `SELECT` のみを受け付け書き込み競合オプトイン項目は持たず、`read_only = false` では対話型トランザクションで返せない `EMIT` / `TRIGGER SCHEDULE` / `INSERT INTO dead_letters()` のコミット時確定列 `_seq`・`_emitted_at`・`_visible_at`・`_dead_lettered_at`・`_caused_by`、`AT` 省略時の `_scheduled_at`、および `RETURNING *` を `INVALID_REQUEST` で静的に拒否する。[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）を持つ。
  * `[[catalog_tx]]` は `name`、`role`、任意の `idempotency_ttl`、および `ExecuteCatalogTxRequest.statements` に対応する `statements`（各要素は `step` と `sql` / `sql_file`）を持つ。
  * `[[job]]` は `name`、`role`、`tenant`（単一テナント DML ジョブでは `"<名前空間>.<型名>"`、非テナント DML ジョブ・`START JOB CROSS TENANT`・`START JOB ALTER TABLE` では `"none"`）、任意の `tenant_scoped`（`tenant` にテナント型を指定した単一テナント DML ジョブでのみ `true` にでき、`tenant = "none"` では `false` であることを静的に検証する）、任意の `idempotency_ttl`、`sql` / `sql_file`（`START JOB` で始まる 1 文）、任意の `optional_groups`、および残余 `OPTIONAL` の明示オプトイン `allow_residual_optional` を持つ（`START JOB ALTER TABLE` と `START JOB CROSS TENANT` では `tenant = "none"` を、`CROSS TENANT` のない `TENANT KEY` 対象ジョブでは対象オブジェクトと同じ `tenant` 型を、非テナント対象ジョブでは `tenant = "none"` を静的に検証する）。
  * `[[job_control]]` は `name`、`role`、`tenant`（単一テナント DML ジョブの制御では `"<名前空間>.<型名>"`、非テナントジョブの制御では `"none"`）、任意の `tenant_scoped`（`tenant` にテナント型を指定した単一テナント DML ジョブ制御でのみ `true` にでき、`tenant = "none"` では `false` であることを静的に検証する）、対象ジョブ種別と必要権限を特定する任意の `job`（同じマニフェスト群で宣言された同じ `tenant` を持つ `[[job]]` 操作の `name`。`role` が `admin` でない場合は必須）、および `sql` / `sql_file`（`{ PAUSE | RESUME | KILL } JOB` の 1 文）を持つ。
  * `[[control]]` は `name`、`role`、任意の `tenant_scoped`（`[defaults]` からの継承を含め常に `false` であることを静的に検証する）、および `sql` / `sql_file` を持つ。
* **5 つの静的証明：**
  1. **入出力の型と 3 値状態の解決：** [パラメータと型推論](expressions.ja.md#パラメータと型推論)および [`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) の規則に従い、すべての `$<名前>` の完全な型と省略可否を静的に確定する（型が 1 つに定まらないパラメータは `AMBIGUOUS_PARAM_TYPE` で拒否する）。3 値論理の比較演算（`=`、`!=`、`<`、`<=`、`>`、`>=`、`[NOT] BETWEEN`、`[NOT] IN`）、配列・`Map` の述語や添字（`has`、`has_any`、`has_all`、`map_contains_key`、`[...]`）、`unnest`、非 `Nullable` 列への書き込み、または [`Func`（`@<table><key>`・ラムダ・`LET` 束縛関数）](expressions.ja.md#func-型とパイプラインとラムダ)の非 `Nullable` 仮引数位置にのみ現れるパラメータは意図しない `NULL` 入力を防ぐため生成入力型を非 `Nullable` とし、`IS [NOT] DISTINCT FROM`・`Nullable` 列への書き込み・`Func` の `Nullable(T)` 仮引数位置・最終引数以外の `COALESCE`・明示的な `CAST($<名前> AS Nullable(...))` に現れるパラメータだけ `Nullable` を開く（必須 `T`、省略可 `Opt<T>`、省略も `NULL` 指定も可 `Opt<Nullable<T>>` の 3 状態）。さらに `bind` と `assert` を静的に証明する：
     * `[[batch_tx]]` 全体で同じ外部引数名 `arg` を共有する未束縛・`{ param, arg }` パラメータは 1 つの操作入力フィールドへ統合し、推論型が衝突する場合は `TYPE_MISMATCH` とする（`step` で束縛したパラメータは外部入力から除く）。
     * `bind` の `{ param, step, column }` / `{ param, step, columns }` では、先行ステップの参照列がコミット時確定列でないこと（違反は `INVALID_REQUEST`）、および宛先パラメータの推論仕様と保守的に型・名目型・`NULL` 許容性が整合すること（平坦 `Array(T)` への `Nullable(T)` 列束縛もオフライン検査では保守的に拒否し、1 フィールド `Struct` 包み込みの `Array(Struct(<f> <T>))` では `NULL` 許容性を保つ）を確かめる。
     * `bind` の `{ param, step, column }` では、先行ステップが常に 1 行を返すことを静的に要求する。これを満たすのは、本質的に 1 行を返す文（`ON CONFLICT DO NOTHING`・`DO UPDATE WHERE`・`ON CONFLICT IGNORE`・`ON ROW ERROR SKIP` を持たない 1 組の `INSERT` / `EMIT`、および `TRIGGER SCHEDULE`）、または定数 `1` の `assert`（`SELECT` / `UPDATE` / `DELETE` の `matched_eq = 1`、1 組入力の `INSERT ... ON CONFLICT DO UPDATE` を含む `INSERT` / `EMIT` の `changed_eq = 1`）だけとする。動的な `{ param = ... }` や `{ param_len = ... }` は実行時に `0` または `2` 以上となりうるため、静的 1 行証明を満たさない。
     * `assert` では、各軸がその文に適用可能であること、静的な軸間矛盾（`changed_count <= matched_count` が成り立つ文での定数 `min_changed > max_matched` など）がないこと、`{ param = ... }` / `{ param_len = ... }` がそのステップの `$<param>` を指して省略可能な `OPTIONAL` 制御パラメータや `DEFAULT` 付き `ORDER BY SWITCH` パラメータを指さないこと（いずれも違反は `INVALID_REQUEST`）、および `$<param>` の非 `NULL` 基底型が `{ param }` で `INT64` / `UINT64`、`{ param_len }` で `Array` / `Map` であること（違反は `TYPE_MISMATCH`）を確かめ、`assert` が参照する外部パラメータは生成入力型を非 `Nullable` へ狭める。
     * `optional_groups` で束ねたパラメータが対応する `OPTIONAL` 項の制御パラメータ集合と一致し All-or-Nothing 規則を型で満たすこと、および結果列に空名や重複名がないこと（`Nullable(Array(...))` や `Nullable(Map(...))` を含む再帰的型記述子の確定を含む）を確かめる。
  2. **Serializable OCC 競合爆発半径と残余 `OPTIONAL` の双極検査：**
     * `read_only = false` で書き込み・発行・決着を 1 つ以上含む `[[batch_tx]]` と `[[interactive_tx]]`（`steps` に含むもの）について、すべての `OPTIONAL` を省略した**最小極**でテーブルの主キー・`UNIQUE`・単一列ビットマップ索引、または Stream 範囲のいずれも使わない全件走査（`FULL_SCAN_IN_RW_TX`）および参照先に索引のない [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) または `LINK` 横断 `WHERE`（`PATH_PREDICATE_UNNARROWED`）を拒否する（`allow_full_scan = true` で明示許可）。続けて、すべての `OPTIONAL` を有効化した**最大極**で複数ビットマップ索引の和集合となる広い競合範囲・`NOT` / `!=` / `NOT IN` ビットマップ・単一行引きでない `FOREIGN KEY` または `LINK` の参照先テーブルの削除（`WIDE_BITMAP_CONFLICT_IN_RW_TX`、`allow_wide_index_conflict = true` で明示許可）、`TENANT KEY` オブジェクト（テーブル・Stream・Queue）への `tenant = "none"` の通常 SQL 読み書き・同期発行（`MISSING_TENANT_ACCESS`）、操作の `tenant` と異なる `TENANT TYPE` のオブジェクトへの直接読み書き・同期 `EMIT`（`TENANT_MISMATCH`）、および同一 `[[batch_tx]]` 内の `FOREIGN KEY` または `LINK ... ENFORCED` の依存と逆順の `DELETE` / `TRUNCATE` を拒否する。
     * `watchable = true` の `[[query]]` について、[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)が禁じる対象・関数・非決定的順序（`CROSS TENANT`、`unsettled_events()`、`system.*`、`EXPLAIN`、`NOW()`、`uuidv7()`、`uuidv4()`、および一意順序または高々 1 行の根拠を持たない `ARRAY(<query>)` / `LIMIT`）を `INVALID_REQUEST` で拒否し、さらにすべての `OPTIONAL` を省略した**最小極**でテーブルの主キー・`UNIQUE`・単一列ビットマップ索引、または Stream 範囲のいずれも使わない全件走査（`FULL_SCAN_IN_WATCH`）および参照先に索引のない [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) または `LINK` 横断 `WHERE`（`PATH_PREDICATE_UNNARROWED`）を拒否する（`allow_full_scan = true` で明示許可）。
     * `[[query]]` および `[[job]]` を含むすべてのテーブル読み取りについて、どの索引（主キー・`UNIQUE`・単一列ビットマップ索引・リンクをまたぐ条件に使う索引）も使わず残余フィルタになる `WHERE` の `OPTIONAL` 項を `UNINDEXED_OPTIONAL_PREDICATE` で拒否する（`allow_residual_optional = true` で明示許可。単一列ビットマップ索引を持たない `FROM <stream>`・`unsettled_events()`・`scheduled_events()`・`dead_letters()`・`system.*`、および `HAVING` の `OPTIONAL` は対象外であり、`CROSS TENANT` を `[[batch_tx]]` や `[[interactive_tx]]` に書いた場合、および `unsettled_events()`・`system.auto_increments` を `read_only = false` の `[[batch_tx]]` / `[[interactive_tx]]` に書いた場合は `INVALID_REQUEST` で拒否する）。
  3. **キー順カーソルページングの全分岐検査：** `paginated = true` の `SELECT` が[ページング](api.ja.md#ページング)の条件を満たし、静的な `ORDER BY` または [`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) の**すべてのソート分岐**で [`EXPLAIN`](sql.ja.md#explain) の `key_ordered` が `TRUE` になることを確かめる。ヒープページング（`key_ordered = FALSE`）になる分岐がある場合は `UNINDEXED_PAGINATION` で拒否する（全分岐の許可は `allow_unindexed_page = true`、特定のソート分岐ラベルだけの局所許可は `allow_unindexed_page_branches = ["<ラベル>", ...]`）。
  4. **未購読 `EMIT`（Dead Emit）とイベント列整合性の検査：** SQL の `EMIT`（`EMIT ASYNC INTO` を含む）のうち、対象が **Stream** であるものについて、その Stream を購読する `CREATE CONSUMER` が 1 つ以上宣言されていることを確かめ、0 個の場合は `DEAD_EMIT_UNSUBSCRIBED` で拒否する（`allow_unsubscribed_emit = true` で明示許可。対象が **Queue** である場合はそれ自身が消費窓口を持つため `DEAD_EMIT_UNSUBSCRIBED` にはならない。また多段階の DDL ロールアウトを妨げないよう [`osmia migrate validate`](migrations.ja.md#osmia-migrate-validate) ではエラーにしない）。あわせて、`EMIT ASYNC INTO` の対象が `TENANT KEY` Stream・Queue である場合は `TENANT KEY` 列が明示されていること（グローバル対象では `TENANT KEY` 列を持たない）および時刻指定句を併用していないことを確かめる。
  5. **`ROLE` / `GRANT` / `TENANT` 最小権限の検査：** ロールの継承閉包（32 段以内）と組み込みロール（`admin`、`read_all`、`monitor`）を展開し、操作の `tenant`・`tenant_scoped`・RPC 種別（`read_only = false` の `[[batch_tx]]`・`[[interactive_tx]]` での全 `system.*` 参照禁止と `read_only = true` での `system.auto_increments` 以外の `system.*` 参照禁止、`[[catalog_tx]]`・`[[control]]` および `tenant = "none"` の `[[job]]` / `[[job_control]]` での `tenant_scoped = false` 強制、DDL の `[[job]]` での対象名前空間（`FOREIGN KEY` の追加では参照先テーブルの名前空間も）の `ALTER` 権限（`TENANT KEY` 付き対象でも `ANY TENANT` や `JOB` は不要）、DML の `[[job]]` での枠占有対象（`INSERT ... SELECT` の読む元を含む）すべてに対する DML 権限＋`JOB` 権限、`[[job_control]]` での `admin` または `job` で指定した `[[job]]` と同じ必要権限の保持検査、`[[control]]` の `DROP OUTBOX { FROM | TO } TENANT <型名> <式>` での `admin` または `<型名>` の `ANY TENANT`＋`PURGE` 権限、`tenant = "<名前空間>.<型名>"` のときの非公開 `GLOBAL` オブジェクトおよびモード ① 非対応 `system.*` ビューへのアクセス遮断、`tenant_scoped = false` での送信元 `TENANT TYPE` に対する `ANY TENANT` 要求（ただし `FENCE TENANT` / `UNFENCE TENANT` のみからなるトランザクションでは単独の `FENCE`、`PURGE TENANT` のみからなるトランザクションでは単独の `PURGE`、`FENCE` / `UNFENCE` と `PURGE TENANT` のみでは `FENCE` と `PURGE` で足り、テーブル・Stream・Queue・`system.*` ステップを含むときだけ `ANY TENANT` も要る）、`tenant_scoped = true` での送信元 `ANY TENANT` 免除、`tenant = "none"` のときの通常 SQL のモード ② スコープ制約・`CROSS TENANT` クエリでの全参照 `TENANT TYPE` に対する `CROSS TENANT SELECT` と `system.*` 横断時の `monitor` / `admin` 要件・`START JOB CROSS TENANT` での対象 `TENANT TYPE` に対する `ANY TENANT`）と、`OPTIONAL` 最大極を含む全参照オブジェクト（`GRANT SELECT ON TABLE system.<ビュー名>` を含む各 `system.*` ビューおよびユーザーオブジェクトの権限、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) 参照先（および廃止前の `LINK` たどり先）の `SELECT` 権限、Stream 上の `SUBSCRIBE` 権限、Queue と Consumer の `INSERT`（`dead_letters()` 直接投入用）および `SELECT`（`unsettled_events()`・`dead_letters()` 共通）を含む各権限、ならびに宛先 `TENANT TYPE` の `ANY TENANT` を要求しない `EMIT ASYNC INTO` 対象の `EMIT ASYNC` 権限を含む）の必要権限を直交規則どおり満たすことを確かめる。
* **上限、出力、終了コード：**
  * カタログ全体は `64 MiB`、1 つの `.toml` ファイルは `16 MiB`、マニフェストと参照 SQL ファイルの合計は `64 MiB`、操作数は `10,000` 個、1 トランザクションのステップ数（`steps`）は `1,000` 個までとし、超過は `SIZE_LIMIT_EXCEEDED` とする。
  * 警告は持たない（[警告を返さない](errors-and-logs.ja.md#警告を返さない)）。違反が 1 つでもあればすべての対象を検査したうえでエラー（リテラルなどのデータの値は一切含めない。[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）を出力して終了コード `1` で終了する（`--format json` では `path`・`line`・`column`・`operation`・`step`・`reason`・`check_code`・`message` を持つ JSON Lines を標準出力へ書く）。
  * すべての証明を通過した場合は終了コード `0` で終了し、`--format json` では `name` の UTF-8 バイト順に正規化された決定論的な正規 JSON IR（`schema_version: 1`。各操作の `tag`、`tenant`（`"<名前空間>.<型名>"` または `"none"`）・`tenant_scoped`・`watchable`・統合済み外部入力 `params`、順序付き `steps`、各ステップの `fingerprint`・3 値状態の `params`・解決済みパラメータ結線（`arg` または `step_ref`）・`optional_groups`・`assert`（`matched` / `changed` ごとの `{ "op": "eq" | "min" | "max", "count": <n> | "param": "<name>" | "param_len": "<name>" }`）・`has_matched_count`（`bool`）・`has_changed_count`（`bool`）・`sort_switch` 分岐一覧と分岐別 `key_ordered`・再帰的型記述子を持つ `columns`・[`has_row_errors`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip)（`bool`：`ON ROW ERROR SKIP` の有無）・[`returns_row_indices`](sql.ja.md#文の結果)（`bool`：`ON ROW ERROR SKIP`・`ON CONFLICT DO NOTHING`・`ON CONFLICT ... DO UPDATE WHERE ...`・`EMIT ... ON CONFLICT IGNORE` のいずれかを持ち途中行スキップが起こりうる Row-Indexed な `INSERT` / `EMIT ... RETURNING` のとき `true`）・`reads`、`subscribed_consumers`、`required_privileges`、`opt_ins`、ならびに対象 `TABLE`・`EVENT`・`TASK`（および撤去前の Stream・Queue）のスコープ・`TENANT KEY` 列・`TENANT TYPE`・制約一覧（`FOREIGN KEY` の参照先情報を含む。旧リンク一覧は Milestone 58 で廃止）と列スキーマを含む）を標準出力へ書き出す（[静的クエリ検証と型付きコード生成](sdk.ja.md#静的クエリ検証と型付きコード生成)、[互換性](operations.ja.md#互換性)）。

* **[`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)・[`SCHEDULE`](types.ja.md#schedule) 値型の静的検査（`osmia fmt`・`osmia lint`・`osmia query check`）：** `osmia fmt` と `osmia lint` は `EVENT`・`TASK` の DDL / DML と `SCHEDULE` 型関数を整形・検査し、`osmia query check`（[Milestone 40](../roadmap.ja.md#milestone-40静的クエリ検証と型付きコード生成)）は `FROM <event>`・`FROM <task>`（`Watch` での貸出列参照禁止、書き込みトランザクションでの貸出列参照禁止、主キー 1 件の節目列読取と未終結状態索引の競合範囲検査を含む）、`EMIT INTO <event>`（購読 `TASK` が 0 個の `EVENT` に対する未購読 `EMIT` 検査を含む）、`TASK` の専用 3 文と決着 `<receipt>` 単独パラメータ規則、および `EVENT` / `TASK` の権限・`START JOB` `JOB` 権限を 5 つの静的証明に含める。
* **`FOREIGN KEY`・`@<table><key>`・`Func` / `|>` / `{(...) -> ...}`・`FROM ... LET` の整形と静的検査：** `osmia fmt`・`osmia lint`・`osmia query check` は Milestone 37 / 40（いずれも Milestone 58 の `LINK` 完全撤去後に開始）において、上記の `FOREIGN KEY`・`@<table><key>`（無射影 `SELECT @<table><key>(...)` に対する `osmia lint` の警告を含む）・`|>`・ラムダ・`FROM ... LET`・`CANCEL IF ABSENT (@<table><pk>(...))` を整形・静的証明の対象とする。

## `osmia auth`

```sh
# 静的トークン（osmia_tok_...）とその SHA-256 検証子を手元で生成する
osmia auth keygen --format json

# 単一テナント遮断用の fence_token（osmia_fence_...）を手元で生成する
osmia auth keygen --fence --format json

# schema.sql と auth.toml（または環境別ディレクトリ auth/）の整合を静的に検査する
osmia auth check
osmia auth check --schema schema.sql --auth auth/

# 実行環境の環境変数を解決し、接続先サーバーの静的トークンと TOKEN ISSUER を宣言と原子的に一致させる
osmia auth sync --addr 10.0.0.11:7600 --auth auth.toml
osmia auth sync --addr 10.0.0.11:7600 --auth auth/staging.toml --dry-run
```

```toml
version = 1

[[token]]
name   = "billing_worker_v1"
role   = "billing_worker"
sha256 = { env = "BILLING_WORKER_V1_SHA256" }

[[token]]
name       = "ci_migrator_2027q1"
role       = "schema_migrator"
sha256     = "8e7d6c5b4a3f2e1d0c9b8a7f6e5d4c3b2a1f0e9d8c7b6a5f4e3d2c1b0a9f8e7d"
expires_at = "2027-03-31T00:00:00Z"

[[token_issuer]]
name         = "customer_portal_auth"
issuer       = { env = "PORTAL_JWT_ISSUER" }
jwks_url     = { env = "PORTAL_JWT_JWKS_URL" }
audience     = { env = "PORTAL_JWT_AUDIENCE" }
roles        = ["portal_member", "portal_viewer"]
role_claim   = "osmia_roles"
tenant_type  = "billing.workspace_id"
tenant_claim = "workspace_id"

[[token_issuer]]
name     = "billing_bff_workload"
issuer   = "https://accounts.google.com"
jwks_url = "https://www.googleapis.com/oauth2/v3/certs"
audience = { env = "BFF_JWT_AUDIENCE" }
subject  = { env = "BFF_SERVICE_ACCOUNT_SUB" }
roles    = ["billing_service"]
```

トークン平文値と検証子のオフライン生成（`osmia auth keygen`）、および環境ごとに異なる[静的トークン](security.ja.md#静的トークン)（初期管理者用の予約名 `admin` を除く）と外部 JWT 発行元（[`TOKEN ISSUER`](security.ja.md#外部の認証基盤が発行する-jwt)）を専用 TOML マニフェスト `auth.toml` で宣言したスキーマ宣言とのオフライン整合検査（`osmia auth check`）・稼働中サーバーへの単一 `ExecuteCatalogTx` 収束（`osmia auth sync`）を行う（実装する Milestone で [`defs/cli.txtpb`](../../defs/cli.txtpb) に加える）。

* **`osmia auth keygen`（バイナリ専用）：**
  * サーバーにもデータディレクトリにもファイルにも触れず、設定ファイルや `--format`（`OSMIA_FORMAT`）以外の環境変数は読まない。受け付けるフラグは `--fence` と `--format <table|json>` だけとし、それ以外のフラグや位置引数は終了コード `3` のエラーとする。
  * `--fence` を指定しない場合は、32 バイトの暗号論的乱数から正規形式の静的トークン平文値（`osmia_tok_<43文字>`）とその ASCII バイト列の SHA-256 ダイジェスト（小文字 16 進数 64 桁）を生成して標準出力へ書く（`--format json` では `token` と `sha256` を持つ 1 つの JSON オブジェクトを 1 行で出力する）。平文値はシークレット管理基盤またはアプリの環境変数へ渡し、`sha256` だけを `CREATE TOKEN` または `auth.toml` に登録する。
  * `--fence` を指定した場合は、32 バイトの暗号論的乱数から正規形式の [`fence_token`](tenants.ja.md#fence-tenant-と-unfence-tenant)（`osmia_fence_<43文字>`）を生成して標準出力へ書く（`--format json` では `fence_token` を持つ 1 つの JSON オブジェクトを 1 行で出力する）。
* **認証マニフェスト（`auth.toml`）：**
  * 未知フィールドを拒否する厳格な TOML v1.0.0 で記述する。最上位には必須の `version = 1`、0 個以上の `[[token]]` 配列（省略時は空配列＝予約名 `admin` 以外の静的トークンなし）、および 0 個以上の `[[token_issuer]]` 配列（省略時は空配列＝登録済み `TOKEN ISSUER` なし）だけを置く。文字列リテラル内の暗黙の変数展開（`"${VAR}"` など）は行わない。
  * **`[[token]]` の項目：**
    * **静的リテラル必須（スキーマ契約）：** `name`（必須：[名前の規則](limits.ja.md#名前の規則)。同じファイル内での `[[token]]` 間の重複と、初期管理者用の予約名 `"admin"` はエラー）と `role`（必須：組み込みロールまたは `--schema` で宣言されたロールとして存在するロール名）は、静的な TOML 文字列だけで書き、`{ env = ... }` は受け付けない。
    * **環境変数参照を許す項目（環境別検証子・期限）：** 必須の `sha256`（小文字 16 進数 64 桁）と省略可能な `expires_at`（`TIMESTAMP` リテラルと同じ書式。省略時は `NULL`＝無期限）は、空でない文字列リテラル `"..."` または単一キー `env` だけを持つインラインテーブル `{ env = "<変数名>" }`（`<変数名>` は `^[A-Z_][A-Z0-9_]*$`）のどちらかで書く。異なる `[[token]]` 要素に同じ `sha256` を指定することはできない。
  * **`[[token_issuer]]` の項目：**
    * **静的リテラル必須（スキーマ契約）：** `name`（必須：[名前の規則](limits.ja.md#名前の規則)。同じファイル内での `[[token_issuer]]` 間の重複はエラー）、`roles`（必須：1 要素以上・重複なし・空文字なしのロール名配列 `["...", ...]`。各要素が組み込みロールまたは `--schema` で宣言されたロールとして存在しなければならない）、および省略可能な `tenant_type`（JWT を縛る[テナント型](types.ja.md#テナント型)名 `"<名前空間>.<型名>"`、`.` なしは `"public.<型名>"`。`tenant_claim` と両方指定するか両方省略するかの対称必須）は、静的な TOML リテラルだけで書き、`{ env = ... }` は受け付けない。
    * **環境変数参照を許す項目（環境別座標）：** 必須の `issuer`・`jwks_url`・`audience`、および省略可能な `subject`・`role_claim`・`tenant_claim` は、空でない文字列リテラル `"..."` または `{ env = "<変数名>" }` のどちらかで書く（省略した任意項目は `NULL` となる）。
* **`osmia auth check`（ファイル専用）：**
  * サーバーにもデータディレクトリにも触れず、設定ファイルや `OSMIA_FORMAT` 以外の環境変数は読まない。受け付けるフラグは `--schema <パス>`（既定値：`./schema.sql`。1 つのファイル、または `.sql` を置いたディレクトリ）、`--auth <パス>`（既定値：`./auth.toml`。1 つの `.toml` ファイル、または `.toml` ファイルを置いたディレクトリ。ディレクトリは `.` で始まる名前とシンボリックリンクを除いて再帰的に名前の順でたどる）、および `--format <table|json>`（環境変数 `OSMIA_FORMAT`。既定値は標準出力が端末なら `table`、それ以外は `json`）だけとし、それ以外のフラグや位置引数は終了コード `3` のエラーとする。
  * `--schema` をメモリ上の空のカタログへ読み込み、`--auth` の**各 `.toml` ファイルをそれぞれ独立した 1 環境の完全な認証定義集合として**検査する（`auth/staging.toml` と `auth/prod.toml` に同名の `[[token]]` や `[[token_issuer]]` があってよい）。TOML 構文と型、`[[token]]` の `name`（予約名 `"admin"` 禁止とファイル内一意性）・`role` のカタログ上の存在・リテラルで書かれた `sha256` と `expires_at` の書式・同一ファイル内で静的に一致する `sha256`（同じリテラルどうし、または同じ `{ env = "<変数名>" }` どうし）の重複禁止、`[[token_issuer]]` の `name` の規則とファイル内一意性・`roles` と `tenant_type` のカタログ上の存在・`tenant_type` と `tenant_claim` の対称性・リテラルで書かれた `jwks_url` のスキーム規則・同一ファイル内で `(issuer, audience)` が静的に一致する要素間の `subject` 排他規則（[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)）、および `{ env = "<変数名>" }` の変数名規則をすべて確かめる。
  * カタログ全体は `64 MiB`、1 つの `.toml` ファイルは `16 MiB` までとする（超過は `SIZE_LIMIT_EXCEEDED`）。問題がなければ何も出力せず終了コード `0` で終了し、問題があればすべての対象ファイルを検査したうえでリテラル値や環境変数の値を一切含めないエラー（`--format json` では `path`・`line`・`column`・`kind`（`"token"`・`"token_issuer"`・ファイル全体では `""`）・`name`・`reason`・`message` を持つ JSON Lines。[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）を標準出力へ書いて終了コード `1` で終了する（ファイルの読み取り失敗は標準エラー出力へ書いて終了コード `1`）。
* **`osmia auth sync`（リモート操作）：**
  * [リモート操作コマンド共通](#リモート操作コマンド共通)のオプション（インスタンス全体のカタログ操作であるため、`--tenant` / `OSMIA_TENANT` または `--fence-token` / `OSMIA_FENCE_TOKEN` の指定は終了コード `3` のエラー）、`--auth <ファイル>`（既定値：`./auth.toml`。異なる環境のマニフェストを誤って合算しないよう**単一ファイルのみ**を受け付け、ディレクトリ指定は終了コード `3` のエラー）、および `--dry-run` だけを受け付ける。それ以外のフラグや位置引数は終了コード `3` のエラーとする。
  * 接続を始める前にファイル（上限 `16 MiB`）を検証し、すべての `{ env = "<変数名>" }` をプロセスの環境変数から解決する。参照された環境変数が未設定または空文字列である場合は、変数名だけを標準エラー出力へ書いて何も送らずに終了コード `3` で終了する。解決後の全項目について `[[token]]` の `sha256`・`expires_at` 書式とファイル内 `sha256` 一意性、および `[[token_issuer]]` の `jwks_url` スキーム規則とファイル内 `(issuer, audience)` 排他規則を検証し、違反があれば何も送らずに終了コード `1` で終了する。
  * 公開している `Query` RPC で [`system.tokens`](system-views.ja.md#systemtokens)（ただし初期管理者用の予約名 `name = 'admin'` の行は管理対象から除く。[最初の管理者](security.ja.md#最初の管理者)）と [`system.token_issuers`](system-views.ja.md#systemtoken_issuers) を読み（`admin` ロールが必要）、マニフェストの `[[token]]` と `[[token_issuer]]` を正本としてそれぞれの差分を計算する。
    * **静的トークン（`tokens`）：** マニフェストにだけあるトークンは新規作成（`created`：`CREATE TOKEN <name> SET ...`）、両方にあり正規化後の `role`・`sha256`・`expires_at` がすべて一致するトークンは変更なし（`unchanged`：文を送らず既存接続も `last_used_at` も維持する）、両方にあり 1 項目以上が異なるトークンは更新（`updated`：`ALTER TOKEN <name> SET ...`。そのトークン名の既存接続を切断する）、DB（`name != 'admin'`）にだけありマニフェストにないトークンは削除（`dropped`：`DROP TOKEN`）。
    * **トークン発行元（`token_issuers`）：** マニフェストにだけある発行元は新規作成（`created`：`CREATE TOKEN ISSUER <name> FOR '<issuer>' SET ...`）、両方にあり `issuer`（`FOR '<issuer>'`）と `SET` 7 項目の正規化後の実効値がすべて一致する発行元は変更なし（`unchanged`：文を送らず既存の接続も各ノードの JWKS 鍵キャッシュも維持する）、両方にあり `issuer` が同じで `SET` の 1 項目以上が異なる発行元は更新（`updated`：`ALTER TOKEN ISSUER <name> SET ...`。`jwks_url` が同じなら JWKS 鍵キャッシュを維持し、その発行元名の既存接続を切断する）、両方にあり `issuer` 自体が異なる発行元は更新（`updated`：同じトランザクション内の `DROP TOKEN ISSUER` と `CREATE TOKEN ISSUER`）、DB にだけありマニフェストにない発行元は削除（`dropped`：`DROP TOKEN ISSUER`）。
  * 変更または削除が 1 件以上ある場合は、`sha256` 一意制約や `(issuer, audience)` 排他規則の中間衝突が起きないようすべての `DROP TOKEN` と `DROP TOKEN ISSUER` を先頭に並べたうえで `ALTER` と `CREATE` を続くステップにまとめ、**1 回の `ExecuteCatalogTx` で原子的に適用**する（最後の `admin` 認証手段が失われる場合や既存の `admin` トークンと同じ `sha256` が衝突する場合のエラー、および接続先に未適用のロール・テナント型を参照した場合の `OBJECT_NOT_FOUND` はサーバーが拒否し、何も変更されない）。`--dry-run` を指定した場合は `ExecuteCatalogTx` を `dry_run = true` で実行して接続先カタログとの整合と最後の `admin` 保護を確かめ、何も確定しない。トークンも発行元もすべて `unchanged` で `dropped` も空の場合は、`ExecuteCatalogTx` を送らずに終了する。
  * 完了時（`--dry-run` を含む）、`--format json` では `dry_run`（真偽値）、`tokens`（名前順に整列した文字列配列 `created`・`updated`・`dropped`・`unchanged` を持つオブジェクト）、および `token_issuers`（同じく `created`・`updated`・`dropped`・`unchanged` を持つオブジェクト）を持つ 1 つの JSON オブジェクトを 1 行で標準出力へ書いて終了コード `0` で終了する。

## `osmia help`

```sh
# バイナリの使い方（サーバーのフラグと、CLI のコマンドの一覧）を表示する
osmia help
osmia --help

# コマンドの使い方を表示する
osmia help dlq redrive
osmia dlq redrive --help

# 最初の語が同じコマンドの一覧を表示する
osmia help dlq
```

* `osmia help`、`osmia --help`、`osmia -h` は、バイナリの使い方を書く。サーバーのフラグと、CLI のコマンドの一覧である。
* `osmia help <コマンド>`、`osmia <コマンド> --help`、`osmia <コマンド> -h` は、そのコマンドの使い方を書く。[`defs/cli.txtpb`](../../defs/cli.txtpb) にあるコマンドなら、このバイナリが実装していないコマンドの使い方も書く。
* `<コマンド>` の代わりに、`dlq` のように、2 語のコマンドの最初の語だけを書いてもよい。そのときは、その語で始まるコマンドの一覧を書く。
* `--help` と `-h` は、フラグの位置にあるときだけ、使い方を求める。値をとるフラグの次の引数は、そのフラグの値である（例：`osmia sql -c -h` の `-h` は SQL である）。
* 使い方は、標準出力に書く。終了コードは `0` である。設定、設定ファイル、環境変数を読まず、サーバーにも、データディレクトリにも、触れない。
* 使い方の文面は、約束しない。
* `osmia help` に、コマンドでない語や、`--help` と `-h` 以外のフラグを渡した場合は、標準エラー出力にエラーを書く。終了コードは `3` である。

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

* 影響が大きい対人操作（`osmia dlq redrive`、`osmia dlq delete`、`osmia import --tenant <型名>:<ID> --replace`、`osmia finalize`、`osmia cluster remove`、`osmia takeover`）は、対象や影響内容を表示して確認プロンプトを求める。
* `--dry-run` に対応するコマンド（`osmia dlq redrive`、`osmia dlq delete`、`osmia import --tenant <型名>:<ID> --replace`、`osmia auth sync`、`osmia takeover`）は、事前検査と対象件数・内訳の表示だけを行い、実行せずに終了する（`osmia auth sync --dry-run` は `ExecuteCatalogTx` の `dry_run = true` で接続先カタログ上での成否まで検証する）。`osmia migrate up` の `--dry-run` は、接続先サーバーのスナップショットとインメモリ・オーバーレイ上で未適用ファイルを連続検証し、何も確定しない（[`osmia migrate up`](migrations.ja.md#osmia-migrate-up)）。
* 非対話環境（スクリプトや CI）では確認プロンプトを自動で承認せずエラー終了する。確認を省略する場合は `--yes` を明示する。
* 終了コードの一覧は [`defs/cli.txtpb`](../../defs/cli.txtpb)（`exit_codes`）にある。

* 終了コード `2` の規則は、[終了コード](errors-and-logs.ja.md#終了コード)にある。
