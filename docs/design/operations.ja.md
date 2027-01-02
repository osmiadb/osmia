# 運用

基本方針は「観測は `system` 名前空間のシステムビュー（およびそれを閲覧する読み取り専用の [`osmia ui`](cli.ja.md#osmia-ui)）、厳密な操作は SQL の専用文、対人オペレーションは CLI の安全ラッパー」とする。システムビューの詳細は[システムビュー](system-views.ja.md)に、CLI のサブコマンドと共通オプションは[CLI](cli.ja.md)に、クラスタ構成の運用は[高可用性構成](high-availability.ja.md)にある。

## 起動と設定

| 用途 | 名前 |
| --- | --- |
| コマンド | `osmia` |
| データディレクトリの既定値 | `./osmia-data` |
| 待ち受けアドレスの既定値 | `127.0.0.1:7600` |
| 環境変数の接頭辞 | `OSMIA_`（例：`--data-dir` は `OSMIA_DATA_DIR`） |
| gRPC のパッケージ | `osmia.v1` |
| 公式 SDK のリポジトリとパッケージ名 | リポジトリ `osmiadb/osmia-<言語>`（Go は `osmiadb/osmia-go` の `package osmia`、npm・PyPI 等のレジストリ名は `osmiadb`） |

* 引数なしで実行すると、サーバーとして起動する。CLI の操作は、`osmia sql` や `osmia restore` のようにサブコマンドで行う。
* サーバーと CLI は 1 つのバイナリ `osmia` にまとめる。データディレクトリを直接操作するサブコマンド（`restore`、`takeover`、`clone`、`status`、`upgrade-check`、`create-admin-token`）はストレージエンジンを必要とし、バイナリを分けると利用者が使い分けを覚える負担が増えるためである。
* リモートサーバーを操作するサブコマンド（`sql`、`ui`、`migrate up`、`migrate status`、`schema inspect`、`export`、`import`、`clone --from <アドレス>`、`jobs`、`dlq`、`cluster`、`finalize`、`ready`）は、公開している API（gRPC API と [`/readyz`](#エンドポイントと認証)）だけを使い、内部専用の口を持たない。
* `migrate diff`、`migrate new`、`migrate rebase`、`migrate validate` は、サーバーにも、データディレクトリにも、触れない。同じバイナリの中のエンジンを、メモリだけで動かす（[マイグレーション](migrations.ja.md#全体の形)）。
* データディレクトリの既定値はカレントディレクトリの `./osmia-data` とし、OS の一時ディレクトリは使わない。
* 設定は、コマンドラインのフラグ、環境変数、設定ファイルで渡せる。優先順位はフラグ、環境変数、設定ファイルの順とする。
* 設定ファイルは `--config <パス>` で指定したときだけ読み込む。形式は TOML とし、フラグと同じ項目を同じ名前で書く。知らない項目はエラーとする（暗黙の型変換を起こす形式は使わない）。
* `--config` は、環境変数 `OSMIA_CONFIG` でも渡せる。設定ファイルには、`config` の項目を書けない。書いた場合は、エラーとする。
* 設定ファイルの項目の名前は、フラグの名前から `--` を除いたものである（例：`--data-dir` は `data-dir`）。
* 設定ファイルの値の型は、厳密に合わせる。`bool` の項目は、TOML の真偽値で書く。それ以外の項目は、TOML の文字列で書く。型が合わない値は、エラーとする。
* 空の環境変数は、空の値を設定する。空の値がそのフラグで有効でない場合は、エラーとする。
* `bool` のフラグの環境変数は、`true` か `false` だけを受け付ける。それ以外の値は、エラーとする。
* コマンドラインのフラグは、`--` で始める。`-name` のように `-` 1 つで始まる引数は、フラグではない。フラグでない引数は、エラーとする。
* フラグの位置にある `--help` と `-h` は、使い方を求める。サーバーは起動せず、設定を読まず、データディレクトリにも触れない。使い方は [`osmia help`](cli.ja.md#osmia-help) と同じである。
* `bool` 以外のフラグの値は、`--name value` と `--name=value` のどちらの形でも書ける。
* `bool` のフラグは、`--name`、`--name=true`、`--name=false` のどれかで書く。`--name` だけのときは、`true` とする。それ以外の書き方は、エラーとする。
* 同じフラグを 2 回以上渡すと、エラーとする。
* コマンドラインの書き方の誤りでは、起動しない。終了コードは `3` である（[終了コード](errors-and-logs.ja.md#終了コード)）。
* 値は、すべての出所のものを確かめる。優先順位の高い出所が上書きした値も、確かめる。有効でない値が 1 つでもあれば、起動しない（例：`--in-memory` と、`OSMIA_IN_MEMORY=yes`）。
* `--listen` と `--raft-listen` のホストは、IP アドレスか `localhost` で書く。`localhost` 以外の名前は、大文字の `LOCALHOST` も含めて、エラーとする。DNS に頼らずに、待ち受けるアドレスが決まるようにするためである。
* ホストの `localhost` は、起動時に解決する。解決したアドレスが 1 つもない場合と、ループバックアドレスでないものを含む場合は、起動しない。
* `--raft-advertise` と `--raft-peers` の各要素のアドレスには、ホスト名（DNS 名）または IP アドレスと、`1`〜`65535` のポートを書く。告知するアドレス（`--raft-advertise` を省略した場合は `--raft-listen` の値）のホストに未指定アドレス（`0.0.0.0`、`::`）は指定できず、ポートに `0` も指定できない（`--raft-listen` に `0.0.0.0` や `::` を指定する場合は、`--raft-advertise` に他のノードから到達できるアドレスを指定しなければならない）。満たさない場合は、起動しない。
* Stream、Queue、Consumer などの設定はすべて DDL で行う。サーバーの設定項目は [`defs/serverflags.txtpb`](../../defs/serverflags.txtpb) のものに限る。
* フラグに関わる規則は、次の節にもある。`--auth`・`--insecure`・`--tls-cert`・`--tls-key` は[既定の状態](security.ja.md#既定の状態)、`--admin-token` は[最初の管理者](security.ja.md#最初の管理者)、`--log-level` と監査イベントは[監査](errors-and-logs.ja.md#監査)、`--node-id`・`--raft-listen`・`--raft-advertise`・`--raft-peers`・`--raft-ca` は[起動と通信](high-availability.ja.md#起動と通信)、`--quiesce` は[バックグラウンドの静止と複製](#バックグラウンドの静止と複製)にある。
* `--backup-retention` の値は、`14d` のように、`INTERVAL` のリテラルと同じ書式で書く（[`INTERVAL`](types.ja.md#interval)）。1 秒以上でなければならない。上限は設けない。範囲の外の値と、書式に合わない値では、起動しない。
* `SIGTERM` を受けたら、新しいリクエストを断ってから、終了する。
  * 新しいリクエストを断った後、実行中のトランザクションを最大 25 秒待つ（一般的なコンテナ環境の停止猶予 30 秒に対して 5 秒の余裕を残す）。
  * トランザクションでない実行中のリクエストも、同じ上限まで待つ。上限を過ぎたら、残った接続を閉じて、終了コード `0` で終了する。
  * 上限を過ぎた時点で Journal の確定を待っているコミットには、接続を閉じる前に、`COMMIT_RESULT_UNKNOWN` を返す。Journal がエントリを受け取った後なので、確定したかどうかが分からないためである（[責務と、その境界](architecture.ja.md#責務とその境界)）。
  * 新しいリクエストを断ると同時に、変更待機中の `Watch` ストリームを `LEADER_UNAVAILABLE` で閉じて別レプリカへつなぎ直させ、25 秒の待機猶予を消費しないようにする。実行中のトランザクションを待った後、`Consume` ストリームも閉じてワーカーにつなぎ直させる。
  * ストリームを閉じた後、WAL を書き切り、ノードの指標の履歴を保存してから終了する（[指標の履歴の保存](system-views.ja.md#指標の履歴の保存)）。
  * `--backup-url` があり、送信が恒久停止していない場合は、その後に、まだ送れていないコミットの確定と、送り先にまだベースのチェックポイントがないシャードと、WAL が欠けたままのシャードのベースのチェックポイントを送り終えてから終了する（[バックアップと復元](#バックアップと復元)）。送るのは、`SIGTERM` を受けてから `28 秒` までである（実行中のトランザクションを最大 `25 秒` 待った場合にも `3 秒` を残し、一般的な停止猶予 `30 秒` の中で終わるためである）。送り先への要求が失敗するか期限に達して送り切れなかった場合は、`backup_behind_at_stop` を出し、終了コード `0` で終了する。データディレクトリにはすべてのデータが残っており、次に起動したときに残りを送る。
  * 高可用性構成のリーダーは、可能ならフォロワーへリーダー権限を移譲してから終了する。
* `SIGINT` は、`SIGTERM` と同じに扱う。端末の Ctrl-C でも、`SIGINT` を送るプロセスの管理の仕組みでも、同じ止まり方にするためである。
* 止まる途中で、2 回目の `SIGTERM` か `SIGINT` を受けたら、待たずに、すぐにプロセスを終える。プロセスは、そのシグナルで終わり、終了コードを持たない。残ったリクエストの接続は切れる。WAL を書き切る処理と、チェックポイントと、送り先への最後の送信は、行わない。それでもデータは失わない。コミットは、応答を返す前に永続化しているためである。
* `SIGQUIT` は、Go のランタイムの振る舞いのままにする。ランタイムは、goroutine のスタックを `stderr` に書き、終了コード `2` でプロセスを終える（[終了コード](errors-and-logs.ja.md#終了コード)）。止まらなくなった Go のプロセスのスタックを取る、標準の手段を残すためである。
* サーバーが自分でプロセスを止める場合と、終了コードは、[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)にある。

## メモリの上限

* サーバーは、起動するときに、Go のランタイムのメモリの上限を決める。上限は、使えるメモリの 75% である。残りは、OS のページキャッシュと、Go のヒープの外のメモリに残す。
* 使えるメモリは、プロセスの cgroup と、その親の cgroup のメモリの上限のうち、最も小さいものである。cgroup の版 2 と、版 1 のメモリのコントローラを読む。どの cgroup にも上限がない場合と、ホストのメモリの方が小さい場合は、ホストのメモリとする。
  * 理由：Go のランタイムは、cgroup のメモリの上限を読まない。コンテナでメモリの上限だけを設定すると、ヒープが上限を超え、カーネルがプロセスを止める。何も設定しない状態で安全にするためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。
* 75% は、決まった値である。設定項目にしない。
* 環境変数 `GOMEMLIMIT` がある場合は、その値を上限とし、サーバーは上限を変えない。Go の標準の操作を、そのまま使えるようにするためである。
* 上限を決めるのは、Linux だけである。他の OS では、`GOMEMLIMIT` がなければ、上限を設けない。
* cgroup やホストのメモリを読めない場合は、起動しない（`startup_failed`）。終了コードは `3` である（[終了コード](errors-and-logs.ja.md#終了コード)）。
* 運用者は、上限を `osmia_memory_limit_bytes`（[監視指標](#監視指標)）と `system.server` の `memory_limit_bytes`（[`system.server`](system-views.ja.md#systemserver)）で読める。
* 作業用のメモリの予算は、この上限から決める。メモリを使うものと最大値は、[メモリの最大値](limits.ja.md#メモリの最大値)にある。

## 証明書の入れ替え

* サーバーは、`--tls-cert`、`--tls-key`、`--raft-ca` のファイルを、1 分ごとに読み直す。証明書を入れ替える道具は、人の手を介さずに、ファイルを書き直すためである。入れ替えのたびに再起動すると、高可用性構成では、リーダーが替わる。
  * 理由：接続ごとにファイルを読むと、すべてのクライアントの経路で、ディスクを読むことになる。間隔は、設定項目にしない。
* 中身が前に読んだものと同じファイルは、使い直さない。
* `--tls-cert` と `--tls-key` は、組で使う。新しい証明書を読めて、その公開鍵が新しい鍵と組になる場合に限り、新しい組を使う。そうでない場合は、前の組を使い続ける。道具は 2 つのファイルを順に書くため、サーバーが、新しい証明書と古い鍵を同時に見ることがあるためである。
* `--raft-ca` は、新しいファイルを CA の証明書として読める場合に限り、新しいものを使う。そうでない場合は、前のものを使い続ける。
* 新しい組と CA は、その後に張る接続から使う。すでに張られている接続は、そのまま続ける。
* クライアント向けの待ち受けと、ノード間通信（[起動と通信](high-availability.ja.md#起動と通信)）で、同じ規則に従う。どちらも、同じ組を使う。
* 読み直しが失敗し始めたら、`tls_reload_failing` の行を出す。失敗が続く間は、行を出し直さない。読み直しが成功したら、`tls_reload_recovered` の行を出す（[`event` の一覧](errors-and-logs.ja.md#event-の一覧)）。`certificate` は、`server`（`--tls-cert` と `--tls-key`）か `raft_ca`（`--raft-ca`）である。
* 使っている証明書の期限は、`osmia_tls_certificate_expiry_timestamp_seconds` で読める（[監視指標](#監視指標)）。ラベルの `certificate` の値は、行と同じである。TLS を使っていない場合は、系列を出さない。期限の前に警告を出せるようにするためである。
* 起動のときに、これらのファイルを使えない場合は、起動しない。終了コードは `3` である（[終了コード](errors-and-logs.ja.md#終了コード)）。

## エンドポイントと認証

1 つのポート（`--listen`）で、gRPC、HTTP/JSON（Connect プロトコル）、メトリクス、ヘルスチェックをすべて受ける。

| エンドポイント | 認証（認証有効時） | 内容 |
| --- | --- | --- |
| gRPC / HTTP/JSON RPC | 必須（`Authorization: Bearer <token>`） | データベース操作（[API](api.ja.md)） |
| `/metrics` | 表の下に書く | Prometheus 形式の監視指標 |
| `/healthz` | 不要 | プロセスの生存確認（ステータスコードのみ返す） |
| `/readyz` | 不要 | このノードが、構成の一員としてリクエストを受け付けられるか（ステータスコードのみ返す） |

* `--listen` は、TLS が有効なときは ALPN で HTTP/2（`h2`）と HTTP/1.1（`http/1.1`）の両方を、平文のとき（`localhost` の既定状態、または `--insecure`）は HTTP/1.1 と平文の HTTP/2（`h2c`）の両方を受け付ける。
* `/healthz` と `/readyz` はロードバランサやオーケストレータから認証なしで呼び出せるよう、内部情報を返さずステータスコードだけで応答する。
* 2 つのエンドポイントが、サーバーの状態ごとに返すものは、次の表のとおりである。

| 状態 | ポート | `/healthz` | `/readyz` |
| --- | --- | --- | --- |
| 起動中（WAL の再生と、データの移行） | 開いている | `200` | `503` |
| 単一ノードで、リクエストを受け付けている | 開いている | `200` | `200` |
| `DISK_FULL` で書き込みを断っている | 開いている | `200` | `200` |
| 高可用性構成で、Meta Shard と疎通してリクエストを転送できるノード | 開いている | `200` | `200` |
| 高可用性構成で、起動中・クラスタ参加待ち・Meta Shard と疎通できないノード | 開いている | `200` | `503` |
| `SIGTERM` の後 | 閉じている。新しい接続を断る | — | — |
| サーバーが自分でプロセスを止めた後 | 閉じている | — | — |

* ポートは、WAL の再生の前に開く。プローブが、起動中のサーバーと、動いていないサーバーを見分けられるようにするためである。再生が長いときに、オーケストレータが、復旧の途中のサーバーを止め直すことがない。
* 起動中は、RPC を処理せず、`LEADER_UNAVAILABLE` を返す。`/metrics` は、起動中も答える。認証が有効で認証カタログの読み込みが終わっていない間、`/metrics` はヘッダ欠落・形式不正のトークンに `401`（`WWW-Authenticate: Bearer` ヘッダ付き、`osmia_auth_failures_total` に計上）を返し、形式が正しい静的トークンまたは 3 パート JWT には `503`（`token_unknown`・`issuer_unknown` を計上しない）を返す。認証カタログの読み込み後は、認証失敗に `401`（`WWW-Authenticate: Bearer` ヘッダ付き、計上）、テナント非束縛の `monitor` または `admin` ロールを持たない認証情報に `403`、認可済みの認証情報に `200` を返す。
* `/readyz` が `200` を返すのは、`server_started` の行を書いた後である（[`event` の一覧](errors-and-logs.ja.md#event-の一覧)）。
* `/readyz` は、オーケストレータとロードバランサに「このノードは構成の一員としてリクエストを受け付け、API / Router 層で担当シャードへ転送できる」ことを伝える。特定の Tenant Shard や Global Shard の一時的な遅延や障害だけでノード全体を `503` にしないことで、健全な他シャードのリクエストがロードバランサから外れる巻き添えを防ぐ（個別のシャード状態は `system.shards` と `/metrics` で監視する）。
* `DISK_FULL` の間も、`/readyz` は `200` を返す。読み取りと、空きを作る削除は続けられる。ロードバランサから外すと、書き込みのクライアントは、理由の分かる `DISK_FULL` の代わりに、接続の失敗を受けることになるためである。
* シェルや `curl` を持たない最小コンテナイメージ（distroless など）の内部から準備完了を確かめるヘルスチェック（Docker Compose の `healthcheck` など）には、`/readyz` を呼び出す [`osmia ready`](cli.ja.md#osmia-ready) を使う。公式コンテナイメージには固定の `HEALTHCHECK` を埋め込まない。待ち受けアドレスや TLS の変更、および長い WAL の再生中に、固定の検査が失敗してコンテナが異常と判定されたり再起動されたりするのを防ぐためである。
* `/metrics` はオブジェクト名や全テナント合算の稼働量を含むため、認証有効時は**テナントに縛られていない認証情報**の `monitor` または `admin` ロールを必須とする（テナントに縛られた JWT からは取得できない。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)、[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。
* `/metrics` は全体集計の指標だけを出力し、テナント ID をラベルに含めない（テナント数が増えたときのカーディナリティ爆発を防ぐため）。テナント別の監視指標と稼働量は `system.table_tenants`、`system.stream_tenants`、`system.queue_tenants`、`system.consumer_tenants`、`system.outbox`、`system.tenant_stats` で参照する（[システムビュー](system-views.ja.md)）。

## 監視指標

`/metrics` は、次の指標を Prometheus の形式で返す。この表にない指標は、約束しない（[互換性](#互換性)）。

* 名前は、Prometheus の命名の慣習に従う。`osmia_` で始める。単位は秒とバイトを使い、名前の末尾に書く。増え続ける値（カウンタ）は、`_total` で終える。
* プロセスの標準の指標（`process_start_time_seconds`、`process_cpu_seconds_total`、`process_resident_memory_bytes`、`process_open_fds`、`process_max_fds`）は、`osmia_` で始めない。これらは、Prometheus のクライアントが出す標準の名前のまま返す（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）。監視の道具は、この名前で、再起動、メモリの増加、ファイル記述子の不足を見るためである。
* プロセスの標準の指標は、Linux で返す。値は、`/proc` から読む。読めない場合は、`/metrics` が `500` を返す。
* Go のランタイムの指標（`go_*`）は、返さない。その名前と意味は、Go のバージョンで変わるためである。
* システムビューにある量は、システムビューと同じ言葉で名付ける。ラベルの名前は、システムビューの列の名前と同じにする。
* テナント ID は、ラベルに含めない（[エンドポイントと認証](#エンドポイントと認証)）。
* システムビューで `NULL` になる値（上限なし、該当するイベントなし）は、その系列を出さない。
* カウンタは、そのノードが数え始めてからの数である。再起動やリーダーの交代で、0 に戻る。
* ゲージは、確定した変更を、そのシャードが適用した後に反映する。確定を返した直後の取得にその変更が現れることは、約束しない。
* ヒストグラムの区切りの値は、約束しない。
* 高可用性構成では、各ノードが自分の指標を返す。`nodes` が `METRIC_NODES_LEADER` の指標は、クラスタ全体・カタログに関わるものは Meta Shard のリーダーだけが返し、シャードごとの処理・データに関わるものは各シャードのリーダーを務めるノードがそのシャード分を返す。すべてのレプリカが返すと合計が重複するためである。
* 監視指標の一覧は [`defs/metrics.txtpb`](../../defs/metrics.txtpb) にある。

* `osmia_build_info` のラベルは、[`osmia version`](cli.ja.md#osmia-version) の同じ名前の項目と同じ値である。障害の報告で、どのビルドかを、動いているサーバーから答えられるようにするためである。
* `kind` の値は、[`system.queries`](system-views.ja.md#systemqueries-と-kill-query) の `kind` と同じである。ジョブの塊のトランザクションは、`'JOB'` とする。
* `method` の値は、RPC の名前である（`ExecuteTx`、`ExecuteCatalogTx`、`ApplyMigration`、`StartJob`、`ControlJob`、`Control` など）。
* **シャード別リーダー指標の `shard_id` ラベルと、テーブル論理指標／Columnar 物理指標の分離：** 1 ノードに複数データシャードのリーダーが同居する Multi-Raft 構成で系列が衝突しないよう、各シャードのリーダーが出すシャード単位の指標（既存のテーブル・ストレージ・トランザクション・スナップショット・冪等キー指標を含む）にはすべて `shard_id` ラベルを付ける（Multi-Raft を実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に反映する）。テーブルの行数と論理データ量は各シャードのリーダーが返す `osmia_table_rows`・`osmia_table_size_bytes`（ラベル：`shard_id`・`schema_name`・`table_name`）で示し、全ノードが出す Columnar Store の物理ディスク使用量 `osmia_columnar_size_bytes`（`METRIC_NODES_ALL`）は `osmia_storage_*` のノード物理指標と同じくラベルなしのノード全体 `.cpart` 合計バイト数とする（実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に反映する）。
* **Stream・Queue・Consumer・Schedule（および [`EVENT`](events.ja.md)）の共通監視指標：** Stream・Queue・Schedule（ならびに `EVENT` を実装する Milestone 以降の `EVENT`）のバッファ保持・イベント発行は `shard_id`・`object_type`（`"STREAM"`、`"QUEUE"`、`"SCHEDULE"`、または `"EVENT"`）・`schema_name`・`object_name` をラベルとする `osmia_buffer_events`・`osmia_buffer_size_bytes`・`osmia_buffer_max_size_bytes`・`osmia_emitted_events_total`（同期 `EMIT INTO`、Outbox から到着した `EMIT ASYNC INTO` の宛先格納確定分、および Schedule が積んだティック）に統一し、Consumer・Queue・Schedule の配信・決着・DLQ は `shard_id`・`object_type`（`"CONSUMER"`、`"QUEUE"`、または `"SCHEDULE"`）・`schema_name`・`object_name` をラベルとする `osmia_delivery_workers`・`osmia_delivery_pending_events`・`osmia_delivery_inflight_events`（`state` ラベル `"INFLIGHT"`・`"RETRY_WAITING"`・`"DEFERRED"` 付き）・`osmia_delivery_oldest_pending_age_seconds`・`osmia_delivery_blocked_ordering_keys`・`osmia_delivery_paused`（Meta Shard リーダーが `shard_id` なしで返すカタログ設定状態）・`osmia_delivered_events_total`（先送り後の再配信を含む）・`osmia_settled_events_total`（`action` に `'DEFER'` を含む）・`osmia_expired_deliveries_total`・`osmia_dead_lettered_events_total`（`dead_letter_reason` に `'MAX_DEFER'` を含む）・`osmia_dead_letter_events`・`osmia_dead_letter_size_bytes`・`osmia_dead_letter_dropped_events_total`・`osmia_redriven_events_total` に統一する（Stream の `max_age` や `DROP_OLDEST` により未消費のまま消えた件数だけを Consumer 固有の `osmia_consumer_dropped_unconsumed_events_total` で数え、旧 `osmia_stream_unmatched_*` および廃止した `Settle` RPC 専用の `osmia_settle_failures_total` は除く。実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に反映する）。
* `osmia_disk_space_low` の見込みの立て方は、[ディスクの空きと書き込みの失敗](#ディスクの空きと書き込みの失敗)にある。
* `osmia_backup_lag_seconds`（および `system.server` の `backup_lag`）は、作り終えたバックアップの確定（書き込みがない間も 1 分に 1 件書く時刻を進める確定と定期確認を含む）を基準に、送り先にすべての書き込みがそろったと最後に分かった時点からの経過時間を示す（確認を待つ数秒や、新しい書き込みがない時間を遅れに見せない）。`osmia_backup_halted`（ラベル `reason`：`"history_conflict"`、`"destination_missing"`、`"destination_in_use"`）は送信と掃除の恒久停止を、`osmia_backup_unrestorable` は WAL の欠損により最新の送信位置がまだ新しいベースで回復していない状態を、それぞれ `0` または `1` で示す（[バックアップと復元](#バックアップと復元)）。
* `osmia_schedule_skipped_total` が数える、出さなかった回は、[自動発火の規則](schedules.ja.md#自動発火の規則)にある。ラベルは `schema_name`、`schedule_name`、および `reason`（前回の自動発火のティックが未決着だった回は `"still_running"`、過ぎた予定の時刻をまとめて 1 回にした残りの回は `"missed"`）である。`osmia_schedule_overdue_seconds` は、積めずに待っている予定の時刻からの経過秒数を示し、ラベルは `schema_name` と `schedule_name` である。
* テーブルの行の `TTL` の進み具合とスキップ件数は、`osmia_table_ttl_deleted_rows_total`（ラベル：`shard_id`、`schema_name`、`table_name`）、`osmia_table_ttl_skipped_rows_total`（ラベル：`shard_id`、`schema_name`、`table_name`、`reason`）、および `osmia_table_ttl_oldest_overdue_seconds`（ラベル：`shard_id`、`schema_name`、`table_name`）で示す（[行の TTL](tables.ja.md#行の-ttl)）。`reason` の値は、[実行と可視性の規則](tables.ja.md#実行と可視性の規則)の処理できない行にある。
* 削除されたテーブルに書き込んだトランザクションのコミットの失敗（[実行中のトランザクションへの影響](schema-changes.ja.md#実行中のトランザクションへの影響)）は、`osmia_tx_conflicts_total` に数えない。スキーマの変更による失敗は、競合ではないためである。
* 一括トランザクションの競合は、多くの場合、サーバーがやり直すので、クライアントに見えない。そのため、履歴が時間や上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）のためにエントリを捨てて競合を起こしていることは、`osmia_tx_history_limit_conflicts_total` だけが示す。
* [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によって現在遮断中のテナント数は、`osmia_fenced_tenants`（各 Tenant Shard のリーダーが `shard_id` ラベル付きで返すゲージ。実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に加える）で示す。
* [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) の送信 Outbox の状態は、Meta Shard リーダーが返す一時停止状態 `osmia_outbox_paused`（`0` または `1`）、各シャードのリーダーが返す `osmia_outbox_pending_events`、`osmia_outbox_pending_bytes`、`osmia_outbox_oldest_age_seconds`、`osmia_outbox_delivered_events_total`（いずれもラベルは `shard_id`）、および破棄件数 `osmia_outbox_discarded_events_total`（ラベルは `shard_id`：`'global'`・`'shard_1'` 等と `cause`：`target_dropped`、`manual_drop`）で示す（実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に加える）。
* インスタンス全体のバックグラウンド静止状態（[バックグラウンドの静止と複製](#バックグラウンドの静止と複製)）は Meta Shard リーダーが返す `osmia_background_paused`（`0` または `1`）で、ジョブの状態別件数と保持記録容量（[状態と操作](jobs.ja.md#状態と操作)）は各 Raft グループリーダーが返す `osmia_jobs`（ラベルは `shard_id` と `state`）および `osmia_job_records_bytes`（ラベルは `shard_id`）で、遅れたレプリカ向けの Raft ログ保持量と遅れ（[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)）は `osmia_wal_retained_bytes`（ラベルは `shard_id`）および `osmia_raft_peer_lag_bytes`（ラベルは `shard_id` と `peer_node_id`）で示す（`osmia_jobs`、`osmia_job_records_bytes`、`osmia_wal_retained_bytes`、`osmia_raft_peer_lag_bytes` は実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に加える）。
* 各ノードで待機中の [`Watch`](api.ja.md#watch-とウォーターマーク) の数と読取範囲の記録の合計バイト数は各ノードが返す `osmia_watches_active` および `osmia_watch_read_record_bytes`（いずれもラベルは `shard_id`）で、無効化通知の送出件数は `osmia_watch_events_total`（ラベルは `shard_id` と発火要因 `outcome`：`"changed"`、`"catalog_changed"`、`"history_overflow"`、`"snapshot_restored"`）で、各ノードが開いている `Consume` 双方向ストリーム数は各ノードが返す `osmia_consume_streams_active`（ラベルなし）で示す（実装する Milestone で [`defs/metrics.txtpb`](../../defs/metrics.txtpb) に加える）。
* 各ノードで実行中のオンライン [`Clone`](api.ja.md#clone-rpc) ストリーム数は、各ノードが返す `osmia_clone_streams_active`（ラベルなし）で示す。
* 文の統計とテナントの統計の進行中の区切りの記録数および保持容量は、各シャードのリーダーが `shard_id` ラベル付きで返すゲージ `osmia_statement_stats_period_pairs`・`osmia_statement_stats_bytes`・`osmia_tenant_stats_period_tenants`・`osmia_tenant_stats_bytes` で示す。

## ログ

* サーバーのログは、すべて標準出力（`stdout`）へ構造化 JSON（JSON Lines、1 行 1 JSON）で出力する。ログ形式の切り替え設定や、DB 内部でのファイルローテーションは持たない。
* `stdout` は、プロセスが機械向けに出す JSON Lines の出力である。サーバーのログと、CLI の `--format json`（[CLI](cli.ja.md)）が、これに当たる。`stderr` は、人と、Go のランタイムのためのものである。Go のランタイムは、クラッシュの出力を、必ず `stderr` に書く。そのため、`stdout` には、JSON の行だけが出る。ただし、使い方（[`osmia help`](cli.ja.md#osmia-help)）は、人が読む文で `stdout` に書く。ページャーなどに渡せるようにするためである。使い方を書くプロセスは、ログを出さない。
* 行の形、`event` の一覧、監査イベントは、[ログ](errors-and-logs.ja.md#ログ)にある。

## ディスクの空きと書き込みの失敗

* 空き容量が単一の閾値「ノード全体で共有するバックグラウンド書き直し同時実行ゲート（Store 種別ごとに同時に一時ファイルを作る書き直しはノード全体で高々 1 ステップ）の下で全 Store が一時的に使う最大作業領域（KV Store 1 ステップ＋ローカル `RefKV` 1 ステップ＋Columnar Store の `.cpart` 1 つの書き直し＋Stream Store 1 セグメント書き直し）に、トランザクションの上限（64 MiB）と `DISK_FULL` 中も通す制御・決着・範囲削除フラッシュ用の固定安全余白（`256 MiB`）を足した量」を下回ったら、新規データの書き込みを `DISK_FULL` で断る（第 2 の「ハードフロア」は持たない）。本当に満杯になってからでは、コンパクションや物理消去の書き直し・WAL の書き込みが途中で失敗し復旧が難しくなるためである。
* その状態でも、範囲削除またはファイル解放で確実に空き容量を増やす操作（`TRUNCATE`、`DROP`、`PURGE TENANT [FORCE]`、`DROP OUTBOX`、`CANCEL`、Stream の `max_age` 削除、および DLQ の `dead_letter_max_age` 削除）、暴走テナントの遮断と遮断解除（単独 1 ステップの `FENCE TENANT [REPLACE <式> | FORCE]`、`PURGE TENANT [FORCE]` を伴う `FENCE TENANT`、および `UNFENCE TENANT [FORCE]`）、マイグレーションの未決着 `'APPLYING'` 確定・封鎖整理、進行中の処理や自律書き込みを止める制御操作（`KILL QUERY`、`KILL WATCH`、`ControlJob` の `PAUSE JOB` と `KILL JOB`、`PAUSE { BACKGROUND | OUTBOX | SCHEDULE | CONSUMER | QUEUE }`）と容量確保・退避のためのクラスタ操作（`ALTER CLUSTER { ADD NODE | REMOVE NODE | TRANSFER LEADER | REMOVE LEARNER }`）、ならびに配信済みイベントの単独決着 `ACK` / `NAK` / `DEFER` / `TERM`・`Extend`（および `ack_wait` の期限切れ。`DISK_FULL` 中に通過する操作に `idempotency_key` を付ける場合の `idempotency_ttl` は `1 時間` 以下に制限して超過指定を `DISK_FULL` で断る）は受け付ける。受け付けた操作のうち、Journal に書くものは、チェックポイントに入っていないエントリの量か、memtable のメモリが上限に達している間は、空きを待つ（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)、[上限と監視指標](storage-engine.ja.md#上限と監視指標)）。一方、tombstone や新規行を追記して空き容量を減らしうる単一行 `DELETE`、テーブルの行の `TTL`、消去を含まない Columnar Store の封印、および `ControlJob` の `RESUME JOB` は `DISK_FULL` の間は待機・拒否し、実行中の DDL ジョブは失敗させず空き回復を自動待機する。また、すでに確定済みの消去を[消したデータが残る時間](#消したデータが残る時間)の上限のうちにディスクから取り除く物理消去ステップ（KV Store と `RefKV` の範囲削除フラッシュ・書き直し、Columnar Store の消去対象 `.cpart` の書き直し、および Stream Store の消去対象 `.seg` ローテーション・書き直し）は、予約した作業領域を使って `DISK_FULL` の間も継続する。読み取りも止めない。
  * **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) における `DISK_FULL` 中の扱い（[利用者の文](tasks.ja.md#利用者の文)）：** `256 MiB` の復旧用安全余白を守るため、`DISK_FULL` の間は新規の `EMIT INTO <event>`、`TASK` への `INSERT` / `UPDATE` / `REDRIVE TASK`、`RESUME TASK` に加えて、**新しい `TASK` の貸出（本処理・補償とも）、`ON EVENT` の背景写し、定期の自動発火、および進行中だった `TASK` 貸出の `ack_wait` 期限切れ遷移をすべて止める**。一方、上の一般規則による `DROP EVENT`・`DROP TASK`・`PAUSE TASK` に加え、`TRUNCATE EVENT`、`TRUNCATE TASK [FORCE]`、`PURGE TENANT [FORCE]`、WAL を書かない `Renew`、業務テーブルへの書き込みを伴わない `TASK` の単独決着 `ACK` / `NAK` / `DEFER` / `TERM`、`CANCEL TASK`、`DISMISS TASK`、ならびにすでに期限を迎えた `EVENT` の `max_age` 削除と `TASK` の `dead_max_age` / `settled_max_age` 背景削除は `DISK_FULL` の間も受け付ける。
  * 消したデータの空きが戻るまでの上限は、[消したデータが残る時間](#消したデータが残る時間)にある。
* 空き容量が戻ったら、自動で書き込みを再開する。
* 高可用性構成での判定は、[ディスクの空き](high-availability.ja.md#ディスクの空き)にある。
* 空き容量を監視の指標に出す。現在の増え方が続くと 72 時間以内に書き込みを断る閾値に達する見込みになったら、ログに警告を出す。この見込みは、`system.server` の `disk_space_low` でも見られる。週末（約 64 時間）をまたいでも次の営業日に対応すれば間に合うようにするためである。
* `fsync` が失敗した場合は、再試行せずにプロセスを止める。OS のページキャッシュから未書き込みデータが破棄されることがあり、再試行が成功しても永続化が保証できないためである。再起動して WAL から復旧する。
* 書き込みと `fsync` が、60 秒たっても返らない場合も、プロセスを止める。止まったディスクでは、エラーが返らず、コミットが終わらないまま待つためである。`fsync` の失敗と同じく、データが永続化したかを知れないので、動き続けない。止まれば、プロセスを管理する仕組みが再起動でき、高可用性構成では他のノードがリーダーになれる。
  * 60 秒は、固定の値で、設定はない。Linux のブロック層は、ディスクへの 1 回の命令を、既定で 30 秒で時間切れにする。60 秒は、その時間切れを 1 回やり直しても返らない長さである。遅いが正常なディスクで、再起動を起こさないためである。
  * 時間は、VFS で測る（[テストでの差し替えと検査基盤](architecture.ja.md#テストでの差し替えと検査基盤)）。CommitLog / WAL、KV Store、Stream Store、Columnar Store、ノードの指標の履歴のすべてのファイルに、同じ規則が当たる。
* 書き込みの I/O エラーでも、プロセスを止める。空きが尽きて、書き込みが失敗した場合を含む。閾値は、これが起きる前に、書き込みを断るためのものである。他のプロセスがディスクを使い切った場合などには、閾値で断っていても、起きうる。その場合は、ディスクの空きを作ってから、起動する。
* DB が書くファイル（CommitLog / WAL、KV Store のファイル、Stream のセグメント、Columnar Store の `.cpart` ファイル、ノードの指標の履歴のファイル）は、ファイルシステムが同じディレクトリの中の名前の変更を行った順に残すことに頼らない。名前を変えた後は、ディレクトリを `fsync` する。

## バックアップと復元

* 送り先は `--backup-url` の 1 つだけで決める（例：`s3://bucket/prefix`）。S3 互換オブジェクトストレージや、ローカルの `file:///path` も使える。
* S3（`s3://`）の認証情報、リージョン、接続先エンドポイント（`AWS_REGION`、`AWS_ENDPOINT_URL_S3` など）は、AWS SDK の標準の設定（環境変数、インスタンスのロールなど）に従う（サーバーの `--backup-url` と `osmia restore --from` の両方で同じである）。環境変数 `AWS_S3_USE_PATH_STYLE` を設定した場合はその値（`true` ならパス形式、`false` なら仮想ホスト形式）に従い、未設定の場合は接続先エンドポイントのホストが IP アドレスまたは `localhost` のときだけパス形式とし、それ以外は仮想ホスト形式とする。`AWS_S3_USE_PATH_STYLE` は `true` か `false` だけを受け付け、空やそれ以外の値では終了コード `3` とする。
* WAL を 1 秒ごとに送る。単一ノードでディスクが物理破損した場合に失うのは、まだ送れていない WAL の分である。送信が追いついている間は、約 1 秒分になる（[原子性・分離性・永続性](../guarantees.ja.md#原子性分離性永続性)）。`SIGTERM` で正常に止めたサーバーは、残りを送ってから終了する（[起動と設定](#起動と設定)）。
* ベースのチェックポイントは、前回のチェックポイント以降の WAL が DB の大きさを超えたら送る。復元にかかる時間（チェックポイントの読み込みと WAL の再生の合計）を DB の大きさに比例する範囲に収めるためである。
* 前回のベースのチェックポイントから 156 時間（6.5 日）たった場合も、ベースのチェックポイントを送る。その間のエントリの有無によらない。
  * 理由：消したデータが送り先に残る時間に、上限を設けるためである（[消したデータが残る時間](#消したデータが残る時間)）。WAL の量だけで決めると、書き込みの少ない DB では、次のベースのチェックポイントを送らない。そのため、消したデータを持つ古いチェックポイントが、復元の起点として残り続ける。156 時間は、7 日（168 時間）から掃除の間隔と削除の猶予（1 時間以上）を引いた長さであり、書き込みの少ない大きな DB でも全体を送る回数をほぼ週に 1 回に抑えつつ消去の上限を守る。
* コミットは送信を待たない。送れていない WAL はローカルに残して後で送り、遅れを監視の指標に出す。溜まってディスクの空きが減れば、[ディスクの空きと書き込みの失敗](#ディスクの空きと書き込みの失敗)の振る舞いになる。
* 書き込みがない間も、送り先に届いている限り 1 分に 1 件、WAL を持たず切り口の時刻だけを進める確定を書く。書き込みがなくても戻せる時刻（`system.server` の `backup_restorable_to`）が進み、また本番が送り先に届いている間に写して 1 分以上たってから起動した写しが起動時に断られるようにするためである（これがないと、写しが次の位置を先に取り、本番の送信が止まる）。あわせて数秒ごとに送り先の状態を読んで生存と所有を確かめる。
* 既定で 14 日分を残す（`--backup-retention`）。この期間の中の任意の時点に戻せる。
* 保持の期間を過ぎた範囲は送り先で「閉じた」と記録し、どの時点への復元にも使わないファイルを消す。過ぎたかどうかは、[時刻](transactions.ja.md#時刻)の 4 で決める。一度閉じた範囲は、後から `--backup-retention` を長い値に変えても再び開かない。自分の設定と違う保持期間で書かれた閉鎖を送り先から読んだ場合は、それを受け入れて `backup_closed_with_different_retention` を出す。
* 復元は `osmia restore --from <URL> [--to-time <時刻>] --data-dir <ディレクトリ>` で行う。`<ディレクトリ>` は存在しないパス、空のディレクトリ、または `lost+found` などの空のシステムディレクトリだけがあるマウント直下でなければならず、それ以外では既存のデータを壊さないため終了コード `1` で失敗する。途中で止まった復元か複製が残したディレクトリには、同じコマンドをもう一度使える。それが終わるまで、サーバーはそのディレクトリで起動しない（終了コード `3`）。`--to-time` には RFC 3339 形式の `TIMESTAMP` を指定し、書式が不正な場合は終了コード `3` とする。時刻を省略すると、送り先で確定している最後の戻せる切り口（そのコミット時刻が、[`system.server`](system-views.ja.md#systemserver) の `backup_restorable_to`）までを戻す。
* Multi-Raft 構成では、Meta Shard、Global Shard、および各 Tenant Shard のリーダーがベースチェックポイントと WAL を送り先へ退避し、全体の確定と期限切れバックアップの削除は Meta リーダーが担う。
* バックアップの各確定（送り先へ 1 回分の書き込みと整合状態をまとめて公開する記録）は、その時点の全有効シャード（Meta Shard、Global Shard、および全有効 Tenant Shard）に共通の切り口時刻 `T_cut`（論理時刻。[時刻](transactions.ja.md#時刻)の 1）を持ち、論理時刻が `T_cut` 以下の記録をすべて含んで閉じる（後の確定に `T_cut` 以下の記録が足されることはない）。各データシャードのエントリには実行時の `catalog_version`、`shard_map_epoch`、および参照した `RefKV` の `ref_lsn` を記録する。時刻 `T` への復元（`osmia restore --to-time T`。何を時刻 `T` 以前とするかは、次の項目にある）または時刻省略での最新復元は、各 Tenant Shard を時刻 `T` 以前のエントリまで再生し、Global Shard を「時刻 `T` 以前」かつ「復元された全 Tenant Shard が参照する最大の `ref_lsn` を含む位置」まで、Meta Shard を「時刻 `T` 以前」かつ「復元された全データシャードが参照する最大の `catalog_version` と `shard_map_epoch` を含む位置」まで整合復元する。そのうえで起動完了前に、復元時点の `ShardMap` で `epoch` がすでに切り替わっているハンドオフがあれば移動先の隔離ステージング（`handoff_staging`）の本番昇格と移動元の不要範囲回収を前進完遂し、まだ切り替わっていない `'PREPARING'` のハンドオフがあれば移動先の隔離ステージングと予約枠を破棄して移動元のハンドオフ遮断を解除する。シャード分割・`PIN` / `UNPIN`・カタログ同期・`RefKV` 投影・Outbox 配送の各段階は論理時計（HLC）を引き継ぐため、わずかな時計ずれや WAL 退避遅延の差があっても存在しないテーブル ID の行が残ったり、同一テナントが新旧シャードに分裂・消失したり、時刻 `T` より後の書き込みが巻き込まれたりする事故を防ぐ。各シャード内はコミット順と一致するが、異なるシャード間の厳密な同時点は約束しない（[保証](../guarantees.ja.md#同一テナント内での順序)）。なお、[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) は送信元コミットの論理時刻 $T_1$、宛先格納の論理時刻 $T_3$、送信元での ACK 削除の論理時刻 $T_4$ が厳密単調な $T_1 < T_3 < T_4$ を満たすため、時刻 $T$ で巻き戻された送信元トランザクションのイベントが宛先シャードに孤児として残ることはなく、時刻 $T$ 以前に送信元でコミットされ時刻 $T$ の時点では未削除だったイベントは復元後の送信元 Outbox から通常どおり（`T` 以前に宛先へ格納済みだった分は `inbox_dedup` で重複排除されて）配送される。
* 時刻 `T` への復元は、時刻が `T` 以前のエントリと確定の切り口のうち、論理時刻が最も大きいものを選び、論理時刻がそれ以下のエントリを、すべて適用した状態を作る（[時刻](transactions.ja.md#時刻)）。ベースのチェックポイントの時刻は、その位置のエントリの時刻である。
  * OS の時計が、たとえば 10:00 から 9:00 へ戻ったときは、9:00 から 10:00 までが 2 回ある。その間の時刻を指定すると、2 回目のほうに戻し、時計が後ろへ動いたことをコマンドの出力で示す。1 回目の途中の時点は、選べない。次の確定（ふつうは 1 分以内）より前に時計が元へ戻ったときは、その間のコミットが、指定した時刻の状態に入らないことがある。
  * 時計が進んでいた間に、送り先へ最初のベースを送ったときは、時計を直した後、進んでいた長さの間、`backup_restorable_from` が `backup_restorable_to` と同じ時刻を示す。その間も、それより前の時刻へ戻せる。
* 復元は、時刻が `T` 以前のベースのチェックポイントのうち、最も新しいものから始める。その後のエントリを、`T` まで再生する。
* **既定の静止復元：** `osmia restore` は `osmia clone` と同じく**既定で `background_paused = TRUE`（背景処理を静止した状態）のデータディレクトリを作成**し、`osmia restore` の `--quiesce` フラグは持たない（サーバー起動フラグの `osmia --quiesce` は維持する）。復元後に中身を確かめてから `RESUME BACKGROUND` で背景処理を再開する。静止は `osmia takeover` の後も残る。
* `--to-time` で指定できる時刻の範囲は、送り先でまだ閉じられていない最も古い戻せる時刻（`system.server` の `backup_restorable_from`）から、最後の戻せる切り口のコミット時刻（`backup_restorable_to`）まで（両端を含む）のうち、手元の WAL の欠損による戻せない区間を除いた範囲である。欠損により戻せない区間が始まったときは `backup_unrestorable_started` を、新しいベースがそろって回復したときは `backup_unrestorable_recovered` を出し、未回復の間は `osmia_backup_unrestorable` が `1` になる（欠損の直後やベースの公開直後は、安全側に戻せないと扱うことがある）。戻せない区間の中の時刻を指定した場合は、前後の最も近い戻せる時刻を示して終了コード `1` で断る。まだ 1 件も戻せる確定がない送り先では、その旨を示して終了コード `1` で断る。
  * [引き継ぎ](#引き継ぎ)の切り口より後で、新しい歴史の最初の確定の切り口より前の時刻は、切り口の時刻と同じ状態に戻す。その間にデータディレクトリで変わったものは、新しい歴史の最初の確定に、まとめて入っているためである。切り口が、戻せない区間の中か、もう閉じられた範囲にあるときは、上の規則で断る。
  * 切り口を持たない引き継ぎ（[切り口と、捨てるもの](#切り口と捨てるもの)）があれば、それより前の時刻は範囲の外である。
* 送るベースのチェックポイントと WAL のセグメントは、どれも、DB の ID を持つ。DB の ID は、空のデータディレクトリで DB を作ったときに決まる。高可用性構成では、すべてのノードが同じ ID を持つ。
* データディレクトリにまだ DB がない状態（`lost+found` などの空のシステムディレクトリだけがある場合を含む）で `--backup-url` を指定してサーバーを起動するときは、データディレクトリにファイルやディレクトリを 1 つも作る前に必ず送り先を確かめる。
  * 送り先にすでにバックアップの記録（最初の記録、最初の記録だけが消えて残った後の記録、または古い形式の印）がある場合は、手元に何も作らずに `startup_failed` を出し、終了コード `3` で終了する（同じバケットに無関係なファイルがあるだけでは断らない）。エラーには次を書く。
    * 最初の記録があるとき：送り先の DB の ID と、「その DB を取り戻すなら `osmia restore` を使い、新しい DB を作るならバックアップのない送り先を `--backup-url` に指定すること」（手元は空のままなので、そのまま同じ `--data-dir` を `osmia restore` に渡せる）。
    * 最初の記録だけが消えているときと、古い形式の印があるとき：その旨と、「バックアップのない送り先を `--backup-url` に指定すること」。どちらも `osmia restore` では復元できないので、`osmia restore` は案内しない。
  * 送り先に届かず、バックアップの記録の有無を確かめられない場合も、手元に何も作らずに `startup_failed` を出し、終了コード `3` で終了する。新しいボリュームや空のコンテナで一時的な通信障害が重なったときに、空の新しい DB を作って `/readyz` を `200` にする事故を防ぎ、バケット名や認証情報の誤りも初回起動時に検出するためである（すでに DB が作られているデータディレクトリの起動では、送り先に届かなくてもこれまでどおり起動する）。
  * 送り先に台帳の記録も古い形式の印もなく、条件付き作成が通る場合だけ、作る DB の ID を手元に記録して送り先の最初の記録を取ってから DB を開く。2 台の空のサーバーが同じ送り先で同時に起動した場合は、先に最初の記録を取った 1 台だけが起動し、負けた側は終了コード `3` で終了する。最初の記録を作る要求の答えが得られない場合は、手元の記録だけを残して終了コード `3` で終了し、次の起動がその続きから始める。
* `osmia restore` で作った DB は、新しい ID を持つ。復元した時点より後の変更は、元の DB とは別の歴史になるためである。復元した DB は、`osmia takeover` で[引き継ぐ](#引き継ぎ)までは、元の DB の送り先では起動しない。引き継がないときは、バックアップのない別の送り先を `--backup-url` に指定する。
* 送り先は、①「ないときだけ作る」条件付きの作成（S3 の `If-None-Match: *` 付き `PUT`、`file://` の排他作成）ができること、② 名前を指定した読み取りが直ちに最新の結果（「ない」および消した後の「ない」を含む）を返すこと、③ 書き込み途中のファイルが見えないこと、④ サーバーと送り先の間の中継（リバースプロキシなど）が、書き込みの要求を自分で繰り返さないこと、の 4 つを満たさなければならない（ファイル一覧の遅れは許す）。④ を満たさないと、送り先を空にして使い直したときに、前の最初の記録が遅れて届いて戻り、復元できないバックアップになることがある。サーバーはこれを検出できない。条件付き作成ができない送り先や、古い形式の印がある送り先は使えず、起動時に `startup_failed`（終了コード `3`）で断る。送り先のファイルを日数で自動的に消す設定（S3 のライフサイクル規則など）は付けない。送り先の最初の記録が消えると、残りがあっても復元できない。送り先を空にして使い直すときは、そこへ送っていたサーバーを先に止め、最初の記録（`log/` の下）を含めて全部を消す。消した後に、前のバックアップのファイルをそこへ戻さない。前のサーバーが後から書いたファイルは、新しいバックアップには混ざらないが、消えずに残る。
* 1 つの送り先は、1 つの DB だけが使う。いまの歴史は 1 つだけであり、`osmia takeover` だけが次の歴史を始める（[引き継ぎ](#引き継ぎ)）。1 つの歴史に、2 つのデータディレクトリの変更が混ざることはない。データディレクトリは、正規化した送り先 URL（末尾 `/` の有無、`file://` の絶対パス、`s3://` のバケット・プレフィックス・エンドポイント・リージョンをそろえたもの）ごとに、自分が最後に確認した位置と送ろうとしていた候補を手元に記録する。また、起動するたびに他のファイルを送る前に送り先の列の次の位置に「起動の確定」を 1 件取り、確定を書いた後も送り先を再確認してから手元の WAL を手放す。
  * **別の DB の記録、または古い形式の印があるとき：** 起動しない（`startup_failed`、終了コード `3`。[終了コード](errors-and-logs.ja.md#終了コード)）。復元したディレクトリを、引き継ぐ前に元の送り先で起動したときも、これに当たる。DB の ID が同じでも、歴史の ID が違い、送り先の歴史の番号が手元の番号以下のときは、別の DB と同じに断る（送り先を替えて引き継いだ後に、前の送り先で起動した場合など）。
  * **ディスクの巻き戻し、データディレクトリの写し、保持期間の閉鎖とぶつかったとき：** 同じ歴史の中で次の位置に自分の知らない確定があるとき、または手元の最後の確定がすでに閉じられているかもしくは消えているときは、送り先に何も書かずに起動を断る（`startup_failed`、終了コード `3`）。**写しが起動しても、写しの記録にない確定を本番が 1 件でも取っていれば、写しだけが終了コード `3` で断られ、動いている本番は何も影響を受けない。本番が送り先に届いている間は、書き込みがなくても 1 分ごとに確定を取る。だから、本番が送り先に届いている状態で写してから 1 分以上たって起動した写しは断られる。** 本番が送り先に届いておらず確定が増えていない間や、本番がまだ次の確定を取る前（停止中の写しや、写してから次の確定までの間）は、先に送り先の次の位置を取ったほうが勝つ。稼働中に次の位置を別の書き手に取られた場合は、サービスは止めず、送り先への送信と掃除だけを止めて `backup_history_conflict`（`system.server.backup_halt_reason = 'HISTORY_CONFLICT'`）を出す。手元のデータディレクトリの状態からバックアップを再開するには、`osmia takeover` で同じ送り先を[引き継ぐ](#引き継ぎ)か、バックアップのない新しい `--backup-url` に切り替えて起動する。送り先の状態から取り戻すには、`osmia restore` で新しいディレクトリを作り、同じ 2 つのどちらかで続ける。別のサーバーとして動かす写しには [`osmia clone`](cli.ja.md#osmia-clone) を使う。メモリごと複製した仮想マシンと元の仮想マシンは、同時に動かさない。複製の直後に 2 台が同じ乱数を得ると、両方が同じ確定を自分のものと判断し、混ざるのを防げないためである。
  * **送り先を替えたとき（`A` → バックアップのない `B`）と、送り先の中身が消えたとき：** 初めて使う URL `B` にバックアップの記録（最初の記録、および古い形式の印）がないときは、新しい送り先として現在のベースのチェックポイントから送信を始め（同じバケットに無関係なファイルがあるだけでは断らない）、前の送り先があった場合は `backup_destination_changed` を出して古い送り先 `A` がもう掃除されないことを警告する（`B` で `system.server.backup_restorable_to` が `NULL` でなくなったことを確かめてから、運用者が `A` を消す）。一方、前に送っていた同じ URL なのに起動時に送り先の最初の記録がなくなっていた場合は、マウント漏れまたはデータ消失として `startup_failed`（終了コード `3`）で断る。断れるのは、手元の記録に残る URL だけである。手元の記録は最近使った 8 つの送り先を持ち、同じ送り先を別の URL でも使ったときは、最後に使った URL だけを持つ。稼働中に確認済みの記録が送り先から消えた場合は、送信と掃除だけを止めて `backup_destination_missing`（`backup_halt_reason = 'DESTINATION_MISSING'`）を出す（マウント漏れなら再マウント後に再起動し、本当に消えていたならバックアップのない新しい `--backup-url` に替える）。
  * **起動時に送り先に届かなかったとき：** 既存のデータディレクトリではサービスだけを先に始め、確かめるまでは何も送らず `backup_failing` を出す。届いた後の検査で別の DB の記録や古い形式の印と分かれば `backup_destination_in_use`（`backup_halt_reason = 'DESTINATION_IN_USE'`）、同一歴史の食い違いなら `backup_history_conflict`、記録消失なら `backup_destination_missing` を出し、送信と掃除だけを止めてサービスは続ける。この DB の新しい歴史が始まっていたと分かったときだけは、次の規則で止まる。また、そのことを前に知ったデータディレクトリは、送り先に届くまで起動しない（次の規則）。
  * **この DB の新しい歴史が、送り先で始まっていたとき：** 手元が確認した最後の記録の先で、新しい歴史が始まっているとき、または DB の ID が同じで、送り先の歴史の番号が手元の番号より大きいときである。別のデータディレクトリが、この送り先を[引き継いだ](#引き継ぎ)。
    * 起動のときは、起動しない（`startup_failed`、終了コード `3`）。エラーには、送り先と手元の歴史の番号を書く（[起動を断るときのエラー](#起動を断るときのエラー)）。
    * 稼働中は、送信と掃除をやめ、`backup_superseded` を出して、終了コード `3` で止まる（[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)）。衝突や消失で送信を止めたサーバーも、この確認は続ける。
    * `SIGTERM` で止まるときの最後の送信で見つけたときも、`backup_superseded` を出して、終了コード `3` で止まる。`backup_behind_at_stop` は出さない。
    * 一度これを知ったデータディレクトリは、そのことを手元に残す。その後に `--backup-url` を付けて起動するときは、送り先が答えて検査が通るまで、要求を受け付けない。送り先に届かなければ、起動しない（`startup_failed`、終了コード `3`）。送り先が止まっている間にプロセスを管理する仕組みが再起動しても、失われる変更を受け付けないようにするためである。
    * このデータディレクトリを別の枝として動かすには、バックアップのない新しい送り先を `--backup-url` に指定する。どの送り先でも、検査が通った後は、ほかのデータディレクトリと同じに扱う。
  * 理由：2 つの DB や巻き戻った 2 つの歴史が 1 つの送り先に混ざると、遅れは `0` のまま復元できないバックアップになり、復元するときに初めて気づくためである。
* `osmia restore` は、次のことを確かめる。1 つでも満たさなければ、終了コード `1` で失敗する（[安全規則と終了コード](cli.ja.md#安全規則と終了コード)）。

| 確かめること | 失敗する場合 | エラーに書くこと |
| --- | --- | --- |
| 送り先に、対応する形式の戻せるバックアップがある | 送り先に最初の記録がない、古い形式の印がある、またはまだ最初の戻せる確定が完了していない | 原因（未作成、旧形式、または初回確定前） |
| 戻す時刻が、保持期間の範囲の中にある | `--to-time` が、`backup_restorable_from` より前、または `backup_restorable_to` より後にある | 指定した時刻と、現在戻せる時刻の範囲 |
| 戻す時刻が、欠損のない区間にある | `--to-time` が、WAL の欠損による戻せない区間に入っている | 指定した時刻と、その前後の最も近い戻せる時刻 |
| 再生するエントリが、抜けずにそろっている | 始めるベースのチェックポイントの次から、戻す時刻までのエントリで、`LSN` に抜けがある | 抜けている `LSN` の範囲と、その前後のエントリの時刻 |

* 読んだファイルのチェックサムが合わない場合も、終了コード `1` で失敗する。エラーには、ファイルと、その中の位置を書く。
* 失敗した復元は、サーバーが起動できるデータを、`--data-dir` に残さない。頼んだ時点と違う状態で、サーバーが起動するのを防ぐためである。
* 理由：違う DB のファイル、欠けたエントリ、送り先にない時刻から、黙って別の時点の状態を作ると、OP-2（[不変条件](architecture.ja.md#不変条件)）を破る。復元は、急ぐ場面で人が行う。運用者はその結果を正しいと思って使い、失ったことに気づくのは、WAL が保持の期間を過ぎた後になる。
* 元の構成が高可用性・複数ノード構成（合計シャード数が 1 ノードの通常配置上限 `64` を超える構成を含む）であっても、`osmia restore` は古い Raft メンバー構成を引き継がず**全シャードを保持する単一ノード構成として復元する**（復元ノードが本番クラスタへ誤接続する事故やシャード数上限で災害復旧が不能になる事態を防ぐため。高可用性・複数ノード構成に戻す場合は、復元後にノードを追加してシャードを再配置する。[高可用性構成](high-availability.ja.md)）。
* 復元した DB では、未完了の **DDL ジョブと DML ジョブの双方**（および対応する `system.migrations` の状態）が、一時停止（`'PAUSED'`）の状態で始まり（[状態と操作](jobs.ja.md#状態と操作)）、初回起動時からインスタンス全体のバックグラウンド静止（`background_paused = TRUE`）が有効な状態で復元される。

### 起動を断るときのエラー

バックアップの送り先を理由に起動を断るとき、サーバーは理由を `startup_failed` の `error` に書く。直し方のコマンドがあれば、そのまま打てる形で必ず書く。ほかの文面は変わることがある。下の例は、読みやすいように改行している。実際の `error` は 1 行であり、改行は空白 1 つになる。`stderr` には書かない。

```text
# 空のディレクトリで、送り先にもうバックアップがある
data directory "/var/lib/osmia/data" has no database, but backup destination "s3://my-bucket/prod" already holds database 019412a4-7c1b-7000-8000-112233445566
  To restore that database into this directory: osmia restore --from 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'
  To make the restored directory take over this backup destination afterwards: osmia takeover --to 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'
  To make a new database instead: specify a new --backup-url that has no backup

# 空のディレクトリで、送り先に届かない
data directory "/var/lib/osmia/data" has no database, and backup destination "s3://my-bucket/prod" did not answer, so it is unknown whether a backup exists there: <cause>

# 空のディレクトリで、送り先のバックアップの最初の記録だけが消えている
data directory "/var/lib/osmia/data" has no database, but backup destination "s3://my-bucket/prod" holds records of a backup of database 019412a4-7c1b-7000-8000-112233445566 whose first record is gone; that backup cannot be restored; to make a new database, specify a new --backup-url that has no backup

# 空のディレクトリで、送り先の最初の記録を作る要求に答えがない
data directory "/var/lib/osmia/data" has no database yet: backup destination "s3://my-bucket/prod" did not answer whether its first record was made: <cause>
  To go on from here, start the server again with the same --backup-url

# 最初の記録の答えを待っているディレクトリを、--backup-url を付けずに起動した
data directory "/var/lib/osmia/data" has no database yet, and waits for the first record at backup destination "s3://my-bucket/prod"; start the server with --backup-url 's3://my-bucket/prod' first, or use an empty data directory

# 復元したディレクトリを、引き継ぐ前に復元元の送り先で起動した（復元したときの歴史が、いまの歴史である）
this data directory was restored from backup destination "s3://my-bucket/prod", and has not taken it over
  To make THIS data directory the active history there: osmia takeover --to 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'

# 同じ歴史で、送り先がこのディレクトリより先に進んでいる（写し、ディスクの巻き戻り）
backup destination "s3://my-bucket/prod" advanced past this data directory in history 1
  To make THIS data directory the new active history (discards what the other writer sent after your last confirmed backup): osmia takeover --to 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'
  To restore from the backup destination into a new directory instead: osmia restore --from 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data-restored'

# このディレクトリの最後の確定が、もう閉じられている
the last confirmed backup of this data directory is no longer kept at backup destination "s3://my-bucket/prod"
  To make THIS data directory the new active history (discards everything at the destination): osmia takeover --to 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'
  To restore from the backup destination into a new directory instead: osmia restore --from 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data-restored'

# 別のデータディレクトリが引き継いだ
backup destination "s3://my-bucket/prod" has already moved on to history 2; this directory belongs to history 1 and cannot start or take over this destination (use the new server, or specify a new empty --backup-url to run this directory as a separate branch)

# この DB の新しい歴史が始まったことを前に知り、いまは送り先に届かない
the database of this data directory has moved on to history 2, and this directory belongs to history 1; it starts only when its backup destination answers, and "s3://my-bucket/prod" did not answer: <cause> (use the new server, or specify a new empty --backup-url to run this directory as a separate branch)

# 引き継ぎが途中で止まっている（切り替えの記録を送ることを、手元に残していない）
this data directory is in an unfinished takeover of backup destination "s3://my-bucket/prod", which has not switched it
  To undo it, or to begin again: osmia takeover --to 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'

# 引き継ぎが途中で止まっている（切り替えの記録を送ったかもしれない）
this data directory may have sent the switch of backup destination "s3://my-bucket/prod", and does not know the result; the takeover cannot be undone any more
  To finish it, without another question: osmia takeover --to 's3://my-bucket/prod' --data-dir '/var/lib/osmia/data'

# 別の DB
backup destination "s3://my-bucket/prod" belongs to database 01940f00-1111-7000-8000-000000000001, not to database 019412a4-7c1b-7000-8000-112233445566 of this data directory; specify a new empty --backup-url

# 同じ DB の別の枝
backup destination "s3://my-bucket/prod" holds another branch of database 019412a4-7c1b-7000-8000-112233445566 (history 1 there, history 2 here); specify a new empty --backup-url

# 古い形式の印がある
backup destination "s3://my-bucket/prod" holds a backup of an incompatible format; specify a new empty --backup-url

# 前に送っていた送り先に、バックアップの記録がない
backup destination "s3://my-bucket/prod" has no backup, but this data directory previously confirmed backups there (check mount, bucket, or endpoint; to start a fresh backup intentionally, specify a new --backup-url)

# 前に確認した記録の一部がない
backup destination "s3://my-bucket/prod" lost records that this data directory confirmed there (check mount, bucket, endpoint, and rules that delete old files; to start a fresh backup intentionally, specify a new --backup-url)
```

## 引き継ぎ

`osmia takeover` は、止まっているデータディレクトリを、バックアップの送り先の新しい現役にする。現役とは、送り先のいまの歴史を書くデータディレクトリである。復元したディレクトリや、起動を断られた本番のディレクトリが、同じ送り先でバックアップを続けられるようにするためである。フラグ、画面、終了コードは、[`osmia takeover`](cli.ja.md#osmia-takeover) にある。

### 歴史

1 つの DB の、1 本につながった変更の列を、歴史と呼ぶ。次の 3 つの値の組を、DB の身元と呼ぶ。

| 値 | 表すこと | 決まるとき |
| --- | --- | --- |
| DB の ID | どの DB か | 空のデータディレクトリで DB を作ったとき、`osmia restore`、`osmia clone` で、新しい値になる。復元したディレクトリが引き継ぐと、送り先の DB の ID に戻る |
| 歴史の番号 | その DB の何本目の歴史か | DB の ID が新しくなると `1` になる。引き継ぎは、送り先のいまの番号に `1` を足す |
| 歴史の ID | どの歴史か | DB の ID が新しくなるときと、引き継ぎで、新しい値になる |

* 再起動、クラッシュからの復旧、リーダーの交代、バックアップのない新しい送り先への変更、`osmia import --replace` では、3 つとも変わらない。
* 番号だけでは、歴史を見分けられない。1 つの DB の写しを 2 つの送り先で別々に引き継ぐと、番号は同じになり、歴史の ID だけが違う。
* 番号と歴史の ID は、運用者が `system.server`、CLI、ログで見る。クライアントへのエラーと、SDK の公開する型には出さない。
* 引き継ぎの後のサーバーは、前の歴史の `watermark` と `page_token` を断る（[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)、[ページング](api.ja.md#ページング)）。

### 引き継げるデータディレクトリ

* データディレクトリは、止まっていなければならない。
* 送り先のいまの歴史が、復元したディレクトリでは復元したときの送り先のいまの歴史と、それ以外ではこのデータディレクトリの歴史と、同じでなければならない。DB の ID と歴史の ID で比べる。違えば、終了コード `1` で断る。
* 引き継げるのは、次の 2 種類である。
  * **復元したディレクトリ：** 引き継ぐ送り先から、`osmia restore` で作ったもの。DB を別の送り先へ移した後は、移る前の送り先から復元したディレクトリで、移った後の送り先を引き継ぐことはできない。そのときは、バックアップのない新しい送り先で始める。
    * 復元した後にクライアントの書き込みがあったディレクトリは、既定で断る（終了コード `1`）。中身を確かめるときに書いた試しの変更が、本番に入るのを防ぐためである。`--allow-local-changes` を付けると引き継げる。その変更も、新しい歴史に入る。
      * クライアントの書き込みとは、クライアントのリクエストが確定させた変更である。トランザクション、DDL とマイグレーション、認証情報の変更、ジョブの開始・一時停止・再開・強制終了、運用制御の文（`PAUSE BACKGROUND` を含む）、接続している Consumer への配信、[`TASK`](tasks.ja.md) の貸出（`Pull`・`Consume`）、決着、`Extend` が、これに当たる（WAL を書かない `TASK` の `Renew` は永続状態を変えないため当たらない）。
      * 読むだけのリクエストは、当たらない（冪等キーを付けたものは、記録を残すので当たる）。サーバーが自分で行う処理（Schedule の発火、TTL と保持期間による削除、期限切れ、Outbox の配送、ジョブの進行、統計、カタログの同期、掃除）も、当たらない。同じ処理は、引き継いだ後にもこのデータディレクトリで動くためである。`--quiesce` での起動、最初の管理者トークンの登録、`osmia create-admin-token` も、当たらない。
      * 変更がなくても、あったと数えることがある。変更の直前に強制終了したとき、変更のリクエストが失敗したとき、購読したが配信するイベントがなかったときである。
    * バックアップのない新しい `--backup-url` で起動し、その送り先に最初の記録を書けると、その送り先の DB になる。元の送り先は、引き継げなくなる。中身を確かめるときは、`--backup-url` を付けずに起動する。
  * **いまの歴史の本番だったディレクトリ：** その送り先の記録が、手元に残っているもの（直近に使った 8 か所まで残る）。別の書き手とぶつかって送信が止まったものと、起動を断られたものを含む。その送り先へ移る前に写したディレクトリは、含まない。`--allow-local-changes` は要らない。
* `osmia restore` と `osmia clone` は、送り先に何も書かない。

### 進み方と、やめ方

1. 送り先とデータディレクトリを調べる。捨てる範囲と送る量を示し、確認を求める。
2. 新しい歴史のベースを送る。切り口のベースにもう入っているファイルは、送り直さずに使う。
3. 送り先に 1 件の記録（切り替えの記録）を書き、現役を切り替える。送ることは、その前に手元に残す。この時点で、新しい歴史の復元に要るものは、送り先にそろっている。**バックアップのない時間はできない。**
4. サーバーを起動すると、最初の起動が、データディレクトリの中の身元を替える（[最初の起動](#最初の起動)）。

* 切り替えるまで、いまの現役には何も起きない。
* **送ることを手元に残す前に終わったとき：** データディレクトリは、元の状態に戻る。確認への `N`、`SIGINT`、`SIGTERM`、送り先の失敗のどれでも、同じである。
* **送ることを手元に残した後：** 結果が分かるまで、「やめた」とは答えない。残した直後に止まって、まだ送っていなかったときも、同じである。後からは、送ったかどうかを見分けられないためである。結果が分からないまま終わったときは、同じコマンドをもう一度実行する。同じ記録を送り直して、結果を確かめる。もう一度の確認は求めない。
* **続きは、前と同じ `--to` でだけ行う。** S3 では、接続先のエンドポイントとリージョンも同じでなければならない。違えば、何も変えずに終了コード `1` で終わり、前の送り先を示す。送り先の写しでは、結果を確かめられないためである。
* **強制終了したときと、結果が分からないまま終わったとき：** サーバーと `osmia create-admin-token` は、このデータディレクトリを開かない（サーバーは `startup_failed`、終了コード `3`）。`osmia takeover` をもう一度実行すれば片付く。送ることをまだ手元に残していなければ、送り先に届かなくても、最初に元の状態に戻る。
* **送り先の中身が失われ、結果を確かめられなくなったとき：** `osmia takeover` は推測しない。[`osmia clone --from <ディレクトリ>`](cli.ja.md#osmia-clone) で新しい DB を作り、バックアップのない新しい送り先で続ける。
* **別のデータディレクトリが先に引き継いだとき：** 終了コード `1` で終わり、データディレクトリは元の状態に戻る。本番だったディレクトリは、新しい歴史が始まったことを知ったものとして扱う（[バックアップと復元](#バックアップと復元)）。
* **終わった引き継ぎを、最初の起動の前にもう一度実行したとき：** 2 回目の引き継ぎはせず、終了コード `0` で終わる。その後に別のデータディレクトリが引き継いでいたときは、終了コード `1` で終わり、新しい歴史が始まったことを知ったものとして扱う。送り先に自分の記録がないときは、何も変えずに終了コード `1` で終わる。
* **送るのに 1 時間を超えるとき：** 動いている現役は、保持の期間を過ぎた範囲を閉じるために、多くて 1 時間に 1 回、送り先に記録を書く。引き継ぎが送っている間にこれが起きると、引き継ぎは最初からやり直しになる。そのため、いまの現役が動いている間は、終わらないことがある。やり直すたびに、回数と、いまの現役を止める案内を出す。やり直しても、歴史の番号は `1` しか進まない。
* **やり直しの間に、切り口が閉じられたとき：** 確認を求めずに、[切り口を持たない](#切り口と捨てるもの)引き継ぎとして続け、画面と結果にそう示す。切り口より前の時刻は、もう閉じられている。引き継ぎをやめても、戻せるようにはならない。

### 切り口と、捨てるもの

新しい歴史は、送り先にある 1 つの時点から続く。その時点を、切り口と呼ぶ。

* 復元したディレクトリの切り口は、復元した時点である。本番だったディレクトリの切り口は、そのディレクトリの最後の確定である。
* 送り先にある、切り口より後の変更は捨てる。引き継いだ後は、どの時刻を指定しても戻せない。確認の画面が、その範囲を示す。
* 切り口より前の時刻へは、保持の期間の中なら、引き継いだ後も戻せる。もっと前の時刻へ復元して、もう一度引き継ぐこともできる。
* 次のどちらかのときは、切り口を持たない。送り先にいまあるものを全部捨てる。引き継ぎより前の時刻へは、戻せなくなる。確認の画面が、そう警告する。
  * 復元した時点、または最後の確定が、いま戻せる一番古い時刻より前にある。
  * そのデータディレクトリの確定が、送り先に 1 件も届いていない。

### 最初の起動

* 引き継いだ後の最初の起動は、送り先を確かめる前、かつ要求を受け付ける前に、次の 2 つを通常の変更として書く。`--backup-url` がないときも、送り先に届かないときも、同じである。
  * 新しい DB の身元。
  * 復元したディレクトリでは、未完了のジョブの一時停止（[状態と操作](jobs.ja.md#状態と操作)）。本番だったディレクトリのジョブは、続きから動く。

### 約束しないこと

* **送り終えていなかった変更：** コミットは送信を待たない。前の現役が送り先に送り終えていなかった変更は、復元したディレクトリの引き継ぎでは失われる。
* **前の現役が止まるまでの変更：** 前の現役は、送り先を見て引き継ぎに気づくまで動く。その間に成功を返した変更は失われる。気づくまでの時間は、約束しない。送り先に届かない間は、気づかない。
* **引き継ぎの途中で、送り先を写しに替えたときの結果：** 結果が分かるまで、同じ URL のマウントや接続先を、送り先の独立した写しに切り替えない。写しと元の送り先は、見分けられないためである。切り替えたときは、元の送り先に戻して、同じコマンドで確かめる。元の送り先を失ったときは、[`osmia clone`](cli.ja.md#osmia-clone) で新しい DB にする。
* **切り口より前の `receipt` と `stamp`：** 旧配信（Consumer・Queue・Schedule）において切り口より前に配信したイベントの `receipt` は、引き継いだ後も、そのイベントが配信中なら使える。切り口より後に**別の**トランザクションで書いた結果が失われていても、`ACK` は通る。結果と `ACK` を 1 つのトランザクションに入れれば、失われるときは両方が失われ、イベントはもう一度配信される。
  * 上の「配信中なら使える」規則は旧配信（Consumer・Queue・Schedule）の移行期間に限った挙動である。[`stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) と [`TASK`](tasks.ja.md#復元複製引き継ぎ) では、`osmia restore`・`osmia clone`・`osmia takeover` のいずれでも DB の歴史が切り替わるため（なお `osmia takeover` は `restore` / `clone` と異なり既定では `background_paused = TRUE` にしない）、Meta Shard の `stamp` 署名鍵を作り直し、**前の歴史の `stamp` と `TASK` の `receipt` はすべて無効にする**。切り口時点で貸出中だった `TASK` の行は遮断時と同じ期限待ち（起動時から `ack_wait` を数え直し、配信・補償回数を 1 回だけ `1` 戻す）として扱う。
* **失われた番号：** 捨てた範囲で採番した `AUTO_INCREMENT` の値と `_seq` は、別の行やイベントに、もう一度使われることがある。ほかのシステムに保存する識別子には、`UUID`（`_event_id` を含む）を使う。

### 復旧と移行の手順

#### ディスクの故障

1. 古い機械を止める。
2. 復元し、引き継ぎ、起動する。復元した DB は静止状態（`background_paused = TRUE`）で起動し、未完了だったジョブも一時停止で始まる。`system.jobs` と中身を確かめてから、`RESUME BACKGROUND` を実行する（`RESUME BACKGROUND` はクライアントの書き込みに当たるため、必ず `osmia takeover` とサーバー起動の後に実行する）。
   ```sh
   osmia restore --from s3://my-bucket/prod --data-dir /var/lib/osmia/data
   osmia takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data
   osmia --data-dir /var/lib/osmia/data --backup-url s3://my-bucket/prod
   ```
3. 失われた範囲で DDL を実行していたアプリは、マイグレーションをやり直してから再起動する（[接続・認証・機能レベル](sdk.ja.md#接続認証機能レベル)）。

* **古い機械が止まったことを確かめられないとき：** 古いサーバーが、送り先に届かないまま動いていると、Schedule の発火と配信が二重に起きる。`osmia restore` は既定で静止状態のまま復元するため、引き継いで起動した後も古い機械を止めるか通信を遮断するまで `RESUME BACKGROUND` を実行しない。

#### 機械の引っ越し

1. 先に、`system.server` の `backup_halt_reason` が `NULL` であることを確かめる。`NULL` でなければ送信は止まっていて、止めるときにも残りを送らず、`backup_behind_at_stop` も出ない。データディレクトリを移せないときは、先に送信を再開する（[バックアップと復元](#バックアップと復元)）。古いサーバーを `SIGTERM` で止める（[起動と設定](#起動と設定)）。`backup_behind_at_stop` が出たら、`--listen 127.0.0.1:7600` で一度起動し、残りを送ってから止める。
2. データディレクトリを移せるなら、新しい機械へ移してそのまま起動する。古い機械からは消す。移せないときは、新しい機械で、[ディスクの故障](#ディスクの故障)の 2 と同じ手順をとる。
3. ロードバランサを新しい機械へ切り替える。新旧の両方を、同時につながない。

#### ディスクが空で始まるコンテナ

起動スクリプトに `osmia restore` や `osmia takeover --yes` を入れない。ボリュームを失った本番のコンテナは、起動のたびに終了コード `3` で終わる。先にそのコンテナを消し、同じボリュームを使う 1 回限りのコンテナで復旧する。

```sh
# 0. 起動と終了を繰り返している本番のコンテナを消す（ボリュームは残る）
docker rm -f osmia-prod

# 1. 復元する
docker run --rm -v osmia-prod-vol:/var/lib/osmia \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
  osmia:latest restore --from s3://my-bucket/prod --data-dir /var/lib/osmia/data

# 2. いまの歴史の番号（Current history）と、捨てる範囲と、送る量を確かめる
docker run --rm -v osmia-prod-vol:/var/lib/osmia \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
  osmia:latest takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data --dry-run

# 3. 2 で見た番号を --expected-history に渡して引き継ぐ
docker run --rm -v osmia-prod-vol:/var/lib/osmia \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
  osmia:latest takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data --expected-history 1 --yes

# 4. 本番のコンテナを起動する。--insecure は、保護されたネットワークの中だけで使う。
#    それ以外では、--tls-cert と --tls-key を指定する
docker run -d --name osmia-prod --restart on-failure -p 7600:7600 \
  -v osmia-prod-vol:/var/lib/osmia \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
  osmia:latest --data-dir /var/lib/osmia/data --backup-url s3://my-bucket/prod --listen 0.0.0.0:7600 --insecure
docker exec osmia-prod osmia ready --addr 127.0.0.1:7600

# 5. 復元した DB は静止状態（background_paused = TRUE）で起動するため、
#    古いインスタンスの停止と中身を確認してから Control RPC で RESUME BACKGROUND を実行する。
#    osmia takeover の前には実行しない（クライアントの書き込みとして扱われる）。
```

#### 過去の時点に戻す

1. 静止した状態で復元する。
   ```sh
   osmia restore --from s3://my-bucket/prod --to-time 2026-12-28T14:00:00Z --data-dir /var/lib/osmia-rollback
   ```
2. `--backup-url` を付けず、本番とぶつからないアドレスで起動し、中身を確かめる。切り口より後の変更は、引き継いだ後には取り戻せない。必ず先に確かめる。
   ```sh
   osmia --data-dir /var/lib/osmia-rollback --listen 127.0.0.1:17600
   ```
3. 確かめるためのサーバーを `SIGTERM` で止める。送るのに 1 時間以上かかりそうなときは、本番のサーバーも先に止める（[進み方と、やめ方](#進み方とやめ方)）。
4. 引き継ぐ。
   ```sh
   osmia takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia-rollback
   ```
   2 で修復の SQL を実行したときは、`--allow-local-changes` を付ける。
5. 本番のサーバーが止まったことを確かめる。送り先に届かないサーバーは自分では止まらないので、手で止める。
6. 新しいディレクトリで本番を起動し、`RESUME BACKGROUND` を実行する。
7. 捨てた範囲で DDL を実行していたアプリは、マイグレーションをやり直してから再起動する。

#### 起動を断られた本番と、送信が止まった本番

写しが先に進み、本番が起動を断られたとき、または `backup_history_conflict` を出したときの手順である。

1. 写しのサーバーを止めて、捨てる。止め損ねても、引き継ぎが終わった後に、終了コード `3` で止まる。ただし、送るのに 1 時間以上かかるときは、先に止めないと引き継ぎが終わらない。
2. 本番が動いていれば、`SIGTERM` で止める。
3. 本番のデータディレクトリをそのまま引き継ぎ、起動する。
   ```sh
   osmia takeover --to s3://my-bucket/prod --data-dir /var/lib/osmia/data
   osmia --data-dir /var/lib/osmia/data --backup-url s3://my-bucket/prod
   ```

## バックグラウンドの静止と複製

```sql
{ PAUSE | RESUME } BACKGROUND;
```

```sh
osmia --data-dir ./osmia-staging --quiesce
osmia restore --from s3://my-bucket/prod --data-dir ./osmia-investigate
osmia clone --from 127.0.0.1:7600 --data-dir ./osmia-clone
```

障害調査、マイグレーションのリハーサル、ステージング環境への物理複製において、外部通知ワーカーへの配信や定期発火・TTL 削除が勝手に進んで証拠状態が変わってしまうのを防ぐため、**インスタンス全体の自律バックグラウンド処理を 1 つのカタログ状態 `background_paused` で静止・再開する機構**と、**最初から静止状態で独立インスタンスを作る `osmia clone`** を提供する（`OP-4`）。

* **バックグラウンド静止（`PAUSE BACKGROUND` / `RESUME BACKGROUND`、`--quiesce`）：**
  * `PAUSE BACKGROUND` と `RESUME BACKGROUND` は運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。必要な権限はテナントに縛られていない認証情報の `admin` ロール（テナントに縛られた JWT からは `PERMISSION_DENIED`。[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)）とし、実際に状態が切り替わったとき（`changed = true`）は監査イベントを出力する。
  * `PAUSE BACKGROUND` は Meta Shard のカタログで `background_paused = TRUE` を確定した後、全データシャード（Global Shard および全 Tenant Shard）へ通知して適用を確認（応答しないシャードがある場合は Schema Lease の満了を待つ）してから成功を返す。すでに静止中の `PAUSE BACKGROUND` と、すでに静止が解けているときの `RESUME BACKGROUND` はエラーとせず（すでに動いているときに Schedule の再開起点を書き換えることもせず）、現在のカタログ版が全データシャードへ適用済みであることを確認してから `changed = false` で成功を返す（新たに切り替えたときは `changed = true`）。
  * サーバー起動フラグ `--quiesce` を指定して起動した場合、または `osmia restore` / `osmia clone` で作られたデータディレクトリを起動した場合は、RPC 待ち受けやワーカーを起動する前の時点で `background_paused = TRUE` となっており、1 件の自律遷移も走らない。状態は再起動やリーダー交代を挟んでも保たれ、[`system.server`](system-views.ja.md#systemserver) の `background_paused` と `osmia_background_paused` 指標で確認できる。
  * **`background_paused = TRUE` の間に止まる処理と動く処理：**
    * **止まる自律遷移（`OP-4`）：** Consumer、Queue、および Schedule への新規・再配信と `ack_wait` 期限切れ遷移（すでに配信中だった `'INFLIGHT'` イベントの `receipt` は静止中に期限切れ遷移が確定しないため、再開後に期限切れ遷移が確定するまで決着や `Extend` を受け付ける）、Schedule の自動発火（静止へ切り替わる前の有効期間中に過ぎていた未発火予定時刻を `skipped_count` に清算したうえで、静止中に過ぎた予定時刻は [`PAUSE SCHEDULE`](schedules.ja.md#一時停止) と同じく `skipped_count` に数えず、`RESUME BACKGROUND` で永続化した再開起点時刻より後の最初の予定時刻から出す）、Outbox のバックグラウンド配送（宛先 Adjudicator での着信格納の一時拒否を含む）、DDL / DML ジョブのチャンク実行、および論理的な時間遷移（テーブルの行の `TTL`、Stream の `max_age` 削除、DLQ の `dead_letter_max_age` 削除、未可視時刻指定イベントの可視化）。
    * **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) で静止中に止まる自律遷移：** `background_paused = TRUE` の間は、`TASK` の新規・再貸出（`Pull`・`Consume` とも、`fence_token` 付き保守受信を含む）と `ack_wait` 期限切れ遷移、`ON EVENT` の背景写し、定期の自動発火（停止中の予定は `skipped_count` に数えず、`RESUME BACKGROUND` の再開コミット時刻より後の最初の予定から出す）、`EVENT` の背景 `max_age` 削除、および `TASK` の `dead_max_age` / `settled_max_*` 背景削除もすべて止まる。
    * **通常どおり動く処理：** クライアントが明示的に送る `Query`、`Watch`（静止中は自律遷移が確定しないためそれらの変化は起きず、明示的な書き込みコミットにのみ発火する）、`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、`ApplyMigration`、`StartJob`、`ControlJob`、`Extend`、`Control`、Raft レプリケーション、WAL のチェックポイント、および物理ストレージのコンパクション。そのため、静止させた複製 DB の上で状態を SQL で調査したり、マイグレーションや修復 DML をそのまま検証したりできる。
* **物理インスタンス複製（`osmia clone`）：**
  * `osmia clone --from <接続先アドレスまたは停止中データディレクトリ> --data-dir <新しいディレクトリ>` は、バックアップストレージ（`--backup-url`）を経由せずに、稼働中のサーバー（`admin` ロールが必要）または停止中のローカルデータディレクトリから、新しい独立インスタンスのデータディレクトリを直接作成する（[CLI](cli.ja.md#osmia-clone)）。
  * 稼働中サーバーからのオンライン複製では、各シャードのチェックポイントと追従 WAL を転送し、Global Shard を全 Tenant Shard が参照する最大の `ref_lsn` 以上、Meta Shard を全データシャードが参照する最大の `catalog_version` と `shard_map_epoch` を含む整合位置まで揃えて再生し、`osmia restore` と同じく進行中ハンドオフの前進完遂または巻き戻しを行う（元のサーバーの読み書きは止めず、元のクラスタの合計シャード数が `64` を超えていても単一ノードへ複製できる）。オンラインの `Clone` ストリームは 1 ノードあたり同時 `1` 本までとし、実行中に別の `Clone` が来た場合は `SERVER_BUSY` で断る。送信の無進捗が `60` 秒続いた場合、複製のピン留めによって保持する WAL が `4 GiB` を超えた場合、または最も古い保持セグメントの経過時間が `55` 分に達した場合（WAL の消去上限 `1` 時間の手前）は、保持を解除してストリームを中断する。`SIGTERM` や認証情報の失効・期限切れが起きた場合も、25 秒の停止猶予を待たずに保持を解除して即座にストリームを終える。
  * 複製された DB は **`osmia restore` の安全分離に加えて認証情報の初期化**を自動で適用する。すなわち、① **新しい DB ID** を採番し（元の `--backup-url` を誤指定しても DB の ID の不一致で起動を拒否する）、② 高可用性構成であっても古い Raft ピア情報を除去して**単一ノード構成**に書き換え、③ カタログの **`background_paused = TRUE`**（および未完了の DDL・DML ジョブと対応する `system.migrations` 状態の `'PAUSED'`）を永続化し、④ カタログ内の**すべての静的トークン（`system.tokens`）とトークン発行元（`system.token_issuers`）を空に消去**した状態で完成させる（同一環境の災害復旧である `osmia restore` が認証情報を保持するのとは対照的に、別インスタンスを作る `osmia clone` では元の環境の認証情報を引き継がない）。これにより、複製先を起動した瞬間に本番クラスタへ合流したり、未処理イベントの配信や Schedule 発火が暴発したり、複製先で本番トークン・本番 JWT が有効になったり、既存の `admin` が残っているために複製先用の `--admin-token` が無視されたりする事故を構造的に防ぐ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。複製先を認証有効で起動すると[最初の管理者](security.ja.md#最初の管理者)として新しい `admin` トークンが登録され、静止状態の間に [`osmia auth sync`](cli.ja.md#osmia-auth) でその環境の認証マニフェスト（`auth.toml`）を同期してから `RESUME BACKGROUND` を実行できる（`osmia restore` でバックアップを別環境へ一時復元した場合も、静止中に `osmia auth sync` を行えば `admin` 以外の本番トークンと発行元はその環境のマニフェストへ一括で置き換わる）。

## 消したデータが残る時間

消したデータが、ディスク、WAL、バックアップから消えるまでの上限を定める。上限は、消し方によって 2 つに分かれる。

| 消し方 | WAL のセグメント（高可用性構成では、Raft ログのセグメント） | データディレクトリのすべてのファイル | バックアップの送り先のすべてのファイル |
| --- | --- | --- | --- |
| 範囲の削除 | 1 時間 | 24 時間 | 保持の期間（`--backup-retention`）に、8 日を足した時間 |
| 単一行の削除と更新 | 1 時間 | 168 時間（7 日） | 保持の期間（`--backup-retention`）に、14 日を足した時間 |

* 範囲の削除の対象は、`DROP`、`TRUNCATE`、`PURGE TENANT [FORCE]`、`DROP OUTBOX`、[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) の配送完了済み送信 Outbox ペイロードおよび退役した受信重複排除記録、ならびに [領域の回収](schema-changes.ja.md#領域の回収)が挙げる DDL が消したデータである。消すものと、読み取りと配信から消える時点は、それぞれの文の節にある（[削除](schema-changes.ja.md#削除)、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。
* 単一行の削除と更新の対象は、テーブルの `DELETE` で消した行、`UPDATE`（`INSERT ... ON CONFLICT DO UPDATE` を含む）が書き換える前の値、および行の `TTL` で消した行である（[行の TTL](tables.ja.md#行の-ttl)）。KV Store のファイルと、Columnar Store の `.cpart` ファイル（[消したデータの物理回収](columnar-storage.ja.md#消したデータの物理回収)）の両方に当たる。専用の消去の文は要らない。
  * 理由：単一行の削除と更新は、範囲を持たない。1 行を消すたびにファイルを書き直さず、ファイルを 7 日に 1 回書き直して、その間に消えた古い版をまとめて除く。1 ノードあたり約 `2 TiB` のデータを 7 日で一巡する書き直しは、平均約 `6.9 MiB/s` であり、`125 MiB/s` のディスク（[上限の決め方](limits.ja.md#上限の決め方)）の約 5.5% に収まる。
* **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) の物理消去上限：** `DROP EVENT`・`DROP TASK`・`TRUNCATE EVENT`・`TRUNCATE TASK [FORCE]`・`PURGE TENANT [FORCE]`・および `EVENT` のセグメント一括解放が消したデータは「範囲の削除」（データディレクトリ 24 時間）に、`TASK` の単一行 `DELETE`・`UPDATE`・`DO UPDATE`・状態遷移・控えの解放・および `dead_max_age` / `settled_max_*` による単一行削除が消した古い版は「単一行の削除と更新」（データディレクトリ 168 時間）に従う。
* 上限を過ぎた後は、その場所のどのファイルも、消したデータのバイト列を持たない。
* 時間は、その文のエントリを適用した時点から数える。高可用性構成では、ノードごとに、そのノードが適用した時点から数える。送り先では、リーダーが適用した時点から数える。
* WAL の上限は、チェックポイントと、遅れたフォロワー／Learner 向けの保持時間上限（`min(4 GiB, 1 時間)`。[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)）で守る。DB は、前のチェックポイントの後にエントリを適用したら、WAL の上限の時間の中で、次のチェックポイントを取り、1 時間を超えたチェックポイント済みセグメントは遅れたピアがいても切り捨てる。
  * 理由：チェックポイントの費用は、KV Store の memtable のフラッシュで、小さい。上限を短くすると、小さなファイルが増える。高可用性構成では、止まっていたフォロワーに、ログの代わりにチェックポイントを送ることが増える。
* データディレクトリの上限は、範囲の削除のフラッシュと、ファイルの書き直しで守る（[範囲の削除](storage-engine.ja.md#範囲の削除)、[古い版の物理回収](storage-engine.ja.md#古い版の物理回収)、[消したデータの物理回収](columnar-storage.ja.md#消したデータの物理回収)、[順不同の `ACK` とセグメント回収](architecture.ja.md#順不同の-ack-とセグメント回収)、[パーティション横断の非同期 Outbox（`EMIT ASYNC INTO`）](architecture.ja.md#パーティション横断の非同期-outboxemit-async-into)）。消したデータを、残るデータと一緒に持つファイルは、消したデータを除いて書き直す。Stream と Queue の `.seg` セグメント（生存率 50% 以上の混在セグメントおよびローテーション後の旧末尾セグメントを含む）、KV Store（およびローカル `RefKV`）のデータファイルと値ファイル（一部削除された `outbox_payload` 時間バケットの範囲削除を含む）、ならびに Columnar Store の `.cpart` ファイルが、これに当たる。確定済みの消去に対するこれらの物理書き直しは、[`PAUSE BACKGROUND`](#バックグラウンドの静止と複製)（`background_paused = TRUE`）の間も [`DISK_FULL`](#ディスクの空きと書き込みの失敗) の間も止まらずに進む。
  * 理由：範囲の削除の 24 時間は、それより前のスナップショットを待つ時間（[スナップショットを保持できる時間](limits.ja.md#大きさと時間の上限)）と、書き直しの時間を含む。書き直しの費用は、書き直すファイルの大きさに比例し、消したデータの量によらない。`PURGE TENANT` は、そのテナントのデータを持つ、多くのファイルを書き直させる。24 時間にすれば、書き直しをまとめて行える。テナントを何度も消す使い方でも、1 つのファイルを書き直す回数は、消した回数ではなく、時間で決まる。
* 送り先の上限は、データディレクトリの上限の後に作るベースのチェックポイントで守る。そのチェックポイントは、消したデータを持たない。それより前のファイルは、そのチェックポイントの時刻から保持の期間がたつと、どの復元にも使わなくなり、消える（[バックアップと復元](#バックアップと復元)）。
  * [引き継ぎ](#引き継ぎ)の後も、同じ上限を守る。引き継ぎが切り捨てた範囲のファイルと、成立しなかった引き継ぎが送ったファイルも、この上限までに消える。
  * 理由：保持の期間の中の時点へ戻せるように、消す前の時点への復元に使うファイルは、消せない。8 日と 14 日は、それぞれのデータディレクトリの上限（24 時間、168 時間）に、ベースのチェックポイントを送る間隔の上限（156 時間。[バックアップと復元](#バックアップと復元)）と掃除の間隔・削除猶予（1 時間以上）を足して収まる長さである。
* 送り先から早く消すには、保持の期間を短くする。戻せる時刻の範囲も、同じだけ短くなる。
* エントリを適用せずに、その位置より後のチェックポイントから状態を作ったノードでは、状態を作った時点から数える。`osmia restore` で作った DB と、高可用性構成でリーダーからチェックポイントを受け取ったノードが、これに当たる。復元したデータディレクトリが送り先を[引き継いだ](#引き継ぎ)ときは、送り先の上限も、復元で状態を作った時点から数える。
  * 理由：チェックポイントは、それを作ったノードのファイルの写しなので、まだ消していないデータを持つことがある。
* 状態の照合の視点（[状態の照合](high-availability.ja.md#状態の照合)）を持つノードでは、視点を作った後に消したデータを、要約の計算を終えた時点から数える。
  * 理由：視点は、計算を終えるまで、視点の位置の状態を保つ。消したデータも、その状態の一部である。
* WAL とデータディレクトリの上限は、プロセスが正常なディスク（[想定するユースケース](limits.ja.md#上限の決め方)以上の書き込み速度 `125 MiB/s` を持ち、1 ノードあたりの物理データ量が約 `2 TiB` 以内（[上限の決め方](limits.ja.md#上限の決め方)）に収まり、書き込み・`fsync` のエラーや 60 秒超の停止を起こさないディスク。データ量が増える場合はノードを増やして水平分散する）の上で稼働している時間の約束である。上限は、プロセスが稼働していた時間の累計で数える。プロセスが止まっていた時間（ディスク障害や I/O タイムアウトによるプロセス停止を含む）は数えない（なお、`PAUSE BACKGROUND` で自律バックグラウンド処理を止めている間は行の `TTL` や Outbox 配送などの新たな消去エントリ自体は確定しないが、すでに確定済みの消去の物理回収はそのまま進む）。
  * 理由：止まっている間は、ファイルを消せない。
* サーバーが止まっている間、送り先に届かない間、および送り先の衝突・消失・別 DB 検知で送信と掃除が止まっている間は、送れていない WAL のセグメントがローカルに残り（[バックアップと復元](#バックアップと復元)）、送り先のファイルも消せない。WAL と送り先の上限は、その時間の分だけ延びる。送り先のファイル一覧に現れるのが遅れたファイルについても、その遅れの分だけ送り先の上限が延びる。
* データディレクトリの上限が延びた場合は、送り先の上限も、同じ時間だけ延びる。
* サーバーが止まっていた後と、OS の時計が狂った後は、送り先の上限と、`EMIT ASYNC INTO` の記録の上限が、さらに延びることがある（[時刻の限界](transactions.ja.md#時刻の限界)）。
* 次のものは、対象の外である。
  * `DELETE FROM dead_letters()` で個別に消した DLQ イベントと、`CANCEL` で取り消した時刻指定イベント。これらが消える時点は、決めない。
    * 理由：これらは、範囲を持たない。上限を設けるには、1 イベントを消すたびに、それを持つ Stream・Queue の `.seg` セグメント（セグメント全体が不要になった時点、または `Queue` の生存率 50% 未満コンパクションで回収される）を書き直すことになる。多くのイベントを、上限のある形で消すには、`TRUNCATE STREAM`、`TRUNCATE QUEUE`、`DROP CONSUMER`、`DROP QUEUE`、または `PURGE TENANT` を使う。
  * 期限を過ぎて消えた冪等キーの記録（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。ファイルから消える時点は、決めない。
    * 理由：記録は、利用者が書いたテーブルの行ではなく、DB がやり直しの判定のために持つものである。単一行の削除と更新の上限は、利用者が消したテーブルのデータに対する約束である。
  * 削除した列の値。その行を次に書くまで、行と、その大きな列の値のキーに残る（[領域の回収](schema-changes.ja.md#領域の回収)）。
  * ファイルを消した後に、ファイルシステムとディスクに残るブロック。DB は、ファイルの外のブロックを書き換えられない。
  * `--backup-url` を別の送り先へ切り替えた後の、前の送り先に残っているファイルと、使い直した送り先に前のバックアップが残したファイル（どちらも運用者が削除する。[バックアップと復元](#バックアップと復元)）。

## バージョンとアップグレード

### バージョンの付け方

* バージョンは SemVer 形式の `MAJOR.MINOR.PATCH`（例：`0.1.0`、`1.0.0`、`1.1.0`、`1.1.1`）とする。各要素は先頭に余分な `0` を付けない `0` 以上の整数である。Git のタグと Go モジュールの版には、先頭に `v` を付ける（例：`v1.1.0`）。
* 安定版より前のリリースは `MAJOR` を `0`（`0.1.0` から始める）、安定版以降は `MAJOR` を `1`（`1.0.0` から始める）とする。安定版以降は互換性を保つ追加だけを行うため、`MAJOR` は `1` のままとする（[互換性](#互換性)）。
* サポートするのは最新のリリースだけとし、過去のリリースへ修正を戻す保守系統は持たない。機能の追加やディスクフォーマットの変更を含むリリースは `MINOR` を `1` 増やして `PATCH` を `0` に戻し、最新の系列に対する不具合の修正だけのリリースは `PATCH` を `1` 増やす。
* gRPC のパッケージ名の `v1` は、製品の番号ではなく API の版である。
* リリースのビルド（配布用のビルドと、リリースの版を指定した `go install` によるビルド）は、そのリリースのバージョンを返す。それ以外のビルドは、バージョン `0.0.0` と、機能レベル `0` を返す。

### アップグレード

* 手順は、バイナリを差し替えて再起動するだけとする。単一ノードで止まるのは再起動の数秒で、公式 SDK は `UNAVAILABLE` を受けたら自動でやり直す（[エラー](api.ja.md#エラー)）。
* 過去のすべてのリリースから最新のリリースへ直接アップグレードできることを目指す。データ移行の手順は残し、自動でつなげて実行する。過去リリースのデータから移行できることを検証する。
* ディスク上のフォーマットを変えないリリースは、古いバイナリへ自由に戻せる。
* フォーマットを変えるリリースは、起動後しばらくは古いフォーマットで書き続ける（互換モード / compatibility mode）。この間は古いバイナリへ戻せる。`osmia finalize` を実行するか、次にフォーマットを変えるリリースへ上げたときに、新しいフォーマットへ切り替わる。`osmia finalize` は、稼働中のサーバーに対して `ALTER CLUSTER FINALIZE UPGRADE` を実行する（[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)）。
* 新しいフォーマットを前提にした機能は、finalize するまで使えない。使おうとした場合は、finalize が必要であることをエラー（`INVALID_STATE`）で伝える。互換モードの間に新しいフォーマットで書いてしまい、古いバイナリへ戻せなくなるのを防ぐためである。
* 戻せるのは、直前のフォーマットを扱えるリリースまでとする。古いリリースから一気に上げた場合、途中のフォーマットへの切り替えは自動で済ませる。
* フォーマットの切り替えと、データの移行は、リーダーが作るエントリで行う。どちらも Journal を通して、すべてのノードに同じ位置で届く（[責務と、その境界](architecture.ja.md#責務とその境界)）。各ノードが自分でデータを書き換えると、書き換える位置と結果が、ノードによって違いうるためである（[不変条件](architecture.ja.md#不変条件)の OP-3）。単一ノード構成でも、同じ形で行う。
  * フォーマットの切り替えは、finalize のエントリで行う。新しいフォーマットは、そのエントリの位置から始まる。`osmia finalize` のときも、途中のフォーマットへ自動で切り替えるときも、同じである。
  * 前からあるデータを新しいフォーマットへ書き換える移行は、finalize のエントリの後に、リーダーが移行のエントリを作って行う。移行のエントリは、[トランザクションの書き込みの上限](limits.ja.md#大きさと時間の上限)に収まる塊に分ける。塊ごとに、トランザクションと同じくコミットの検証を通してから、Journal へ渡す。移行と並行に書いた値を、古い値で上書きしないためである。
  * 移行の間も、読み書きは止めない。finalize は、移行のエントリがすべて確定したときに終わる。
  * どのフォーマットに切り替えたかと、移行がどこまで進んだかは、状態の一部である。KV Store の `cluster_state` のキーに持つ（[キーの種類](architecture.ja.md#キーの種類)）。そのため、チェックポイントと状態の要約に入り（[バックアップ・復旧・チェックポイント統一](architecture.ja.md#バックアップ復旧チェックポイント統一)）、WAL から再生される。
    * 理由：finalize の後に、書くフォーマットがノードによって違うと、同じ WAL から違う状態ができ、OP-3 を破る。Journal が 1 つの `LSN` に並べる状態に置くと、すべてのノードが、同じ位置で切り替わる。
  * これとは別に、ディスクにあるファイルのバイト列がどのフォーマットかは、ノードごとの事実である。WAL のセグメントと、KV Store のマニフェストは、それぞれ、自分のフォーマットの版を、先頭の決まった位置に持つ。ノードは、各ファイルを、その版で読む。
    * 理由：扱えるより新しいフォーマットのデータディレクトリでは、起動しない（下の古いバイナリの規則）。この検査は、ストレージエンジンがマニフェストの他の部分を読む前に行う（[起動とクラッシュ](storage-engine.ja.md#起動とクラッシュ)）。KV Store のマニフェストは、永続した状態の根なので、その版が、状態のフォーマットを表す（[責務と、その境界](architecture.ja.md#責務とその境界)）。
  * WAL のエントリのフォーマットは、ログの中の位置で決まる。finalize のエントリより後のエントリは、すべて新しいフォーマットである。フォーマットは、エントリを追記するときに決まる。確定や適用のときには決まらない。
    * 理由：WAL は、State Machine が適用する前に、エントリを追記する。適用で境目を決めると、境目が、ノードごとの適用の速さで変わる。ログの中の位置で決めると、同じログを持つノードは、同じ境目を持つ（[不変条件](architecture.ja.md#不変条件)の OP-3）。
  * Multi-Raft 構成では、`ALTER CLUSTER FINALIZE UPGRADE` が Meta Shard で目標フォーマットを確定すると、各データシャードのリーダーが自シャードの Raft ログへ finalize エントリと移行エントリを順に流す。全シャード（Meta Shard と全データシャード）の移行エントリが確定した時点でインスタンス全体の finalize が完了する。すでに現在のバイナリが扱うフォーマットまで finalize が完了している場合、または前回の `FINALIZE UPGRADE` が Meta Shard で目標フォーマットを確定した後に通信断等で応答を失っていた場合は、全シャードの移行エントリ完了を確認したうえで `changed = false` で成功を返す。
  * ノード共有 CommitLog には複数シャードのエントリが混在するため、フォーマットの版は CommitLog セグメント全体ではなくレコード（シャードエントリ）単位で保持する。各シャードの Raft ログ内では、finalize のエントリより後のエントリがすべて新しいフォーマットになる。
  * リーダーは、自シャードの finalize エントリより後に提案するエントリを新しいフォーマットで作る。確定していない末尾が切り詰められて finalize エントリが取り消された場合は、その後に追記するエントリは古いフォーマットに戻る。
  * ノードは、新しく作るマニフェストを、`cluster_state` のフォーマットで書く。ファイルのヘッダの版と `cluster_state` が違う場合は、次のとおりである。
    * ヘッダの版が古い場合は、finalize の前に書いたファイルである。ノードは、そのファイルを、ヘッダの版で読み続ける。古いフォーマットの WAL のセグメントは、チェックポイントの後に消すことで、なくなる。古いフォーマットのマニフェストは、次のステップで書き直すことで、なくなる。
    * チェックポイントから始めるノードと、復元するノードは、チェックポイントの `cluster_state` のフォーマットで、ファイルを書く。finalize の前のチェックポイントでは、古いフォーマットである。それより新しいフォーマットのファイルは、受け取った状態の一部ではないので、残さない。そのため、finalize のエントリより前の時点へ復元したデータディレクトリでは、古いバイナリも起動できる。
  * チェックポイントから始めるノードは、チェックポイントにあるフォーマットと移行の進み具合から、続きのエントリを適用する。互換モードの間のチェックポイントは古いフォーマットで書くので、古いバイナリのノードも受け取れる。
  * 復元は、finalize と移行のエントリを、WAL のその位置で再生する。finalize のエントリより前の時点へ復元すると、古いフォーマットの DB になる。
  * finalize のエントリが切り替えるフォーマットを扱えないバイナリは、そのエントリを適用しない。そのエントリを持つデータディレクトリでは、エントリが確定する前でも、起動しない。そのため、古いバイナリへ戻せるのは、`osmia finalize` を実行する前までである。
    * 理由：finalize のエントリと、その後の新しいフォーマットのセグメントは、エントリが確定する前から、ディスクにある。`osmia finalize` が結果を返す前に、エントリが追記されていることもある。
* フォーマットを変えるリリース自体を減らすため、WAL・チェックポイント・KV の符号化は、後から項目を足しても古いバイナリが読み飛ばせる前方互換な形式とする。項目追加程度の変更ではフォーマットの切り替えも finalize も要らない。
* 古いバイナリが読み飛ばしてよいのは、State Machine が書く状態を変えず、かつ**既存または新規データの読み取り・復号・フィルタ・権限判定の意味も変えない**項目だけである。書く状態を変える項目（新しい種類の効果など）だけでなく、読み取り側の解釈や権限検査を変えるカタログ項目・ログ項目・ストレージメタデータを足すこともフォーマットの変更として扱い、`ALTER CLUSTER FINALIZE UPGRADE`（`osmia finalize`）が確定するまでは書き込まず有効化もしない。互換モードで新旧バイナリが混在している間に、同じ WAL やカタログからバイナリの版によって異なる状態・読み取り結果・権限判定が生じるのを防ぐためである（[不変条件](architecture.ja.md#不変条件)の OP-3）。
* 古いバイナリは、知らない種類の効果を読んだ場合、データの破損として止まる（[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)）。扱えるより新しいフォーマットのデータディレクトリでは、起動しない。
* 現在のフォーマット、finalize の状態、戻せるリリースは `system.server`（[`system.server`](system-views.ja.md#systemserver)）と `osmia status` で確認できる。
* `osmia upgrade-check` で、新しいバイナリで移行できるかをデータを変えずに事前に確かめられる。
* 使える機能のレベルはインスタンス全体で 1 つとする。Meta Shard が目標フォーマットと機能レベルを一元管理し、全シャードで移行が完了した時点で切り替えるため、オブジェクトごとに別バージョンは持たない。キーの符号化の版は、これとは別に、テーブル、索引、ユニーク制約ごとに持つ（[キーの符号化の版](architecture.ja.md#キーの符号化の版)）。
* クライアントは `GetServerInfo` でサーバーのバージョンと機能レベルを取得できる。公式 SDK は接続時にこれを取得し、サーバーが対応していない機能が呼ばれた場合は送信前にエラーを返す。互換モードの間は古いレベルを返すため、finalize 前のサーバーで新しい機能を使ってしまうことはない。

### 組み込みのデータ

* タイムゾーンの規則と Unicode のデータは、バイナリに含めたものを使う。OS のものは使わない。同じバイナリは、どのマシンでも同じ結果を返す。
* それぞれの版は、`system.server` で確認できる（[`system.server`](system-views.ja.md#systemserver)）。
* 版が変わるのは、リリースのときだけである。変わる場合は、リリースノートに書く。
* 版が変わっても、保存済みの生成列の値は再計算せず、既存の行を `CHECK` 制約で検証し直すこともしない。新しく書く行は、新しい版で計算する。テーブルの既存の行をそろえる場合は、生成列を削除して追加し直す。
* これらのデータを使う関数は、生成列と `CHECK` 制約に書ける。

### 互換性

* 安定版（`1.0.0`）から次の約束を適用する。それより前（`0.x.y`）は変わることがある。ただし、ディスク上のデータの自動移行は最初のリリースから守る。
* 約束するのは、プログラムや運用の仕組みが読み書きするものである。人が読むためだけのものは、約束しない。
* 約束の対象は、次の表のとおりである。表にないものは、変わることがある。

| 対象 | 約束するもの | 約束しないもの |
| --- | --- | --- |
| gRPC API と HTTP/JSON | `v1` の中では、追加だけを行う。古い SDK は、新しいサーバーでもそのまま動く。破壊的変更が必要になった場合は `v2` パッケージを新しく作り、`v1` も残す | — |
| エラー | `reason`、gRPC コードとの対応、`metadata` の項目（[エラー](api.ja.md#エラー)） | `message` の文面 |
| SQL | 文法と振る舞い。設定項目の名前と既定値を含む。振る舞いを変えたい場合は、既存のものを残し、新しい構文や関数を足す | — |
| システムビュー | ビューの名前、列の名前、型、意味 | 列の並び順。概算と書いた値の精度 |
| CLI | サブコマンド、フラグ、環境変数、終了コード、`--format json` の出力（[`osmia query check --format json`](cli.ja.md#osmia-query-check) が出力する正規 JSON IR を含む）、過去のリリースの `osmia export` が出力したデータを新しいリリースの `osmia import` で読み込めること（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import)）、スキーマの宣言に書ける文、マイグレーションのファイルの名前の規則、版の一覧の形（[マイグレーション](migrations.ja.md)）、認証マニフェスト `auth.toml` の形、クエリマニフェスト `queries.toml` の形 | `--format table` の出力。`osmia export` の行の内部表現。確認と進み具合の表示。`osmia fmt` の整形結果の空白・改行・大文字と小文字の形。`osmia sql` の対話モードの見た目・キー操作・履歴ファイルの内部形式。`osmia ui` の画面の見た目とブラウザ向けの HTTP パス |
| サーバーの設定 | フラグ、環境変数、設定ファイルの項目の、名前、意味、既定値。終了コード（[終了コード](errors-and-logs.ja.md#終了コード)） | — |
| HTTP のエンドポイント | `/metrics`、`/healthz`、`/readyz` のパスと、ステータスコードの意味 | — |
| 監視指標 | 指標の名前、種類、単位、ラベル（[監視指標](#監視指標)） | ストレージエンジン内部構造に依存する指標（`osmia_storage_*`・`osmia_columnar_*` の内部詳細指標） |
| ログ | 行の形、`event` の名前、`info` 以上の行のフィールド（[ログ](errors-and-logs.ja.md#ログ)） | `message` の文面。`debug` の行 |
| バックアップ | 過去のリリースが作ったバックアップは、新しいリリースで復元できる | 送り先の中の、ファイルの構成 |
| ディスク上のデータ | 過去のすべてのリリースから、起動時に自動で移行する（[アップグレード](#アップグレード)） | データディレクトリの中の、ファイルの構成 |
| SDK 仕様バンドル（`osmia-spec.json`・`spec/sdk-contract/`） | 同じバンドルに含まれる `contract.proto` で `spec/sdk-contract/` を解釈でき、既存のフィールドやステップの意味を変えるときは `schema_version` を上げる（[テスト支援](sdk.ja.md#テスト支援)） | — |

* 「追加だけを行う」とは、意味の変更、名前の変更、削除をしないことである。足すことがあるのは、メッセージの項目、`reason`、文、関数、ビュー、列、列が取る値、フラグ、指標、ログの `event` とフィールドである。
* 利用者のプログラムは、知らない項目と値を受け取っても動くように書く。公式 SDK は、そのように作る。
* やむを得ず互換性を保てない場合（直接アップグレードできず途中のリリースを経由する必要がある場合を含む）は、リリースノートとアップグレードガイドに影響と移行手順を明記する。

## 開発とテスト

* **軽量な起動と破棄：** `--in-memory` や一時ディレクトリ指定で短時間に起動・破棄でき、結合テストで実 DB をそのまま動かせる。稼働中の開発サーバーやステージング環境から定義・マイグレーションの記録・テーブルの行を写して始めるには、[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import) を使う。
* **`--in-memory` の振る舞い：** DB のデータを一切永続化せず、`fsync` も行わず、プロセス終了でデータは消える。起動時に永続化しないことをログで警告する。`--backup-url` との組み合わせはエラーとする。`--raft-listen` との組み合わせも、エラーとする。永続化しないノードは、再起動のたびに、Raft が前提にする記録を失うためである。それ以外の振る舞いは通常起動と同一とする。
  * 例外として、`--in-memory` でも、`admin` のトークンのファイルは書く。書く条件は、[最初の管理者](security.ja.md#最初の管理者)にある。
* **仮想時計とテスト支援：** テスト専用の gRPC サービス `osmia.v1.TestService`（[テスト用サービス](api.ja.md#テスト用サービス)）で、仮想時計を進め、止め、読める。時刻指定イベントや `ack_wait` の期限切れを実時間を待たずに検証できる。仮想時計の操作は `--in-memory` で起動したインスタンスでのみ許可し、通常起動のサーバーでは拒否する（`INVALID_STATE`）。
  * 仮想時計の時刻は、起動した時点では、OS の時計と同じである。止めるまでは、OS の時計に、進めた分を足した時刻である。実時間とともに進む。
  * 仮想時計は、進めることだけができる。戻す操作と、時刻を指定して合わせる操作は、持たない。
  * `AdvanceClock` は、進めた後の時刻までに起きるはずの、時間駆動の遷移（[責務と、その境界](architecture.ja.md#責務とその境界)）を確定してから、応答を返す。時刻指定のイベントが見えるようになること、`ack_wait` の期限切れ、Schedule の自動発火が、これに当たる。ワーカーへの配信は、その後に行われる。
  * `FreezeClock` は、仮想時計を、その時点の時刻で止める。止めた時刻までに起きるはずの時間駆動の遷移を確定してから、応答を返す。止めている間は、実時間が過ぎても、仮想時計は進まず、時間駆動の遷移も起きない。止めている間に仮想時計を進めるのは `AdvanceClock` だけであり、進めた後も止まったままである。止まっている仮想時計への `FreezeClock` は、何も変えない。テストの準備や送信にかかる実時間と、デバッガでの一時停止が、暦や期限の境目をまたがないようにするためである。
  * `UnfreezeClock` は、止めた仮想時計を、止まっている時刻から、実時間とともに進め直す。止めていた間の実時間は、足さない。動いている仮想時計への `UnfreezeClock` は、何も変えない。
  * `GetClock` は、仮想時計の時刻と、止まっているかどうかを返す。仮想時計を動かさず、時間駆動の遷移も起こさない。
  * 境目の時刻にちょうど合わせるには、止めた仮想時計の時刻から目標の時刻までの差を、`AdvanceClock` に渡す。時刻を指定して合わせる操作を持たないのは、サーバーが起動した時点の時刻でエントリをコミットするためである。固定の日時を書いたテストは、その日時を過ぎると、仮想時計を戻せずに失敗するようになる。
* **境界注入ルール：** `--in-memory` で起動したインスタンスの `TestService` で、`AddBoundaryRule`、`RemoveBoundaryRule`、`ListBoundaryRules`、`ClearBoundaryRules` により、Layer 1 の `TX_CONFLICT`、`COMMIT_RESULT_UNKNOWN`（`BEFORE_COMMIT` / `AFTER_COMMIT`）、および `(target, tenant)` 単位の `Extend` 拒否（`LEADER_UNAVAILABLE`）を決定論的に注入できる（[テスト用サービス](api.ja.md#テスト用サービス)）。`FreezeClock` と `AdvanceClock` を組み合わせると、実時間を待たずに `ack_wait` や `VISIBLE AFTER` の期限切れを再現できる。登録済みルール数（使い切ったルールを含む）を示すゲージ `osmia_test_boundary_rules` は `--in-memory` 起動時のみ登録・出力し、通常起動では出力しない。
* **代役サーバー（`osmia-sdk-testserver`）：** トランスポート切断や未知フィールドなどのワイヤレベルの境界応答を台本どおりに返す単体バイナリである。契約は[テスト支援](sdk.ja.md#テスト支援)にある。
