# 高可用性と水平スケール構成（Tenant-Sharded Multi-Raft）

OsmiaDB は、単一ノード起動でも複数ノードのクラスタ構成でも、**Tenant-Sharded Multi-Raft** 構造で動く。クラスタは 1 つの **Meta Shard**、1 つの **Global Shard**、および複数の **Tenant Shard** からなり、合意ドメインとシャード種別を 1 対 1 に揃えつつ、テナント単位のシャード分割によって 2 相コミット（2PC）なしで書き込み・同時実行数・容量を水平にスケールさせる（[責務と、その境界](architecture.ja.md#責務とその境界)）。データを保持する Global Shard と Tenant Shard の総称としてのみ「データシャード」と呼ぶ。

## シャードとテナント配置

| 概念名 | `system.shards.shard_kind` | `shard_id` | 役割と対応するトランザクション入口 |
| --- | --- | --- | --- |
| **Meta Shard** | `'META'` | `'meta'` | カタログ（スキーマ定義・ロール・権限・トークン・発行元・マイグレーション台帳・バックグラウンド静止状態・データシャード別テーブル枠リース）、`ShardMap`、DDL ジョブ・全テナント横断 DML ジョブ・マイグレーション親ジョブの管理。`ExecuteCatalogTx`（`BEGIN CATALOG` / `[[catalog_tx]]`）、`ApplyMigration`、`START JOB ALTER TABLE` / `START JOB CROSS TENANT` の `StartJob`、および非テナント `ControlJob` |
| **Global Shard** | `'GLOBAL'` | `'global'` | すべての非テナントデータ（`GLOBAL` 表・`SHARED` 表・グローバル Stream・グローバル Queue・`Schedule`（発火状態、未決着のティック、DLQ）・非テナント DML ジョブ・マイグレーションの Global 適用記録と `migration_fence`）を単一 Raft グループ（3 または 5 レプリカ＋任意の手動 Learner）で合意・永続化する。`tenant` 省略の `ExecuteTx` / `Transaction`（`BEGIN [READ ONLY]`）、非テナント DML の `StartJob` / `ControlJob`、グローバル対象の `Consume` / `Extend`、ならびに通常 `Query` および `Watch` |
| **Tenant Shard** | `'TENANT'` | `'shard_1'`, `'shard_2'`, ... | 仮想バケット区間またはピン留めテナントのデータ（`TENANT` 表・`TENANT` Stream・`TENANT` Queue・単一テナント DML ジョブ）。`tenant` 指定の `ExecuteTx` / `Transaction`（`BEGIN [READ ONLY] FOR TENANT`）、単一テナント DML の `StartJob` / `ControlJob`、単一テナント `Consume` / `Extend`、ならびに単一テナント `Query` および `Watch`（横断読取は `CROSS TENANT [EXCLUDING FENCED] <query>`） |

* **`SHARED` テーブルの全ノード軽量投影（`RefKV`）：** Global Shard は全ノードへの Raft Learner 複製を行わず、確定したエントリのうち `SHARED` テーブルの差分連鎖（`prev_ref_lsn -> last_ref_lsn`）だけをクラスタ内の全ノード上の軽量参照ミラー（`RefKV` ＋ 専用 `RefCommitHistory`）へ投影する（[`SHARED` テーブルの参照投影（`RefKV`）](architecture.ja.md#shared-テーブルの参照投影refkv)）。これにより、50 ノード環境でも非公開 `GLOBAL` テーブルやグローバル Stream・Queue の書き込み・WAL を 3〜5 台の Global Shard レプリカに閉じ込めたまま、外側 API にシャード分離を一切漏らさず、Global Shard 内での `SHARED` 更新・`GLOBAL` 台帳更新・同期 `EMIT INTO` の単一トランザクション原子性と、全 Tenant Shard からの 2PC なしローカル `SHARED` 参照を両立する。
* **各データシャードの構成：** Global Shard と各 Tenant Shard は、それぞれ独立した Adjudicator、Raft ログ、State Machine、KV Store、Stream Store、Columnar Store を持つ。1 つのテナントの Table、Stream、Queue は必ず同一の Tenant Shard に同居する。
* **テナントから Tenant Shard への写像：**
  1. **専用ピン留め（Pinned Tenants）：** 明示的に専用シャードへ割り当てたテナント `(tenant_type_id, canonical_id)`（大口テナントの負荷隔離など）は、その `shard_id` に固定する。
  2. **仮想バケット（Virtual Buckets）：** ピン留めされていないテナントは、テナント型の内部 ID と正規形式のテナント ID の組に対する決定論的ハッシュ（`hash(tenant_type_id, canonical_id) mod 1024`）で 0〜1023 の仮想バケットに写像し、各 Tenant Shard が重ならない連続区間 `[start, end)` を担当する。同じテナント型かつ同じテナント ID のテーブル行と Stream・Queue イベントは、すべて同じ仮想バケット（または同じピン留めシャード）に同居する。
* **単一ノード構成でも同じシャード抽象：** 単一ノード起動時も、1 プロセス内に `'meta'`、`'global'`、および複数（既定 8 個：`'shard_1'`〜`'shard_8'`）の Tenant Shard を同居させて動かす。ノード内の複数シャードの WAL 追記は、ノード共有の CommitLog（グループコミット＋単一 `fsync`）に束ねるため、1 台構成でも物理 I/O はシーケンシャル 1 本に保たれる。後からノードを追加すると、シャードのリーダーを分散するだけで即座に書き込みが水平スケールする。

## 耐えられる障害

* 各シャード（Meta Shard、Global Shard、および各 Tenant Shard）は、3 台または 5 台のノードに投票レプリカを配置する。
* コミットの成功は、そのシャードの過半数のレプリカがその変更を永続化してから返す。
* シャードごとに過半数のレプリカが動いていれば、そのシャードの書き込みと読み取りを続ける。3 レプリカ構成は 1 台、5 レプリカ構成は 2 台までの停止に耐える。
* コミットに成功した変更は、そのシャードの過半数のレプリカのデータが残る限り、失われない。

## 起動と通信

```sh
osmia \
  --node-id node1 \
  --listen 10.0.0.11:7600 \
  --raft-listen 10.0.0.11:7601 \
  --raft-peers node1=10.0.0.11:7601,node2=10.0.0.12:7601,node3=10.0.0.13:7601 \
  --tls-cert /etc/osmia/node.crt \
  --tls-key /etc/osmia/node.key \
  --raft-ca /etc/osmia/ca.crt
```

* 各ノードは、`--node-id`、`--raft-listen`、`--raft-peers` を指定して起動する。`--raft-peers` は初回のクラスタ形成時にだけ使い、起動後は Meta Shard に永続化されたメンバー構成と `ShardMap` を正とする。
* 起動したノードの動きは、データの有無とフラグで決まる。

| データ | `--raft-listen` | `--raft-peers` | 動き |
| --- | --- | --- | --- |
| ある | あり | — | 保存されているメンバー構成と `ShardMap` に従う。単一ノード構成で使っていたデータは、1 台のクラスタとして扱う |
| 空 | あり | あり | その一覧で、新しいクラスタを作る |
| 空 | あり | なし | クラスタに足されるのを待つ。足されるまで、クライアントのリクエストには `LEADER_UNAVAILABLE` を返す |
| — | なし | — | 単一ノード構成として動く。データが高可用性構成のものである場合は、起動しない |

* ノード間通信（`--raft-listen`）は、クライアント向けの `--listen` とは別ポートに分ける（例：クライアント `7600`、ノード間 `7601`）。単一ノード構成では開かない。各フラグに書けるアドレスの形式は[起動と設定](operations.ja.md#起動と設定)に従う。
* `--raft-listen` を指定するときは、`--node-id` も指定しなければならない。`--raft-listen` を指定せずに `--node-id`、`--raft-advertise`、`--raft-peers`、`--raft-ca` のいずれかを指定した場合は、起動しない（終了コード `3`）。
* データが空で `--raft-peers` を指定する場合、`--raft-peers` には重複のないノード ID の一覧を含め、自分の `--node-id` が自分の告知アドレス（`--raft-advertise`、省略時は `--raft-listen`）と同じ値で含まれていなければならない。満たさない場合は、起動しない（終了コード `3`）。
* データが空で `--raft-peers` を指定して起動したノードがクラスタを形成する前に、`--raft-peers` の他のノードからすでに形成済みのクラスタ（確定した DB の ID を持つノード）の応答を受けた場合は、新しいクラスタを作らずに起動しない（終了コード `3`）。ディスクを失って空になったノードが `--raft-peers` を残したまま再起動したときに、別クラスタの形成を試み続けるのを防ぐためである。`--backup-url` をあわせて指定している場合は、[バックアップと復元](operations.ja.md#バックアップと復元)の送り先の検査にも従う。
* 形成済みのクラスタは、構成に入っている `--node-id` であっても、データディレクトリが空のノード（そのクラスタの DB の ID と参加時のメンバー記録を持たないノード）からのレプリカとしての通信を断る。ディスクを失ったノードが同じ `--node-id` で空のデータディレクトリから起動しても、Raft が前提にする永続記録を失ったまま投票やログ複製に加わることはない（復旧の手順は[止まり続けるときの復旧](errors-and-logs.ja.md#止まり続けるときの復旧)のデータの破損と同じである）。
* ノードが他のノードへ伝え、Meta Shard（[`system.cluster`](system-views.ja.md#systemcluster) の `raft_address`）に記録するアドレスは、名前解決後の IP アドレスではなく告知アドレスの `<host>:<port>` 文字列そのものとする。ノード間の接続と再接続のたびに名前解決を行うため、コンテナや仮想マシンの再作成で IP アドレスが変わっても同じ DNS 名のまま再接続できる。
* ノード間通信では、既定で `--tls-cert`、`--tls-key`、`--raft-ca` による mTLS を必須とし、接続先の `<host>`（DNS 名の場合は証明書の DNS SAN、IP アドレスの場合は IP SAN）に対して相手の証明書を検証する。`--insecure` を明示したときだけ平文を許す（[既定の状態](security.ja.md#既定の状態)）。
* 高可用性構成は、`--in-memory` とは、組み合わせられない（[開発とテスト](operations.ja.md#開発とテスト)）。

## クライアントからの接続

* すべてのデータトランザクション、`StartJob`、`ControlJob`、`SubscribeInit`（`Consume`）、`Extend`、`Query`、および `Watch` のリクエストは、`tenant` フィールドを持つ（[API](api.ja.md#grpc-サービス定義)）。
* **透過プロキシ（全クライアント共通）：** 公式 SDK、CLI、HTTP/JSON クライアント、ロードバランサ経由の接続のいずれも、クラスタの任意のノードへ接続できる。リクエストを受け取ったノード（入口ノード）の API / Router 層が、最新の `ShardMap` を引いて担当シャードへ内部転送して応答する（自分が担当シャードのリーダーであればローカルで処理する）。
  * カタログ変更・認証と権限（専用の `ExecuteCatalogTx` RPC）、マイグレーション適用・ベースライン記録・連続ドライラン検証（専用の単一 RPC `ApplyMigration`）、先頭トークンが `START JOB ALTER TABLE` または `START JOB CROSS TENANT` である `StartJob`（`tenant` 指定時は `INVALID_REQUEST`）、およびクラスタ制御・バックグラウンド静止（`PAUSE / RESUME BACKGROUND`）・Outbox 一時停止（`PAUSE / RESUME OUTBOX`）・Consumer／Queue／Schedule の一時停止の `Control` 文は、Meta Shard のリーダーへ転送する（`DROP OUTBOX` は `FROM` では送信元の Tenant Shard または Global Shard へ転送し、`TO` では削除を始める前に `ShardMap` の `epoch` を記録して全データシャードのリーダー到達性を確認してから並列に送り、完了前に `epoch` が変化していれば新シャード分も確認したうえで件数を合算し、一部シャードで削除確定後に通信異常が起きた場合はやり直し可能な `LEADER_UNAVAILABLE` ではなく `COMMIT_RESULT_UNKNOWN` を返す。また `tenant` を省略した `ControlJob` は Meta Shard と Global Shard の非テナント領域だけで完結し、Tenant Shard へのファンアウトは行わない）。
  * テナント ID を指定したデータトランザクション（`ExecuteTx` / `Transaction`）、単一テナント DML の `StartJob`（`CROSS TENANT` のない `START JOB { UPDATE | DELETE | INSERT }`）、`tenant` を指定した `ControlJob`、単一テナント `Consume`（`SubscribeInit.tenant` 指定）、`Extend`、`Query`、および `Watch` は、担当 Tenant Shard へ転送する（書き込みトランザクション、`StartJob`、`ControlJob`、`Consume`、および `Extend` はリーダー、読み取り専用 `Query`・`Watch`・`read_only = true` の読み取り専用 `ExecuteTx` / `Transaction` はサーバーが自動で最適なレプリカへ振り分ける）。
  * テナント ID を指定しない書き込みデータトランザクション（`ExecuteTxRequest.read_only = false` の `ExecuteTx` および `BeginTx.read_only = false` の `Transaction`）、非テナント DML の `StartJob`（`CROSS TENANT` のない `START JOB { UPDATE | DELETE | INSERT }`）、および `Extend` は、カタログや `receipt` の中身を覗き見することなく常に **Global Shard** のリーダーへ転送する。テナント ID を指定しない `Watch` および `read_only = true` の読み取り専用 `ExecuteTx` / `Transaction` は Global Shard の最適なレプリカへ振り分け、テナント ID を指定しない通常の `Query`（`CROSS TENANT` のない `Query`）は、非テナントユーザーデータおよび Global Shard 上のモード ② システムビュー（`system.auto_increments`・`system.schedule_stats`）を読む場合は Global Shard の最適なレプリカへ振り分け、Meta Shard のカタログ定義ビューやクラスタ全体稼働ビュー（`system.*_stats`・`system.node_metrics`・`system.queries`・`system.watches` など）を読む場合は入口ノードが対象シャードまたは対象ノード群から集約して返す（[システムビュー](system-views.ja.md)）。
  * `CROSS TENANT [EXCLUDING FENCED] <query>` の横断 `Query` と、`SubscribeInit.tenant` を省略した全テナント共通 `Consume`（`TENANT` Consumer および `TENANT` Queue）は、入口ノードが対象となる全 Tenant Shard（横断対応の `system.*` ビューで非テナント領域の行も含むものは Global Shard および Meta Shard も）へ内部リクエストを発行して束ねる（グローバル Consumer・グローバル Queue の `Consume` は Global Shard のリーダーへ転送する。[読み取りの一貫性](#読み取りの一貫性)）。
* 内部転送の途中でリーダー交代やシャードの移動・分割により転送先から拒否された場合、リクエストが未実行であることが確実であれば、入口ノードが最新の `ShardMap` とリーダー情報を取り直して内部でやり直す。リーダーが不在のとき、または転送先が定まらないときは、クライアントへ `LEADER_UNAVAILABLE` を返す。
* 入口ノード自身が停止した場合や、ロードバランサの振り分け先が変わった場合は、クライアント（公式 SDK）が接続先へ再接続して自動でやり直す。
* ロードバランサの振り分けと生存確認には `/readyz` を使う（[エンドポイントと認証](operations.ja.md#エンドポイントと認証)）。

## リーダーが替わるとき

* あるシャードのリーダーが止まると、そのシャードの残りのレプリカが新しいリーダーを選ぶ。選び終えるまで、そのシャード宛てのリクエストは `LEADER_UNAVAILABLE` で失敗し、公式 SDK は自動でやり直す。他のシャードの処理は止まらない。
* リーダーが替わったシャードで進行中だった対話型トランザクションはアボートする。コミットを送った後だった場合は `COMMIT_RESULT_UNKNOWN` になり、公式 SDK は冪等キーで結果を確かめてからやり直す（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。
* 確定しなかったエントリの扱いと、新しいリーダーがコミットの検証と読み取りを始める位置は、シャードごとに[責務と、その境界](architecture.ja.md#責務とその境界)に従う。
* 該当シャードを購読している `Consume` ストリームは切れる。ワーカーはつなぎ直す。担当シャード・Meta Shard（カタログ・権限同期）・または `SHARED` テーブル参照時の Global Shard のリーダーとの疎通を選挙タイムアウトを超えて失ったレプリカ上の待機中 `Watch` ストリームも `LEADER_UNAVAILABLE` で切れ、クライアントは最新の `watermark` を `after_watermark` に添えて健全なレプリカへつなぎ直す（レプリカが正常なクォーラム疎通を保ったまま新しいリーダーへ切り替わった場合は、適用ストリームが連続するため待機中の `Watch` は切れずに継続できる）。
* 配信中のイベントおよびまだ見えていないイベントの `receipt` は、リーダーが替わっても有効なままである。`visible_at` も引き継ぐ。配信中のイベントの `ack_wait` は、新しいリーダーが、はじめから数え直す。
* バックグラウンドのジョブは、新しいリーダーで続く（[ジョブ](jobs.ja.md)）。
* 順序を決める論理時刻は、シャードのリーダーが替わっても戻らない。コミット時刻は、新しいリーダーの OS の時計の時刻である（[時刻](transactions.ja.md#時刻)）。

## 読み取りの一貫性

* **書き込みトランザクションの読み取り：** 担当シャードのリーダーが、自分がまだリーダーであることを確かめてから答える。
* **読み取り専用 `Query`・`Watch`・読み取り専用トランザクション（フォロワー／Read-only Learner 実行）：** 単一シャードの `Query`、`Watch`、および `read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)（`ExecuteTx` と `Transaction`）は、どのレプリカで実行しても Raft の `ReadIndex`（および `SHARED` テーブル参照時の同時存在確認付き `RefReadIndex`）により線形化可能性（TX-4、WT-1）を保つため（対話型の読み取り専用 `Transaction` では開始時の `ReadIndex` 位置でそのレプリカ上のスナップショットをストリーム終了まで固定する）、振り分けはサーバーが自動で行う（利用者に明示オプションを書かせない）。
  * 担当シャードに追いついている Read-only Learner がある場合、`Query`（とくに大きなテーブルを集計するクエリ）、`Watch`、および `read_only = true` のトランザクションを優先して Learner へ振り分ける（OLTP リーダーの CPU・キャッシュ・待機接続数を圧迫しないため）。
  * Learner がない場合、入口ノード自身が担当シャードのリーダーまたは追いついているフォロワーであればローカルで `ReadIndex` 実行し、そうでなければ担当シャードのリーダーまたは追いついているフォロワーへ転送する。
  * `Watch` を保持するレプリカは、ローカルの State Machine 適用ストリーム（および `SHARED` テーブル参照時は `RefKV` 投影ストリーム）がエントリを適用・公開した後に範囲交差を判定する。ネットワーク分断などで担当シャード・Meta Shard・または `SHARED` テーブル参照時の Global Shard のリーダーとの疎通を選挙タイムアウトを超えて失った場合は、古い状態や古い権限キャッシュのまま無音で留まらないよう該当する待機中 `Watch` を `LEADER_UNAVAILABLE` で即座に切断し、遅れたレプリカが `InstallSnapshot` または `RefSnapshot` を適用して中間のエントリを飛び越した場合は該当する待機中 `Watch` にその適用位置の `WATCH_STATE_CHANGED` を返して安全側に完了させる（[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)）。また、シャード分割や `PIN TENANT` / `UNPIN TENANT` で `ShardMap` の `epoch` が切り替わった場合は、移動元シャード上の対象バケット・テナントの待機中 `Watch` を `LEADER_UNAVAILABLE` で閉じて新シャードへ再接続させ、`after_watermark` の `epoch` 変化により取りこぼしなく `WATCH_STATE_CHANGED` を返す。
* リーダーでなくなったノードが、古い状態を返すことはない。
* **`SHARED` テーブルを参照する Tenant Shard のリクエスト：** Global Shard は `SHARED` テーブルの正本自身を持つため単一シャード読み取りで完結する。Tenant Shard を処理するすべての読み取りとトランザクション開始点（純テナント読み取りとフォロワー／Read-only Learner の `ReadIndex(tenant)` を含む）は、担当 Tenant Shard リーダー上でその時点までに発行済みだった当該テナントの有効な `inflight_ref_ticket` の完了を待ってから `ReadIndex` / `d_snap` を確定する（純テナント操作では Global Shard との通信は一切行わない）。そのうえで `SHARED` テーブルも参照する `Query`・`Watch`・`ExecuteTx` の開始時は、Global Shard リーダーへのバッチ `RefReadIndex`（`g_1`）・チケット完了待ちを経た担当 Tenant Shard の `ReadIndex`（`d_1`）・再確認 `RefReadIndex`（`g_2`）（カタログ版が異なる場合は `max(V_d, V_g)` への追いつき後に再確認）により実時間上で同時に存在した同じ `catalog_version` の `(d_1, g_1)` スナップショットを固定し、対話型 `Transaction` では `BeginTx` 時に記録した `local_ref_floor` から初回および新規 `SHARED` テーブル参照のたびにローカル `RefCommitHistory` で無更新を検証する（TX-3、TX-4、TX-5）。さらに、実際に `SHARED` テーブルを読んだ Tenant Shard の書き込みトランザクションがコミットするときだけ、Adjudicator の直列ロックを握らずにテナント別の単調チケット発行と `RefReadIndex` 追いつき・`RefCommitHistory` 競合照合を行ったうえで提案し、確定・適用完了後（または提案前の失敗時）にチケットを解放する（[`SHARED` テーブルの参照投影（`RefKV`）](architecture.ja.md#shared-テーブルの参照投影refkv)）。
* **`CROSS TENANT [EXCLUDING FENCED] <query>` の横断 `Query`：** 入口ノードが対象となる全 Tenant Shard へ並列に `Query` を発行し、結果をマージ（必要に応じてシャードごとの部分集計→最終集約）して返す。各シャード内（および `SHARED` テーブルを参照する場合は各ワーカーのローカル `RefKV`）は線形化可能な最新スナップショットを読むが、異なるシャード間の厳密な同一瞬間スナップショットは約束しない（[保証](../guarantees.ja.md#同一テナント内での順序)）。横断 `Query` の作業メモリの数え方は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
* **複数シャードをまたぐ `Consume` と [`TASK`](tasks.ja.md) の `Pull`：** `SubscribeInit.tenant` を省略した全テナント共通購読では、各 Tenant Shard のリーダーがローカルでテナント間の公平配信（`max_delivering_per_tenant` と順序キー直列化）を行い、入口ノードが全 Tenant Shard からクレジットをラウンドロビン配分して受け取る（`SubscribeInit.tenant` を指定した単一テナント購読は担当 Tenant Shard 1 つに閉じる）。`TASK` の `Pull` で `tenant` を省略した場合も、`max_tasks` をその要求のクレジットとして全担当 Tenant Shard の間で配分し、シャードの巡回開始位置を要求ごとに先頭へ戻さないことで特定シャードへの偏りを防ぐ（[`Pull`・`Consume`・`Renew`](tasks.ja.md#pullconsumerenew)）。また、フォロワーおよび Read-only Learner で実行した `Query` と `read_only = true` のトランザクションも、読んだスナップショット位置（`SHARED` 参照時は `RefKV` 側との最大値）の [`stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) を返す。

## メンバー変更とリーダー移譲

通常のシャード配置・レプリカ数維持（3 または 5 レプリカ）・ノード追加時の分散・ノード削除時のシャード退避・サイズ増加時のシャード分割は、Meta Shard が自動で調整する。運用者が手動で行う操作は必要最小限の宣言的コマンドに限る（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

```sql
ALTER CLUSTER ADD NODE <式> AT <式>;
ALTER CLUSTER REMOVE NODE <式>;
ALTER CLUSTER TRANSFER LEADER OF SHARD <式> TO <式>;
ALTER CLUSTER PIN TENANT <型名> <式>;
ALTER CLUSTER UNPIN TENANT <型名> <式>;
ALTER CLUSTER ADD LEARNER <式> TO SHARD <式>;
ALTER CLUSTER REMOVE LEARNER <式> FROM SHARD <式>;
ALTER CLUSTER FINALIZE UPGRADE;
```

```sh
osmia cluster add <node-id> <raft-address>
osmia cluster remove <node-id>
osmia cluster transfer-leader <shard-id> <node-id>
osmia cluster pin-tenant <tenant-type>:<tenant-id>
osmia cluster unpin-tenant <tenant-type>:<tenant-id>
osmia cluster add-learner <shard-id> <node-id>
osmia cluster remove-learner <shard-id> <node-id>
osmia finalize
```

* `PIN TENANT` と `UNPIN TENANT` の `<型名>` は[テナント型](types.ja.md#テナント型)、`<式>` はそのテナント型の式（`NULL` や非正規形式は `INVALID_VALUE`）であり、CLI の `<tenant-type>:<tenant-id>` は最初の `:` で型名（`.` を含まない場合は `public.<型名>`）と ID に分ける。その他の文の `<式>` は、ノード ID、アドレス、シャード ID を表す `STRING` の式である。`ALTER CLUSTER ADD NODE`（`osmia cluster add`）のアドレスには、[起動と設定](operations.ja.md#起動と設定)の `--raft-advertise` と同じ規則（ホスト名または未指定でない IP アドレスと、`1`〜`65535` のポート）を適用し、合わない場合はエラー（`INVALID_VALUE`）とする。
* これらの文は、テナントに縛られていない `admin` のロールを持つ認証情報だけが実行できる。運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。
* **収束的冪等性とエラー区分：** 通信断やタイムアウトの後に同じ `ALTER CLUSTER` 文（または `osmia cluster` / `osmia finalize` コマンド）を再実行しても安全に収束できるよう、すでに目標の状態が満たされている場合（同じノード ID が同じ告知アドレスですでに参加している `ADD NODE`、対象ノードがすでにクラスタに存在しない `REMOVE NODE`、指定ノードがすでに対象シャードのリーダーである `TRANSFER LEADER`、対象テナントがすでに専用シャードへピン留め済みである `PIN TENANT`、すでに共有仮想バケットシャードにある `UNPIN TENANT`、すでに対象シャードの Learner である `ADD LEARNER`、すでに対象シャードの Learner でない `REMOVE LEARNER`、および全シャードで現行フォーマットへの移行が確定済みである `FINALIZE UPGRADE`）はエラーとせず、進行中の退避・ハンドオフ・フォーマット移行があれば完了を待ったうえで `ControlResponse.changed = false` で成功を返す（新たに状態を変更したときは `changed = true`）。これに対し、同じノード ID が異なるアドレスで登録済みまたは同じアドレスを別ノードが使用中の `ADD NODE` は `OBJECT_ALREADY_EXISTS`（`objectType = "NODE"`）、存在しないシャード ID を指定した `TRANSFER LEADER`・`ADD LEARNER`・`REMOVE LEARNER` は `OBJECT_NOT_FOUND`（`objectType = "SHARD"`）、存在しないノード ID を指定した `TRANSFER LEADER`・`ADD LEARNER` は `OBJECT_NOT_FOUND`（`objectType = "NODE"`）、対象シャードの投票レプリカ（Voter）でないノードへの `TRANSFER LEADER` や Voter であるノードへの `ADD LEARNER` / `REMOVE LEARNER` は `INVALID_STATE` とする。
* **シャード移動と自動リバランス：** ノードの追加・削除や負荷の偏りに応じ、Meta Shard が対象データシャード（Global Shard または Tenant Shard）の Raft グループへ移動先ノードを Learner として追加し、`InstallSnapshot` で追いつかせてから Voter へ昇格し、必要ならリーダーを移譲したうえで移動元ノードを外す。書き込みと読み取りを止めずに行う。
* **シャード分割（自動）：** シャードのデータ量や負荷が閾値を超えた場合、対象シャードが担当する仮想バケット区間 `[a, b)` を `[a, m)` と `[m, b)` に 2 分割する。Meta Shard に単調増加の `handoff_id`（`'PREPARING'`）を登録し、元のチェックポイントから 2 つの新シャードを構築して追いつかせた後、移動元シャードの Raft ログで移行対象区間の新規読み取り・`Watch`・書き込みコミットを全レプリカの State Machine で永続的に遮断し、その遮断位置と因果時刻（HLC）を引き継いで新シャードを追いつかせたうえで、Meta Shard で `handoff_id` と `ShardMap` の `epoch` を条件付きで原子的に切り替える（切替の短い間に対象区間へ届いた未実行リクエストは `LEADER_UNAVAILABLE` となり、[クライアントからの接続](#クライアントからの接続)に従って自動でやり直される。[整合性・性能・運用を支える内部設計と周辺部品](architecture.ja.md#整合性性能運用を支える内部設計と周辺部品)）。テナント付き KV キーは `tenant_id` の直前に 2 バイトの `bucket_id` を持つため、切替後に不要になったバケット区間は範囲の削除で回収する（[キーの種類](architecture.ja.md#キーの種類)）。
* **大口テナントの専用シャード化（`PIN TENANT` / `UNPIN TENANT`）：** `PIN TENANT <型名> <式>` は指定テナント `(type, id)`（KV キー、Stream・Queue イベント、テーブルの列投影（`.cpart`）、未配送の送信 Outbox と受信重複排除記録 `inbox_dedup`・`retired_dedup`、Fence 状態、単一テナント DML ジョブ記録（未完了および保持期間内の終了記録）と全テナント横断ジョブの進捗、統計を含む）を自動で新しい専用シャードへ切り出して他テナントから物理的に隔離する。`UNPIN TENANT <型名> <式>` は共有の仮想バケットシャードへ戻す。どちらも事前登録した `handoff_id`・移動元の読み書き永続遮断・HLC 因果連鎖・隔離ステージング（`UNPIN TENANT` で途中中断して巻き戻す場合も隔離ステージングと予約枠を捨てるだけで共有シャードの既存テナントには一切影響しない）を経て Meta Shard の `ShardMap` `epoch` 切替で所有権を移し、移動先昇格時に最新カタログ版への同期と単調 `UINT64` 論理 `LSN` の $\max(\text{dest\_lsn}, \text{LSN\_cut}) + 1$ への引き上げを行うことで、コミット済みトランザクションや非同期 Outbox イベントの消失・二重確定、および `.cpart` の削除と変更の印の前後逆転を起こさない（[不変条件](architecture.ja.md#不変条件)の SH-2、TX-4、EV-11、CL-4）。なお、`UNPIN TENANT` の第 ② 段階 `READY` では移動先の共有シャードに対する利用者向けハード上限（対象 Stream または Queue のシャード `max_bytes`、またはシャードあたり未完了単一テナント DML ジョブ数 `1,000`）を検査すると同時に**昇格または破棄までステージング分の枠を原子的に予約**し、上限を超える場合は `ShardMap` 切替前に安全に巻き戻してそれぞれ `BUFFER_FULL`（`objectType`・`objectName` 付き）または `SIZE_LIMIT_EXCEEDED`（`limit` は `"unfinished_jobs"`）を返す（1 シャードあたりの配信中 `'INFLIGHT'` 固定上限 `10,000` を合流直後に一時的に超える場合は、下回るまで新たな待機の払い出しを控える。また内部の自動退避型リング上限 `dead_letter_max_bytes`、終了済みジョブ記録 `128 MiB`、`tenant_stats` `128 MiB` を超える場合は `UNPIN TENANT` を失敗させず昇格時に古い記録から決定論的に切り詰める）。
* **Read-only Learner 管理（`ADD LEARNER` / `REMOVE LEARNER`）：** 集計クエリ負荷の隔離用に、指定したデータシャード（Global Shard または Tenant Shard）の投票権なしレプリカ（Learner）を任意ノードへ追加・削除する（Meta Shard への指定は `INVALID_REQUEST`）。
* **遅れたフォロワー／Learner 向けの Raft ログ保持上限：** 停止または分断したレプリカのためにリーダーがチェックポイント済みの古い Raft ログ（WAL セグメント）を無制限に保持してディスクを使い切ったり WAL の物理消去上限（1 時間。[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）を超えたりするのを防ぐため、各シャードが追いつき用に保持するチェックポイント済みログには量と時間の上限（`4 GiB` または `1 時間` の早いほう。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を設ける。保持量または経過時間がこの上限を超えた場合、またはノードの空き容量が `DISK_FULL` 閾値に近づいた場合は、リーダーはチェックポイント済みの古いログセグメントを切り捨て、復帰したレプリカにはログ差分の代わりに最新のチェックポイント（`InstallSnapshot`）を送って追いつかせる。保持量と各ピアの遅れは `osmia_wal_retained_bytes` と `osmia_raft_peer_lag_bytes` で監視できる（[監視指標](operations.ja.md#監視指標)）。
* 1 ノードに配置できるシャード数には上限を設ける（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限を超える配置・ピン留め・Learner 追加は `INVALID_STATE` で拒否する。
* `ALTER CLUSTER FINALIZE UPGRADE` は、新しいディスクフォーマットへ切り替える（[アップグレード](operations.ja.md#アップグレード)）。すべてのノードが新しいバイナリで動いているときだけ成功する。そうでなければ、エラー（`INVALID_STATE`）とする。
* 各ノードは、ほかのノードにつなぐとき、自分のバイナリのバージョンと、扱えるフォーマットを伝える。Meta リーダーは、これで finalize の条件を確かめる。途中のフォーマットへ自動で切り替えるのも、すべてのノードがそのフォーマットを扱えるときだけである。
* ログの末尾のフォーマットを扱えないノードは、クラスタに入れない。
  * そのノードを足す `ALTER CLUSTER ADD NODE` は、エラー（`INVALID_STATE`）とする。
  * 構成に入っているノードが、そのバイナリでつないできた場合は、リーダーはエントリもチェックポイントも送らずに断る。断られたノードは起動しない。
* クラスタの状態は `system.cluster` で、シャードごとの配置・状態は `system.shards` で確認できる（[`system.cluster`](system-views.ja.md#systemcluster)）。
* ノードの追加と削除は 1 台ずつ行い、いずれかのシャードが過半数を割る操作や退避先が不足する削除はサーバーが拒否する（`INVALID_STATE`）。`REMOVE NODE` は対象ノード上のシャードを自動退避してからノードを外す。
* 単一ノード構成から移行するには、今のノードを `--node-id` と `--raft-listen` を付けて再起動し、ノードを 1 台ずつ足す（3 台に達すると自動で 3 レプリカ構成へ拡張・分散される）。
* 足すノードは、空のデータディレクトリで、`--node-id` と `--raft-listen` を付けて起動しておく。
* `SIGTERM` を受けたノードは、可能なら自分がリーダーを務めるシャードのリーダー権限をフォロワーへ移譲してから終了する（[起動と設定](operations.ja.md#起動と設定)）。

## ディスクの空き

* 書き込みを断るかどうかは、シャードごとに、そのシャードの投票レプリカ（Voter）を持つノードの空き容量で決める。空きが閾値（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）を上回る投票レプリカが過半数を下回ったシャードは、書き込みを `DISK_FULL` で断る。断っている間も受け付ける操作は、単一ノード構成と同じである。他の健全なシャードの書き込みは止めない。
* 各ノードは、自分の空き容量を Meta リーダーへ伝える。各ノードの空きは、[`system.cluster`](system-views.ja.md#systemcluster) の `disk_free_bytes` で見られる。
* 空きが閾値を下回ったフォロワーも、ログを受け取り続ける。過半数のレプリカに空きがある間は書き込みが続くので、そのフォロワーの空きは減り続ける。空きが尽きて書き込みが失敗したら、そのノードは止まる（[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)）。各シャードの残りのレプリカが過半数であれば、クラスタは動き続ける。
* 運用者は、空きが尽きる前に、そのノードの `disk_space_low` のログと `osmia_disk_free_bytes` で気づける。

## 状態の照合

動いているクラスタで、各シャードのすべてのレプリカの状態が同じであること（[不変条件](architecture.ja.md#不変条件)の OP-3）を確かめる。テストで注入しない障害（メモリのビットの反転、1 つのハードウェアだけで起きる不具合、運用者が変えたファイルなど）で、1 台の状態だけが違うことがあるためである。

* 各シャードのリーダーは、前の照合のエントリの時刻から 24 時間たったら、そのシャードの照合のエントリを Journal へ渡す。照合のエントリがまだなければ、すぐに渡す。
* 照合のエントリは、その時刻をシャードの状態に記録する。それ以外の状態は変えない。リーダーが替わっても、新しいリーダーは記録した時刻から数える。
* 各レプリカは、照合のエントリを適用したら、その位置のシャードの状態の要約（KV Store と Stream Store の論理の要約に、列投影と KV Store の行の照合を合わせたもの。[バックアップ・復旧・チェックポイント統一](architecture.ja.md#バックアップ復旧チェックポイント統一)、[Raft の Journal](architecture.ja.md#raft-の-journal)）を計算して、シャードのリーダーに伝える。計算の間も、後のエントリの適用は止めない。あわせて Global Shard の照合エントリでは、`SHARED` テーブルキー範囲のみの要約（`ref_digest`）も計算・確定し、Global Shard のレプリカを持たないノードを含む全ノードが自ノードのローカル `RefKV` の同一位置の要約と照合する（不一致のノードはレプリカの不一致と同じく停止する。[`SHARED` テーブルの参照投影（`RefKV`）](architecture.ja.md#shared-テーブルの参照投影refkv)）。
* 要約は、照合のエントリの位置の状態を読む視点から計算する。状態の写しは書かない。視点は、計算を終えるまで、その位置の状態を保つ。
* チェックポイントを受け取って、照合のエントリの位置を飛ばしたレプリカは、その照合に加わらない。
* 投票レプリカ（Voter）のうち、過半数が同じ要約を伝えたら、それを正しい要約とする。Read-only Learner も要約を計算してリーダーに伝える。正しい要約と違う要約を伝えたノード（リーダー・フォロワー・Read-only Learner のすべてを含む）は止まる。
* 投票レプリカの過半数で一致する要約がない場合は、伝えたすべてのノードが止まる。
* 止まるノードは、止まる前に、そのことをデータディレクトリに記録する。記録のあるデータディレクトリでは、起動しない。
* 止まり方と復旧の手順は、[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)と[止まり続けるときの復旧](errors-and-logs.ja.md#止まり続けるときの復旧)にある。
* 単一ノード構成では、照合しない。比べる相手がないためである。

## バックアップとアップグレード

* バックアップは、Meta Shard（`'meta'`）、Global Shard（`'global'`）、および各 Tenant Shard（`'shard_1'`, ...）のリーダーがベースチェックポイントと WAL を `--backup-url` へ退避し、Meta リーダーが確定の公開と掃除を担う（[バックアップと復元](operations.ja.md#バックアップと復元)）。
* アップグレードは、ノードを 1 台ずつバイナリ差し替えとリーダー移譲・再起動を行うことで無停止で行える（[アップグレード](operations.ja.md#アップグレード)）。

## 過半数喪失時の復旧

* いずれかのシャードで過半数のレプリカが同時に失われた場合、そのシャードは自動復旧せず書き込みと読み取りを止める（スプリットブレインを防ぐため）。
* 復旧は、バックアップから `osmia restore` で新しいノードを復元し、`osmia takeover` で送り先を引き継いで起動し、ノードを追加してシャードの冗長性を回復する手順に統一する（[バックアップと復元](operations.ja.md#バックアップと復元)、[引き継ぎ](operations.ja.md#引き継ぎ)）。Multi-Raft では単一ノードに全シャードが存在しないため、生き残った 1 ノードから強制的に単一ノード化するコマンドは持たない。
