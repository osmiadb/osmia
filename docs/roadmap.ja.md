# ロードマップ

ロードマップは、実装の順番と、それぞれの Milestone が完了したと判定する条件を定める。

* ロードマップは、リリースの番号（[バージョンの付け方](design/operations.ja.md#バージョンの付け方)）とは関係しない。本番で使えるかどうかとも関係しない。それは、安定版の宣言（[互換性](design/operations.ja.md#互換性)）で示す。
* 振る舞いを定めるのは、各設計書である。ロードマップは、振る舞いを定めない。食い違う場合は、各設計書が正しい。
* 実装の途中で、コードと設計書の食い違いや、設計書の矛盾と穴を見つけた場合の扱いは、[AGENTS.md](../AGENTS.md)にある。

## 順番の決め方

Milestone の順番は、次の考えで決める。

1. **検証の手段を、先に作る。** 機能は、それを確かめる手段と同じ Milestone か、それより後の Milestone で作る（[検証できない保証は作らない](principles.ja.md#検証できない保証は作らない)）。
2. **規範のアーキテクチャを、最初に通す。** レイヤの境界と、単一の `LSN` のチェックポイント（[内部アーキテクチャ](design/architecture.ja.md)）を、SQL より先に作る。後から変えると、すべての機能を作り直すことになるためである。
3. **多くの機能が前提にするものを、前提が整いしだい作る。** 後になるほど、作り終えた機能に手を入れる量が増えるためである。
4. **運用の面は、機能と同じ Milestone で作る。** 運用の面とは、その機能の、システムビュー、監視指標、ログの `event`、CLI、エラー、権限、上限である（[運用を設計の一部に含める](principles.ja.md#運用を設計の一部に含める)）。
5. **状態を足したら、同じ Milestone で、チェックポイントに入れる。** 復旧、復元、高可用性構成は、同じチェックポイントを使う（[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)）。
6. **Milestone は、設計書の節の単位で切る。** 節を分ける場合は、分けた先の Milestone を示す。

この考えから、次の順と依存関係になる。

* 検証ハーネスは、永続化を最初に作る Milestone で作り始める。機能がそろうのを、待たない。
* ストレージエンジンは、最小の SQL のすぐ後に作る。KV Store のストレージは、それより後のすべての機能が前提にするためである。替えるのが後になるほど、新しいストレージエンジンの上で確かめ直す機能が増える。
* テナントは、その次に作る。テナントは、キーの並びと、すべての文の対象を決めるためである。
* 対話型トランザクションは、その次に作る。それより後の機能を、最初から両方の送り方で確かめるためである。
* 型は、その次に作る。システムビュー、Stream の列、設定項目が、型を使うためである。
* シャード抽象・DDL 分離・ノード共有 CommitLog は、テーブルの直後（[Milestone 11](#milestone-11シャード抽象と-ddl-分離)）で作る。単一ノードでも最初から Multi-Raft と同じシャード構造で動かし、それ以後のすべての機能をシャード境界の上で確かめるためである。
* ページングと `OFFSET` の廃止は、シャード抽象の直後（[Milestone 12](#milestone-12ページング)）で作る。Append-Only テーブル、Stream、DLQ、公式 SDK が最初から同じページングの仕組みを使い、それ以後のテストが `OFFSET` を使わないようにするためである。
* 単一列ビットマップ索引とインライン `INDEX (<列>)` 構文は、ページングの直後（[Milestone 13](#milestone-13単一列ビットマップ索引)）で作る。Append-Only テーブル、オンラインのスキーマ変更、バックアップと復元、マイグレーション、Multi-Raft のすべてが最初から新しい索引構造と構文の上で動くようにするためである。
* Append-Only テーブルと列指向ストレージ（[Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ)）と、すぐ終わるオンラインのスキーマ変更（[Milestone 15](#milestone-15オンラインのスキーマ変更)）をその直後に作る。通常テーブルと Append-Only テーブルの定義変更をここでまとめて仕上げる。
* Append-Only テーブルは仕様から除いたため、[Milestone 21](#milestone-21名目型複合リンク共有テーブル) の直後（[Milestone 48](#milestone-48append-only-テーブルの撤去)）で、[Milestone 22](#milestone-22journal-の約束の確定) と並行して撤去する。既存のすべてのテストを書き直す [Milestone 23](#milestone-23名前付きパラメータと動的-sql) は、その後に始める。後続の Milestone が、仕様にないコードを保守し続けないようにするためである。
* イベント（[Milestone 16](#milestone-16stream-と-emit) から [Milestone 19](#milestone-19dlq-の操作と-seek)）は、ページング（[Milestone 12](#milestone-12ページング)）の完了時点で開始でき、Append-Only テーブルやオンラインのスキーマ変更と並行して進められる。3 つ目の Store である Stream Store を永続性の運用と認証より前に完成させ、テーブルとイベントの同一トランザクションを早い段階で確かめるためである。
* 名目型（`CREATE TYPE`）、複合リンク（`LINK`）、関係横断の読み取りと双方向適応ビットマップ実行、静的パラメータ型推論、および共有テーブル（`SHARED`）の単一ノード実行（[Milestone 21](#milestone-21名目型複合リンク共有テーブル)）は、オンラインのスキーマ変更（[Milestone 15](#milestone-15オンラインのスキーマ変更)）の完了後に作り、イベント（[Milestone 16](#milestone-16stream-と-emit) から [Milestone 19](#milestone-19dlq-の操作と-seek)）と並行して進められる。`REF` 列型を名目型とテーブル要素 `LINK` に直交分離し、物理消去・バックアップ復元・認証と権限・DDL ジョブ・テーブル TTL・マイグレーション・公式 SDK・Multi-Raft のすべてが最初から確定した型・リンク・共有テーブルのモデルの上で動くようにするためである。
* Journal の約束の確定（[Milestone 22](#milestone-22journal-の約束の確定)）は、本物の Raft より前に作る。Raft の Journal の試作は、単一ノードの境界のテストを通したまま、Journal の約束を破った。約束が単一ノードの振る舞いだけを前提にしたままでは、Store と状態を足すたびに、高可用性構成で直す範囲が増える。約束と境界のテストを先に確定し、それ以後のすべての Store と状態が、最初から複数ノードの Journal の振る舞いの上で動くようにするためである。
* 名前付きパラメータ（`$<名前>`）と 3 値状態のワイヤ仕様（未指定 / `NULL` / 値）、式における `Nullable(Array(T))`・`Nullable(Map(K, V))` の許容と保存列における非 `Nullable` コレクション不変条件への直交分離、データプレーンでの `SqlStep` / `StepResult`・`read_only` への一本化（`ExecuteTx`・`Transaction`、および構造化変異メッセージの廃止）とカタログプレーン専用の `ExecuteCatalogTx` およびジョブプレーン専用の `StartJob` / `ControlJob` の分離、`OPTIONAL` 条件・代入、`<列> IS NOT DISTINCT FROM <式>` と `has(<配列式>, <列>)` の索引絞り込み、閉じたラベル分岐 `ORDER BY SWITCH`、および `EXPLAIN` の `optional`・`sort_branch`・`key_ordered` 列と `scheduled_events()` / `dead_letters()` 出力統一（[Milestone 23](#milestone-23名前付きパラメータと動的-sql)）は、名目型と静的パラメータ型推論（[Milestone 21](#milestone-21名目型複合リンク共有テーブル)）の完了後、テナント型と型付き Stream より前に、[Milestone 22](#milestone-22journal-の約束の確定) と並行して作る。パラメータと RPC の境界は、それ以後のすべての文、テスト、公式 SDK が使うためである。
* テナント型（`CREATE TENANT TYPE`）とパーティション軸の統一（`TenantKey { type, id }`、`(tenant_type_id, bucket_id, tenant_id)` キー空間、後置スコープ句 `) [TENANT KEY | SHARED]` と `[EXPLAIN] CROSS TENANT <query>`、単一 `Global Shard`（`'global'`）＋ `RefKV` 投影（上限 `1 GiB`）、素の `LINK` の非強制パス統一と強整合 `LINK ... ENFORCED` の明示化、専用 `tenant` 文区分と引数なし `PURGE TENANT` への純化）（[Milestone 24](#milestone-24テナント型とパーティション軸の統一)）は、[Milestone 22](#milestone-22journal-の約束の確定) と [Milestone 23](#milestone-23名前付きパラメータと動的-sql) の直後、型付き Stream より前に作る。テナント軸・シャード境界・リンクのモデルを先に確定することで、型付き Stream が過渡的な暗黙 `_tenant` 列を一度も作らずに最初から `TENANT KEY (<列>)`・グローバル Stream・`LINK` の統一モデルで実装でき、その後の Schedule・テナント遮断・非同期 `EMIT`・永続性・認証と権限・マイグレーション・Multi-Raft の手戻りをなくすためである。
* 単一スキーマの型付き Stream と 1 オブジェクト完結の競合ワークキュー Queue（後置 `TENANT KEY (<列>)` によるテナント分割とグローバル対象の統一、純粋な利用者 `_headers` と 8 個の型付き `_` 始まりイベントシステム列、Stream・Queue 上の非強制 `LINK`、`max_delivering_per_tenant` 上限 `1,000`／`max_delivering` 上限 `10,000`／1 シャード配信中 `'INFLIGHT'` 上限 `10,000` とノード `Consume` ストリーム上限 `10,000`、`SubscribeInit.tenant` による単一テナント購読、`ack_wait` 期限切れバックオフ）、即時のオンライン `ALTER { STREAM | QUEUE }`、Consumer の `START AT` 分離と Stream 全体購読（`TYPE`・`retention`・`filter` の廃止）、対象を明示した決着・取り消し・`Extend` RPC と `unsettled_events(<target>)` / `INSERT INTO dead_letters(<target>)` / `REDRIVE FROM dead_letters(<target>)`（Consumer 本体外 `REDRIVE` の `dead_letter_max_bytes` 帰属を含む）、`DEFER`、および `BUFFER_FULL`（[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)）は、既存の Stream・Consumer・DLQ 操作（[Milestone 19](#milestone-19dlq-の操作と-seek)）とテナント型（[Milestone 24](#milestone-24テナント型とパーティション軸の統一)）の完了後に作る。また、通常のテーブルの内部の列投影（`.cpart`）、テナント内で定数に定まるリンクの畳み込み、および `FILTER (WHERE ...)`・`GROUP BY ... FILL`・決定論的スケッチ集計（[Milestone 26](#milestone-26テーブルの列投影と分析クエリ)）も、[Milestone 24](#milestone-24テナント型とパーティション軸の統一) の完了後に [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)〜[Milestone 28](#milestone-28パーティション横断の非同期-emit) と並行して作る。
* Queue と同じ消費状態を持つ自己完結型の Schedule と `Control` RPC（[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)）は型付き Stream（[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)）の後に作り、続けてテナント遮断（公開 `fence_id` を持つ `FENCE TENANT [REPLACE <式> | FORCE]` / `UNFENCE TENANT [FORCE]` と `CROSS TENANT EXCLUDING FENCED`）と自動採番の設定（`SET AUTO_INCREMENT`）（[Milestone 27](#milestone-27テナントの遮断と自動採番の設定)）、さらに 2 相コミットを使わない単一シャード Outbox・因果 HLC・時間バケット一括回収・`DROP OUTBOX`・`PURGE TENANT [FORCE]` によるパーティション横断の非同期発行 `EMIT ASYNC INTO`（[Milestone 28](#milestone-28パーティション横断の非同期-emit)）を作る。非同期 Outbox は型付き `TENANT KEY` Stream、`Control` RPC、および `FENCE TENANT` による送受信の一時停止を前提とし、永続性の運用（24 時間以内の物理消去と PITR の因果整合カット）および認証と権限の対象に含まれるため、この位置で作る。
* ディスクの空きとバックアップ・復元（[Milestone 29](#milestone-29ディスクの空き)、[Milestone 30](#milestone-30バックアップと復元)）は、KV Store・テーブルの列投影を持つ Columnar Store・型付き Stream Store の 3 つの Store、Schedule、テナント型と非同期 Outbox、名目型・リンク・共有テーブル、名前付きパラメータと動的 SQL、およびテナントの遮断がそろった時点（[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 24](#milestone-24テナント型とパーティション軸の統一)〜[Milestone 28](#milestone-28パーティション横断の非同期-emit) の完了後）で作る。3 つの Store と Outbox を最初から 1 回で 24 時間以内（範囲の削除）と 168 時間以内（単一行の更新と削除）の物理消去と因果整合 PITR 復元の照合に載せるためである。
* 認証と権限（[Milestone 31](#milestone-31認証と権限)）は、データ操作の文とオブジェクトおよび名前付きパラメータがすべてそろった時点（[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 24](#milestone-24テナント型とパーティション軸の統一)〜[Milestone 28](#milestone-28パーティション横断の非同期-emit) の完了後）で開始でき、永続性の運用（[Milestone 29](#milestone-29ディスクの空き)、[Milestone 30](#milestone-30バックアップと復元)）と並行して進められる。名目型・テナント型（`ON TENANT TYPE <型名>` の権限を含む）・テーブル（`LINK`・`SHARED`・`JOB` 権限を含む）・オンライン `ALTER TABLE`・型付き Stream（`EMIT ASYNC INTO` と `DROP OUTBOX` を含む）とオンライン `ALTER STREAM`・Consumer・Queue（`DEFER` と `INSERT INTO dead_letters()` 用の `INSERT` 権限を含む）・Schedule・`Control`・テナントの遮断・自動採番の設定のすべての権限と監査を 1 度でそろえる。外部の JWT（[Milestone 32](#milestone-32外部の-jwt)）は認証と権限だけに依存する独立した枝であり、後続の多くの Milestone と並行できる。
* 実行中のクエリ、文の統計、およびテナントの統計（[Milestone 33](#milestone-33実行中のクエリと文の統計)）は、`Control` RPC（[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)）、復元後の保持の照合（[Milestone 30](#milestone-30バックアップと復元)）、閲覧範囲の規則（[Milestone 31](#milestone-31認証と権限)）がそろった時点で開始できる。
* Watch クエリ（[Milestone 34](#milestone-34watch-クエリ)）は、復元・物理複製による DB ID 分岐と `DISK_FULL`（[Milestone 30](#milestone-30バックアップと復元)）および認証と権限（[Milestone 31](#milestone-31認証と権限)）の完了後に作り、公式 SDK（[Milestone 39](#milestone-39公式-sdk)）より前に終える。`SELECT` の権限と `WATERMARK_INVALID`・`DISK_FULL` 中の `KILL WATCH` を最初から通し、公式 SDK が最初から `Watch` を扱えるようにするためである。
* ジョブとマイグレーション（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl) から [Milestone 37](#milestone-37マイグレーション)）のうち、バックグラウンドの DDL ジョブ（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)）はオンラインのスキーマ変更・`Control` RPC・`DISK_FULL` と復元時のジョブ静止・認証と権限（[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 30](#milestone-30バックアップと復元)、[Milestone 31](#milestone-31認証と権限)）がそろった時点で文の統計を待たずに開始できる。DML ジョブとテーブルの TTL（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）はディスクの空きと復元とジョブ基盤に依存する。
* 非同期と定期実行の `EVENT`・`TASK`・`SCHEDULE` 値型への統一（[Milestone 50](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp) から [Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)）は、DML ジョブ（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）と公式 SDK の契約テスト基盤（[Milestone 39](#milestone-39公式-sdk)）が完了した直後、マイグレーション（[Milestone 37](#milestone-37マイグレーション)）・アップグレード（[Milestone 38](#milestone-38バージョンとアップグレード)）・静的クエリ検証（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)）・Multi-Raft（[Milestone 41](#milestone-41raft-による複製)）・WebUI（[Milestone 44](#milestone-44指標の履歴と-webui)）・対話シェル（[Milestone 45](#milestone-45osmia-sql-の対話シェル)）より前に行う。マイグレーション、互換性凍結、静的検証、Multi-Raft を消える旧オブジェクト（Stream・Queue・Consumer・Schedule・Outbox）の上で作って二重に書き直す手戻りをなくしつつ、`TASK` の検証が通るまで残る旧配信を並存させて検証の空白を作らないためである。まず安全な既定静止復元とシャード横断順序 `stamp` / `after_stamp`（[Milestone 50](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp)）と、Adjudicator 核から分離した `EVENT`（[Milestone 51](#milestone-51event-の導入と-adjudicator-核からの規則分離)）を並行して作り、相乗りしていた検証を移したうえでトップレベル `SCHEDULE` と `EMIT ASYNC INTO`（Outbox）を先に撤去し（[Milestone 52](#milestone-52schedule-オブジェクトと-emit-async-の撤去)）、次に既存の `LINK` 試験網を保ったまま `FOREIGN KEY`・候補キー参照関数 `@<table><key>`・`Func` / `|>` / `{(...) -> ...}`・`FROM ... LET` を導入して検証したうえで（[Milestone 57](#milestone-57foreign-keytablekeyfunc-と-let-の導入)）`LINK` を完全撤去し（[Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一)）、`TASK` に仮の `LINK` を作って捨てる手戻りをなくした状態で `TASK` の台帳・状態機械・配信の基礎（[Milestone 53](#milestone-53task-台帳状態機械配信の基礎)）、`guards`・`fence_epoch`・運用統合・SDK 契約（[Milestone 54](#milestone-54task-証明遮断運用統合)）、`ON EVENT`・`SCHEDULE` 値型・定期発火・`TASK` ジョブ（[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ)）を完成させてから、残る旧配信（Stream・Queue・Consumer・DLQ・`Extend`）を一括撤去する（[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)）。マイグレーション（[Milestone 37](#milestone-37マイグレーション)）は外部 JWT（[Milestone 32](#milestone-32外部の-jwt)）、DML ジョブ（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）、旧配信の最終撤去（[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)）、および `LINK` の完全撤去（[Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一)）がそろった後に、`TABLE`・`EVENT`・`TASK`（`SCHEDULE` 値型と `FOREIGN KEY` を含む）を対象として作る。
* バージョンとアップグレード（[Milestone 38](#milestone-38バージョンとアップグレード)）は、単一ノードのすべてのデータ形式が確定した時点（[Milestone 30](#milestone-30バックアップと復元)、[Milestone 32](#milestone-32外部の-jwt)、[Milestone 33](#milestone-33実行中のクエリと文の統計)、[Milestone 37](#milestone-37マイグレーション) の完了後）で作る。
* 公式 SDK の契約テスト基盤と仕様バンドル（[Milestone 39](#milestone-39公式-sdk)）は、サーバーの主要 RPC、認証、`tag`、`Watch`、ジョブ待機がそろった時点（[Milestone 31](#milestone-31認証と権限)、[Milestone 33](#milestone-33実行中のクエリと文の統計)、[Milestone 34](#milestone-34watch-クエリ)、[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl) の完了後）で着手でき、DML ジョブ・マイグレーション・アップグレードと並行して進められる。各言語の公式 SDK（`osmiadb/osmia-go` など）はすべて別リポジトリで実装・検証し、このリポジトリのサーバー検証（適合テスト・検証ハーネス）は特定の SDK に依存せず Protobuf の定義から生成したクライアントで行うことで、SDK の自動のやり直しがサーバーのエラーを隠さないようにする。さらに、外部の JWT・マイグレーションの宣言ローダ・SDK 契約テスト基盤・旧配信と `LINK` の撤去がそろった時点（[Milestone 32](#milestone-32外部の-jwt)、[Milestone 37](#milestone-37マイグレーション)、[Milestone 39](#milestone-39公式-sdk)、[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)、[Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一) の完了後）で、静的クエリ検証（`osmia query check`）・正規 JSON IR・公式 AI Agent Skill（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)。正規 JSON IR を入力とする言語別の型付きコード生成器は各 `osmiadb/osmia-<言語>` リポジトリ側で実装）を高可用性構成の本線と並行して仕上げる。
* Multi-Raft による複製とシャード移動・分割（[Milestone 41](#milestone-41raft-による複製)、[Milestone 42](#milestone-42メンバー変更と復旧)）は、単一ノードの機能とアップグレード・SDK 契約テスト基盤がそろった後に作る。Journal の約束と境界のテストは [Milestone 22](#milestone-22journal-の約束の確定) で先に確定しているため、ここではシャードごとの Journal の差し替えとノード間通信の追加だけで済む。それまでは、再生の照合（[検証ハーネス](#検証ハーネス)）で、各シャードの State Machine が決定論的であることを確かめ続ける。
* 配布の手順（[Milestone 43](#milestone-43配布の手順)）は、メンバーの変更と復旧（[Milestone 42](#milestone-42メンバー変更と復旧)）の後に作る。単一ノード構成と高可用性構成の手順を、1 回でそろえるためである。公式コンテナイメージは、最初のリリースに合わせて、[Milestone 38](#milestone-38バージョンとアップグレード) で先に作る。
* ノードの指標の履歴と WebUI（[Milestone 44](#milestone-44指標の履歴と-webui)）は、クラスタとシャードを含むすべてのシステムビューがそろった後（[Milestone 42](#milestone-42メンバー変更と復旧) の完了後）で作る。`osmia ui` が読む全領域のビューがそろった状態で 1 回で仕上げるためである。
* `osmia sql` の対話シェル（[Milestone 45](#milestone-45osmia-sql-の対話シェル)）は、認証と権限（[Milestone 31](#milestone-31認証と権限)）、旧配信の最終撤去（[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)）、および `LINK` の完全撤去（[Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一)）の完了後に着手できる独立した枝として作る。統一後のすべてのオブジェクト（`TABLE`・`EVENT`・`TASK`）、`Control` RPC、`--token`・TLS、およびシステムビューの閲覧範囲がそろった時点で、権限不足時のフォールバックを含めて 1 回で仕上げ、[Milestone 37](#milestone-37マイグレーション)〜[Milestone 44](#milestone-44指標の履歴と-webui) と並行して進められる。構文ハイライトと補完の静的な候補はバイナリ内の SQL パーサと定義ファイルから引くため、後続で増える文やシステムビューにも自動で追従する。
* 設計文書の英語版は、最後の Milestone で作る（[文書の言語](README.ja.md#文書の言語)）。それまでは、日本語版だけを直す。

次の 5 つは、4 の例外である。

* 実行中のクエリの一覧、`KILL QUERY`、文の統計、テナントの統計は、[Milestone 33](#milestone-33実行中のクエリと文の統計) で作る。トランザクションとテナントの運用の面であるが、システムビュー、復元後の保持、権限による閲覧範囲を前提にするためである。
* ノードの指標の履歴と `osmia ui` は、[Milestone 44](#milestone-44指標の履歴と-webui) で作る。各機能のシステムビューと高可用性構成の集約を前提にするためである。
* `osmia sql` の対話シェルの強化（複数行編集、構文ハイライト、補完、履歴、`SIGINT` による中断、見やすい表表示）は、[Milestone 45](#milestone-45osmia-sql-の対話シェル) で作る。全オブジェクトと権限によるシステムビューの閲覧範囲がそろってから 1 回で仕上げるためである。
* [Milestone 31](#milestone-31認証と権限) より前に作った文と RPC の権限と監査は、Milestone 31 で作る。
* [Milestone 29](#milestone-29ディスクの空き) より前に作ったオブジェクトと Store の `DISK_FULL` 時の振る舞いと 24 時間以内と 168 時間以内の物理消去の規模検査は、Milestone 29 で 3 つの Store まとめて作る。同様に、[Milestone 30](#milestone-30バックアップと復元) より前に作った状態の復元照合は、Milestone 30 で 3 つの Store まとめて作る。

## Milestone の範囲

* Milestone の範囲は、「作るもの」のリンクが指す節である。規則は、ここには写さない。
* 文やオブジェクトを足す Milestone は、それに関わる次の規則も、範囲に含める。リンクがなくても、同じである。
  * 競合の条件、テナントの規則、権限、監査
  * 文の結果、エラー、上限と名前の規則
  * システムビュー、監視指標、ログの `event`
* 節の規則のうち、まだ作っていない機能に関わるものは、その機能を作る Milestone の範囲である。
* 参考の節（[仕様](README.ja.md#仕様)）は、範囲にしない。完了の条件にも、使わない。

## Milestone の完了

Milestone は、完了の条件がすべて通ったときに、完了とする。

* 完了は、自動で判定する。
* 自動の判定は、テストが通ることを確かめる。範囲の約束にテストがあることは、確かめない。それは、変更のレビューで確かめる。
  * 理由：約束とテストの対応を、道具で突き合わせない。突き合わせる道具が見るのは、人が付けた印か、名前があるかどうかである。どちらも、約束が守られていることを示さない。
* Milestone ごとに、完了の条件をすべて実行するコマンドを、1 つ用意する。きれいな作業ツリーから、実行できる。
* 前提とする Milestone（およびすでに完了して `main` に入っているすべての Milestone）の完了の条件は、後の Milestone でも、通り続けなければならない。
* 完了の条件を通すために、設計書の規則を変えない。テストを緩めることも、しない。
* 人の判断が要るのは、仕様を変えるときである。メンテナーの承認が要る（[AGENTS.md](../AGENTS.md)）。判断の結果は、リポジトリに残す。[Milestone 0](#milestone-0準備)、[Milestone 4](#milestone-4ストレージエンジン)、[Milestone 22](#milestone-22journal-の約束の確定)、[Milestone 47](#milestone-47設計文書の英語版) は、設計書を変える。

次の条件は、すべての Milestone に共通である。それぞれの Milestone には、これに加える条件だけを書く。

| 共通の条件 | 内容 |
| --- | --- |
| 適合テスト | [適合テスト](#適合テスト)が、すべて通る |
| 検証ハーネス | その Milestone が足す負荷、障害、不変条件を、[検証ハーネス](#検証ハーネス)に加える。完了の実行が通る |
| チェックポイント | 足した状態が、チェックポイントと、状態の要約に入っている。再生の照合が通る |
| 出力の照合 | すべてのテストが出したエラーとログについて、EL-1、EL-2、EL-4 の照合が通る |
| 文書の検査 | [文書の検査](#文書の検査)が通る |

* 検証ハーネスとチェックポイントの条件は、[Milestone 2](#milestone-2journal-と-state-machine) から当てはめる。

### 途中の版の規則

* まだ作っていない機能を使うリクエストは、gRPC の `UNIMPLEMENTED` で断る。`reason` は付けない。黙って無視しない。別の動きも、しない。
* まだ作っていない機能の設定を渡した場合は、起動しない。既定値と同じ値を渡した場合も、渡したとする（例：`--auth=false`）。
* ディスク上のストレージをまだ作っていない版は、`--in-memory` なしでは起動しない。終了コードは `3` である（[終了コード](design/errors-and-logs.ja.md#終了コード)）。
* `UNIMPLEMENTED` は、途中の版だけが返す。断ることは、完了の条件にしない。[Milestone 46](#milestone-46全体の検証) で、これを返す場所が残っていないことを確かめる。
* ただし、双方向ストリームを gRPC 以外のプロトコルで呼ぶリクエストを断る `UNIMPLEMENTED`（[設計方針](design/api.ja.md#設計方針)）は、恒久の規則であり、前の項の対象ではない。
* 認証を作る Milestone（[Milestone 31](#milestone-31認証と権限)）まで、`localhost` 以外では待ち受けない（[既定値を有用かつ安全にする](principles.ja.md#既定値を有用かつ安全にする)）。
* 最初のリリースは、[Milestone 38](#milestone-38バージョンとアップグレード) の後に出す。ディスク上のデータの自動の移行を、最初のリリースから守るためである（[互換性](design/operations.ja.md#互換性)）。

## 定義ファイルを正本にする一覧

次の表の一覧は、定義ファイルを正本にする。定義ファイルは、一覧の項目を機械で読める形で持つ、ただ 1 つの正本である。一覧のすべての項目を扱うコード（サーバー、公式 SDK、道具、テストの生成）は、定義ファイルから生成するか、定義ファイルで確かめる。設計書には表を複製せず、定義ファイルへリンクする。定義ファイルの形は、[技術選定](design/architecture.ja.md#定義ファイル)にある。

* 理由：一覧のすべての項目を扱うコードを手で写すと、項目の漏れと食い違いが、不具合として残る。1 つの正本から生成するか、正本で確かめれば、漏れと食い違いは、ビルドのときに失敗する。設計書に表を複製しないのは、同じ事実を 2 か所に持たないためである。
* 定義ファイルに項目を足すのは、その項目を実装する Milestone である。まだ作っていない後の Milestone の項目を、前倒しで定義ファイルに入れる必要はない。
* 項目の一部が定義ファイルのフィールドに収まらない場合は、その規則を設計書の本文に書く。

| 一覧 | 定義ファイル | 設計書の場所 |
| --- | --- | --- |
| `osmia.v1` の Protobuf の定義 | [`proto/osmia/v1/`](../proto/osmia/v1) | [gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[テスト用サービス](design/api.ja.md#テスト用サービス) |
| SDK 契約スキーマと契約シナリオ | [`proto/osmia/sdkcontract/v1/`](../proto/osmia/sdkcontract/v1)、[`spec/sdk-contract/`](../spec/sdk-contract) | [テスト支援](design/sdk.ja.md#テスト支援) |
| `reason`、gRPC コードとの対応、公式 SDK のやり直し、`metadata` の項目 | [`defs/reasons.txtpb`](../defs/reasons.txtpb) | [エラー](design/api.ja.md#エラー) |
| ログの `event` と、そのレベルとフィールド | [`defs/events.txtpb`](../defs/events.txtpb) | [`event` の一覧](design/errors-and-logs.ja.md#event-の一覧) |
| 監視指標と、その種類とラベル | [`defs/metrics.txtpb`](../defs/metrics.txtpb) | [監視指標](design/operations.ja.md#監視指標) |
| サーバーのフラグと、その既定値 | [`defs/serverflags.txtpb`](../defs/serverflags.txtpb) | [起動と設定](design/operations.ja.md#起動と設定) |
| サーバーの終了コード | [`defs/serverexitcodes.txtpb`](../defs/serverexitcodes.txtpb) | [終了コード](design/errors-and-logs.ja.md#終了コード) |
| 認証の失敗の原因 | [`defs/authfailures.txtpb`](../defs/authfailures.txtpb) | [認証の失敗](design/security.ja.md#認証の失敗) |
| KV Store のキーの種類 | [`defs/keys.txtpb`](../defs/keys.txtpb) | [キーの種類](design/architecture.ja.md#キーの種類) |
| CLI のコマンド、共通オプション、終了コード | [`defs/cli.txtpb`](../defs/cli.txtpb) | [CLI](design/cli.ja.md) |
| 予約語 | [`defs/reservedwords.txtpb`](../defs/reservedwords.txtpb) | [予約語](design/sql.ja.md#予約語) |
| ストレージエンジンの決まった値 | [`defs/storagefixed.txtpb`](../defs/storagefixed.txtpb) | [決まった値](design/storage-engine.ja.md#決まった値) |
| システムビューと、その列、`EXPLAIN` の結果の列 | [`defs/systemviews.txtpb`](../defs/systemviews.txtpb) | [システムビュー](design/system-views.ja.md)、[システムビューの閲覧範囲](design/security.ja.md#システムビューの閲覧範囲)、[`EXPLAIN`](design/sql.ja.md#explain) |
| SQL の型と、その能力と Protobuf での表現 | [`defs/sqltypes.txtpb`](../defs/sqltypes.txtpb) | [型の一覧と能力](design/types.ja.md#型の一覧と能力)、[型の Protobuf 表現](design/api.ja.md#型の-protobuf-表現) |
| 演算子と、その被演算子の型と優先順位 | [`defs/operators.txtpb`](../defs/operators.txtpb) | [演算子](design/expressions.ja.md#演算子) |
| 組み込み関数（スカラー関数、集計関数、テーブル値関数）と、その引数と結果の型 | [`defs/functions.txtpb`](../defs/functions.txtpb) | [スカラー関数](design/expressions.ja.md#スカラー関数)、[集計関数](design/expressions.ja.md#集計関数)、[テーブル値関数](design/expressions.ja.md#テーブル値関数) |
| SQL の文の種類と、その区分、送れる RPC、件数と行 | [`defs/statements.txtpb`](../defs/statements.txtpb) | [文の一覧](design/sql.ja.md#文の一覧)、[文の送り方](design/sql.ja.md#文の送り方)、[文の結果](design/sql.ja.md#文の結果) |

* 新しい一覧を足すとき、公式 SDK など Go の外のコードと共有せず、網羅的なコード生成も要らない Go 内部の一覧は、定義ファイルを増やさず Go のパッケージの型付きの一覧と単体テストで保つ。
* 説明の文を書く言語は、[AGENTS.md](../AGENTS.md)にある。
* 一覧の全体に当てはまる規則は、設計書の本文に残す。例は、指標の名前の付け方と、1 つの `reason` を常に同じ gRPC コードで返すことである。生成の道具は、定義ファイルがこれらの規則に従うことを確かめる。従わない場合は、生成しない。
* 定義ファイルを変えることは、仕様を変えることである。メンテナーの承認が要る（[AGENTS.md](../AGENTS.md)）。
* 実装は、定義ファイルにない項目を出せない構造にする（[誤用できない構造にする](principles.ja.md#誤用できない構造にする)）。

## 検証の手段

| 手段 | 確かめること | 作り始める Milestone |
| --- | --- | --- |
| [文書の検査](#文書の検査) | 設計書のリンクと SQL の例、生成したコード。日本語版と英語版の対応は、Milestone 47 から | 0 |
| [適合テスト](#適合テスト) | 仕様の約束 | 0（実行器）、1（テスト） |
| [規模の検査](#規模の検査) | 大きさや数によらないと定めた振る舞い | 1 |
| [境界のテスト](#境界のテスト) | Journal を差し替えられること | 2 |
| [検証ハーネス](#検証ハーネス) | 障害と並行の実行の下で、不変条件が破れないこと | 2 |
| [互換性の検査](#互換性の検査) | 互換性の約束 | 38 |
| [SDK の契約テスト](#sdk-の契約テスト) | 公式 SDK の契約 | 39 |

### テスト専用のビルド

検証の手段は、テスト専用のビルドを使ってよい。テスト専用のビルドは、次の 4 つを持つ。

* 障害を注入する口。ディスク、時計、ネットワークの障害を起こす。
* 場面を数える口。外からは見えない状況が起きた回数を返す。
* 欠陥を仕込むスイッチ。決まった不具合を、わざと起こす。
* 内部の閾値を小さくする口。WAL のセグメント、Stream のセグメント、ストレージエンジンの決まった値のうちデータとともに増える大きさと数（[決まった値](design/storage-engine.ja.md#決まった値)）を、小さな値にする。公開しているフラグではない。

これらは、リリースするバイナリに含めない。公開している RPC にも、足さない。プロセスの強制終了と、ディスク上のデータの書き換えは、外から行えるので、リリースするバイナリに対しても行う。

障害、場面、欠陥の口が受け付ける名前は、[`internal/testkit/testport`](../internal/testkit/testport) の閉じた一覧のものだけである。

* 口は、一覧にない名前を拒む。外のプロセスからの要求には、エラーを返す。プロセスの中の呼び出しでは、プロセスを止める。
  * 理由：名前を書き間違えたテストは、何も注入せず、起きない場面を数える。それでも、テストは通ることがある。閉じた一覧にすれば、この誤りは、最初の要求でエラーになる。
* 一覧のどの名前も、1 つ以上のテストが使う。テストのコードに現れない名前があると、`internal/testkit/testport` のテストが失敗する。
  * 理由：使われない名前を、一覧に残さないためである。

閾値を小さくする口は、名前を受け付けない。口を開くと、すべての閾値が小さくなる。

* 閾値を小さくした実行を行う。検証ハーネスの負荷を、WAL の上で流す。閾値が始める経路の場面（WAL のセグメントの切り替え、Stream のセグメントの切り替え、満杯になった memtable のフラッシュ、チェックポイント）が、それぞれ 1 回以上起きる。起きない場面があると、実行は失敗する。
  * 理由：既定の大きさの実行は、これらの経路にほとんど届かない。復旧が難しいのは、これらの経路である。口をテスト専用のビルドに置けば、リリースするバイナリとそのフラグは変わらない。場面を数えれば、「小さな値で動かした」ことを、実行が確かめられる事実にできる。

### 文書の検査

* リンクの先のファイルと見出しが、ある。
* 生成したコードが、定義ファイルから生成し直した結果と一致する（[定義ファイルを正本にする一覧](#定義ファイルを正本にする一覧)）。
* 設計書の SQL の例が、パーサを通る。パーサが全体を解析する種類の文を、確かめる。`...` で省略した例は、除く。
* 日本語版と英語版で、見出し、箇条書き、表の行、コードブロックの数と並びが、同じである。英語版を作る [Milestone 47](#milestone-47設計文書の英語版) から確かめる。

### 適合テスト

適合テストは、仕様の約束（[仕様](README.ja.md#仕様)）を確かめるテストである。

* 約束を足す変更は、その約束を確かめる適合テストを足す。
* 約束していない挙動は、照合しない。例は、仕様が決めない順序と、`message` の文面である。
  * 理由：照合すると、テストが、その挙動を約束に変える。実装は、仕様を守ったままでも、その挙動を変えられなくなる。
* 操作は、公開している入り口で行う。gRPC、HTTP/JSON、CLI である。
* 観測は、その応答と、`/metrics`、`/healthz`、`/readyz`、`stdout` のログ、終了コードで行う。
* 成功の経路と同じように、失敗の経路を確かめる。エラーは、`reason`、gRPC コード、`metadata` で確かめる。`message` の文面では、確かめない。
* 上限と範囲は、境目の値で確かめる。上限ちょうどの値は通り、それを超えた値は、定めたエラーになる。
* 環境の障害についての規則は、障害を注入して確かめる。注入の仕組みは、検証ハーネスと同じものを使う。
* 標準に従うと定めた振る舞いは、その標準が公開しているテストデータか、独立した実装の結果と照らす。自分で書いた期待値だけに、頼らない。

時刻に依存する規則は、実時間を待たずに確かめる。

| 構成 | 時刻の進め方 |
| --- | --- |
| `--in-memory` | 仮想時計（[開発とテスト](design/operations.ja.md#開発とテスト)） |
| ディスクに書く単一ノードと、高可用性構成 | 時計の注入。サーバーから見た OS の時計を、決めた時刻に合わせ、進める |

同じ筋書きを、次の組み合わせで流す。結果は、同じでなければならない。

| 軸 | 組み合わせ | Milestone |
| --- | --- | --- |
| 入り口 | gRPC と HTTP/JSON。HTTP/JSON が対応する RPC の筋書きに限る | 1 から |
| 構成 | `--in-memory` と、ディスクに書く単一ノード | 3 から |
| 送り方 | 一括トランザクションと対話型トランザクション。両方で書ける筋書きに限る | 6 から |
| 構成 | 単一ノードと、高可用性構成 | 41 から |

### 規模の検査

規模の検査は、大きさや数を変えて、量を測る。対象は、設計書の次の 3 種類の記述である。

| 記述 | 合格 |
| --- | --- |
| 「よらない」「比例させない」と定めた量 | 大きさを 10 倍にしても、増え方が測定の誤差に収まる |
| 「比例する」と定めた量 | 大きさを 10 倍にしたときの増え方が、10 倍を超えない |
| 容量を空けると定めた操作 | 消した後に、ディスクの空きが戻る。発行と削除を続けても、ディスクの使用量が増え続けない |

* 測るのは、外から観測できる値と、プロセスが使う資源（メモリ、ディスク、時間）である。
* 対象は、それぞれの Milestone が挙げる。

### 境界のテスト

境界のテストは、Journal と State Machine の間の境界（[責務と、その境界](design/architecture.ja.md#責務とその境界)）に対するテストである。

* 確かめるのは、その節が Journal に求めることである。
* プロセスの中で、境界に対して実行する。公開している入り口は、使わない。
* テストの対象は 2 種類ある。1 つの Journal と、ノードのグループである。グループは、ノードを切り離す操作と戻す操作、ノードに選挙を始めさせる操作、Raft の時計を進める操作、ノードを加える操作を持つ。グループを持たない Journal（単一ノードの Journal）では、これらの操作を使うテストを飛ばす。
* すべての Journal に流すテストは、単一ノードの Journal と、複数のノードを 1 つのプロセスの中で決定論的に模擬する Journal の両方に流す。
* グループを開いたときと、再起動したときは、テストを続ける前にリーダーを選ぶ。
* グループだけが持つ場合は、次の筋書きで、テストが決めた順に起こす。前のリーダーのエントリを持つ新しいリーダー、失われた提案、2 つのエントリに 1 つの `LSN`、古いリーダーでの読み取り、動いているフォロワーへの状態のスナップショット、後から加わったノードへの状態のスナップショットである。
* Raft の Journal が、すべての Journal に流すテストとグループの筋書きを、そのまま通ることを、差し替えられることの確認とする。

### 検証ハーネス

検証ハーネスは、並行の負荷を流しながら障害を注入し、[不変条件](design/architecture.ja.md#不変条件)を照合する。照合する不変条件と、回す負荷の全体は、その節にある。ここでは、注入する障害、照合の方法、合格の基準を定める。

* 負荷は、公開している入り口だけを使う。
  * 例外：[Milestone 2](#milestone-2journal-と-state-machine) では、負荷を、プロセスの中で、境界に対して流す。理由：Milestone 2 には、書き込む公開の入り口がないためである。
  * Milestone 2 の停止の照合では、テストのバイナリが、自分を子のプロセスとして起動し、その中で負荷を流す。子のプロセスは、サーバーと同じ止め方をする（[プロセスを止める場合](design/errors-and-logs.ja.md#プロセスを止める場合)）。検証ハーネスは、その終了コードと、`stdout` のログを照合する。
* 負荷と、障害を注入する予定は、種（seed）から決める。
* 操作と応答の履歴を記録する。結果が分からないまま終わった操作も、記録する。
* 照合には、データディレクトリを直接読んでよい。コミット順と、状態の要約を得るためである。
* 違反を見つけた実行は、種、履歴、データディレクトリを残す。

検証ハーネスは、プロセスの障害と、DB の外にあるものの障害を注入する。DB の外にあるものとは、ディスク、時計、ネットワーク、オブジェクトストレージ、公開鍵の取得先である。

| 障害 | 内容 | Milestone |
| --- | --- | --- |
| プロセスの強制終了 | `SIGKILL` で止める。時点は、種から決める | 2 から |
| 止める点の総当たり | 決まった筋書きについて、ディスクへの書き込みと `fsync` のすべての境目で止めた状態を作り、復旧する | 2 から |
| 書き込みの失敗 | `fsync` の失敗と、書き込みの I/O エラー | 2 から |
| データの破損 | 確定済みのデータのバイトを書き換える。読み取りの I/O エラーを起こす | 2 から |
| 時計の飛び | サーバーから見た OS の時計を、進める、戻す | 2 から |
| クライアントの切断 | リクエストの途中と、コミットを送った後に、接続を切る | 6 から |
| ディスクの空きの不足 | 空きを、書き込みを断る閾値の前後に動かす | 29 から |
| バックアップの送り先の障害 | 届かない、遅い、送信の途中で切れる | 30 から |
| 公開鍵の取得先の障害 | 届かない、遅い、鍵が入れ替わる | 32 から |
| ノードの停止と、ネットワークの分断 | ノードを止める。ノードの間の通信を、切る、遅らせる。ノードごとに時計をずらす | 41 から |

照合の方法は、次のとおりである。

| 照合 | 方法 | 不変条件 |
| --- | --- | --- |
| 履歴の照合 | 履歴と、最後の状態を照らす。成功を返した操作の効果は、ある。実行していないことが確実なエラーを返した操作の効果は、ない。結果が分からない操作の効果は、すべてあるか、まったくないかである | TX-1、TX-2、TX-4、TX-6、TN-1、TN-2 |
| 直列の実行との照合 | コミットしたトランザクションを、コミット順に 1 つずつ実行し直す。文の結果と、最後の状態が、一致することを確かめる。文を実行した時点で決まる値には、記録した値を使う | TX-3、JB-4 |
| 再生の照合 | 同じ WAL から、違う経路で状態を作る。経路は、空の状態からの再生、チェックポイントからの再生、別のノードである。状態の要約が、一致することを確かめる。復元した状態は、その時点までの再生と比べる | TX-1、OP-2、OP-3 |
| 状態の照合 | コミット済みの状態を調べる。制約を満たすこと、索引と行が合うこと、容量が上限を超えないこと、論理時刻がコミット順に必ず大きくなることを確かめる | TX-5、TX-7、EV-9 |
| 配信の照合 | 発行（非同期 Outbox を含む）、配信、決着、バックグラウンド静止の履歴を照らす | EV-1 から EV-12、CR-1 から CR-5、OP-4 |
| 権限の照合 | 同じリクエストを、権限の違う認証情報で送る。成功した場合の対象と結果が、同じであることを確かめる | TN-3 |
| 定義の照合 | オンラインの変更の間、他の照合が通り続けることを確かめる。失敗または強制終了したジョブの後の定義を、変更前の定義と比べる | OP-1 |
| ジョブの照合 | 文が行に当たった回数が、行に残る負荷を使う。回数が、定めた範囲にあることを確かめる。プロセスの強制終了の下でも、確かめる。ジョブの一時停止と、ジョブの強制終了が成功を返した後に、行が変わらないことを確かめる | JB-1、JB-2、JB-3 |
| 停止の照合 | 止めると定めた障害を注入した後に、プロセスが止まること、終了コード、ログの `event` を確かめる。再起動の後に、他の照合が通ることを確かめる | EL-3 |
| 出力の照合 | すべてのエラーとログを調べる。秘密とデータの値には、目印になる値を使い、それが出力に現れないことを確かめる | EL-1、EL-2、EL-4 |
| クラッシュの後の照合 | 止めた後に開いた KV Store を、その適用の記録までのコミット済みのエントリと比べる | SE-1 |
| スナップショットの照合 | 保持したスナップショットを、その位置までのコミット済みのエントリと比べる | SE-2 |
| ストレージエンジンの自己照合 | テスト専用のビルドのストレージエンジンが、ステップと起動のたびに、自分の状態を調べる。違反は `bug_detected` の停止になり、検証ハーネスは、それを違反として数える | SE-3、SE-4、SE-5、SE-7、SE-11 |
| 破損の照合 | 確定したバイト列を書き換え、書き換えた場所を記録する。データの破損の停止は、記録した場所を指す。止まらなかった読み取りは、書き換える前と同じ結果を返す | SE-6 |
| 消したデータの照合 | 規模の検査で、時計を進めた後に、どのファイルも消した行のバイト列を持たないことを確かめる | SE-8 |
| 同じ結果の照合 | 同じ操作の列を 2 回流して、ストレージエンジンのディレクトリの名前の一覧を比べる | SE-9 |
| 失敗の後の照合 | ストレージエンジンのファイルへの書き込みの失敗を注入した後に、そのファイルへの書き込みと削除が、ディスクに届かないことを確かめる | SE-10 |

* 状態の要約は、[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)にある。

合格の基準は、次のとおりである。

| 実行 | 量 | 合格 |
| --- | --- | --- |
| 完了の実行 | 新しい種で、プロセスの強制終了を 10,000 回以上。その Milestone までに足した他の障害を、それぞれ 1,000 回以上 | 違反が 0 件。場面が、すべて 1 回以上起きている |

* 止める点の総当たりでは、1 つの境目で 1 回止めて復旧することを、障害の 1 回と数える。筋書きは種から作り、回数に達するまで筋書きを足す。
  * 理由：1 つの筋書きは、数百の境目を持つ。筋書きを 1 回と数えると、他の障害と比べて、規模が数百倍になる。
* 場面とは、検証ハーネスが狙う状況である。コミットの途中でのプロセスの強制終了、競合によるやり直し、期限切れによる再配信、などである。それぞれの Milestone が、足す場面を挙げる。
* 検証ハーネスは、場面が起きた回数を数える。数え方は、検証ハーネスが決める。外から見えない場面には、テスト専用のビルドの、場面を数える口を使ってよい。
* 設計書が定めていない停止と、`INTERNAL` のエラーは、違反として数える。

検証ハーネスそのものも、確かめる。

* 照合器は、不変条件ごとに、違反を含む履歴を与えるテストを持つ。照合器が、それを違反として報告することを確かめる。
* 不変条件ごとに、それを破る欠陥を 1 つ、テスト専用のビルドに仕込む。欠陥は、サーバーのプロセスが起動するたびに必ず通る経路に置く。欠陥に当たった実際のプロセスの記録を、検証ハーネスが違反として報告することを確かめる。

不変条件の照合を始める Milestone は、次のとおりである。

| 不変条件 | 照合を始める Milestone |
| --- | --- |
| EL-1、EL-2、EL-4 | 1。秘密とデータの種類が増える Milestone で、目印を足す |
| TX-1、TX-2 | 2（エントリの単位）、3（トランザクションの単位）。効果の種類が増える Milestone で、広げる |
| TX-7、EL-3 | 2、50（`stamp` と `after_stamp` によるシャード横断 HLC 進行） |
| TX-3、TX-4 | 3 |
| TX-5 | 3（主キーと `NULL`）、10（ユニーク制約、`CHECK` 制約、索引）、25（Stream・Queue の列型・`TENANT KEY`・`NOT NULL`・`CHECK` 制約）、26（テナント内で定数に定まるリンクの畳み込み）、57（`FOREIGN KEY` 制約と `TENANT KEY` 引数 `@<table><key>` の定数畳み込み）、58（`LINK` 撤去） |
| SE-1 から SE-11 | 4 |
| TN-1、TN-2 | 5（行）、16（イベント）、18（配信）、24（複数の `TENANT TYPE` 間の隔離）、28（非同期 Outbox と宛先格納） |
| TX-6 | 6、24（`TenantKey` ごとの冪等キー分離） |
| SH-1、SH-3、SH-4 | 11（単一ノード内の複数シャードと DDL 分離）、24（`tenant_type_id` を含むバケット配置）、41（Multi-Raft 構成） |
| CL-1 から CL-4 | 26（通常のテーブルの列投影を使う読み取り、封印・書き直しとスケッチ集計。CL-4 の物理消去の規模検査は 29 で全 Store 共通に拡充） |
| OP-1 | 15（テーブルのすぐ終わる変更）、25（Stream・Queue のすぐ終わる変更）、26（列投影を持つテーブルのすぐ終わる変更）、35（DDL のジョブ） |
| EV-1 | 16、18（DLQ）、19（再投入）、25（型付き Stream と Queue）、28（非同期 Outbox） |
| EV-9 | 16、18（DLQ の容量）、25（Queue の容量と Consumer 本体外 `REDRIVE` の `dead_letter_max_bytes` 帰属） |
| EV-5 | 17（読み取りと名前）、18（配信）、25（Queue） |
| EV-2、EV-3、EV-4 | 18、19（`REDRIVE`）、25（Queue と `ack_wait` 期限切れバックオフ） |
| EV-6、EV-7、EV-8 | 18、25（Queue、グローバル対象の `max_delivering`、および 1 シャード配信中 `'INFLIGHT'` 上限 `10,000`） |
| CR-1、CR-2、CR-3、CR-4、CR-5、EV-10 | 20、30（`PAUSE BACKGROUND` / `--quiesce` による静止） |
| TN-4 | 27（遮断中の読み書き・配信停止と `'INFLIGHT'` の `'PENDING'` 返却）、28（遮断中の非同期 Outbox 送受信保留） |
| EV-11 | 28、33（`_caused_by` の引き継ぎ） |
| OP-2、OP-4 | 30、50（`osmia restore` の既定静止）、51（`EVENT`）、53〜55（`TASK` の貸出・写し・定期発火の静止と復元切り口） |
| TN-3 | 31（行・イベント・配信・システムビュー・運用制御）、32（テナントに縛られた JWT） |
| EV-12 | 33 |
| WT-1 から WT-5 | 34（単一ノード）、41（フォロワー／Read-only Learner とスナップショット追いつき）、42（シャード分割・移動） |
| JB-3 | 35（DDL のジョブ）、36（DML のジョブ） |
| JB-1、JB-2、JB-4、JB-5 | 36、55（`TASK` の DDL / DML ジョブ） |
| `EVENT` / `TASK` の不変条件（`TX-1`〜`TX-6`・`TN-1`〜`TN-4`・`OP-1`・`WT-1`〜`WT-5` の拡張と新配信・容量・順序・遮断・自動発火照合） | 51（`EVENT`）、53〜55（`TASK`）、56（旧 `EV-*` の置換完了。`CR-1`〜`CR-5` と `EV-11` は 52 で撤去） |
| OP-3 | 41 |
| SH-2 | 42 |

### 互換性の検査

互換性の検査は、[互換性](design/operations.ja.md#互換性)の約束を確かめる。

* リリースを出すたびに、そのリリースが作ったデータディレクトリとバックアップを保存する。保存したすべてのデータから、起動と復元ができることを確かめる。
* 約束の対象の一覧を、記録として保存する。記録と比べて、追加だけが起きていることを確かめる。
* 記録を凍結するのは、安定版を宣言するときである。それまでは、記録との差を表示するだけにする。

### SDK の契約テスト

SDK の契約テストは、[公式 SDK の契約](design/sdk.ja.md)を確かめる。

* 筋書きは、言語によらない形で `spec/sdk-contract/` に 1 回だけ書く。別リポジトリで管理するすべての言語の公式 SDK（`osmiadb/osmia-go`、`osmiadb/osmia-ts`、`osmiadb/osmia-py` など）が、同じ筋書きをそれぞれの実行器で通る。
* サーバーの側には、本物の `osmia` バイナリ（`--in-memory` の `TestService` による境界応答・期限失効注入を含む）と、決めたとおりにトランスポートエラーや任意の応答列を返す独立した代役サーバーのバイナリをこのリポジトリから配布して使う。

## Milestone の一覧

| 段階 | Milestone | 前提とする Milestone | 並行できる Milestone | 主な設計書 |
| --- | --- | --- | --- | --- |
| 準備 | [0：準備](#milestone-0準備) | — | — | [API](design/api.ja.md) |
| 1：核 | [1：サーバーの骨組み](#milestone-1サーバーの骨組み) | 0 | — | [運用](design/operations.ja.md)、[エラーとログ](design/errors-and-logs.ja.md) |
| | [2：Journal と State Machine](#milestone-2journal-と-state-machine) | 1 | — | [内部アーキテクチャ](design/architecture.ja.md) |
| | [3：一括トランザクション](#milestone-3一括トランザクション) | 2 | — | [トランザクション](design/transactions.ja.md) |
| | [4：ストレージエンジン](#milestone-4ストレージエンジン) | 3 | — | [内部アーキテクチャ](design/architecture.ja.md)、[ストレージエンジン](design/storage-engine.ja.md) |
| | [5：テナント](#milestone-5テナント) | 4 | — | [テナント](design/tenants.ja.md) |
| | [6：対話型トランザクションと冪等キー](#milestone-6対話型トランザクションと冪等キー) | 5 | — | [トランザクション](design/transactions.ja.md)、[CLI](design/cli.ja.md) |
| 2：SQL とテーブル | [7：型](#milestone-7型) | 6 | — | [型](design/types.ja.md) |
| | [8：式と関数](#milestone-8式と関数) | 7 | — | [式と関数](design/expressions.ja.md) |
| | [9：クエリ](#milestone-9クエリ) | 8 | — | [SQL](design/sql.ja.md) |
| | [10：テーブル](#milestone-10テーブル) | 9 | — | [テーブル](design/tables.ja.md)、[オブジェクトと名前空間](design/objects.ja.md) |
| | [11：シャード抽象と DDL 分離](#milestone-11シャード抽象と-ddl-分離) | 10 | — | [高可用性構成](design/high-availability.ja.md)、[内部アーキテクチャ](design/architecture.ja.md)、[テナント](design/tenants.ja.md) |
| | [12：ページング](#milestone-12ページング) | 11 | — | [API](design/api.ja.md)、[SQL](design/sql.ja.md)、[CLI](design/cli.ja.md) |
| | [13：単一列ビットマップ索引](#milestone-13単一列ビットマップ索引) | 12 | 16〜19（M12 完了後） | [テーブル](design/tables.ja.md)、[SQL](design/sql.ja.md)、[スキーマの変更](design/schema-changes.ja.md) |
| | [14：Append-Only テーブルと列指向ストレージ](#milestone-14append-only-テーブルと列指向ストレージ) | 13 | 16〜19 | [列指向ストレージ](design/columnar-storage.ja.md)、[式と関数](design/expressions.ja.md) |
| | [15：オンラインのスキーマ変更](#milestone-15オンラインのスキーマ変更) | 14 | 16〜19 | [スキーマの変更](design/schema-changes.ja.md) |
| 3：イベント | [16：Stream と `EMIT`](#milestone-16stream-と-emit) | 12 | 13〜15、21 | [Stream](design/streams.ja.md)、[スキーマの変更](design/schema-changes.ja.md) |
| | [17：時刻指定のイベント](#milestone-17時刻指定のイベント) | 16 | 13〜15、21 | [Stream](design/streams.ja.md) |
| | [18：Consumer の配信と決着](#milestone-18consumer-の配信と決着) | 17 | 13〜15、21 | [Consumer](design/consumers.ja.md) |
| | [19：DLQ の操作と `SEEK`](#milestone-19dlq-の操作と-seek) | 18 | 13〜15、21 | [Consumer](design/consumers.ja.md) |
| | [20：Schedule と、Consumer の一時停止](#milestone-20schedule-とconsumer-の一時停止) | 18、25 | 26、49 | [Schedule](design/schedules.ja.md)、[Consumer](design/consumers.ja.md)、[Queue](design/queues.ja.md)、[SQL](design/sql.ja.md) |
| 2（拡張） | [21：名目型、複合リンク、共有テーブル](#milestone-21名目型複合リンク共有テーブル) | 15 | 16〜19 | [型](design/types.ja.md)、[テーブル](design/tables.ja.md)、[式と関数](design/expressions.ja.md)、[SQL](design/sql.ja.md)、[テナント](design/tenants.ja.md) |
| 2（拡張） | [48：Append-Only テーブルの撤去](#milestone-48append-only-テーブルの撤去) | 21 | 22 | [テーブル](design/tables.ja.md)、[オブジェクトと名前空間](design/objects.ja.md) |
| 1（拡張） | [22：Journal の約束の確定](#milestone-22journal-の約束の確定) | 21 | 23、48 | [内部アーキテクチャ](design/architecture.ja.md) |
| 2（拡張 2） | [23：名前付きパラメータと動的 SQL](#milestone-23名前付きパラメータと動的-sql) | 21、48 | 22 | [SQL](design/sql.ja.md)、[式と関数](design/expressions.ja.md)、[API](design/api.ja.md)、[トランザクション](design/transactions.ja.md) |
| 1（拡張 2） | [24：テナント型とパーティション軸の統一](#milestone-24テナント型とパーティション軸の統一) | 22、23 | — | [型](design/types.ja.md)、[テナント](design/tenants.ja.md)、[内部アーキテクチャ](design/architecture.ja.md)、[高可用性構成](design/high-availability.ja.md)、[API](design/api.ja.md) |
| 3（拡張） | [25：型付き Stream と即時 `ALTER STREAM`](#milestone-25型付き-stream-と即時-alter-stream) | 19、24 | 26 | [Stream](design/streams.ja.md)、[Queue](design/queues.ja.md)、[Consumer](design/consumers.ja.md)、[スキーマの変更](design/schema-changes.ja.md)、[API](design/api.ja.md)、[システムビュー](design/system-views.ja.md) |
| 2（拡張 4） | [49：一括書き込みの行単位エラー捕捉（`ON ROW ERROR SKIP`）](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip) | 25 | 20、26、27、28 | [SQL](design/sql.ja.md)、[API](design/api.ja.md)、[トランザクション](design/transactions.ja.md)、[上限と名前の規則](design/limits.ja.md)、[CLI](design/cli.ja.md) |
| 2（拡張 3） | [26：テーブルの列投影と分析クエリ](#milestone-26テーブルの列投影と分析クエリ) | 24、48 | 20、25、27、28、49 | [テーブル](design/tables.ja.md)、[列指向ストレージ](design/columnar-storage.ja.md)、[式と関数](design/expressions.ja.md)、[SQL](design/sql.ja.md)、[API](design/api.ja.md)、[システムビュー](design/system-views.ja.md) |
| 1（拡張 3） | [27：テナントの遮断と自動採番の設定](#milestone-27テナントの遮断と自動採番の設定) | 20 | 26、49 | [テナント](design/tenants.ja.md)、[テーブル](design/tables.ja.md)、[システムビュー](design/system-views.ja.md) |
| 3（拡張 2） | [28：パーティション横断の非同期 `EMIT`](#milestone-28パーティション横断の非同期-emit) | 27 | 26、49 | [Stream](design/streams.ja.md)、[内部アーキテクチャ](design/architecture.ja.md)、[テナント](design/tenants.ja.md)、[トランザクション](design/transactions.ja.md)、[システムビュー](design/system-views.ja.md) |
| 4：永続性の運用 | [29：ディスクの空き](#milestone-29ディスクの空き) | 20、24〜28、49 | 31、32、45 | [運用](design/operations.ja.md) |
| | [30：バックアップと復元](#milestone-30バックアップと復元) | 29 | 31、32、45 | [運用](design/operations.ja.md) |
| 5：認証、権限、観測 | [31：認証と権限](#milestone-31認証と権限) | 15、20、24〜28、49 | 29、30 | [認証と権限](design/security.ja.md)、[CLI](design/cli.ja.md) |
| | [32：外部の JWT](#milestone-32外部の-jwt) | 31 | 29、30、33〜36、39、45 | [認証と権限](design/security.ja.md) |
| | [33：実行中のクエリと文の統計](#milestone-33実行中のクエリと文の統計) | 20、30、31 | 32、34〜36 | [システムビュー](design/system-views.ja.md) |
| | [34：Watch クエリ](#milestone-34watch-クエリ) | 20、30、31 | 32、33、35、36 | [API](design/api.ja.md)、[システムビュー](design/system-views.ja.md)、[上限と名前の規則](design/limits.ja.md) |
| 6：ジョブとマイグレーション | [35：ジョブと、バックグラウンドの DDL](#milestone-35ジョブとバックグラウンドの-ddl) | 15、20、30、31 | 32〜34 | [ジョブ](design/jobs.ja.md) |
| | [36：DML のジョブとテーブルの TTL](#milestone-36dml-のジョブとテーブルの-ttl) | 29、30、35 | 32〜34、39 | [ジョブ](design/jobs.ja.md)、[テーブル](design/tables.ja.md) |
| 6（再設計） | [50：安全な復元既定とシャード横断順序（`stamp` / `after_stamp`）](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp) | 30、36、39 | 51 | [トランザクション](design/transactions.ja.md)、[運用](design/operations.ja.md)、[API](design/api.ja.md) |
| | [51：`EVENT` の導入と Adjudicator 核からの規則分離](#milestone-51event-の導入と-adjudicator-核からの規則分離) | 34、36、39 | 50 | [EVENT](design/events.ja.md)、[内部アーキテクチャ](design/architecture.ja.md)、[システムビュー](design/system-views.ja.md) |
| | [52：`SCHEDULE` オブジェクトと `EMIT ASYNC` の撤去](#milestone-52schedule-オブジェクトと-emit-async-の撤去) | 50、51 | — | [型](design/types.ja.md)、[トランザクション](design/transactions.ja.md)、[テナント](design/tenants.ja.md) |
| | [57：`FOREIGN KEY`・`@<table><key>`・`Func` と `LET` の導入](#milestone-57foreign-keytablekeyfunc-と-let-の導入) | 52 | — | [テーブル](design/tables.ja.md)、[式と関数](design/expressions.ja.md)、[SQL](design/sql.ja.md)、[システムビュー](design/system-views.ja.md) |
| | [58：`LINK` の完全撤去と文書・ハーネス統一](#milestone-58link-の完全撤去と文書ハーネス統一) | 57 | — | [テーブル](design/tables.ja.md)、[式と関数](design/expressions.ja.md)、[SQL](design/sql.ja.md)、[内部アーキテクチャ](design/architecture.ja.md) |
| | [53：`TASK` 台帳・状態機械・配信の基礎](#milestone-53task-台帳状態機械配信の基礎) | 58 | — | [TASK](design/tasks.ja.md)、[API](design/api.ja.md)、[システムビュー](design/system-views.ja.md) |
| | [54：`TASK` 証明・遮断・運用統合](#milestone-54task-証明遮断運用統合) | 53 | — | [TASK](design/tasks.ja.md)、[テナント](design/tenants.ja.md)、[運用](design/operations.ja.md)、[公式 SDK の契約](design/sdk.ja.md) |
| | [55：`TASK` 自動化（`ON EVENT`・`SCHEDULE` 値型・`TASK` ジョブ）](#milestone-55task-自動化on-eventschedule-値型task-ジョブ) | 54 | — | [TASK](design/tasks.ja.md)、[型](design/types.ja.md)、[式と関数](design/expressions.ja.md)、[ジョブ](design/jobs.ja.md) |
| | [56：旧配信の一括撤去と文書・契約の最終統一](#milestone-56旧配信の一括撤去と文書契約の最終統一) | 55 | — | [EVENT](design/events.ja.md)、[TASK](design/tasks.ja.md)、[テーブル](design/tables.ja.md)、[内部アーキテクチャ](design/architecture.ja.md) |
| 6（続き） | [37：マイグレーション](#milestone-37マイグレーション) | 32、36、56、58 | 45 | [マイグレーション](design/migrations.ja.md)、[CLI](design/cli.ja.md) |
| 7：アップグレードと SDK | [38：バージョンとアップグレード](#milestone-38バージョンとアップグレード) | 30、32、33、37 | 40、45 | [運用](design/operations.ja.md) |
| | [39：公式 SDK](#milestone-39公式-sdk) | 31、33〜35 | 32、36 | [公式 SDK の契約](design/sdk.ja.md) |
| | [40：静的クエリ検証と型付きコード生成](#milestone-40静的クエリ検証と型付きコード生成) | 32、37、39、56、58 | 38、41〜45 | [CLI](design/cli.ja.md)、[公式 SDK の契約](design/sdk.ja.md) |
| 8：高可用性 | [41：Raft による複製](#milestone-41raft-による複製) | 38、39、56 | 40、45 | [高可用性構成](design/high-availability.ja.md) |
| | [42：メンバー変更と復旧](#milestone-42メンバー変更と復旧) | 41 | 40、45 | [高可用性構成](design/high-availability.ja.md) |
| | [43：配布の手順](#milestone-43配布の手順) | 42 | 40、44、45 | [運用](design/operations.ja.md)、[高可用性構成](design/high-availability.ja.md) |
| 9：クライアントと観測 UI | [44：指標の履歴と WebUI](#milestone-44指標の履歴と-webui) | 42、56 | 40、43、45 | [システムビュー](design/system-views.ja.md)、[CLI](design/cli.ja.md) |
| | [45：`osmia sql` の対話シェル](#milestone-45osmia-sql-の対話シェル) | 31、56、58 | 37、38、40〜44 | [CLI](design/cli.ja.md) |
| 10：全体の検証 | [46：全体の検証](#milestone-46全体の検証) | 40、43〜45 | — | すべて |
| 11：英語版 | [47：設計文書の英語版](#milestone-47設計文書の英語版) | 46 | — | [AGENTS.md](../AGENTS.md) |

### 依存関係と並行実行

Milestone の番号は設計書の節を整理するための識別子であり、実行順を 1 本に縛るものではない。各 Milestone は、上の表の「前提とする Milestone」がすべて完了して `main` に入った時点で開始できる。

M12 以降で「どの Milestone が終われば、次にどれを並行して開始できるか」を時系列に並べると、次のとおりである。

```text
■ M12 完了後（2 レーン並行）※M1〜M19・M21 完了済み
  ├─ レーン A：M13 (ビットマップ索引) ─► M14 (Append-Only) ─► M15 (オンライン ALTER) ─► M21 (名目型 / LINK / SHARED)
  └─ レーン B：M16 (Stream) ─► M17 (時刻指定) ─► M18 (Consumer) ─► M19 (DLQ / SEEK)

■ M21 が終わったら開始（2 レーンは変更先がほとんど重ならない）
  ├─ M22 (Journal の約束の確定 / 複数ノードを模擬する境界のテスト)
  └─ M48 (Append-Only テーブルの撤去) ─► M23 (名前付きパラメータ $name / OPTIONAL / ORDER BY SWITCH / EXPLAIN 拡張)

■ M22 + M23 + M48 が終わったら開始
  └─ M24 (テナント型 CREATE TENANT TYPE / TenantKey / パーティション軸の統一)

■ M24 が終わったら開始（2 レーン並行）
  ├─ レーン A2：M26 (テーブルの列投影 / FILL / スケッチ)
  └─ レーン B2：M25 (型付き Stream・Queue / 後置 TENANT KEY / 即時 ALTER / DEFER)
                 ├─► M49 (一括書き込みの行単位エラー捕捉 ON ROW ERROR SKIP / returned_row_indices)
                 └─► M20 (Schedule / Control / Consumer・Queue の一時停止)
                      └─► M27 (テナントの遮断 / 自動採番の設定)
                           └─► M28 (パーティション横断の非同期 EMIT ASYNC INTO / 単一シャード Outbox)

■ M20 + M24〜M28 + M49 がすべて終わったら開始
  └─ レーン C：M29 (ディスクの空き) ─► M30 (バックアップと復元 / 因果整合 PITR)

■ M15 + M20 + M24〜M28 + M49 が終わったら開始（レーン C の完了を待たずに並行できる）
  └─ レーン D：M31 (認証と権限) ─► M32 (外部 JWT)  ※M37・M38・M40 まで後続と並行可

■ M30 + M31 が終わったら開始（3 レーン並行）
  ├─ M33 (クエリ・テナント統計)
  ├─ M34 (Watch クエリ)
  └─ M35 (DDL ジョブ) ─► M36 (DML ジョブ / テーブル TTL)

■ M31 + M33 + M34 + M35 が終わったら開始（M32・M36 と並行可）
  └─ M39 (公式 SDK 契約テスト基盤 / TestService 境界注入 / 仕様バンドル)

■ M36 + M39 が終わったら開始（EVENT / TASK / SCHEDULE 値型への再設計、LINK の解体、旧配信の段階撤去）
  ├─ M50 (osmia restore 既定静止 / stamp・after_stamp) ─┐
  └─ M51 (EVENT / Adjudicator 核からの規則分離) ────────┴─► M52 (SCHEDULE オブジェクト・EMIT ASYNC 撤去)
                                                              └─► M57 (FOREIGN KEY / @<table><key> / Func・|>・LET 導入)
                                                                    └─► M58 (LINK 完全撤去・文書・ハーネス統一)
                                                                          └─► M53 (TASK 台帳・状態機械・配信の基礎)
                                                                                └─► M54 (TASK 証明・遮断・運用統合・SDK 契約)
                                                                                      └─► M55 (TASK 自動化：ON EVENT・SCHEDULE 値型・TASK ジョブ)
                                                                                            └─► M56 (旧配信の一括撤去と文書・契約の最終統一)

■ M32 + M36 + M56 + M58 が終わったら開始（M45 と並行可）
  ├─ M37 (マイグレーション / fmt / lint / auth check / export・import)
  └─ M45 (osmia sql 対話シェル)  ※M46 まで後続と並行可

■ M32 + M37 + M39 + M56 + M58 が終わったら開始（M38・M41〜M45 と並行可）
  └─ M40 (osmia query check 静的検証 / 正規 JSON IR / AI Agent Skill)

■ M30 + M32 + M33 + M37 が終わったら開始（M40・M45 と並行可）
  └─ M38 (バージョンとアップグレード / 公式コンテナイメージ)

■ M38 + M39 + M56 が終わったら開始（M40・M45 とは並行可、ここから本線は直列）
  └─ M41 (Raft による複製) ─► M42 (メンバー変更と復旧) ─┬─► M44 (指標の履歴と WebUI)
                                                          └─► M43 (配布の手順)

■ M40 + M43 + M44 + M45 が終わったら開始
  └─ M46 (全体の検証) ─► M47 (英語版)
```

複数の Milestone を並行して進める場合は、次の規則を守る。

* **完了の判定は `main` 上のすべての完了済み Milestone と合わせて行う。** 並行で進めた 2 つの Milestone は、後から `main` へ統合する側が、先に完了した側のテストと検証ハーネスも含めて通す。
* **共有ハブへの結線は直列にマージする。** `defs/*.txtpb` と `internal/gen/`、`proto/osmia/v1/`、`internal/storage/statemachine/`、`internal/queryprocessor/`、`test/harness/` は複数の Milestone が共通で変更する。並行実行では、下位の独立パッケージの実装と単体テストを同時に進め、共有ハブへの結線と `defs/` の追加は 1 件ずつ `main` へ統合して競合を抑える。
* **特に並行しやすい独立領域：**
  * **Columnar Store と Stream Store の下位実装：** [Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ) および [Milestone 26](#milestone-26テーブルの列投影と分析クエリ)（`internal/storage/columnar` の `.cpart`・ALP・ZoneMap）と、[Milestone 16](#milestone-16stream-と-emit)〜[Milestone 19](#milestone-19dlq-の操作と-seek) および [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)（`internal/storage/stream` の `.seg`・Roaring Bitmap）はパッケージが完全に独立している。
  * **永続性の運用と認証・権限：** [Milestone 29](#milestone-29ディスクの空き)・[Milestone 30](#milestone-30バックアップと復元)（`VFS` の空き容量監視、S3/`file://` の `BackupStore`、`osmia restore`）と、[Milestone 31](#milestone-31認証と権限)・[Milestone 32](#milestone-32外部の-jwt)（トークン・ロール・権限・JWKS 検証器）は責務の層が異なり、並行しやすい。
  * **枝葉の独立 Milestone：** [Milestone 32](#milestone-32外部の-jwt)（外部 JWT）と [Milestone 33](#milestone-33実行中のクエリと文の統計)〜[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)、[Milestone 38](#milestone-38バージョンとアップグレード) と [Milestone 39](#milestone-39公式-sdk)（`spec/sdk-contract/` と代役サーバーおよび `TestService` 境界注入が中心）、[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)（変更先が `internal/cli/` と文書に閉じ、高可用性構成の本線と並行可）、および [Milestone 45](#milestone-45osmia-sql-の対話シェル)（変更先が `internal/cli/` に閉じる）は変更先がほとんど重ならない。

## 準備

### Milestone 0：準備

実装を始めるための土台を作る。

**作るもの**

* 実装に使う言語、主要な部品（SQL のパーサ、ソート済みの KV、Raft、gRPC と Connect）、最初の公式 SDK の言語の選定。ディスク、時計、ネットワークを、テストから差し替えられることを、選ぶ条件に含める（[テスト専用のビルド](#テスト専用のビルド)）。選んだ結果と理由は、[内部アーキテクチャ](design/architecture.ja.md)の参考の節に書く。
* リポジトリの骨組みと CI。1 つのバイナリ `osmia` をビルドする（[起動と設定](design/operations.ja.md#起動と設定)）。
* `osmia.v1` の Protobuf の定義ファイル（[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[テスト用サービス](design/api.ja.md#テスト用サービス)）。
* 定義ファイルから実装のコードを生成する道具（[定義ファイルを正本にする一覧](#定義ファイルを正本にする一覧)）。
* [文書の検査](#文書の検査)と[適合テスト](#適合テスト)の実行器。

**完了の条件**

* 選定の結果が、設計書にある。メンテナーが承認している。
* 文書の検査が通る。
* Protobuf の定義ファイルが、コンパイルできる。
* CI が、きれいな作業ツリーから、バイナリをビルドする。

## 段階 1：核

1 つのノードで、トランザクションを確定し、クラッシュから復旧できるようにする。検証ハーネスを、ここで作る。

### Milestone 1：サーバーの骨組み

何も保存しないサーバーを起動する。検証の手段が、サーバーにつながるようにする。

**作るもの**

* フラグ、環境変数、設定ファイルと、その優先順位（[起動と設定](design/operations.ja.md#起動と設定)）。
* 1 つのポートで受けるエンドポイント（[エンドポイントと認証](design/operations.ja.md#エンドポイントと認証)）。
* `GetServerInfo`（[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)）。
* `--in-memory` と、仮想時計（[開発とテスト](design/operations.ja.md#開発とテスト)、[テスト用サービス](design/api.ja.md#テスト用サービス)）。
* エラーの枠組み（[エラー](design/api.ja.md#エラー)、[エラーの規則](design/errors-and-logs.ja.md#エラーの規則)）。
* ログの枠組み（[ログ](design/errors-and-logs.ja.md#ログ)、[エラーとログの突き合わせ](design/errors-and-logs.ja.md#エラーとログの突き合わせ)）。
* 伝える手段の使い分けと、エラーとログに書かないもの（[伝える手段](design/errors-and-logs.ja.md#伝える手段)、[失敗の分け方](design/errors-and-logs.ja.md#失敗の分け方)、[エラーとログに書かないもの](design/errors-and-logs.ja.md#エラーとログに書かないもの)）。
* `SIGTERM` での止まり方と、終了コード（[起動と設定](design/operations.ja.md#起動と設定)、[終了コード](design/errors-and-logs.ja.md#終了コード)）。
* [テスト専用のビルド](#テスト専用のビルド)の枠組み。

**後に回すもの**

* 認証と TLS（[Milestone 31](#milestone-31認証と権限)）。それまでは、`localhost` だけで待ち受ける。

**完了の条件**

* 適合テストの実行器が、gRPC と HTTP/JSON の両方で、同じ筋書きを流す。
* 設定の 3 つの渡し方と優先順位を確かめる。誤った設定では、定めた終了コードで起動しない。
* `/metrics` の出力が、Prometheus の形式として正しい。
* 出力の照合を、この Milestone から、すべてのテストの出力にかける。
* 規模の検査：リクエストの数を増やしても、`info` 以上のログの行の数が増えない（[量](design/errors-and-logs.ja.md#量)）。

### Milestone 2：Journal と State Machine

規範のアーキテクチャを、SQL なしで通す。この Milestone の検証は、プロセスの中で、境界に対して行う。公開している入り口は、足さない。

**作るもの**

* 4 つの責務と、その境界（[責務と、その境界](design/architecture.ja.md#責務とその境界)）。
* Journal。単一ノード構成のものと、`--in-memory` で使うものを作る。
* State Machine。確定エントリを `LSN` の順に適用し、KV Store と Stream Store の 2 系統へ反映する。
* 単一の `LSN` の時点のチェックポイント（[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)）。復旧は、チェックポイントと WAL から行う。
* 戻らない論理時刻（[時刻](design/transactions.ja.md#時刻)）。
* プロセスを止める場合（[プロセスを止める場合](design/errors-and-logs.ja.md#プロセスを止める場合)、[ディスクの空きと書き込みの失敗](design/operations.ja.md#ディスクの空きと書き込みの失敗)）。
* 前方互換な符号化と、フォーマットの版（[アップグレード](design/operations.ja.md#アップグレード)）。
* [境界のテスト](#境界のテスト)。
* [検証ハーネス](#検証ハーネス)の土台。プロセスの強制終了、止める点の総当たり、書き込みの失敗、破損、時計の飛びの注入と、状態の要約、再生の照合である。

**後に回すもの**

* 書き込みを断る閾値（[Milestone 29](#milestone-29ディスクの空き)）。
* フォーマットを切り替える手順（[Milestone 38](#milestone-38バージョンとアップグレード)）。

**完了の条件**

* 境界のテストが、2 つの Journal の両方で通る。
* 止める点の総当たりで、TX-1 と TX-2 を、エントリの単位で照合する。1 つのエントリが持つテーブルの差分とイベントは、どの点で止めても、両方あるか、両方ないかである。
* 書き込みの失敗と、破損の注入で、停止の照合が通る（EL-3）。破損として扱わない場合（[止まり続けるときの復旧](design/errors-and-logs.ja.md#止まり続けるときの復旧)）も、確かめる。
* 再生の照合が通る。
* OS の時計を戻しても、再起動しても、論理時刻が戻らない（TX-7）。
* 符号化に、テスト専用の項目を足す。足す前のバイナリが、その項目を読み飛ばして、同じ状態を作る。
* 場面：グループコミットの途中（書いた後、`fsync` の前）での、プロセスの強制終了。書きかけの WAL の末尾を切り詰める復旧。`fsync` の失敗と、書き込みの I/O エラーでの停止。チェックサムの不一致と、読み取りの I/O エラーでの停止。OS の時計が戻ること。テーブルの差分とイベントの両方を持つエントリ。結果が分からないまま終わった操作。

### Milestone 3：一括トランザクション

最小の SQL で、Serializable なトランザクションを確定する。検証ハーネスを、公開している入り口で動かす。

**作るもの**

* `ExecuteTx` と `Query`（[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[文の送り方](design/sql.ja.md#文の送り方)）。
* 最小の SQL。範囲は、次のとおりである。
  * 文：列と主キーだけの `CREATE TABLE`、`DROP TABLE`、`INSERT ... VALUES`、`SELECT`（`WHERE`、`ORDER BY`、`LIMIT`）、`UPDATE`、`DELETE`（[字句規則](design/sql.ja.md#字句規則)、[`CREATE TABLE`](design/tables.ja.md#create-table)、[主キー](design/tables.ja.md#主キー)、[制約](design/tables.ja.md#制約)、[実行規則](design/sql.ja.md#実行規則)、[行の順序](design/sql.ja.md#行の順序)、[索引の選び方](design/sql.ja.md#索引の選び方)）。
  * 型：`INT64`、`STRING`、`BOOL` と、それぞれの `Nullable`（[`NULL`](design/types.ja.md#null)、[暗黙の型変換の禁止](design/types.ja.md#暗黙の型変換の禁止)、[定数リテラルの型](design/types.ja.md#定数リテラルの型)、[整数と浮動小数点](design/types.ja.md#整数と浮動小数点int64uint64float64)、[文字列とバイト列](design/types.ja.md#文字列とバイト列stringbytes)）。
  * 式：列、リテラル、パラメータ、比較、`AND`、`OR`、`NOT`、整数の `+` と `-`（[算術・比較・論理](design/expressions.ja.md#算術比較論理)、[優先順位](design/expressions.ja.md#優先順位)）。
* KV Store のキーの種類の定義ファイルと、種類が重ならないことの検査（[KV Store の符号化](design/architecture.ja.md#kv-store-の符号化)）。
* スナップショットからの読み取り、書き込みの溜め込み、コミットの検証（[トランザクション](design/transactions.ja.md)、[競合の条件](design/transactions.ja.md#競合の条件)、[スナップショットと範囲の削除](design/architecture.ja.md#スナップショットと範囲の削除)）。
* 一括トランザクションのやり直しと、直列の実行への切り替え（[一括トランザクションのやり直し](design/transactions.ja.md#一括トランザクションのやり直し)）。
* 読み取りの一貫性と、一括トランザクションの結果（[読み取りの一貫性](design/transactions.ja.md#読み取りの一貫性)、[一括トランザクションの結果](design/transactions.ja.md#一括トランザクションの結果)）。
* 文の結果と `assert`（[文の結果](design/sql.ja.md#文の結果)、[`assert`](design/sql.ja.md#assert)）。
* DDL をトランザクションの文として扱う仕組み（[DDL とトランザクション](design/schema-changes.ja.md#ddl-とトランザクション)）。これ以後に足す DDL は、この仕組みに乗る。
* テーブルの削除と、それをまたいで実行していたトランザクションの扱い（[削除](design/schema-changes.ja.md#削除)、[実行中のトランザクションへの影響](design/schema-changes.ja.md#実行中のトランザクションへの影響)）。
* 行、主キーのキー、トランザクションの書き込み、リクエストと応答、SQL の文、1 つの文の作業メモリ、スナップショットを保持できる時間の上限（[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* オブジェクトの名前の規則（[名前の規則](design/limits.ja.md#名前の規則)）。
* `SIGTERM` を受けたときに、実行中のトランザクションを待つ動き。

**後に回すもの**

* `NOW()` と、トランザクションの時刻の規則の確認（[Milestone 8](#milestone-8式と関数)）。時刻の仕組みは、[Milestone 2](#milestone-2journal-と-state-machine) で作ってある。

**完了の条件**

* 検証ハーネスが、並行の一括トランザクションを流す。負荷は、行の間の振替、`assert` を付けた増減、主キーの取り合い、範囲の読み取り、テーブルの作成と削除である。
* TX-1、TX-2、TX-3、TX-4、TX-5（主キーと `NULL`）の照合を始める。
* 場面：コミットの途中での、プロセスの強制終了。複数のトランザクションが 1 回の `fsync` にまとまったコミット。競合によるサーバーのやり直し。直列の実行への切り替え。`TX_CONFLICT` を返した一括トランザクション。結果が分からないまま終わったトランザクション。チェックポイントの途中での、プロセスの強制終了。DDL と DML の並行。同じ名前のテーブルの、同時の作成。
* 仮想時計を進めて、スナップショットを保持できる時間の超過を確かめる。
* 規模の検査：書き込みを続けながら、スナップショットを、保持できる時間いっぱいまで持つ。書き込みの速さを 10 倍にしたときの、消せない古い版が使うディスクの量の増え方が、10 倍を超えない（[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。

### Milestone 4：ストレージエンジン

KV Store のストレージエンジンを、自作のものに替える。設計の節を先に書き、メンテナーの承認を得てから、コードを書く。これ以後の機能は、自作のストレージエンジンの上で作る。

**作るもの**

* KV Store のストレージエンジンの設計の節。規範の節として、設計書に足す。ディスク上のフォーマットとその版、クラッシュの後の一貫性と `fsync` の順、失敗の扱い、バックグラウンドの仕事の方針とその上限、上限、監視指標を定める。2 つか 3 つの設計を、文書の上で比べてから選ぶ。選んだ理由を、節に書く。節は、[ストレージエンジン](design/storage-engine.ja.md)である。
* 設計の節に従うストレージエンジン。`KVStore` の契約を満たす。範囲の削除と、ストレージのスナップショットの規則を守る（[スナップショットと範囲の削除](design/architecture.ja.md#スナップショットと範囲の削除)）。最初の失敗で止まる（[プロセスを止める場合](design/errors-and-logs.ja.md#プロセスを止める場合)、[ディスクの空きと書き込みの失敗](design/operations.ja.md#ディスクの空きと書き込みの失敗)）。
* データディレクトリについての、消したデータが残る時間の上限（[消したデータが残る時間](design/operations.ja.md#消したデータが残る時間)）。消したデータを、残るデータと一緒に持つファイルの書き直しを含む。
* ストレージエンジンの上限と、監視指標。設計の節が定める。
* KV Store を使うすべての呼び出し元の、自作のストレージエンジンへの切り替えと、Pebble の削除。まとめて 1 度に行う。2 つのストレージエンジンを並べて保たず、選ぶ設定も作らない。
* 切り替えが置き換える、他の設計書と契約の記述。切り替えのコードと同じ変更で、書き換える。
  * 上限と名前の規則の「大きさと時間の上限」の、コンパクションを待つ、消した範囲の行と注記。自作のストレージエンジンには、待つ範囲がない。
  * [ディスクの空きと書き込みの失敗](design/operations.ja.md#ディスクの空きと書き込みの失敗)の、ディレクトリの中の名前の変更の順を残すファイルシステムの条件。自作のストレージエンジンは、この条件を要らない。
  * 運用の「監視指標」の `osmia_deleted_ranges_waiting`。自作のストレージエンジンの監視指標が、これに替わる。設計書の新しい監視指標と、決まった値の一覧は、実装を始めるときに、定義ファイルに移す。
  * [スナップショットと範囲の削除](design/architecture.ja.md#スナップショットと範囲の削除)の、古い部品の操作を名指す文。古い部品を説明する参考の節（[技術選定](design/architecture.ja.md#技術選定)、[外部の部品の障害](design/architecture.ja.md#外部の部品の障害)、[ディレクトリ構成](design/architecture.ja.md#ディレクトリ構成)）。
  * `internal/storage/kv` のパッケージの説明にある `KVStore` の契約と、その契約テスト。
    * 範囲の削除が空ける容量。範囲がまるごと覆うファイルは、その削除のフラッシュが終わり、それより古いスナップショットが開いていなければ、ディスクから消える。範囲が一部だけを覆うファイルは、すぐには書き直さず、期限までに書き直す。そのため、削除の直後にファイルを見る契約テストは、先に時計を進める。
    * 容量を遅らせるスナップショット。削除のフラッシュを入れ替えたときに開いているスナップショットが、容量を遅らせる。これまでは、削除を書く前のスナップショットだけが、遅らせた。
    * 待つ範囲の数を返す呼び出しは、その上限と一緒になくなる。
    * フラッシュを待つ `Write` は、ストアが壊れたときに、エラーを返す。これまでは、戻らなかった。
  * テスト専用のビルドの名前。`memtable_flushed` は、フラッシュのステップの場面として残る。`reclaim_hold` はなくなる。ストレージエンジンには、ひとりでに動く仕事がなく、テストがステップを進めるためである。

**後に回すもの**

* 書き込みを断る閾値（[Milestone 29](#milestone-29ディスクの空き)）。設計の節は、閾値に使う量、つまりストレージエンジンが最悪の場合に一時的に使う量を定める。
* バックアップのベースのチェックポイント（[Milestone 30](#milestone-30バックアップと復元)）。設計の節は、永続した状態の写しが持つものを定める。
* フォーマットを切り替える手順（[Milestone 38](#milestone-38バージョンとアップグレード)）。ストレージエンジンのファイルは、最初からフォーマットの版を持つ。
* Raft によるチェックポイントの転送と、状態の照合の視点（[Milestone 41](#milestone-41raft-による複製)）。

**完了の条件**

* 設計の節が、設計書にある。メンテナーが承認している。
* リポジトリのどの Go のモジュールも、Pebble に依存しない。
* `internal/storage/kv` の契約テストが、自作のストレージエンジンに対して通る。
* 止める点の総当たりを、ストレージエンジンのすべての書き込みと `fsync` の境目で行う。どの点で止めても、KV Store は、最後のフラッシュまでのバッチをすべて持ち、バッチの一部だけを持つことはない。
* 書き込みの失敗、読み取りの I/O エラー、破損の注入で、停止の照合が通る（EL-3）。失敗の後に、ストレージエンジンの goroutine が、CPU を使い続けない。
* 設計の節が定めるストレージエンジンの不変条件を、検証ハーネスで照合する。不変条件ごとに、それを破る欠陥を 1 つ、テスト専用のビルドに仕込む。欠陥は、サーバーのプロセスが起動するたびに必ず通る経路に置く。欠陥に当たった実際のプロセスの記録を、検証ハーネスが違反として報告することを確かめる。
* ストレージエンジンが、ディスクのバイト列を読む復号は、すべてファズテストの対象である。
* `internal/testkit/leakcheck` に、ストレージエンジンの goroutine を許す項目がない。
* 規模の検査：他の書き込みがないサーバーで、`DROP TABLE` の後、データディレクトリの上限の時間の中で、ディスクの空きが戻る。どのファイルも、消した行のバイト列を持たない。
* 参照のモデル（メモリの上の、整列した map）と、ストレージエンジンに、同じ操作の列を流して、読み取りの結果を比べるテストが通る。操作は、書き込み、フラッシュ、スナップショットを作る・読む・放す、ステップを 1 つ進める、時刻を進める、閉じて開く、である。
* 同じ操作の列を 2 回流して、ストレージエンジンのディレクトリの名前の一覧が同じである（SE-9）。
* 確定したバイト列の書き換えの注入では、書き換えた場所を記録する。その場所を読んだ読み取りがデータの破損として止まることは、正しい結果である。記録にない場所で止まることと、誤ったデータを返すことは、不具合である（SE-6）。
* 乱択の運命の、止める点の総当たりを、ストレージエンジンのディレクトリの名前の変更を順に残す規則なしで行う。
* 場面：フラッシュの途中での、プロセスの強制終了。コンパクションの途中での、プロセスの強制終了。消した範囲のコンパクションと、それより前のスナップショットの並行。フラッシュとコンパクションの失敗。失敗の後に返る、実行中の読み取り。

### Milestone 5：テナント

テナントを、キーの並びと、文の対象に組み込む。これ以後の機能は、最初からテナントごとに働く。

**作るもの**

* `TENANT KEY` と、テナント ID（[宣言](design/tenants.ja.md#宣言)、[テナント ID](design/tenants.ja.md#テナント-id)、[テナントなしのデータ](design/tenants.ja.md#テナントなしのデータ)）（`CREATE TENANT TYPE` によるテナント軸の型付け・`TenantKey { type, id }`・専用 `tenant` 文区分・引数なし `PURGE TENANT` への純化は [Milestone 24](#milestone-24テナント型とパーティション軸の統一)、未完了イベントと非同期 Outbox の未排出検査を伴う `PURGE TENANT [FORCE]` への拡張は [Milestone 28](#milestone-28パーティション横断の非同期-emit) で行う）。
* リクエストの `tenant` と、読み書きできる範囲（[読み書きできる範囲](design/tenants.ja.md#読み書きできる範囲)、[テナント ID を指定したトランザクションの文](design/tenants.ja.md#テナント-id-を指定したトランザクションの文)）。
* テナントごとの主キーと、テナントが異なるトランザクションどうしの競合（[競合の条件](design/transactions.ja.md#競合の条件)）。
* `TRUNCATE TABLE` と、`PURGE TENANT`（[`TRUNCATE` と `PURGE`](design/tenants.ja.md#truncate-と-purge)）。`PURGE TENANT` は、この時点である対象を消す。対象が増える Milestone で、広げる。
* テナント ID に使える文字（[名前の規則](design/limits.ja.md#名前の規則)）。

**後に回すもの**

* `UUID` のテナントキー（[Milestone 7](#milestone-7型)）。
* 認証情報によって決まる規則（[Milestone 31](#milestone-31認証と権限)、[Milestone 32](#milestone-32外部の-jwt)）。それまでは、すべての接続が `admin` である。

**完了の条件**

* TN-1 と TN-2 の照合を、行について始める。
* `PURGE TENANT` が残す範囲の削除が、読み取りに足す費用を測る。`PURGE TENANT` を繰り返して、コンパクションが消す前の範囲の削除の数を 10 倍にする。残ったテナントの行の、主キーによる読み取りと走査の時間の増え方を、完了の実行の結果に出す。この費用の上限は、設計書にないので、合否には使わない。
* テナント ID が異なるトランザクションどうしが、`TENANT KEY` を宣言したテーブルで競合しない。競合の監視指標で確かめる。
* 場面：複数のテナントの、並行のトランザクション。`PURGE TENANT` と、同じテナントへの書き込みの並行。`PURGE TENANT` の直後の、プロセスの強制終了。

### Milestone 6：対話型トランザクションと冪等キー

2 つ目の送り方と、再送に対する冪等性を作る。これ以後の機能は、両方の送り方で確かめる。

**作るもの**

* `Transaction`（[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[対話型トランザクションの結果](design/transactions.ja.md#対話型トランザクションの結果)）。接続が切れたときのアボートを含む（`CommitTx.steps` と `CommitTxResult.results` への統一および `CommitTxResult.emits` の廃止は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* 冪等キー（[冪等キー](design/transactions.ja.md#冪等キーidempotency_key)）。一括トランザクションと、対話型トランザクションの両方である（4 つの RPC 種別ごとの記録分離および `BeginTx` の開始項目と `idempotency_fingerprint` の照合は [Milestone 23](#milestone-23名前付きパラメータと動的-sql)、遮断中テナントでの `TENANT_FENCED` 照合は [Milestone 27](#milestone-27テナントの遮断と自動採番の設定)、再生時の権限照合は [Milestone 31](#milestone-31認証と権限) で行う）。
* `osmia sql`（[`osmia sql`](design/cli.ja.md#osmia-sql)、[対話型トランザクションでの指定](design/tenants.ja.md#対話型トランザクションでの指定)）。リモート操作コマンドの共通オプションと、終了コードを含む（[共通オプションと環境変数](design/cli.ja.md#共通オプションと環境変数)、[安全規則と終了コード](design/cli.ja.md#安全規則と終了コード)）（`BEGIN CATALOG` の分離・入力時即時静的検査と対話モードのアボート済みトランザクション状態は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* 適合テストの実行器が、同じ筋書きを、一括と対話型の両方で流す仕組み。

**後に回すもの**

* `--token`、`--tls-ca`、`--insecure`（[Milestone 31](#milestone-31認証と権限)）。
* `osmia sql` からの、運用制御の文（[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)）。
* `osmia sql` の対話モードの複数行編集・構文ハイライト・補完・履歴・`SIGINT` による中断・見やすい表表示（[Milestone 45](#milestone-45osmia-sql-の対話シェル)）。

**完了の条件**

* これまでの筋書きが、対話型トランザクションでも、同じ結果になる。
* 検証ハーネスに、対話型トランザクション、クライアントの切断、冪等キーの再送を加える。TX-6 の照合を始める。
* 場面：対話型トランザクションの競合。コミットを送った後の切断。結果が分からなかったトランザクションの、同じキーでの再送。同じキーの同時のリクエスト。TTL を過ぎた後の再送。進行中の同じキーのトランザクションを待つ開始。テナント ID だけが違う、同じキーのリクエスト。

## 段階 2：SQL とテーブル

SQL の全体と、テーブルの機能を作る。この段階は、規則の数が多い。適合テストと、外の基準との照合が中心になる。

### Milestone 7：型

**作るもの**

* すべての型と、その能力（[型の一覧と能力](design/types.ja.md#型の一覧と能力)）。
* `NULL` の規則（[`NULL`](design/types.ja.md#null)）（式における `Nullable(Array(T))`・`Nullable(Map(K, V))` の許容と保存列における非 `Nullable` コレクション不変条件への直交分離は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* リテラルと型変換（[リテラルと型変換](design/types.ja.md#リテラルと型変換)）（`TIMESTAMP` と `DATE` 間の直接 `CAST` の廃止は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* 各型の値の規則（[各型の詳細仕様](design/types.ja.md#各型の詳細仕様)）（`TIMESTAMP('<tz>')` 型引数と式タイムゾーン伝播の廃止は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* 型の Protobuf と HTTP/JSON での表現（[型の Protobuf 表現](design/api.ja.md#型の-protobuf-表現)）。
* 型の上限（[型の上限](design/limits.ja.md#型の上限)）。
* バイナリに含めるタイムゾーンの規則（[組み込みのデータ](design/operations.ja.md#組み込みのデータ)）。

**後に回すもの**

* 算術（[Milestone 8](#milestone-8式と関数)）。
* ユニーク制約と索引に使う能力（[Milestone 10](#milestone-10テーブル)）。

**完了の条件**

* `CAST` は、型のすべての組について確かめる。
* 外の基準と照らす。IANA Time Zone Database、RFC 3339、RFC 9562、RFC 8785、RFC 4648、JSON の公開のテスト集である。
* 性質を、機械的に作った値で確かめる。
  * 値を文字列にして読み戻すと、元の値になる。
  * 値を Protobuf で送って受け取ると、元の値になる。
  * 比較の結果と、主キーの並びが、一致する。
* 検証ハーネスの負荷に、すべての型の列と、主キーに使えるすべての型の主キーを加える。再生の照合が通る。

### Milestone 8：式と関数

**作るもの**

* 演算子と、優先順位（[演算子](design/expressions.ja.md#演算子)）。各型の算術の規則を含む（[各型の詳細仕様](design/types.ja.md#各型の詳細仕様)）（不在の親や欠損キーにおける空コレクション暗黙変換の廃止は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* 条件式と、評価の順（[条件式](design/expressions.ja.md#条件式)、[評価の順](design/expressions.ja.md#評価の順)）。
* スカラー関数（[スカラー関数](design/expressions.ja.md#スカラー関数)）。
* `NOW()` で見える、トランザクションの時刻の規則（[時刻](design/transactions.ja.md#時刻)）。
* バイナリに含める Unicode のデータ（[組み込みのデータ](design/operations.ja.md#組み込みのデータ)）。

**後に回すもの**

* 集計関数と `unnest`（[Milestone 9](#milestone-9クエリ)）。
* `last_insert_value()`（[Milestone 10](#milestone-10テーブル)）。

**完了の条件**

* 優先順位は、演算子のすべての組について確かめる。
* 評価の順は、「評価しない」と定めた式のエラーが起きないことで確かめる。
* 外の基準と照らす。Unicode Character Database と、独立した任意精度の 10 進数の実装である。
* `uuidv7()` の値が、並行の実行でも、OS の時計を戻しても、生成した順に増える。

### Milestone 9：クエリ

**作るもの**

* 字句規則と、予約語（[字句規則](design/sql.ja.md#字句規則)）。
* SQL のスコープのうち、問い合わせに関わるもの（[SQL のスコープ](design/sql.ja.md#sql-のスコープ)）。サブクエリ、`WITH`、`UNION`、`GROUP BY`、`DISTINCT`、`INSERT ... SELECT`、`RETURNING`、`EXPLAIN` である。
* 実行規則（[実行規則](design/sql.ja.md#実行規則)）。
* 集計関数と、`unnest`（[集計関数](design/expressions.ja.md#集計関数)、[テーブル値関数](design/expressions.ja.md#テーブル値関数)）。

**後に回すもの**

* 索引の自動の選択と、索引についての `EXPLAIN` の表示（[Milestone 10](#milestone-10テーブル)）。この Milestone では、主キーだけを使う。
* `OFFSET` を文法から除くこと（[Milestone 12](#milestone-12ページング)）。

**完了の条件**

* 「持たない」と定めた構文が、エラーになる（[SQL のスコープ](design/sql.ja.md#sql-のスコープ)）。
* 変形による照合が通る。1 つの問い合わせを、結果が同じになるはずの別の形に書き換えて、結果を比べる。問い合わせは、機械的に作る。
  * 例：条件が `TRUE` の行、`FALSE` の行、`NULL` の行に分けた 3 つの結果の和は、条件のない結果と一致する。
* `EXPLAIN` の結果（[`EXPLAIN`](design/sql.ja.md#explain)）と、競合が一致する。範囲を狭めている列の条件に合う行への書き込みは、競合になる。合わない行への書き込みは、競合にならない。
* 検証ハーネスの負荷に、複数のテーブルを読む問い合わせ、サブクエリ、集計を含むトランザクションを加える。直列の実行との照合が通る。

### Milestone 10：テーブル

**作るもの**

* テーブルの機能のすべて（[テーブル](design/tables.ja.md)）。制約、リンク、索引、生成列、自動採番である。テナントごとの一意性と採番を含む。
* リンクの検査とテナントの規則（[リンク](design/tables.ja.md#リンク)、[リンクとテナント](design/tenants.ja.md#リンクとテナント)）。逆向きの索引（[リンクと索引](design/tables.ja.md#リンクと索引)）は、テーブルを作るトランザクションの中で作る（`REF` 列型から `CREATE TYPE` と `LINK` への分離は [Milestone 21](#milestone-21名目型複合リンク共有テーブル) で行う）。
* `JOIN` と、`FROM` の複数の項目を、文法から除く。残すのは、配列の列を行に展開する `unnest` の形だけである（[SQL のスコープ](design/sql.ja.md#sql-のスコープ)、[配列を行に展開する](design/expressions.ja.md#配列を行に展開する)）。
* リンクをたどる `.`、`ARRAY(<query>)`、範囲を狭める `IN (<query>)`、選択リストを評価する時点（[リンクをたどる](design/expressions.ja.md#リンクをたどる)、[入れ子の結果](design/expressions.ja.md#入れ子の結果)、[索引の選び方](design/sql.ja.md#索引の選び方)、[評価の順](design/expressions.ja.md#評価の順)）。
* リンクが指すテーブルの `DROP TABLE`、`DROP SCHEMA`、`TRUNCATE TABLE`、`PURGE TENANT`（[削除](design/schema-changes.ja.md#削除)、[`TRUNCATE` と `PURGE`](design/tenants.ja.md#truncate-と-purge)）。
* 1 つのテーブルを指すリンクの列の上限（[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* 索引の自動の選択、索引についての `EXPLAIN` の表示、索引で狭まる読んだ範囲（[実行規則](design/sql.ja.md#実行規則)、[競合の条件](design/transactions.ja.md#競合の条件)）。
* 名前空間と、名前の一意性（[インスタンスと名前空間](design/objects.ja.md#インスタンスと名前空間)、[名前の一意性](design/objects.ja.md#名前の一意性)）。名前空間の削除を含む（[削除](design/schema-changes.ja.md#削除)）。
* upsert と、`last_insert_value()`（[upsert](design/sql.ja.md#upsert)。`last_insert_value()` は後の変更で廃止）。
* システムビューの枠組みと、定義のビュー（[`system.server`](design/system-views.ja.md#systemserver)、[テーブル・スキーマ](design/system-views.ja.md#テーブルスキーマ)）。

**後に回すもの**

* `ALTER TABLE` と、索引の削除（[Milestone 15](#milestone-15オンラインのスキーマ変更)）。
* すでに行があるテーブルへの、索引と制約の追加（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)）。この Milestone では、テーブルを作ったトランザクションの中でだけ、索引を作れる（[変更できるもの](design/schema-changes.ja.md#変更できるもの)）。
* リンクの `ALTER TABLE`（[変更できるもの](design/schema-changes.ja.md#変更できるもの)）。すぐ終わる変更は [Milestone 15](#milestone-15オンラインのスキーマ変更) で、既存の行を確かめるジョブは [Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl) で作る。
* パスとリンクの作成に要る権限（[リンクと権限](design/security.ja.md#リンクと権限)）。すべての文の権限と同じく、[Milestone 31](#milestone-31認証と権限) で作る。
* `system.statement_stats` の `max_value_bytes` と `max_memory_bytes`（[`system.statement_stats`](design/system-views.ja.md#systemstatement_stats)）。文の統計と同じく、[Milestone 33](#milestone-33実行中のクエリと文の統計) で作る。
* DML のジョブの、塊ごとのリンクの検査、および通常テーブルの行の `TTL`（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。

**完了の条件**

* TX-5 の照合を、ユニーク制約、`CHECK` 制約、リンク、索引に広げる。
* 索引の照合が通る。同じ行を、索引のあるテーブルと、索引のないテーブルに入れる。機械的に作った問い合わせの結果が、一致する。
* 索引で絞り込んだ読み取りが、範囲の外への書き込みと競合しない。
* 自動採番が、並行の挿入で重複しない。アボートと、サーバーのやり直しの後に、番号を使い回さない。
* 検証ハーネスの負荷が、リンクを持つテーブルを、パス、`ARRAY(<query>)`、`IN (<query>)` で読む。直列の実行との照合が通る。
* 場面：同じ値の同時の挿入による、ユニーク制約の取り合い。索引のあるテーブルへの、並行の更新。生成列と `CHECK` 制約を持つ行の、並行の更新。複数のテナントでの、並行の自動採番。
* 場面：親の削除と、その親を指す子の挿入の並行。1 つのテナントの中と、テナントなしのテーブルで確かめる。1 つの `DELETE` による、上司と、その上司を指す部下の削除。テナント ID を指定していない `Query` での、リンクをたどる読み取りと、子の一覧。2 つのテナントが、`AUTO_INCREMENT` の等しいキーを持つ。

### Milestone 11：シャード抽象と DDL 分離

単一ノードの中でも最初から Tenant-Sharded Multi-Raft と同じシャード境界と Meta 領域を通す。これ以後の機能はすべてシャード前提で作る。

**作るもの**

* Meta 領域（カタログ・`ShardMap`）と複数 Data Shard（Shard 0 ＋ 既定 8 個の仮想バケットシャード）の単一ノード内構成、およびテナント付き KV キーへの `bucket_id`（2 バイト）導入（[シャードとテナント配置](design/high-availability.ja.md#シャードとテナント配置)、[責務と、その境界](design/architecture.ja.md#責務とその境界)、[キーの種類](design/architecture.ja.md#キーの種類)）（`tenant_type_id` を含む `(tenant_type_id, bucket_id, tenant_id)` プレフィックスへの拡張は [Milestone 24](#milestone-24テナント型とパーティション軸の統一) で行う）。
* ノード共有 CommitLog（複数シャードの WAL 追記を 1 回のグループコミット `fsync` に束ねる層）。
* シャード単位のトランザクション境界：テナント付き Tx / `Query` からの非テナントテーブル参照・書き込みの禁止（`SHARED` 宣言による読み取り解放は [Milestone 21](#milestone-21名目型複合リンク共有テーブル)）、`CROSS TENANT` 書き込みと全テナント一括書き込み（句なし `TRUNCATE` 等）の禁止、単一テナント書き込みのリクエスト `tenant` 指定への統一（[テナントなしのデータ](design/tenants.ja.md#テナントなしのデータ)、[読み書きできる範囲](design/tenants.ja.md#読み書きできる範囲)、[読み取りの一貫性](design/transactions.ja.md#読み取りの一貫性)）。
* DDL とデータ DML のトランザクション分離、DDL の `ExecuteTx` 専用化、`catalog_version` と `min_catalog_version` の伝播（[DDL とトランザクション](design/schema-changes.ja.md#ddl-とトランザクション)）。
* `x-osmia-catalog-version` / `x-osmia-min-catalog-version` ヘッダ、シャードと CommitLog の監視指標を実装へ追加する（[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[監視指標](design/operations.ja.md#監視指標)）。
* `CROSS TENANT` の読み取り専用 `Query` におけるシャード横断 scatter-gather 実行。

**後に回すもの**

* 複数ノード間の Raft 複製とフォロワー読み取り（[Milestone 41](#milestone-41raft-による複製)）。
* シャードの移動・分割・ピン留め（[Milestone 42](#milestone-42メンバー変更と復旧)）。

**完了の条件**

* SH-1、SH-3、SH-4 の照合を単一ノード複数シャード構成で始める。
* 共有 CommitLog のすべての書き込みと `fsync` の境目で止める点の総当たりを行い、再起動後に全シャードのログが過不足なく復元される（SH-4）。
* DDL トランザクション完了直後に別トランザクションで `INSERT` を連続実行しても、常に新しいスキーマが見える（SH-3）。
* 異なるシャードのテナントどうしの書き込みが、互いに Adjudicator の直列検証を待たずに並行コミットできる。
* 場面：共有 CommitLog のグループコミット途中の強制終了。DDL と DML の混在拒否。テナント付き Tx からの非テナントテーブルアクセス拒否。複数シャードにまたがる `CROSS TENANT` 読み取り `Query`。

### Milestone 12：ページング

`OFFSET` を文法から除き、リクエストの項目によるページングを作る。あわせて、キー順の範囲走査と長いスナップショットの負荷に備えて KV Store のフィルタ方式と Adjudicator の競合検証構造を更新する。

**作るもの**

* `OFFSET` を文法から除き、`SQL_SYNTAX` とする（[SQL のスコープ](design/sql.ja.md#sql-のスコープ)、[行の順序](design/sql.ja.md#行の順序)）。既存のテストと負荷生成から `OFFSET` を除く。
* `QueryRequest`・`SqlStep` の `page_size` / `page_token` と `QueryResponse`・`StepResult` の `next_page_token` / `prev_page_token` によるページング（一意なキーの自動補完、次のページと前のページ、トークンの検証、キーの順に読める読み取りの走査量上限 `64 MiB`、キーの順に読めない読み取りのページング、選択リストの遅延評価）（[ページング](design/api.ja.md#ページング)、[索引の選び方](design/sql.ja.md#索引の選び方)、[評価の順](design/expressions.ja.md#評価の順)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。通常テーブル（単一テナント・非テナントテーブル）を対象とし、`proto/osmia/v1/database_service.proto` へ反映する。
* `osmia sql` の `--page-size` と `--page-token`（[`osmia sql`](design/cli.ja.md#osmia-sql)）。
* KV Store データファイルのフィルタ方式を Bloom フィルタから **Binary Fuse Filter**（点検索用）および **SuRF**（Succinct Range Filter：プレフィックス・範囲走査用）へ置き換える（[データファイル](design/storage-engine.ja.md#データファイル)）。Binary Fuse Filter は [Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ) の Columnar Store と実装を共有する。
* Adjudicator の conflict history（`CommitHistory`）への **`maxLSN` 拡張 Interval B-Tree** の導入（[整合性・性能・運用を支える内部設計と周辺部品](design/architecture.ja.md#整合性性能運用を支える内部設計と周辺部品)）。厳密な競合粒度と 128 MiB 予算による FIFO 退避規則を変えずに、直列検証を $O(|R| \log N)$ にする。

**後に回すもの**

* Append-Only テーブルのページング（[Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ)）。
* `system.statement_stats` の `max_scan_bytes`（[Milestone 33](#milestone-33実行中のクエリと文の統計)）。
* `FROM <stream>`、`scheduled_events()`、`dead_letters()` のページング（[Milestone 16](#milestone-16stream-と-emit)、[Milestone 17](#milestone-17時刻指定のイベント)、[Milestone 18](#milestone-18consumer-の配信と決着)）。
* 公式 SDK のページング API（[Milestone 39](#milestone-39公式-sdk)）。

**完了の条件**

* `OFFSET` を書いた文が `SQL_SYNTAX` になる。
* 索引の照合：索引を張ったテーブルと、索引のないテーブルに同じ行を入れる。`WHERE` と `ORDER BY`（昇順・降順・`NULL` を含む）を組み合わせた機械生成クエリについて、全ページを次へたどった結果と、前へたどった結果が、どちらのテーブルでも、`ORDER BY` の末尾に主キーを補ったページングなしの結果と一致する。
* キーの順に読めるページングでは、そのページが走査した範囲への並行書き込みが競合になり、範囲の外への書き込みは競合にならない。`EXPLAIN` の行と `TX_CONFLICT` の `metadata` が一致する。
* EL-1 の目印に `page_token` を加える。同値の `ORDER BY` キーをまたぐページ境界、ページ間の行の挿入・削除、`prev_page_token` で前のページを読むこと、`64 MiB` 走査上限での途中返却、キーの順に読めない文のページング、不正・別クエリ・別パラメータ・別テナントの `page_token` の拒否（`INVALID_VALUE`）、`CROSS TENANT` でのページングの拒否（`INVALID_REQUEST`）を適合テストで確かめる。
* KV Store の Binary Fuse Filter と SuRF について、点検索・プレフィックス走査・範囲走査（ユニーク制約、セカンダリ索引、リンク逆引き、ページング）で偽陰性が起きずフィルタ有無で読み取り結果が常に一致すること、同一の操作列で決定論的なファイル名一覧（SE-9）になること、および復号のファズテストが通ることを確かめる。
* 規模の検査：
  * 行数とページ位置を 10 倍にしても、キーの順に読める 1 ページの走査バイト数と作業メモリがページの位置に比例しない。キーの順に読めないページングでは、行数を 10 倍にしても、作業メモリが行数に比例しない。
  * Adjudicator の conflict history に積まれたエントリ数を 10 倍にしても、古いスナップショットのトランザクションに対する競合検証の計算量がエントリ数に比例しない（`maxLSN` 拡張 Interval B-Tree の枝刈り）。
* 場面：ページング途中の対象行の並行挿入・削除。対話型トランザクション内での同一スナップショットページング。`osmia sql --page-size` によるスナップショット保持時間（5 分）を超える連続抽出。

### Milestone 13：単一列ビットマップ索引

複合セカンダリ索引と `CREATE / ALTER / DROP INDEX` 文を廃止し、`CREATE TABLE` 内の単一列 `INDEX (<列>)` 構文および読み取り時に集合演算で結合する単一列ビットマップ索引へ置き換える。

**作るもの**

* **着手の前提計測：** 現在の KV Store 上で 1 テナント・1 テーブルあたり 100 万行および 1 億行での読み書きコストを実測し、内部表現とチャンク設計の妥当性を確かめる。
* `CREATE TABLE` のインライン `INDEX (<列>)` 構文（単一列のみ、名前・`ASC`/`DESC` なし）と、`CREATE / ALTER / DROP INDEX` 文の廃止（[テーブル](design/tables.ja.md#create-table)、[索引](design/tables.ja.md#索引)、[オブジェクトと名前空間](design/objects.ja.md#名前の一意性)）。
* 通常テーブルの内部 Row ID（`(table_id, tenant_id)` ごとの `UINT64` 単調増加カウンタと `row_id -> primary_key` 対応表）および単一列ビットマップ索引（値 → `row_id` ビットマップと `row_id` → 値、`Array(T)` の multi-valued index、リンク構成列の自動単一列ビットマップ索引を含む）（[索引](design/tables.ja.md#索引)、[リンクと索引](design/tables.ja.md#リンクと索引)、[キーの種類](design/architecture.ja.md#キーの種類)）。
* 読み取り時のビットマップ結合（`AND`、`OR`、`NOT`）、`ORDER BY` 列の単一列索引による並べ替え、主キー・`UNIQUE` 全列等価条件の優先規則、複数索引走査の `EXPLAIN` 出力と OCC 競合範囲（[索引の選び方](design/sql.ja.md#索引の選び方)、[`EXPLAIN`](design/sql.ja.md#explain)、[競合の条件](design/transactions.ja.md#競合の条件)）。
* Row ID カウンタの上限（`VALUE_OUT_OF_RANGE`）、ビットマップ作業メモリの計上（`64 MiB`）、ページング走査上限との統合、およびチェックポイント・状態の要約・`PURGE TENANT`・`TRUNCATE TABLE`・`DROP TABLE` への反映（[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)、[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)）。
* 定義ファイルの更新：`defs/statements.txtpb`（`CREATE / ALTER / DROP INDEX` の削除）、`defs/systemviews.txtpb`（`system.indexes` を `column_name` 主体へ変更）、`defs/keys.txtpb`（Row ID カウンタ・対応表・ビットマップ索引のキー種類）。

**後に回すもの**

* 既存テーブルへの `ALTER TABLE ... ADD / DROP / REBUILD INDEX (<列>)` と `DROP COLUMN` 時の自動削除（[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)）。
* Append-Only テーブルの `INDEX (<列>)`（[Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ)）。

**完了の条件**

* `CREATE INDEX` / `ALTER INDEX` / `DROP INDEX`、および重複した `INDEX (<列>)`・単一列主キーや自動索引を持つ `REF` 列への `INDEX (<列>)` が拒否される（`REF` の廃止と `LINK` 自動索引・明示 `INDEX` の共有化は [Milestone 21](#milestone-21名目型複合リンク共有テーブル)）。
* 索引の照合：単一列索引（通常列、`Array(T)`、`REF` 自動索引）を持つテーブルと持たないテーブルに同じ行を入れ、`AND` / `OR` / `NOT`、範囲条件、`has` / `has_any` / `has_all`、`ORDER BY`（昇順・降順・`NULL` を含む）、ページングを組み合わせた機械生成クエリの結果が常に一致する（TX-5）。
* 複数の単一列索引を結合する読み書きトランザクションで、いずれかの走査範囲に対する並行書き込みが競合になり、`EXPLAIN` の行と `TX_CONFLICT` の `metadata` が一致する。
* Row ID カウンタと対応表・ビットマップ索引がチェックポイントと状態の要約に含まれ、クラッシュ復旧・再生照合・`PURGE TENANT`・`TRUNCATE TABLE` の前後で整合する。
* 場面：挿入・更新・削除が並行する負荷でのビットマップ更新と `row_id` 非再利用。複数条件のページング途中での行挿入・削除。作業メモリ上限（`64 MiB`）を超える大規模ビットマップ結合での `SIZE_LIMIT_EXCEEDED`。

### Milestone 14：Append-Only テーブルと列指向ストレージ

事実・履歴データ向けの `CREATE APPEND ONLY TABLE` と 3 つ目の Store である Columnar Store を作る。

**前提と並行実行**

* **開始の前提：** [Milestone 13](#milestone-13単一列ビットマップ索引) の完了（インライン `INDEX (<列>)` 構文、単一列索引の `EXPLAIN` と `system.indexes`、[Milestone 12](#milestone-12ページング) のページングと Binary Fuse Filter）。
* **並行できる Milestone：** [Milestone 16](#milestone-16stream-と-emit)〜[Milestone 19](#milestone-19dlq-の操作と-seek)（イベント）。`internal/storage/columnar` と `internal/storage/stream` は完全に独立しており、`defs/`・`statemachine`・`queryprocessor` への結線だけを直列に統合すれば並行して進められる。

**作るもの**

* `CREATE APPEND ONLY TABLE`、`TIME INDEX`、`TTL`、単一列等価検索用の `INDEX (<列>)`、および操作の規則（[Table・Stream・Queue・Schedule](design/objects.ja.md#tablestreamqueueschedule)）（Append-Only テーブルは [Milestone 48](#milestone-48append-only-テーブルの撤去) で除き、履歴のデータは通常のテーブルに入れる）。
* Columnar Store（`.cpart`、内部連番 `_seq` を含む `(tenant_id, time_index, _seq)` 整列、UTC 日パーティション、Row Group、ZoneMap、**Binary Fuse Filter** による索引付き列の等価スキップフィルタ、**ALP** による `FLOAT64` の完全可逆圧縮を含む決定論的列圧縮、Active MemPart、フラッシュ・併合・書き直し・TTL 期限切れ削除ステップ、KV Store マニフェスト単一根への統合、OLTP キャッシュ隔離）（[列指向ストレージ](design/columnar-storage.ja.md)）（Append-Only テーブルの `.cpart` は [Milestone 48](#milestone-48append-only-テーブルの撤去) で除き、[Milestone 26](#milestone-26テーブルの列投影と分析クエリ) で通常のテーブルの列投影として作り直す）。
* 構造化 `AppendBatch`（`ExecuteTxRequest.appends`、`AppendResult`、`appendIndex` / `rowIndex` メタデータ）（[設計方針](design/api.ja.md#設計方針)、[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[エラー](design/api.ja.md#エラー)）（構造化 `AppendBatch` と `appendIndex` の廃止・`SqlStep` への一本化と複数行 `INSERT` / `EMIT` への `rowIndex` 一般化は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* 列バッチによるフィルタ・`GROUP BY` 集計実行器、`TIME INDEX` 走査の早期打ち切り（`ORDER BY <time_index> DESC LIMIT N`）と `ORDER BY <time_index>` のページング、および時系列集計関数（`date_trunc`、`time_bucket`、`date_part`、`percentile`）（[ページング](design/api.ja.md#ページング)、[時刻](design/expressions.ja.md#時刻)、[集計関数](design/expressions.ja.md#集計関数)）（`date_trunc`・`date_part` のタイムゾーン引数必須化・`STRING` 式対応・`DATE` 対応と、`to_date`・`to_timestamp`・`parse_timestamp`・`add_months` の追加は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）。
* Append-Only テーブルの `EXPLAIN`（`filter_indexes` 含む）、OCC 競合規則（`INSERT` / `AppendBatch` 非競合・トランザクション内 `SELECT` 時間範囲競合）、1 行 1 MiB ほかの上限（[`EXPLAIN`](design/sql.ja.md#explain)、[競合の条件](design/transactions.ja.md#競合の条件)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* `system.tables` の Append-Only テーブルの列（[`system.tables`](design/system-views.ja.md#systemtables)）。
* Columnar Store の監視指標（`osmia_columnar_*`）と、KV Store のキーの種類 `columnar_part`・`columnar_tombstone`・`columnar_seq`（[監視指標](design/operations.ja.md#監視指標)、[キーの種類](design/architecture.ja.md#キーの種類)）。

**後に回すもの**

* `ALTER TABLE` による列追加・削除と `SET TTL` / `DROP TTL`（[Milestone 15](#milestone-15オンラインのスキーマ変更)）。
* 24 時間以内の物理消去の規模検査（[Milestone 29](#milestone-29ディスクの空き)）。
* バックアップと復元での Columnar Store の照合（[Milestone 30](#milestone-30バックアップと復元)）。

**完了の条件**

* CL-1、CL-2、CL-3、CL-4 の照合を始める。
* 通常テーブルの更新と Append-Only テーブルへの `INSERT` / 構造化 `AppendBatch` を同一シャードの同一トランザクションで行い、クラッシュ復旧後も両方あるか両方ないかである（TX-2、CL-1）。
* 同じ操作列を 2 回流したとき、Binary Fuse Filter と ALP 圧縮を含む `.cpart` の SHA-256 ファイル名一覧が完全に一致する（CL-3）。
* Append-Only テーブルの索引の有無で、機械的に作った `=` / `IN` 問い合わせの結果が常に一致する。
* `FLOAT64` の ALP 圧縮が、10 進小数・`NaN`・`±Inf`・`-0.0`・非正規化数・任意ビット列を含む入力に対してビット単位で完全可逆であること、および Binary Fuse Filter・ALP を含む `.cpart` 復号のファズテストが通ることを確かめる。
* `.cpart` の CRC32C 破損注入で、誤った集計結果を返さず `data_corrupted` で停止する。
* 仮想時計を進めて `TTL` 期限切れパーティションが確定エントリ経由で削除され、スナップショット解放後にファイルが消える。
* 場面：MemPart フラッシュ途中の強制終了。併合・書き直しステップと古いスナップショットの並行。`AppendBatch` の途中行での `CHECK_VIOLATION` / `TYPE_MISMATCH`（`appendIndex`・`rowIndex` の返却と全体ロールバック）。`ORDER BY <time_index> DESC LIMIT N` の逆順早期打ち切り。`PURGE TENANT` による単一テナント `.cpart` 即時削除と混在 `.cpart` 書き直し。`date_trunc` の夏時間境界とタイムゾーン変換。`percentile` の作業メモリ上限超過。

### Milestone 15：オンラインのスキーマ変更

通常テーブルと Append-Only テーブルの、すぐ終わるオンラインの `ALTER TABLE` をまとめて作る。

**前提と並行実行**

* **開始の前提：** [Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ) の完了（通常テーブルの単一列ビットマップ索引と Append-Only テーブルの両方のカタログ・物理表現）。
* **並行できる Milestone：** [Milestone 16](#milestone-16stream-と-emit)〜[Milestone 19](#milestone-19dlq-の操作と-seek)（イベント）。

**作るもの**

* 変更できるものと、できないもの（[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[主キーと `TENANT KEY`](design/schema-changes.ja.md#主キーと-tenant-key)）。通常テーブルと Append-Only テーブルの両方の、すぐ終わる操作を対象とする（Append-Only テーブルの `SET TTL` / `DROP TTL` を含む。`TIMESTAMP` のタイムゾーン変更に関する `ALTER COLUMN` 規則の廃止は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で。Append-Only テーブルは [Milestone 26](#milestone-26テーブルの列投影と分析クエリ) で除く）。
* 参照されている列の規則（[参照されている列](design/schema-changes.ja.md#参照されている列)）。
* 実行中のトランザクションへの影響（[実行中のトランザクションへの影響](design/schema-changes.ja.md#実行中のトランザクションへの影響)）。

**後に回すもの**

* `ALTER TABLE` の権限と監査（[Milestone 31](#milestone-31認証と権限)）。
* バックグラウンドで処理する変更（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)）。
* 通常テーブルの行の `TTL` に関する `SET ttl = <timestamp式>` / `SET ttl = NULL`（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。

**完了の条件**

* 検証ハーネスに、DML と並行の `ALTER TABLE` を加える。OP-1 の照合を、すぐ終わる変更について始める。
* 規模の検査：すぐ終わると定めた変更にかかる時間が、テーブルの大きさによらない。
* 場面：`ALTER TABLE` と DML の並行。列の削除をまたいで実行していたトランザクションのコミット。変更を含むトランザクションのアボート。変更のコミットの直後の、プロセスの強制終了。Append-Only テーブルへの列追加・削除・`SET TTL` / `DROP TTL` と並行追記。

## 段階 3：イベント

Stream、Consumer、Schedule を作る。テーブルの更新、イベントの発行、消費の確定が、同じトランザクションで確定する。この段階は [Milestone 12](#milestone-12ページング) の完了時点で開始でき、[Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 15](#milestone-15オンラインのスキーマ変更) と並行して進められる。

### Milestone 16：Stream と `EMIT`

**前提と並行実行**

* **開始の前提：** [Milestone 12](#milestone-12ページング) の完了（シャード境界、カタログ、`FROM <stream>` が使うページングの枠組み）。[Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 15](#milestone-15オンラインのスキーマ変更) の完了を待たずに開始できる。
* **並行できる Milestone：** [Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 21](#milestone-21名目型複合リンク共有テーブル)（テーブルと列指向のレーン）。

**作るもの**

* Stream の定義（[`CREATE STREAM`](design/streams.ja.md#create-stream)）（単一スキーマの型付き列・`TENANT KEY (<列>)`・`CHECK` 制約・即時のオンライン `ALTER STREAM` と共通の `system.columns`・`system.constraints` への刷新は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で行う）。
* DDL の設定項目の書き方（[DDL の設定項目の書き方](design/schema-changes.ja.md#ddl-の設定項目の書き方)）。Stream が最初に使い、以後の Consumer、Schedule、トークンの発行元が共有する。
* イベントの構造（[イベントの構造](design/streams.ja.md#イベントの構造)）。
* `EMIT` 文と、構造化 `Emit`（[`EMIT`](design/streams.ja.md#emit)、[設計方針](design/api.ja.md#設計方針)）（構造化 `Emit` の廃止・`SqlStep` への一本化は [Milestone 23](#milestone-23名前付きパラメータと動的-sql)、`TYPE` / `PAYLOAD` の廃止と対象列明示 `EMIT` への刷新は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)、パーティション横断の `EMIT ASYNC INTO` は [Milestone 28](#milestone-28パーティション横断の非同期-emit)）。
* `FROM <stream>` での読み取りとページング（[Stream を読む](design/streams.ja.md#stream-を読む)、[ページング](design/api.ja.md#ページング)）（`_tenant` を持たない `_` 始まりシステム列への統一は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)）。
* `TRUNCATE STREAM`、Stream の削除、`PURGE TENANT` のイベントへの拡張（[`TRUNCATE` と `PURGE`](design/tenants.ja.md#truncate-と-purge)、[削除](design/schema-changes.ja.md#削除)）。
* テナントの規則のうち、これらの文に関わるもの（[テナント ID を指定していないトランザクションの文](design/tenants.ja.md#テナント-id-を指定していないトランザクションの文)）。
* Table と Stream の関係（[Table・Stream・Queue・Schedule](design/objects.ja.md#tablestreamqueueschedule)）。

**後に回すもの**

* `VISIBLE AT` と `VISIBLE AFTER`（[Milestone 17](#milestone-17時刻指定のイベント)）。
* 24 時間以内の物理消去の規模検査と `DISK_FULL` 時の振る舞い（[Milestone 29](#milestone-29ディスクの空き)）。
* バックアップと復元での Stream Store の照合（[Milestone 30](#milestone-30バックアップと復元)）。
* Stream の権限・監査と、TN-3 のイベントへの拡張（[Milestone 31](#milestone-31認証と権限)）。

**完了の条件**

* 検証ハーネスに、テーブルの更新と `EMIT` を同じトランザクションで行う負荷を加える。行とイベントは、両方あるか、両方ないかである（TX-2）。
* EV-1 と EV-9 の照合を始める。TN-1、TN-2 を、イベントに広げる。
* 同じテナントの中で、`seq` の順が、コミット順と一致する（[同一テナント内での順序](guarantees.ja.md#同一テナント内での順序)）（[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で `_seq` に改名する）。
* 構造化 `Emit` と、同じ内容の `EMIT` 文が、同じイベントを作る。
* 保持の期間は、仮想時計と、時計の注入で確かめる。
* 場面：容量の上限に達した `EMIT` の拒否。古いイベントの削除による受け入れ。保持の期間による削除。1 つのテナントだけが上限に達する。

### Milestone 17：時刻指定のイベント

**前提と並行実行**

* **開始の前提：** [Milestone 16](#milestone-16stream-と-emit) の完了（Stream Store、`EMIT`、ページング）。
* **並行できる Milestone：** [Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 21](#milestone-21名目型複合リンク共有テーブル)。

**作るもの**

* `VISIBLE AT`、`VISIBLE AFTER`、`NAMED`、`ON CONFLICT`、および未可視イベントの `receipt`（[時刻指定のイベント](design/streams.ja.md#時刻指定のイベント)）。
* `CANCEL` 文（[`CANCEL`](design/streams.ja.md#cancel)）（`CANCEL ON <target> { RECEIPT | NAMED }` への統一は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で行う）。
* `scheduled_events()` の読み取り（`receipt` 列を含む）とページング（[Stream を読む](design/streams.ja.md#stream-を読む)、[ページング](design/api.ja.md#ページング)）（[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で `_receipt` に改名する）。
* `system.streams` と `system.stream_tenants` の `scheduled_event_count` と `next_scheduled_at`（[`system.streams`](design/system-views.ja.md#systemstreams)、[`defs/systemviews.txtpb`](../defs/systemviews.txtpb) への反映を含む）（[Milestone 24](#milestone-24テナント型とパーティション軸の統一) で `system.streams` の稼働列は [`system.stream_stats`](design/system-views.ja.md#systemstream_stats) へ分離する）。

**後に回すもの**

* 構造化 `Settlement` と `Settle` での `CANCEL` および `EXTEND`（[Milestone 18](#milestone-18consumer-の配信と決着)）。
* 権限と監査（[Milestone 31](#milestone-31認証と権限)）。

**完了の条件**

* EV-5 の照合を、読み取りと名前について始める。
* 場面：見えるようになる時刻と、コミットの競り合い。`CANCEL` と、見えるようになることの競り合い。同じ名前の、同時の `EMIT`。見える前のプロセスの強制終了と、復旧の後の可視化。OS の時計が戻る。

### Milestone 18：Consumer の配信と決着

**前提と並行実行**

* **開始の前提：** [Milestone 17](#milestone-17時刻指定のイベント) の完了（時刻指定の可視化と `receipt`）。
* **並行できる Milestone：** [Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 21](#milestone-21名目型複合リンク共有テーブル)。

**作るもの**

* Consumer の定義と、フィルタ（[`CREATE CONSUMER`](design/consumers.ja.md#create-consumer)）（`filter` と `unmatched_*` の廃止、`START AT` 句の分離と `SET` 設定句への統一、1 オブジェクト完結の `CREATE QUEUE` への競合ワークキュー分離、グローバル対象の `max_delivering`、`ack_wait` 期限切れバックオフ、および DLQ 保持既定値の無制限化は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で行う）。
* イベントの状態と、`receipt`（[イベントの状態](design/consumers.ja.md#イベントの状態)）。
* `Consume` と `Settle`（[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)）。未可視イベントの `CANCEL` と `EXTEND` を含む（`Settle` RPC の廃止と単一パーティション・対象種別明示の `Extend` RPC への置き換えは [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で行う）。
* 配信と順序（[配信と順序](design/consumers.ja.md#配信と順序)）。テナントの間の公平な配信、`max_delivering_per_tenant`、順序キーによる直列配信、再配信の待ち時間を含む。
* `ACK`、`NAK`、`TERM` の文と、構造化 `Settlement`（`CANCEL` を含む）（[`ACK` / `NAK` / `DEFER` / `TERM`](design/consumers.ja.md#ack--nak--defer--term)、[`CANCEL`](design/streams.ja.md#cancel)）。トランザクション内の構造化 `Settlement` の廃止と対話型 `CommitTx.steps`（`SqlStep`）への一本化は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で、対象明示の `ON <consumer|queue>`・`CANCEL ON <stream|queue> { RECEIPT | NAMED }` と `DEFER` / `max_defer` は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) で作る。
* DLQ と、`dead_letters()` の読み取りとページング（[DLQ](design/consumers.ja.md#dlq)、[ページング](design/api.ja.md#ページング)）。
* `Consume` と `Settle` のテナントの規則（[トランザクションの外の RPC](design/tenants.ja.md#トランザクションの外の-rpc)）（`Settle` の廃止と `Extend` の単一パーティション静的認可への統一は [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) および [Milestone 31](#milestone-31認証と権限) で行う）。
* Consumer の削除と、Consumer が残っている Stream の削除（[削除](design/schema-changes.ja.md#削除)）。
* Stream と Consumer の関係（[Stream・Consumer・Queue・Schedule](design/objects.ja.md#streamconsumerqueueschedule)）。
* Stream Store の順不同 `ACK` 管理とセグメント回収への **Roaring Bitmap** の導入（[順不同の `ACK` とセグメント回収](design/architecture.ja.md#順不同の-ack-とセグメント回収)）。

**後に回すもの**

* `DISK_FULL` 中の `ACK` / `NAK` / `DEFER` / `TERM` 受け入れと 24 時間以内の物理消去の規模検査（[Milestone 29](#milestone-29ディスクの空き)）。
* バックアップと復元での配信状態・DLQ の照合（[Milestone 30](#milestone-30バックアップと復元)）。
* Consumer および `Consume` / `Settle` の権限と監査、TN-3 の配信への拡張（[Milestone 31](#milestone-31認証と権限)）。

**完了の条件**

* 検証ハーネスに、ワーカーの負荷を加える。ワーカーは、受け取ったイベントごとに、テーブルの更新、`EMIT`、`ACK` を、同じトランザクションで行う。
* `ACK` をコミットしたイベントの効果が、テーブルに、ちょうど 1 回だけ現れる。それ以外のイベントの効果は、現れない（[原子性・分離性・永続性](guarantees.ja.md#原子性分離性永続性)）。
* EV-2、EV-3、EV-4、EV-6、EV-7、EV-8 の照合を始める。EV-1、EV-5、EV-9、TN-2 を、配信と DLQ に広げる。
* 期限切れの後に届いた古い決着を、必ず拒否する（[古い処理からの保護](guarantees.ja.md#古い処理からの保護)）。
* テナントの中の配信の順が、見えるようになった順と一致する。時刻指定のイベントを含む。
* 期限と待ち時間は、仮想時計と、時計の注入で確かめる。
* 連続 `ACK` 区間と一部テナントの遅延・`NAK` による疎な未完了が混在する負荷で、Roaring Bitmap による未完了管理・セグメント回収・ブロックコンパクションが正確に動き、直列化・復号の決定論性とファズテストが通ることを確かめる。
* 規模の検査：
  * 未処理のイベントのないテナントを増やしても、プロセスのメモリが増えない。未処理のイベントを持つテナントと順序キーを増やしたときの増え方が、比例を超えない（[配信と順序](design/consumers.ja.md#配信と順序)）。
  * 発行と消費を続けても、ディスクの使用量が増え続けない。決着の順が不同でも、同じである。
* 場面：期限切れによる再配信。期限切れの後に届いた古い決着。決着を含むトランザクションのアボート。配信の上限による DLQ への移動。配信の直後の、プロセスの強制終了。`Consume` の切断。DLQ の上限による削除。設定の変更と、配信の並行。1 つのテナントにイベントが偏る負荷。同時に処理できる数の上限に達したテナント。`NAK` で止まった順序キー。DLQ への移動による、順序キーの再開。テナントなしのイベントと、テナントのイベントの混在。

### Milestone 19：DLQ の操作と `SEEK`

**前提と並行実行**

* **開始の前提：** [Milestone 18](#milestone-18consumer-の配信と決着) の完了（Consumer の状態、配信、`receipt`、DLQ）。
* **並行できる Milestone：** [Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 21](#milestone-21名目型複合リンク共有テーブル)。

**作るもの**

* `REDRIVE` と、`DELETE FROM dead_letters()`（[再投入](design/consumers.ja.md#再投入)、[削除](design/consumers.ja.md#削除)）。
* `osmia dlq redrive` と `osmia dlq delete`（[リモート操作コマンド](design/cli.ja.md#リモート操作コマンド)、[安全規則と終了コード](design/cli.ja.md#安全規則と終了コード)）。

**後に回すもの**

* `REDRIVE`、`DELETE FROM dead_letters()` の権限と監査（[Milestone 31](#milestone-31認証と権限)）。

**完了の条件**

* 検証ハーネスに、`REDRIVE` と DLQ の削除を加える。EV-1、EV-3、EV-4 を、これらの操作に広げる。
* 場面：`REDRIVE` と配信の並行。トランザクションの上限を超える `REDRIVE` の、`LIMIT` による繰り返し。`osmia dlq` の途中での中断。

### Milestone 20：Schedule と、Consumer の一時停止

**前提と並行実行**

* **開始の前提：** [Milestone 18](#milestone-18consumer-の配信と決着)、[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) の完了（推移的に [Milestone 23](#milestone-23名前付きパラメータと動的-sql) の名前付きパラメータ、[Milestone 24](#milestone-24テナント型とパーティション軸の統一) のテナント型、および単一スキーマの型付き Stream と Consumer の定義・配信がそろっていること）。
* **並行できる Milestone：** [Milestone 26](#milestone-26テーブルの列投影と分析クエリ)、[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip)（前提とする [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) の完了時点で、[Milestone 13](#milestone-13単一列ビットマップ索引)〜[Milestone 19](#milestone-19dlq-の操作と-seek) と [Milestone 21](#milestone-21名目型複合リンク共有テーブル)〜[Milestone 24](#milestone-24テナント型とパーティション軸の統一) は完了している）。

**作るもの**

* `Control` RPC（`ControlResponse.changed` を含む）と、運用制御の文の送り方・目標状態への収束とシャード適用確認バリア再確認（[文の送り方](design/sql.ja.md#文の送り方)、[文の結果](design/sql.ja.md#文の結果)）、および `Control` のテナントの規則（[トランザクションの外の RPC](design/tenants.ja.md#トランザクションの外の-rpc)）。`osmia sql` からの送り方（`--tenant` 指定セッションでの `Control` 送信前拒否を含む）と `proto/osmia/v1/database_service.proto` の `ControlResponse.changed` を含む（[`osmia sql`](design/cli.ja.md#osmia-sql)）。
* 自己完結型の `Schedule`：発行先を持たない定義（`CREATE SCHEDULE <schedule> SET cron = ..., ...` と `ALTER SCHEDULE ... SET ...`）、Queue と同じ単一の競合消費状態と専用 DLQ の一体保持、ティック（8 個の基本システム列＋ `_scheduled_at`・`_trigger`、および `DeliveredMessage` の対応フィールド）、Schedule への直接の `Consume`（`SubscribeInit.target`）・`ACK` / `NAK` / `DEFER` / `TERM ON <schedule>`・`Extend`、`unsettled_events(<schedule>)`・`dead_letters(<schedule>)`・`REDRIVE FROM dead_letters(<schedule>)`・`DELETE FROM dead_letters(<schedule>)`、`EMIT INTO <schedule>` と `CANCEL ON <schedule>` の拒否、自動発火（前回の自動発火のティックが未決着の間の `'STILL_RUNNING'` による見送りと、過ぎた予定の時刻の `'MISSED'` を含む）、`TRIGGER SCHEDULE`、`PAUSE SCHEDULE` / `RESUME SCHEDULE`、`DROP SCHEDULE`（[Schedule](design/schedules.ja.md)、[Queue を読む](design/queues.ja.md#queue-を読む)、[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[削除](design/schema-changes.ja.md#削除)）。
* 定義ファイルの更新：`defs/statements.txtpb`（`CREATE / ALTER / DROP / PAUSE / RESUME / TRIGGER SCHEDULE`、`PAUSE / RESUME QUEUE`）、`defs/systemviews.txtpb`（`system.streams` の旧 `cron_*` 列の削除と、静的定義ビュー `system.schedules`（`SET` の設定列）および稼働集計ビュー `system.schedule_stats`（`state`・`paused_at`・`next_at`・`blocked_reason = 'BUFFER_FULL'`・`last_scheduled_at`・`skipped_count`・`last_skip_reason` と、Queue と同じ配信・DLQ の列）の追加）、`defs/metrics.txtpb`（`osmia_stream_cron_*` から `osmia_schedule_*` への置き換え）、`defs/keys.txtpb`（`stream_state` から `schedule_state` への置き換え）。
* Consumer および Queue の一時停止（[一時停止](design/consumers.ja.md#一時停止)、[一時停止](design/queues.ja.md#一時停止)）。
* テスト用サービスの、仮想時計の読み取りと固定（`GetClock`、`FreezeClock`、`UnfreezeClock`）（[テスト用サービス](design/api.ja.md#テスト用サービス)、[開発とテスト](design/operations.ja.md#開発とテスト)）。cron の分の境目と夏時間の切り替えを、`--in-memory` のサーバーに対するテストで確かめるためである。

**後に回すもの**

* ディスクの空きの不足時に Schedule がティックを積むのを待つ場面（[Milestone 29](#milestone-29ディスクの空き)）。
* 復元した DB での Schedule の自動発火・一時停止と Consumer の一時停止の照合（[Milestone 30](#milestone-30バックアップと復元)）。
* `Schedule`・一時停止・`Control` の権限と監査（[Milestone 31](#milestone-31認証と権限)）。

**完了の条件**

* CR-1、CR-2、CR-3、CR-4、CR-5、EV-10 の照合を始める。
* cron 式の予定の時刻を、1 分ずつ調べる単純な計算と照らす。式は、機械的に作る。次の予定の時刻は、`system.schedule_stats` で読む。
* 夏時間の規則を、タイムゾーンの切り替えの前後に時計を合わせて確かめる。切り替えは、IANA Time Zone Database から、機械的に選ぶ。
* `TRIGGER SCHEDULE` が自動発火の状態を変えず、一時停止中でも動作し、冪等キーで重複発火しないことを確かめる。
* 前回の自動発火のティックが未決着の間は次の自動発火を積まずに `'STILL_RUNNING'` として数え、DLQ へ移ったティック、`REDRIVE` で戻したティック、および `TRIGGER SCHEDULE` のティックはこの判定に数えないことを確かめる。
* Schedule に直接つないだワーカーへの配信、決着、再配信、DLQ への移動、再投入、および `EMIT INTO <schedule>`・`CANCEL ON <schedule>` の拒否が、Queue と同じ規則で働くことを適合テストで確かめる。
* テスト用サービスの時計の読み取りと固定の規則を、適合テストで確かめる。時計を固定している間は、OS の時計が進んでも、時刻で決まる遷移が起きない。
* 再起動した DB で、Schedule の自動発火と一時停止、および Consumer の一時停止の規則が成り立つ。ディスクに書く構成で、時計の注入を使う。
* 場面：イベントを出した直後の、プロセスの強制終了。止まっていた間に、複数の予定の時刻が過ぎる。OS の時計が戻る。未決着のティックが `max_bytes` に達した Schedule で、積むのを待つ。前回のティックの処理が予定の間隔より長くかかる。Schedule の一時停止と自動発火の競り合い。`PAUSE SCHEDULE` 中の `TRIGGER SCHEDULE`。Consumer の一時停止と、配信の競り合い。

### Milestone 21：名目型、複合リンク、共有テーブル

`REF` 列型を廃止し、名目スカラー型 `CREATE TYPE` とテーブル要素 `LINK` へ直交分離する。あわせて複数項目射影と 2 列以上スカラーサブクエリ、厳密ビットマップ濃度による関係横断の双方向適応実行とカーソルページング、静的パラメータ型推論と単独 `FROM unnest(?)`、およびマルチテナントからの `SHARED` 共有テーブル参照を単一ノード構成で完成させる。

**前提と並行実行**

* **開始の前提：** [Milestone 15](#milestone-15オンラインのスキーマ変更) の完了（通常テーブル・単一列ビットマップ索引・Append-Only テーブル・オンライン `ALTER TABLE`・ページング・シャード境界がそろっていること）。
* **並行できる Milestone：** [Milestone 16](#milestone-16stream-と-emit)〜[Milestone 19](#milestone-19dlq-の操作と-seek)（イベントのレーン）。

**作るもの**

* `CREATE TYPE` と `DROP TYPE`（順序を持つスカラー 11 型に対する名目型、異種名目型の比較・直接 `CAST` 禁止、リテラル・`?`・`uuidv7()` / `uuidv4()` / `NOW()`・`AUTO_INCREMENT` の透過、名目型と基底スカラー型の間の無書き換え即時 `ALTER COLUMN ... SET DATA TYPE`、`DROP TYPE` の依存検査）（[名目型](design/types.ja.md#名目型)、[インスタンスと名前空間](design/objects.ja.md#インスタンスと名前空間)、[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[削除](design/schema-changes.ja.md#削除)）、および `REF` 列型の廃止。
* テーブル要素 `LINK <リンク名> (<列>, ...) TO <テーブル>`（単一列・複合列・列共有複合リンク、部分 `NULL` 未設定と全列非 `NULL` 時の存在強制、リンク全体が主キー前方一致のときの自動索引 0 本と非一致時の列単位共有単一列ビットマップ自動索引、即時 `DROP LINK` と空テーブルへの `ADD LINK`、上限。なお、素の `LINK` を 3 Store・`SHARED` 横断の非強制パスとし、自動索引を廃止して強整合を構成列の明示 `INDEX (<列>)` を必須とする `LINK ... ENFORCED` へ改める変更は [Milestone 24](#milestone-24テナント型とパーティション軸の統一) で行う）（[リンク](design/tables.ja.md#リンク)、[リンクと索引](design/tables.ja.md#リンクと索引)、[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* ネスト取得と式：2 列以上のスカラーサブクエリ（`Nullable(Struct)`、2 件以上は `VALUE_OUT_OF_RANGE`）、`LINK` と `Struct` の複数項目射影 `x.(a, b AS alias, sub.(c, d))`（`NULL` 短絡および部分 `NULL` 複合リンクの主キー列たどり短絡を含む）、単純な `.` チェーン `a.b.c` の既定末尾列名 `c`、`non_null(x)` 関数（`LINK`・`Nullable(Struct)`・1 列スカラーサブクエリにおける `Array` / `Map` の `Nullable` 持ち上げと `unnest` の非 `Nullable` 配列要求は [Milestone 23](#milestone-23名前付きパラメータと動的-sql) で行う）（[リンクをたどる](design/expressions.ja.md#リンクをたどる)、[入れ子の結果](design/expressions.ja.md#入れ子の結果)、[スカラー関数](design/expressions.ja.md#スカラー関数)）。
* 関係横断の絞り込み・並べ替え・カーソルページング：`table_row` 先頭の `[0x00, row_id]` を読む `BitmapPK` による `pk IN (<query>)` と複合主キー前方一致のビットマップ統合および複合主キー前方一致 `ORDER BY`、厳密ビットマップ濃度による双方向適応実行（$O(\min(|B_{\text{local}}|, |B_{\text{target}}|))$）とビットマップ索引を持たない参照先へのフォールバック、`Nullable` リンク越しの 3 値論理、`ORDER BY s.<link>.<索引列>` の主キータイブレークページング、ページ確定行に対する選択リストパス・相関サブクエリの昇順マルチシーク一括取得（[索引の選び方](design/sql.ja.md#索引の選び方)、[`EXPLAIN`](design/sql.ja.md#explain)、[ページング](design/api.ja.md#ページング)、[整合性・性能・運用を支える内部設計と周辺部品](design/architecture.ja.md#整合性性能運用を支える内部設計と周辺部品)）。
* 静的パラメータ型推論と一括行展開：`Bind` の実行時パラメータ値への先行依存を廃し、SQL の静的文脈（`=`、`IN`、`has` / `has_any` / `has_all`、`INSERT` / `UPDATE` 対象列、`CAST`、`unnest`）のみから `?` の型を確定して要素型が静的に定まらない `?` 配列を非空時も含め `TYPE_MISMATCH` で断ること、および単独 1 項目の `FROM unnest(?) AS u(col1 T1, ...)`（`INSERT` 直結時の型省略を含む）（[パラメータと型推論](design/expressions.ja.md#パラメータと型推論)、[配列を行に展開する](design/expressions.ja.md#配列を行に展開する)）。
* `SHARED` 共有テーブル宣言とテナント指定リクエストからの参照：既定の非テナント表をテナント指定リクエストから遮断したまま、`SHARED` を宣言した通常テーブルだけをテナント指定 `Query`・トランザクションから `SELECT` 可能にすること（書き込みと `LINK` はこの時点では禁止。後置スコープ句 `) [TENANT KEY | SHARED]`・単一 `Global Shard`（`'global'`）＋ `RefKV` 投影・`1 GiB` `shared_data_size` 上限と、既定の非強制 `LINK` 対 `LINK ... ENFORCED` の分離は [Milestone 24](#milestone-24テナント型とパーティション軸の統一) で行う）、トランザクション内の単一スナップショット LSN 固定、適用ストリームからのローカル `CommitHistory` 維持と Data Shard 書き込みコミット時の読取範囲競合検査（[テナントなしのデータ](design/tenants.ja.md#テナントなしのデータ)、[リンクとテナント](design/tenants.ja.md#リンクとテナント)、[読み取りの一貫性](design/transactions.ja.md#読み取りの一貫性)、[競合の条件](design/transactions.ja.md#競合の条件)）。
* 定義ファイルと内部カタログの更新：`defs/sqltypes.txtpb`（`REF` の削除）、`defs/statements.txtpb`（`CREATE TYPE`、`DROP TYPE`）、`defs/functions.txtpb`（`non_null`）、`defs/keys.txtpb`（`descriptor`・`name` の対象への名目型の追加）、`defs/reasons.txtpb`（`objectType` の `"type"`・`"link"`、`REFERENCE_VIOLATION` の `link` メタデータ、`NOT_NULL_VIOLATION` の更新、`keyType` の `"REF"` 削除）、`defs/systemviews.txtpb`（`system.types`、`system.links`、`system.tables.is_shared`、`system.indexes` の自動維持列、`EXPLAIN.key_type` の `'REF'` 削除）、`proto/internal/v1/catalog.proto`。

**後に回すもの**

* `TYPE`・`LINK`・`SHARED` テーブルの権限と監査、およびテナント束縛 JWT からの `SHARED` テーブル `SELECT`（[Milestone 31](#milestone-31認証と権限)、[Milestone 32](#milestone-32外部の-jwt)）。
* すでに行があるテーブルへの `START JOB ALTER TABLE ... ADD LINK ... ENFORCED`（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)）。
* 通常テーブルの行 TTL ワーカーと DML ジョブの塊ごとの `LINK` 検査（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。
* `CREATE TYPE`・`LINK`・`SHARED` を含むマイグレーションと `osmia export` / `osmia import`（[Milestone 37](#milestone-37マイグレーション)）。
* Multi-Raft 複数ノード構成での Global Shard から全ノード `RefKV` への `SHARED` 差分投影（`RefSnapshot`、`RefDelta` `128 MiB`、単調チケット `RefReadIndex`、24 時間 `ref_digest` 照合）（[Milestone 41](#milestone-41raft-による複製)、[Milestone 42](#milestone-42メンバー変更と復旧)）。

**完了の条件**

* `REF(...)` 構文が拒否され、異種名目型どうしの比較と直接 `CAST`（`STRING` 基底を含む）が `TYPE_MISMATCH` になる。規模の検査で、名目型と基底スカラー型の間の `ALTER COLUMN ... SET DATA TYPE` にかかる時間がテーブルの行数によらない。
* 列を共有する複合 `LINK` と部分 `NULL` を持つテーブルで、1 列でも `NULL` なら存在検査が走らず（参照先主キー列へのたどりも `NULL` に短絡し）、全列非 `NULL` なら参照整合性（`REFERENCE_VIOLATION`・`DEPENDENTS_EXIST`）が強制される。主キー前方一致の複合 `LINK` が自動ビットマップ索引を作らず、非一致の `LINK` が列単位で明示 `INDEX` と最大 1 本のビットマップ索引を共有する。
* 2 列以上のスカラーサブクエリ（0 件 `NULL`・1 件 `Struct`・2 件以上 `VALUE_OUT_OF_RANGE`）、`x.(a, b AS alias, sub.(c, d))`、`a.b.c` の末尾列名、短絡評価と組み合わせた `non_null(x)` が適合テストを通る。
* 索引と変形の照合：名目型、単一・複合 `LINK`（`Nullable` を含む）、単一列索引を持つテーブルと索引のない基準クエリに同じ行を入れ、`pk IN (<query>)`、複合主キー前方一致、関係をまたぐ `WHERE`（`AND` / `OR` / `NOT` / `IS NULL`、`|B_local| << |B_target|` と `|B_local| >> |B_target|` の両極端を含む）、`ORDER BY s.<link>.<索引列>`、前後カーソルページングを組み合わせた機械生成クエリの結果が常に一致する（TX-5）。
* 静的文脈からも型指定からも要素型が定まらない `?` 配列が、実行時に非空配列を渡しても `TYPE_MISMATCH` になる。`INSERT INTO ... SELECT ... FROM unnest(?) AS u(...)` で複数列構造体配列の一括挿入ができる。
* テナント指定の `Query`・トランザクションから `SHARED` テーブルを `SELECT` でき、`SHARED` への書き込み・シャードまたぎ `LINK`・`SHARED` を宣言していない非テナントテーブルへのアクセスが拒否される。Shard 0 の `SHARED` テーブル更新とテナント書き込みトランザクションが並行する負荷を検証ハーネスに加え、読取範囲の競合検知と直列の実行との照合（TX-3、TX-4、SH-1）およびチェックポイント再生照合が通る。
* 場面：複合 `LINK` の親削除と子挿入の並行。`|B_target|` が数万件・`|B_local|` が数件の `LIMIT` 付き関係横断クエリが `4 MiB` 読取記録上限に達せず早期打ち切りになること。`ORDER BY s.<link>.<索引列>` の同値親と二重 `NULL` 群（リンク未設定行と参照先列 `NULL` 行）をまたぐ前後ページング。Shard 0 の `SHARED` テーブル更新と、その行を読んでテナントテーブルへ書き込むトランザクションの競合と再試行。

### Milestone 48：Append-Only テーブルの撤去

[Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ) で作った Append-Only テーブル（`CREATE APPEND ONLY TABLE`、`TIME INDEX`、`system.tables.table_kind`）と、その列指向の書き込みの経路を除く。履歴・監査ログ・利用明細は、通常のテーブルに入れる（[Table・Stream・Queue・Schedule](design/objects.ja.md#tablestreamqueueschedule)）。仕様から消えたコードを、後続の Milestone が保守し続けないよう、早い段階で除くためである。通常のテーブルの列投影は、[Milestone 26](#milestone-26テーブルの列投影と分析クエリ) で作り直す。

**前提と並行実行**

* **開始の前提：** [Milestone 21](#milestone-21名目型複合リンク共有テーブル) の完了。
* **並行できる Milestone：** [Milestone 22](#milestone-22journal-の約束の確定)。変更先がほとんど重ならない。重なる部分（State Machine の適用、チェックポイントが写す Store の一覧）は、先に `main` に入った側に、後の側が追従する。[Milestone 23](#milestone-23名前付きパラメータと動的-sql) は既存のすべてのテストを書き直すため、この Milestone の後に始める。

**作るもの**

* Append-Only テーブルの撤去：`CREATE APPEND ONLY TABLE`・`TIME INDEX`・Append-Only テーブルの `TTL` と、その列指向の書き込みの経路（Active MemPart、UTC 日パーティション、`(tenant_id, time_index, _seq)` 整列、`columnar_flushed_lsn`）、`EXPLAIN` の `filter_indexes` と `key_type` の `'TIME_INDEX'`、および `system.tables` の `table_kind`・`time_index_column`・`ttl_interval` を除く。除いた構文は `SQL_SYNTAX` とする。構文解析器だけが受け付けている `CREATE`・`ALTER`・`DROP`・`TRUNCATE TRAIL` も、同じく `SQL_SYNTAX` とする。最初のリリースより前なので、既存の Append-Only テーブルのデータの移行は作らない。
* Columnar Store を、State Machine とチェックポイントから外し、そのパッケージを除く。この Milestone から [Milestone 26](#milestone-26テーブルの列投影と分析クエリ) までは、データシャードの Store は KV Store と Stream Store の 2 つである。
* 定義ファイルと Protobuf の更新：`defs/statements.txtpb`（`CREATE APPEND ONLY TABLE` の除去）、`defs/systemviews.txtpb`（`system.tables` の `table_kind`・`time_index_column`・`ttl_interval`、`EXPLAIN` の `filter_indexes` と `key_type` の `'TIME_INDEX'` の除去）、`defs/reasons.txtpb`（`'TIME_INDEX'` の除去）、`defs/keys.txtpb`（`columnar_part`・`columnar_tombstone`・`columnar_seq`・`columnar_table` の除去）、`defs/metrics.txtpb`（`osmia_columnar_*` の除去）、`defs/testports.txtpb`（Append-Only テーブルと Columnar Store の注入点の除去）、`proto/internal/v1/`。

**後に回すもの**

* 通常のテーブルの列投影と、CL-1〜CL-4 の照合（[Milestone 26](#milestone-26テーブルの列投影と分析クエリ)）。

**完了の条件**

* `CREATE APPEND ONLY TABLE`、`TIME INDEX`、および `CREATE`・`ALTER`・`DROP`・`TRUNCATE TRAIL` が `SQL_SYNTAX` で拒否され、`system.tables` に `table_kind` がない。
* どの操作でも、データディレクトリに `.cpart` ファイルができない。
* 検証ハーネスから Append-Only テーブルの負荷と CL-1〜CL-4 の照合を除き、残りの不変条件とチェックポイント再生照合がすべて通る。

### Milestone 22：Journal の約束の確定

Raft の Journal を作る前に、Journal の約束を、複数のノードで動く Journal でも成り立つ形に確定する。単一ノードの Journal だけを前提にした約束の上に機能を積むと、Store と状態を足すたびに、高可用性構成で直す範囲が増えるためである。Raft の Journal とノード間通信は、[Milestone 41](#milestone-41raft-による複製) で作る。

**前提と並行実行**

* **開始の前提：** [Milestone 21](#milestone-21名目型複合リンク共有テーブル) の完了。
* **並行できる Milestone：** [Milestone 23](#milestone-23名前付きパラメータと動的-sql)、[Milestone 48](#milestone-48append-only-テーブルの撤去)。変更先（Journal、Adjudicator のコミットの待ち方、State Machine の適用、境界のテスト）が、ほとんど重ならない。

**作るもの**

* Journal の約束（[責務と、その境界](design/architecture.ja.md#責務とその境界)）を、次の場合を含む形に改める。
  * 確定する前のエントリは、`LSN` だけでは指せない。リーダーが替わると、別のエントリが同じ `LSN` に入ることがある。同じノードが、同じ `LSN` を 2 つのエントリに与えることもある。エントリを渡した側は、そのエントリが確定したか、失われたかを区別できる。
  * 動いている State Machine が、途中で状態のスナップショットを受け取る。それが含むエントリは、受け取らない。
  * 新しいリーダーが、コミットの検証と読み取りを始めてよい位置を、Journal から知る。
  * リーダーが、読み取りに答える前に、まだリーダーであることを確かめる。
  * 後から加わったノードが、入れられる状態のスナップショットを得る。
* 改めた約束に合わせた、Journal の型と、それを使う Adjudicator、State Machine、2 つの Store（KV Store と Stream Store）の変更。動いている State Machine が途中で状態のスナップショットを受け取ったときに、メモリに持つ状態を作り直すことを含む。
* 複数のノードを 1 つのプロセスの中で決定論的に模擬する Journal と、それに流す境界のテスト（[境界のテスト](#境界のテスト)）。

**後に回すもの**

* Raft の Journal、ノード間通信、Multi-Raft（[Milestone 41](#milestone-41raft-による複製)）。
* 検証ハーネスへの、ノードの停止とネットワークの分断の追加（[Milestone 41](#milestone-41raft-による複製)）。

**完了の条件**

* 改めた Journal の約束を、メンテナーが承認している。
* 境界のテストが、単一ノードのすべての Journal と、複数のノードを模擬する Journal の両方で通る。「作るもの」の 5 つの場合を、それぞれ 1 つ以上の筋書きで、決めた順に起こす。
* 仕込んだ欠陥を、境界のテストが見つける。確定する前の `LSN` だけでコミットを判定する Journal と、途中のスナップショットの後に古い状態を残す State Machine を含む。
* 検証ハーネスの完了の実行と、再生の照合が、これまでどおり通る。

### Milestone 23：名前付きパラメータと動的 SQL

位置指定パラメータ `?`（`repeated Value`）と `ExecuteTxRequest` の固定順 4 配列および構造化変異メッセージ（`AppendBatch`・`EmitMutation`・`Settlement`）を廃止し、未指定（Omitted）・明示 `NULL`・値の 3 状態をワイヤ上で厳密に区別する名前付きパラメータ `$<名前>`（`map<string, Value>`）、データプレーンで一括・対話型が完全に同型な単一順序 `SqlStep` / `StepResult`（`CommitTx.steps` を含む）、Meta Shard 専用の `ExecuteCatalogTx`、ならびにジョブ起動専用の `StartJob`（`START JOB [CROSS TENANT]` 構文・後置 `IN BACKGROUND` の廃止）とジョブ状態操作専用の `ControlJob` へ分離・統一する。あわせて、保存列・列内 `Struct` フィールドでの `Nullable(Array)` / `Nullable(Map)` 禁止（`INVALID_REQUEST`）を保ったまま式評価における暗黙の `NULL → [] / MAP[]` 変換を全廃して `Nullable(Array(T))`・`Nullable(Map(K, V))` を直交許容し、エンジンネイティブの `OPTIONAL` 条件・代入、`<列> IS NOT DISTINCT FROM <式>` と `has(<配列式>, <列>)` のビットマップ索引絞り込み、閉じたラベル分岐 `ORDER BY SWITCH`（分岐別の一意キー自動補完と前後カーソルページング）、ならびに `EXPLAIN` の `optional`・`sort_branch`・`key_ordered` 列と `scheduled_events()` / `dead_letters()` の出力統一を単一ノード構成で完成させる。

**前提と並行実行**

* **開始の前提：** [Milestone 21](#milestone-21名目型複合リンク共有テーブル) と [Milestone 48](#milestone-48append-only-テーブルの撤去) の完了（名目型・複合リンク・`SHARED` テーブル・静的パラメータ型推論がそろい、Append-Only テーブルが除かれていること。この Milestone は既存のすべてのテストを書き直すため、除くテストを書き直さずに済むよう先に撤去する）。
* **並行できる Milestone：** [Milestone 22](#milestone-22journal-の約束の確定)（変更先がほとんど重ならない）。この Milestone は既存のすべてのテストを書き直すため、それ以外の Milestone は並行させない。

**作るもの**

* `TIMESTAMP` 型の純粋化とタイムゾーン・暦関数の明示化：`TIMESTAMP('<tz>')` 型引数（`SQL_SYNTAX`）、式の暗黙タイムゾーン伝播、5 桁年 `10000` と秒未満オフセット切り捨て、`CAST(TIMESTAMP AS DATE)` / `CAST(DATE AS TIMESTAMP)`（`TYPE_MISMATCH`）、および `ALTER COLUMN ... SET DATA TYPE` によるタイムゾーン変更・`DEPENDENTS_EXIST` 検査・OCC 列タイムゾーン追跡を廃止し、`TIMESTAMP` を単一のタイムゾーン非依存の瞬間型（文字列・JSON 出力は常に UTC の `Z`、文字列・リテラル入力はオフセット必須）に統一する。あわせて IANA タイムゾーン名を任意の `STRING` 式（`$<名前>` を含む）で受け取る `to_date(ts, tz)`・`to_timestamp(d, tz)`・`parse_timestamp(s, tz)`（常時 `tz` 検証と曖昧さのない表記揺れ吸収）、`TIMESTAMP` に対する `tz` 必須 3 引数と `DATE` に対する `tz` なし 2 引数へ直交化した `date_trunc`・`date_part`、月末丸め付きの `add_months(d, months)`、ならびに名目型の式を組み込みスカラー関数の引数へ `CAST` なしで渡す規則と、暦の丸め・ずらし（`date_trunc`・`add_months`・`time_bucket`・`± INTERVAL`）での `TIMESTAMP`・`DATE` 基底の名目型の保持および同じ名目型どうしの差を実装し、`defs/sqltypes.txtpb`・`defs/operators.txtpb`（`RESULT_RULE_TIMESTAMP_OF_FIRST` の退役を含む）・`defs/functions.txtpb` を更新する（[`TIMESTAMP`](design/types.ja.md#timestamp)、[明示的な型変換（`CAST`）](design/types.ja.md#明示的な型変換cast)、[文字列との変換](design/types.ja.md#文字列との変換)、[名目型](design/types.ja.md#名目型)、[時刻](design/expressions.ja.md#時刻)、[変更できるもの](design/schema-changes.ja.md#変更できるもの)）。
* `Nullable(Array(T))`・`Nullable(Map(K, V))` の式許容と保存スキーマ不変条件の直交分離：テーブル・Stream・Queue の列定義および列内 `Struct` フィールド定義（`ADD FIELD` と `SET DATA TYPE` を含む）での `Nullable(Array(T))`・`Nullable(Map(K, V))` を `INVALID_REQUEST` で拒否したまま、型の文法と式評価で `Nullable(Array(T))`・`Nullable(Map(K, V))` を許容し、`Nullable(Struct)` のフィールド参照・`LINK` たどり・1 列スカラーサブクエリ・`Map` の参照 `m[k]`・配列添字 `arr[i]`・`CASE` / `NULLIF`・`CAST(NULL | JSON 'null' AS Array | Map)`・式の `$<名前>` 型推論から暗黙の空コレクション変換（`types.NullOf`）を廃止して不在をすべて `NULL` として伝播させる。あわせて `FROM unnest(<式>)` が非 `Nullable` の `Array(T)` のみを受け付ける検査（`Nullable(Array(T))` は `TYPE_MISMATCH`）を実装する（[`NULL`](design/types.ja.md#null)、[明示的な型変換（`CAST`）](design/types.ja.md#明示的な型変換cast)、[配列の添字](design/expressions.ja.md#配列の添字)、[フィールドの参照](design/expressions.ja.md#フィールドの参照)、[リンクをたどる](design/expressions.ja.md#リンクをたどる)、[`Map` の参照](design/expressions.ja.md#map-の参照)、[入れ子の結果](design/expressions.ja.md#入れ子の結果)、[パラメータと型推論](design/expressions.ja.md#パラメータと型推論)、[配列を行に展開する](design/expressions.ja.md#配列を行に展開する)）。
* 名前付きパラメータ `$<名前>`・3 値状態、単一順序 `SqlStep`（`CommitTx.steps` を含む）への一本化、および `ExecuteCatalogTx` / `StartJob`・`ControlJob` の分離：位置指定 `?` と `repeated Value params` を廃止して `QueryRequest`・`SqlStep`・`StartJobRequest`・`ControlJobRequest`・`ControlRequest` の `params` を `map<string, Value>` に統一する。データプレーンは構造化変異メッセージ（`AppendBatch`・`AppendResult`・`EmitMutation`・`EmitResult`・`Settlement` および `CommitTxResult.emits`）を廃止し、`ExecuteTxRequest.steps`・`TransactionRequest.execute`・`CommitTx.steps` を単一順序の `SqlStep`（任意の `Assertion assert` 付き、`INSERT INTO ... SELECT ... FROM unnest($rows)` による一括挿入を含む）および `{ repeated StepResult results; bool replayed; }` へ統一して、エラー位置メタデータを `stepIndex` と複数行 `INSERT` / `EMIT`（複数組 `VALUES` および単独 `FROM unnest($<名前>)`）の `rowIndex` へ整理し、`ExecuteTxRequest` と対話型 `BeginTx` に読取範囲記録を持たない `bool read_only`（`osmia sql` の `BEGIN READ ONLY` を含む）および `Query`・`ExecuteTx`・`BeginTx` 応答の `x-osmia-catalog-version` を加え、即座に完了する DDL（および後の認証・権限）は Meta Shard 専用の `ExecuteCatalogTx`（`osmia sql` の `BEGIN CATALOG` を含む）へ分離し、バックグラウンドジョブの登録は後置 `IN BACKGROUND` を廃止して先頭 `START JOB [CROSS TENANT]` 構文と単一 RPC `StartJob` へ、登録済みジョブの状態操作（`{ PAUSE | RESUME | KILL } JOB`）は任意の `TenantKey tenant` を持つ単一 RPC `ControlJob` へ分離することで、`ExecuteTx` / `Transaction` の全テーブル DML の即時確定性・`ExecuteCatalogTx` の複数文原子性・`Control` の非テナント運用制御境界を純粋に保ちつつ SQL パースによる暗黙の宛先推測と全シャード横断ファンアウトをなくす。キー不在を未指定（Omitted）、`NullValue` を明示 `NULL`、型付き `Value` を値として扱い、種類未設定の空 `Value{}`・文に現れない余分なキー・必須パラメータのキー不在を `INVALID_REQUEST`、パラメータ名の規則違反（63 バイト超過・大文字等）を `INVALID_VALUE` で断る。同一文内の同名パラメータの静的型単一化、4 つの冪等 RPC（`ExecuteTx`・`Transaction`・`ExecuteCatalogTx`・`StartJob`）の記録種別分離と `BeginTx`（任意の 0〜64 バイト `idempotency_fingerprint` を含む、`tag` を除く開始項目）を含む統一リクエスト比較（一括／対話型の相互再生の廃止）、`page_token` のクエリ指紋における UTF-8 バイト順正規化（未指定を表す専用タグを含む）、ならびに `osmia dlq`・`osmia sql`（`BEGIN CATALOG` の各文入力時における構文・カタログ非依存静的検査・文区分検査と空 `BEGIN CATALOG; COMMIT;` の `INVALID_REQUEST` 拒否、`COMMIT` エラー時の `stepIndex` / `sqlOffset` 位置表示、および対話モードのトランザクション内エラー時のアボート済みトランザクション状態）の追従（[設計方針](design/api.ja.md#設計方針)、[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[DDL とトランザクション](design/schema-changes.ja.md#ddl-とトランザクション)、[実行規則](design/sql.ja.md#実行規則)、[`assert`](design/sql.ja.md#assert)、[パラメータと型推論](design/expressions.ja.md#パラメータと型推論)、[ページング](design/api.ja.md#ページング)、[読み取り専用のトランザクション](design/transactions.ja.md#読み取り専用のトランザクション)、[一括トランザクションの結果](design/transactions.ja.md#一括トランザクションの結果)、[対話型トランザクションの結果](design/transactions.ja.md#対話型トランザクションの結果)、[冪等キー](design/transactions.ja.md#冪等キーidempotency_key)、[`osmia sql`](design/cli.ja.md#osmia-sql)、[名前の規則](design/limits.ja.md#名前の規則)）。
* エンジンネイティブの `OPTIONAL` 条件・代入と索引絞り込みの拡張：`WHERE` と `HAVING` の最上位 `AND` 直下に限る `OPTIONAL (<条件>)`（`OR`・`NOT`・括弧内・他の式位置は `SQL_SYNTAX`）と、`UPDATE` および `INSERT ... ON CONFLICT DO UPDATE` の `SET OPTIONAL <列> = <式>`。制御パラメータ集合 $P_i^{	ext{opt}} = P_i \setminus P_{	ext{req}}$ の空集合拒否（バインド時 `INVALID_REQUEST`）と実行時 All-or-Nothing 検査、省略時の索引走査・式／サブクエリ評価・OCC 読取範囲記録の完全スキップ、全 `SET` 項目省略時の `UPDATE` 実行規則（`WHERE` 走査と OCC 読取範囲記録を行い一致件数と `RETURNING` を書き込み 0 バイトで返す）、ならびに通常テーブルの単一列ビットマップ索引／`BitmapPK`（リンク横断を含む）における `<列> IS NOT DISTINCT FROM <式>`（非 `NULL` 時は等価、`NULL` 時は `IS NULL` ビットマップ）および `has(<配列式>, <列>)`（`IN` ビットマップ、空配列は非 `NULL` 行で `FALSE`・`NULL` 行で `UNKNOWN`、`<配列式>` が `NULL` のときは `NOT` の下でも補集合に反転しない全行 `UNKNOWN`）による範囲絞り込み（[オプショナルな条件と代入（`OPTIONAL`）](design/sql.ja.md#オプショナルな条件と代入optional)、[索引の選び方](design/sql.ja.md#索引の選び方)、[索引](design/tables.ja.md#索引)、[競合の条件](design/transactions.ja.md#競合の条件)）。
* 閉じたラベル分岐 `ORDER BY SWITCH`、`EXPLAIN` の `object_type` / `key_type` 直交化、およびエラー `metadata` の統一：`ORDER BY SWITCH $<パラメータ> [DEFAULT '<ラベル>'] WHEN '<ラベル>' THEN <並べ替え項目>, ... END`（`1..64` 分岐、名前の規則に従う一意ラベル、`ELSE` 禁止、未知ラベル・`NULL` は `INVALID_VALUE`、分岐ごとの末尾向き `ASC` / `DESC` に合わせた独立な一意キー自動補完と前後カーソルページング）、`EXPLAIN` 出力への `optional`（`BOOL`）・`sort_branch`（`Nullable(STRING)`）・`key_ordered`（`Nullable(BOOL)`、`page_size > 0` 指定時の最上位走査行および `ORDER BY SWITCH` の各分岐）列の追加、`EXPLAIN.object_type` を `UPPER_SNAKE_CASE` のカタログオブジェクト種別（`'TABLE'`・`'STREAM'`・`'QUEUE'`・`'CONSUMER'`）へ統一したうえでの `scheduled_events()`（`key_type = 'VISIBLE_AT'`）および `dead_letters()`（`key_type = 'DEAD_LETTERED_AT'`、`REDRIVE FROM dead_letters()` と `DELETE FROM dead_letters()` を含む）の `TX_CONFLICT` と 1 対 1 で一致する `EXPLAIN` 行出力、ならびにエラー `metadata` における旧 `table` キーの廃止・`UPPER_SNAKE_CASE` `objectType`・3 階層 `<schema>.<obj>.<member>` `objectName` への統一（[動的な並べ替え（`ORDER BY SWITCH`）](design/sql.ja.md#動的な並べ替えorder-by-switch)、[`EXPLAIN`](design/sql.ja.md#explain)、[ページング](design/api.ja.md#ページング)、[エラー](design/api.ja.md#エラー)）。
* 定義ファイルと Protobuf の更新：`defs/sqltypes.txtpb`（`Array` と `Map` の `nullable: true`）、`proto/osmia/v1/database_service.proto`（`QueryRequest`・`SqlStep`・`StartJobRequest`・`ControlJobRequest`・`ControlRequest` の `map<string, Value> params`、`SqlStep`・`StepResult` による `ExecuteTxRequest.steps` / `ExecuteTxResponse.results` / `TransactionRequest.execute` / `TransactionResponse.step` / `CommitTx.steps` / `CommitTxResult.results` の完全同型化、`ExecuteTxRequest.read_only`、`BeginTx.read_only`、`BeginTx.idempotency_fingerprint`、ならびに `AppendBatch`・`AppendResult`・`EmitMutation`・`EmitResult`・`Settlement`・`CommitTxResult.emits` の廃止、`ExecuteCatalogTx`・`StartJob`・`ControlJob` RPC）、`defs/statements.txtpb`（DDL 区分と `ExecuteCatalogTx`、ジョブ起動区分と `StartJob`、`job_control` 区分と `ControlJob` の対応、後置 `IN BACKGROUND` の廃止）、`defs/reasons.txtpb`（`appendIndex`・`emitIndex`・`settlementIndex`・`table` の退役と `stepIndex`・一般化した `rowIndex` への整理、`UPPER_SNAKE_CASE` `objectType`、`<schema>.<obj>.<member>` `objectName`）、`defs/systemviews.txtpb`（`EXPLAIN` の `optional`・`sort_branch`・`key_ordered`、および `object_type` `'TABLE' | 'STREAM' | 'QUEUE' | 'CONSUMER'` と `key_type` の直交拡張）。

**後に回すもの**

* `system.queries`・`system.statement_stats`・`system.jobs` の文の正規化における `$<名前>` の保持と `INSERT` / `EMIT` の `VALUES` 2 組目以降の折りたたみ（[Milestone 33](#milestone-33実行中のクエリと文の統計)）。
* バックグラウンド `START JOB [CROSS TENANT] UPDATE ...` での `OPTIONAL`（全 `SET` 項目省略時の登録拒否を含む）（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。
* `osmia fmt`・`osmia lint`・マイグレーションでの `$<名前>`・`OPTIONAL`・`ORDER BY SWITCH` の扱い（[Milestone 37](#milestone-37マイグレーション)）。
* 公式 SDK の 3 値名前付きパラメータ API（[Milestone 39](#milestone-39公式-sdk)）と、`osmia query check` および型付きコード生成（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)）。

**完了の条件**

* 旧位置指定 `?` が `SQL_SYNTAX` で拒否され、未指定（キー不在）・明示 `NULL`（`NullValue`）・値の 3 状態、未知キー・必須キー欠落・空 `Value{}` の `INVALID_REQUEST`、同名パラメータの静的型単一化（必須位置と `OPTIONAL` 位置の混在を含む）、`ExecuteTxRequest.steps`・`TransactionRequest.execute`・`CommitTx.steps` での `SqlStep` の任意順実行（`INSERT ... FROM unnest($rows)` 直後の `SELECT` 可視性、`CANCEL` 直後の同名 `EMIT`、`CommitTx.steps` でのコミット時確定列 `RETURNING`、各ステップの `assert`、および `stepIndex` / `rowIndex` メタデータを含む）、`ExecuteTxRequest.read_only` と `BeginTx.read_only`（`read_record` 非記録・書き込み拒否・`dry_run` / `idempotency_key` 併用拒否・`BEGIN READ ONLY`）と `Query` / `ExecuteTx` / `BeginTx` 応答の `x-osmia-catalog-version`、`idempotency_key` の 4 RPC 種別分離・`BeginTx` 開始項目（`idempotency_fingerprint` を含む、`tag` 非依存）比較・マップキー順非依存比較、`osmia sql` の `BEGIN CATALOG` 即時静的検査と対話モードのアボート済みトランザクション状態、ならびに `page_token` 指紋（未指定と `NULL` の区別を含む）が gRPC・HTTP/JSON・CLI の適合テストを通る。
* `OPTIONAL` の省略時に索引走査・0 除算等の式評価・相関サブクエリ・OCC 読取範囲記録が一切行われず（省略した索引列を別トランザクションが並行更新しても `TX_CONFLICT` にならない）、部分指定と $P_i^{\text{opt}} = \emptyset$ が `INVALID_REQUEST` で拒否され、全 `SET` 省略時の `UPDATE` が対象行の OCC 読取範囲記録・一致件数・`RETURNING` を書き込み 0 バイトで返すことを確かめる。
* `CREATE / ALTER` で列および列内 `Struct` フィールドに `Nullable(Array)`・`Nullable(Map)` を指定した文が `INVALID_REQUEST` で拒否され、`Nullable(Struct)` フィールド参照・`LINK` たどり・0 行の 1 列スカラーサブクエリ・欠損キーの `m[k]`・`CAST(NULL | JSON 'null' AS Array | Map)` が空コレクションではなく `NULL`（`Column.type` は `Nullable(Array(...))` / `Nullable(Map(...))`）を返し、`Nullable(Array)` をそのまま渡した `unnest` が `TYPE_MISMATCH` になることを確かめる。
* 索引と変形の照合：通常テーブル（`LINK` 横断を含む）で、`<列> IS NOT DISTINCT FROM $p`（`NULL` と非 `NULL`）、`has($arr, <列>)`（`NULL`・空配列・複数要素、および `NOT` との組み合わせ）、複数の `OPTIONAL` 条件、および `ORDER BY SWITCH`（分岐ごとに `ASC` / `DESC`・キー順走査とヒープ走査が混在する前後カーソルページングを含む）を持つクエリの結果が、索引の有無によらず基準クエリと完全に一致し、`EXPLAIN`（`page_size > 0` を含む）が `optional`・`sort_branch`・`key_ordered` を正確に返す（TX-5）。
* `TIMESTAMP('<tz>')` 構文（`SQL_SYNTAX`）、オフセットなし `TIMESTAMP` リテラル／`CAST(STRING AS TIMESTAMP)`（`INVALID_VALUE`）、および `CAST(TIMESTAMP AS DATE)` / `CAST(DATE AS TIMESTAMP)`（`TYPE_MISMATCH`）が拒否され、`to_date`・`to_timestamp`・`parse_timestamp`（オフセット付き入力に対する不正 `tz` 拒否、夏時間のギャップ・重複拒否、日付のみ入力を含む）・`add_months`・3 引数 `TIMESTAMP` 版および 2 引数 `DATE` 版の `date_trunc` / `date_part`（`$tz` パラメータ指定を含む）が IANA Time Zone Database の夏時間境界と値域端で適合テストと `test/querygen` 同値変形照合を通る。
* 既存の適合テストと検証ハーネスの全負荷を名前付きパラメータ `$<名前>` および純粋 `TIMESTAMP` へ移行し、`OPTIONAL` 条件・部分 `UPDATE`・`ORDER BY SWITCH` を交えた並行トランザクション負荷の下で TX-1〜TX-6 およびチェックポイント再生照合がすべて通る。

### Milestone 24：テナント型とパーティション軸の統一

種類の区別がない文字列テナント ID を廃止し、`CREATE TENANT TYPE` で定義するテナント型と ID の組（`TenantKey { type, id }`）へ統一する。あわせて、DDL を 3 層直交構造（閉じ括弧直後の排他スコープ句 `) [TENANT KEY (<列>) | SHARED]`）へ刷新し、暗黙の全テナント横断スキャンを廃止して `[EXPLAIN] CROSS TENANT <query>` に明示分離し、全非テナントデータ（`GLOBAL` および `SHARED`）を単一の `Global Shard`（`shard_id = 'global'`）で合意しつつ `SHARED` テーブル差分だけを `RefKV`（および `RefCommitHistory` `128 MiB`、インスタンス上限 `1 GiB`）へ投影する構造に統一する。さらに、素の `LINK` を非強制読み取りパスへ統一して同一書き込みシャード通常テーブル間（`GLOBAL -> SHARED` を含む）の強整合を明示の `LINK ... ENFORCED` へ分離し、KV Store・Columnar Store・Stream Store のキー空間とバケット配置を `(tenant_type_id, bucket_id, tenant_id)` へ刷新する。

**前提と並行実行**

* **開始の前提：** [Milestone 22](#milestone-22journal-の約束の確定)、[Milestone 23](#milestone-23名前付きパラメータと動的-sql)、[Milestone 48](#milestone-48append-only-テーブルの撤去) の完了（名目型、改めた Journal の約束、および名前付きパラメータ `$<名前>` がそろい、Append-Only テーブルが除かれていること）。
* **並行できる Milestone：** なし。`TenantKey`、KV Store のテナントキー符号化、カタログ、CLI、および検証ハーネスを横断して更新し、直後の [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) と [Milestone 26](#milestone-26テーブルの列投影と分析クエリ) の共通土台になるため先に完了させる。

**作るもの**

* `CREATE TENANT TYPE [IF NOT EXISTS] <型名> AS { STRING | UUID | INT64 | UINT64 }` とカタログ管理：`system.types.is_tenant`、1 インスタンス最大 64 テナント型の上限（`INVALID_VALUE`）、`AS STRING` テナント型の値構築時（リテラル・`CAST`・パラメータ束縛）のテナント ID 文字集合・長さ検査（`INVALID_VALUE`）、通常の `CREATE TYPE` と `CREATE TENANT TYPE` の不変分離、および `TENANT TYPE` と基底スカラー型の間の無書き換え即時 `SET DATA TYPE` 禁止（[テナント型](design/types.ja.md#テナント型)、[`system.types`](design/system-views.ja.md#systemtypes)、[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* `TenantKey { type, id }` とパーティション配置の統一：通常テーブルの `TENANT KEY (<列>)` を非 `Nullable` の `TENANT TYPE` 列必須へ統一し、`ExecuteTxRequest`・`BeginTx`・`QueryRequest`・`DeliveredMessage` の `tenant` を種類（`<schema>.<type>`）と正規化 ID の組 `TenantKey` に刷新する。`hash(tenant_type_id, canonical_id) mod 1024` によるバケット割り当て、KV Store テナント領域の `(tenant_type_id, bucket_id, tenant_id)` プレフィックス、Columnar Store パーティション・Stream / Consumer 内部キー・`receipt`・冪等キー範囲への `tenant_type_id` 組み込みを行う（[宣言](design/tenants.ja.md#宣言)、[テナント ID](design/tenants.ja.md#テナント-id)、[トランザクションとテナント](design/tenants.ja.md#トランザクションとテナント)、[シャードとテナント配置](design/high-availability.ja.md#シャードとテナント配置)、[キーの種類](design/architecture.ja.md#キーの種類)、[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)）。
* 後置スコープ DDL・`CROSS TENANT <query>`・単一 `Global Shard` ＋ `RefKV` 投影・`LINK ... [ENFORCED]` の直交分離：`CREATE TABLE` のスコープ宣言を閉じ括弧直後の `) [TENANT KEY (<列>) | SHARED]` へ移動して `system.tables` を `scope`・`tenant_type`・`tenant_key_column` に直交化し、テナント省略の通常 `Query` / トランザクションを単一 `Global Shard`（`shard_id = 'global'`。旧 `'shard_0'` を退役し、`GLOBAL` と `SHARED` の同一トランザクション原子的読み書きを解放）に閉じさせ、全テナント横断読取を `Query` RPC 専用の `[EXPLAIN] CROSS TENANT <query>`（非公開 `GLOBAL`・モード ② 専用の `system.*`・`page_size > 0` 混在禁止）へ明示分離し、システムビューもカタログ定義ビュー（Meta Shard `O(1)`）・稼働集計ビュー（`system.table_stats`・`system.stream_stats`・`system.consumer_stats`）・テナント別パーティションビュー（非 `NULL` の `(tenant_type, tenant)` のみを持つ `system.table_tenants`・`system.stream_tenants`・`system.consumer_tenants`、モード ① またはモード ③ `CROSS TENANT`）の 3 実行モードと読み取り専用 `Query` RPC 境界（[Milestone 27](#milestone-27テナントの遮断と自動採番の設定) の `system.auto_increments` のモード ①・② を除く）へ統一する。Global Shard の確定エントリから `SHARED` テーブル差分連鎖（非 DML の索引構築・TTL・`ABSENT` `DeleteRange` を含む `prev_ref_lsn -> last_ref_lsn`）を `RefKV` と `RefCommitHistory`（`128 MiB`）へ投影し、インスタンス合計 `1 GiB` 上限（`SIZE_LIMIT_EXCEEDED`、`limit = "shared_data_size"`）と対話型 `Transaction` の初回 `SHARED` 参照時遅延スナップショット固定を実装する。あわせて通常テーブルで素の `LINK` を非強制パス（正の比較条件のみ双方向引き戻し可、`IS NULL`・`NOT` 引き戻しと参照先索引順 `ORDER BY` は `ENFORCED` 限定）へ統一し、暗黙のリンク自動索引を廃止して、同一書き込みシャードの通常テーブル間（`GLOBAL -> SHARED` を含む。`SHARED -> GLOBAL` は非強制でも禁止）の強整合リンクを構成列の明示 `INDEX (<列>)`（主キー先頭一致および単一列主キー列を除く。参照中の `DROP INDEX` は `DEPENDENTS_EXIST`）を必須とする `LINK ... ENFORCED` に分離する（[シャードとテナント配置](design/high-availability.ja.md#シャードとテナント配置)、[`SHARED` テーブルの参照投影（`RefKV`）](design/architecture.ja.md#shared-テーブルの参照投影refkv)、[テナントなしのデータ](design/tenants.ja.md#テナントなしのデータ)、[読み書きできる範囲](design/tenants.ja.md#読み書きできる範囲)、[リンク](design/tables.ja.md#リンク)、[リンクと索引](design/tables.ja.md#リンクと索引)、[索引の選び方](design/sql.ja.md#索引の選び方)）。
* `LINK ... ENFORCED` の索引の要求からの `TENANT KEY` の列の除外と主キー変更の禁止：強制リンクの構成列と自分の主キーを比べるとき、および構成列の `INDEX (<列>)` を求めるときに、子のテーブルの `TENANT KEY` の列を除く。`DROP INDEX (<列>)` の検査も同じ規則に従う。あわせて、`UPDATE` および `INSERT ... ON CONFLICT DO UPDATE` の `SET` 句で `PRIMARY KEY` の列への代入をバインド時の `INVALID_REQUEST` で静的に禁止し、被参照テーブルに対する `LINK ... ENFORCED` の `DEPENDENTS_EXIST` 検査を親行の `DELETE` のみに純化する（[主キー](design/tables.ja.md#主キー)、[リンクの検査](design/tables.ja.md#リンクの検査)、[リンクと索引](design/tables.ja.md#リンクと索引)）。
* 同一テナント軸の参照規則とテナント操作の純化：`LINK`（既定の非強制および `ENFORCED`）ならびにテナント指定リクエスト内の読み書きにおけるパーティション境界強制、専用 `tenant` 文区分への分離とリクエストの `tenant` のみで対象を決める引数なし `PURGE TENANT`（旧 `<式>` 指定と `EXPLAIN PURGE TENANT` の廃止）、`--tenant <型名>:<ID>`（`OSMIA_TENANT`）と `BEGIN [CATALOG | [READ ONLY] [FOR TENANT <型名> '<ID>']]`（`--tenant` 指定時の `CROSS TENANT` / `BEGIN CATALOG` 拒否を含む）、および `system.table_tenants`・`system.stream_tenants`・`system.consumer_tenants`・`system.auto_increments` の `tenant_type` 列（[文の一覧](design/sql.ja.md#文の一覧)、[リンクとテナント](design/tenants.ja.md#リンクとテナント)、[`TRUNCATE` と `PURGE`](design/tenants.ja.md#truncate-と-purge)、[共通オプションと環境変数](design/cli.ja.md#共通オプションと環境変数)、[`osmia sql`](design/cli.ja.md#osmia-sql)、[システムビュー](design/system-views.ja.md)）。
* 定義ファイルと Protobuf の更新：`defs/statements.txtpb`（`CREATE TENANT TYPE`、`CROSS TENANT`、専用文区分 `tenant` の追加と `PURGE TENANT` の移動）、`defs/systemviews.txtpb`（`system.types.is_tenant`、`system.tables`・`system.streams`・`system.consumers` からの稼働列分離と `system.table_stats`・`system.stream_stats`・`system.consumer_stats` の追加、`system.tables` の `scope`・`tenant_type`・`tenant_key_column`、`system.columns` の `object_type`・`object_name`・`is_nullable` と `table_name` の退役、`system.constraints` の `object_type`・`object_name`・`column_names`・`check_expr` と `table_name`・`definition` の退役、`system.links` の `object_type`・`object_name`・`is_enforced` と `table_name` の退役、`system.indexes` の `object_type`・`object_name`・`Nullable(INT64) key_encoding_version` 化と `table_name`・`is_explicit`・`is_link_auto` の退役（`CREATE APPEND ONLY TABLE` と `system.tables.table_kind` の除去は [Milestone 48](#milestone-48append-only-テーブルの撤去)）、`system.table_tenants`・`system.stream_tenants`・`system.consumer_tenants` の非 `NULL` `(tenant_type, tenant)` 化）、`proto/osmia/v1/database_service.proto`（`TenantKey`）、`proto/internal/v1/`。

**後に回すもの**

* `CREATE STREAM` での `TENANT KEY (<列>)` 宣言と暗黙 `_tenant` なしの型付き Stream 統一（[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)）。
* `FENCE TENANT [REPLACE <式> | FORCE]` / `UNFENCE TENANT [FORCE]` と `CROSS TENANT EXCLUDING FENCED`（[Milestone 27](#milestone-27テナントの遮断と自動採番の設定)）、ならびに `EMIT ASYNC INTO` および未完了イベント・未排出 Outbox を検査する `PURGE TENANT [FORCE]`（[Milestone 28](#milestone-28パーティション横断の非同期-emit)）。
* `GRANT { ANY TENANT | CROSS TENANT SELECT | FENCE | PURGE } ON TENANT TYPE <型名>`（[Milestone 31](#milestone-31認証と権限)）と、外部 JWT 発行元の `tenant_type` + `tenant_claim`（[Milestone 32](#milestone-32外部の-jwt)）。
* `STRING` 列から `AS STRING` の `TENANT TYPE` への `START JOB ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE ...` 検証ジョブ（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)）。
* `ALTER CLUSTER { PIN | UNPIN } TENANT <型名> <式>` と `osmia cluster { pin-tenant | unpin-tenant } <型名>:<ID>`（[Milestone 42](#milestone-42メンバー変更と復旧)）。

**完了の条件**

* 通常の `CREATE TYPE`（非テナント名目型）や生の基底型を `TENANT KEY` に指定した `CREATE TABLE`、64 個を超える `CREATE TENANT TYPE`、`AS STRING` テナント型への不正文字・空文字列・長さ超過の構築、`TENANT TYPE` と基底型の間の即時 `SET DATA TYPE`、`UPDATE` または `INSERT ... ON CONFLICT DO UPDATE` の `SET` での `PRIMARY KEY` 列への代入、異なる `TENANT TYPE` テーブル間の `LINK`、非主キー先頭一致で構成列の明示 `INDEX (<列>)` を欠く `LINK ... ENFORCED` および参照中の列への `DROP INDEX (<列>)`（構成列のうち `TENANT KEY` の列は、索引の要求と `DROP INDEX` の検査から除く）、ならびに `type` を欠く `tenant` 指定や `:` を欠く `--tenant` がすべて定めた `reason`（または CLI 終了コード `3`）で拒否される。
* 複数の `CREATE TENANT TYPE`（例：`shop.shop_id` と `account.customer_id`）に同じ文字列表現の ID（同じ UUID 等）が存在しても、KV Store・Columnar Store・Stream Store・自動採番・単一列ビットマップ索引・`receipt`・`idempotency_key`・`PURGE TENANT` が完全に別テナントとして隔離され、一方への書き込みや `PURGE TENANT` が他方に一切影響しない（TN-1、TN-2、TX-6）。
* 既存の適合テストと検証ハーネスを複数の `TENANT TYPE` が共存する構成に拡張し、並行トランザクション・`SHARED` テーブル参照・`PURGE TENANT`・クラッシュ復旧の下で TX-1〜TX-6、TN-1、TN-2、SH-1、SH-3、SH-4、およびチェックポイント再生照合がすべて通る。

### Milestone 25：型付き Stream と即時 `ALTER STREAM`

Stream の文字列 `TYPE`・`BYTES` ペイロード・`retention = 'WORKQUEUE'`・Consumer のワイルドカード `filter`・暗黙の `_tenant` 列・DB 予約 `_headers` キーを廃止し、1 対多の不変配信ログ **Stream**（＋ `START AT` を外出しした独立カーソル **Consumer**）と 1 オブジェクト完結の 1 対 1 競合ワークキュー **Queue**（`CREATE / ALTER / DROP / TRUNCATE QUEUE`）へ直交分離する。あわせて後置 `TENANT KEY (<列>)`、非強制 `LINK`、即時のオンライン `ALTER { STREAM | QUEUE }`、8 個の型付き `_` 始まりイベントシステム列、対象明示の決着・取り消し（`ON <target>`）・`Extend` RPC と `unsettled_events(<target>)` / `INSERT INTO dead_letters(<target>)` / `REDRIVE FROM dead_letters(<target>)`、`SubscribeInit.tenant` による単一テナント限定購読とノードあたり同時 `Consume` 上限 `10,000`、`max_delivering_per_tenant`（`1..1,000`）／`max_delivering`（`1..10,000`）／1 シャード配信中 `'INFLIGHT'` 上限 `10,000`、`ack_wait` 期限切れ後の指数バックオフ、`DEFER`、`BUFFER_FULL`（旧 `STREAM_FULL` の改名）、および共通システムビュー・監視指標を単一ノード構成で完成させる。

**前提と並行実行**

* **開始の前提：** [Milestone 19](#milestone-19dlq-の操作と-seek) と [Milestone 24](#milestone-24テナント型とパーティション軸の統一) の完了（推移的に [Milestone 22](#milestone-22journal-の約束の確定) の Journal の約束と [Milestone 23](#milestone-23名前付きパラメータと動的-sql) の名前付きパラメータを含め、Stream Store・Consumer・DLQ 操作・名目型・`CREATE TENANT TYPE` と `TenantKey` がそろっていること）。
* **並行できる Milestone：** [Milestone 26](#milestone-26テーブルの列投影と分析クエリ)（`internal/storage/stream` と `internal/storage/columnar` は独立しており並行できる。[Milestone 20](#milestone-20schedule-とconsumer-の一時停止) の `Schedule` は Milestone 25 の Queue の消費状態・DLQ・`REDRIVE` を使うため Milestone 25 の後に進める）。

**作るもの**

* 型付き `CREATE STREAM` と `CREATE QUEUE`・後置 `TENANT KEY (<列>)`・非強制 `LINK` 統一：`0..1,000` 個の通常列・`STORED` 生成列、閉じ括弧直後の任意の `TENANT KEY (<列>)`（省略時は Global Shard のグローバル対象）、`0..64` 個の `CHECK` 制約、同一テナント型通常テーブル（グローバル対象では `GLOBAL` 通常テーブル）または `SHARED` 通常テーブルへの非強制 `LINK`、Stream の 4 保持設定（`retention` を廃止）と Queue の設定（単一 `ObjectID` による競合消費・DLQ 内包、`ACK` / DLQ 移行時の即時回収、`CREATE CONSUMER` の `OBJECT_NOT_FOUND` 拒否）、ならびに `DROP QUEUE`・`TRUNCATE QUEUE`・名目型とテーブルの依存検査（[`CREATE STREAM`](design/streams.ja.md#create-stream)、[`CREATE QUEUE`](design/queues.ja.md#create-queue)、[削除](design/schema-changes.ja.md#削除)）。
* `.seg` 列 ID タグ付き TLV 格納と物理書き換えなしの即時オンライン `ALTER STREAM` / `ALTER QUEUE`：`SET ...`、既存 Stream・Queue への即時 `ADD COLUMN`（`origin_default` 補完）・`DROP COLUMN`・`RENAME`・`ALTER COLUMN`・`ADD / DROP LINK`・`DROP CONSTRAINT`・追加列に対する $O(1)$ `ADD CHECK`、および共通の `system.columns`・`system.constraints`・`system.links` への Stream・Queue 格納と `system.streams`（`scope`・`tenant_type`・`tenant_key_column`）・`system.queues`・`system.queue_stats`（`utilization_pct`・`dead_letter_dropped_count` を含む）・`system.queue_tenants`（非 `NULL` の `(tenant_type, tenant)` と `utilization_pct` を含む）（[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[システムビュー](design/system-views.ja.md)）。
* 型付き同期 `EMIT`（`NAMED <式>` の `NULL` を名前なしとして扱う規則、ならびに `VISIBLE AFTER <= 365d`・`VISIBLE AT <= NOW() + 365d` の範囲検査と超過時の `INVALID_VALUE` を含む）と純粋利用者 `_headers`・8 個の型付きイベントシステム列：`TENANT KEY` Stream・Queue への同一 `TenantKey` トランザクションからの発行とグローバル Stream・Queue への Global Shard トランザクションからの発行、満杯時の `BUFFER_FULL`（旧 `STREAM_FULL` を退役）、`NOT NULL` / `CHECK` 違反および `NAMED_EVENT_EXISTS`・`BUFFER_FULL`・`TENANT_QUOTA_EXCEEDED` における統一 `objectType`（`"TABLE" | "STREAM" | "QUEUE"`）・`objectName` メタデータ、DB 予約キーを持たない純粋利用者 `_headers`、ならびに `FROM <stream>`・`Query` および `read_only = true` の読み取り専用トランザクション（`ExecuteTx` / `Transaction`）専用の未決着読み取り面 `unsettled_events(<consumer|queue>)`（基本 8 列＋配送状態 7 列 `_state`・`_delivered_at`・`_due_at`・`_deliver_count`・`_defer_count`・`_redrive_count`・`_last_error`＋定義列と非強制 `LINK`、素の `FROM <consumer|queue>` および書き込みトランザクションでの `INVALID_REQUEST` 拒否、`ORDERING_KEY`・`DELIVERY_STATE`・`EVENT_SEQ` の静的走査パスと `_seq`／処理中限定 `_due_at` キー順ページング）・`scheduled_events(<stream|queue>)`（`_seq`・`_name`・`_event_id` による範囲絞り込みを含む）・`dead_letters(<consumer|queue>)`（正規列順 `_dead_lettered_at, _dead_letter_reason, _deliver_count, _defer_count, _redrive_count, _last_error` と `_ordering_key` による範囲絞り込みを含む）・`INSERT INTO dead_letters(<consumer|queue>)`・`REDRIVE FROM dead_letters(<consumer|queue>) [AS ...] [WHERE ...] [LIMIT ...] [RETURNING ...]`・`DELETE FROM dead_letters(<consumer|queue>)`・`osmia dlq <redrive|delete> <consumer|queue>`（再投入のコミットの順と単調 `enqueue_seq` による末尾再投入、Queue `REDRIVE` における `max_bytes` / `max_bytes_per_tenant` 検査、および Consumer 本体外 `REDRIVE` の `dead_letter_max_bytes` 帰属と DLQ 押し出し保護を含む）の統一（[`EMIT`](design/streams.ja.md#emit)、[時刻指定のイベント](design/streams.ja.md#時刻指定のイベント)、[設定値の範囲](design/limits.ja.md#設定値の範囲)、[未決着イベントを読む](design/consumers.ja.md#未決着イベントを読む)、[Queue を読む](design/queues.ja.md#queue-を読む)、[直接投入](design/consumers.ja.md#直接投入)、[再投入](design/consumers.ja.md#再投入)）。
* Consumer の `START AT` 分離・`SET` 統一・`max_delivering*` 値域・`ack_wait` 期限切れバックオフ：`CREATE CONSUMER <consumer> ON <stream> [START AT { LATEST | EARLIEST | TIMESTAMP <リテラル> }] [SET ...]` への初期位置句分離と `SET` 設定句統一、`TENANT KEY` 対象の `max_delivering_per_tenant`（`1..1,000` に引き締め、既存 `consumer_ddl_test.go` の上限境界テストを更新）とグローバル対象の `max_delivering`（`1..10,000`）の分離、1 シャード配信中 `'INFLIGHT'`（`delivering_count`）固定上限 `10,000`（`'RETRY_WAITING'` と `'DEFERRED'` を除外）、`ack_wait` 期限切れ到達時の即時 `receipt` 失効と `deliver_count < max_deliver` での指数バックオフ適用（既存 `consumers_test.go` / `consumers_lifecycle_test.go` をバックオフ経過後の再配信検査へ更新）、`dead_letter_max_age`・`dead_letter_max_bytes` 既定値の `NULL` 化、Stream `max_age` と DLQ `dead_letter_max_age` のシャードリーダー確定エントリ化、ならびに `SubscribeInit.target` と任意の単一テナント限定 `SubscribeInit.tenant` による Consumer・Queue 共通 `Consume`（1 ノードあたり同時 `Consume` ストリーム上限 `10,000` の `SERVER_BUSY` `consume_streams_in_progress` と `osmia_consume_streams_active` を含む）（[`CREATE CONSUMER`](design/consumers.ja.md#create-consumer)、[配信と順序](design/consumers.ja.md#配信と順序)、[トランザクションの外の RPC](design/tenants.ja.md#トランザクションの外の-rpc)）。
* 対象を明示した決着・予約取り消し・単一パーティション `Extend` RPC・`DEFER`・`INSERT INTO dead_letters(<consumer|queue>)`：`ACK / NAK / DEFER / TERM ON <consumer|queue> <receipt>`、`CANCEL ON <stream|queue> { RECEIPT <式> | NAMED <式> }`（旧対象省略形および `CANCEL FROM ... NAMED` は `SQL_SYNTAX` で廃止）、トランザクション外 `Settle` RPC の廃止と単一パーティション・対象種別明示の `Extend` RPC（`ExtendRequest { tenant, receipt, oneof target { delivery, scheduled } }`、`x-osmia-min-catalog-version` 対応）への置き換え、`'DEFERRED'` 状態と `max_defer`、ならびに DLQ へ直接投入する `INSERT INTO dead_letters(<consumer|queue>) (<列>, ...) { VALUES ... | SELECT ... } [RETURNING ...]`（8 個の書き込み可能なシステム列 `_ordering_key`・`_name`・`_headers`・`_dead_letter_reason`・`_last_error`・`_deliver_count`・`_redrive_count`・`_defer_count` の既定値と検査、単独 `FROM unnest($<名前>)` の列型省略逆推論を含む）（[`ACK` / `NAK` / `DEFER` / `TERM`](design/consumers.ja.md#ack--nak--defer--term)、[`CANCEL`](design/streams.ja.md#cancel)、[直接投入](design/consumers.ja.md#直接投入)）。
* 定義ファイルと Protobuf の更新：`defs/reasons.txtpb`（`STREAM_FULL` を `retired` に移し `BUFFER_FULL` を追加、`SERVER_BUSY` の `limit` に `"consume_streams_in_progress"` を、`objectType` に `"QUEUE"` と `"SCHEDULE"` を追加し `NAMED_EVENT_EXISTS`・`BUFFER_FULL`・`TENANT_QUOTA_EXCEEDED` に `objectType` + `objectName` を付与）、`defs/statements.txtpb`（`CREATE / ALTER / DROP / TRUNCATE QUEUE`、`DEFER`、`REDRIVE` の名前解決区分更新）、`defs/functions.txtpb`（`unsettled_events` の追加）、`defs/systemviews.txtpb`（`system.streams` の `retention`・`unmatched_*` と `system.consumers.filter` および `system.inflight` の退役、`system.consumer_stats`・`system.consumer_tenants` の `pending_count`・`blocked_ordering_key_count` への統一と `lag_count`・`blocked_ordering_keys` の退役、`system.queues`・`system.queue_stats`（`utilization_pct` と `dead_letter_dropped_count` を含む）・`system.queue_tenants`（`utilization_pct` を含む）、`system.consumer_stats`・`system.consumer_tenants`・`system.queue_stats`・`system.queue_tenants` への `delivering_count`・`retry_waiting_count`・`deferred_count` 追加、`EXPLAIN.key_type` の `'EVENT_SEQ'`・`'DELIVERY_STATE'`・`'ORDERING_KEY'`）、`defs/metrics.txtpb`（`object_type`・`schema_name`・`object_name` ラベルによる `osmia_buffer_*`・`osmia_emitted_events_total`・`osmia_delivery_pending_events`・`state` ラベル付き `osmia_delivery_inflight_events` を含む `osmia_delivery_*`、`osmia_consume_streams_active`、および `osmia_settle_failures_total` の廃止）、`proto/osmia/v1/database_service.proto`（`SubscribeInit.target`、`SubscribeInit.tenant`、`DeliveredMessage` の型付き列と属性、`Settle` RPC 一式の廃止と `Extend` RPC の追加）、`proto/internal/v1/`。

**後に回すもの**

* 一括 `INSERT`・`INSERT INTO dead_letters()`・`EMIT` の行単位エラー捕捉 `ON ROW ERROR SKIP` と `StepResult.returned_row_indices`（[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip)）。
* パーティション横断の `EMIT ASYNC INTO`（[Milestone 28](#milestone-28パーティション横断の非同期-emit)）。
* 型付き Stream・DLQ の 24 時間以内の物理消去の規模検査と `DISK_FULL` 時の振る舞い（[Milestone 29](#milestone-29ディスクの空き)）。
* バックアップと復元での型付き Stream Store の照合（[Milestone 30](#milestone-30バックアップと復元)）。
* 型付き Stream・Queue・`ALTER { STREAM | QUEUE }`・`INSERT INTO dead_letters()`（Consumer・Queue の `INSERT` 権限）の権限・監査と、追加したシステムビューの `SELECT` 権限（[Milestone 31](#milestone-31認証と権限)）。
* 型付き `CREATE STREAM`・即時 `ALTER STREAM` 差分のマイグレーション（`osmia migrate`・`osmia schema inspect`）と、`osmia export` / `osmia import`（`--include-events` 指定時の時刻指定予約イベントと DLQ イベントの書き出し・取り込みを含む）（[Milestone 37](#milestone-37マイグレーション)）。
* 公式 SDK の型付き `Consume` 復号と各配信の最終試行判定（[Milestone 39](#milestone-39公式-sdk)）。
* `osmia sql` 対話モードでの `system.columns` からの Stream・Queue 列名補完（[Milestone 45](#milestone-45osmia-sql-の対話シェル)）。

**完了の条件**

* 旧 `CREATE STREAM s (<項目> = <値>)`、旧 `CREATE CONSUMER c ON s (<項目> = <値>)`、`retention`、`EMIT ... TYPE ... [PAYLOAD ...]`、`CREATE / ALTER CONSUMER` の設定リスト内 `start_at` と `filter`、`_tenant` を含む未定義システム列名、グローバル対象への `max_bytes_per_tenant` / `max_delivering_per_tenant`、`TENANT KEY` 対象への `max_delivering`、`1,000` を超える `max_delivering_per_tenant`、`10,000` を超える `max_delivering`、`365d` を超える `VISIBLE AFTER` および `NOW() + 365d` を超える `VISIBLE AT`、素の `FROM <consumer>` / `FROM <queue>`、および Queue に対する `CREATE CONSUMER` がすべて定めた `reason` で拒否される。
* 複数の `TENANT TYPE` を持つ `TENANT KEY` Stream・Queue とグローバル Stream・Queue（名目型、`DECIMAL`、`Struct`、`Array`、`STORED` 生成列、`CHECK` 制約、0 列グローバル対象を含む）について、`EMIT`（単発・複数行・`FROM` 一括・列省略・`NAMED` の `NULL` 指定なし扱い）、`FROM <stream>`、`Query` および `read_only = true` の読み取り専用トランザクション専用の `unsettled_events(<consumer|queue>)`（書き込みトランザクションでの `INVALID_REQUEST` 拒否と `ORDERING_KEY`・`DELIVERY_STATE`・`EVENT_SEQ` キー順ページングを含む）、`scheduled_events()`、`Consume`（`SubscribeInit.tenant` による単一テナント購読と `10,000` 上限超過の `SERVER_BUSY` を含む）、`Extend`、`dead_letters()`、`INSERT INTO dead_letters()`（`VALUES`・`SELECT ... FROM unnest`・`RETURNING` を含む）、`REDRIVE FROM dead_letters()`（`RETURNING` と本体外 `REDRIVE` の容量上限検査を含む）、`DELETE FROM dead_letters()`、`osmia dlq` が同じ型システムと普遍列順の `_` 始まりシステム列で一貫して動作し、異種 `TENANT TYPE` の混同や `NOT NULL` / `CHECK` 違反・容量超過（統一 `objectType`・`objectName` 付き）が拒否される（TX-5、TN-1、TN-2）。
* 規模の検査：保持中・未可視・DLQ に多数のイベントがある Stream および Queue に対して、許可されたすべての `ALTER STREAM` / `ALTER QUEUE` にかかる時間がイベント件数によらない。`ADD COLUMN` 前に発行・退避されたイベントの読み取りと配信が追加時点の既定値（または `NULL`）を返し、`DROP COLUMN` した列が現れない。
* Queue で `ACK` または DLQ 移行したイベントが `unsettled_events(<queue>)` と `max_bytes` / `max_bytes_per_tenant` から即座に除かれること、および `ack_wait` 期限切れ後の再配信に `retry_delay_min`〜`retry_delay_max` の指数バックオフが適用されることが確かめられる。
* `DEFER` が `deliver_count` を進めずに再配信を待たせ、`max_defer` に達した `DEFER` がイベントを `'MAX_DEFER'` で DLQ へ移し、`REDRIVE` が `deliver_count` と `defer_count` を 0 に戻すことを確かめる。`'DEFERRED'` のイベントは、順序キーの直列配信と `max_delivering_per_tenant` / `max_delivering` の上限を保つ（EV-7）。
* `INSERT INTO dead_letters()` で入れたイベントが、対象の Consumer または Queue の DLQ にだけ格納され、同じ Stream のほかの Consumer やワーカーに配信されず（EV-3）、容量上限（`dead_letter_max_bytes`）が適用されることを確かめる。
* 検証ハーネスを更新し、複数 `TENANT TYPE` の型付き `TENANT KEY` Stream・Queue とグローバル Stream・Queue 上でのテーブル更新・`EMIT`・配信・決着（`DEFER` を含む）・DLQ への直接投入（`INSERT INTO dead_letters()`）・`REDRIVE` と、並行する即時の `ALTER STREAM` / `ALTER QUEUE` の負荷の下で、TX-2〜TX-5、EV-1〜EV-9、TN-1、TN-2、OP-1、およびチェックポイント再生照合がすべて通る。

### Milestone 49：一括書き込みの行単位エラー捕捉（`ON ROW ERROR SKIP`）

Row-Indexed な `INSERT INTO <テーブル>`、`INSERT INTO dead_letters(<consumer|queue>)`、および `EMIT INTO <stream|queue>` に明示の `ON ROW ERROR SKIP` 句と `StepResult.row_errors`（`RowError`）・`StepResult.returned_row_indices` を導入し、呼び出し側での N+1 フォールバックや巨大トランザクション再送なしに、1 回の書き込みステップで行単位の検証・制約違反を無副作用に捕捉してスキップできるようにする。

**前提と並行実行**

* **開始の前提：** [Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) の完了（推移的に [Milestone 23](#milestone-23名前付きパラメータと動的-sql) の名前付きパラメータ `$<名前>`・単一 `SqlStep`・`dry_run`・`CommitTx.steps`、[Milestone 24](#milestone-24テナント型とパーティション軸の統一) の `CREATE TENANT TYPE`・`LINK ... [ENFORCED]`・主キー変更禁止、ならびに型付き `EMIT`・Queue・`INSERT INTO dead_letters()`・時刻指定 `365 days` 上限がそろっていること）。
* **並行できる Milestone：** [Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 26](#milestone-26テーブルの列投影と分析クエリ)、[Milestone 27](#milestone-27テナントの遮断と自動採番の設定)、[Milestone 28](#milestone-28パーティション横断の非同期-emit)（Milestone 28 の `EMIT ASYNC INTO` と並行する場合は、後から `main` へ統合する側で `EMIT ASYNC INTO ... ON ROW ERROR SKIP` を結線する）。

**作るもの**

* `ON ROW ERROR SKIP` の構文・バインド・Row-Indexed 検査：`VALUES` または句なしの単独 `FROM unnest($<名前>)` を持つ `INSERT INTO <テーブル>`・`INSERT INTO dead_letters(<consumer|queue>)`・`EMIT INTO <stream|queue>` での `ON ROW ERROR SKIP` 受け入れ、Row-Indexed でない `INSERT ... SELECT` / `EMIT ... FROM`・`VALUES` も `FROM` も持たない単発 `EMIT`・`START JOB INSERT` での `INVALID_REQUEST` 拒否、ならびに SQL 実行前の `params` 静的型検査（`TYPE_MISMATCH` での文全体拒否）と SQL 実行時の行単位エラー捕捉対象の厳密な境界（[行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）](design/sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip)）。
* `StepResult.row_errors` と `StepResult.returned_row_indices`：`RowError { row_index, reason, message, metadata }`（`stepIndex` と `rowIndex` を除いたメタデータ、データ値非混入 `EL-1`、1 件あたり `2 KiB` の UTF-8 文字境界切り詰め、作業メモリ `64 + len(reason) + len(message) + sum(len(k)+len(v))` バイト計上）、および Row-Indexed な `INSERT` / `EMIT ... RETURNING` における `StepResult.returned_row_indices`（`len(rows) == len(returned_row_indices)`、作業メモリ 1 行 4 バイト計上）（[文の結果](design/sql.ja.md#文の結果)、[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[エラー](design/api.ja.md#エラー)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* 行ごとの無副作用実行と Serializable 競合範囲維持：テーブル `INSERT` の二段階スナップショット式評価（自己参照サブクエリの一貫性と候補行作業メモリ計上）、先行受理行 `0..i-1` と自身の主キーを含めた行単位の `LINK ... ENFORCED` 即時検査、`ON CONFLICT` 非対象一意制約の 2 つ目の衝突を `DO UPDATE ... WHERE` 評価前に `UNIQUE_VIOLATION` としてスキップする規則、スキップ行の KV / Stream / ビットマップ索引 / `row_id` 無変更（採番済み `AUTO_INCREMENT` の欠番許容と `last_insert_value()` 非更新）、およびスキップ判定で読んだ主キー・一意制約・参照先主キー・`NAMED` キーの `tx.reads` 保持（[競合の条件](design/transactions.ja.md#競合の条件)）。
* トランザクション経路と `osmia sql` 出力の統合：`ExecuteTx`（`dry_run = true` および `idempotency_key` 記録・再生を含む）、対話型 `Transaction`（`TransactionRequest.execute` と `CommitTx.steps`）、`assert`（スキップ行を除いた `StepResult.count` 判定）、および `osmia sql` の標準出力（結果行）と標準エラー出力（`RETURNING` の有無によらない `row_errors` の JSON Lines / 表形式要約、終了コード `0`）（[一括トランザクションの結果](design/transactions.ja.md#一括トランザクションの結果)、[対話型トランザクションの結果](design/transactions.ja.md#対話型トランザクションの結果)、[`osmia sql`](design/cli.ja.md#osmia-sql)）。
* 定義ファイルと Protobuf の更新：`proto/osmia/v1/database_service.proto`（`RowError`、`StepResult.row_errors`、`StepResult.returned_row_indices`）、`proto/internal/v1/`（冪等キー記録応答への `row_errors`・`returned_row_indices` 保存）、`defs/statements.txtpb`。

**後に回すもの**

* `EMIT ASYNC INTO ... ON ROW ERROR SKIP`（[Milestone 28](#milestone-28パーティション横断の非同期-emit) と並行する場合は後の側で統合）。
* `system.statement_stats.row_error_count` と文脈キーワード `ROW`・`ERROR`・`SKIP` の正規化（[Milestone 33](#milestone-33実行中のクエリと文の統計)）。
* `osmia fmt` / `osmia lint` での `ON ROW ERROR SKIP` 整形・静的検査（[Milestone 37](#milestone-37マイグレーション)）。
* 公式 SDK の `StepResult.RowErrors` / `ReturnedRowIndices` と対話型コールバック中断時のロールバック保持（[Milestone 39](#milestone-39公式-sdk)）、ならびに `osmia query check` の `has_row_errors` / `returns_row_indices` と型付きステップ結果コード生成（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)）。

**完了の条件**

* Row-Indexed な `INSERT INTO <テーブル>`・`INSERT INTO dead_letters()`・`EMIT INTO` について、捕捉対象の全 `reason`（`INVALID_VALUE`、`VALUE_OUT_OF_RANGE`、`DIVISION_BY_ZERO`、`SIZE_LIMIT_EXCEEDED`［`computed_value`・`row`・`event`］、`NOT_NULL_VIOLATION`［列および `non_null()`］、`CHECK_VIOLATION`、`UNIQUE_VIOLATION`［`ON CONFLICT` 非対象第 2 制約の `WHERE` 評価前衝突を含む］、`TENANT_MISMATCH`、`REFERENCE_VIOLATION`、`NAMED_EVENT_EXISTS`）が行単位で `StepResult.row_errors` に捕捉され、SQL 実行前の `params` 型不一致（`TYPE_MISMATCH`）および非行単位エラー（`BUFFER_FULL`・`TENANT_QUOTA_EXCEEDED`・`TX_TOO_LARGE`・`SIZE_LIMIT_EXCEEDED`［`statement_memory` / `response` / `idempotency_record`］・`ASSERTION_FAILED` など）では文・トランザクション全体が失敗することが gRPC・HTTP/JSON・`osmia sql` で一致する。
* 行ごとの無副作用の照合：スキップ行を混ぜた一括書き込みの結果（KV Store・ビットマップ索引・`row_id`・Stream Store・DLQ・`StepResult.count`・`RETURNING` の `rows` と `returned_row_indices`・`last_insert_value()`）が、`AUTO_INCREMENT` の欠番を除いて受理行だけを送った実行と一致し、かつスキップ判定で読んだキーへの並行 `DELETE` / `INSERT` / `CANCEL` がコミット時に `TX_CONFLICT` となって再試行で最新結果に収束する（TX-1〜TX-6）。
* `RowError` の `message` と `metadata` にカナリアデータ値が一切混入せず（EL-1）、長い識別子でも 1 件 `2 KiB` 以内の有効な UTF-8 に切り詰められ、`ExecuteTx(dry_run = true)`・対話型 `Transaction`（途中ステップと `CommitTx.steps`）・同一 `idempotency_key` 再生（`replayed = true`）で同じ `row_errors` と `returned_row_indices` が返ることを確かめる。
* 検証ハーネスに `ON ROW ERROR SKIP` 付きの一括 `INSERT`・`INSERT INTO dead_letters()`・`EMIT` 負荷を加え、並行トランザクションとクラッシュ復旧の下で TX-1〜TX-6、EV-1〜EV-9、TN-1、TN-2、およびチェックポイント再生照合がすべて通る。

### Milestone 26：テーブルの列投影と分析クエリ

大きく育った通常のテーブルの範囲集計を速くする内部の列投影（Columnar Store の `.cpart`）、テナント内で定数に定まるリンクの畳み込み、および `AGG(...) FILTER (WHERE ...)`・`GROUP BY ... FILL`・決定論的スケッチ集計（`approx_count_distinct`、`approx_percentile`）を単一ノード構成で完成させる。

**前提と並行実行**

* **開始の前提：** [Milestone 24](#milestone-24テナント型とパーティション軸の統一) の完了（[Milestone 48](#milestone-48append-only-テーブルの撤去) による Append-Only テーブルの撤去、推移的に [Milestone 13](#milestone-13単一列ビットマップ索引) の Row ID と単一列ビットマップ索引、[Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ) と [Milestone 15](#milestone-15オンラインのスキーマ変更) の Columnar Store・オンライン `ALTER TABLE`、[Milestone 21](#milestone-21名目型複合リンク共有テーブル) の名目型とリンク、[Milestone 22](#milestone-22journal-の約束の確定) の Journal の約束、[Milestone 23](#milestone-23名前付きパラメータと動的-sql) の名前付きパラメータと `OPTIONAL`、および `CREATE TENANT TYPE` と `(tenant_type_id, bucket_id, tenant_id)` パーティション軸がそろっていること）。
* **並行できる Milestone：** [Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)、[Milestone 27](#milestone-27テナントの遮断と自動採番の設定)、[Milestone 28](#milestone-28パーティション横断の非同期-emit)、[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip)（`internal/storage/columnar` と `internal/storage/stream` は完全に独立しており、`defs/`・`statemachine`・`queryprocessor` への結線だけを直列に統合すれば並行して進められる）。

**作るもの**

* 通常のテーブルの列投影：`(テーブル, テナント)` ごとに単調に増える Row ID の行の値への記録、`8,192` 行（1 Row Group）の閾値と `SHARED` テーブルの除外、Hot Tail と封印の水位、`(tenant_id, row_id)` 順の不変 `.cpart` のバックグラウンドの封印ステップ（`background_speed` のペース制御とテナント境界での分割）、全比較可能列の ZoneMap、`BYTES`・`JSON`・コレクション型・`256` バイトを超える `STRING` の値を入れない細身のスカラー列投影、削除と変更の印による封印済みの区間と KV Store の重ね合わせ（`TX-3`・`TX-4`）、ビットマップ索引の Row ID との直接の交差、列バッチによるフィルタ・集計実行と遅延実体化、列投影のない区間で広い範囲を読むときの主キー順の連続走査、OLTP キャッシュと隔離した有界の列チャンクキャッシュ、チェックサムと失敗の扱い、および `osmia_columnar_*`（[前提](design/columnar-storage.ja.md#前提)、[列投影の対象](design/columnar-storage.ja.md#列投影の対象)、[読み取りの一貫性](design/columnar-storage.ja.md#読み取りの一貫性)、[チェックサムと失敗の扱い](design/columnar-storage.ja.md#チェックサムと失敗の扱い)、[OLTP キャッシュとの隔離](design/columnar-storage.ja.md#oltp-キャッシュとの隔離)、[上限と監視指標](design/columnar-storage.ja.md#上限と監視指標)）。[Milestone 14](#milestone-14append-only-テーブルと列指向ストレージ) で作り [Milestone 48](#milestone-48append-only-テーブルの撤去) で除いた ALP 圧縮と決定論的な `.cpart` の書き出しは、列投影の整列（`(tenant_id, row_id)` の順）に合わせて作り直す。
* テナント内で定数に定まるリンクの畳み込み：`WHERE` がたどるリンクの連鎖の先頭のリンクの構成列がテーブルの `TENANT KEY` の列だけである場合（`d.workspace.plan.history_for` など。`SHARED` テーブルへ続く連鎖を含む）、その値をテナントの走査の先頭で KV Store と `RefKV` から主キーで 1 回ずつ引いて定数に確定する。条件が恒偽になるテナントは行を読まずに飛ばし、`uploaded_at + workspace.plan.files_for <= NOW()` のような単調な加減算は、元の式と同じ境界とオーバーフローの意味のまま `INDEX (uploaded_at)` の範囲走査に変える（[リンクをたどる](design/expressions.ja.md#リンクをたどる)、[索引の選び方](design/sql.ja.md#索引の選び方)）。
* 条件付き集計・時系列バケット補完・決定論的スケッチ集計：全集計関数の `AGG(...) FILTER (WHERE <条件>)`（短絡評価を含む）、`GROUP BY <時刻バケット> FILL FROM <開始> TO <終了> STEP <間隔> [TIME ZONE <tz式>]`（`date_trunc` バケットでの `TIME ZONE` 必須化と `$<名前>` を含む `STRING` 式対応、`time_bucket` バケットでの `TIME ZONE` 禁止、および 100,000 バケット上限）、`xxHash64(seed = 0)` Sparse-to-Dense HyperLogLog（$p = 14$）による `approx_count_distinct(x)`、および IEEE 754 静的指数・上位仮数バケット＋厳密 `min`/`max` による `approx_percentile(x, p)`（`CROSS TENANT` シャード横断部分スケッチ結合を含む）（[評価の順](design/expressions.ja.md#評価の順)、[集計関数](design/expressions.ja.md#集計関数)、[時系列バケットの補完（`GROUP BY ... FILL`）](design/sql.ja.md#時系列バケットの補完group-by--fill)）。
* 定義ファイルと Protobuf の更新：`defs/keys.txtpb`（列投影の `.cpart` の一覧、封印の水位、削除と変更の印のキーの種類）、`defs/functions.txtpb`（`approx_count_distinct`・`approx_percentile` の追加）、`defs/metrics.txtpb`（列投影の `osmia_columnar_*`）、`proto/internal/v1/`。

**後に回すもの**

* 列投影の `.cpart` を含む、消したデータの物理回収の上限の規模検査と、`DISK_FULL` 中の書き直しの継続（[Milestone 29](#milestone-29ディスクの空き)）。
* バックアップと復元での列投影の照合（[Milestone 30](#milestone-30バックアップと復元)）。
* 行の TTL で付く削除の印、および TTL の期限の式でのテナント内定数リンクの畳み込み（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。
* Multi-Raft 構成でのシャード分割・`PIN TENANT`・`UNPIN TENANT` をまたぐ列投影とスケッチの決定論性の維持（[Milestone 42](#milestone-42メンバー変更と復旧)）。

**完了の条件**

* 列投影の照合：同じ行を入れたテーブルについて、封印の前後、封印済みの区間の行の `UPDATE`・`DELETE` の後、Hot Tail と封印済みの区間の混在、書き直しの前後、および自分のトランザクションの未コミットの書き込みを含む読み取りで、列投影を使う読み取りの結果が KV Store だけを読む読み取りの結果と常に一致する。列投影の有無で、文の受理・拒否と `TX_CONFLICT` が変わらない（TX-3、TX-4、TX-5、CL-1、CL-2）。
* `8,192` 行に満たないテーブルと `SHARED` テーブルには `.cpart` ができない。同じ行の組とスキーマから作った `.cpart` のバイト列と SHA-256 ファイル名が一致する（CL-3）。
* `.cpart` の CRC32C 破損の注入で、誤った集計結果を返さず `data_corrupted` で停止する。
* 畳み込みの照合：先頭のリンクが `TENANT KEY` の列だけのリンクの連鎖をたどる条件（`SHARED` テーブルへの連鎖、リンク先がない場合の `NULL`、境界の値とオーバーフローを含む）の結果が、畳み込みをしない評価と常に一致する（TX-5）。
* 規模の検査：
  * 大きな `BYTES` や `JSON` の列を持つテーブルの範囲集計で、読むバイト数が集計しない列の大きさに比例せず、KV Store のブロックキャッシュの中身を追い出さない。
  * 条件が恒偽になるテナントの走査のコストが、そのテナントの行数に比例しない。
* `AGG(...) FILTER (WHERE ...)`（0 で割る引数式の短絡評価を含む）、夏時間遷移をまたぐ `GROUP BY ... FILL`（`100,000` バケット上限超過の `SIZE_LIMIT_EXCEEDED` を含む）、および入力順・バッチ分割・シャード分割を変えたときの `approx_count_distinct`・`approx_percentile` のビット単位完全一致が確かめられる。
* 検証ハーネスを更新し、複数の `TENANT TYPE`・複数テナントにまたがる並行の `INSERT`（`FROM unnest($rows)` 一括挿入を含む）・`UPDATE`・`DELETE`・封印・書き直し・`TRUNCATE`・`PURGE TENANT`・スケッチ集計の負荷の下で、TX-2〜TX-5、CL-1〜CL-4、TN-1、TN-2、およびチェックポイント再生照合がすべて通る。

### Milestone 27：テナントの遮断と自動採番の設定

1 つのテナント（テナント型と ID の組）を、ほかのテナントやほかのテナント型を止めずに置き換えるための、サーバーの部品を作る。

**前提と並行実行**

* **開始の前提：** [Milestone 20](#milestone-20schedule-とconsumer-の一時停止) の完了（推移的に、テナント型、型付き Stream、および Consumer の配信と一時停止がそろっていること）。テナントの遮断は、Consumer の一時停止と同じく、配信の対象からイベントを外すためである。
* **並行できる Milestone：** [Milestone 26](#milestone-26テーブルの列投影と分析クエリ)、[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip)。

**作るもの**

* `FENCE TENANT [REPLACE <式> | FORCE]` と末尾ステップ必須の `UNFENCE TENANT [FORCE]`（文区分 `tenant`）、公開遮断世代 `fence_id`（`UUID`）、呼び出し側生成の正規形式 `fence_token`（`osmia_fence_<43文字>`、未遮断テナントへの空でない `fence_token` の厳格 `TENANT_FENCED` 拒否と先頭 `FENCE TENANT`・同一ダイジェスト冪等キー再生時の規則を含む）、新規遮断・別トークン交代確定時の `'INFLIGHT'` イベントの `receipt` 失効と `deliver_count - 1` での `'PENDING'` 返却、`TENANT_FENCED`（現在遮断中の拒否では `metadata` に `tenantType`・`tenant`・`fenceId` 付き）、ユーザー `TENANT KEY` オブジェクト横断時に遮断中テナントを安全に読み飛ばす `[EXPLAIN] CROSS TENANT EXCLUDING FENCED <query>`（`system.*` ビューへの `EXCLUDING FENCED` 指定は `INVALID_REQUEST`）、ならびに `osmia auth keygen [--fence]` とリモート共通オプション `--fence-token`（`OSMIA_FENCE_TOKEN`）（[`FENCE TENANT` と `UNFENCE TENANT`](design/tenants.ja.md#fence-tenant-と-unfence-tenant)、[読み書きできる範囲](design/tenants.ja.md#読み書きできる範囲)、[リモート操作コマンド共通](design/cli.ja.md#リモート操作コマンド共通)、[`osmia auth`](design/cli.ja.md#osmia-auth)、[競合の条件](design/transactions.ja.md#競合の条件)、[配信と順序](design/consumers.ja.md#配信と順序)）。遮断したテナントへの `Query`・トランザクション（一括・対話型の先頭ステップ判定を含む）・決着・`Extend`・既定の `CROSS TENANT` の拒否と、配信の停止を含む。
* `system.tenant_fences`（`CROSS TENANT` 専用・`tenant_type` 列と公開 `fence_id` 列を含み、遮断中のテナントがあっても `TENANT_FENCED` にならず全行を返す）と `osmia_fenced_tenants`（[`system.tenant_fences`](design/system-views.ja.md#systemtenant_fences)、[監視指標](design/operations.ja.md#監視指標)）。
* `SET AUTO_INCREMENT` と `system.auto_increments`（モード ① 単一テナント・モード ② Global Shard・モード ③ `CROSS TENANT` 全シャード、およびモード ①・② での `Query` と `read_only = true` 読み取り専用トランザクション内同一スナップショット参照。書き込みトランザクションおよび `EXCLUDING FENCED` 指定は `INVALID_REQUEST`）（[自動採番](design/tables.ja.md#自動採番)、[`system.auto_increments`](design/system-views.ja.md#systemauto_increments)）。
* 定義ファイルと Protobuf の更新：`defs/statements.txtpb`（`FENCE TENANT`、`UNFENCE TENANT`、`SET AUTO_INCREMENT`）、`defs/reasons.txtpb`（`TENANT_FENCED` と `fenceId` メタデータ）、`defs/keys.txtpb`（`tenant_fence`）、`defs/systemviews.txtpb`（`system.tenant_fences`（`fence_id` 列を含む）、`system.auto_increments`）、`defs/metrics.txtpb`（`osmia_fenced_tenants`）、`defs/cli.txtpb`（`auth keygen`、`--fence-token`）、`proto/osmia/v1/database_service.proto`（`QueryRequest`・`BeginTx`・`ExecuteTxRequest`・`StartJobRequest`・`ControlJobRequest` の `fence_token`）。

**後に回すもの**

* 遮断したテナントにおける非同期 Outbox の送信・受信の一時停止（[Milestone 28](#milestone-28パーティション横断の非同期-emit)）。
* `DISK_FULL` の間に受け付ける単独 `FENCE TENANT`・`PURGE TENANT` を伴う `FENCE TENANT`・および `UNFENCE TENANT`（[Milestone 29](#milestone-29ディスクの空き)）。
* `FENCE TENANT`・`UNFENCE TENANT`・`SET AUTO_INCREMENT` の権限と監査、および `system.tenant_fences`・`system.auto_increments` の `SELECT` / `CROSS TENANT` 権限（[Milestone 31](#milestone-31認証と権限)）。
* 遮断したテナントでの、テーブルの TTL の保留と、DML ジョブの塊の停止（[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。
* `osmia import --tenant <型名>:<ID> --replace`（[Milestone 37](#milestone-37マイグレーション)）。
* シャードの移動・分割、`PIN TENANT`、`UNPIN TENANT` をまたいだ遮断の状態の維持（[Milestone 42](#milestone-42メンバー変更と復旧)）。

**完了の条件**

* TN-4 の照合を始める。
* 遮断したテナントへの読み書き・決着・`Extend`（遮断前に記録済みの `idempotency_key` による再送を含む）が、有効な `fence_token` を持つリクエストと、先頭が現在の `fence_id` に一致する `FENCE TENANT REPLACE <式>`・`FENCE TENANT FORCE`・または単独の `UNFENCE TENANT FORCE` のトランザクションを除いて、`TENANT_FENCED`（`fenceId` 付き）になること、未遮断テナントへ空でない `fence_token` を付けた通常リクエストや `UNFENCE TENANT` の後ろにステップを続けたトランザクションが拒否されること、および `CROSS TENANT EXCLUDING FENCED` が遮断中テナントだけを読み飛ばして結果を返すことを確かめる。そのテナントのイベントは配信されず、同じ ID 文字列を持つ別の `TENANT TYPE` のテナント・ほかのテナント・Global Shard は止まらない。
* `fence_token` の値が、WAL、KV Store、システムビュー、冪等キーのために記録した応答、エラー、ログに現れないことを確かめる（EL-1）。
* 新しい正規形式 `fence_token` を添えて `FENCE TENANT REPLACE $fence_id`（または `FENCE TENANT FORCE`）と `PURGE TENANT` を 1 つの一括トランザクションで送ると、遮断を保ったまま `fence_token` と公開 `fence_id` が替わってそのテナントのデータとイベントが消え、同じ冪等キーでの再送でも応答が変わらないことを確かめる（TX-6）。並行する `FENCE TENANT REPLACE` / `FORCE` と `UNFENCE TENANT` は競合する（TX-3）。
* `SET AUTO_INCREMENT` が採番の値を減らさず、同じトランザクションの後の `INSERT` に効き、`Query` および `read_only = true` トランザクションの `system.auto_increments`（書き込みトランザクションからは `INVALID_REQUEST`）に現れることを確かめる。再起動の後も残る。
* 検証ハーネスに、複数の `TENANT TYPE` にわたるテナントの遮断と解除、および遮断中の `fence_token` を持つ書き込みを加える。TN-1、TN-2、TN-4、EV-8、およびチェックポイント再生照合が通る。
* 場面：遮断と、そのテナントの対話型トランザクションの競り合い。遮断の後の、プロセスの強制終了と再起動。

### Milestone 28：パーティション横断の非同期 `EMIT`

2 相コミットを一切使わずに、任意のトランザクション（テナント指定の Tenant Shard または Global Shard）から任意の Stream または Queue（別のテナント・別のテナント軸（`TENANT TYPE`）の `TENANT KEY` Stream・Queue、または Global Shard のグローバル Stream・Queue）へ原子的に非同期イベントを発行する `EMIT ASYNC INTO` を単一ノード複数シャード構成で完成させる。

**前提と並行実行**

* **開始の前提：** [Milestone 27](#milestone-27テナントの遮断と自動採番の設定) の完了（推移的に [Milestone 20](#milestone-20schedule-とconsumer-の一時停止) の `Control` RPC、[Milestone 24](#milestone-24テナント型とパーティション軸の統一) の `CREATE TENANT TYPE`、[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream) の型付き `TENANT KEY` Stream、および `FENCE TENANT` がそろっていること）。
* **並行できる Milestone：** [Milestone 26](#milestone-26テーブルの列投影と分析クエリ)、[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip)（Columnar Store の拡張とは独立に並行でき、Milestone 49 と並行する場合は後から統合する側で `EMIT ASYNC INTO ... ON ROW ERROR SKIP` を結線する）。

**作るもの**

* `EMIT ASYNC INTO`：任意のトランザクションから任意の Stream・Queue（`TENANT KEY` 対象では宛先 `TENANT KEY` 列の明示指定を必須とし、グローバル対象も指定できる）へ非同期発行する構文と検証（`VALUES` 単発・複数行・`FROM <SELECT>` による宛先ファンアウト・`ORDERING KEY`・`HEADERS`・Row-Indexed 時の `ON ROW ERROR SKIP`、`VISIBLE AT` / `VISIBLE AFTER` / `NAMED` / `ON CONFLICT` 併用の `INVALID_REQUEST` 拒否、`RETURNING` での非コミット依存列・定義列（および一括 `ExecuteTx` と `CommitTx.steps` での `_emitted_at`・`_caused_by`）の返却と `_seq, _visible_at, _receipt` / `RETURNING *`（および対話型途中 `TransactionRequest.execute` での `_emitted_at`・`_caused_by`）拒否、送信元テナントあたり `64 MiB`・Global Shard 宛先パーティションあたり `64 MiB`・Global Shard 合計 `1 GiB`（`BUFFER_FULL`）の未排出上限検査）（[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](design/streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)、[行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）](design/sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip)、[一括トランザクションの結果](design/transactions.ja.md#一括トランザクションの結果)、[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* 単一シャード Outbox・宛先 `inbox_dedup` / `retired_dedup`・厳密単調 HLC 伝播と時間バケット一括回収：送信元トランザクションの確定エントリ内での宛先 `target_object_id`・宛先別 `outbox_meta`（順序キー `(origin_shard_map_epoch, source_lsn, emit_ordinal)`）・発行時 `catalog_version` 付き不変列 ID TLV の UTC 1 時間バケット先頭キー `outbox_payload` の原子的書き込み、宛先シャード内部バッチ確定での `origin_default` 補完・送信元テナント ID を持たない `inbox_dedup` によるちょうど 1 回の格納・送信元→宛先→送信元 ACK 削除の厳密単調な論理時刻（$T_1 < T_3 < T_4$）、送信元 `T_4` 削除確認後の `retired_dedup` 移管と 2 時間経過後の `TableDeleteRange` 一括回収、および `outbox_meta` 消去後の `outbox_payload` 時間バケット（一部のみ完了した古い時間バケットや一部削除されたバケットに対するコピー退避ワーカーなしの直接 `TableDeleteRange` を含む）の一括回収、ならびに単一チェックポイント・状態の要約への統合（[パーティション横断の非同期 Outbox（`EMIT ASYNC INTO`）](design/architecture.ja.md#パーティション横断の非同期-outboxemit-async-into)、[時刻](design/transactions.ja.md#時刻)、[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)）。
* テナントライフサイクル・Outbox の一時停止と手動破棄：`FENCE TENANT` 中の送信元排出および宛先受け入れの一時停止と解除後の再開、単一シャード上の未完了イベント（固定検査順 1. Consumer・Queue 未処理 `'pending'` → 2. DLQ `'dlq'` → 3. 未可視時刻指定 `'scheduled'` → 4. 送信 Outbox `'outbox'`）が残るテナントに対する既定の `PURGE TENANT` 拒否（`TENANT_NOT_DRAINED`、`pendingCategory`・`pendingCount`）、`PURGE TENANT [FORCE]` による `inbox_dedup` と `retired_dedup` を含む完全範囲消去（`SE-8`、`EV-11`）、宛先 Stream・Queue 削除時（`cause = 'target_dropped'`）の自動破棄、`Control` RPC による非破壊の一時停止 `PAUSE OUTBOX` / `RESUME OUTBOX`（宛先 Adjudicator での停止中着信拒否とバリア再確認付きの収束 `ControlResponse.changed`、`system.server.outbox_paused`、`osmia_outbox_paused`）および緊急破棄 `DROP OUTBOX { FROM | TO } { TENANT <型名> <式> | GLOBAL } [ON <stream|queue>]`（Fence 中も `fence_token` なしで実行でき、`TO` では削除開始前の全データシャード到達性確認・宛先カットオフ記録・`ShardMap.epoch` 再確認と部分削除後通信異常時の `COMMIT_RESULT_UNKNOWN` 返却を行い、破棄件数を `ControlResponse.count`、`count >= 1` を `changed` で返却）と警告ログ `outbox_event_discarded`、`CROSS TENANT` 専用の `system.outbox` と `osmia_outbox_*`（`cause`：`target_dropped`・`manual_drop`）指標（[`TRUNCATE` と `PURGE`](design/tenants.ja.md#truncate-と-purge)、[`FENCE TENANT` と `UNFENCE TENANT`](design/tenants.ja.md#fence-tenant-と-unfence-tenant)、[Outbox の一時停止と手動破棄](design/streams.ja.md#outbox-の一時停止と手動破棄)、[文の結果](design/sql.ja.md#文の結果)、[`system.outbox`](design/system-views.ja.md#systemoutbox)、[監視指標](design/operations.ja.md#監視指標)）。
* 定義ファイルと Protobuf の更新：`defs/statements.txtpb`（`PAUSE OUTBOX`、`RESUME OUTBOX`、`DROP OUTBOX`）、`defs/reasons.txtpb`（`TENANT_NOT_DRAINED`、`pendingCategory`、`pendingCount`、および送信元 Outbox 容量上限 `BUFFER_FULL` / `TENANT_QUOTA_EXCEEDED` の `limit = "outbox"`）、`defs/keys.txtpb`（`outbox_meta`、`outbox_payload`、`inbox_dedup`、`retired_dedup`）、`defs/systemviews.txtpb`（`target_type`・`target_schema`・`target_name`・`target_tenant_type`・`target_tenant` を持つ `system.outbox`、`system.server.outbox_paused`）、`defs/metrics.txtpb`（`osmia_outbox_paused`、`osmia_outbox_pending_events`、`osmia_outbox_pending_bytes`、`osmia_outbox_oldest_age_seconds`、`osmia_outbox_delivered_events_total`、`osmia_outbox_discarded_events_total`）、`defs/events.txtpb`（`target_type`・`target_schema`・`target_name` を持つ `outbox_event_discarded`）、`proto/osmia/v1/database_service.proto`（`ControlResponse.count`）、`proto/internal/v1/`。

**後に回すもの**

* `DISK_FULL` 中の `DROP OUTBOX` 受け入れと、配送済み `outbox_payload` および `retired_dedup` を含む 24 時間以内の物理消去の規模検査（[Milestone 29](#milestone-29ディスクの空き)）。
* バックアップからの時点復元（PITR）におけるシャード横断の因果整合カット（$T_{\text{source}} \le T_{\text{dest}}$ による孤児副作用防止）の照合（[Milestone 30](#milestone-30バックアップと復元)）。
* `EMIT ASYNC INTO` の対象 Stream・Queue の `EMIT ASYNC` 権限と `DROP OUTBOX` の権限（単一テナント指定では対象テナント型の `ANY TENANT`＋`PURGE` または `admin`、`GLOBAL` 指定では `admin`）・シャード別監査、および `system.outbox` の `CROSS TENANT` 閲覧権限（[Milestone 31](#milestone-31認証と権限)）。
* `osmia import --tenant <型名>:<ID> --replace --discard-incoming-outbox`（[Milestone 37](#milestone-37マイグレーション)）、公式 SDK のパーティション固定 `Scope()` および明示的に `ACK` を添付する `AckTransaction` / `AckIdempotentTransaction` / `AckBatch`（[Milestone 39](#milestone-39公式-sdk)）、`osmia query check` の `EMIT ASYNC INTO` 静的証明（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)）、Multi-Raft 構成でのノード間 Outbox 配送とシャード移動・分割をまたぐ `(origin_shard_map_epoch, source_lsn, emit_ordinal)` 順序維持（[Milestone 41](#milestone-41raft-による複製)、[Milestone 42](#milestone-42メンバー変更と復旧)）、および `osmia ui` での `system.outbox` 表示（[Milestone 44](#milestone-44指標の履歴と-webui)）。

**完了の条件**

* EV-11 の照合を始める。複数のテナント軸（例：[複数のテナント軸を持つアプリの設計パターン](design/tenants.ja.md#複数のテナント軸を持つアプリの設計パターン)の店舗と顧客）、および Global Shard（グローバル Stream・Queue）をまたぐ双方向の `EMIT ASYNC INTO`（`FROM <SELECT>` ファンアウト・`ORDERING KEY`・`HEADERS` を含む）と Consumer の `CommitTx.steps` 決着、`PAUSE / RESUME OUTBOX` を回す負荷で、送り元のロールバック時に宛先へ一切届かず、コミット時に宛先へちょうど 1 回・同一 `(送信元, 宛先)` パーティション組ごとにコミット順かつ $T_{\text{source}} \le T_{\text{dest}}$ で届くことを確かめる。
* 特定の宛先テナントが `FENCE TENANT` 中または `max_bytes_per_tenant` 満杯（`on_full = 'REJECT'`）の間も、同じ送信元から別の宛先テナントやグローバル Stream への Outbox 配送が詰まらずに進み、遮断解除や空き回復の後に保留分が欠損・重複・順序逆転なく届くことを確かめる（TN-4、EV-11）。
* 未完了イベント（`'pending'`・`'dlq'`・`'scheduled'`・`'outbox'`）があるテナントへの `PURGE TENANT` が `TENANT_NOT_DRAINED`（`pendingCategory`・`pendingCount` 付き）で拒否され、`PURGE TENANT [FORCE]` が `inbox_dedup` を含む当該テナントのキー範囲をすべて消し、`DROP OUTBOX`（`ON <stream|queue>` 指定を含む）が定めた対象だけを破棄して `ControlResponse.count` と `outbox_event_discarded` を記録することを確かめる。
* 検証ハーネスに、複数シャード・複数 `TENANT TYPE` 間の `EMIT ASYNC INTO`、配送途中（宛先確定後・送信元 `outbox_meta` 消去前を含む）の `SIGKILL` と重複再送、`FENCE TENANT`、`PURGE TENANT [FORCE]`、`DROP OUTBOX`、`DROP STREAM` を加え、TX-1〜TX-7、EV-1〜EV-11、TN-1、TN-2、TN-4、およびチェックポイント再生照合がすべて通る。

## 段階 4：永続性の運用

KV Store・Columnar Store・Stream Store の 3 つの Store がそろった状態で、ディスクが足りないときと、ディスクが壊れたときに備える。この段階は [Milestone 31](#milestone-31認証と権限)（認証と権限）と並行して進められる。これ以後の Milestone は、足した状態を、復元の照合に加える。

### Milestone 29：ディスクの空き

**前提と並行実行**

* **開始の前提：** [Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 24](#milestone-24テナント型とパーティション軸の統一)〜[Milestone 28](#milestone-28パーティション横断の非同期-emit)、[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip) の完了（KV Store・テーブルの列投影を持つ Columnar Store・型付き Stream Store の 3 系統のストレージ、`ACK`/`NAK`/`DEFER`/`TERM`、Schedule、テナント型と非同期 Outbox、名目型・リンク・共有テーブル、名前付きパラメータと動的 SQL、一括書き込みの行単位エラー捕捉、およびテナントの遮断がそろっていること）。
* **並行できる Milestone：** [Milestone 31](#milestone-31認証と権限)、[Milestone 32](#milestone-32外部の-jwt)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)（前提完了後）。

**作るもの**

* 書き込みを断る単一閾値と、その間の振る舞い（[ディスクの空きと書き込みの失敗](design/operations.ja.md#ディスクの空きと書き込みの失敗)）。ノード共有のバックグラウンド書き直し同時実行ゲートの下で KV Store・ローカル `RefKV`・Columnar 1 パート Rewrite・Stream 1 セグメント Rewrite の作業領域＋`64 MiB`＋安全余白 `256 MiB` を予約した単一閾値判定、範囲削除・ファイル解放で空き容量を増やす操作（`TRUNCATE`、`DROP`、`DROP OUTBOX`、`CANCEL`、`PURGE TENANT [FORCE]`、Stream `max_age`・DLQ `dead_letter_max_age` 削除）、単独 `FENCE TENANT`・`PURGE TENANT` を伴う `FENCE TENANT`・および `UNFENCE TENANT`、進行を止める一時停止制御（この時点で存在する `PAUSE { SCHEDULE | CONSUMER | QUEUE | OUTBOX }`）、単独決着 `ACK` / `NAK` / `DEFER` / `TERM`・`Extend`（`DISK_FULL` 中の `idempotency_ttl <= 1 時間` 制限を含む）、ならびに確定済みの消去を回収する全 Store の物理消去ステップ（KV・`RefKV` の範囲削除と下位レベルのファイルの書き直し、列投影の `.cpart` の書き直し、Stream の混在・末尾 `.seg` ローテーションと消去 Rewrite）の `DISK_FULL` 中継続と、単一行 `DELETE` の拒否および Schedule・宛先 `DISK_FULL` 時の非同期 Outbox 配送待機を含む。
* 消したデータが、WAL とデータディレクトリ（KV Store・`RefKV`・Columnar Store・Stream Store のすべてのファイル）から消えるまでの上限（[消したデータが残る時間](design/operations.ja.md#消したデータが残る時間)）。範囲の削除（`PURGE TENANT [FORCE]`・`TRUNCATE`・`DROP`）の上限と、単一行の `UPDATE` の古い値と `DELETE` の 168 時間の上限（KV Store の下位レベルのファイルと列投影の `.cpart` の両方）を含む。この時点にある、データを消す文で確かめる。データを消す文が増える Milestone で、広げる。

**後に回すもの**

* テーブルの行の `TTL`（`DISK_FULL` 中は待機）および DDL ジョブの空き回復待機の振る舞い（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。

**完了の条件**

* 検証ハーネスに、ディスクの空きの不足を加える。
* 節の規則を、空きを閾値の前後に動かして確かめる。見込みの警告は、時計の注入で確かめる。
* 規模の検査：KV Store・Columnar Store・Stream Store のすべてについて、容量を空ける操作の後に、ディスクの空きが戻る。
* 消したデータにだけ現れるバイト列が、上限の時間の後に、WAL とデータディレクトリのどのファイル（KV・`.cpart`・`.seg`）にも現れない（SE-8、CL-4）。範囲の削除と、単一行の `UPDATE` の古い値と `DELETE` の両方で確かめる。時計の注入で確かめる。上限の前にプロセスを止めて起動し直した場合と、書き込みのないサーバーでも確かめる。
* 場面：負荷の途中で、閾値を下回る。断っている間の、容量を空ける操作（`CANCEL` を含む）と `ACK` / `NAK` / `DEFER` / `TERM`・`Extend`。ディスクの空きの不足で Schedule がティックを積むのを待つ。再開の直後の、プロセスの強制終了。

### Milestone 30：バックアップと復元

**前提と並行実行**

* **開始の前提：** [Milestone 29](#milestone-29ディスクの空き) の完了（3 つの Store のディスク空き制御と物理消去上限）。
* **並行できる Milestone：** [Milestone 31](#milestone-31認証と権限)、[Milestone 32](#milestone-32外部の-jwt)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)（前提完了後）。特に `BackupStore`（S3 / `file://`）と `osmia restore` は認証・権限層と独立しているため並行しやすい。

**作るもの**

* WAL とベースチェックポイント（単一 `checkpoint_lsn` で揃った KV Store・Columnar Store・Stream Store の 3 系統）の送信、保持、共通安全復元上限 $T_{\text{safe}} = \min_s H_s$ と `ref_lsn` / `catalog_version` / `shard_map_epoch` 整合による `osmia restore`（64 シャード超の複数ノードバックアップからの単一ノード復元許容を含む。[バックアップと復元](design/operations.ja.md#バックアップと復元)）。
* 消したデータが、送り先から消えるまでの上限（[消したデータが残る時間](design/operations.ja.md#消したデータが残る時間)）。範囲の削除と、単一行の更新と削除の両方の上限を含む。
* 単一ノードの、データの破損からの復旧の手順（[止まり続けるときの復旧](design/errors-and-logs.ja.md#止まり続けるときの復旧)）。
* バックグラウンドの静止（`--quiesce`、既定で静止復元する `osmia restore`、`Control` の `PAUSE BACKGROUND` / `RESUME BACKGROUND`、`system.server.background_paused`、`osmia_background_paused`、Schedule 再開起点時刻のカタログ永続化、および静止中の確定状態ベース `receipt` 有効性）と物理インスタンス複製 `osmia clone --from <アドレスまたはパス> --data-dir <新しいディレクトリ>`（新しい DB ID、単一ノード構成、`background_paused = TRUE`、およびカタログ内のトークン・トークン発行元キー範囲の空初期化での完成）（[バックグラウンドの静止と複製](design/operations.ja.md#バックグラウンドの静止と複製)、[`osmia clone`](design/cli.ja.md#osmia-clone)）。定義ファイルの更新：`defs/serverflags.txtpb`（`--quiesce`）、`defs/statements.txtpb`（`PAUSE BACKGROUND`、`RESUME BACKGROUND`）、`defs/cli.txtpb`（`clone`）、`defs/systemviews.txtpb`（`system.server.background_paused`）、`defs/metrics.txtpb`（`osmia_background_paused`）。

**後に回すもの**

* 復元後冪等キー再生時の現在 DB ID での元のコミット位置 `watermark` 返却（[Milestone 34](#milestone-34watch-クエリ)）。
* 文の統計とテナントの統計が復元後も残ることの検証（[Milestone 33](#milestone-33実行中のクエリと文の統計)）。
* 復元・複製した DB で未完了の DDL ジョブおよび DML ジョブが一時停止状態で始まる規則（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。

**完了の条件**

* 検証ハーネスに、復元を加える。保持の期間の中の時点を、種から選んで復元する。OP-2 の照合を始める。
* 検証ハーネスに、バックアップの送り先の障害を加える。
* データディレクトリを捨てて、復元する。復元した状態は、KV・Columnar・Stream の 3 Store と非同期 Outbox のすべてについて、コミット順のどこかまでを実行した状態と一致し、シャードをまたぐ `EMIT ASYNC INTO` についても因果時刻（$T_{\text{source}} \le T_{\text{dest}}$）により「送り元はロールバックされたのに宛先の副作用だけが残る」孤児状態が起きないことを確かめる。失った分は、捨てた時点で、まだ送れていなかった WAL に収まる。
* 復元した DB で、Schedule の自動発火と一時停止、および Consumer の一時停止の規則が成り立つ。時計の注入を使う。
* 送り先は、S3 互換のオブジェクトストレージ（`AWS_ENDPOINT_URL_S3` による接続先指定、仮想ホスト形式とパス形式、および `If-None-Match: *` による印の条件付き作成と競合応答を含む）と、`file://` の両方で確かめる。
* 保持の期間は、時計の注入で確かめる。
* 消したデータにだけ現れるバイト列が、上限の時間の後に、送り先のどのファイルにも現れない。上限の前は、消す前の時点への復元が、そのデータを戻す。時計の注入で確かめる。
* 場面：チェックポイントの送信の途中での、プロセスの強制終了。送り先に届かない間のコミット。保持の期間の端の時点への復元。復元した DB での、書き込みと配信の再開。
* OP-4 の照合を始める。`--quiesce`・`osmia restore`・`osmia clone`（稼働中サーバーおよび停止中データディレクトリの両方）・`PAUSE BACKGROUND` のいずれでも、静止中は Consumer 配信・期限切れ、Schedule 自動発火、Outbox 配送、論理 TTL・可視化が一切確定せず、通常の読み書き・マイグレーション検証は行え、`RESUME BACKGROUND` で再開し、かつ `osmia clone` が元の稼働中 DB のコミットを止めないことを確かめる。

## 段階 5：認証、権限、観測

`localhost` の外で待ち受けられるようにし、これまでに作った全オブジェクトと文の権限・監査を 1 度でそろえる。これ以後の Milestone は、足した文とオブジェクトについて、権限の規則まで確かめる。

### Milestone 31：認証と権限

**前提と並行実行**

* **開始の前提：** [Milestone 15](#milestone-15オンラインのスキーマ変更)、[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)、[Milestone 24](#milestone-24テナント型とパーティション軸の統一)〜[Milestone 28](#milestone-28パーティション横断の非同期-emit)、[Milestone 49](#milestone-49一括書き込みの行単位エラー捕捉on-row-error-skip) の完了（名目型・テナント型・テーブル・`LINK`・`SHARED`・オンライン `ALTER TABLE`・型付き Stream（`EMIT ASYNC INTO` と `DROP OUTBOX` を含む）とオンライン `ALTER STREAM`・Consumer・Queue・`DEFER`・`unsettled_events()` および DLQ（`INSERT INTO dead_letters()` を含む）・Schedule・`Control` RPC、名前付きパラメータと動的 SQL、一括書き込みの行単位エラー捕捉、およびテナントの遮断と自動採番の設定がそろっていること）。
* **並行できる Milestone：** [Milestone 29](#milestone-29ディスクの空き)、[Milestone 30](#milestone-30バックアップと復元)（永続性の運用）。

**作るもの**

* 認証が有効になる条件と、TLS（[既定の状態](design/security.ja.md#既定の状態)）。
* 静的トークン（`CREATE TOKEN ... SET ...` / `ALTER TOKEN ... SET ...` / `DROP TOKEN`、`osmia_tok_<43文字>` と `sha256` 検証子登録、`system.tokens.sha256`）と、最初の管理者（[静的トークン](design/security.ja.md#静的トークン)、[最初の管理者](design/security.ja.md#最初の管理者)）。`--admin-token` の正規形式検査と `osmia create-admin-token`、ならびに `defs/statements.txtpb`（`CREATE TOKEN`・`ALTER TOKEN`）と `defs/systemviews.txtpb`（`system.tokens.sha256`）の更新を含む。
* ロールと権限（[権限](design/security.ja.md#権限)、[組み込みのロール](design/security.ja.md#組み込みのロール)）。
* 認証情報とテナント ID（[テナント ID を指定できる認証情報](design/tenants.ja.md#テナント-id-を指定できる認証情報)、[読み書きできる範囲](design/tenants.ja.md#読み書きできる範囲)）。
* システムビューの権限（[`defs/systemviews.txtpb`](../defs/systemviews.txtpb) の `accesses` / `access` 区分の廃止、新規ロールの既定権限ゼロ、`GRANT` / `REVOKE SELECT ON TABLE system.<ビュー名>` と `system.grants`（`ON TENANT TYPE` の `object_type = 'TYPE'` 統一を含む）への記録、`read_all` の全 Schedule およびスキーマカタログ定義 12 ビュー `SELECT`、`monitor` の全 `system.*` `SELECT` と `system.*` 横断 `CROSS TENANT` 権限、全システムビューへの暗黙行フィルタなしの TN-3 適用）と、`/metrics` の認証（[システムビューの閲覧範囲](design/security.ja.md#システムビューの閲覧範囲)、[エンドポイントと認証](design/operations.ja.md#エンドポイントと認証)）。
* 監査（`PURGE TENANT` の監査記録、`Control` の `changed = true` 時のみの出力規則、`DROP OUTBOX` のシャード別監査、ならびに `audit` の `statement` 正規化と対象識別子フィールド `tenant_type`・`tenant`・`shard_id`・`count` 記録および `defs/events.txtpb` 更新を含む。[監査](design/errors-and-logs.ja.md#監査)）。
* リモート操作コマンドの、`--token`、`--tls-ca`、`--insecure`（[リモート操作コマンド共通](design/cli.ja.md#リモート操作コマンド共通)）。
* `osmia ready`（[`osmia ready`](design/cli.ja.md#osmia-ready)）。この Milestone で [`defs/cli.txtpb`](../defs/cli.txtpb) に加える。
* これまでに作ったすべての文と RPC（全 RPC 共通の `Scope ∩ Role → Fence → Idempotency` 検査順序、対象削除後の DDL 冪等再生フォールバック権限、名目型、テナント型と `ON TENANT TYPE <型名>` の `ANY TENANT`・`CROSS TENANT SELECT`・`FENCE`・`PURGE` 権限、テーブル（`JOB` 権限を含む）、`LINK`、`SHARED` テーブル、オンライン `ALTER TABLE`、型付き Stream（`EMIT ASYNC`・`SUBSCRIBE` 権限を含む）、Queue（`EMIT ASYNC` を含む `ON QUEUE` 権限一式）、`EMIT ASYNC INTO`、`DROP OUTBOX`（単一テナント指定時の `ANY TENANT`＋`PURGE` 権限対応を含む）、オンライン `ALTER { STREAM | QUEUE }`、Consumer（`dead_letters()` 直接投入用の `INSERT` 権限を含む）、`DEFER`、`unsettled_events()`、`INSERT INTO dead_letters()`、Schedule、`PURGE TENANT`、`FENCE TENANT`、`UNFENCE TENANT`、`SET AUTO_INCREMENT`、`Consume`、`Extend`、`Control`）の、権限と監査。

**後に回すもの**

* JWT と、テナントに縛られた JWT の規則（[Milestone 32](#milestone-32外部の-jwt)）。
* `system.queries`・`KILL QUERY`・文の統計・テナントの統計の権限と閲覧範囲（[Milestone 33](#milestone-33実行中のクエリと文の統計)）。
* ジョブの権限と `system.jobs` の閲覧範囲（[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)）。

**完了の条件**

* 権限の総当たりが通る。この時点であるすべての文と RPC（記録済みの `idempotency_key` に対する別ロールや `REVOKE` 後の再送・再利用の `PERMISSION_DENIED` 拒否と、同一必要権限を持つ別トークンでの再生成功を含む）について、権限がある場合と、ない場合を確かめる。組み合わせは、設計書の表から作る。
* TN-3 の照合を、行・イベント・配信・システムビュー・運用制御について始める。
* 断るかどうかが、対象のデータがあるかどうかに、よらない。同じリクエストを、データがある場合と、ない場合で送り、同じエラーが返ることを確かめる。
* 権限の変更と失効が、定めた時点で効く（[権限の変更・失効が効くタイミング](design/security.ja.md#権限の変更失効が効くタイミング)）。Consumer の `CONSUME` 取り消しによる `Consume` ストリーム切断、および期限切れ（仮想時計）を含む。
* 出力の照合の目印に、トークンの値を加える。トークンの値が、システムビューと、冪等キーのために記録した応答にも現れないことを、適合テストで確かめる。
* `localhost` 以外で待ち受けるときの起動の条件、`--insecure` と `--tls-cert`・`--tls-key`・`--raft-ca` の排他、および TLS 有効時・平文時の両方で 1 つの `--listen` ポートが gRPC（HTTP/2）と HTTP/JSON・`/metrics`・`/healthz`・`/readyz`（HTTP/1.1 と HTTP/2）を受け付けることを確かめる。
* `osmia ready` が、起動中（`503`）と停止中のサーバーに対して終了コード `1` を返し、準備完了したサーバー（認証有効の構成と TLS 構成を含む）に対して認証なしで終了コード `0` を返すこと、`--token`（`OSMIA_TOKEN`）を指定してもリクエストにトークンの値を送らないこと、および `--tenant`（`OSMIA_TENANT`）・`--fence-token`（`OSMIA_FENCE_TOKEN`）と `--tls-ca`・`--insecure` の同時指定を終了コード `3` で断ることを確かめる。

### Milestone 32：外部の JWT

**前提と並行実行**

* **開始の前提：** [Milestone 31](#milestone-31認証と権限) の完了（認証基盤、ロール・権限、TN-3、および [Milestone 16](#milestone-16stream-と-emit) の DDL 設定項目の書き方）。
* **並行できる Milestone：** [Milestone 29](#milestone-29ディスクの空き)、[Milestone 30](#milestone-30バックアップと復元)、[Milestone 33](#milestone-33実行中のクエリと文の統計)〜[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)、[Milestone 39](#milestone-39公式-sdk)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)。外部 JWT / JWKS 検証は独立した枝であり、後続の多くの Milestone と並行して進められる。

**作るもの**

* トークン発行元 `CREATE TOKEN ISSUER <発行元> FOR <issuer文字列リテラル> SET ...` / `ALTER TOKEN ISSUER <発行元> SET ...` / `DROP TOKEN ISSUER`（不変の `FOR <issuer>` と可変の `SET` 7 項目：`jwks_url`・`audience`・`roles`・`subject`・`role_claim`・`tenant_type`・`tenant_claim`、`(issuer, audience)` 排他規則、発行元別 JWKS キャッシュ、15 段階 `authfailures` 順序、`DROP ROLE` / 最後の `admin` 検査との統合、静的定義ビュー `system.token_issuers` 9 列と全ノード集約 `system.token_issuer_stats` 4 列の `defs/systemviews.txtpb` への反映）と、JWT の検証（[外部の認証基盤が発行する JWT](design/security.ja.md#外部の認証基盤が発行する-jwt)）。
* テナント（種類と ID の組）に縛られた JWT のスコープとロール権限の直交規則（`Scope ∩ Role`：単一テナントリクエスト入口検査、付与ロールが必要な権限を持つときの当該テナントに対する単一テナント `ExecuteTx`・`Transaction`（`FENCE TENANT`・`UNFENCE TENANT`・`PURGE TENANT` を含む）・`Query`（モード ① 対応の 6 ビュー `system.jobs` を含む）・`Watch`・単一テナント `StartJob` / `ControlJob`・`SubscribeInit.tenant` 指定の `Consume`・`Extend` の許可と、`tenant` を省略または別テナントを指定したすべての操作（`ExecuteCatalogTx`・`ApplyMigration`・`Control`・非テナント `StartJob` / `ControlJob`・`SubscribeInit.tenant` なしの `Consume`・`CROSS TENANT`・`/metrics`）の拒否、およびテナント非束縛 `TOKEN ISSUER` のみを対象とする最後の `admin` 検査）（[権限](design/security.ja.md#権限)、[テナント ID を指定できる認証情報](design/tenants.ja.md#テナント-id-を指定できる認証情報)、[トランザクションの外の RPC](design/tenants.ja.md#トランザクションの外の-rpc)、[システムビューの閲覧範囲](design/security.ja.md#システムビューの閲覧範囲)）。
* 認証マニフェスト `auth.toml`（`[[token]]` と `[[token_issuer]]`、`{ env = "<変数名>" }` による型付き環境変数参照を含む）と `osmia auth sync`（`--dry-run`、および単一 `ExecuteCatalogTx` による静的トークン（予約名 `admin` を除く）とトークン発行元の追加・更新・削除の原子的収束）（[`osmia auth`](design/cli.ja.md#osmia-auth)）。この Milestone で [`defs/cli.txtpb`](../defs/cli.txtpb) に `auth sync` を加える。

**後に回すもの**

* インメモリのスキーマ宣言ローダを用いるオフライン検査 `osmia auth check`（[Milestone 37](#milestone-37マイグレーション)）。

**完了の条件**

* テスト用の発行元で、受け付けるすべての署名アルゴリズムを確かめる。受け付けないと定めた JWT は、すべて断る。
* 時刻の境目を、仮想時計で確かめる。
* 検証ハーネスに、公開鍵の取得先の障害を加える。
* 権限の総当たりと、TN-3 の照合に、テナントに縛られた JWT を加える。
* `osmia auth sync` が、`{ env = "<変数名>" }` の解決（未設定・空文字での終了コード `3` と秘密値非露出を含む）、静的トークン（予約名 `admin` 保護と `sha256` 重複検査を含む）およびトークン発行元の追加・変更（`jwks_url` 不変時の JWKS キャッシュ維持と `issuer` 変更時の同一トランザクション再作成を含む）・削除・変更なし（No-Op）の単一 `ExecuteCatalogTx` 収束、`--dry-run`、ならびに最後の `admin` 保護をすべて満たすことを確かめる。

### Milestone 33：実行中のクエリと文の統計

**前提と並行実行**

* **開始の前提：** [Milestone 20](#milestone-20schedule-とconsumer-の一時停止)（`Control` RPC）、[Milestone 30](#milestone-30バックアップと復元)（復元後の統計保持の確認）、[Milestone 31](#milestone-31認証と権限)（システムビューと `Control` の権限・閲覧範囲）の完了。
* **並行できる Milestone：** [Milestone 32](#milestone-32外部の-jwt)、[Milestone 34](#milestone-34watch-クエリ)〜[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)。

**作るもの**

* 実行中のクエリの一覧（モード ② 全ノード集約・所有者絞り込みなし）と、`admin` 専用の収束 `KILL QUERY`（非 `admin` 入口 `PERMISSION_DENIED`、終了時 `changed = true` / 終了済み `changed = false`、`DISK_FULL` 中の受け入れ、`audit.query_id` を含む。[`system.queries` と `KILL QUERY`](design/system-views.ja.md#systemqueries-と-kill-query)）。
* `tag`（[`tag`](design/api.ja.md#tag)）。
* 文の統計（`StartJob` を含む全 SQL 文の正規化計上、`ROW`・`ERROR`・`SKIP` を含む文脈キーワードの大文字正規化、`ON ROW ERROR SKIP` 実行の `row_error_count`（`defs/systemviews.txtpb`）、ならびに `max_value_bytes`・`max_memory_bytes`・`max_scan_bytes`・`max_write_bytes`・`max_read_record_bytes` を含む）（[文の統計](design/system-views.ja.md#文の統計)）。
* テナントの統計（`DEFER` を含む `settled_event_count`、Consumer と Queue の配信・決着計上、および `CROSS TENANT` 専用での Global Shard・全 Tenant Shard の集約）（[テナントの統計](design/system-views.ja.md#テナントの統計)）。定義ファイルの更新：`defs/systemviews.txtpb`（`system.tenant_stats`（`tenant_type` 列を含む））、`defs/keys.txtpb`（`tenant_stats`）、`defs/metrics.txtpb`（`osmia_tenant_stats_period_tenants`、`osmia_tenant_stats_bytes`）。
* 因果リンク：ステップの実行順にかかわらず決着（`ACK`・`NAK`・`DEFER`・`TERM`）を含むトランザクションが出したすべてのイベント（同期 `EMIT INTO`・非同期 `EMIT ASYNC INTO`・`TRIGGER SCHEDULE`・`INSERT INTO dead_letters()`）の `_caused_by`（`Array(UUID)` および `DeliveredMessage.caused_by`）への重複のない決着元 `_event_id` コミット時自動記録（[因果リンク](design/consumers.ja.md#因果リンク)、[Stream を読む](design/streams.ja.md#stream-を読む)、[システムビューの閲覧範囲](design/security.ja.md#システムビューの閲覧範囲)）。

**完了の条件**

* 文の形の規則（[文の形](design/system-views.ja.md#文の形)）を、機械的に作った文で確かめる。
* 文の統計とテナントの統計が、チェックポイントに入っている。再起動と復元の後も、残る。
* 保存と消去の規則（[保存](design/system-views.ja.md#保存)、[テナントの統計の保存と消去](design/system-views.ja.md#テナントの統計の保存と消去)）を、ディスクに書く構成で、時計の注入、`DISK_FULL`、プロセスの強制終了、および `PURGE TENANT`（コミット直後の不可視化、進行中だった操作の完了で復活しないこと、24 時間以内の物理消去）で確かめる。
* テナントの統計の読み取りが、保持量が上限に達していても文の作業メモリの上限を超えないこと、および休止しているテナントが行を持たないことを確かめる。
* 非 `admin` の認証情報（テナント束縛 JWT、`monitor`、`system.queries` 閲覧権限なしを含む）からの `KILL QUERY` が実行 ID の有無によらず他ノード問い合わせなしで `PERMISSION_DENIED` になり、`admin` からの `KILL QUERY` が実行中クエリの終了時に `changed = true`、すでに終了済みの ID に対して `changed = false` で成功する。
* 場面：`KILL QUERY` と、コミットの競り合い。区切りの上限を超える数の、`tag` と文の形、および 1 シャードのテナント（`is_other` への合算と `128 MiB` 超過による古い区切りの消去）。
* EV-12 の照合を始め、EV-11 を `_caused_by` に広げる。`EMIT ASYNC INTO` をまたぐ多段パイプラインの `_caused_by` 連鎖を確かめる。

### Milestone 34：Watch クエリ

単一パーティションの決定論的な `SELECT` に対する最初の確定変更をストリームで受け取れるようにし、アプリケーションがポーリングや外部の通知基盤なしに表示更新・キャッシュ無効化・状態変化待機を行えるようにする。

**前提と並行実行**

* **開始の前提：** [Milestone 20](#milestone-20schedule-とconsumer-の一時停止)（`Control` RPC）、[Milestone 30](#milestone-30バックアップと復元)（`osmia restore`・`osmia clone` による DB ID 分岐と `DISK_FULL`）、および [Milestone 31](#milestone-31認証と権限)（`SELECT`・`ANY TENANT` の権限、実行中 `REVOKE` とトークン失効、システムビューの閲覧範囲）の完了。
* **並行できる Milestone：** [Milestone 32](#milestone-32外部の-jwt)、[Milestone 33](#milestone-33実行中のクエリと文の統計)、[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)。

**作るもの**

* 単一パーティション `Query`・`ExecuteTx`・`BeginTx` / `CommitTx` の `watermark` / `min_watermark` と、`Watch` RPC（gRPC および HTTP/JSON の Connect サーバーストリーミング）：DB ID を内包する不透明な一貫性ウォーターマーク（別歴史の DB ID 不一致での `WATERMARK_INVALID`、復元後の冪等キー再生時の現在 DB ID での元のコミット位置 `watermark` 返却、および `min_watermark` の冪等キー開始リクエスト比較からの除外）、原子的待機枠登録位置 $W_{\text{reg}}$ での最新認証・スコープ・遮断・現存オブジェクト権限再確認と `(W_base, W_reg]` の隙間検査（カタログの `name`・`descriptor` 同一性連続確認と、第 1 段階バインドで対象削除済み `OBJECT_NOT_FOUND` 時の `WATCH_STATE_CHANGED` 送出を含む）、受け付けるクエリと静的拒否規則（`CROSS TENANT`・`unsettled_events(<consumer|queue>)`・`system.*`・`EXPLAIN`・`NOW()`・`uuidv7()`・`uuidv4()`・および一意順序や高々 1 行の根拠を持たない非決定的 `ARRAY(<query>)` / `LIMIT`［`WITH` CTE の一意キー射影伝播と 2 項目 `, unnest(...)` の除外を含む］の `INVALID_REQUEST` 拒否）、二段階アドミッション（初回評価後の即時スナップショット解放、読取範囲上限 `256 KiB` の `TX_TOO_LARGE` `watch_read_record`、ノードあたり同時待機上限 `10,000` の `SERVER_BUSY` `watches_in_progress`）、隙間無変化確認後の `WATCH_STATE_WATCHING`・30 秒 `WATCH_STATE_HEARTBEAT`・初回交差または定義・名前変更適用完了後の 1 回限りの `WATCH_STATE_CHANGED` 完了（送出直前の失効・遮断再確認優先と `DROP` 時の `WATCH_STATE_CHANGED` 送出を含む）、および `node` 層の確定エントリ適用駆動検知（リーダー競合検証と統合したシャード別共通 `CommitHistory` `128 MiB` と `RefCommitHistory` 照合）（[`Watch` とウォーターマーク](design/api.ja.md#watch-とウォーターマーク)、[`Watch` の状態適用駆動検知と共通 `CommitHistory`](design/architecture.ja.md#watch-の状態適用駆動検知と共通-commithistory)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* `Watch` の権限・即時切断・運用制御：対象オブジェクトの `SELECT`（および非束縛認証情報での `ANY TENANT`）検査、待機中の `REVOKE`・トークン／発行元の削除や変更・有効期限到来による即時切断、不一致 `FENCE TENANT` 適用時の `TENANT_FENCED` 即時切断、`SIGTERM` 停止時の `LEADER_UNAVAILABLE` 即時クローズ、`system.watches` と `admin` 専用の収束 `KILL WATCH`（非 `admin` 入口 `PERMISSION_DENIED`、終了時 `changed = true` / 終了済み `changed = false`、`DISK_FULL` 中の受け入れ、`audit.watch_id` を含む）、および `osmia_watches_active`・`osmia_watch_read_record_bytes`・`osmia_watch_events_total` 指標（[権限の変更・失効が効くタイミング](design/security.ja.md#権限の変更失効が効くタイミング)、[`FENCE TENANT` と `UNFENCE TENANT`](design/tenants.ja.md#fence-tenant-と-unfence-tenant)、[`system.watches` と `KILL WATCH`](design/system-views.ja.md#systemwatches-と-kill-watch)、[監視指標](design/operations.ja.md#監視指標)）。
* 定義ファイルと Protobuf の更新：`proto/osmia/v1/database_service.proto`（`QueryRequest.min_watermark`、`ExecuteTxRequest.min_watermark`、`BeginTx.min_watermark`、`QueryResponse.watermark`、`ExecuteTxResponse.watermark`、`CommitTxResult.watermark`、`Watch` RPC、`WatchRequest`、`WatchResponse`、`WatchState`）、`defs/statements.txtpb`（`KILL WATCH`）、`defs/systemviews.txtpb`（`system.watches`、および `system.queries.kind` の `'WATCH'`）、`defs/reasons.txtpb`（`WATERMARK_INVALID`、および `limit` の `"watch_read_record"`・`"watches_in_progress"`）、`defs/metrics.txtpb`（`osmia_watches_active`、`osmia_watch_read_record_bytes`、`osmia_watch_events_total`）、`defs/events.txtpb`（`audit` の `watch_id`）。

**後に回すもの**

* `system.statement_stats`・`system.tenant_stats` への `Watch` 初回評価の計上（[Milestone 33](#milestone-33実行中のクエリと文の統計) と並行する場合は後から統合する側で結線する）。
* 公式 SDK の `Watch` / `WatchQuery`（[Milestone 39](#milestone-39公式-sdk)）および `osmia query check` の `watchable` 静的検証・コード生成（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)）。
* 高可用性構成でのフォロワー／Read-only Learner `Watch`、担当シャード・Meta Shard・Global Shard リーダー疎通喪失時の `LEADER_UNAVAILABLE` 切断、`InstallSnapshot` / `RefSnapshot` 時の安全側完了、およびシャード移動・分割をまたぐ `epoch` 引き継ぎ（[Milestone 41](#milestone-41raft-による複製)、[Milestone 42](#milestone-42メンバー変更と復旧)）。

**完了の条件**

* 検証ハーネスに `Watch` と `watermark` 引き継ぎ再読取ループを加え、WT-1、WT-2、WT-3（単一ノード範囲）、WT-4、WT-5 の照合を始め、TN-4 を待機中 `Watch` の即時切断に広げる。
* 多段 `LINK`・`SHARED` テーブル参照・サブクエリ・`LIMIT`・ページングを含むクエリで、参照先切り替えと新参照先更新、および初回走査完了と待機登録の隙間へのコミット注入が連続しても `Query` / `ExecuteTx` と `Watch(after_watermark)` の反復が 1 件も変化を取りこぼさず最新状態へ収束すること、ならびに Stream の時刻指定可視化・保持上限削除、および対象テーブルの `ALTER TABLE` / `DROP TABLE`（`DROP` 時は `PERMISSION_DENIED` ではなく `WATCH_STATE_CHANGED`）で確実に発火することを確かめる。
* 禁止構文（`CROSS TENANT`、`unsettled_events(<consumer|queue>)`、`system.*`、`EXPLAIN`、`NOW()`、`uuidv7()`、`uuidv4()`、および一意順序を持たない非決定的 `ARRAY(<query>)` / `LIMIT`）が `INVALID_REQUEST` で、不正または別パーティションの `watermark` が `INVALID_VALUE` で、`osmia restore` や `osmia clone` で分岐した別 DB ID の `watermark` が `WATERMARK_INVALID` で、`256 KiB` を超える読取範囲が `TX_TOO_LARGE`（`limit = "watch_read_record"`）で、`10,000` を超える待機が `SERVER_BUSY`（`limit = "watches_in_progress"`）で拒否されることを確かめる（gRPC と HTTP/JSON の両方）。
* 権限のないクエリの `Watch` 拒否、待機中の `REVOKE`・トークン失効・不一致 `FENCE TENANT`・`KILL WATCH`（非 `admin` からの入口 `PERMISSION_DENIED`、終了時の `changed = true` と終了済み ID への `changed = false`、`DISK_FULL` 中の受け入れを含む）による即時終了、および待機中に `osmia_snapshot_oldest_age_seconds` が増えず上限 `10,000` 本の登録と受信停止クライアントの下でも OLTP コミット時間が上限の導き方の範囲に収まることを確かめる。

## 段階 6：ジョブとマイグレーション

動いている DB の既存データを止めずに変換・削除し、スキーマ宣言から安全にマイグレーションできるようにする。

### Milestone 35：ジョブと、バックグラウンドの DDL

**前提と並行実行**

* **開始の前提：** [Milestone 15](#milestone-15オンラインのスキーマ変更)（オンライン `ALTER TABLE`）、[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)（`Control` RPC）、[Milestone 30](#milestone-30バックアップと復元)（`DISK_FULL` と `osmia restore`・`osmia clone`）、[Milestone 31](#milestone-31認証と権限)（権限と実行中 `REVOKE`、システムビューの閲覧範囲）の完了。[Milestone 32](#milestone-32外部の-jwt)・[Milestone 33](#milestone-33実行中のクエリと文の統計)・[Milestone 34](#milestone-34watch-クエリ) の完了を待たずに開始できる。
* **並行できる Milestone：** [Milestone 32](#milestone-32外部の-jwt)〜[Milestone 34](#milestone-34watch-クエリ)。

**作るもの**

* ジョブ基盤と DDL ジョブの登録・制御：`StartJob` による DDL ジョブ登録（`dry_run`、`idempotency_key`、および対象名前空間の `ALTER` 権限検査。`TENANT KEY` 付き対象でも `ANY TENANT` や `JOB` 権限は不要）、枠と Meta Shard 未完了ジョブ上限（64 件の `SIZE_LIMIT_EXCEEDED` `unfinished_jobs`、シャードあたり直列 1 ワーカーのラウンドロビン実行）、`system.jobs` の 3 実行モード（モード ① 単一テナント・モード ② Meta Shard＋Global Shard・モード ③ `CROSS TENANT` 全シャード、所有者絞り込みなし、`EXCLUDING FENCED` 指定は `INVALID_REQUEST`）、`ControlJob` による `{ PAUSE | RESUME | KILL } JOB` 制御（`tenant` 省略の Meta Shard・Global Shard 非ファンアウト実行と片側未到達時の `LEADER_UNAVAILABLE` 優先、DDL ジョブにおける対象名前空間の `ALTER` または `admin` 権限検査、`ControlJobResponse { state, changed }` と健全シャード Raft 停止バリア＋Schema Lease 満了フォールバック付き収束応答、`DISK_FULL` 中の DDL ジョブ自動待機と `PAUSE / KILL JOB` 受け入れ、`osmia restore` / `osmia clone` での未完了 DDL ジョブの `'PAUSED'` 開始、`audit.job_id` を含む）、および終了済みジョブ記録の 14 日・128 MiB 保持上限と `osmia_jobs`・`osmia_job_records_bytes` 指標（単一テナント・非テナント・横断 DML ジョブと `table_job_lease`・`tenant_job`・`FENCE TENANT` 保守ジョブ束縛は [Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl) で作る）（[ジョブの種類](design/jobs.ja.md#ジョブの種類)、[登録](design/jobs.ja.md#登録)、[枠](design/jobs.ja.md#枠)、[状態と操作](design/jobs.ja.md#状態と操作)、[`system.jobs`](design/system-views.ja.md#systemjobs)、[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* バックグラウンドで処理する変更（`START JOB ALTER TABLE <テーブル> <操作>`）と、同じ `ExecuteCatalogTx` で新規作成した空テーブルへの即時 `ALTER TABLE`（[変更できるもの](design/schema-changes.ja.md#変更できるもの)、[列の値を変換する](design/schema-changes.ja.md#列の値を変換する)）。テーブル（`START JOB ALTER TABLE ... ADD LINK ... ENFORCED` と、`STRING` 列から `AS STRING` の `TENANT TYPE` 列への `START JOB ALTER TABLE ... SET DATA TYPE ...` を含む）を対象とする。
* 索引と制約の追加をまたいで実行していたトランザクションの扱い（[実行中のトランザクションへの影響](design/schema-changes.ja.md#実行中のトランザクションへの影響)）。
* 未完了のジョブがあるオブジェクトの削除（[削除](design/schema-changes.ja.md#削除)）。
* `osmia jobs` と、`osmia jobs wait`（`--tenant` 指定時はモード ① と `--fence-token` 対応、省略時はモード ②、`osmia jobs --cross-tenant` 指定時はモード ③ `CROSS TENANT`）（[リモート操作コマンド](design/cli.ja.md#リモート操作コマンド)、[状態と操作](design/jobs.ja.md#状態と操作)）。

**完了の条件**

* 検証ハーネスに、バックグラウンドの DDL を加える。OP-1 を、DDL のジョブに広げる。JB-3 の照合を始める。
* 定義の照合が通る。成功したジョブの後は、ジョブの間に書き込まれた行を含めて、状態の照合が通る。
* ジョブが、再起動の後に、続きから動く。
* 該当スコープの `system.jobs` を読む権限がない認証情報から実在するジョブを操作した場合のエラーが存在しない ID と同じく `OBJECT_NOT_FOUND`（別テナントや `tenant` 省略に対するテナント束縛 JWT はスコープ外として入口 `PERMISSION_DENIED`）になり、閲覧権限を持つが対象操作権限（DML ジョブでは `JOB` 権限を含む）を持たない認証情報（`monitor` など）が実在するジョブを名指しした場合は `PERMISSION_DENIED`（存在しない ID は `OBJECT_NOT_FOUND`）になり、登録トークンの失効・ローテーション後も同じ対象権限を持つ別トークンから操作できる。
* 場面：ジョブの途中での、プロセスの強制終了。ジョブの間の、並行の書き込み。既存の行の違反による失敗。ジョブの強制終了（`KILL JOB`）と、ジョブの完了の競り合い。一時停止と再開。ジョブを動かすロールの権限の取り消し。

### Milestone 36：DML のジョブとテーブルの TTL

**前提と並行実行**

* **開始の前提：** [Milestone 29](#milestone-29ディスクの空き)（`DISK_FULL` 中の行 TTL 待機）、[Milestone 30](#milestone-30バックアップと復元)（復元・複製した DB での未完了ジョブの一時停止）、[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl)（ジョブ基盤）の完了。
* **並行できる Milestone：** [Milestone 32](#milestone-32外部の-jwt)〜[Milestone 34](#milestone-34watch-クエリ)、[Milestone 39](#milestone-39公式-sdk)（前提完了後）。

**作るもの**

* バックグラウンドの `START JOB [CROSS TENANT] { UPDATE | DELETE }`（対象テーブルの `UPDATE` / `DELETE`・`SELECT` に加えた `JOB` 権限要件、テナント非束縛認証情報による `TENANT KEY` テーブル対象ジョブでの `ANY TENANT` 要件、`Scope ∩ Role` 直交規則に従う単一テナント DML ジョブへのテナント束縛 JWT 許可、および 1 シャード単一パーティション DML 1,000 件上限を含む）（[バックグラウンドの `UPDATE` と `DELETE`](design/jobs.ja.md#バックグラウンドの-update-と-delete)）。
* バックグラウンドの `START JOB [CROSS TENANT] INSERT INTO ... SELECT ...`（枠を占有する入れる先と読む元の双方に対する `JOB` 権限要件、および `FROM` 先頭での `unsettled_events()` 禁止を含む）（[バックグラウンドの `INSERT ... SELECT`](design/jobs.ja.md#バックグラウンドの-insert--select)）。
* データシャード単位の世代付きオブジェクト枠リース `table_job_lease(table_id, shard_id) -> lease_epoch`（登録提案中ガード付き）による単一パーティション DML ジョブと全テナント横断 DML ジョブの排他および `DROP TABLE [CASCADE]` / `DROP SCHEMA [CASCADE]` の全ジョブ統合（`CASCADE` によるデータシャード上の `RUNNING`・`PAUSED`・`FAILED` ジョブの `KILLED` 遷移と相手側テーブル枠の解放、およびリース保有健全データシャードへの削除カタログ版 Raft 適用バリア＋Schema Lease 満了フォールバックによる `JB-3` 保証を含む）、Tenant Shard 単一テナント DML ジョブ記録のテナント接頭辞キー `tenant_job` 格納（終了遷移時の実行用パラメータ・主キー位置除去を含む）、`FENCE TENANT` 中の `PAUSE / KILL JOB` 常時受け入れ・有効な `fence_token` 一致時のみの単一テナント `StartJob` / `RESUME JOB` 受け入れ・`FENCE TENANT REPLACE / FORCE` および `UNFENCE TENANT FORCE` での旧遮断束縛ジョブの束縛解除と `PAUSED` 静止・通常 `UNFENCE TENANT` の未完了保守ジョブ `JOB_IN_PROGRESS` ガード、復元・複製した DB でのジョブの `'PAUSED'` 状態、ならびに `PURGE TENANT` のジョブへの拡張（`tenant_job` 範囲削除による 24 時間以内物理消去を含む）（[枠](design/jobs.ja.md#枠)、[状態と操作](design/jobs.ja.md#状態と操作)、[削除](design/schema-changes.ja.md#削除)、[整合性・性能・運用を支える内部設計と周辺部品](design/architecture.ja.md#整合性性能運用を支える内部設計と周辺部品)、[`TRUNCATE` と `PURGE`](design/tenants.ja.md#truncate-と-purge)）。
* テーブルの行の TTL（閉じ括弧とスコープ句の後の `SET ttl = <timestamp式>` 宣言、期限の式で定義済みのリンク（既定の非強制 `LINK`、`LINK ... ENFORCED`、および `SHARED` テーブルへのリンク）をたどる参照、宣言のときにたどるすべてのテーブルの `SELECT` 権限を求めることと、使われているリンク・テーブル・列の削除と非互換の変更の拒否（`DEPENDENTS_EXIST`）、期限が `NULL` の行（リンク先がない行を含む）を期限切れにしないこと、`LINK ... ENFORCED` の参照先のテーブルと行の TTL の排他（`DEPENDENTS_EXIST` と `INVALID_REQUEST`）、バックグラウンドの削除、`ALTER TABLE ... SET ttl = <timestamp式>` / `SET ttl = NULL`、参照されている列の規則、処理できない行のスキップ（`value_out_of_range`・`division_by_zero`・`invalid_value`・`not_null_violation`・`size_limit_exceeded`）と監視指標、期限の式でのテナント内定数リンクの畳み込み、`DISK_FULL` 中の行 TTL 待機）（[行の TTL](design/tables.ja.md#行の-ttl)、[リンク](design/tables.ja.md#リンク)、[変更できるもの](design/schema-changes.ja.md#変更できるもの)）。
* 行の TTL で消えた古い版の値の、168 時間の物理回収の上限（[消したデータが残る時間](design/operations.ja.md#消したデータが残る時間)）。
* 定義ファイルの更新：`defs/systemviews.txtpb`（`system.tables` の `ttl`、`system.jobs` の `failed_tenant_type` と `failed_tenant`）、`defs/keys.txtpb`（`0x28 tenant_job`、`0x29 table_job_lease`、`0x2a active_dml_job`、`0x2b job_data`）、`defs/metrics.txtpb`（`osmia_table_ttl_*`）、`defs/reasons.txtpb`（`job_params`）、`defs/events.txtpb`（`table_ttl_row_skipped`）。

**完了の条件**

* 検証ハーネスに、DML のジョブとテーブルの行の TTL を加える。JB-1、JB-2、JB-4、JB-5 の照合を始める。JB-3 を、DML のジョブに広げる。
* トランザクションの上限を超える量の行を、ジョブおよびバックグラウンド TTL で処理できる。
* 仮想時計を進めて、テーブルの行の TTL による削除（索引・ユニーク制約の更新、`NULL` 期限が期限切れにならないこと）を確かめる。期限の式がリンク（`SHARED` テーブルへのリンクを含む）をたどる場合は、リンク先の 1 行の更新で、その行をたどるすべての行の期限が変わり、リンク先がない行は期限切れにならないことを確かめる。
* `LINK ... ENFORCED` の参照先のテーブルへの行の TTL の宣言が `DEPENDENTS_EXIST` で、行の TTL を持つテーブルへの `LINK ... ENFORCED` の宣言が `INVALID_REQUEST` で拒否される。期限の式が使うリンク・テーブル・列の削除が `DEPENDENTS_EXIST` で拒否される。
* 行の TTL で消えた値にだけ現れるバイト列が、168 時間の上限の後に、データディレクトリのどのファイル（KV・`.cpart`）にも現れない。時計の注入で確かめる。
* 場面：塊の途中での、プロセスの強制終了。ジョブと並行の、行の追加、削除、書き換え。塊の制約の違反による失敗と、再開。一時停止と、塊の確定の競り合い。未完了のジョブがある時点への復元。テナント ID を指定したジョブ、非テナントのジョブ、および全テナント横断のジョブ（単一テナント枠との排他、失敗時の `failed_tenant` と再開、途中の新規テナント追加と `PURGE TENANT`、`FENCE TENANT` 中のテナントでの非束縛ジョブの `TENANT_FENCED` 停止と有効な `fence_token` による単一テナント保守ジョブの実行・再開・`FENCE TENANT REPLACE` による旧遮断ジョブの一時停止化・未完了保守ジョブ残存時の通常 `UNFENCE TENANT` の `JOB_IN_PROGRESS` 拒否と `UNFENCE TENANT FORCE` による一時停止化、`SHARED` テーブル参照の競合やり直しを含む）。`FENCE TENANT` 中のテナントの行をバックグラウンド TTL がスキップ警告なしに保留し、`UNFENCE TENANT` 後に処理すること。行の TTL の式がエラーになる行がスキップされ、指標と警告ログに出ること。`DISK_FULL` 中に行の TTL が待機し、空き回復後に再開すること。

## 段階 6（再設計）：`EVENT`・`TASK`・`SCHEDULE` 値型への統一と旧配信の撤去

`TABLE`・`EVENT`・`TASK` の 3 つのオブジェクトと `SCHEDULE` 値型へモデルを統一し、`LINK` を `FOREIGN KEY` と候補キー参照関数 `@<table><key>` に直交分離し、Adjudicator の核からドメイン規則を分離する。[Milestone 50](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp) と [Milestone 51](#milestone-51event-の導入と-adjudicator-核からの規則分離) は並行して進められ、検証を引き継いだうえでトップレベルの `SCHEDULE` と `EMIT ASYNC INTO`（Outbox）を [Milestone 52](#milestone-52schedule-オブジェクトと-emit-async-の撤去) で先に撤去し、[Milestone 57](#milestone-57foreign-keytablekeyfunc-と-let-の導入) で `FOREIGN KEY`・`@<table><key>`・`Func` / `|>` / `LET` を導入して検証してから [Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一) で `LINK` を完全撤去し、[Milestone 53](#milestone-53task-台帳状態機械配信の基礎)〜[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ) で `TASK` を完成させた後に、残る旧配信を [Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一) で一括撤去する。

### Milestone 50：安全な復元既定とシャード横断順序（`stamp` / `after_stamp`）

**前提と並行実行**

* **開始の前提：** [Milestone 30](#milestone-30バックアップと復元)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)、および [Milestone 39](#milestone-39公式-sdk) の完了。
* **並行できる Milestone：** [Milestone 51](#milestone-51event-の導入と-adjudicator-核からの規則分離)。

**作るもの**

* `osmia restore` の既定静止化（`background_paused = TRUE`）と `osmia restore` の `--quiesce` フラグ廃止（サーバー起動フラグ `osmia --quiesce` は維持、`osmia takeover` は既定では静止起動にしない。復元を扱う既存試験、[復旧と移行の手順](design/operations.ja.md#復旧と移行の手順)、および [Milestone 30](#milestone-30バックアップと復元) の `--quiesce` 条件を同 PR で更新）（[バックアップと復元](design/operations.ja.md#バックアップと復元)、[復元、複製、引き継ぎ](design/tasks.ja.md#復元複製引き継ぎ)）。
* Meta Shard の `stamp` 署名鍵（新規作成時に生成、`restore`・`clone`・`takeover` の歴史切り替え時のみ再生成）と、同一歴史内で文字列の辞書順が番号の大小と一致する署名付き ASCII `stamp`・因果書込下限 `after_stamp`（[シャードを跨ぐ順序（`stamp` と `after_stamp`）](design/transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp)、[gRPC サービス定義](design/api.ja.md#grpc-サービス定義)）。
  * 書き込み応答（`ExecuteTxResponse`・`CommitTxResult`、0 行書込および `dry_run = true` を含む）と読み取り応答（`QueryResponse` 最終フレーム［`CROSS TENANT` 最大値を含む］および `read_only = true` のトランザクション、テナント取引が `SHARED` テーブルを読んだときの担当シャードと Global Shard `RefKV` の最大値を含む）の双方への `stamp` 付与。
  * `ExecuteTxRequest` と `CommitTx` の `after_stamp`（`read_only = true` / `dry_run = true` / 時刻表現端値の拒否、「形式 `INVALID_VALUE` → 身元と歴史 `WATERMARK_INVALID` → 署名 `INVALID_VALUE` → 端値範囲 `INVALID_VALUE`」の検査順、拒否時に論理時計を進めないこと、冪等照合ハッシュからの除外、冪等キー記録への生番号保存と歴史変更後の再署名）。
* 定義ファイルの更新：`defs/keys.txtpb`（Meta Shard の `stamp` 署名鍵）、`defs/reasons.txtpb`（`WATERMARK_INVALID` / `watermarkCause` の `after_stamp` 対応）、`proto/osmia/v1/database_service.proto`（`stamp`・`after_stamp`・フィールドを持つ `CommitTx`）。

**後に回すもの**

* `Pull` および `Consume` の貸出メッセージへの `stamp` 付与（[Milestone 53](#milestone-53task-台帳状態機械配信の基礎)、[Milestone 54](#milestone-54task-証明遮断運用統合)）。
* Multi-Raft 構成でのフォロワーおよび Read-only Learner 読み取り応答の `stamp`（[Milestone 41](#milestone-41raft-による複製)）。

**完了の条件**

* `osmia restore` がフラグ指定なしで `background_paused = TRUE` のデータディレクトリを作り、`RESUME BACKGROUND` まで自律遷移が 1 件も走らないこと、および `osmia takeover` が既定で静止起動にならないことを確かめる。
* 同一歴史内の連続コミット・読み取り（`SHARED` 読取最大値と `CROSS TENANT` 最大値を含む）の `stamp` が辞書順と一致すること、検査順（形式 → 身元・歴史 → 署名 → 端値範囲）と失敗時の時計非進行、同一歴史での冪等再生 `stamp` 一致、および `restore`・`clone`・`takeover` 後の旧 `stamp` 拒否（`WATERMARK_INVALID`）と残存冪等記録の再署名が適合テストで通る。
* 2 つのシャードに独立した時計オフセット（例：片方を先行させた独立クロック）を与えた単体・ノード結合試験で、`after_stamp` なしでは後続シャードのコミット番号が逆転し、先行シャードの書込・読取 `stamp` を `after_stamp` に渡すと後続シャードのコミット番号が必ず厳密に大きくなること（`MinCommitTime` 伝播を無視する改変で確実に失敗すること）を確かめる。
* 検証ハーネスに `after_stamp` 付き 2 シャード連続書き込み負荷と、`after_stamp` の論理時計引き上げを飛ばす欠陥スイッチを加え、`TX-7` 後半の違反を確実に検出することを確かめる。

### Milestone 51：`EVENT` の導入と Adjudicator 核からの規則分離

**前提と並行実行**

* **開始の前提：** [Milestone 34](#milestone-34watch-クエリ)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)、および [Milestone 39](#milestone-39公式-sdk) の完了。
* **並行できる Milestone：** [Milestone 50](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp)。

**作るもの**

* Adjudicator 核からドメイン規則を切り離す拡張境界と、`tools/archcheck` による境界検査（`internal/adjudicator` 核パッケージが `EVENT` / `TASK` のドメインパッケージを参照しないこと、および `EVENT` と `TASK` のドメインパッケージが相互に直接参照しないこと）（[`EVENT` と `TASK` のドメイン分離と 3 層 KV](design/architecture.ja.md#event-と-task-のドメイン分離と-3-層-kv)）。
* 小窓読み取りにおける必要件数と先読み件数の分離、および背景処理のみで行う `EVENT` の `max_age` 期限切れ削除（`EMIT INTO` の中では古いイベントを消さない）。
* `EVENT` のすべて（購読側 `TASK` と接続する `SUBSCRIBE` 権限・`_caused_by` への `_task_id` 供給・`DEPENDENTS_EXIST` を除く）：`CREATE / ALTER / DROP / TRUNCATE EVENT`、`EMIT INTO <event> [ (<列>, ...) { VALUES ... | <クエリ> } ] [ON ROW ERROR SKIP] [RETURNING ...]`、書き込み可能な `_headers` と 5 つのシステム列（`_event_id`・`_seq`・`_emitted_at`・`_headers`・`_caused_by`）、3 設定（`max_age`・`max_bytes`・`max_bytes_per_tenant`、`DROP_OLDEST` と `on_full` は持たない）、`FROM <event>` の `_seq` / `_emitted_at` 範囲絞り込みと `Watch`、`system.events` / `system.event_stats` / `system.event_tenants`、`PURGE TENANT`、`DISK_FULL` と `PAUSE BACKGROUND` 時の扱い（[EVENT](design/events.ja.md)、[`system.events`](design/system-views.ja.md#systemevents)）。
* 並存中の分離規則：旧 `STREAM` とキー空間を物理分離し、`EMIT ASYNC INTO <event>` および `CREATE CONSUMER ... ON <event>` を `INVALID_REQUEST` で拒否する。並存中の `EVENT._caused_by` には旧配信の `_event_id` を入れず空配列とし、旧配信の因果リンク不変条件（`EV-12` 等）の対象を旧 `STREAM` / `QUEUE` に限定する。`events.ja.md` の `EMIT INTO ... SELECT` を `tools/doccheck -sql` の検査対象へ昇格させる。
* 定義ファイルの更新：`defs/keys.txtpb`、`defs/statements.txtpb`、`defs/systemviews.txtpb`、`defs/reasons.txtpb`（`objectType = "EVENT"`）、`defs/metrics.txtpb`。

**後に回すもの**

* `EVENT._caused_by` への決着済み `TASK._task_id` の記録（[Milestone 53](#milestone-53task-台帳状態機械配信の基礎)）。
* `EVENT` の `SUBSCRIBE` 権限と、`TASK` が購読・列参照している `EVENT` の列変更・`DROP EVENT` に対する `DEPENDENTS_EXIST` 検査（[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ)）。

**完了の条件**

* `tools/archcheck` で Adjudicator 核から `EVENT` ドメインへの非参照が検査され、通る。
* 200 件保持の `EVENT` を読み取り中に並行 `EMIT` が 500 回対 1,500 回続く負荷および無関係なテーブルへの並行点書き込み（$N$ 対 $10N$）の下でも、1 回の `EMIT` および背景の `max_age` 削除の再読取回数が一定（フラット）であることを 2 サイズ計数試験で確かめ、テーブルの書き込みと `EMIT INTO <event>` を含む 1 つのトランザクションが成功することを確かめる。
* `FROM <event>` が `_seq` 条件（および時計非逆行時の `_emitted_at` 条件）で `EXPLAIN` の `read_scope = 'RANGE'` になり、満杯時の `BUFFER_FULL` / `TENANT_QUOTA_EXCEEDED`、背景のみの `max_age` 削除、`TRUNCATE EVENT`、`PURGE TENANT`、`Watch`、`system.events*` が適合テストで通る。
* Stream Store のセグメント詰め直し途中のプロセス強制終了検証が `EVENT` 駆動でも発火して通り、検証ハーネスの静止・シャード境界・復元・`DISK_FULL` 照合に `EVENT` が登録されて通り、既存の旧配信の試験に回帰がない。

### Milestone 52：`SCHEDULE` オブジェクトと `EMIT ASYNC` の撤去

**前提と並行実行**

* **開始の前提：** [Milestone 50](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp) と [Milestone 51](#milestone-51event-の導入と-adjudicator-核からの規則分離) の完了（なお、試験だけを `SCHEDULE` / Outbox から切り離す先行の検証移設は [Milestone 50](#milestone-50安全な復元既定とシャード横断順序stamp--after_stamp)・[Milestone 51](#milestone-51event-の導入と-adjudicator-核からの規則分離) と並行して先に実施でき、本体の撤去 PR では移行期の文書更新 4 点［`TENANT KEY` 変更手順の書き換え、`ControlResponse.count` 欄の削除、`docs/guarantees.ja.md` の Outbox 依存文面の更新、および `TASK` 自動化までの定期実行・跨ぎ連携の案内］を同じ PR で反映する）。
* **並行できる Milestone：** なし（衝突を防ぐため、検証移設 → `SCHEDULE` オブジェクト撤去 → `EMIT ASYNC` / Outbox 撤去の順に直列で進める）。

**作るもの**

* 相乗り検証の先行移設：旧 `SCHEDULE` や Outbox ペイロードに相乗りしていた復元負荷、`visible_after_kill`、`KILL QUERY`・枠外クエリ・テナント統計あふれ場面、`PURGE TENANT` 非 `FORCE` 断り 3 分類（`'pending'`・`'dlq'`・`'scheduled'`）、2 シャード連続書き込みの復元切り口照合（`OP-2`）、24 時間物理消去試験の隣接ペイロード、および `Control` 文の監査試験を、残存する機能の上へ移設して緑を確認する。
* トップレベル `SCHEDULE` オブジェクトの撤去：`CREATE / ALTER / DROP / TRIGGER / PAUSE / RESUME SCHEDULE`、`schedule_state` キー、`system.schedules` / `system.schedule_stats`、`osmia_schedule_*`、専用ハーネス場面と `CR-1`〜`CR-5`、`spec/sdk-contract/` の Schedule 箇所、`docs/design/schedules.ja.md`（cron 式と夏時間は `docs/design/types.ja.md` へ移設済み）および関連文書・`README`・図・完了済み Milestone（20・29・30・33）の該当条件を同じ PR で削除・更新する。ただし、[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ) の `SCHEDULE` 値型と `RESUME BACKGROUND` 再開起点がそのまま使う `internal/cron` パッケージと `control_state.schedule_resume_micros` フィールド記録、ならびに全種別共通のカタログ壊れ定義検査と `RESUME BACKGROUND` 時の状態遷移起床は巻き込まずに保持する。
* `EMIT ASYNC INTO` と Outbox の撤去：`EMIT ASYNC INTO`、`PAUSE / RESUME / DROP OUTBOX`、Outbox 関連 4 キー種別、`system.outbox`、`outbox_paused`、`osmia_outbox_*`、`outbox_event_discarded`、`PURGE TENANT` の `'outbox'` 分類、`ControlResponse.count`、専用ハーネス場面と `EV-11`、`spec/sdk-contract/` の `DROP OUTBOX` 筋書き、`docs/guarantees.ja.md` の Outbox 依存 5 か所を含む関連文書・`README`・完了済み Milestone（28・29・30・33）の該当条件・`tools/doccheck` と `tools/defgen` のテストを同じ PR で削除・更新する。ただし、`after_stamp`・カタログ同期・`RefKV` が使う `MinCommitTime` / `CommitStamp`、`TX-7`、および `UNPIN TENANT` のセグメント番号・`LSN` 引き上げ記述は保護して残す。

**後に回すもの**

* `SCHEDULE` 値型と `TASK` の定期自動発火（[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ)）。
* 残る旧配信（`STREAM`・`QUEUE`・`CONSUMER`・DLQ・`Extend`）の撤去（[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)）。

**完了の条件**

* 移設したすべての適合テスト・ハーネス場面・背景停止試験が異なる乱数シードで連続 3 回（3/3）失敗 0 件で通り、検証ハーネス全体の分割実行も異なるシードで 3 回流して新規・移設領域の失敗および必須場面の抜けが 0 件（最低 2 回の完全緑）であることを確かめる。
* `tools/doccheck`・`tools/doccheck -sql`・`tools/defgen -check`・`tools/sdkcontractcheck` が通り、本文監査（`retired` / `reserved`・完了済み Milestone の履歴注記・計画済みの `SCHEDULE` 値型と `ON SCHEDULE` 節を除く）でトップレベル `SCHEDULE`・`TRIGGER SCHEDULE`・`EMIT ASYNC`・`Outbox`・`DROP OUTBOX` の消し残しが 0 件である。

### Milestone 57：`FOREIGN KEY`・`@<table><key>`・`Func` と `LET` の導入

**前提と並行実行**

* **開始の前提：** [Milestone 52](#milestone-52schedule-オブジェクトと-emit-async-の撤去) の完了（この Milestone の間は既存の `LINK` を `TABLE`・`STREAM`・`QUEUE` にそのまま残して並存させ、既存の `LINK` 試験網の上で新プリミティブを完成・検証する）。
* **並行できる Milestone：** なし。

**作るもの**

* 外部キー制約 `FOREIGN KEY ... REFERENCES`：`CREATE TABLE` の `[CONSTRAINT <名前>] FOREIGN KEY (<列>, ...) REFERENCES <対象テーブル> [(<対象列>, ...)]`（`RESTRICT` のみ、自動命名 `_<cols>_fkey`、`FOREIGN`・`KEY`・`REFERENCES` は文脈キーワードで予約語追加なし）、`ALTER TABLE ADD [CONSTRAINT <名前>] FOREIGN KEY ...`（既存テーブルは `START JOB ALTER TABLE`、同一 `ExecuteCatalogTx` 内の空の新規テーブルは即時）および `ALTER TABLE DROP CONSTRAINT <名前>`、上限 `64` 個／テーブルおよび `64` 個／参照先テーブル（超過は `INVALID_VALUE`）、非主キー前方一致（`TENANT KEY` 列を除く判定）での構成列別単一列 `INDEX (<列>)` 必須化、行の `TTL`（`SET ttl`）を持つ親テーブルとの相互排他、同一合意シャード制限（`TENANT(T) → TENANT(T)`・`SHARED → SHARED`・`GLOBAL → GLOBAL`・`GLOBAL → SHARED`）、非 `Nullable` 列のみの循環禁止、テーブル ID・列 ID 保持による親子改名自動追随、親に行番号があり `row_id != 0` のときの `row_id_map` 狭域 OCC 記録、`system.constraints` への `constraint_type = 'FOREIGN_KEY'` と `target_schema`・`target_name`・`target_column_names`（非 `'FOREIGN_KEY'` 時は `[]`）の追加、子の書き込みの `REFERENCE_VIOLATION`（`metadata.constraint`）、親の行の `DELETE`・参照先 `UNIQUE` キーの `UPDATE`・`TRUNCATE TABLE`・DDL の拒否の `DEPENDENTS_EXIST`（親の行の `DELETE` は現行の強制リンクと同じ `reason`、`objectType = "CONSTRAINT"`）（並存中は旧 `LINK` 側の `system.links`・`metadata.link`・`"LINK"` も維持）、ならびに **`EVENT`・`STREAM`・`QUEUE` の `CREATE` / `ALTER` に `FOREIGN KEY` が書かれた場合の確実な `INVALID_REQUEST` 拒否**（[外部キー制約（`FOREIGN KEY`）](design/tables.ja.md#外部キー制約foreign-key)、[`system.constraints`](design/system-views.ja.md#systemconstraints)、[エラー](design/api.ja.md#エラー)）。
* スキーマの変更との直列化可能性：文が行った `FOREIGN KEY` の検査（`UseForeignKey`）と、`@<table><unique>(...)` によるユニーク制約の参照（参照した行が 0 件の場合や引数が `NULL` の場合を含む。`UseUnique`）をトランザクションに記録し、並行する `DROP CONSTRAINT` がコミットしていれば競合とする（[実行中のトランザクションへの影響](design/schema-changes.ja.md#実行中のトランザクションへの影響)）。
* 候補キー参照関数 `@<table><key>`・`Func`・`|>`・ラムダ・`FROM ... LET` と `SET ttl` 対応：
  * `@[<schema>.]<table><<k1>, ..., <km>>`（通常の `TABLE` のみ；`EVENT`・`TASK`・`STREAM`・`QUEUE` は `INVALID_REQUEST`；`PRIMARY KEY` または `UNIQUE` 宣言列集合との一致と非宣言 `TENANT KEY` 列省略；`FOREIGN KEY` の有無によらず常に `Nullable(Struct(...))` を返し、引数に 1 つでも `NULL` があれば KV 読取・OCC 記録・`Watch` 記録とも `0`；中間行表現はテーブル `1,000` 列上限に従い 5 つの実体化境界でのみ `256` フィールド／`16` 段の `INVALID_VALUE` 検査；参照先テーブルすべての `SELECT` 権限；`CHECK`・生成列・`DEFAULT` 内での `@` 禁止と `@` を含まない純粋ラムダ・`|>` の許可）（[候補キー参照関数（`@<table><key>`）](design/expressions.ja.md#候補キー参照関数tablekey)、[型の上限](design/limits.ja.md#型の上限)）。
  * 内部式専用型 `Func((T1, ..., Tm) -> R)`、呼び出し構文の 3 名前空間分離（組み込み `ident(...)`／`@<table><k>`／ユーザー `Func` は `|>` 専用）、`lhs |> func`（2 引数以上での組左辺拡張、上限 `256` 要素）、`Func(... -> [Nullable]Struct)` 上の後置 `.col` / `.(...)` 射影合成、ラムダ `{(<param>, ...) -> <expr>}`（1 引数以上必須、型注釈有無混在禁止、式許容型、4 原則の `NULL` 短絡・返り値 `Nullable` 平坦化、値呼び、集計関数禁止、**仮引数名と `FROM` テーブル列名の衝突許容［仮引数優先・列は `<範囲名>.<列名>`］および `FROM` 範囲名・`LET`・外側仮引数との衝突 `INVALID_REQUEST`**）、双方向型推論と 2 パス `$<名前>` 単一化（[`Func` 型とパイプラインとラムダ](design/expressions.ja.md#func-型とパイプラインとラムダ)、[パラメータと型推論](design/expressions.ja.md#パラメータと型推論)）。
  * `FROM ... LET`（[行ローカル束縛（`FROM ... LET`）](design/sql.ja.md#行ローカル束縛from--let) で書ける位置のすべてに対応し、旧 `EMIT ... VALUES (...) FROM ...`・`UPDATE`・`DELETE` は対象外；**`LET` 変数名と `FROM` 範囲名・先行 `LET`・`FROM` テーブル列名の衝突はいずれも `INVALID_REQUEST`**；集計関数禁止；値呼びと到達時オンデマンドメモ化；`GROUP BY` 起点列整合）、2 フェーズ静的解析（フェーズ 1：`Func` 展開べノード `100,000`／深さ `1,000` 段超過で `INVALID_VALUE`；フェーズ 2：値 `LET` DAG メモ化と `(let_id, POS/NEG)` 極性付きビットマップ索引抽出）、射影プッシュダウン、選択リスト前方マルチシーク、`WHERE` セミジョイン、`TENANT KEY` 引数 `@<table><key>` の定数巻き上げ、1 段主キー `FOREIGN KEY`＋単一列 `INDEX` での `ORDER BY` `key_ordered = TRUE`、決定論的 CSE（インライン `uuidv7()` / `uuidv4()` 非集約）、`UPDATE` / `ON CONFLICT DO UPDATE` の変更前後スコープ分離、**`RETURNING` でのコミット時確定列の `@` 引数使用 `INVALID_REQUEST` 拒否**、単一共通関数による `EXPLAIN.path` == `TX_CONFLICT.metadata.path`（型付き正規化式での集約 → `public` スキーマ省略形 `@<table><...>`／非 `public` の `@<schema>.<table><...>` → EL-1 `?` マスク → `512` B UTF-8 境界切り詰め）、`Watch` と `page_token` 指紋、行の `SET ttl` の `@<table><key>` / `|>` / ラムダ対応と他テーブル削除・`UNIQUE` 削除・型不一致・他テーブル／列／フィールド改名の `DEPENDENTS_EXIST`（`objectType = "TABLE"`）保護（参照元のテーブル数に上限を設けず、親テーブルの定義に参照元の一覧を持たない）、**`FROM <event>`・`FROM <stream>`・`unsettled_events()`・`scheduled_events()` から `@<table><key>` で親行を読む検証**（不在 `NULL`・`CROSS TENANT`・`EXPLAIN`・`Watch`・権限取り消し・読取回数）、ならびにハーネス独立モデルとクエリ生成器の拡張（[行ローカル束縛（`FROM ... LET`）](design/sql.ja.md#行ローカル束縛from--let)、[2 フェーズ静的解析と索引抽出](design/sql.ja.md#2-フェーズ静的解析と索引抽出)、[候補キー参照と `Func`・`LET` の 2 フェーズ静的解析と外部キー狭域 OCC](design/architecture.ja.md#候補キー参照と-funclet-の-2-フェーズ静的解析と外部キー狭域-occ)）。
* `tools/doccheck/sql.go` の拡張と実行可能 SQL 例の昇格：`@<table><key>`・`|>`・`{(...) -> ...}` を含む実行例がプレースホルダや `{` 判定で黙って飛ばされないよう `tools/doccheck/sql.go` を更新し、設計書内の `FOREIGN KEY`・`@<table><key>`・`|>`・ラムダ・`FROM ... LET`・`SET ttl` の例を実行可能な `sql` ブロックへ昇格させる。
* 定義ファイルの更新：`defs/operators.txtpb`（`|>` の優先順位段）、`defs/systemviews.txtpb`（`system.constraints` の `'FOREIGN_KEY'` と `target_*` 3 列）、`defs/reasons.txtpb`（`REFERENCE_VIOLATION` の `constraint` メタデータ）。

**後に回すもの**

* `LINK` 構文・カタログ・`system.links`・`metadata.link`・`objectType = "LINK"` の完全撤去（[Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一)）。
* `TASK` の `CANCEL IF ABSENT (@<table><pk>(...))` と `CANCEL` / `REDRIVE` / `DISMISS TASK` の変更前後スコープ分離（[Milestone 53](#milestone-53task-台帳状態機械配信の基礎)）。
* 無射影 `SELECT @<table><key>(...)` に対する `osmia lint` の警告（[Milestone 37](#milestone-37マイグレーション)）と、`Func` 仮引数位置での `osmia query check` の `$<名前>` 非 `Nullable` 絞り込み（[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)）。

**完了の条件**

* 既存の `LINK` の適合テストと検証ハーネスがすべて無傷で通り続けたまま、`FOREIGN KEY`・`@<table><key>`・`Func` / `|>` / `{(...) -> ...}`・`FROM ... LET`・`SET ttl`・`FROM <event>`・`FROM <stream>`・`unsettled_events()`・`scheduled_events()` からの `@<table><key>` 読取の適合テストとハーネス照合（`range_duality`・`TX-5`・`WT-2`）がすべて通る。
* 2 サイズ計数試験で、非再帰 `LET` 連鎖（$N$ 段対 $10N$ 段の DAG）に対する 2 フェーズ静的解析と `(let_id, POS/NEG)` 極性付きビットマップ索引抽出の仕事量が $O(|\text{DAG}|)$ で爆発しないこと（`Func` 展開 `100,000` ノードおよび深さ `1,000` 段の超過は `INVALID_VALUE`）、到達しない `LET` 分岐で KV 読み取りが `0` 回であること、および行番号を持つ親テーブル（`row_id != 0`）への非キー列 `UPDATE` と子テーブルの `FOREIGN KEY` `INSERT` が競合せず親の `DELETE` とは競合することを確かめる。
* `EVENT`・`STREAM`・`QUEUE` への `FOREIGN KEY` 指定が `INVALID_REQUEST` で拒否されること、および `tools/doccheck -sql` が壊れた `@<table><key>`・ラムダ・`|>`・`FROM ... LET`・`FOREIGN KEY` の SQL 例を実際に検出して失敗する単体テストが通る。

### Milestone 58：`LINK` の完全撤去と文書・ハーネス統一

**前提と並行実行**

* **開始の前提：** [Milestone 57](#milestone-57foreign-keytablekeyfunc-と-let-の導入) の完了（`FOREIGN KEY`・`@<table><key>`・`Func` / `|>` / `LET`・`SET ttl`・`FROM <event>`・`FROM <stream>`・`unsettled_events()`・`scheduled_events()` の `@` 読取の全代替検証が緑であること）。
* **並行できる Milestone：** なし。

**作るもの**

* `LINK` のコードと定義の完全撤去：`TABLE`・`STREAM`・`QUEUE`・`EVENT` から `LINK` 構文（`CREATE` 要素および `ALTER ... ADD / DROP LINK`）、カタログのリンク記述子、プランナ・実行器の旧 `LINK` 経路、`system.links`、`defs/{statements,systemviews,reasons}.txtpb`（`systemviews` の `retired: "links"`、`reasons` の `metadata.link` 退役と `objectType = "LINK"` 削除）、および `proto/internal`（1 メッセージ 1 組の `reserved`）を完全削除する（残存する `STREAM` / `QUEUE` の `LINK` 試験は `@<table><key>` へ書き換えるか整理する）。
* 適合テストと検証ハーネスの移行：`EVENT` の `LINK` 拒否試験を `INVALID_REQUEST` から `SQL_SYNTAX` へ更新し、`@<table><key>` の常時 1 段読み取り規則で廃止される強制リンク主キーショートカット場面を整理し、独立モデル・クエリ生成器を含む残るすべての `LINK` 試験を `FOREIGN KEY`・`@<table><key>`・`FROM ... LET` へ完全移行する。
* 文書・図・ロードマップの最終統一：`docs/design/` 全体の旧 `LINK` 節と移行注記、`README.md`・`README.ja.md`、`docs/README.md`・`docs/README.ja.md`、`docs/assets/`（図生成スクリプトと SVG 4 枚）、および完了済み Milestone（10・13・21・23・24・26・36）の `LINK` 条件を撤去 PR 群の中で同時に更新する（イベントの `_caused_by` を表す「因果リンク」は別概念のため保持する）。

**完了の条件**

* 移行・書き換えを行ったすべての適合テスト・ハーネス場面・背景停止試験が異なる乱数シードで連続 3 回（3/3）失敗 0 件で通り、検証ハーネス全体の分割実行も異なるシードで 3 回流して新規・移行領域の失敗および必須場面の抜けが 0 件（最低 2 回の完全緑）であることを確かめる。
* `tools/doccheck`・`tools/doccheck -sql`・`tools/defgen -check`・`tools/sdkcontractcheck` が通り、本文監査（`defs/` の `retired`・`proto/internal` の `reserved`・完了済み Milestone の履歴注記・イベントの「因果リンク」を除く）でオブジェクト要素 `LINK`・`ADD LINK`・`DROP LINK`・`system.links` の消し残しが 0 件である。

### Milestone 53：`TASK` 台帳・状態機械・配信の基礎

**前提と並行実行**

* **開始の前提：** [Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一) の完了（なお、本 Milestone のタスク issue を作成する前に、最長 30 秒待機する `Pull` のノード同時待機上限を `Consume` の `10,000` ストリーム枠と共用するか別枠にするかについてメンテナーの承認を得て [`docs/design/limits.ja.md`](design/limits.ja.md) に反映する）。
* **並行できる Milestone：** なし。

**作るもの**

* `TASK` の種別・DDL・`Descriptor` 能力ヘルパ：`CREATE / ALTER / DROP / TRUNCATE / PAUSE / RESUME TASK`（直接投入形の列・主キー・索引・一意制約・`CHECK`・`TENANT KEY`、`LINK` / `FOREIGN KEY` / `SHARED` / 行 `TTL` の拒否、`ON TABLE ... SCHEDULE` および `CANCEL IF ABSENT` が参照する親テーブルの削除・改名と対象列の削除・改名・非互換型変更に対する `DEPENDENTS_EXIST`［`objectType = "TASK"`］）、`TASK` の権限（`CANCEL`・`DISMISS` を含む固定番号維持、`CREATE TASK` 時の `CANCEL IF ABSENT` 参照先親テーブルの `SELECT` 権限要求）、Columnar Store（`.cpart`）対象外の固定（[`CREATE TASK`](design/tasks.ja.md#create-task)、[列投影の対象](design/columnar-storage.ja.md#列投影の対象)）。
* 3 層 KV 分離・8 状態機械・利用者の文とコミット時確定：台帳層・節目層・貸出層の物理キー分離（次世代移行時を除く貸出遷移の競合履歴 0 バイト、主キー 1 件で定義列を読まない節目列参照の `UPDATE` 非競合、書き込みトランザクションと `Watch` での貸出列参照拒否）、8 つの `_state` と 5 つの `_delivery_state`（終結済みと `'DEAD'` では `NULL`）および打ち切り規則、`INSERT` / `DO UPDATE`（同値でも `changed_count` 計上）・定義列 `UPDATE`・終結済み行のみの `DELETE`（`'DEAD'` 拒否）・専用 3 文 `CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK`（`WHERE`・`ORDER BY` と `RETURNING` の行状態スコープ分離、および `TASK` 文の `RETURNING` でコミット確定節目列を `@<table><key>(...)` 引数に渡すことの `INVALID_REQUEST` 拒否を含む）、コミット時の書いた順適用と件数・`assert`・節目 `RETURNING` 確定（対話型 `BeginTx` の 2 回検査と観測差での `TX_CONFLICT`、`dry_run` での仮適用とコミット確定 `RETURNING` 拒否、同一行節目列読取の `INVALID_STATE` と新規 `INSERT` 文確定節目列の例外）（[状態と打ち切りの規則](design/tasks.ja.md#状態と打ち切りの規則)、[利用者の文](design/tasks.ja.md#利用者の文)、[物理キーの分け方と競合](design/tasks.ja.md#物理キーの分け方と競合)）。
* 配り方の 7 つの門・`CANCEL IF ABSENT (@[<schema>.]<table><<pk_cols>>(<列>, ...), ...)`・初回控え・3 容量枠・`Pull` / `Renew`・観測：`DELIVER AT`、`ORDERING KEY`（`4 KiB` / `ALL`、`on_dead`）、`DELIVERING KEY`、テナント間公平（差 1 以内）、`pace_*`、探り配信、補償の独立枠、直列区間の `table_row` 主キー 1 点読み取りによる `CANCEL IF ABSENT (@[<schema>.]<table><<pk_cols>>(<列>, ...), ...)`（自 `TASK` の通常列のみ・上限 `64` 件・引数 `NULL` スキップ・再試行時は控えがあれば控え／なければ現在行の値で親確認・記述順評価・`_last_error` と `system.tasks.cancel_if_absent` 共通の正規化フォーマッタ `'@<schema>.<table><<k1>, ...>(<col1>, ...)'`）と初回貸出時の値の控え（所属枠への 1 回計上、貸出コミット書込 `64 MiB` 上限）、3 容量枠（稼働枠・失敗保護枠 `'FAILED_FULL'`・終結履歴枠と `dead_max_age`）、`Pull` RPC（`WORK` / `COMPENSATE`、応答 `stamp`、`64 MiB` 上限、同時待機枠上限）、WAL なし一括 `Renew` RPC（`_due_at` 不変）、`system.tasks` / `system.task_stats` / `system.task_tenants`、`system.tenant_stats` 計上と休止テナント保護、`Watch`（節目列）、および決着時の `EVENT._caused_by` への `_task_id` 供給。`tasks.ja.md` の `CANCEL TASK`・`REDRIVE TASK`・`DISMISS TASK` の例を `tools/doccheck -sql` 検査対象へ昇格させる。
* 定義ファイルの更新：`defs/keys.txtpb`、`defs/statements.txtpb`、`defs/systemviews.txtpb`、`defs/reasons.txtpb`、`defs/metrics.txtpb`、`proto/osmia/v1/database_service.proto`（`Pull`・`Renew`）。

**後に回すもの**

* `guards` / `guards_held`、遮断世代 `fence_epoch`、`Consume` での `TASK` 購読と `fence_token` 保守受信、復元・引き継ぎ時の貸出期限待ち、`DISK_FULL` 統合、および `TASK` の SDK 契約スイート（[Milestone 54](#milestone-54task-証明遮断運用統合)）。
* `ON EVENT`、`SCHEDULE` 値型、`ON SCHEDULE` / `ON TABLE ... SCHEDULE`、および `TASK` のバックグラウンドジョブ（[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ)）。

**完了の条件**

* `tools/archcheck` で Adjudicator 核の `TASK` 非参照と `EVENT` / `TASK` 間の非相互参照が通る。
* 貸出・`Renew`・`NAK`・`DEFER`・期限切れ（次依頼待ち行の世代進行を除く）がリーダー競合履歴へ 0 バイトしか積まず同一行の定義列読み取り・`UPDATE` と競合しないこと、無関係なテーブルへの並行点書き込み（$N$ 対 $10N$）の下で `CANCEL IF ABSENT` と初回控えを伴う配信の再読取回数がフラットであること、および詰まった `ORDERING KEY`（再試行/先送り待ち・`'CANCELLING'`・`'FAILED'`・`'DEAD'`）の後ろに $N$ 対 $10N$ 件溜まった状態で別キー配信の仕事量がフラットであることを実測・2 サイズ計数試験で確かめ、テーブルの書き込みと `TASK` への依頼を含む 1 つのトランザクションが成功することを確かめる。
* 8 状態遷移、対話型 2 回検査（`TX_CONFLICT`）、`DELIVER AT`、`ORDERING KEY` / `DELIVERING KEY`、`pace_*`、探り配信、テナント間公平、3 容量枠、`Pull`（`stamp` と待ち枠上限を含む）、`Renew`、`system.tasks*`、`Watch`、`EVENT._caused_by`、および `.cpart` 非生成が適合テストと検証ハーネスで通る。

### Milestone 54：`TASK` 証明・遮断・運用統合

**前提と並行実行**

* **開始の前提：** [Milestone 53](#milestone-53task-台帳状態機械配信の基礎) の完了。
* **並行できる Milestone：** なし。

**作るもの**

* `guards`・`guards_held`・冪等照合除外・新版 `receipt`：書き込み 0 件の近道より前で検証する `guards`（上限 `100` 件、`CONSUME` 権限、`TENANT_MISMATCH`、`read_only` 拒否）、検査順「権限 → 遮断 → 冪等キー → `guards` / 決着 `receipt`」、冪等再生時の `guards_held`、`TASK` 決着 `<receipt>` の単独パラメータ強制（他箇所参照は `INVALID_REQUEST`）と冪等照合ハッシュからの `guards` / `<receipt>` 除外、歴史・行・世代・貸出番号・`fence_epoch` を結ぶ `TASK` 用 `receipt` と `receiptCause = "cancel_requested"`（[`receipt` と `guards`](design/tasks.ja.md#receipt-と-guards)）。
* 独立キー `fence_epoch` と元の期限までの待機・`Consume` 拡張：`UNFENCE TENANT` と `PURGE TENANT` の後も保持する `fence_epoch`（`FENCE TENANT` が貸出件数によらず $O(1)$ で失効させ、元の期限まで次を渡さず期限到来時に回数を 1 回だけ `1` 戻す。並存中は旧配信の即時待機戻しと同一コミットで両立）、`Consume`（`SubscribeInit`）への `TASK` 対応・`role`（`WORK` | `COMPENSATE`）・`fence_token` 保守受信（`FENCE TENANT` のみ通過し `PAUSE TASK` / `PAUSE BACKGROUND` は迂回しない）・`64 MiB` 貸出書込上限・貸出 `stamp` 追加（[`Pull`・`Consume`・`Renew`](design/tasks.ja.md#pullconsumerenew)、[`FENCE TENANT` と `PURGE TENANT`](design/tasks.ja.md#fence-tenant-と-purge-tenant)）。
* 復元・複製・引き継ぎ・`DISK_FULL`・`PURGE TENANT`・SDK 契約：`restore`・`clone`・`takeover` 後の `TASK` `receipt` 無効化と貸出中行の期限待ち・回数 `1` 戻し（並存中は旧配信 `receipt` の既存 `takeover` 試験を壊さない）、`DISK_FULL` 中の新規 `TASK` 貸出・`ack_wait` 期限切れ停止と単独決着・`Renew`・`CANCEL`・`DISMISS`・`TRUNCATE`・`PURGE` 受付、`PURGE TENANT` の `'active'` → `'dead'` 固定順検査、シャード横断パターン（退会・合流・`after_stamp` 伝播）の検証、および `spec/sdk-contract/` への `TASK` ワーカー契約スイート追加（[シャードを跨ぐ仕事](design/tasks.ja.md#シャードを跨ぐ仕事)、[`TASK` ワーカーランタイムと因果 `stamp` 伝播](design/sdk.ja.md#task-ワーカーランタイムと因果-stamp-伝播)）。
* 定義ファイルの更新：`defs/keys.txtpb`（`fence_epoch`）、`defs/reasons.txtpb`（`receiptCause`、`pendingCategory` の `'active'` / `'dead'`）、`proto/osmia/v1/database_service.proto`（`guards`・`guards_held`・`SubscribeInit` の `role` / `fence_token`）、`spec/sdk-contract/`。

**後に回すもの**

* `ON EVENT`、`PURGE TENANT` の `'unexpanded'`、`SCHEDULE` 値型、`ON SCHEDULE` / `ON TABLE ... SCHEDULE`、および `TASK` のジョブ（[Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ)）。

**完了の条件**

* `guards` の書き込み 0 件取引での失効検出、`guards_held` の冪等再生応答、決着 `<receipt>` 単独パラメータ違反の `INVALID_REQUEST`、および新 `receipt` での再送が `IDEMPOTENCY_KEY_REUSED` や二重決着にならないことが適合テストで通る。
* `FENCE TENANT` の仕事量が貸出件数（10 件対 1,000 件）によらず $O(1)$ であること、`UNFENCE` / `PURGE` 後の `fence_epoch` 保持と元の期限までの待機・回数 `1` 戻し、`restore` / `clone` / `takeover` 後の `TASK` `receipt` 無効化と期限待ち、保守の `Pull` / `Consume`、`PURGE TENANT` の固定順、`DISK_FULL` 中の貸出・期限切れ停止、Protobuf 生成クライアントによるシャード横断退会・合流パターン、および `spec/sdk-contract/` の `TASK` スイートがすべて通る。

### Milestone 55：`TASK` 自動化（`ON EVENT`・`SCHEDULE` 値型・`TASK` ジョブ）

**前提と並行実行**

* **開始の前提：** [Milestone 54](#milestone-54task-証明遮断運用統合) の完了。
* **並行できる Milestone：** なし。

**作るもの**

* `ON EVENT` の背景写し・欠け記録・上流 `EVENT` 保護：区画ごとの写し位置と直列点確認、`START AT`（`LATEST` / `EARLIEST` / `TIMESTAMP`、コミット時刻以前指定での時計逆行後の全件写し）、背景 `max_age` 削除および `TRUNCATE EVENT` 追い越し時の継続と実件数・`_seq` 範囲の欠け記録（ビュー・指標・`warn` ログ）、`TASK` が写す `EVENT` の列削除・改名・型変更および購読中 `EVENT` の `DROP` に対する `DEPENDENTS_EXIST`、`EVENT` の `SUBSCRIBE` 権限、保守受信中の写し進行、`PURGE TENANT` の `'unexpanded'` 検査、手動 `INSERT`（`_event_seq`）（[`ON EVENT` の写し方](design/tasks.ja.md#on-event-の写し方)）。
* `SCHEDULE` 値型と定期自動発火（`ON SCHEDULE` / `ON TABLE ... SCHEDULE`）：`SCHEDULE` 型（`Value.schedule_value`、保持済み `internal/cron` の活用、`cron`・`every`・`schedule_pause`・`schedule_resume`・`schedule_is_paused`・`schedule_kind`・`schedule_next`、正規形比較）、既存行のある大表でも `START JOB` 不要の即時 DDL として作成コミット後から数え始める `ON TABLE ... SCHEDULE`、親行 `INSERT` / `UPDATE` / `DELETE` / `TRUNCATE` / `PURGE` と同一コミットでの予定更新、`every` の UTC ハッシュ固定格子、`overlap`（`'SKIP'`［`'PENDING'`・`'CANCELLING'`・`'FAILED'` では今回を出さず `'STILL_RUNNING'` に数える、終結済み・`'DEAD'` で次を発火］/ `'ALLOW'`）、`skipped_count` 3 理由（`'MISSED'`・`'STILL_RUNNING'`・`'TOO_LARGE'`）、保持済み `schedule_resume_micros` による `RESUME BACKGROUND` 再開後発火、手動 `INSERT`（`_scheduled_at`）（[`SCHEDULE`](design/types.ja.md#schedule)、[定期の自動発火](design/tasks.ja.md#定期の自動発火on-schedule-と-on-table--schedule)）。
* `TASK` のジョブと復元・投影統合：`START JOB ALTER TASK`、`TASK` を対象とする `START JOB [CROSS TENANT]` 全 DML 文（`INSERT INTO <task> ... SELECT`・`UPDATE`・`DELETE`・専用 3 文。`BUFFER_FULL` / `TENANT_QUOTA_EXCEEDED` / `INVALID_STATE` で塊を適用せず `'FAILED'` で止め、`RESUME JOB` で再開）、`system.jobs` の `object_type = 'TASK'`、ならびに復元・複製・引き継ぎ時の未完了 `TASK` ジョブ `'PAUSED'` 同期（[ジョブ](design/jobs.ja.md)）。
* 定義ファイルの更新：`defs/sqltypes.txtpb`、`defs/functions.txtpb`、`defs/operators.txtpb`、`defs/keys.txtpb`、`defs/statements.txtpb`、`defs/reasons.txtpb`（`'unexpanded'`）、`defs/events.txtpb`、`defs/metrics.txtpb`、`proto/osmia/v1/database_service.proto`（`schedule_value`）。

**後に回すもの**

* 残る旧配信（`STREAM`・`QUEUE`・`CONSUMER`・DLQ・`Extend`）の撤去（[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)）。

**完了の条件**

* `tools/archcheck` で Adjudicator 核の `TASK` 非参照および `EVENT` / `TASK` ドメイン間の非相互参照が引き続き通る。
* `ON EVENT` の写し・`START AT`（時計逆行を含む）・欠け記録・`DEPENDENTS_EXIST`・`'unexpanded'`、`SCHEDULE` 値型と関数、`ON SCHEDULE` / `ON TABLE ... SCHEDULE`（既存行あり即時 DDL、`every` 固定格子、`overlap`、3 スキップ理由、親行同時更新、`RESUME BACKGROUND` 再開）、および `TASK` の DDL / DML ジョブ（満杯・不正状態での `'FAILED'` 停止と `RESUME JOB` 再開、復元時の `'PAUSED'` 化を含む）が適合テストで通る。
* 検証ハーネスの復元・静止・`DISK_FULL`・シャード境界照合に `ON EVENT` と定期発火がすべて登録されて旧配信からの検証引き継ぎが 100% 完了し、新規・変更試験の異シード 3 回連続（3/3）通過および検証ハーネス分割全体の異シード 3 回実行（新規・変更領域の失敗と必須場面抜け 0 件、最低 2 回完全緑）を満たし、定期発火と `stamp` 署名の費用に著しい劣化がないことを計測で確かめる。

### Milestone 56：旧配信の一括撤去と文書・契約の最終統一

**前提と並行実行**

* **開始の前提：** [Milestone 55](#milestone-55task-自動化on-eventschedule-値型task-ジョブ) の完了（すべての検証引き継ぎと 3 回実行確認が緑であること）。
* **並行できる Milestone：** なし。

**作るもの**

* 残る旧配信の一括撤去（依存を壊さない順：①DLQ を `CONSUMER` / `QUEUE` と同時 → ②`VISIBLE AT` / `VISIBLE AFTER`・`NAMED`・`CANCEL ON`・`scheduled_events()`・`Extend` RPC を `QUEUE` / `STREAM` と同時 → ③`STREAM` を `CONSUMER` の後または同時）：`STREAM`・`QUEUE`・`CONSUMER`・DLQ（`dead_letters()`・`REDRIVE FROM`・直接投入と削除）・`Extend` RPC・時刻指定イベント・`unsettled_events()`・`DROP_OLDEST` / `on_full`・発行時 `ORDERING KEY` / `HEADERS` 句・`EMIT ... VALUES ... FROM`・`osmia dlq`・SDK の `Scope()` と旧 `consumer_runtime` 契約・旧 `receipt` 版・旧 `FENCE` 即時戻し経路・旧 `PURGE` 3 分類をすべて削除する。
* 文書・定義・契約の最終統一：`docs/design/{streams,queues,consumers}.ja.md` の削除、`docs/guarantees.ja.md` の残る旧配信記述の更新、`docs/design/architecture.ja.md` の旧不変条件（`EV-1`〜`EV-10`・`EV-12`）の新不変条件への一本化、`README.md` / `README.ja.md`・`docs/README.md` / `docs/README.ja.md`・`docs/assets/`・完了済み Milestone（16〜20・23・25・27〜31・33・34・49 等）の履歴注記と残存旧記述の解消、ならびに `tools/doccheck` の必須 SQL 例一覧の `EVENT` / `TASK` 文への全面切り替え。

**完了の条件**

* 旧配信の実装ファイル、定義項目（`defs/*.txtpb` の `retired` と `proto/internal` の `reserved` を除く）、旧 3 設計書、および旧契約スイートがすべて除去され、`tools/archcheck`・`tools/doccheck`・`tools/doccheck -sql`・`tools/defgen -check`・`tools/sdkcontractcheck` と廃止機能名の本文監査（取りこぼし 0 件）がすべて通る。
* 検証ハーネス全体の分割実行を異なるシードで 3 回流して失敗・必須場面抜け 0 件（最低 2 回の完全緑）を通過し、単一ノードの全適合テスト・規模の検査・SDK 契約テストが `TABLE`・`EVENT`・`TASK`（および `SCHEDULE` 値型）の上で通る。

## 段階 6（続き）：マイグレーション

### Milestone 37：マイグレーション

**前提と並行実行**

* **開始の前提：** [Milestone 32](#milestone-32外部の-jwt)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)、[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)、および [Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一) の完了（スキーマ宣言および `osmia auth check` の対象となる名目型・`TABLE`・`FOREIGN KEY`・`@<table><key>`・`EVENT`・`TASK`・`SCHEDULE` 値型・ロール・権限・`TOKEN ISSUER`・オンラインとバックグラウンドの DDL・行の `TTL` がすべてそろっていること）。
* **並行できる Milestone：** [Milestone 45](#milestone-45osmia-sql-の対話シェル)。

**作るもの**

* マイグレーションのすべて：Meta Shard リーダー専用の単一 RPC `ApplyMigration`（gRPC / HTTP/JSON 両対応、`baseline = true` および `dry_run = true` を内包し専用の双方向ストリームは持たない）による単方向調整台帳（[`system.migrations`](design/system-views.ja.md#systemmigrations) の `attempt` 列を含む、`ExecuteCatalogTx`・`StartJob` からの管理台帳フィールド分離、マイグレーション起動の非テナント DML `START JOB` を含む全マイグレーションジョブの Meta Shard 親ジョブ登録・テーブル枠予約・`table_job_lease(table_id, 'global')` 排他・Global `job_progress` チャンク同一コミット更新・マイグレーション紐付きジョブへの `ControlJob` / `DROP CASCADE` での `admin` 必須化・DDL ジョブ `'KILLED'` の `PENDING` 復帰・ファイル削除後の新板適用 `V_new > V_killed` による放棄 DML `'KILLED'` 行の自動退役・`osmia restore` / `osmia clone` 時の `'PAUSED'` 同期、ならびに Global Shard データ DML ファイルに対する `'APPLYING'` 予約＋実行中リーダーリース＋版別 `applied_migration(version)` と `migration_fence`（`max_closed_migration_seq` の `AbortIfUncommitted` 封鎖後のみ `'APPLYING'` 解除、`DISK_FULL` 免除、および因果時刻 $T_{M1} \le T_G \le T_{M2}$ による PITR 整合））、`TABLE`・`EVENT`・`TASK`・`SCHEDULE` 値型・後置スコープ DDL・`ON EVENT ... START AT`・`START JOB ALTER { TABLE | TASK }` の `diff` / `schema inspect` 対応（`TOKEN` と `TOKEN ISSUER` の宣言・マイグレーション禁止を含む）、ならびにサーバー上の単層 `CatalogOverlay` で `START JOB ALTER TABLE` の完了後スキーマ進行と DML / `START JOB` をまたいで全未適用ファイルを連続検証する `osmia migrate up --dry-run` を含む（[マイグレーション](design/migrations.ja.md)、[`defs/systemviews.txtpb`](../defs/systemviews.txtpb)、[`defs/keys.txtpb`](../defs/keys.txtpb)、[`proto/osmia/v1/database_service.proto`](../proto/osmia/v1/database_service.proto)）。
* メモリだけで動かす、バイナリの中のエンジン（[全体の形](design/migrations.ja.md#全体の形)）。
* `osmia export` と `osmia import`（[`osmia export` と `osmia import`](design/cli.ja.md#osmia-export-と-osmia-import)）。この Milestone で [`defs/cli.txtpb`](../defs/cli.txtpb) に加える。
* `osmia fmt`、`osmia lint`、および `osmia auth check`（[`osmia fmt`](design/cli.ja.md#osmia-fmt)、[`osmia lint`](design/cli.ja.md#osmia-lint)、[`osmia auth`](design/cli.ja.md#osmia-auth)）。この Milestone で [`defs/cli.txtpb`](../defs/cli.txtpb) に加える。
* 書き出しの形式：`osmia export` の Parquet・JSONL・CSV 形式と、バックアップの送り先から、動いているサーバーに負荷をかけずに Parquet を書き出す、オフラインの書き出し。型の対応は、この Milestone を計画するときに仕様に書く（[`osmia export` と `osmia import`](design/cli.ja.md#osmia-export-と-osmia-import)、[バックアップと復元](design/operations.ja.md#バックアップと復元)）。
* `ApplyMigration` の `spec/sdk-contract/` 契約シナリオ。

**後に回すもの**

* CLI の版と、サーバーの版が違う場合の規則（[Milestone 38](#milestone-38バージョンとアップグレード)）。

**完了の条件**

* 定義の組を、機械的に作る。`diff` が書いたファイルを適用すると、定義が宣言と同じになる。
* `osmia schema inspect` の出力を宣言にすると、`diff` は、差がないと報告する。
* すべての種類のオブジェクト（名目型と `SHARED` テーブルを含む）、循環する `Nullable` の単一・複合 `FOREIGN KEY`（`NULL` 改変のない真の行値出力、既定モードでの行投入後の `START JOB ALTER TABLE ... ADD ... FOREIGN KEY` 検証、および `--replace` での単一テーブル `CHECK` 拘束循環の一括投入と複数テーブル／`64 MiB` 超拘束循環の破壊前拒否を含む）、削除済み末尾行で進んだ `AUTO_INCREMENT` カウンタ、`EVENT`・`TASK`（`SCHEDULE` 型の列と一時停止した `TASK` を含む；`EVENT` と `TASK` の行データの書き出し・置換範囲の細目は本 Milestone 計画時に仕様に定める）、およびマイグレーションの記録（`system.migrations`）を持つ DB を `osmia export`（`BeginTx.read_only = true` と `x-osmia-catalog-version` 一致検査）で書き出して空の `--in-memory` サーバーへ `osmia import` し、定義・行・採番カウンタ（`--tenant` 指定時の絞り込みを含む）が一致すること、その後に新しいマイグレーションだけを `osmia migrate up` で適用できること、空でない DB や途中で切れたストリーム・並行 DDL によるカタログ版ずれを拒否すること、ならびに稼働中の DB に対する `osmia import --tenant <型名>:<ID> --replace -f`（`--dry-run`、スキーマ・容量上限の事前互換性検査、Global Shard 不変、未遮断時の `FENCE TENANT` または観測 `fence_id` に対する `FENCE TENANT REPLACE $fence_id` と `PURGE TENANT FORCE` による並行アクセス・配信遮断、および途中失敗後の Fence 保持からの再実行回復を含む）を確かめる。
* `osmia fmt` がコメントを保って SQL を整形し、再実行しても出力が変わらないこと、`osmia migrate diff` と `osmia schema inspect` の出力が `osmia fmt --check` を通ること、ならびに `osmia lint`（`--declaration` なしと指定ありの両方、標準入力と `--format json`、および無射影の `SELECT @<table><key>(...)` に対する全列露出警告［警告のみでは終了コード `0`］を含む）と `osmia auth check`（単一ファイルと環境別ディレクトリの両方、`--format json` を含む）が構文・名前・型・参照ロールとテナント型・排他規則の誤りを検出し、エラーと警告の文面にデータの値を含めないことを確かめる。
* 途中で何か起きたときの表（[`osmia migrate up`](design/migrations.ja.md#osmia-migrate-up)）のすべての行を、障害を注入して確かめる。
* `--format json` の出力と、終了コードを確かめる。
* 書き出しの形式の仕様を、メンテナーが承認している。すべての型の値が、定めた対応のとおりに書き出されることを、機械的に作った行で確かめる。オフラインの書き出しが、バックアップのある時点の状態と一致する。

## 段階 7：アップグレードと SDK

リリースを出せるようにする。[Milestone 38](#milestone-38バージョンとアップグレード) と、前提完了後の [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成) は並行して進められる。

### Milestone 38：バージョンとアップグレード

**前提と並行実行**

* **開始の前提：** [Milestone 30](#milestone-30バックアップと復元)、[Milestone 32](#milestone-32外部の-jwt)、[Milestone 33](#milestone-33実行中のクエリと文の統計)、[Milestone 37](#milestone-37マイグレーション) の完了（単一ノードのすべてのディスク上フォーマット、カタログ、チェックポイント、マイグレーション CLI がそろっていること）。
* **並行できる Milestone：** [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)。

**作るもの**

* バージョンの付け方（[バージョンの付け方](design/operations.ja.md#バージョンの付け方)）。
* アップグレードの手順（[アップグレード](design/operations.ja.md#アップグレード)）。`osmia status`、`osmia upgrade-check`、`osmia finalize` を含む。
* 組み込みのデータの版の規則（[組み込みのデータ](design/operations.ja.md#組み込みのデータ)）。
* [互換性の検査](#互換性の検査)。
* 公式コンテナイメージ。固定の `HEALTHCHECK` は埋め込まない（[エンドポイントと認証](design/operations.ja.md#エンドポイントと認証)）。配布の手順は、[Milestone 43](#milestone-43配布の手順) で作る。
* 全文検索のための、決定論的なトークン化のスカラー関数。`STORED` 生成列と `Array(STRING)` の単一列ビットマップ索引と `has_all` で使う。分け方は、組み込みのデータの版に固定する。仕様は、この Milestone を計画するときに書く（[組み込みのデータ](design/operations.ja.md#組み込みのデータ)、[文字列とバイト列](design/expressions.ja.md#文字列とバイト列)、[索引](design/tables.ja.md#索引)）。
* 0 より大きい機能レベルができた後の、`feature_level` 拒否の `spec/sdk-contract/` 契約シナリオ。

**完了の条件**

* テスト専用の、次のフォーマットの版を用意する。それを使って、アップグレードの節の規則を確かめる。古いバイナリへ戻せること、finalize の前後の振る舞い、複数の版をまたぐ移行である。
* 書く状態も読み取り・復号・権限判定の意味も変えない項目を足しただけの版では、フォーマットの切り替えが要らず、足す前のバイナリが足した後のデータを読めること、および読み取りや権限判定の意味を変えるカタログ・ログ項目は `osmia finalize` まで書き込まれず有効化もされないことを確かめる。
* 検証ハーネスに、移行と finalize の途中での、プロセスの強制終了を加える。
* `osmia upgrade-check` が、データを変えない。
* 互換性の検査が、約束の対象の一覧を記録する。
* トークン化の関数の仕様を、メンテナーが承認している。同じ入力と同じ組み込みのデータの版で、ノードと版をまたいで同じ結果になることを確かめる（OP-3、TX-5）。

### Milestone 39：公式 SDK

**前提と並行実行**

* **開始の前提：** [Milestone 31](#milestone-31認証と権限)、[Milestone 33](#milestone-33実行中のクエリと文の統計)、[Milestone 34](#milestone-34watch-クエリ)、[Milestone 35](#milestone-35ジョブとバックグラウンドの-ddl) の完了（推移的に [Milestone 18](#milestone-18consumer-の配信と決着)〜[Milestone 20](#milestone-20schedule-とconsumer-の一時停止)・[Milestone 23](#milestone-23名前付きパラメータと動的-sql)〜[Milestone 25](#milestone-25型付き-stream-と即時-alter-stream)・[Milestone 28](#milestone-28パーティション横断の非同期-emit) の単一順序 `SqlStep`・`ExecuteCatalogTx`・`StartJob`・`ControlJob`・`TenantKey`・型付き `Consume`/`Extend`/`Control`、認証、`tag`、ジョブ起動と制御・待機がそろっていること）。
* **並行できる Milestone：** [Milestone 32](#milestone-32外部の-jwt)、[Milestone 36](#milestone-36dml-のジョブとテーブルの-ttl)。`spec/sdk-contract/` と代役サーバーはサーバー本体の実行経路と分離しているため並行しやすい。全 CLI を含む横断の `reason` 一致は [Milestone 38](#milestone-38バージョンとアップグレード) 完了後に合流して最終確認する。

**作るもの**

* 言語中立の [SDK の契約テスト](#sdk-の契約テスト)（`spec/sdk-contract/`）：[公式 SDK の契約](design/sdk.ja.md)が定める全規則（接続時の `GetServerInfo` 機能レベル検査、`x-osmia-catalog-version` 記憶と全後続 RPC への `x-osmia-min-catalog-version` 自動添付、静的トークンと動的トークン更新コールバック、`idempotency_key` 自動付与、[エラー](design/api.ja.md#エラー)の全行とコード単独フォールバックの自動やり直し／非やり直し、`Query` 初回行送信前やり直し、`64 MiB` 走査打ち切りの短ページ・0 行ページをそのまま返す 1 ページ 1 RPC の取得と、`next_page_token` が空でない限り次ページへ進む自動反復、`Watch` とデバウンス・自動再接続付き `WatchQuery`（[自動やり直しと冪等性](design/sdk.ja.md#自動やり直しと冪等性)、[トランザクション API](design/sdk.ja.md#トランザクション-api)）、通常版 `Transaction` と外部冪等キー版 `IdempotentTransaction`、`ExecuteTx`・`ExecuteCatalogTx`・`StartJob`・`ControlJob`・`WaitJob`・`Control`、3 値パラメータとコレクション空値／`NULL` 正規化、`Extend` ヘルパー、Consumer ランタイムのクレジット制御・`Scope()` および明示的に `ACK` を添付する `AckTransaction` / `AckIdempotentTransaction` / `AckBatch`・自動期限延長・ハンドラ実行時間上限・各配信の最終試行判定・`reason` UTF-8 境界切り詰め・自動再接続・Graceful Shutdown・列名照合と未知追加列読み飛ばし）を網羅する機械可読テストスイート。公式 SDK の実装自体は Go（`osmiadb/osmia-go`）を含めすべて言語別の外部リポジトリ（`osmiadb/osmia-<言語>`）で行い、このリポジトリの `test/harness` や適合テストはどの SDK にも依存しない。
* `--in-memory` 用の `osmia.v1.TestService` 境界注入拡張と、独立した代役サーバー（`osmia-sdk-testserver`）：本物の `osmia --in-memory` 上で任意の `(target, tenant)` 単位の配信／スケジュール済み期限失効を決定論的に起こす `TestService` RPC（同一 `(target, tenant)` の並行配信を `receipt` 単位で選別して失効させる試験は代役サーバー `osmia-sdk-testserver` で行う）、および `ErrorInfo` なしトランスポート切断・任意の gRPC コード／`reason` 列・ストリーム途中切断・未知フィールド付き応答・短ページ／0 行打ち切りページを台本どおりに返す単体バイナリ。
* 外部 SDK リポジトリ向けのリリース仕様バンドル（`osmia-sdk-spec`）：`tools/defgen -export` が出力する `osmia-spec.json`、`proto/osmia/v1`、`proto/osmia/sdkcontract/v1`、`spec/sdk-contract/`、および各 OS/Arch 向けの `osmia` と `osmia-sdk-testserver` バイナリを束ねてリリース成果物として配布する仕組み。

**完了の条件**

* `spec/sdk-contract/` の全ケースのスキーマ検証と参照検査が通り、[エラー](design/api.ja.md#エラー)の表のすべての行およびコード単独フォールバック規則について、やり直す場合とやり直さない場合の契約ケースが漏れなく揃っていることを自動検査で確かめる。
* 本物の `osmia --in-memory`（`TestService` 境界注入を含む）と代役サーバー `osmia-sdk-testserver` に対してリファレンス検証ハーネスで `spec/sdk-contract/` のサーバー側台本をすべて実行し、期待どおりの応答列・切断・期限失効（短ページ／0 行ページは代役サーバーの台本）が再現されることを確かめる。
* リリース仕様バンドルが単一コマンドで決定論的に生成でき、`osmia-spec.json`・`proto/osmia/v1`・`proto/osmia/sdkcontract/v1`・`spec/sdk-contract/` だけで外部ディレクトリからサーバー内部パッケージを一切参照せずに契約ケースを解釈できることを確かめる。
* 同じ失敗が、gRPC、HTTP/JSON、CLI で、同じ `reason` に見える（[どの入り口でも同じに見せる](design/errors-and-logs.ja.md#どの入り口でも同じに見せる)）。

### Milestone 40：静的クエリ検証と型付きコード生成

**前提と並行実行**

* **開始の前提：** [Milestone 32](#milestone-32外部の-jwt)、[Milestone 37](#milestone-37マイグレーション)、[Milestone 39](#milestone-39公式-sdk)、[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)、および [Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一) の完了（推移的に [Milestone 23](#milestone-23名前付きパラメータと動的-sql) の名前付きパラメータ・`OPTIONAL`・`ORDER BY SWITCH`・`EXPLAIN.key_ordered`、[Milestone 24](#milestone-24テナント型とパーティション軸の統一) の `CREATE TENANT TYPE`、[Milestone 31](#milestone-31認証と権限) のロール・権限、[Milestone 33](#milestone-33実行中のクエリと文の統計) の `tag` と `system.statement_stats`、`TABLE`・`EVENT`・`TASK`・`SCHEDULE` 値型の宣言ローダ、および SDK 契約テスト基盤がそろっていること）。
* **並行できる Milestone：** [Milestone 38](#milestone-38バージョンとアップグレード)、[Milestone 41](#milestone-41raft-による複製)〜[Milestone 44](#milestone-44指標の履歴と-webui)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)。変更先が `internal/cli/` と文書に閉じる独立した枝であり、高可用性構成の本線を待たせずに進められる。

**作るもの**

* `osmia query check` とクエリマニフェスト（`queries.toml`）：サーバーにもデータディレクトリにも触れないファイル専用コマンドとして `schema.sql` と厳格な TOML マニフェスト（`DisallowUnknownFields`、`[[query]]`・`[[batch_tx]]`（`read_only` 対応）・`[[interactive_tx]]`・`[[catalog_tx]]`・`[[job]]`・`[[job_control]]`・`[[control]]`、`optional_groups`、`[schedule_policy]`）を読み込み、5 つの静的証明（1. 名前付きパラメータと `OPTIONAL` 3 値状態・`Func` 非 `Nullable` 仮引数位置での非 `Nullable` 絞り込み（`Nullable(T)` 仮引数位置のみ `Nullable` 開放）・結果列・名目型の入出力型解決、2. `OPTIONAL` 最小極・最大極の双極 OCC 競合爆発半径・`watchable = true` の `FULL_SCAN_IN_WATCH` と禁止対象・順序決定性検査・残余 `OPTIONAL` 検査、3. `ORDER BY SWITCH` 全分岐のキー順ページング検査、4. `ON EVENT` の購読 `TASK` が 0 個の `EVENT` に対する未購読 `EMIT` 検査、5. `CROSS TENANT [EXCLUDING FENCED]` 構文・`Scope ∩ Role` 直交規則・`JOB` 権限・`TASK` 決着 `<receipt>` 単独パラメータ規則・`GRANT SELECT ON TABLE system.<ビュー名>` を含む `ROLE`・`GRANT`・`TENANT` 最小権限検査）と上限・秘密非混入（EL-1）を検証し、決定論的な正規 JSON IR（`schema_version: 1`。各ステップの `has_row_errors`・`returns_row_indices`、スコープと名目型 `TENANT KEY` 情報、`TABLE`・`EVENT`・`TASK` の制約一覧［`FOREIGN KEY` の参照先情報を含む］、`EVENT`・`TASK` 列スキーマを含む）を出力する（[`osmia query check`](design/cli.ja.md#osmia-query-check)、この Milestone での [`defs/cli.txtpb`](../defs/cli.txtpb) への追加、および[互換性](design/operations.ja.md#互換性)の検査対象への追加を含む）。
* 型付きコード生成器の正規 JSON IR 契約ケース（`spec/sdk-contract/`）：各言語の公式 SDK リポジトリに置く型付きコード生成器（Go では `osmiadb/osmia-go` の `cmd/osmia-codegen-go`）が `osmia query check --format json` が出力する正規 JSON IR のみを入力として検証できるよう、[静的クエリ検証と型付きコード生成](design/sdk.ja.md#静的クエリ検証と型付きコード生成)の全契約（名目型と `TENANT KEY` 単一化・`tenant = "none"` 引数省略、3 値パラメータ・`optional_groups`・`Nullable` コレクション、`ORDER BY SWITCH` 分岐・ページング・`watchable = true` の `Watch` / `WatchQuery`、`[[batch_tx]]`・`[[interactive_tx]]` の `steps` と `read_only` 分離および `idempotency_fingerprint` 用正規化ステップ集合、`has_row_errors`・`returns_row_indices` 別ステップ結果、`[[catalog_tx]]`・`[[job]]`・`[[job_control]]`・`[[control]]`、`FOREIGN KEY` を含む制約違反判定メタデータ、前方互換な型付き `Consume`、および `tag` 自動結線）に対応する基準スキーマ・マニフェスト・正規 JSON IR フィクスチャと実行筋書きを `spec/sdk-contract/` とリリース仕様バンドルに追加する（各言語のコード生成器自体の実装はそれぞれの `osmiadb/osmia-<言語>` リポジトリで行う）。
* 公式の AI Agent Skill と、アプリケーションの設計パターン集。AI Agent Skill の文・関数・システムビューの一覧は、定義ファイルから生成する。設計パターン集は、仕様の約束と分けた利用者向けの文書とする。どちらの SQL の例も、文書の検査で確かめる。中身は、この Milestone を計画するときに決める（[マイグレーション](design/migrations.ja.md)、[公式 SDK の契約](design/sdk.ja.md)）。

**完了の条件**

* 5 つの静的証明のすべてについて、違反マニフェスト（曖昧なパラメータ型、`OPTIONAL` 最小極での `FULL_SCAN_IN_RW_TX`、最大極での `WIDE_BITMAP_CONFLICT_IN_RW_TX`、テーブル上の `UNINDEXED_OPTIONAL_PREDICATE`、`ORDER BY SWITCH` の一部ソート分岐だけの非キー順ページング、未購読 `EVENT` への `EMIT`、`ROLE`・`GRANT`・`tenant_scoped` 違反、識別子衝突、上限超過）がすべてエラーコードと位置付きで収集・拒否され、リテラル値がエラー文面に一切漏れない（EL-1）こと、および明示オプトイン指定時に `opt_ins` へ記録されて通過することを確かめる。
* 同じ入力から `osmia query check --format json` が出力する正規 JSON IR がバイト単位で決定論的であり、互換性の検査に記録される。
* 基準マニフェストから `osmia query check --format json` が出力した正規 JSON IR の各操作（`OPTIONAL` 3 値フィルタ＋`ORDER BY SWITCH` 全分岐の前後ページング、PATCH 部分 `UPDATE`、DML＋`EMIT`＋`TASK` 決着トランザクション、およびオンライン `ALTER TASK ADD COLUMN` 前後の `Pull` / `Consume`）を `osmia --in-memory` に対して実行し、IR 上の操作 `name` を `tag` に設定したリクエストと正規化された `$<名前>` 付き `statement` が `system.statement_stats` と `TX_CONFLICT` の `metadata` に 1 対 1 で記録され、入出力列・パラメータ・制約メタデータが実行結果と完全一致することを確かめる。
* AI Agent Skill と設計パターン集のすべての SQL の例が、文書の検査（`tools/doccheck -sql`）を通る。

## 段階 8：高可用性と水平スケール

Meta Shard と各データシャード（Global Shard および各 Tenant Shard）の Journal を Multi-Raft に差し替え、複数ノード間でリーダー分散・フォロワー読み取り・シャード移動と分割を行えるようにする。

### Milestone 41：Raft による複製

**前提と並行実行**

* **開始の前提：** [Milestone 38](#milestone-38バージョンとアップグレード)、[Milestone 39](#milestone-39公式-sdk)、および [Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一) の完了（単一ノードのすべての機能、アップグレード、SDK 契約テスト基盤が `TABLE`・`EVENT`・`TASK` の上でそろっていること）。
* **並行できる Milestone：** [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)（本線はこれ以後直列に進める）。

**作るもの**

* Meta Shard と各データシャード（Global Shard および各 Tenant Shard）の Multi-Raft Journal（[Milestone 22](#milestone-22journal-の約束の確定) で確定した Journal の約束を守る）、およびノード共有 CommitLog 上での複数 Raft グループ同時運用（[責務と、その境界](design/architecture.ja.md#責務とその境界)、[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)）。
* 耐えられる障害（[耐えられる障害](design/high-availability.ja.md#耐えられる障害)）。
* 起動と、ノードの間の通信（[起動と通信](design/high-availability.ja.md#起動と通信)）。
* クライアントからの接続、API / Router 層による透過プロキシ、リーダーの交代（[クライアントからの接続](design/high-availability.ja.md#クライアントからの接続)、[リーダーが替わるとき](design/high-availability.ja.md#リーダーが替わるとき)）。
* 読み取りの一貫性、フォロワー／Read-only Learner による `ReadIndex` 読み取り（単一シャード `Query`、ならびに `read_only = true` の読み取り専用 `ExecuteTx` と `Transaction`）、単一 Global Shard から全ノードの `RefKV`（および `RefCommitHistory` `128 MiB`）への `SHARED` テーブル差分投影（値ファイル解決済み論理 `RefSnapshot` と `RefDelta` `128 MiB` リング、`RefReadIndex(min_catalog_version)`、Adjudicator ロック外のテナント別世代付き単調 `inflight_ref_ticket` と当該テナントの全スナップショット開始点におけるチケット完了待ちおよび混合読み取りの同時存在確認、対話型 `Transaction` の `local_ref_floor` 先行記録と全参照 `SHARED` テーブルに対する `(local_ref_floor, g_fix]` 無更新検証、24 時間全ノード状態照合での `ref_digest` LtHash 検証）、全シャード別リーダー監視指標への `shard_id` ラベル付与とノード共有メモリプール管理、遅れたフォロワー／Learner 向けのチェックポイント済み Raft ログ保持上限（`min(4 GiB, 1 時間)`、`InstallSnapshot` フォールバック、`osmia_wal_retained_bytes`、`osmia_raft_peer_lag_bytes`）、フォロワー／Read-only Learner 上の `Watch`（担当シャード・Meta Shard・Global Shard リーダー疎通喪失時の `LEADER_UNAVAILABLE` 即時切断と `InstallSnapshot` / `RefSnapshot` 適用時の安全側 `WATCH_STATE_CHANGED` 完了を含む）、フォロワー／Read-only Learner 読み取り応答の `stamp`、ならびに単一テナント限定および複数シャード横断の `TASK` `Consume` / `Pull`（[読み取りの一貫性](design/high-availability.ja.md#読み取りの一貫性)、[`SHARED` テーブルの参照投影（`RefKV`）](design/architecture.ja.md#shared-テーブルの参照投影refkv)、[メンバー変更とリーダー移譲](design/high-availability.ja.md#メンバー変更とリーダー移譲)）。
* シャードリーダーが行うバックアップ送信と、**LtHash**（Lattice Hash）を用いたシャードごとの状態の照合（KV Store と Stream Store の論理の要約、`.cpart` のチェックサムの全数検査、および列投影と KV Store の行の照合の、並列の物理スクラブと順不同の集約、ならびに検証ハーネスの再生の照合との統一）（[バックアップとアップグレード](design/high-availability.ja.md#バックアップとアップグレード)、[バックアップ・復旧・チェックポイント統一](design/architecture.ja.md#バックアップ復旧チェックポイント統一)、[状態の照合](design/high-availability.ja.md#状態の照合)、[Raft の Journal](design/architecture.ja.md#raft-の-journal)）。
* ノードをまたぐ `x-osmia-catalog-version` 応答ヘッダと `x-osmia-min-catalog-version` 待機バリアによる DDL の Read-Your-Writes 伝播（[読み取りの一貫性](design/high-availability.ja.md#読み取りの一貫性)、[接続・認証・機能レベル](design/sdk.ja.md#接続認証機能レベル)）、および高可用性構成（リーダー移譲・フォロワー接続・ノード停止）向けの `spec/sdk-contract/` 筋書き追加。
* クラスタとシャードの状態（[`system.cluster`](design/system-views.ja.md#systemcluster)、[`system.shards`](design/system-views.ja.md#systemshards)）。

**完了の条件**

* 境界のテストが、Multi-Raft の Journal で、そのまま通る。
* 適合テストが、高可用性構成（複数ノード・複数シャード）で通る。時刻に依存する筋書きは、時計の注入で流す。
* 検証ハーネスに、ノードの停止と、ネットワークの分断を加える。これまでのすべての不変条件を Multi-Raft 構成で照合する。OP-3 の照合を始め、SH-1、SH-3、SH-4 を複数ノードで確かめる。
* 状態の照合で、物理ファイル配置、併合状態、および `.cpart` の封印と書き直しの区切りが異なるレプリカ間でも論理状態が一致すれば LtHash の要約が一致し、KV・`.seg`・`.cpart` の任意の 1 バイト改変・欠損・ビット反転と、付け忘れた削除と変更の印を検知して不一致ノードが停止すること（OP-3、CL-1）を確かめる。`InstallSnapshot` で追いついたレプリカの `.cpart` が送ったレプリカと同じファイル名を保つ（CL-3）。
* 複数ノードにシャードリーダーを分散させたとき、異なるシャード宛ての書き込みスループットがノード数とともに増える。
* フォロワー／Read-only Learner 上の、列投影を使うテーブルの集計 `Query` が線形化可能性（TX-4）を守りつつ実行でき、文の統計とテナントの統計が担当シャードのリーダーへ二重計上なく合算される。
* 成功を返したコミットが、そのシャードの過半数のレプリカに残っている。リーダーでなくなったノードが古い状態を返さない（TX-4）。
* `--raft-advertise`・`--raft-peers`（および [Milestone 42](#milestone-42メンバー変更と復旧) の `ALTER CLUSTER ADD NODE`）に DNS 名を指定してノード間通信（mTLS を含む）ができ、再接続時に変更後の IP アドレスへ解決されること、未指定アドレス（`0.0.0.0`・`::`）の告知を終了コード `3` で断ること、および空のデータディレクトリに `--raft-peers` を残して既存クラスタへ接続したノードが新クラスタを作らず終了コード `3` で止まり、既存クラスタ側も空データの同一 `--node-id` を断ることを確かめる。
* 場面：コミット途中のシャードリーダー停止。分断で少数側に残ったリーダー。遅れたフォロワーへのチェックポイント（KV・Stream・Columnar 含む）転送。DDL 完了直後の別ノードのデータシャードへの `INSERT`。別ノードの Global Shard リーダーでの `SHARED` テーブル更新、Tenant Shard リーダーでの `SHARED` 参照付き書き込みコミット（テナント別単調チケット非閉塞を含む）、およびフォロワー／Read-only Learner でのローカル `RefKV` と担当シャードをまたぐ `Query` / 読み取り専用トランザクションが重なるときの競合検証と同時存在確認バリア（TX-3、TX-4）。停止したフォロワーのためにリーダーが `4 GiB` または `1 時間` を超える古い WAL を溜め込まず `InstallSnapshot` で追いつかせること。ノードごとの時計のずれ。過半数が止まり、戻る。`SIGTERM` による複数シャードのリーダー移譲。

### Milestone 42：メンバー変更と復旧

**前提と並行実行**

* **開始の前提：** [Milestone 41](#milestone-41raft-による複製) の完了。
* **並行できる Milestone：** [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)。

**作るもの**

* メンバーの変更、自動リバランス・自動シャード分割、新規追加ノードへの `RefSnapshot` 初期投影と継続 `RefDelta` 追従、リーダーの移譲、型明示のテナント専用ピン留め（`PIN TENANT <型名> <式>`、`UNPIN TENANT <型名> <式>`、`system.shards.pinned_tenant_type`、移動元遮断前の Meta Shard `handoff_id` 登録、移動元 State Machine 全レプリカでの読み取り・`Watch`・書き込み永続遮断フェンス `LSN_cut`、HLC 因果連鎖、`UNPIN TENANT` 時の隔離ステージング・`READY` での移動先ハード上限検査と枠予約・本番昇格時の最新カタログ同期と単調 `UINT64` 論理 `LSN` の $\max(\text{dest\_lsn}, \text{LSN\_cut}) + 1$ 引き上げ／自動退避リング切り詰め）、Read-only Learner 管理（`ADD LEARNER`、`REMOVE LEARNER`）、ならびに `ALTER CLUSTER` 全文の収束的冪等性（`changed = false`）、`DISK_FULL` 中の容量回復クラスタ操作の受け入れ、`defs/reasons.txtpb` の `objectType = "SHARD"`、および `audit` の `node_id`・`shard_id` 記録（[メンバー変更とリーダー移譲](design/high-availability.ja.md#メンバー変更とリーダー移譲)）。`osmia cluster`（`pin-tenant <型名>:<ID>` / `unpin-tenant <型名>:<ID>` を含む）を含む。
* 1 台ずつのアップグレードと、高可用性構成での finalize（[バックアップとアップグレード](design/high-availability.ja.md#バックアップとアップグレード)）。
* 過半数を失ったときのバックアップからの復旧（[過半数喪失時の復旧](design/high-availability.ja.md#過半数喪失時の復旧)）。
* 高可用性構成の、データの破損からの復旧の手順（[止まり続けるときの復旧](design/errors-and-logs.ja.md#止まり続けるときの復旧)）。

**完了の条件**

* SH-2 の照合を始める。
* 単一ノードから 3 台へ、3 台から 6 台へ、負荷を流したまま移り、シャードを自動移動・分割しても不変条件が破れない。
* 負荷を流したまま特定テナントを `PIN TENANT` で専用シャードへ切り出し（および `UNPIN TENANT` で `EVENT` セグメントの `segment_id` 再採番・Columnar `.cpart` 無衝突合流を伴って戻し）、`TABLE`・`EVENT`・`TASK`（`ON EVENT` 写し位置と定期発火位置を含む）・`after_stamp` の因果順序（TX-7）・`system.tenant_stats` の統計行の欠損や二重計上が起きず、`FENCE TENANT` 中のテナントの遮断状態と `fence_epoch`（TN-4）もシャード分割・移動・`PIN TENANT`・`UNPIN TENANT` をまたいで保たれる。
* 負荷を流したまま、1 台ずつアップグレードする。[公式 SDK の契約](design/sdk.ja.md#自動やり直しと冪等性)に従う冪等キー付きやり直しを行うクライアントのトランザクションと `Query` は、すべて成功する。
* 高可用性構成のシャード別バックアップから復元した DB が、単一ノード構成で起動する。
* 新しいノードを足してシャードを自動退避してから、破損で止まったノードを外す。コミットしたデータを失わない。
* 場面：シャード移動・分割および `PIN TENANT` / `UNPIN TENANT` の途中（Meta Shard `handoff_id` 登録後から移動元永続フェンス確定・隔離ステージング・Meta Shard `epoch` 条件付き切替までの各窓を含む）でのリーダーや調整役の停止・一時停止と Meta Shard 決定レコードからの無汚染回復（SH-2、TX-1、OP-2）、ならびに `UNPIN TENANT` での移動先ハード上限超過時の安全な巻き戻しと自動退避リング上限への切り詰め。全テナント横断および単一テナントの DML ジョブ実行中の自動シャード分割・`PIN TENANT`・`UNPIN TENANT` による `tenant_job`（未完了および保持期間内の終了記録）・`job_progress`・`table_job_lease`（移動元の解放を含む）の引き継ぎと JB-1 維持。古い `epoch` 宛て内部転送の拒否と入口ノードによる自動再転送。追いつく前のノードの停止。過半数を割る削除とノード上限超過の拒否。過半数を失った後のバックアップからの復旧。

### Milestone 43：配布の手順

公式コンテナイメージを使って、単一ノード構成と高可用性構成を動かす手順を作る。

**前提と並行実行**

* **開始の前提：** [Milestone 42](#milestone-42メンバー変更と復旧) の完了（メンバーの変更、1 台ずつのアップグレード、過半数を失ったときの復旧がそろっていること）。
* **並行できる Milestone：** [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)、[Milestone 44](#milestone-44指標の履歴と-webui)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)。

**作るもの**

* Kubernetes（Helm Chart）、Fly.io、systemd、AWS（Terraform）の配布の手順。単一ノード構成と高可用性構成の両方を含み、公式コンテナイメージ（[Milestone 38](#milestone-38バージョンとアップグレード)）を使う。イメージのタグと Helm Chart の `values.yaml` のキーの互換性を含む仕様は、この Milestone を計画するときに書く（[互換性](design/operations.ja.md#互換性)、[起動と通信](design/high-availability.ja.md#起動と通信)、[メンバー変更とリーダー移譲](design/high-availability.ja.md#メンバー変更とリーダー移譲)）。

**完了の条件**

* 配布の手順の仕様を、メンテナーが承認している。
* Kubernetes の手順で、単一ノード構成と 3 台の高可用性構成を作り、`osmia ready` が準備完了を返すことを確かめる。高可用性構成では、イメージのタグだけを替えて 1 台ずつアップグレードでき、負荷を流したまま[公式 SDK の契約](design/sdk.ja.md#自動やり直しと冪等性)に従う冪等キー付きやり直しを行うクライアントのトランザクションが成功する。
* ほかの手順は、手順の仕様が定める方法で確かめる。

## 段階 9：クライアントと観測 UI

外部の時系列データベースや可視化基盤を立てない環境でも状態を閲覧できる読み取り専用の WebUI と、日常の開発・調査で快適に SQL を扱える対話シェルを仕上げる。

### Milestone 44：指標の履歴と WebUI

**前提と並行実行**

* **開始の前提：** [Milestone 42](#milestone-42メンバー変更と復旧) および [Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一) の完了（クラスタとシャードを含むすべてのシステムビュー、権限、ディスク空き制御が `TABLE`・`EVENT`・`TASK` の上でそろっていること）。
* **並行できる Milestone：** [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)、[Milestone 45](#milestone-45osmia-sql-の対話シェル)。

**作るもの**

* ノードの指標の履歴と保存（[ノードの指標の履歴](design/system-views.ja.md#ノードの指標の履歴)）。高可用性構成での全ノード集約、`SIGTERM` での保存、`DISK_FULL` 中のファイル更新抑止を含む。
* `osmia ui`（[`osmia ui`](design/cli.ja.md#osmia-ui)）。
* 定義ファイルの更新：`defs/systemviews.txtpb`（`delivery_pending_count`・`delivery_inflight_count` を含む `system.node_metrics`）、`defs/cli.txtpb`（`ui`）。
* ブラウザの Web Worker の中で `--in-memory` のサーバーを動かす wasm の実行環境と、それを使う、試せる仕様の文書と `osmia ui` の Playground。公式 SDK の標準のテスト用サーバーは、ネイティブのバイナリのままとする。仕様は、この Milestone を計画するときに書く（[`osmia ui`](design/cli.ja.md#osmia-ui)、[公式 SDK の契約](design/sdk.ja.md)）。

**完了の条件**

* 区切りと数え方の規則（[区切りと数え方](design/system-views.ja.md#区切りと数え方)）を、時計の注入で確かめる。`'1m'` と `'10m'` の保持期間を超えた古い区切りが消え、データ量やリクエスト数を増やしてもメモリとファイルの大きさが一定の上限に収まることを規模の検査で確かめる。
* 保存の規則（[指標の履歴の保存](design/system-views.ja.md#指標の履歴の保存)）を、ディスクに書く構成で、時計の注入、`SIGTERM` による再起動、プロセスの強制終了、`DISK_FULL` の注入で確かめる。
* 高可用性構成で、`system.node_metrics` が全ノードの行を集約して返し、1 台のノードが停止している間も残りのノードの行をエラーなく返すことを確かめる。シャードに関わる列の合計がレプリカ間で重複しないことを確かめる。
* `osmia ui` を `--listen 127.0.0.1:0 --format json` で起動し、認証・権限のないトークンと `--tenant` 指定を断ること、`GET` / `HEAD` 以外のメソッドと不一致の `Host` ヘッダおよび `Sec-Fetch-Site: cross-site` を断ること、応答に `--token` の値と `TABLE`・`EVENT`・`TASK` のデータの値が現れないこと、サーバー再起動からの回復、および `SIGTERM` で終了コード `0` で終了することを確かめる。
* 検証ハーネスに、負荷の実行中の `system.node_metrics` の読み取りを加える。
* wasm の実行環境の仕様を、メンテナーが承認している。Playground の SQL の例が、wasm の実行環境とネイティブの `--in-memory` のサーバーで同じ結果を返すことを確かめる。

### Milestone 45：`osmia sql` の対話シェル

**前提と並行実行**

* **開始の前提：** [Milestone 31](#milestone-31認証と権限)、[Milestone 56](#milestone-56旧配信の一括撤去と文書契約の最終統一)、および [Milestone 58](#milestone-58link-の完全撤去と文書ハーネス統一) の完了（統一後のすべてのオブジェクトと制約・`@<table><key>`、`Control` RPC、`--token`・TLS、およびシステムビューの閲覧範囲がそろっていること）。
* **並行できる Milestone：** [Milestone 37](#milestone-37マイグレーション)、[Milestone 38](#milestone-38バージョンとアップグレード)、[Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)〜[Milestone 44](#milestone-44指標の履歴と-webui)。変更先が `internal/cli/` に閉じる独立した枝であり、本線のクリティカルパスを延ばさずに進められる。

**作るもの**

* `osmia sql` の対話モードの編集・構文ハイライト・入力補完・履歴・`SIGINT` による中断・プロンプト・`NO_COLOR`・`--no-history`・`--tz`（`OSMIA_TZ` および対話中の切り替え）による `--format table` 専用の表示タイムゾーン・見やすい `--format table` 表示（[`osmia sql`](design/cli.ja.md#osmia-sql)）。

**完了の条件**

* 対話モードで複数行の編集、構文ハイライト、および静的な候補（SQL の予約語、組み込み関数、`system` 名前空間のビュー）と接続先のオブジェクト名・列名・制約名（名目型・テナント型、`TABLE`、`FOREIGN KEY` と `@<table><key>` の候補キー列組、`EVENT`、`TASK`）の補完が動くことを確かめる。
* システムビューを読む権限がないトークンまたは一時的なサーバー障害の下でも、補完の取得がエラーにならず静的な候補で続行すること、および補完の読み取りが対話中のトランザクションに干渉しないことを確かめる。
* 入力中の `SIGINT` で開いているトランザクションを保ったまま入力行だけが取り消されてセッションが続くこと、トランザクション外の実行中の `SIGINT` でクエリが中断されてセッションが続くこと、対話型トランザクション内の実行中の `SIGINT`（および文のエラー）でサーバー側のトランザクションがただちにロールバックされてアボート済みトランザクション状態へ遷移し、`ROLLBACK` または `COMMIT` まで後続の文が自動コミットされずに拒否されることを確かめる。
* 履歴ファイルが既定の場所へ権限 `0600` で保存・再読み込みされること、書き込みできない環境では起動を止めずにセッション内だけで履歴を保持すること、および `--no-history` で履歴ファイルの読み書きを一切行わないこと（非対話モードでの `--no-history` は終了コード `3` のエラー）を確かめる。
* プロンプトにトランザクション状態と指定中のテナント（型と ID）が表示されること、`NO_COLOR` 設定時に ANSI カラーが出ないこと、`--tz`（`OSMIA_TZ` および対話中の切り替え）が `--format table` の `TIMESTAMP` 表示だけに効き `--format json`（常に UTC の `Z`）やサーバー側の SQL 評価を変えないこと（未知のタイムゾーン名は終了コード `3`）、および非対話モード（`-c`、`-f`、パイプ入力）ではプロンプト・ANSI カラー・構文ハイライト・補完用クエリ・履歴ファイルの読み書きが一切起きないことを確かめる。

## 段階 10：全体の検証

### Milestone 46：全体の検証

すべての機能を、同時に動かして確かめる。新しい機能は、作らない。

**前提と並行実行**

* **開始の前提：** [Milestone 40](#milestone-40静的クエリ検証と型付きコード生成)、[Milestone 43](#milestone-43配布の手順)、[Milestone 44](#milestone-44指標の履歴と-webui)、および [Milestone 45](#milestone-45osmia-sql-の対話シェル) の完了（すべての機能の完了）。
* **並行できる Milestone：** なし。

**完了の条件**

* サーバーに、まだ作っていない機能を断る `UNIMPLEMENTED` を返す場所が残っていない。
* 適合テストが、すべての構成で通る。
* 検証ハーネスが、[不変条件](design/architecture.ja.md#不変条件)の節が挙げるすべての負荷を、同時に回す。単一ノード構成と、高可用性構成の両方で回す。量は、完了の実行の 10 倍とする。
* 想定するユースケース（[上限の決め方](design/limits.ja.md#上限の決め方)）の大きさと負荷で、検証ハーネスが通る。条件は、次のとおりである。
  * データは、200 GB 以上とする。
  * ディスクの速さは、想定する最も遅い構成に絞る。
  * 互いに競合しない書き込みのトランザクションを、毎秒 1,000 件以上、1 時間以上、送り続ける。送ったトランザクションが、すべて成功する。
  * 上限いっぱいの大きさのトランザクションを混ぜる。他のコミットが待つ時間が、上限の導き方が示す時間に収まる（[大きさと時間の上限](design/limits.ja.md#大きさと時間の上限)）。
* すべての不変条件について、仕込んだ欠陥を、検証ハーネスが見つける。
* 互換性の検査が、約束の対象のすべてについて、記録を持つ。

## 段階 11：英語版

### Milestone 47：設計文書の英語版

設計文書の英語版を作る。仕様の正本が、日本語版から英語版に替わる（[文書の言語](README.ja.md#文書の言語)）。

**前提と並行実行**

* **開始の前提：** [Milestone 46](#milestone-46全体の検証) の完了。
* **並行できる Milestone：** なし。

**作るもの**

* すべての設計文書の英語版。日本語版の隣に置く。訳し方の規則は、[AGENTS.md](../AGENTS.md)にある。

**完了の条件**

* 文書の検査が、日本語版と英語版の対応について通る。
* [Milestone 46](#milestone-46全体の検証) の完了の条件が、通り続ける。
* メンテナーが、英語版を承認している。訳の中身は、自動では確かめられないためである。

## 将来の検討事項

次の機能は、設計書にない。ロードマップの Milestone にも、入れない。

* クライアント証明書による認証（mTLS）。
* 依存先のレート制限に合わせて、Consumer ごとに配信の速さの上限を設ける。再投入に限らず、通常の配信にも必要になる（[再投入](design/consumers.ja.md#再投入)）。
* テナントごとのカスタムフィールド（基本スキーマとは独立してテナント単位で項目を定義・検証・検索する仕組み）。
