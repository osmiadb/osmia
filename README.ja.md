<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/logo.svg">
    <img alt="OsmiaDB" src="docs/assets/logo.svg" height="64">
  </picture>
</p>

<p align="center">
  <a href="README.md">English</a> | 日本語
</p>

<p align="center">
  <a href="https://github.com/osmiadb/osmia/actions/workflows/judge.yml"><img alt="Verification Harness" src="https://github.com/osmiadb/osmia/actions/workflows/judge.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/osmiadb/osmia/actions/workflows/codeql.yml"><img alt="CodeQL" src="https://github.com/osmiadb/osmia/actions/workflows/codeql.yml/badge.svg?branch=main"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/osmiadb/osmia"><img alt="OpenSSF Scorecard" src="https://api.scorecard.dev/projects/github.com/osmiadb/osmia/badge"></a>
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/License-Apache_2.0-blue.svg"></a>
</p>

*読み方は「オズミア・ディービー」（/ˈɑːzmiə ˌdiːˈbiː/）です。*

**データベース、ジョブキュー、スケジューラをひとつに。マルチテナントなアプリのために。**

データの保存、イベントの発行、将来の処理の予約を、ひとつの原子的なトランザクションで行えます。テーブル、索引、Stream、Queue、Consumer、Schedule、権限のすべてを、ひとつの SQL スキーマで宣言的に定義できます。組み込みのバックアップを備えた設定不要の単一バイナリから始められ、マイグレーション・公式 SDK・スケールアウトの状況は[開発状況](#開発状況)にまとめています。

> [!WARNING]
> OsmiaDB は活発に開発中であり、安定版のリリースはありません。最初の安定版までは、設計、SQL、API が変わる可能性があります。このページに書かれた機能のうち未実装のものは[開発状況](#開発状況)を、全体の計画は[ロードマップ](docs/roadmap.ja.md)を参照してください。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/stack-ja-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/stack-ja.svg">
  <img alt="一般的なバックエンドの構成と OsmiaDB を使った構成の比較" src="docs/assets/stack-ja.svg">
</picture>

## もう保守しなくてよい配管

OsmiaDB は、外部ミドルウェアの乱立と、単一プライマリのデータベースで通常のテーブルにキューや履歴を相乗りさせる構成の両方を置き換えます。状態・履歴・非同期処理を 1 つのエンジンで扱いながら、内側では専用の KV・列指向・Stream ストアで支えます（テナント単位の自動シャーディングは未実装です）。

| ふだん保守している配管 | OsmiaDB に最初から入っているもの |
| --- | --- |
| Outbox テーブル、CDC / Debezium、別立てブローカー、DLQ 管理基盤 | 同一トランザクション内の `EMIT`・`ACK`、テナント横断の `EMIT ASYNC INTO`、リトライ、順序キー、SQL で扱える DLQ |
| 別立ての cron、遅延ジョブキュー、期限切れ削除バッチ | `SCHEDULE`（手動 `TRIGGER` 付き）、`VISIBLE AFTER`、行・列の `TTL`、DB の外の後始末のための `ON DELETE EMIT INTO` |
| 全クエリへの `WHERE tenant_id = $tenant_id`、イベントの公平スケジューリング、手動シャーディング | `TENANT KEY` 隔離、テナント単位の公平配信と Stream・Queue の上限、自動シャーディング（未実装） |
| アプリ内ダッシュボード・監査ログ用の別立て分析 DB | 範囲集計を速くする列指向の投影を DB が自動で保つ、ふつうのテーブル |
| 遅い `OFFSET` クエリと自前のカーソルページネーション | すべてのクエリで使える前後ネイティブのカーソルページネーション |
| 複合索引の組み合わせ爆発、実行計画の劣化、索引ヒント調整 | `CREATE TABLE` 内に単一列 `INDEX (<列>)` を書くだけで、読み取り時に自動結合 |
| 別立てのマイグレーション道具、バックアップ常駐、`sleep` テスト | `osmia migrate`（未実装）・S3 バックアップ・仮想時計入りの単一バイナリ `osmia` |

## 基本となる 5 つのオブジェクト

OsmiaDB では、SQL の名前空間（`SCHEMA`）の中に 5 つの第一級オブジェクトを配置し、データの隔離はそれらすべてを貫くテナント単位で行います。

| オブジェクト | 役割 | 使いどころ |
| --- | --- | --- |
| **Table**（`CREATE TABLE`） | 状態と記録 | 主キー、`LINK` リンク、制約、`SHARED` 共有テーブル、行・列の `TTL`、`ON DELETE EMIT INTO` フックを持つ、アプリデータ・活動履歴・監査ログ・利用明細。大きく育ったテーブルには、範囲集計を速くする列指向の投影が自動で付く |
| **Stream**（`CREATE STREAM`） | 出来事の配信ログ | ドメインイベントや複数購読・リプレイ向けの 1 対多の永続イベントログ（`EMIT`、`VISIBLE AFTER` / `AT`） |
| **Queue**（`CREATE QUEUE`） | 仕事の競合キュー | 単一オブジェクトでリトライ、`ORDERING KEY`、テナント間公平配信、内蔵 DLQ、`ACK` 時の即時破棄を備える 1 対 1 ジョブキュー |
| **Consumer**（`CREATE CONSUMER`） | Stream の購読窓口 | Stream を独立に購読（`START AT`、`SEEK CONSUMER`）し、リトライ、公平配信、専用 DLQ を管理 |
| **Schedule**（`CREATE SCHEDULE`） | 定期実行のジョブ | cron 式に従ってティックを積み、ワーカーが直接受け取る。リトライ、DLQ、重複走行の防止、`PAUSE` / `RESUME`、手動発火 `TRIGGER SCHEDULE` に対応 |

`SCHEMA` は機能領域（`app` など）ごとにオブジェクトを整理する単位であり、**テナント**はユーザーアカウント・ゲームのプレイヤー・ワークスペース・ショップ・プロジェクト・AI エージェント・組織など、隔離したい任意の単位に割り当てられます（1 つのアプリの中で店舗と顧客のように複数のテナント軸を `CREATE TENANT TYPE` で定義し、`EMIT ASYNC INTO` でつなぐこともできます）。`TENANT KEY` はそのテナントのテーブル・Stream・Queue 全体を一貫して隔離し、動いていないテナントが何百万あってもコストはかかりません。

## すべてを SQL で宣言する

### 1. バックエンド全体の定義を `schema.sql` に書く

ドメインの ID 型、テーブル、テーブル間の関係、索引、イベント用の Stream、Queue、Consumer、Schedule、そして権限まで、すべて SQL の DDL として宣言的に定義できます。キュー用の別 YAML や cron 設定ファイル、外部のマイグレーションツールを管理する必要はありません。

```sql
CREATE TENANT TYPE workspace_id AS STRING;
CREATE TYPE project_id          AS UUID;
CREATE TYPE task_id             AS UUID;

-- 現在の状態：テナントごとに隔離されるテーブル
CREATE TABLE projects (
  tenant_id workspace_id,
  id        project_id DEFAULT uuidv7(),
  name      STRING,
  PRIMARY KEY (id)
) TENANT KEY (tenant_id);

CREATE TABLE tasks (
  tenant_id  workspace_id,
  id         task_id DEFAULT uuidv7(),
  number     INT64 AUTO_INCREMENT,   -- テナントごとに 1 から始まる
  project_id project_id,
  title      STRING,
  status     STRING DEFAULT 'OPEN',
  created_at TIMESTAMP DEFAULT NOW(),
  PRIMARY KEY (id),
  LINK project (project_id) TO projects, -- . でたどる宣言的リンク（ENFORCED で参照整合性を強制）
  UNIQUE (number),
  INDEX (project_id),                    -- 単一列の索引（名前も ASC/DESC も不要）
  INDEX (status),
  INDEX (created_at)
) TENANT KEY (tenant_id);

CREATE TABLE subtasks (
  tenant_id workspace_id,
  task_id   task_id,
  seq       INT64,
  title     STRING,
  done      BOOL DEFAULT FALSE,
  PRIMARY KEY (task_id, seq),
  LINK task (task_id) TO tasks           -- 親タスクへの宣言的なリンク
) TENANT KEY (tenant_id);

-- 履歴：ふつうのテーブル。大きく育つと、範囲集計向けの列指向の投影が自動で付く
CREATE TABLE task_activities (
  tenant_id   workspace_id,
  id          UUID DEFAULT uuidv7(),
  occurred_at TIMESTAMP DEFAULT NOW(),
  task_id     task_id,
  action      STRING,
  PRIMARY KEY (id),
  INDEX (task_id),
  INDEX (occurred_at),
  TTL (occurred_at + INTERVAL '180 days')  -- 行は期限で自動的に消える
) TENANT KEY (tenant_id);

-- 非同期ジョブとドメインイベント：1 対 1 ジョブは Queue、1 対多配信は Stream ＋ Consumer
CREATE QUEUE task_jobs (
  tenant_id workspace_id,
  task_id   task_id,
  action    STRING
) TENANT KEY (tenant_id);

CREATE STREAM notifications (
  tenant_id workspace_id,
  task_id   task_id,
  kind      STRING
) TENANT KEY (tenant_id);

CREATE CONSUMER notification_worker ON notifications;

-- 定期実行のジョブ：毎日 9:00 のティックを、ワーカーが Schedule から直接受け取る
CREATE SCHEDULE daily_digest WITH (
  cron      = '0 9 * * *',
  time_zone = 'Asia/Tokyo'
);
```

### 2. データ保存・イベント発行・ジョブ処理を 1 トランザクションで

アプリがタスクを作るとき、行の保存、イベントの発行、7 日後のリマインダー予約をひとつのトランザクションでまとめられます。この 3 つはすべて一緒に確定するか、どれも確定しないかのどちらかです。トランザクションは `tenant_42` に限定されているため、ほかのテナントのデータに触れることはできません。`osmia sql` では名前付きパラメータを `-p` で渡します（例：`-p "project_id=UUID '...'" -p "task_id=UUID '...'" -p "title='Write docs'"`）。

```sql
BEGIN FOR TENANT workspace_id 'tenant_42';
  INSERT INTO tasks (id, project_id, title) VALUES ($task_id, $project_id, $title);
  EMIT INTO notifications (task_id, kind) VALUES ($task_id, 'task.created');
  EMIT INTO notifications (task_id, kind) VALUES ($task_id, 'task.remind')
    VISIBLE AFTER INTERVAL '7 days';
COMMIT;
```

イベントを受け取るバックグラウンドワーカーでも、同じ保証が働きます。ワーカーはテナントのデータを更新し、活動履歴の行を記録し、受け取ったイベントの完了（`ACK`）まで同じコミットで確定します。途中で失敗すれば何も書き込まれず、イベントは自動でリトライされます。`osmia sql` で実行するときは、`$task_id` と配信の `$receipt` を `-p` で渡します。

```sql
BEGIN FOR TENANT workspace_id 'tenant_42';
  UPDATE tasks SET status = 'DONE' WHERE id = $task_id;
  INSERT INTO task_activities (task_id, action) VALUES ($task_id, 'completed');
  ACK ON task_jobs $receipt;  -- 受け取ったジョブの受領トークンで完了にする
COMMIT;
```

### 3. `JOIN` なしで関連データを読み、そのままページングする

`tasks` に `LINK project (project_id) TO projects`、`subtasks` に `LINK task (task_id) TO tasks` と宣言してあるので、`.` で親をたどり（`t.project.(id, name)` のような複数項目射影を含む）、`ARRAY(SELECT ...)` で子の一覧をまとめて取得できます。同一テナントのテーブル間のリンクに `ENFORCED` を付ければ、参照整合性の検査も行われます。

```sql
SELECT t.number,
       t.project.(id, name) AS project,
       ARRAY(
         SELECT s.title, s.done
         FROM subtasks AS s
         WHERE s.task_id = t.id
         ORDER BY s.seq
       ) AS subtasks
FROM tasks AS t
WHERE t.status = 'OPEN'
ORDER BY t.number DESC;
```

同じクエリに `page_size` と `page_token` を渡すだけで、前後のカーソルページネーション（`next_page_token` と `prev_page_token`）が使えます。`OFFSET` も、手動のキーセット条件も書く必要はありません。

### 4. 時間に関わる処理を 3 つに整理

OsmiaDB は時間駆動の処理を用途ごとに 3 つへ分けており、迷わず適した仕組みを選べます。

| やりたいこと | 使う仕組み | 向いている理由 |
| --- | --- | --- |
| 期限切れの行を消す、個人情報列だけ消去する、古い履歴を自動削除する | 行・列の `TTL`。DB の外の後始末には `ON DELETE EMIT INTO` | 期限切れの処理はワーカーなしで DB 側だけで完結する（セッション期限切れ削除、出荷 90 日後に注文行を残したまま `address` だけ消去、テナントのプランが許す期間だけの履歴保持など）。削除や期限切れで消えた行は、S3 の実体の遅延削除（`--backup-retention` 以上待ってから消す）を同じトランザクションで依頼できる |
| ユーザーごと・レコードごとの期限やリマインダーを予約する | `EMIT ... VISIBLE AFTER` / `VISIBLE AT` | テナントのデータ更新と同じトランザクションで予約でき、不要なら `CANCEL` で取り消せる |
| システム全体の定期バッチ（日次ダイジェスト・外部 API のポーリングなど）を動かす | `CREATE SCHEDULE` | 外部 cron や分散ロックなしで、ワーカーがティックを直接受け取る。前回の実行が続いている間は次の回を積み増さずに飛ばし、メンテナンス中は `PAUSE` / `RESUME` できる |

開発中の動作確認、デプロイ直後の疎通確認、過去日付の補完などで手動実行したいときは、いつでも 1 文で発火できます。

```sql
TRIGGER SCHEDULE daily_digest;
TRIGGER SCHEDULE daily_digest AT TIMESTAMP '2026-03-31 09:00:00Z';
```

保持期間はリンクをたどって決められるため、料金プランの 1 行を更新するだけで、そのプランの全テナントの行の保持期間が変わります。DB の外の後始末は、手動の `DELETE` でも期限切れでも同じように働きます。

```sql
CREATE TABLE plans (
  id        STRING,
  files_for INTERVAL,
  PRIMARY KEY (id)
) SHARED;

CREATE TABLE workspaces (
  tenant_id workspace_id,
  id        workspace_id,
  plan_id   STRING,
  PRIMARY KEY (id),
  LINK plan (plan_id) TO plans
) TENANT KEY (tenant_id);

CREATE QUEUE delete_blob (
  tenant_id  workspace_id,
  object_key STRING
) TENANT KEY (tenant_id);

CREATE TABLE attachments (
  tenant_id    workspace_id,
  id           UUID DEFAULT uuidv7(),
  object_key   STRING,
  created_at   TIMESTAMP DEFAULT NOW(),
  confirmed_at Nullable(TIMESTAMP),
  PRIMARY KEY (id),
  LINK workspace (tenant_id) TO workspaces,
  TTL (
    CASE
      WHEN confirmed_at IS NULL THEN created_at + INTERVAL '1 hour'
      ELSE confirmed_at + workspace.plan.files_for  -- 保持期間はテナントのプランに従う
    END
  ),
  ON DELETE EMIT INTO delete_blob (object_key) VALUES (object_key)  -- テナント Queue。グローバル Queue へ転送し、--backup-retention 後に削除
) TENANT KEY (tenant_id);
```

アップロード前に行を予約しておけば、完了しなかったアップロードは期限切れで後始末に回ります。データベースのコピーを開発環境へ持ち込んでも本番バケットを指さないよう、バケット名は行に持ちません。復元時にファイルを失わないよう、S3 の実体はすぐには消しません。削除の仕事をグローバル Queue へ転送し、`VISIBLE AFTER` で `--backup-retention` 以上待ってから実体を消します（手順の全体は [`ON DELETE EMIT INTO`](docs/design/tables.ja.md#行の削除で発行するイベントon-delete-emit-into) を参照してください）。

## 日々の開発と運用を楽にする設計

### 単一バイナリ、設定不要

* **すべてが `osmia` ひとつに。** サーバー、対話 SQL シェル、バックアップ復元、インスタンス複製、DLQ 操作がひとつのバイナリに入っています。マイグレーション、データのエクスポート・インポート、クラスタ管理コマンドは未実装です。
* **無設定でも安全な既定値。** 設定ファイルなしで起動できます。Linux ではコンテナのメモリ上限の 75% を自動で上限に設定し、TLS 証明書を自動で再読み込みし、gRPC・HTTP/JSON・`/metrics`・`/healthz`・`/readyz` を 1 ポートで受けます。
* **組み込みのバックアップと安全なアップグレード。** S3 互換ストレージへ継続バックアップでき、`osmia restore` で復元できます。巻き戻し可能なアップグレードと `osmia finalize` は未実装です。
* **観測性を最初から内蔵。** テーブル、Stream、Queue、Consumer の遅れ、Schedule、実行中クエリを `system.*` ビューと Prometheus 指標で確認できます。`system.cluster` ビューと `system.shards` ビューは未実装です。

### 公式マイグレーション（未実装）、公式 SDK（非公開）、速いテスト

* **宣言的なスキーママイグレーション（未実装）。** `schema.sql` を編集し、`osmia migrate diff` で差分ファイルを生成し、CI で `osmia migrate validate` を通し、`osmia migrate up` で適用します。差分生成と検証は、サーバーを起動せず本物のエンジンをメモリ内で動かす設計です。
* **静的クエリ検証と型付き SDK コード生成（`osmia query check`、未実装）。** 名前付きパラメータ `$param`、オプショナルな絞り込みや PATCH 部分更新を表す `OPTIONAL`、閉じたソート分岐 `ORDER BY SWITCH` を 1 本の SQL で書けば、`osmia query check` が `schema.sql` と突き合わせて型・OCC 競合範囲・キー順ページング・Stream 購読・`ROLE` / `TENANT` 権限をメモリ内で静的検証し、型安全な SDK コードを生成する設計です。
* **公式 SDK（`osmiadb/osmia-go` ほか言語別パッケージ、非公開）。** 各言語の公式 SDK は、冪等キーの自動付与、ゆらぎ付きリトライ、Consumer のフロー制御、長時間ジョブのリース自動延長、Graceful Shutdown を標準で備える設計です。
* **時間依存のテストが一瞬で終わる。** 結合テストで `osmia --in-memory` を起動して仮想時計（`AdvanceClock`）を進めれば、30 日後のリマインダー、Schedule、TTL、リトライ期限切れを数ミリ秒で検証できます。

### シンプルで予測可能なクエリとインデックス

* **複合インデックスも、列の並び順も、`ASC`/`DESC` も不要。** 検索やソートに使う列ごとに、`CREATE TABLE` 内で `INDEX (<列>)` を宣言するだけです。OsmiaDB が読み取り時に単一列インデックスを自動で組み合わせる（`AND`・`OR`・`NOT`・`ORDER BY`）ため、一覧画面でフィルタとソートを自由に組み合わせても大量の複合インデックスを保守せずに済みます。
* **データ量に左右されない実行計画と実用的な索引機能。** 使うインデックスはデータ量や統計ではなく SQL とスキーマだけで決まるため、開発環境では速かったクエリが本番の大規模テナントや偏った条件で遅い `ORDER BY ... LIMIT` 走査へ勝手に切り替わることがなく、インデックスヒントも不要です。`LINK` をまたぐ絞り込みも単一列インデックスと自動で結合され、`Array(T)` 列の multi-valued index や、`STORED` 生成列による JSON フィールド索引・条件付きユニーク制約（未削除ユーザーだけのユニークな `email` など）も素直に書けます。
* **ネイティブのカーソルページネーション。** 順序付きの `SELECT` なら、そのまま `page_size` と不透明な `page_token` で前後にページングできます。OsmiaDB が一意の並び順キーを自動で補い、行の削除やインデックス変更が起きてもトークンが壊れません。

### 安心して任せられるバックグラウンド処理

* **順番を守りたいときだけ直列に、それ以外は並列に。** 注文 ID などの `ORDERING KEY` を付けるだけで、同じ対象のイベントは 1 件ずつ直列に処理しつつ、別の対象は並列に処理できます。外部の分散ロックは不要です。
* **リース管理で重複処理を防ぐ。** 各配信には期限付きのリースが付き、処理が続いている間はクライアントが `EXTEND ON` で期限を延長できます（公式 SDK は非公開です）。ワーカーが止まってリースが切れた場合は、遅れた `ACK` を含むトランザクションが拒否されるため、その書き込みが別ワーカーへ再配信された処理を上書きしたり二重に反映したりすることはありません。
* **リトライ、DLQ 管理、リプレイを標準で備える。** 失敗したイベントはバックオフ付きで自動リトライされ、上限に達すると DLQ へ移ります。通常の SQL（`dead_letters()`）で原因を調べ、`REDRIVE` や `osmia dlq` で再投入したり、`SEEK` で特定テナントのイベントを巻き戻して再処理したりできます。

### 初日から組み込まれたマルチテナント

* **書き忘れようのない隔離。** `CREATE TENANT TYPE` と `TENANT KEY` を宣言するだけです。テナント指定トランザクションは、そのテナントの行・履歴・イベントの読み書きと、`SHARED` を明示した共有マスタテーブル（料金プランなど）の読み取りだけを行えます（別のテナント・別のテナント軸・グローバル Stream へのイベント連携は `EMIT ASYNC INTO` で安全に届けられます）。全テナント横断の読み取りには明示的な `CROSS TENANT SELECT` 構文と専用権限が必要で、全テナント横断の書き込みトランザクションは許されません。
* **テナントごとの採番と制約。** `AUTO_INCREMENT` はテナントごとに 1 から始まり、`UNIQUE` 制約もテナントの中で効きます。
* **イベントの公平配信と、テナントごとの Stream・Queue の上限。** データベースはテナント間でイベントを公平に配信します。Consumer と Queue では、テナントごとの同時配信数（`max_inflight_per_tenant`）を制限します。Stream・Queue・DLQ には、テナントごとの容量上限（`max_size_per_tenant` と `dead_letter_max_size_per_tenant`）を設定できます。クエリの数、トランザクションの数、テーブルの大きさは、アプリ側で監視してください。
* **休止テナントのコストはゼロ。** テナントを増やしてもテーブルやキューやワーカーは増えないため、動いていないテナントが何百万あってもコストはかかりません。
* **退会・解約時の完全削除も 1 文で。** ユーザーや組織が退会・解約したら、`PURGE TENANT` だけでそのテナントの行・履歴・イベントをまとめて削除できます。

## AI コーディングエージェントとの相性

AI コーディングエージェントが本領を発揮するには、バックエンド全体がコンテキストに収まり、独立した検証環境が一瞬で立ち上がり、うっかり書いたミスをデータベース自身が構造で食い止めることが欠かせません。OsmiaDB はこの 3 つが最初から揃っています。

```sh
# バイナリを build し、使い捨てのインメモリサーバーを起動
go build ./cmd/osmia
./osmia --in-memory --listen 127.0.0.1:17600 &
OSMIA_PID=$!

# サーバーの準備完了を待ってから schema.sql を適用
until ./osmia ready --addr 127.0.0.1:17600 >/dev/null 2>&1; do sleep 0.1; done
./osmia sql --addr 127.0.0.1:17600 -f schema.sql

# 使い捨てのサーバーを停止（メモリ上のデータはすべて消える）
kill "$OSMIA_PID"
```

* **使い捨てのインメモリサーバーをすぐ起動。** フロントエンドならワークツリーを切って別ポートで試すのは簡単ですが、バックエンドでは Docker 上の DB・Redis・キュー・cron を別ポートで複製するのが面倒になりがちです。OsmiaDB なら `osmia --in-memory` で、テーブル・Stream・Queue・Consumer・Schedule を備えた単一バイナリの環境を別ポートで起動でき、プロセスを止めればデータはすべて消えます。
* **`AdvanceClock` で時間依存のテストが数ミリ秒で終わる。** `--in-memory` サーバーでは `TestService.AdvanceClock` で仮想時計を進められるため、結合テストで 30 日後のリマインダー、Schedule、TTL、リトライ期限切れを `sleep` なしで検証できます。
* **AI が `WHERE tenant_id = $tenant_id` を書き忘れても、他テナントには漏れない。** AI が書いたコードで一番怖いのは、テストを通ったまま本番で起きる漏洩やデータ破損です。`TENANT KEY` がトランザクション境界で隔離を強制し、全トランザクション `Serializable` と同一トランザクションの `EMIT` / `ACK` がロック漏れや二重書きバグも塞ぎます。
* **`schema.sql` 1 枚でバックエンド全体がコンテキストに収まる。** テーブル、Stream、Queue、Consumer、Schedule、権限が 1 つの宣言ファイルにまとまり、ORM・キュー・cron の設定ファイルを行き来せずに済みます。公式の Agent Skill は未実装です。
* **複合インデックスの順序パズルも、本番だけの実行計画の劣化もゼロ。** 列の並び順を悩まずに単一列の `INDEX (<列>)` を宣言でき、手元の少ないデータでは速かったクエリが、本番の大規模テナントや偏った条件で別の実行計画に切り替わって急激に遅くなることもありません。
* **構造化 JSON 出力と秘密を漏らさないエラーを備えた非対話 CLI。** `osmia sql` など、結果を出力し `--format` を持つコマンドは、非 TTY 環境では既定で JSON を出力するため、スクリプトやエージェントが表形式の文字列を解析する必要がありません。エラーやログが行データの値や秘密を漏らすことはありません。

## 1 台から始めて、サーバーを足すだけでスケール（未実装）

* **テナント単位の自動シャーディング（未実装）。** データやテナントが増えるにつれて、OsmiaDB はテナント単位でシャードの分割と再配置を自動で行う設計です。アプリ側でシャードキーや配置表を意識したり、手動でリシャーディングしたりする必要はありません。
* **ノードを足すだけで性能も容量も伸びる（未実装）。** 最初は 1 台から始められます。3 台に増やすと 3 重レプリケーションと自動フェイルオーバーが有効になり、そこからさらに 4 台、5 台、6 台……と足すだけでスループットと容量がスケールします。3 台以上であれば奇数台にする必要はありません。
* **ロードバランサーなしでもつながる（未実装）。** 複数ノード間のリクエスト転送は未実装です。設計上はアプリから任意のノードへそのまま接続でき（必要なら前にロードバランサーを置いても構いません）、どのノードもリクエストを担当シャードへ自動で転送します。
* **負荷の大きいテナントの隔離もコマンド 1 つで（未実装）。** `ALTER CLUSTER PIN TENANT` は未実装です。設計上は、大規模なチームやアカウントの負荷が大きくなったら、アプリコードを 1 行も変えずに `ALTER CLUSTER PIN TENANT workspace_id 'tenant_large'` で専用シャードへ切り出せます。

## 保証、意図的なトレードオフ、向く用途・向かない用途

### 明確な保証

* **競合の違和感も、行ロックもなし。** すべてのトランザクションは Serializable で、クラッシュしてもコミット済みデータは失われません。分離レベルを選んだり、`SELECT ... FOR UPDATE` を書いたりする必要はありません。
* **クライアントの安全なリトライ。** 冪等キーを付けたトランザクションは、通信エラー後に送り直しても二重に実行されません。
* **外部副作用との明確な境界。** OsmiaDB 内で完結する処理は実質的にちょうど 1 回だけ実行されます。外部 API 呼び出しのような DB 外の副作用は At-Least-Once となり、外部側の冪等性はアプリが担います。
* **遅れた `receipt` 操作は拒否される。** 期限切れ後の遅れた決着（`ACK` など）や、発火後の遅れた `receipt` 指定の `CANCEL` を含むトランザクションは確実に拒否されます。決着も `receipt` 指定の `CANCEL` も含まない別トランザクションの書き込みは `receipt` では拒否されません。名前指定の `CANCEL`（`CANCEL ... NAMED`）は `receipt` では検査されず、その時点でその名前を持つまだ見えていないイベント（その名前を再利用した新しいイベントを含む）を取り消し、該当がない場合だけエラーにせず 0 件を返します。
* **テナント内の順序保証。** 同じテナント内のイベントは明確な順で並び、同じ `ORDERING KEY` を持つイベントは Consumer ごとに 1 件ずつ処理されます。

すべての約束は[保証](docs/guarantees.ja.md)にあります。

### 意図的なトレードオフ

| 持たない機能 | 持たない理由 | 代わりのやり方 |
| --- | --- | --- |
| PostgreSQL / MySQL 互換 | 過去のプロトコルや方言が、テナントとイベントのモデルを歪めるため | OsmiaDB のモデルに合わせて設計した gRPC と HTTP/JSON API |
| `JOIN` と統計ベースの最適化 | データ量や値の偏りによって、本番の特定テナントや特定条件で実行計画が切り替わり急激に遅くなるのを防ぐため | 宣言済みの `LINK` リンク（`t.project.(id, name)`）とネストした `(SELECT ...)` / `ARRAY(SELECT ...)` |
| `OFFSET` ページング | 深いオフセットは大量の行を読んで捨てるため | 前後ネイティブのカーソルページネーション（`page_size`、`page_token`） |
| 弱い分離レベルと行ロック | 分離レベルが増えるほど並行実行のバグを見落とすため | すべて Serializable に統一し、ジョブの配分は Queue と Stream で行う |
| トリガーとストアドプロシージャ | ロジックがアプリと DB に分散するとテストや調査が難しくなるため | Stream、Queue、Schedule で駆動するアプリ側のワーカー。テーブルの `ON DELETE EMIT INTO` はイベントを発行するだけで、仕事はワーカーが行う |
| ペタバイト級の全社 BI | 大規模 OLAP クエリが OLTP の予測可能性を損なうため | テナント向けダッシュボードは大きなテーブルの自動の列指向の投影、全社分析は Stream で外部へ投影 |

設計の根拠は[設計原則](docs/principles.ja.md)と[目指さないもの](docs/non-goals.ja.md)にあります。

### OsmiaDB が向いているアプリ

OsmiaDB は、ユーザー・ワークスペース・ショップ・AI エージェント・組織など、独立したテナント単位の中で状態・履歴・非同期処理が回り続けるアプリ全般にフィットします。

* **個人向け・toC アプリ（テナント = ユーザー / プレイヤー）。** 家計簿、学習・習慣トラッカー、ゲームのプレイヤーデータと時限イベント、会員向けマイページなど。数百万の休眠アカウントがあってもコストはかからず、退会時は `PURGE TENANT` 1 文で完全削除できます。
* **ワークスペース・ショップ型（テナント = ワークスペース / プロジェクト / ショップ）。** コラボツール、予約サイト、EC ショップ基盤など。ワークスペースやショップごとに 1 から採番できて活動履歴を内蔵しており、専用シャードへの隔離（`PIN TENANT`）は未実装です。
* **AI エージェント・自動化基盤（テナント = ユーザー / エージェント / プロジェクト）。** エージェントの状態・メモリ、リトライと DLQ 付きのツール実行キュー、自律タイマー（`VISIBLE AFTER` / `CANCEL`）、行の `TTL` 付きの実行トレース、さらにテナント間の公平配信と配信数・Stream・Queue 容量のテナントごとの上限まで揃います。
* **業務・チーム向けアプリ（テナント = 企業 / 組織）。** 会計・請求、CRM、HR、業務ワークフローなど、初日から厳格なテナント隔離が求められる領域。

### OsmiaDB を使わないほうがよいケース

* PostgreSQL のワイヤプロトコル互換、既存の ORM、PostGIS のような拡張機能が必要な場合。
* 複数テナントにまたがる同期の原子的な書き込み（口座間の同時引き落とし、ユーザー間の瞬間的な在庫争奪、SNS のグローバルタイムラインなど。結果整合でよいテナント間・テナント軸間の連携には `EMIT ASYNC INTO` が使えます）が必要な場合。
* ペタバイト級のアドホック分析や、全データ横断の汎用 BI クエリが必要な場合。
* データベースに届く前の突発的な大量流入を受け止める前段バッファや、毎秒数百万件の生テレメトリを流し込む収集基盤が必要な場合。Stream はアプリの状態に紐づく非同期処理を担います。データベースの手前で生の流入バーストを平準化する用途には、専用のブローカーが適しています。

## 長く安心して使うために

OsmiaDB は、**整合性と安全性**を最優先し、その次に単純さ、その次に性能を置きます。クラッシュ、ディスク障害、時計のズレ、ネットワーク障害といったデータベースで最も不安な場面を本番とまったく同じエンジン上で徹底検証できるよう、内部を上から下への一方向レイヤーで設計しています。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/layers-ja-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/layers-ja.svg">
  <img alt="OsmiaDB のレイヤー構成と保存・読み出しの流れ" src="docs/assets/layers-ja.svg">
</picture>

この構造が、本番運用で次の安心につながります。

* **隔離された Environment 層の上で動く決定論的コア。** 確定エントリは絶対値を持ち、Storage はそれを決定論的に適用し、さらにディスク・時計・ネットワーク・オブジェクトストレージ・乱数は最下層の Environment 層に隔離されています。この境界があるからこそ、本番と同じエンジンへの強制終了や I/O 障害の注入が可能になり、アプリ側のテストでも仮想時計（`AdvanceClock`）が一瞬で動きます。
* **読み取りが書き込み経路に邪魔されない。** Snapshot 読み出しは Adjudicator や Journal を通らず、Storage から直接一貫した状態を読み取れます。
* **外側は 1 つのトランザクション、内側は 3 つの専用ストア。** キューや履歴をアプリの状態と同じ MVCC テーブルと B-tree 索引に載せると、高頻度の `INSERT`・`UPDATE`・`DELETE` によってデッドタプルの肥大化、`VACUUM` 負荷、OLTP キャッシュ汚染が起きます。さらに 1 接続あたりの重いプロセスとポーリングや通知待ちが重なるため、ワーカーが増えるほど接続コストが効いてきます。OsmiaDB は状態・履歴・イベントを原子的にコミットしつつ、行は KV Store、大きなテーブルの列指向の投影は Columnar Store、イベントは Stream Store に分けて保存しています。多数のワーカーがポーリングなしで 1 本の多重化 gRPC 接続を共有してプッシュ配信を受け取ります。消費済みのイベントはセグメント単位で破棄されてテーブルの索引肥大を起こさず、大きなテーブルの範囲集計は列指向の投影を読むため OLTP キャッシュ汚染を起こしません。
* **アプリを壊さないアップグレード。** 安定版以降の `v1` API は追加のみを行い、既存のクライアントを壊しません。過去のリリースからのディスク上のデータ自動移行、巻き戻し可能な互換モード、`osmia finalize` は未実装です（[互換性](docs/design/operations.ja.md#互換性)）。
* **プログラムで分岐しやすいエラー。** すべてのエラーが安定した理由コードと構造化されたメタデータを持つため、アプリ側でエラーメッセージの文面をパースする必要がありません。

## どう検証しているか

OsmiaDB は、自動で確かめる手段がない保証を仕様に入れません。すべての変更に対してビルド時の構造検査、多軸の適合テスト、決定論的な障害注入ハーネスを実行し、さらに定期ワークフローで競合や境界条件の不具合を探し続けます（[検証の手段](docs/roadmap.ja.md#検証の手段)）。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/verification-ja-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/verification-ja.svg">
  <img alt="OsmiaDB の多層検証パイプラインと照合オラクル" src="docs/assets/verification-ja.svg">
</picture>

| 段階 | 強制・検証していること | リポジトリ内の実体 |
| --- | --- | --- |
| **単一正本からのコード生成** | RPC、SQL の型と関数、エラー理由、ログの `event`、監視指標、CLI コマンド、サーバーフラグを機械可読な定義から生成し、文書・サーバー・SDK の食い違いを防ぎます。 | [`proto/osmia/v1`](proto/osmia/v1)、[`defs/`](defs)、[`tools/defgen`](tools/defgen) |
| **ビルド時の静的構造検査** | 専用の静的解析ツールが State Machine の決定論を強制し、テスト内の管理外ゴルーチンや待機を禁じ、パッケージ間の依存境界を強制し、文書内の全リンクと SQL 例を検証します。さらにエラーとログの生成箇所を型検査して行データの値や秘密の流出を遮断し、純 Go（`CGO_ENABLED=0`）の外部依存許可リストと CI アクションの 40 桁コミット SHA 固定を強制します。 | [`tools/detcheck`](tools/detcheck)、[`tools/testcheck`](tools/testcheck)、[`tools/msgcheck`](tools/msgcheck)、[`tools/archcheck`](tools/archcheck)、[`tools/doccheck`](tools/doccheck)、[`tools/depcheck`](tools/depcheck)、[`tools/pincheck`](tools/pincheck) |
| **多軸の適合テストと規模検査** | 失敗経路、上限の境界値、外部標準のテストベクタを含むすべての仕様の約束を、gRPC と HTTP/JSON、`--in-memory` とディスク、一括と対話型トランザクションの組み合わせで検証します。規模の検査では入力を 10 倍にしたときの資源増加を実測し、削除や消費のあとにディスク容量が戻ることも確かめます。 | [`test/conformance`](test/conformance)、[`test/boundary`](test/boundary) |
| **決定論的な障害注入ハーネス** | 並行負荷を流しながら、種（seed）から決まる `SIGKILL` 強制終了、書き込みと `fsync` の全境界での総当たり停止、ディスク I/O エラー、確定済みバイトの破損、OS 時計の進み・戻り、クライアント切断を注入します。さらに WAL・Stream・memtable・チェックポイントの内部閾値を極小化した実行を行い、閉じたカウンタによってすべての切り替え・復旧経路を実際に通過したことを検証します。 | [`test/harness`](test/harness)、[`test/recovery`](test/recovery)、[`internal/testkit/testport`](internal/testkit/testport) |
| **独立オラクルによる復旧照合** | コミットされたトランザクションをコミット順に 1 件ずつ再実行し、各文の結果と最終状態が直列実行オラクルと一致することを確かめます。あわせて空の状態からの WAL 再生とチェックポイントからの再生が一致すること、索引と行の整合、テナント隔離、構造化エラーとログの出力不変条件を照合します。 | [`serial.go`](test/harness/check/serial.go)、[`state.go`](test/harness/check/state.go)、[`judge.yml`](.github/workflows/judge.yml) |
| **オラクル自身の検証と定期実行** | テスト専用ビルドで State Machine に故意の欠陥を仕込み、すべての WAL 再生が同じ誤った状態を再現する状況でも独立モデルと直列オラクルが確実に検知することをテストします。`main` のワークフローが新 seed によるレース・ストレステストとファジングを実行し、失敗について issue を起票します。 | [`defect_test.go`](test/harness/defect_test.go)、[`explore.yml`](.github/workflows/explore.yml) |

## なぜ OsmiaDB を作るのか・名前の由来

既存のリレーショナルデータベースは非常によくできていますが、現代のアプリケーションとの間には依然としてひずみがあります。ひとつはデータモデルのズレで、アプリが自然に扱いたい入れ子の構造、配列、参照関係は、平らなテーブルだけでは素直に表せません。もうひとつは、キュー、スケジューラ、ダッシュボード用の履歴、マイグレーション、マルチテナント隔離をめぐる難しい二択です。別々のブローカーや cron サービスや分析基盤へ分散させると、Outbox や連携コードが増え、運用も散らばります。逆に 1 つの汎用データベースの中で通常のテーブル、行単位のフィルタ、拡張機能に相乗りさせるのも、最初のうちは自然な選択です。しかし負荷やテナント数が増えると、キューの更新負荷、ノイジーネイバーによる詰まり、接続のオーバーヘッド、単一プライマリの書き込み上限に突き当たります。OsmiaDB は、アプリ開発者の視点からこの二択をなくすために出発しました。「いま自分がアプリを作るなら、どんなデータベースがあればうれしいか」「アプリとデータベースの摩擦をどこまで減らせるか」という問いへの答えとして設計しています。

*Osmia*（ツツハナバチ属）は、筒の中に奥から一列に部屋を作り、部屋ごとに壁で仕切って巣を作るハチです。

## 開発状況

OsmiaDB は活発に開発中であり、安定版のリリースはありません。全体の計画と最新の進捗は、[ロードマップ](docs/roadmap.ja.md)と [GitHub Milestones](https://github.com/osmiadb/osmia/milestones) で確認できます。

現在の `osmia` バイナリは、サーバー（`--config`、`--data-dir`、`--listen`、`--tls-cert`、`--tls-key`、`--insecure`、`--auth`、`--admin-token`、`--log-level`、`--backup-url`、`--backup-retention`、`--in-memory`、`--quiesce`）および CLI コマンドの `sql`、`jobs`、`jobs wait`、`dlq redrive`、`dlq delete`、`restore`、`clone`、`create-admin-token`、`ready`、`auth keygen`、`auth sync`、`help` を実装しています。

このページに書かれた機能のうち、現在のバイナリで未実装のものは次のとおりです。

* `osmia migrate`（`up`、`status`、`diff`、`new`、`rebase`、`validate`）
* `osmia schema inspect`
* `osmia export` と `osmia import`
* `osmia query check`
* `osmia finalize`（および巻き戻し可能な互換モードのアップグレード）
* `osmia status`
* `osmia upgrade-check`
* 高可用性と水平スケール：レプリケーション、自動フェイルオーバー、シャードの自動分割と再配置、複数ノード間のリクエスト転送、`ALTER CLUSTER`（`PIN TENANT` を含む）、`osmia cluster` サブコマンド、`--node-id`、`--raft-*` フラグ
* `system.cluster` ビューと `system.shards` ビュー
* 公式の Agent Skill

公式 SDK（`osmiadb/osmia-go` ほか言語別パッケージ）は非公開です。

## ドキュメント

* [設計文書一覧](docs/README.ja.md)：仕様と設計の全体マップです。
* [保証](docs/guarantees.ja.md)、[設計原則](docs/principles.ja.md)、[目指さないもの](docs/non-goals.ja.md)。
* [ロードマップ](docs/roadmap.ja.md)：実装の順番と検証の条件です。
* [gRPC サービス定義](proto/osmia/v1)と[定義ファイル](defs)：RPC、SQL の型と関数、エラー理由、監視指標、CLI コマンド、フラグを英語で定める機械可読な正本です。

散文の設計文書は現在日本語で書かれています（[文書の言語](docs/README.ja.md#文書の言語)）。

## コントリビュート

OsmiaDB は、まだコードの貢献を受け付けていません。設計についての質問、ユースケースの相談、フィードバックは、[Discussion issue](https://github.com/osmiadb/osmia/issues/new?template=0-discussion.yml) で歓迎しています。開発用の issue と Milestone の規則は、[CONTRIBUTING.ja.md](CONTRIBUTING.ja.md) にあります。

## ライセンス

OsmiaDB は [Apache License 2.0](LICENSE) で提供しています。
