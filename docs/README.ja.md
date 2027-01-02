# OsmiaDB のドキュメント

[English](README.md) | 日本語

ここにある文書は、OsmiaDB の設計文書である。仕様を持ち、仕様を守る設計を説明する。

## 仕様

仕様とは、利用者と運用者が頼ってよいことである。仕様があるのは、それがないと、利用者と運用者が DB を使えないためである。

* 仕様の 1 つ 1 つの記述は、約束である。利用者は、約束に合わせてプログラムを書く。運用者は、約束に従って DB を動かす。
* 文書が述べていないことは、約束ではない。それは、今のコードの挙動にすぎず、変わりうる。プログラムは、それに頼ってはならない。
* 約束ではない挙動に利用者が頼りそうな場所では、文書は、それが約束ではないと述べる。
* DB が約束を守る方法だけを述べる文は、約束ではない。コードは、別の方法で約束を守ってよい。
* [内部アーキテクチャ](design/architecture.ja.md)と[ストレージエンジン](design/storage-engine.ja.md)は、節ごとに、規範か参考かを示す。参考の節は、今のコードの作り方の説明である。仕様には含まれず、コードは、参考の節と違ってよい。
* 内部アーキテクチャの規範の節は、内部の構造の規則を持つことがある。その規則に頼る利用者はいない。それでも、実装はそれを守らなければならず、変えるには、仕様の変更と同じ承認が要る。
* 文書は、まだ作っていない部分も含めて、設計の全体を述べる。どの Milestone がどの節を作るかは、[ロードマップ](roadmap.ja.md)にある。その Milestone が完了するまで、その節は計画である。計画とコードの違いは、食い違いではない。
* 一部の一覧と契約は、ここの文書ではなく [`defs/`](../defs)、[`proto/osmia/v1/`](../proto/osmia/v1)、[`proto/osmia/sdkcontract/v1/`](../proto/osmia/sdkcontract/v1)、および [`spec/sdk-contract/`](../spec/sdk-contract) の下の定義ファイルに置く。その一覧と契約は、定義ファイルが仕様である（[定義ファイルを正本にする一覧](roadmap.ja.md#定義ファイルを正本にする一覧)）。
* 仕様を書く人とエージェント、変える人とエージェントのための規則は、[AGENTS.md](../AGENTS.md)にある。

## 文書の言語

* 今は、設計文書を日本語だけで書く。日本語版は、`guarantees.ja.md` のように、拡張子の前に `.ja` を付けたファイルである。日本語版が正本である。
* [ロードマップ](roadmap.ja.md)の最後の Milestone で、各文書の英語版を、日本語版の隣に `guarantees.md` のような名前で作る。その後は、英語版を正本とし、日本語版はその訳として残す。訳し方と更新の仕方は、[AGENTS.md](../AGENTS.md) の規則に従う。
* [`defs/`](../defs)、[`proto/osmia/v1/`](../proto/osmia/v1)、[`proto/osmia/sdkcontract/v1/`](../proto/osmia/sdkcontract/v1)、および [`spec/sdk-contract/`](../spec/sdk-contract) の下の定義ファイルは、英語で書く。

## はじめに読む

| 文書 | 内容 |
| --- | --- |
| [保証](guarantees.ja.md) | OsmiaDB が約束する保証と、アプリとの責任の境界 |
| [設計原則](principles.ja.md) | 仕様や変更を判断するときの原則 |
| [目指さないもの](non-goals.ja.md) | 意図的にスコープの外に置く領域 |

## 設計

| 文書 | 内容 |
| --- | --- |
| [オブジェクトと名前空間](design/objects.ja.md) | インスタンス、名前空間とテナント、名目型・`TABLE`・`EVENT`・`TASK`・`SCHEDULE` 値型・Stream・Queue・Consumer・Schedule、DB が自分で出すイベント、名前の一意性 |
| [テーブル](design/tables.ja.md) | `CREATE TABLE`、後置 `TENANT KEY` と `SHARED` スコープ、主キー、制約（`FOREIGN KEY ... REFERENCES` を含む）、テーブルの間のリンク（`LINK ... [ENFORCED]`）、索引、生成列、自動採番、行の `TTL`（関連する行を読む期限を含む）、親と大量の子の削除、テーブルのデータを消す操作 |
| [EVENT](design/events.ja.md) | `CREATE EVENT`、`ALTER EVENT`、即時可視の追記専用ログ、`EMIT INTO ... VALUES` と `EMIT INTO ... <クエリ>`、5 つのシステム列、`FROM <event>` の範囲読み取り、保持期間と容量上限 |
| [TASK](design/tasks.ja.md) | `CREATE TASK`、仕事の台帳と状態機械、補償と初回配信時の控え、`CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK`、`ON EVENT` と `ON SCHEDULE` / `ON TABLE ... SCHEDULE`、3 つの容量枠、3 層 KV の競合規則、`receipt` と `guards`、`Pull` / `Consume` / `Renew`、遮断と消去、シャードを跨ぐ仕事の設計パターン |
| [Stream](design/streams.ja.md) | `CREATE STREAM`、`ALTER STREAM`、イベントの構造、`EMIT` と `EMIT ASYNC INTO`、時刻指定イベント、`CANCEL`、Stream を読む |
| [Queue](design/queues.ja.md) | `CREATE QUEUE`、`ALTER QUEUE`、1 オブジェクト完結の競合ワークキュー、未決着タスクの読み取り（`unsettled_events(<queue>)`）、一時停止、Queue から Stream への移行 |
| [Consumer](design/consumers.ja.md) | `CREATE CONSUMER`（`START AT`）、イベントの状態と `receipt`、配信と順序、`ACK` / `NAK` / `DEFER` / `TERM`、未決着イベントの読み取り（`unsettled_events(<consumer>)`）、DLQ、再投入と削除、因果リンク（`_caused_by`）、一時停止 |
| [Schedule](design/schedules.ja.md) | `CREATE SCHEDULE`、ティックの中身、ティックの受け取りと決着、自動発火の規則（前回のティックの実行中は飛ばすことを含む）、`TRIGGER SCHEDULE`、一時停止、cron 式、使い分けの指針 |
| [型](design/types.ja.md) | 型の体系、`NULL`、リテラル、`CAST`、各型の規則（`SCHEDULE` 値型・cron 式・夏時間を含む）、名目型（`CREATE TYPE`）とテナント型（`CREATE TENANT TYPE`） |
| [式と関数](design/expressions.ja.md) | 演算子、候補キー参照関数（`@<table><key>`）、インライン `Func` パイプライン（`\|>`）とラムダ（`{(...) -> ...}`）、リンクをたどる式と複数項目射影、条件式、入れ子の結果、パラメータと型推論、評価の順、組み込みのスカラー関数・集計関数・テーブル値関数 |
| [SQL](design/sql.ja.md) | 構文の記法、字句規則、SQL 文の一覧（独自拡張を含む）と送り方、SQL のスコープ、名前付きパラメータ・`FROM ... LET`・`OPTIONAL`・`ORDER BY SWITCH` を含む実行規則、`EXPLAIN`、文の結果と `assert`、upsert |
| [トランザクション](design/transactions.ja.md) | Serializable、一括と対話型（読み取り専用スナップショットを含む）、競合、結果、時刻、シャードを跨ぐ順序（`stamp` と `after_stamp`）、冪等キー |
| [テナント](design/tenants.ja.md) | テナント型・`TENANT KEY` とテナント ID、複数のテナント軸の設計パターン、テナントなしのデータ、トランザクションおよび認証情報との関係、`TRUNCATE`・`PURGE`・`FENCE` |
| [スキーマの変更](design/schema-changes.ja.md) | DDL とトランザクション、オンラインの変更、列の値の変換、削除 |
| [ジョブ](design/jobs.ja.md) | ジョブの種類、登録、バックグラウンドの `UPDATE`、`DELETE`、`INSERT ... SELECT`、状態と操作 |
| [マイグレーション](design/migrations.ja.md) | スキーマの宣言、マイグレーションのファイル、差分の規則、`osmia migrate`、`osmia schema inspect` |
| [API](design/api.ja.md) | gRPC の設計方針とサービス定義、`Watch` とウォーターマーク、ページング、`tag`、型の Protobuf 表現、エラー |
| [公式 SDK の契約](design/sdk.ja.md) | 接続と認証、自動やり直し、トランザクションと `Watch` の API、Consumer ランタイム、型付きコード生成、テスト支援 |
| [認証と権限](design/security.ja.md) | トークンと JWT、権限、組み込みのロール、システムビューの閲覧範囲、監査 |
| [運用](design/operations.ja.md) | 起動と設定、エンドポイント、監視指標、ログ、ディスク、バックアップ、消したデータが残る時間、アップグレード、テスト |
| [CLI](design/cli.ja.md) | サブコマンド一覧、共通オプションと環境変数、`osmia sql`、`osmia ui`、`osmia export` と `osmia import`、`osmia clone`、`osmia ready`、`osmia fmt`・`osmia lint`・`osmia query check`・`osmia auth`、安全規則 |
| [システムビュー](design/system-views.ja.md) | `system` 名前空間の読み取り専用ビュー、`KILL QUERY` と `KILL WATCH`、文の統計、テナントの統計、ノードの指標の履歴 |
| [高可用性構成](design/high-availability.ja.md) | Tenant-Sharded Multi-Raft、シャードとテナント配置、耐えられる障害、クライアント接続、フォロワー読み取り、シャード移動と分割、復旧 |
| [上限と名前の規則](design/limits.ja.md) | 大きさと時間の上限、エラーコード、設定値の範囲、型の上限、名前に使える文字 |
| [エラーとログ](design/errors-and-logs.ja.md) | 伝える手段、失敗の分け方、プロセスを止める場合と復旧、エラーの規則、ログの行と `event` の一覧、監査、書かないもの |
| [内部アーキテクチャ](design/architecture.ja.md) | 責務とその境界、ストレージ、配信のスケジューラ、スナップショット、不変条件 |
| [ストレージエンジン](design/storage-engine.ja.md) | KV Store のファイル、クラッシュの後の状態、ステップ、範囲の削除、大きな値、失敗の扱い、上限、監視指標 |
| [列指向ストレージ](design/columnar-storage.ja.md) | 大きなテーブルの内部の列指向の投影（Columnar Store の `.cpart` ファイル）、投影の対象、読み取りの一貫性、構造、圧縮と ZoneMap、消したデータの物理回収、失敗の扱い、OLTP キャッシュとの隔離、上限、監視指標 |

## 計画

| 文書 | 内容 |
| --- | --- |
| [ロードマップ](roadmap.ja.md) | 実装の順番、Milestone の完了の条件、検証の手段 |

## 読み手ごとの読む順

* **OsmiaDB を使う立場で知りたい人:** 保証 → オブジェクトと名前空間 → テーブル → EVENT → TASK → Stream → Queue → Consumer → Schedule → 型 → トランザクション → テナント
* **運用する立場で知りたい人:** 保証 → 運用 → システムビュー → 高可用性構成 → 認証と権限 → 上限と名前の規則
* **実装する人:** 保証 → 設計原則 → 内部アーキテクチャ → 各設計文書
