# オブジェクトと名前空間

OsmiaDB では、名前空間の中に名目型（`TYPE`、テナント型を含む）、Table、Stream、Queue、Consumer、Schedule を配置する。名目型は ID やドメイン値の型安全な語彙を与え、Table は「業務の状態と記録」（現在の状態、完了履歴、監査ログ、利用明細を含む）を、Stream は「起きた出来事の 1 対多配信ストリーム」を、Queue は「一度だけ実行すべき仕事の 1 対 1 競合ワークキュー」を保持し、Consumer は Stream からイベントを独立に購読し、Schedule は決まった時刻ごとに自分自身へティックを積んでワーカーに 1 対 1 で配信する。

## インスタンスと名前空間

* インスタンスそのものを一つのデータベースとみなす。複数のデータベースを持つ仕組みは設けない。分離したい場合はインスタンスを分ける。
* オブジェクトの名前をまとめる単位として、名前空間（`SCHEMA`）を提供する。
* 既定の名前空間の名前は `public` とする。名前空間を書かずにオブジェクトを指定した場合は、常に `public` を指す。接続ごとに検索パスを切り替える仕組み（`search_path` など）は持たない。
* システムビュー用の読み取り専用の名前空間として `system` を予約する（[システムビュー](system-views.ja.md)）。
* `public` と `system` は削除できない（[削除](schema-changes.ja.md#削除)）。
* 名前空間はトランザクションの境界ではない。権限があれば、名前空間をまたぐトランザクションを実行できる。

```sql
CREATE SCHEMA [IF NOT EXISTS] <名前空間>;
```

```sql
CREATE SCHEMA billing;
```

```sql
CREATE TABLE billing.invoices ( ... );
CREATE STREAM billing.invoice_paid ( ... );
CREATE QUEUE billing.payment_retries ( ... );
```

## 名前空間とテナント

* 名前空間（`SCHEMA`）は、名目型、テーブル、Stream、Queue、Consumer、Schedule を業務領域やサービス境界ごと（`account`、`shop`、`billing` など）に整理するための単位である。データの物理的な分割には使わない。
* 顧客、店舗、組織などごとにデータを分割・隔離する単位は、名前空間とは直交する「テナント」である。テナントは[テナント型](types.ja.md#テナント型)とテナント ID の組 `(<名前空間>.<型名>, <ID>)` で識別され、後置句で同じテナント型を `TENANT KEY (<列>)` に宣言したテーブルの行と Stream・Queue のイベントは、名前空間をまたいで同じテナント（同じ Tenant Shard）に属する（[テナント](tenants.ja.md)）。1 つの名前空間の中に、異なるテナント型のテーブル・Stream・Queue を共存させることもできる。
* `TENANT KEY` を宣言しないテーブルの行と Stream・Queue のイベント、および Schedule のティックを、テナントなしのデータと呼ぶ（Global Shard に属する）。

## Table・Stream・Queue・Schedule

同期データ層（Table）と非同期・時間駆動層（Stream・Queue・Schedule）は、データの性質に応じて次の役割を分担する。非同期・時間駆動層は、「何が起動するか（イベント・時刻）」と「誰が受け取るか（1 対多・1 対 1）」の 2 つの軸で分かれる。

| 観点 | Table（業務の状態と記録） | Stream（出来事の配信） | Queue（依頼する仕事） | Schedule（定期実行） |
| --- | --- | --- | --- | --- |
| **役割** | 現在の業務状態、進行中から完了へ遷移するジョブ、完了履歴、監査ログ、利用明細のすべて | 起きた出来事の 1 対多不変配信ストリーム（発行と購読の分離） | 単発・遅延の仕事を 1 回実行させる 1 対 1 の競合キュー | 外部 API のポーリングやカレンダー基準の定時バッチを 1 対 1 で実行させる定期実行の単位 |
| **定義** | `CREATE TABLE`（`PRIMARY KEY` 必須） | `CREATE STREAM` ＋ `CREATE CONSUMER`（`0` 個以上） | `CREATE QUEUE`（単一消費状態・DLQ を一体内包） | `CREATE SCHEDULE`（cron 発火器・単一消費状態・DLQ を一体内包） |
| **書き込み・起動** | `INSERT` / `UPDATE` / `DELETE` | `EMIT [ASYNC] INTO <stream>`、`CANCEL` | `EMIT [ASYNC] INTO <queue>`（`VISIBLE AT / AFTER` を含む）、`CANCEL` | cron による自動発火、`TRIGGER SCHEDULE`（`EMIT` は書けない） |
| **読み出し・消費** | `SELECT`（主キー・単一列ビットマップ索引・列投影による範囲集計）、`Watch` | 配信は Consumer。履歴参照は `SELECT ... FROM <stream>`、購読別の未決着調査は `unsettled_events(<consumer>)` | 配信は Queue 自身。未決着調査は `unsettled_events(<queue>)` | 配信は Schedule 自身。未決着調査は `unsettled_events(<schedule>)` |
| **寿命・回収** | 業務が続く限り（行の `TTL` も可） | 消費状態とは無関係に `max_age`・`max_bytes`・`on_full` で回収 | `ACK` または DLQ 隔離の時点で本体から即時破棄 | `ACK` または DLQ 隔離の時点で本体から即時破棄 |
| **スコープ** | 後置 `TENANT KEY (<列>)`・`SHARED`・省略（`GLOBAL`） | 後置 `TENANT KEY (<列>)`・省略（`GLOBAL`） | 後置 `TENANT KEY (<列>)`・省略（`GLOBAL`） | 常に `GLOBAL`（Global Shard） |
| **仕様** | [テーブル](tables.ja.md)、[列指向ストレージ](columnar-storage.ja.md) | [Stream](streams.ja.md)、[Consumer](consumers.ja.md) | [Queue](queues.ja.md) | [Schedule](schedules.ja.md) |

* 追記中心の履歴・監査ログ・利用明細のための別種のオブジェクトは持たない。数千万行に育つ履歴も、主キー・[`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)（旧 `LINK` は Milestone 58 で廃止）・`UPDATE`・`DELETE`・生成列・オンライン索引追加を備えた同じ Table に入れる（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。大きく育ったテーブルの範囲集計を速くする列指向の投影は、DB がテーブルの内部で自動で保つ（[列指向ストレージ](columnar-storage.ja.md)）。物理的な都合を表す構文（時間キーや物理ヒント）は SQL に持ち込まない（[外から説明でき、内部を漏らさない](../principles.ja.md#外から説明でき内部を漏らさない)）。

同じテナント（同じテナント型かつ同じテナント ID）のテーブル・Stream・Queue はすべて同じ Tenant Shard に配置され、1 つのトランザクションで原子的に更新・`EMIT`・決着できる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。同様に、テナントなしのテーブル（`SHARED` を含む）・グローバル Stream・グローバル Queue・Schedule はすべて単一の Global Shard に配置され、1 つのグローバルトランザクションで原子的に扱える。異なるパーティション間のイベント連携には、送信元シャードの Outbox を経由する非同期発行 [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) を使う。

イベントは、業務の意図として、状態を更新するトランザクションの中で明示的に `EMIT` する。テーブルへの書き込みを自動でイベントに変換する仕組み（CDC やトリガー）は持たない。DB が自分でティックを出すのは、Schedule の自動発火だけである（[Schedule](schedules.ja.md)）。

## Stream・Consumer・Queue・Schedule

Stream と Queue を流れる単位はどちらも型付き**イベント**（共通の 8 個のシステム列＋定義列）であり、用途の独立性によって使い分ける。Schedule が積む単位は定義列を持たない**ティック**（同じ 8 個のシステム列＋ `_scheduled_at`・`_trigger`）である。

* **使い分けの指針：** 他のサービスや将来の別ワーカーも独立に購読しうる「業務上の状態変化・事実」（`invoice_paid`、`profile_changed` など）は最初から **Stream** で定義し、単一のワーカー群に閉じる「実行タスク・外部送信ジョブ・他テナント軸への更新指令」（`send_welcome_email`、`card_refresh` など）は **Queue** で定義する。時刻だけで起動する定期処理（`sync_exchange_rates`、`daily_report` など）は **Schedule** で定義する。
* **Stream：** `0` 個以上の型付き列、`CHECK` 制約、および非強制 `LINK` を持ち、消費状態とは無関係に `max_age`・`max_bytes`・`max_bytes_per_tenant`・`on_full` に従ってイベントを保持する（[Stream](streams.ja.md)）。
* **Consumer：** 1 つの Stream の全体に結び付く独立カーソル（`0` 個以上作成可）であり、すべての Consumer が初期位置 `START AT`、処理中状態、再配信、および専用 DLQ を持つ（[Consumer](consumers.ja.md)）。
* **Queue：** `0` 個以上の型付き列、`CHECK` 制約、および非強制 `LINK` に加え、単一の競合消費状態と専用 DLQ を 1 オブジェクト・1 名前で不可分に持つワークキューである（Consumer は持たず作成できない。`ACK` または DLQ 移行で本体から破棄する。[Queue](queues.ja.md)）。
* **Schedule：** cron 式が表す時刻ごとにティックを 1 件積む発火器と、Queue と同じ単一の競合消費状態と専用 DLQ を、Global Shard 上の 1 オブジェクト・1 名前で不可分に持つ（[Schedule](schedules.ja.md)）。前回の自動発火のティックが未決着の間は次の自動発火を積まず、定期処理が重なって走らない。
* **ワーカー：** アプリのプロセスが gRPC の `Consume` で Consumer、Queue、または Schedule に接続したものである。1 つの Consumer、Queue、または Schedule に複数のワーカーをつなぐと、配信を分け合って並行に処理する。
* **DLQ（Dead Letter Queue）：** Consumer ごと、Queue ごと、および Schedule ごとに自動で用意される毒イベントの隔離領域である。再配信・先送りの上限を超えたイベントや `TERM` されたイベントが元の型付き列のまま移され、順序キーと処理中枠の詰まりを解きつつ SQL（`dead_letters()`）での調査と `REDRIVE FROM dead_letters()` による再投入を可能にする（[DLQ](consumers.ja.md#dlq)）。

## `TABLE`・`EVENT`・`TASK` と `SCHEDULE` 値型

`EVENT` と `TASK` が使えるようになった後に新しく作るものには、この節のモデルを使う。Stream・Queue・Consumer・Schedule は移行の間だけ残り、[ロードマップ](../roadmap.ja.md)の Milestone 52 と 56 で撤去する。

新しい非同期・定期実行モデルでは、名前空間に置くデータ・処理オブジェクトを **[`TABLE`](tables.ja.md)**（現在の業務状態と長期保存する業務事実）、**[`EVENT`](events.ja.md)**（起きた出来事を即座に可視化する追記専用ログ）、**[`TASK`](tasks.ja.md)**（1 行が 1 つの仕事と結果を表す台帳・状態機械）の 3 種と名目型（`TYPE`）に整理し、繰り返し時刻の規則は独立オブジェクトではなく通常の列に格納できる組み込みの値型 **[`SCHEDULE`](types.ja.md#schedule)**（`cron(...)` / `every(...)`）で表す。

* `EVENT` と `TASK` はカタログ上で `TABLE` とは独立したオブジェクト種別を持ち、宣言した `TENANT KEY (<列>)` の Tenant Shard（省略時は Global Shard）の単一区画に配置される。
* `TASK` は直接の `INSERT INTO`、`ON EVENT` による背景の列写し、`ON TABLE ... SCHEDULE (<列>)` または Global の `ON SCHEDULE` による定期発火の 4 つの投入経路を 1 つの台帳モデルで扱い、進行中・失敗・補償・終結済みのすべてを通常の `SELECT ... FROM <task>` で参照できる。

## 名前の一意性

オブジェクトの名前は、次の範囲で一意とする。名前に使える文字と長さの規則は、[名前の規則](limits.ja.md#名前の規則)にある。

| オブジェクト | 一意性の範囲 |
| --- | --- |
| 名目型（`CREATE [TENANT] TYPE`）、テーブル、[`EVENT`](events.ja.md)、[`TASK`](tasks.ja.md)、Stream、Queue、Consumer、Schedule | 名前空間の中で一意。種類が違っても、同じ名前は使えない。名目型には組み込みの型の名前（[`SCHEDULE`](types.ja.md#schedule) を含む [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の型名および `Nullable`。大文字と小文字を区別しない）も使えない（`INVALID_REQUEST`） |
| 列、リンク（Milestone 58 で廃止）、制約（`PRIMARY KEY`・`UNIQUE`・`CHECK`・Milestone 57 の [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)） | 列とリンク（Milestone 58 で廃止）は各オブジェクトの中で同じ範囲で一意。制約の名前も各オブジェクト（テーブル・`EVENT`・`TASK`・Stream・Queue）の中で一意（単一列の索引は独立した名前を持たず、対象の列で一意に決まる） |
| ロール、トークン、トークン発行元 | インスタンスの中で一意。名前空間には属さない |

* `CREATE TABLE`、`CREATE EVENT`、`CREATE TASK`、`CREATE STREAM`、`CREATE QUEUE` に同じ名前の列（または廃止前のリンク）や同じ名前の制約（`FOREIGN KEY` を含む）を 2 つ書いた場合は、エラー（`OBJECT_ALREADY_EXISTS`、`objectType` は `"COLUMN"`、`"CONSTRAINT"`、または廃止前の `"LINK"`）とする。列とリンクの名前を同じ範囲で一意にするのは、`t.<名前>` が列（`Struct` を含む）とリンクのどちらを指すか曖昧にならないようにするためである。
* 名前空間内一意性により、`FROM <target>` の確定データ読み取り対象（テーブルまたは Stream）、`EMIT`・`CANCEL`・`scheduled_events()` の対象（Stream または Queue）、および `Consume`・決着・`unsettled_events()`・`dead_letters()` の対象（Consumer、Queue、または Schedule）は、オブジェクト種別キーワードなしに名前だけで一意に定まる。
* Consumer は、対象の Stream とは別の名前空間に置ける。その場合も、名前は、自分が置かれた名前空間の中で一意であればよい。
