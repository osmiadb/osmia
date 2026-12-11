# オブジェクトと名前空間

OsmiaDB では、名前空間の中に名目型（`TYPE`、テナント型を含む）、Table（通常テーブルおよび Append-Only テーブル）、Stream、Queue、Consumer、Schedule を配置する。名目型は ID やドメイン値の型安全な語彙を与え、通常テーブルは「現在の状態（State）」を、Append-Only テーブルは「過去に起きた事実（Fact）」を、Stream は「起きた出来事の 1 対多配信ログ」を、Queue は「一度だけ実行すべき仕事の 1 対 1 競合ワークキュー」を保持し、Consumer は Stream からイベントを独立に購読し、Schedule は決まった時刻にグローバル Stream またはグローバル Queue へイベントを発行する。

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
* 顧客、店舗、組織などごとにデータを分割・隔離する単位は、名前空間とは直交する「テナント」である。テナントは[テナント型](types.ja.md#テナント型)とテナント ID の組 `(<名前空間>.<型名>, <ID>)` で識別され、後置句で同じテナント型を `TENANT KEY (<列>)` に宣言したテーブルの行と Stream・Queue のイベントは、名前空間をまたいで同じテナント（同じ Tenant Shard）に属する（[テナント](tenants.ja.md)）。1 つの名前空間の中に、異なるテナント型のテーブルや Stream・Queue を共存させることもできる。
* `TENANT KEY` を宣言しないテーブルの行と Stream・Queue のイベントを、テナントなしのデータと呼ぶ（Global Shard に属する）。

## Table・Stream・Queue

同期データ層（通常テーブル・Append-Only テーブル）と非同期イベント層（Stream・Queue）は、データの性質に応じて次の 4 つの役割を分担する。

| 観点 | 通常テーブル（状態 / State） | Append-Only テーブル（事実 / Fact） | Stream（出来事の配信 / Event Log） | Queue（実行すべき仕事 / Work Queue） |
| --- | --- | --- | --- | --- |
| **役割** | 業務の現在状態（正規化スキーマ） | 過去に起きた確定事実・履歴・Wide Events の長期保存と集計 | 起きた出来事の 1 対多不変配信ログ（発行と購読の分離） | 1 回実行すべきジョブ・コマンド・起床シグナルの競合キュー |
| **定義** | `CREATE TABLE`（`PRIMARY KEY` 必須） | `CREATE APPEND ONLY TABLE`（`TIME KEY` 必須） | `CREATE STREAM` ＋ `CREATE CONSUMER`（`0` 個以上） | `CREATE QUEUE`（単一消費状態・DLQ・完了記録を一体内包） |
| **書き込み** | `INSERT` / `UPDATE` / `DELETE` | `INSERT`（`ON CONFLICT DO NOTHING` を含む）と `PURGE SUBJECT` | `EMIT [ASYNC] INTO <stream>`、`CANCEL` | `EMIT [ASYNC] INTO <queue>`、`CANCEL` |
| **読み出し** | `SELECT`（`WHERE` 句 / 索引） | `SELECT`（時間範囲・転置ビットマップ索引・列指向集計） | 配信は Consumer。ログ参照は `SELECT ... FROM <stream>`、購読別の未決着調査は `Query` / 読み取り専用 `Transaction` の `SELECT ... FROM <consumer>` | 配信は Queue 自身。未決着調査は `Query` / 読み取り専用 `Transaction` の `SELECT ... FROM <queue>` |
| **寿命・回収** | 業務が続く限り（行と列の `TTL` も可） | 中長期（`WITH (max_age = ...)` で UTC 暦日単位の自動削除） | 消費状態とは無関係に `max_age`・`max_size`・`on_full` で回収 | `ACK` または DLQ 隔離の時点で本体から即時破棄 |
| **スコープ** | 後置 `TENANT KEY (<列>)`・`SHARED`・省略（`GLOBAL`） | 後置 `TENANT KEY (<列>)`・省略（`GLOBAL`） | 後置 `TENANT KEY (<列>)`・省略（`GLOBAL`） | 後置 `TENANT KEY (<列>)`・省略（`GLOBAL`） |
| **仕様** | [テーブル](tables.ja.md) | [Append-Only テーブル](tables.ja.md#append-only-テーブル)、[列指向ストレージ](columnar-storage.ja.md) | [Stream](streams.ja.md)、[Consumer](consumers.ja.md) | [Queue](queues.ja.md) |

同じテナント（同じテナント型かつ同じテナント ID）の通常テーブル・Append-Only テーブル・Stream・Queue はすべて同じ Tenant Shard に配置され、1 つのトランザクションで原子的に更新・追記・`EMIT`・決着できる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。同様に、テナントなしの通常テーブル（`SHARED` を含む）・Append-Only テーブル・グローバル Stream・グローバル Queue はすべて単一の Global Shard に配置され、1 つのグローバルトランザクションで原子的に扱える。異なるパーティション間のイベント連携には、送信元シャードの Outbox を経由する非同期発行 [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) を使う。イベントは、業務の意図として、状態を更新するトランザクションの中で明示的に `EMIT` する。Table への書き込みを自動でイベントに変換する仕組み（CDC やトリガー）は持たない。DB が自分でイベントを出すのは、Schedule の自動発火（[Schedule](schedules.ja.md)）だけである。

## Stream・Consumer・Queue・Schedule

Stream と Queue を流れる単位はどちらも型付き**イベント**（共通の 11 個のシステム列＋定義列）であり、用途の独立性によって使い分ける。

* **使い分けの指針：** 他のサービスや将来の別ワーカーも独立に購読しうる「業務上の状態変化・事実」（`invoice_paid`、`profile_changed` など）は最初から **Stream** で定義し、単一のワーカー群に閉じる「実行タスク・外部送信ジョブ・他テナント軸への更新指令・定期起床シグナル」（`send_welcome_email`、`card_refresh`、`daily_report_ticks` など）は **Queue** で定義する。
* **Stream：** `0` 個以上の型付き列、`CHECK` 制約、および非強制 `LINK` を持ち、消費状態とは無関係に `max_age`・`max_size`・`max_size_per_tenant`・`on_full` に従ってイベントを保持する（[Stream](streams.ja.md)）。
* **Consumer：** 1 つの Stream の全体に結び付く独立カーソル（`0` 個以上作成可）であり、すべての Consumer が初期位置 `START AT`、処理中状態、再配信、専用 DLQ、完了記録、および巻き戻し `SEEK CONSUMER` を持つ（[Consumer](consumers.ja.md)）。
* **Queue：** `0` 個以上の型付き列、`CHECK` 制約、および非強制 `LINK` に加え、単一の競合消費状態・専用 DLQ・完了記録を 1 オブジェクト・1 名前で不可分に持つワークキューである（Consumer は持たず作成できない。`ACK` または DLQ 移行で本体から破棄する。[Queue](queues.ja.md)）。
* **ワーカー：** アプリのプロセスが gRPC の `Consume` で Consumer または Queue に接続したものである。1 つの Consumer または 1 つの Queue に複数のワーカーをつなぐと、配信を分け合って並行に処理する。
* **Schedule：** 1 つのグローバル Stream またはグローバル Queue（`TENANT KEY` を宣言せず、全通常列が省略可能なもの）に結び付き、cron 式が表す時刻ごとにテナントなしのイベントを 1 件発行する（[Schedule](schedules.ja.md)）。
* **DLQ（Dead Letter Queue）：** Consumer ごと、および Queue ごとに自動で用意される毒イベントの隔離領域である。再配信・先送りの上限を超えたイベントや `TERM` されたイベントが元の型付き列のまま移され、順序キーと処理中枠の詰まりを解きつつ SQL（`dead_letters()`）での調査と `REDRIVE FROM dead_letters()` による再投入を可能にする（[DLQ](consumers.ja.md#dlq)）。

## 名前の一意性

オブジェクトの名前は、次の範囲で一意とする。名前に使える文字と長さの規則は、[名前の規則](limits.ja.md#名前の規則)にある。

| オブジェクト | 一意性の範囲 |
| --- | --- |
| 名目型（`CREATE [TENANT] TYPE`）、テーブル、Stream、Queue、Consumer、Schedule | 名前空間の中で一意。種類が違っても、同じ名前は使えない。名目型には組み込みの型の名前（[`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の型名および `Nullable`。大文字と小文字を区別しない）も使えない（`INVALID_REQUEST`） |
| 列、リンク、制約 | 列とリンクはテーブル・Stream・Queue の中で同じ範囲で一意。制約もテーブル・Stream・Queue の中で一意（単一列の索引は独立した名前を持たず、対象の列で一意に決まる） |
| ロール、トークン、トークン発行元 | インスタンスの中で一意。名前空間には属さない |

* `CREATE TABLE`、`CREATE APPEND ONLY TABLE`、`CREATE STREAM`、`CREATE QUEUE` に同じ名前の列やリンクを 2 つ書いた場合は、エラー（`OBJECT_ALREADY_EXISTS`、`objectType` は `"COLUMN"` または `"LINK"`）とする。同じ名前のオブジェクトがすでにあるという点で、テーブルや制約の名前の重複と同じだからである。列とリンクの名前を同じ範囲で一意にするのは、`t.<名前>` が列（`Struct` を含む）とリンクのどちらを指すか曖昧にならないようにするためである。
* 名前空間内一意性により、`FROM <target>` の読み取り対象（テーブル、Stream、Queue、または Consumer）、`EMIT`・`CANCEL`・`scheduled_events()` の対象（Stream または Queue）、および `Consume`・決着・`dead_letters()`・`completed_events()` の対象（Consumer または Queue）は、オブジェクト種別キーワードなしに名前だけで一意に定まる。
* Consumer と Schedule は、対象の Stream や Queue とは別の名前空間に置ける。その場合も、それぞれの名前は、自分が置かれた名前空間の中で一意であればよい。
