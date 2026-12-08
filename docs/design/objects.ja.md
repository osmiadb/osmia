# オブジェクトと名前空間

OsmiaDB では、名前空間の中に名目型（`TYPE`）、Table（通常テーブルおよび Append-Only テーブル）、Stream、Consumer、Schedule を配置する。名目型は ID やドメイン値の型安全な語彙を与え、通常テーブルは「現在の状態（State）」を、Append-Only テーブルは「過去に起きた事実（Fact）」を、Stream は「非同期に処理する動作・通知（Action）」を保持し、Consumer は Stream からイベントを受け取り、Schedule は決まった時刻に Stream へイベントを発行する。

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
CREATE STREAM billing.domain_events ( ... );
```

## 名前空間とテナント

* 名前空間（`SCHEMA`）は、名目型、テーブル、Stream、Consumer、Schedule を業務領域ごと（`billing` など）に整理するための単位である。データの隔離には使わない。
* 顧客や組織ごとにデータを隔離する単位は、名前空間とは直交する「テナント」である。テナントを宣言したテーブルの行と、テナント ID を持つイベントは、名前空間をまたいで同じテナントに属する（[テナント](tenants.ja.md)）。
* どのテナントにも属さない行とイベントを、テナントなしのデータと呼ぶ。

## Table と Stream

Table（通常テーブル・Append-Only テーブル）と Stream は、データの性質に応じて次の 3 つの役割を分担する。

| 観点 | 通常テーブル（状態 / State） | Append-Only テーブル（事実 / Fact） | Stream（動作・通知 / Action） |
| --- | --- | --- | --- |
| **役割** | 業務の現在状態（正規化スキーマ） | 過去に起きた確定事実・履歴・Wide Events の長期保存と集計 | 状態遷移に伴う非同期ジョブ・外部連携・通知 |
| **定義** | `CREATE TABLE`（`PRIMARY KEY` 必須） | `CREATE APPEND ONLY TABLE`（`TIME INDEX` 必須） | `CREATE STREAM` / `CREATE CONSUMER` |
| **書き込み** | `INSERT` / `UPDATE` / `DELETE` | `INSERT` のみ（`UPDATE` / `DELETE` 不可） | `EMIT INTO <stream>`（存在しない Stream は `OBJECT_NOT_FOUND`）、`CANCEL` |
| **読み出し** | `SELECT`（`WHERE` 句 / 索引） | `SELECT`（時間範囲・列指向 `GROUP BY` 集計） | 配信は Consumer。調査や、テーブルとの読み合わせには `SELECT ... FROM <stream>` |
| **スキーマ方針** | 厳格な型付き列・制約 | 厳格な型付き列・`CHECK` 制約（列指向圧縮） | ペイロードは不透明なバイト列（スキーマ検証はアプリ責務） |
| **寿命・回収** | 業務が続く限り（行と列の `TTL` でバックグラウンド自動削除・消去も可能） | 中長期（`TTL` で時間パーティション単位の自動削除） | 処理完了または短い期間で回収 |
| **テナント隔離** | `TENANT KEY (<列>)` で宣言する（共有マスタは `SHARED` で宣言する） | `TENANT KEY (<列>)` で宣言する | 各イベントが属性としてテナント ID を持つ |
| **仕様** | [テーブル](tables.ja.md) | [Append-Only テーブル](tables.ja.md#append-only-テーブル)、[列指向ストレージ](columnar-storage.ja.md) | [Stream](streams.ja.md)、[Consumer](consumers.ja.md) |

同一テナントの通常テーブル・Append-Only テーブル・Stream はすべて同じ Data Shard に配置され、1 つのトランザクションで原子的に更新・追記・`EMIT` できる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。イベントは、業務の意図として、状態を更新するトランザクションの中で明示的に `EMIT` する。Table への書き込みを自動でイベントに変換する仕組み（CDC やトリガー）は持たない。DB が自分でイベントを出すのは、Schedule の自動発火（[Schedule](schedules.ja.md)）と、イベントの DLQ 移行に伴うシステムイベント（[DLQ 移行イベント](consumers.ja.md#dlq-移行イベント)）だけである。

## Stream と Consumer

Stream はイベントを保持する不変のログであり、Consumer はそこからイベントを受け取って処理する窓口である。

* **Stream：** `EMIT` されたイベントを保持する。期間と容量の範囲で保持する `LIMITS`（1 対多の配信向け）と、消費されたら破棄する `WORKQUEUE`（1 対 1 のジョブ実行向け）の 2 つの保持方式を持つ（[Stream](streams.ja.md)）。
* **Consumer：** 1 つの Stream に結び付き、配信位置・処理中の状態・再配信を管理する。1 つの Stream に複数の Consumer を作れる。`LIMITS` では各 Consumer が独立してイベントを受け取り、`WORKQUEUE` ではフィルタが重ならないように役割を分ける（[Consumer](consumers.ja.md)）。
* **ワーカー：** アプリのプロセスが gRPC の `Consume` で Consumer に接続したものである。1 つの Consumer に複数のワーカーをつなぐと、配信を分け合って並行に処理する。
* **Schedule：** 1 つの Stream に結び付き、cron 式が表す時刻ごとにテナントなしのイベントを 1 件発行する（[Schedule](schedules.ja.md)）。
* **DLQ（Dead Letter Queue）：** Consumer ごとに自動で用意される退避先である。再配信・先送りの上限を超えたイベントや `TERM` されたイベントが移される。予約 `TYPE` を購読する Consumer を同じ Stream に置けば、移行と同じ確定エントリで補償用のシステムイベントを受け取れる（[DLQ 移行イベント](consumers.ja.md#dlq-移行イベント)）。

イベントは、`EMIT` で Stream に入り、Consumer からワーカーへ配信され、`ACK` で完了するか、再配信・先送り（`NAK`、`DEFER`、または期限切れ）や `TERM` を経て DLQ へ移ることで、処理を終える。

## 名前の一意性

オブジェクトの名前は、次の範囲で一意とする。名前に使える文字と長さの規則は、[名前の規則](limits.ja.md#名前の規則)にある。

| オブジェクト | 一意性の範囲 |
| --- | --- |
| 名目型（`CREATE TYPE`）、テーブル、Stream、Consumer、Schedule | 名前空間の中で一意。種類が違っても、同じ名前は使えない。名目型には組み込みの型の名前（[`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の型名および `Nullable`。大文字と小文字を区別しない）も使えない（`INVALID_REQUEST`） |
| 列、リンク、制約 | 列とリンクはテーブルの中で同じ範囲で一意。制約もテーブルの中で一意（単一列の索引は独立した名前を持たず、対象の列で一意に決まる） |
| ロール、トークン、トークンの発行元 | インスタンスの中で一意。名前空間には属さない |

* `CREATE TABLE` に同じ名前の列やリンクを 2 つ書いた場合は、エラー（`OBJECT_ALREADY_EXISTS`、`objectType` は `column` または `link`）とする。同じ名前のオブジェクトがすでにあるという点で、テーブルや制約の名前の重複と同じだからである。列とリンクの名前を同じ範囲で一意にするのは、`t.<名前>` が列（`Struct` を含む）とリンクのどちらを指すか曖昧にならないようにするためである。
* Consumer と Schedule は、対象の Stream とは別の名前空間に置ける。その場合も、それぞれの名前は、自分が置かれた名前空間の中で一意であればよい。
