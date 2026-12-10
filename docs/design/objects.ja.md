# オブジェクトと名前空間

OsmiaDB では、名前空間の中に名目型（`TYPE`、テナント型を含む）、Table（通常テーブルおよび Append-Only テーブル）、Stream、Consumer、Schedule を配置する。名目型は ID やドメイン値の型安全な語彙を与え、通常テーブルは「現在の状態（State）」を、Append-Only テーブルは「過去に起きた事実（Fact）」を、Stream は「非同期に処理する動作・通知（Action）」を保持し、Consumer は Stream からイベントを受け取り、Schedule は決まった時刻に Stream へイベントを発行する。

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
```

## 名前空間とテナント

* 名前空間（`SCHEMA`）は、名目型、テーブル、Stream、Consumer、Schedule を業務領域やサービス境界ごと（`account`、`shop`、`billing` など）に整理するための単位である。データの物理的な分割には使わない。
* 顧客、店舗、組織などごとにデータを分割・隔離する単位は、名前空間とは直交する「テナント」である。テナントは[テナント型](types.ja.md#テナント型)とテナント ID の組 `(<名前空間>.<型名>, <ID>)` で識別され、同じテナント型を `TENANT KEY (<列>)` に宣言したテーブルの行と Stream のイベントは、名前空間をまたいで同じテナント（同じ Data Shard）に属する（[テナント](tenants.ja.md)）。1 つの名前空間の中に、異なるテナント型のテーブルや Stream を共存させることもできる。
* `TENANT KEY` を宣言しないテーブルの行と Stream のイベントを、テナントなしのデータと呼ぶ（Shard 0 に属する）。

## Table と Stream

Table（通常テーブル・Append-Only テーブル）と Stream は、データの性質に応じて次の 3 つの役割を分担する。

| 観点 | 通常テーブル（状態 / State） | Append-Only テーブル（事実 / Fact） | Stream（動作・通知 / Action） |
| --- | --- | --- | --- |
| **役割** | 業務の現在状態（正規化スキーマ） | 過去に起きた確定事実・履歴・Wide Events の長期保存と集計 | 状態遷移に伴う非同期ジョブ・外部連携・通知 |
| **定義** | `CREATE TABLE`（`PRIMARY KEY` 必須） | `CREATE APPEND ONLY TABLE`（`TIME KEY` 必須、任意の `DEDUP KEY`・`SUBJECT KEY`） | `CREATE STREAM`（0 個以上の型付き列） / `CREATE CONSUMER` |
| **書き込み** | `INSERT` / `UPDATE` / `DELETE` | `INSERT`（`ON CONFLICT DO NOTHING` を含む）と `PURGE SUBJECT`（`UPDATE` / `DELETE` 不可） | `EMIT [ASYNC] INTO <stream>`（存在しない Stream は `OBJECT_NOT_FOUND`）、`CANCEL` |
| **読み出し** | `SELECT`（`WHERE` 句 / 索引） | `SELECT`（時間範囲・転置ビットマップ索引・列指向 `GROUP BY` / `FILL` / スケッチ集計） | 配信は Consumer。調査や、テーブルとの読み合わせには `SELECT ... FROM <stream>` |
| **スキーマ方針** | 厳格な型付き列・制約・`LINK` | 厳格な型付き列・`CHECK` 制約・パート内転置ビットマップ索引（列指向圧縮） | 厳格な型付き列・`CHECK` 制約（`0` 列も可） |
| **寿命・回収** | 業務が続く限り（行と列の `TTL` でバックグラウンド自動削除・消去も可能） | 中長期（`TTL` で UTC 暦日単位の自動削除、多日階層併合） | 処理完了または短い期間で回収 |
| **テナント隔離** | `TENANT KEY (<列>)` で宣言する（共有マスタは `SHARED` で宣言する） | `TENANT KEY (<列>)` で宣言する | `TENANT KEY (<列>)` で宣言する（宣言しない Stream は Shard 0 のグローバル Stream） |
| **仕様** | [テーブル](tables.ja.md) | [Append-Only テーブル](tables.ja.md#append-only-テーブル)、[列指向ストレージ](columnar-storage.ja.md) | [Stream](streams.ja.md)、[Consumer](consumers.ja.md) |

同じテナント（同じテナント型かつ同じテナント ID）の通常テーブル・Append-Only テーブル・Stream はすべて同じ Data Shard に配置され、1 つのトランザクションで原子的に更新・追記・`EMIT` できる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。異なるテナント（異なるテナント型または異なるテナント ID）や Shard 0 との間のイベント連携には、送信元シャードの Outbox を経由する非同期発行 [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) を使う。イベントは、業務の意図として、状態を更新するトランザクションの中で明示的に `EMIT` する。Table への書き込みを自動でイベントに変換する仕組み（CDC やトリガー）は持たない。DB が自分でイベントを出すのは、Schedule の自動発火（[Schedule](schedules.ja.md)）だけである。

## Stream と Consumer

Stream は 1 つの型付きスキーマを持つ不変のイベントログであり、Consumer はその Stream の全体を購読してイベントを受け取り処理する窓口である。

* **Stream：** `0` 個以上の型付き列と `CHECK` 制約を持ち、`EMIT` されたイベントを保持する。期間と容量の範囲で保持する `LIMITS`（1 対多の配信向け）と、消費されたら破棄する `WORKQUEUE`（1 対 1 のジョブ実行向け）の 2 つの保持方式を持つ（[Stream](streams.ja.md)）。
  * スキーマ、保持方針、権限（`GRANT EMIT`）、または `ORDERING KEY` による順序保証の単位が異なる出来事は、テーブルと同様に別の Stream として定義する。同じエンティティのライフサイクルのように同一の `ORDERING KEY` で厳密な直列処理が必要な複数の出来事は、状態識別用の列（`CHECK (kind IN (...))`）と共通列または `Nullable` / `Struct` 列を持つ 1 本の Stream にまとめる。
* **Consumer：** 1 つの Stream の全体に結び付き、配信位置・処理中の状態・再配信・専用 DLQ を管理する。`LIMITS` の Stream には `0` 個以上の Consumer を作成でき、各 Consumer が独立してすべてのイベントを受け取る。`WORKQUEUE` の Stream には最大 `1` 個の Consumer を作成できる（[Consumer](consumers.ja.md)）。
* **ワーカー：** アプリのプロセスが gRPC の `Consume` で Consumer に接続したものである。1 つの Consumer に複数のワーカーをつなぐと、配信を分け合って並行に処理する。
* **Schedule：** 1 つのグローバル Stream（`TENANT KEY` を宣言せず、全列が省略可能なもの）に結び付き、cron 式が表す時刻ごとにテナントなしのイベントを 1 件発行する（[Schedule](schedules.ja.md)）。
* **DLQ（Dead Letter Queue）：** Consumer ごとに自動で用意される毒イベントの隔離領域である。再配信・先送りの上限を超えたイベントや `TERM` されたイベントが元の型付き列のまま移され、順序キーと処理中枠の詰まりを解きつつ SQL（`dead_letters()`）での調査と `REDRIVE` による再投入を可能にする（[DLQ](consumers.ja.md#dlq)）。

イベントは、`EMIT` で Stream に入り、Consumer からワーカーへ配信され、`ACK` で完了するか、再配信・先送り（`NAK`、`DEFER`、または期限切れ）や `TERM` を経て DLQ へ隔離されることで、処理を終える。

## 名前の一意性

オブジェクトの名前は、次の範囲で一意とする。名前に使える文字と長さの規則は、[名前の規則](limits.ja.md#名前の規則)にある。

| オブジェクト | 一意性の範囲 |
| --- | --- |
| 名目型（`CREATE [TENANT] TYPE`）、テーブル、Stream、Consumer、Schedule | 名前空間の中で一意。種類が違っても、同じ名前は使えない。名目型には組み込みの型の名前（[`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の型名および `Nullable`。大文字と小文字を区別しない）も使えない（`INVALID_REQUEST`） |
| 列、リンク、制約 | 列とリンクはテーブルの中で同じ範囲で一意、Stream の列は Stream の中で一意。制約もテーブルまたは Stream の中で一意（単一列の索引は独立した名前を持たず、対象の列で一意に決まる） |
| ロール、トークン、トークンの発行元 | インスタンスの中で一意。名前空間には属さない |

* `CREATE TABLE`、`CREATE APPEND ONLY TABLE`、`CREATE STREAM` に同じ名前の列やリンクを 2 つ書いた場合は、エラー（`OBJECT_ALREADY_EXISTS`、`objectType` は `column` または `link`）とする。同じ名前のオブジェクトがすでにあるという点で、テーブルや制約の名前の重複と同じだからである。列とリンクの名前を同じ範囲で一意にするのは、`t.<名前>` が列（`Struct` を含む）とリンクのどちらを指すか曖昧にならないようにするためである。
* Consumer と Schedule は、対象の Stream とは別の名前空間に置ける。その場合も、それぞれの名前は、自分が置かれた名前空間の中で一意であればよい。
