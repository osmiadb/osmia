# Schedule

`Schedule` は、cron 式が表す時刻ごとに、指定したグローバル Stream またはグローバル Queue（`TENANT KEY` を宣言していない Stream または Queue）へテナントなしのイベントを 1 件発行するオブジェクトである。Stream・Queue・Consumer との関係と名前の一意性は[オブジェクトと名前空間](objects.ja.md)に、発行先の Stream と Queue は[Stream](streams.ja.md)および[Queue](queues.ja.md)に、DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE SCHEDULE`

```sql
CREATE SCHEDULE [IF NOT EXISTS] <schedule> ON <stream|queue> WITH (
  <項目> = <値>, ...
);
ALTER SCHEDULE <schedule> SET (<項目> = <値>, ...);
```

```sql
CREATE SCHEDULE billing.daily_report ON billing.daily_report_ticks WITH (
  cron      = '0 3 * * *',
  time_zone = 'Asia/Tokyo'
);

CREATE SCHEDULE billing.nightly_cleanup ON billing.nightly_cleanup_ticks WITH (
  cron      = '0 4 * * *',
  time_zone = 'Asia/Tokyo'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `cron` | 必須 | イベントを出す時刻を表す cron 式（[cron 式](#cron-式)） |
| `time_zone` | `'UTC'` | `cron` を解釈するタイムゾーン（IANA Time Zone Database の名前） |

* DB がするのは、イベントを出すことまでである。処理は、そのイベントを受け取るワーカーが行う（[データベース内での業務ロジックの実行](../non-goals.ja.md#データベース内での業務ロジックの実行)）。
* 出したイベントは、普通のイベントである。保持、配信、再配信、DLQ、`SEEK` は、利用者が `EMIT` したイベントと同じに働く。
* `cron` は必須である。書かなかった場合はエラー（`INVALID_REQUEST`）とする。どの項目にも `NULL` は書けない（`INVALID_VALUE`）。
* 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* Schedule は、発行先の Stream または Queue とは別の名前空間にも置ける（[名前の一意性](objects.ja.md#名前の一意性)）。
* `CREATE SCHEDULE` の時点で発行先の Stream または Queue が存在しない（またはテーブル・Consumer 等を指定した）場合は、エラー（`OBJECT_NOT_FOUND`）とする。
* **発行先 Stream / Queue の列と制約の条件：** Schedule は Global Shard 上で列の値を指定せずにテナントなしのイベントを発行するため、発行先の Stream または Queue は次の 4 つの条件をすべて満たさなければならない。`CREATE SCHEDULE` の時点で満たさない場合はエラー（`INVALID_REQUEST`）とし、1 つ以上の Schedule が紐付いている対象に対してこれらを破る `ALTER STREAM` または `ALTER QUEUE`（`ADD COLUMN`、`ALTER COLUMN { SET | DROP } DEFAULT`、`ALTER COLUMN DROP EXPRESSION`、`ALTER COLUMN SET DATA TYPE`、`ADD CHECK` を含む）を行う場合はエラー（`DEPENDENTS_EXIST`、`objectType = "SCHEDULE"`、`objectName = "<名前空間>.<schedule>"`）とする（[変更できるもの](schema-changes.ja.md#変更できるもの)）。これにより、自動発火の実行時に欠損・評価エラー・`CHECK` 違反が起きる状態を DDL の時点で構造的に防ぐ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  1. `TENANT KEY` を宣言していないグローバル Stream またはグローバル Queue である（`TENANT KEY` を宣言した対象には Schedule を作成できない）。
  2. すべての通常列が省略可能（`0` 列、またはすべての通常列が `Nullable` もしくは `DEFAULT` を持つ）である。
  3. 通常列の `DEFAULT` は、`NOW()`・`uuidv7()`・`uuidv4()` を使わない定数式であるか、または生成列（`AS (<式>) STORED`）からも `CHECK` 制約からも参照されない通常列における単独の `NOW()`・`uuidv7()`・`uuidv4()` 呼び出しに限る（`NOW() + ...` のような非定数複合式はオーバーフロー防止のため使えない）。
  4. 全列を省略した行（定数の `DEFAULT` と `NULL`、および単独の `NOW()` / `uuidv7()` / `uuidv4()` の代表値を入れた行）に対して DDL 実行時に試行評価を行ったとき、すべての生成列がエラーなく計算でき、どの `CHECK` 制約も `FALSE` にならず、符号化した列の大きさがイベントの上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）に収まる。
* `WITH (...)` の 2 項目（`cron` と `time_zone`）はどちらも `ALTER SCHEDULE <schedule> SET (...)` でオンライン変更でき、[`system.schedules`](system-views.ja.md#systemschedules) の設定列と 1 対 1 に一致する。発行先のオブジェクトは作成後に変更できない。変えたい場合は Schedule を作り直す。
* `CREATE SCHEDULE` には、Schedule を置く名前空間の `CREATE` 権限と、発行先 Stream または Queue の `EMIT` 権限が要る（[権限](security.ja.md#権限)）。

## 発行するイベントの中身

| 属性・列 | 値 |
| --- | --- |
| `_ordering_key` | 発行した Schedule の `<名前空間>.<名前>` |
| `_schedule` | 発行した Schedule の `<名前空間>.<名前>`（`Nullable(STRING)`） |
| `_scheduled_at` | 予定の時刻（`Nullable(TIMESTAMP)`。`TRIGGER SCHEDULE ... AT` では指定した時刻） |
| `_schedule_trigger` | 自動発火では `'cron'`、`TRIGGER SCHEDULE` では `'manual'`（`Nullable(STRING)`） |
| `_headers` | 空のマップ `MAP[]`（[ヘッダ](streams.ja.md#ヘッダ)） |
| `_caused_by` | 自動発火では空配列 `[]`、`TRIGGER SCHEDULE` では同じトランザクション内で決着した配信があればその重複のない `_event_id` の並び（[完了したイベントの記録と因果リンク](consumers.ja.md#完了したイベントの記録と因果リンク)） |
| 発行先の定義列 | 全列を省略した `EMIT` と同じ規則で各通常列の `DEFAULT`（なければ `NULL`）と生成列を評価した値 |
| `_emitted_at`、`_visible_at` | イベントを出した時刻 |

* `_ordering_key` を `<名前空間>.<名前>` とすることで、同じ Schedule のイベント（自動発火と手動発火を含む）は 1 つの Consumer または Queue で同時に 2 件処理されず、同じ対象へ発行する別の Schedule のイベントとは互いに止め合わない（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)、[順序キーによる直列配信](consumers.ja.md#順序キーによる直列配信)）。
* `_schedule`、`_scheduled_at`、`_schedule_trigger` が非 `NULL` になるイベントは、Schedule が発行したイベント（自動発火および `TRIGGER SCHEDULE`）だけである。文字列マップ `_headers` ではなく型付きシステム列（[Stream を読む](streams.ja.md#stream-を読む)）として持つため、文字列パースなしにそのまま `TIMESTAMP` 演算や比較に使え、`_headers` の利用者領域も侵食しない。
* Schedule はグローバル Stream またはグローバル Queue（Global Shard）にだけ紐付き、特定のテナントに属さないイベントを発行する。DDL のスキーマ定義はどのテナントにも属さず、特定のテナント ID を埋め込まないためである（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。

## 出す規則

* Schedule の自動発火はテナントなしイベントであり、Global Shard が `schedule_state` と発行を担う（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。
* DB は、Schedule ごとに、最後に数えた予定の時刻を持つ。
* それより後の予定の時刻を過ぎたら、イベントを 1 件出し、最後に数えた予定の時刻を進める。この 2 つは、同時に確定する。
* 保証するのは、「予定の時刻より前には出さない」ことと、「1 つの予定の時刻につき、自動発火は多くても 1 件である」ことである。予定の時刻ちょうどに出すことは、保証しない。
* 過ぎた予定の時刻が複数ある場合は、最新の 1 回だけを出す。残りは、出さなかった回として数える。サーバーが止まっていた場合も、仮想時計（[開発とテスト](operations.ja.md#開発とテスト)）を進めた場合も、同じである。
* イベントを書けない間は、出さずに待つ。書けないのは、発行先の Stream（`on_full = 'REJECT'`、または `'DROP_OLDEST'` で保護対象の未可視イベントだけで `max_size` に達しているとき）または発行先の Queue が `max_size` に達している場合（`blocked_reason = 'BUFFER_FULL'`）と、ディスクの空きが足りない場合（`blocked_reason = 'DISK_FULL'`。[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）である。書けるようになったら、上の規則で出す。
* `'DROP_OLDEST'` の Stream では、`EMIT` と同じく、削除できる古い可視イベントがあればそれを削除して出す。
* 前のイベントが未処理であっても、出す。
* `CREATE SCHEDULE` の時点、または `ALTER SCHEDULE` で `cron` もしくは `time_zone` を変更した時点では、その変更までに有効期間中で出せずに待っていた予定の時刻があれば出さなかった回（`skipped_count`）に数えて確定したうえで、そのコミット時刻より後の、最初の予定の時刻から出す。
* 一時停止中（[一時停止](#一時停止)、および [`PAUSE BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製) 中）は自動発火せず、停止へ切り替わる前の有効期間中に過ぎてまだ出せていなかった予定の時刻をすべて出さなかった回（`skipped_count`）に清算したうえで、停止している間に過ぎた予定の時刻は出さなかった回に数えない（`CR-3`）。
* リーダーが替わっても、同じ予定の時刻のイベントが 2 件出ることはない。
* 予定の時刻を過ぎたかどうかは、リーダーの時刻で決める（[トランザクションの時刻](transactions.ja.md#トランザクションの時刻)）。OS の時計が誤って進んだ場合は、イベントが早く出る。時計が戻っても、リーダーの時刻は戻らない。そのため、同じ予定の時刻のイベントが 2 件出ることはなく、時計がリーダーの時刻に追いつくまで、次のイベントは出ない。
* バックアップから復元した DB でも、同じ規則で出す。
* 次回の予定の時刻、待っている理由、出さなかった回数、一時停止の状態は、[`system.schedule_stats`](system-views.ja.md#systemschedule_stats) で見られる。

## 手動発火（`TRIGGER SCHEDULE`）

```sql
TRIGGER SCHEDULE <schedule> [AT <式>] [RETURNING <列>, ...];
```

```sql
TRIGGER SCHEDULE billing.daily_report;
TRIGGER SCHEDULE billing.daily_report AT TIMESTAMP '2026-03-31 18:00:00Z';
```

指定した Schedule の定義（発行先 Stream または Queue）で、テナントなしのイベントを 1 件すぐに発行する。開発中の通常 DB での動作確認、デプロイ直後の疎通確認、および停止や満杯で出さなかった回の補完に使う。

* `TRIGGER SCHEDULE` はイベント操作（DML）の文であり、テナントを指定しない Global Shard のトランザクション（`ExecuteTx` および `Transaction`）で送る（[文の送り方](sql.ja.md#文の送り方)）。他の Global Shard の操作と同じトランザクションに含められ、冪等キーによる二重発火防止も働く。テナントを指定したトランザクションには書けない（`INVALID_REQUEST`）。
* `AT <式>` は、イベントの `_scheduled_at` システム列に入れる `TIMESTAMP` の式を指定する。省略した場合は、そのトランザクションのコミット時刻を使う。`NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。
* 発行するイベントの `_schedule_trigger` システム列は `'manual'` とする。
* `TRIGGER SCHEDULE` は、Schedule の自動発火の状態（最後に数えた予定の時刻、次回の予定の時刻、出さなかった回数）を変えない。
* 一時停止中（[一時停止](#一時停止)）の Schedule に対しても実行できる。
* 発行先の Stream（`on_full = 'REJECT'`）または Queue が満杯の場合は `BUFFER_FULL`、ディスクの空きが足りない場合は `DISK_FULL` で失敗する。`'DROP_OLDEST'` の Stream では、`EMIT` と同じく古いイベントを削除して出す。
* `RETURNING` には、[Stream を読む](streams.ja.md#stream-を読む)のシステム列 11 列と発行先の定義列を書ける。`EMIT` と同じく、コミットのときに決まる `_seq`、`_emitted_at`、`_visible_at`、`_caused_by`（およびそれらを含む `RETURNING *`、また `AT` を省略したときの `_scheduled_at`）は対話型トランザクションの途中ステップ（`TransactionRequest.execute`）の `RETURNING` には書けない（`INVALID_REQUEST`。一括トランザクション `ExecuteTx` と `CommitTx.steps` では書ける。[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。件数は常に `1` を返す。
* 要る権限は、その Schedule の `TRIGGER` 権限である（[権限](security.ja.md#権限)）。

## 一時停止

```sql
{ PAUSE | RESUME } SCHEDULE <schedule>;
```

```sql
PAUSE SCHEDULE billing.daily_report;
RESUME SCHEDULE billing.daily_report;
```

Schedule の自動発火を、一時的に止める。メンテナンス中などに定期発火だけを止め、再開時に `cron` 式を書き直さずに済ませるために使う。

* これらの文は、運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。要る権限は、その Schedule の `PAUSE` 権限である（[権限](security.ja.md#権限)）。
* `PAUSE SCHEDULE` は Meta Shard で確定した後、Global Shard へ停止を通知してその時点までに有効期間中で過ぎていた未発火予定時刻の `skipped_count` 清算とカタログ適用を確認（応答しない場合は Schema Lease の満了を待つ）してから成功を返す。そのため、`PAUSE SCHEDULE` が成功を返した後、`RESUME SCHEDULE` まで、その Schedule は自動発火しない（`CR-4`）。
* 止めている間に過ぎた予定の時刻のイベントは出さず、`skipped_count` にも数えない。
* `RESUME SCHEDULE`（および [`RESUME BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製)）は、その再開のコミット時刻を再開起点時刻として Meta Shard のカタログに永続化し、Global Shard が `DISK_FULL` 中や再起動を挟んだ後でも、その再開起点時刻より後の最初の予定の時刻から出す（停止中に過ぎた予定時刻が再開後に誤発火することはない）。
* 止めている間も、`TRIGGER SCHEDULE` で手動発火できる。また、`ALTER SCHEDULE` や `DROP SCHEDULE` も実行できる。
* 止めた状態は、再起動、リーダーの交代、復元の後も変わらない。
* すでに止まっている Schedule への `PAUSE SCHEDULE` と、すでに動いている Schedule への `RESUME SCHEDULE` はエラーとせず、`paused_at` や再開の起点時刻を書き換えずに現在のカタログ版が Global Shard へ適用済みであることを確認してから `changed = false` で成功を返す（新たに状態を切り替えたときは `changed = true`。すでに動いている Schedule への `RESUME SCHEDULE` が再開の起点時刻を上書きしないため `CR-3` が保たれ、`PAUSE SCHEDULE` の再送でも成功を返した時点で `CR-4` が成り立つ）。
* 状態は、[`system.schedule_stats`](system-views.ja.md#systemschedule_stats) で見られる。

## cron 式

| 欄 | 範囲 |
| --- | --- |
| 分 | 0〜59 |
| 時 | 0〜23 |
| 日 | 1〜31 |
| 月 | 1〜12 |
| 曜日 | 0〜6（0 が日曜） |

* 5 つの欄を、この順に、空白で区切って書く。
* 欄には、`*`、数、範囲（`a-b`）、リスト（`a,b`）、間隔（`*/n`、`a-b/n`）を書ける。
* 日と曜日の両方を絞った式は、書けない。片方を `*` にする。同じ式が、実装によって違う日を表すためである。
* 秒と年の欄、月と曜日の名前、`@daily` などの別名、`?`、`L`、`W`、`#`、曜日の `7` は、持たない。
* 予定の時刻が 1 つもない式（2 月 30 日など）は、書けない。
* `time_zone` は、IANA Time Zone Database の名前で書く。規則は、バイナリに含めたものを使う（[組み込みのデータ](operations.ja.md#組み込みのデータ)）。
* 書けない式と、知らないタイムゾーンの名前は、エラー（`INVALID_VALUE`）とする。

### 夏時間

* 予定の時刻は、`time_zone` の現地の時刻で決める。
* 現地の時刻が存在しない場合は、時計が進んだ直後の瞬間を、予定の時刻とする。
* 現地の時刻が 2 回ある場合は、1 回目だけを、予定の時刻とする。
* 同じ瞬間に重なった予定の時刻は、1 つとして数える。
* そのため、毎日 1 回の式は、どの日もちょうど 1 回になる。1 時間以下の間隔の式は、時計が戻る日に 1 時間あく。そうした式は、UTC で書く。

## 使うときの指針

定期実行や時間駆動の処理は、性質に応じて次の 3 つを使い分ける。

| やりたいこと | 使う仕組み | 理由 |
| --- | --- | --- |
| 期限切れの履歴や行の削除、特定列の消去 | テーブルの行・列の `TTL`（[テーブル](tables.ja.md)）、または Trail の `WITH (max_age = ...)`（[Trail](trails.ja.md)） | ワーカーを立てずに DB 側で完結できる |
| 顧客・エンティティごとの繰り返し（契約更新日、顧客別の通知時刻など） | `EMIT ... VISIBLE AT` ＋ `NAMED` による自己再スケジュール（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)） | 処理の `ACK` と次回の予約を同一テナント・同一シャードの 1 トランザクションで原子的に確定できる。設定変更時は `scheduled_events()` の `_receipt` と `CANCEL` で取り消せる |
| システム全体の一斉定期実行（日次バッチ、全テナント走査など） | `SCHEDULE` | 外部のスケジューラや分散ロックを持たずに、HA リーダーから確実に 1 回発火できる |

* **テナントごとの一斉定期処理（2 段構成）：** `SCHEDULE` が出すイベントはグローバル Queue またはグローバル Stream（Global Shard）のイベントである。全テナント（または条件に合うテナント群）へ定期処理を行いたい場合は、そのイベントを受け取ったディスパッチャ・ワーカーが `CROSS TENANT EXCLUDING FENCED SELECT ...`（保守のため [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) 中のテナントをスキップする場合。遮断中テナントがあれば失敗させたい場合は `CROSS TENANT SELECT ...`）の `Query` で対象テナントを取得し、Global Shard のトランザクションから実処理用の `TENANT KEY` Queue（または Stream）へ [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) でまとめてイベントを発行したうえでスケジュールイベントを `ACK` する（対象件数が 1 トランザクションや送信 Outbox の上限を超える場合はバッチごとに `idempotency_key` を付けて分割発行する）。各テナントへの配送は Outbox により重複なく行われ、投入されたイベントはテナント間の公平な配信で並列に処理される。
* **Queue と Stream の使い分け：** 単一のワーカー群が 1 回実行する定期ジョブには `0` 列（または全列省略可能）のグローバル `Queue` を発行先に使うのが最も簡潔であり（Consumer の別途定義が不要で `ACK` 後に自動破棄される）、複数のワーカー種類へ同時に定期起床シグナルを配りたい場合にだけグローバル `Stream` ＋ 複数の `Consumer` を使う。複数の `SCHEDULE` を同じ Queue または Stream へ流してワーカー側で `_schedule` 列（配信メッセージの `schedule` フィールド）で見分けることもできる。
* **ワーカー停止中に溜まったイベントの扱い：** ワーカーが止まっていた間に出たイベントは発行先に残り、再開後に順で届く。古い予定を飛ばしたい処理は、ワーカー側で `_scheduled_at`（配信メッセージの `scheduled_at`）と現在時刻を比べて古すぎるイベントを即 `ACK` する。Stream の `max_age` を使う場合は処理中のイベントも期限で削除されるため、処理時間より長く設定する。
* **検証の使い分け：** 開発中の通常 DB でワーカーの動作を 1 回試すときや特定日付の補完を行うときは `TRIGGER SCHEDULE` を使う。cron 式の解釈、夏時間、`VISIBLE AFTER` の遅延、`ack_wait` の期限切れといった時間経過そのものを結合テストするときは、`--in-memory` と `TestService.AdvanceClock` を使う（[開発とテスト](operations.ja.md#開発とテスト)）。
