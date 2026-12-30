# Schedule

`Schedule` は、外部 API の定期ポーリングや、カレンダーの時刻を基準にした定時バッチ（毎朝 9 時のレポート、月初の利用枠の付与など）を実行させるためのオブジェクトである。cron 式が表す時刻ごとに**ティック**を 1 件積む発火器と、[Queue](queues.ja.md) と同じ単一の競合消費状態（待機・配信中・再配信待ち・先送り待ち）・専用 DLQ・完了記録を、Global Shard 上の 1 つのオブジェクト・1 つの名前で一体として持つ。ワーカーは Schedule に直接つないでティックを受け取り、`ACK` で完了させる。

Stream・Queue・Consumer との関係と名前の一意性は[オブジェクトと名前空間](objects.ja.md)に、配信状態・`receipt`・決着・DLQ・完了記録は[Consumer](consumers.ja.md)に、DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)にある。

## `CREATE SCHEDULE`

```sql
CREATE SCHEDULE [IF NOT EXISTS] <schedule> WITH (
  cron = '<cron式>',
  <項目> = <値>, ...
);
ALTER SCHEDULE <schedule> SET (<項目> = <値>, ...);
DROP SCHEDULE [IF EXISTS] <schedule>;
```

```sql
CREATE SCHEDULE billing.daily_report WITH (
  cron      = '0 9 * * *',
  time_zone = 'Asia/Tokyo'
);

CREATE SCHEDULE sync_exchange_rates WITH (
  cron     = '0 * * * *',
  ack_wait = '2 minutes'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `cron` | 必須 | ティックを積む時刻を表す cron 式（[cron 式](#cron-式)） |
| `time_zone` | `'UTC'` | `cron` を解釈するタイムゾーン（IANA Time Zone Database の名前） |
| `max_size` | `'64 MiB'` | 未決着のティック（待機・配信中・再配信待ち・先送り待ち）の容量の上限 |
| `max_inflight` | `1` | 同時に配信中にできるティックの数（`1`〜`10,000`）。既定値 `1` により、同じ定期処理が重なって走らない |
| `ack_wait` | `'5 minutes'` | 配信してから決着を待つ時間。過ぎたら `receipt` を失効させ、指数バックオフ付きで再配信する |
| `max_deliver` | `5` | 先送り後の再配信を除いた配信の最大回数。この回数以上に達し、最後の配信が `NAK` か期限切れで終わったら DLQ へ移す |
| `max_defer` | `100` | `DEFER` で先送りできる最大回数 |
| `retry_delay_min` | `'5 seconds'` | 遅延未指定の `NAK` または `ack_wait` 期限切れの後、最初に再配信するまでの待ち時間 |
| `retry_delay_max` | `'5 minutes'` | 遅延未指定の `NAK` または `ack_wait` 期限切れの後の待ち時間の上限 |
| `dead_letter_max_age` | `NULL`（上限なし） | DLQ に移したティックを保持する期間 |
| `dead_letter_max_size` | `NULL`（上限なし） | DLQ に保持する容量の上限。超えたら古いティックから削除する |
| `completed_max_age` | `'7 days'` | [`completed_events(<schedule>)`](consumers.ja.md#完了したイベントの記録と因果リンク) に完了・隔離の記録を保持する期間。`'0 seconds'` で無効化できる |
| `completed_max_size` | `'64 MiB'` | `completed_events(<schedule>)` に保持する完了記録の容量の上限。超えたら古い記録から削除する |

* DB がするのは、ティックを積んで配信することまでである。処理は、ティックを受け取るワーカーが行う（[データベース内での業務ロジックの実行](../non-goals.ja.md#データベース内での業務ロジックの実行)）。
* `cron` は必須である。書かなかった場合はエラー（`INVALID_REQUEST`）とする。`dead_letter_max_age` と `dead_letter_max_size` を除き、どの項目にも `NULL` は書けない（`INVALID_VALUE`）。
* 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。`ack_wait` 以降の項目の意味は、[Queue](queues.ja.md#create-queue) の同じ名前の項目と同じである。
* `WITH (...)` のすべての項目は `ALTER SCHEDULE <schedule> SET (...)` でオンライン変更でき、[`system.schedules`](system-views.ja.md#systemschedules) の設定列と 1 対 1 に一致する。
* Schedule は常に Global Shard に置かれ、`TENANT KEY` を持たない。DDL のスキーマ定義はどのテナントにも属さず、特定のテナント ID を埋め込まないためである（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。テナントごとの処理は、ティックを受けたワーカーがテナントの Queue へ振り分ける（[使うときの指針](#使うときの指針)）。
* ティックは定義列を持たない。発行先の Stream や Queue は指定しない。Schedule は Stream と Queue にイベントを流し込まないため、Stream と Queue の列の変更は Schedule に縛られない。
* `CREATE SCHEDULE` には、Schedule を置く名前空間の `CREATE` 権限が要る（[権限](security.ja.md#権限)）。
* `DROP SCHEDULE` は、未決着のティック、DLQ、および完了記録もまとめて削除する（[削除](schema-changes.ja.md#削除)）。

## ティックの中身

ティックは、Stream と Queue のイベントと同じ 8 個の基本システム列（[Stream を読む](streams.ja.md#stream-を読む)）に、次の 2 列を加えたものである。

| 列 | 値 |
| --- | --- |
| `_scheduled_at` | 予定の時刻（`TIMESTAMP`、`NULL` にならない）。`TRIGGER SCHEDULE ... AT` では指定した時刻 |
| `_trigger` | 自動発火では `'cron'`、`TRIGGER SCHEDULE` では `'manual'`（`STRING`） |

* 基本システム列のうち、`_ordering_key` と `_name` は `NULL`、`_headers` は空のマップ `MAP[]` とする。`_caused_by` は、自動発火では空配列 `[]`、`TRIGGER SCHEDULE` では同じトランザクション内で決着した配信があればその重複のない `_event_id` の並びとする（[完了したイベントの記録と因果リンク](consumers.ja.md#完了したイベントの記録と因果リンク)）。`_emitted_at` と `_visible_at` は、ティックを積んだ時刻とする。
* 同時に処理されるティックの数は、`max_inflight` で決まる。

## 受け取りと決着

* ワーカーは `Consume` RPC で Schedule に直接つなぐ（`SubscribeInit.target` に Schedule の名前を指定し、`tenant` は指定しない。[API](api.ja.md#grpc-サービス定義)）。1 つの Schedule に複数のワーカーをつなぐと、ティックを競合消費する。
* 決着は `ACK / NAK / DEFER / TERM ON <schedule> <receipt>` で行い、期限の延長は `Extend` RPC（`delivery`）で行う（[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term)）。決着はテナントを指定しない Global Shard のトランザクションで送る。同じトランザクションで、グローバルテーブルの更新や、テナントの Queue への [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) とあわせて確定できる。
* `EMIT INTO <schedule>` と `CANCEL ON <schedule>` は書けない（`INVALID_REQUEST`）。ティックを積めるのは、自動発火と `TRIGGER SCHEDULE` だけである。
* 未決着のティックの読み取り（`FROM unsettled_events(<schedule>)`）、DLQ の読み取り・再投入・削除（`FROM dead_letters(<schedule>)`、`REDRIVE FROM dead_letters(<schedule>)`、`DELETE FROM dead_letters(<schedule>)`）、および完了記録の読み取り（`FROM completed_events(<schedule>)`）は、[Queue を読む](queues.ja.md#queue-を読む)と同じ規則で働く。`unsettled_events(<schedule>)` と `dead_letters(<schedule>)` の列は、基本システム列、`_scheduled_at`、`_trigger` の後ろに、それぞれの関数の状態列が並ぶ。`completed_events(<schedule>)` の列は、グローバル Queue の場合と同じである。`scheduled_events(<schedule>)` は持たない（ティックは積んだ時点で見える）。
* 再投入（`REDRIVE`）は `max_size` の上限を検査し、超える場合は `BUFFER_FULL` とする。
* 必要な権限は、受け取りと決着が `CONSUME` 権限、読み取りが `SELECT` 権限、DLQ の再投入と削除が Queue と同じ権限である（[権限](security.ja.md#権限)）。

## 自動発火の規則

* Schedule の自動発火は、Global Shard が担う（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。
* DB は、Schedule ごとに、最後に数えた予定の時刻を持つ。
* それより後の予定の時刻を過ぎたら、ティックを 1 件積み、最後に数えた予定の時刻を進める。この 2 つは、同時に確定する。
* 保証するのは、「予定の時刻より前には積まない」ことと、「1 つの予定の時刻につき、自動発火は多くても 1 件である」ことである（OS の時計が後ろへ動いたときの例外は、下にある）。予定の時刻ちょうどに積むことは、保証しない。
* **前回がまだ終わっていない場合：** 予定の時刻を過ぎた時点で、前回の自動発火で積んだティックがまだ未決着（待機・配信中・再配信待ち・先送り待ちのどれか）であれば、新しいティックを積まない。最後に数えた予定の時刻を進め、その回を出さなかった回（`skipped_count`、理由 `'STILL_RUNNING'`）に数える。
  * 理由：外部 API の取得や定時バッチが予定の間隔より長くかかったときに、同じ処理が重なって走ったり、ワーカーが止まっている間にティックが溜まり続けたりしないようにするためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。
  * DLQ へ移ったティックは、決着したものとして扱う。毒ティックが 1 件あっても、次の回は積まれる。
  * 手動発火（`TRIGGER SCHEDULE`）のティックと、DLQ から `REDRIVE` で戻したティックは、この判定に数えない。どちらも、過ぎた回を運用者が明示的に補うものだからである。昨日の失敗分を戻して処理している間に、今日の予定の時刻が来ても、今日の回は見送られずに積まれる。
  * 同時に処理されるのは、`max_inflight`（既定値 `1`）件までである。既定値では、戻したティックと、その後に積まれた回は、1 件ずつ順に処理される。
* **過ぎた予定の時刻が複数ある場合：** 最新の 1 回だけを積む。残りは、出さなかった回（理由 `'MISSED'`）として数える。`'STILL_RUNNING'` 以外の理由で出さなかった回は、すべて `'MISSED'` とする。サーバーが止まっていた場合も、仮想時計（[開発とテスト](operations.ja.md#開発とテスト)）を進めた場合も、同じである。
* **積めない間：** 未決着のティックが `max_size` に達している場合（`blocked_reason = 'BUFFER_FULL'`）と、ディスクの空きが足りない場合（`blocked_reason = 'DISK_FULL'`。[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）は、積まずに待つ。積めるようになったら、上の規則で積む。
* `CREATE SCHEDULE` の時点、または `ALTER SCHEDULE` で `cron` もしくは `time_zone` を変更した時点では、その変更までに有効期間中で積めずに待っていた予定の時刻があれば出さなかった回に数えて確定したうえで、そのコミット時刻より後の、最初の予定の時刻から積む。
* 一時停止中（[一時停止](#一時停止)、および [`PAUSE BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製) 中）は自動発火せず、停止へ切り替わる前の有効期間中に過ぎてまだ積めていなかった予定の時刻をすべて出さなかった回に清算したうえで、停止している間に過ぎた予定の時刻は出さなかった回に数えない（`CR-3`）。
* リーダーが替わっても、同じ予定の時刻のティックが 2 件積まれることはない。
* 予定の時刻を過ぎたかどうかは、OS の時計で決める（[時刻](transactions.ja.md#時刻)）。OS の時計が誤って進んだ場合は、ティックが早く積まれる。
* 次の予定は、作成・変更・再開のコミット時刻と、最後に数えた予定の時刻の、最も遅いものから数える。OS の時計が後ろへ動いて、今の時刻からそこまでの間に予定の時刻があるようになった場合は、今の時刻から数え直す。時計を直した後の最初の予定から、また積むためである。この場合は、すでに積んだ予定の時刻のティックが、もう 1 件積まれることがある。
* バックアップから復元した DB でも、同じ規則で積む。
* 次回の予定の時刻、待っている理由、出さなかった回数とその最後の理由、一時停止の状態、および未決着のティックの数は、[`system.schedule_stats`](system-views.ja.md#systemschedule_stats) で見られる。

## 手動発火（`TRIGGER SCHEDULE`）

```sql
TRIGGER SCHEDULE <schedule> [AT <式>] [RETURNING <列>, ...];
```

```sql
TRIGGER SCHEDULE billing.daily_report;
TRIGGER SCHEDULE billing.daily_report AT TIMESTAMP '2026-03-31 18:00:00Z';
```

指定した Schedule に、ティックを 1 件すぐに積む。開発中の通常 DB での動作確認、デプロイ直後の疎通確認、および停止や満杯で出さなかった回の補完に使う。

* `TRIGGER SCHEDULE` はイベント操作（DML）の文であり、テナントを指定しない Global Shard のトランザクション（`ExecuteTx` および `Transaction`）で送る（[文の送り方](sql.ja.md#文の送り方)）。他の Global Shard の操作と同じトランザクションに含められ、冪等キーによる二重発火防止も働く。テナントを指定したトランザクションには書けない（`INVALID_REQUEST`）。
* `AT <式>` は、ティックの `_scheduled_at` に入れる `TIMESTAMP` の式を指定する。省略した場合は、そのトランザクションのコミット時刻を使う。`NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。
* ティックの `_trigger` は `'manual'` とする。
* 未決着のティックがあっても、`max_size` の範囲で積める。同時に処理される数は `max_inflight` で決まる。
* `TRIGGER SCHEDULE` は、Schedule の自動発火の状態（最後に数えた予定の時刻、次回の予定の時刻、出さなかった回数）を変えない。
* 一時停止中（[一時停止](#一時停止)）の Schedule に対しても実行できる。
* 未決着のティックが `max_size` に達している場合は `BUFFER_FULL`、ディスクの空きが足りない場合は `DISK_FULL` で失敗する。
* `RETURNING` には、基本システム列 8 列、`_scheduled_at`、`_trigger` を書ける。`EMIT` と同じく、コミットのときに決まる `_seq`、`_emitted_at`、`_visible_at`、`_caused_by`（およびそれらを含む `RETURNING *`、また `AT` を省略したときの `_scheduled_at`）は対話型トランザクション（`TransactionRequest.execute`）の `RETURNING` には書けない（`INVALID_REQUEST`。一括トランザクション `ExecuteTx` では書ける。[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。件数は常に `1` を返す。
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
* 止めている間に過ぎた予定の時刻のティックは積まず、`skipped_count` にも数えない。
* 止めるのは自動発火だけである。止めている間も、積まれているティックの配信と決着、`TRIGGER SCHEDULE` による手動発火とその配信、`ALTER SCHEDULE`、および `DROP SCHEDULE` は動く。
* `RESUME SCHEDULE`（および [`RESUME BACKGROUND`](operations.ja.md#バックグラウンドの静止と複製)）は、その再開のコミット時刻を再開起点時刻として Meta Shard のカタログに永続化し、Global Shard が `DISK_FULL` 中や再起動を挟んだ後でも、その再開起点時刻より後の最初の予定の時刻から積む（停止中に過ぎた予定時刻が再開後に誤発火することはない）。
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

時間で動く処理は、性質に応じて次のように使い分ける。

| やりたいこと | 使う仕組み | 理由 |
| --- | --- | --- |
| 期限切れの行の削除、特定列の消去、削除に伴う後始末 | テーブルの行・列の `TTL` と[削除フック](tables.ja.md#行の削除で発行するイベントon-delete-emit-into) | ワーカーを立てずに DB 側で期限を判定できる。DB の中の期限切れを Schedule で探し回らない |
| 顧客・エンティティごとの繰り返し（契約更新日、顧客別の通知時刻など）、期限付きの状態遷移 | `EMIT ... VISIBLE AT` ＋ `NAMED` による自己再スケジュール（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)） | 処理の `ACK` と次回の予約を同一テナント・同一シャードの 1 トランザクションで原子的に確定できる。設定変更時は `scheduled_events()` の `_receipt` と `CANCEL` で取り消せる |
| Webhook のない外部 API・SaaS の定期ポーリング、カレンダー基準の全体の定時バッチ | `SCHEDULE` | 外部のスケジューラや分散ロックを持たずに、HA リーダーから確実に 1 回発火でき、前回が終わるまで次を積まない |

* **テナントごとの一斉定期処理（2 段構成）：** Schedule のティックは Global Shard のものである。全テナント（または条件に合うテナント群）へ定期処理を行う場合は、ティックを受けたワーカーが `CROSS TENANT EXCLUDING FENCED SELECT ...`（保守のため [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) 中のテナントをスキップする場合。遮断中テナントがあれば失敗させたい場合は `CROSS TENANT SELECT ...`）の `Query` で対象テナントを取得し、Global Shard のトランザクションから実処理用の `TENANT KEY` Queue へ [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) でまとめて発行したうえでティックを `ACK` する（対象件数が 1 トランザクションや送信 Outbox の上限を超える場合はバッチごとに `idempotency_key` を付けて分割発行する）。各テナントへの配送は Outbox により重複なく行われ、投入されたイベントはテナント間の公平な配信で並列に処理される。
* **ワーカー停止中の扱い：** ワーカーが止まっている間は、前回のティックが未決着のまま残るため、次の回は積まれずに出さなかった回（`'STILL_RUNNING'`）に数えられる。再開後に届くのは残っていたティックだけであり、溜まった回の分が一度に流れ込むことはない。古い予定を飛ばしたい処理は、ワーカー側で `_scheduled_at` と現在時刻を比べて古すぎるティックを即 `ACK` する。
* **検証の使い分け：** 開発中の通常 DB でワーカーの動作を 1 回試すときや特定日付の補完を行うときは `TRIGGER SCHEDULE` を使う。cron 式の解釈、夏時間、`ack_wait` の期限切れといった時間経過そのものを結合テストするときは、`--in-memory` と `TestService.AdvanceClock` を使う（[開発とテスト](operations.ja.md#開発とテスト)）。
