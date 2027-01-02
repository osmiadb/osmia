# TASK

`TASK` は、これから実行する仕事と、その結果を 1 行 1 仕事として持つ台帳のオブジェクトである。仕事が必要になれば `TASK` に行を入れる。DB がその行をアプリケーションのワーカーに貸し出し、失敗すれば再試行し、結果を同じ行に残す。待っている仕事、失敗した仕事、完了した仕事は、すべて同じ `TASK` を `SELECT` すれば見える。

* **`TASK` の終結した行は期限で消える作業記録である：** 支払いの識別子、確定した金額、返金の義務のように、後から業務の根拠になる事実は [`TABLE`](tables.ja.md) に保存する（[外部の課金と補償](#外部の課金と補償)）。
* **カタログ上の独立種別と配置：** `TASK` はカタログの中で `TABLE` とも [`EVENT`](events.ja.md) とも異なる独立したオブジェクト種別として持ち、名前は同じ名前空間の中で一意とする（[名前の一意性](objects.ja.md#名前の一意性)）。宣言したテナントの担当 Tenant Shard（`TENANT KEY` を宣言しない場合は Global Shard）に置かれ、`PURGE TENANT`・背景処理・列指向投影の対象判定はこの種別で行う。`TASK` は Columnar Store（`.cpart`）の投影対象にしない（[列投影の対象](columnar-storage.ja.md#列投影の対象)）。
* **`TASK` における用語：**
  * **区画：** 1 つのテナント（テナント型とテナント ID の組）、またはテナントなしの全体（Global Shard）。1 つの区画は必ず 1 つのシャードに属する。
  * **貸出と `receipt`：** DB が行をワーカーに渡し、結果を待っている状態を貸出と呼び、`receipt` はその 1 回の貸出の証明書である。
  * **依頼と世代：** `INSERT`（`ON CONFLICT ... DO UPDATE` を含む）で仕事を頼むことを依頼と呼び、1 回の依頼から始まる 1 つの仕事を世代と呼ぶ。
  * **決着：** ワーカーが貸出を終える操作（`ACK`：成功、`NAK`：失敗して再試行、`DEFER`：失敗ではない先送り、`TERM`：再試行しない失敗）。
  * **本処理と補償：** 成功しなかった仕事の後始末（返金など）を補償と呼び、補償でない通常の仕事を本処理と呼ぶ。
  * **終結済み：** `_settled_at` が入った 4 つの状態（`'COMPLETED'`・`'CANCELLED'`・`'COMPENSATED'`・`'DISMISSED'`）を指し、`'DEAD'` は含まない。
  * **期限待ち：** 遮断や復元で `receipt` が無効になり、元の期限が過ぎるのを待っている状態を期限待ちと呼ぶ。

## `CREATE TASK`

```sql
CREATE TASK [IF NOT EXISTS] <task>
  [ ( { <列の定義> | <制約> | INDEX (<列>) }, ... ) [ TENANT KEY (<列>) ] ]
  [ ON EVENT <event> [ START AT { LATEST | EARLIEST | TIMESTAMP <リテラル> } ]
  | ON TABLE <table> SCHEDULE (<列>)
  | ON SCHEDULE ]
  [ DELIVER AT (<列>) ]
  [ ORDERING KEY { (<列>, ...) | ALL } ]
  [ DELIVERING KEY (<列>, ...) ]
  [ CANCEL IF ABSENT (@[<schema>.]<table><<pk_cols>>(<列>, ...), ...) ]
  [ SET <項目> = <値>, ... ];
```

DDL は 3 層の構造に従う（[DDL の設定項目の書き方](schema-changes.ja.md#ddl-の設定項目の書き方)）。`(...)` の中に列・制約・索引を書き、閉じ括弧の後ろにスコープ・上流対象・配り方を並べ、最後に括弧のない `SET` を書く。`SET` の項目は [`system.tasks`](system-views.ja.md#systemtasks) の設定列と 1 対 1 に対応し、すべて `ALTER TASK <task> SET <項目> = <値>, ...` で変更できる。中間の句と主キーは作成後に変更できない。

| 投入経路 | 句 | 列と主キー | 行が入るきっかけ |
| --- | --- | --- | --- |
| **直接** | なし | 列を書く。`PRIMARY KEY` は必須 | `INSERT` |
| **イベント** | `ON EVENT <event>` | 写す列を書く。主キーは DB が付ける `_seq` | イベントごとに 1 行 |
| **定期（行ごと）** | `ON TABLE <table> SCHEDULE (<列>)` | 写す列を書く。主キーは DB が付ける `_seq` | 親の行の [`SCHEDULE`](types.ja.md#schedule) 列の予定ごとに 1 行 |
| **定期（全体で 1 つ）** | `ON SCHEDULE` ＋ `SET schedule = ...` | `(...)`・`TENANT KEY`・`PRIMARY KEY` は書けない（`INVALID_REQUEST`）。主キーは `_seq` | 予定ごとに 1 行。Global Shard のみ |

```sql
CREATE TENANT TYPE billing.workspace_id AS UUID;

CREATE TABLE billing.orders (
  workspace_id billing.workspace_id,
  order_id     INT64,
  status       STRING,
  amount       DECIMAL(12, 2),
  payment_id   Nullable(STRING),
  paid_amount  Nullable(DECIMAL(12, 2)),
  paid_day     Nullable(DATE),
  PRIMARY KEY (order_id),
  INDEX (status),
  INDEX (paid_day)
) TENANT KEY (workspace_id);

-- 直接投入（主キーに TENANT KEY の列は書かない）
CREATE TASK billing.charge_order (
  workspace_id billing.workspace_id,
  order_id     INT64,
  amount       DECIMAL(12, 2),
  note         Nullable(STRING),
  PRIMARY KEY (order_id)
) TENANT KEY (workspace_id)
  CANCEL IF ABSENT (@billing.orders<order_id>(order_id))
  SET max_deliver = 8, max_compensate = 20;

-- 直接投入（未来の時刻に動かす）
CREATE TASK billing.trial_reminder (
  workspace_id billing.workspace_id,
  user_id      UUID,
  remind_at    TIMESTAMP,
  PRIMARY KEY (user_id)
) TENANT KEY (workspace_id)
  DELIVER AT (remind_at);

-- イベント購読（同じ注文の分は 1 件ずつ順番に、テナント全体では 8 件まで並行）
CREATE TASK billing.send_receipt (
  workspace_id billing.workspace_id,
  order_id     INT64,
  amount       DECIMAL(12, 2)
) TENANT KEY (workspace_id)
  ON EVENT billing.order_paid START AT LATEST
  ORDERING KEY (order_id)
  SET max_delivering_per_tenant = 8;

-- 定期（行ごと：設定テーブルの 1 行が 1 つの繰り返しになる）
CREATE TABLE billing.report_settings (
  workspace_id billing.workspace_id,
  report_id    UUID DEFAULT uuidv7(),
  format       STRING,
  sched        Nullable(SCHEDULE),
  PRIMARY KEY (report_id)
) TENANT KEY (workspace_id);

CREATE TASK billing.build_report (
  workspace_id billing.workspace_id,
  report_id    UUID,
  format       STRING
) TENANT KEY (workspace_id)
  ON TABLE billing.report_settings SCHEDULE (sched)
  SET ack_wait = 5m, max_deliver = 5;

-- 定期（全体で 1 つ）
CREATE TASK billing.fetch_rates
  ON SCHEDULE
  SET schedule = cron('0 * * * *', 'UTC');
```

* **列・制約・索引の規則：**
  * 直接投入の `TASK` は、`TABLE` と同じ列（[`NULL`](types.ja.md#null) の非 `Nullable` コレクション不変条件を含む）・制約（`PRIMARY KEY`・`UNIQUE`・`CHECK`）・`AUTO_INCREMENT`・単一列索引（`INDEX (<列>)`）を持てる。ただし、行の `TTL`、`SHARED`、および[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)は持てない（`INVALID_REQUEST`）。
  * イベント（`ON EVENT`）および定期（行ごと：`ON TABLE ... SCHEDULE`）の `TASK` は、上流の [`EVENT`](events.ja.md) または親の `TABLE` と**同じ名前・同じ型**の列だけを並べ、DB が値を写す（上流に名前がなければ `OBJECT_NOT_FOUND`、型が異なれば `TYPE_MISMATCH`）。
    * `TENANT KEY` 付き対象では `TENANT KEY` の列を、行ごとの定期では親テーブルの主キーの列をすべて含めなければならない（`INVALID_REQUEST`）。
    * `PRIMARY KEY`、`DEFAULT`、生成列、`CHECK`、`UNIQUE`、`FOREIGN KEY`、`AUTO_INCREMENT` は書けない（`INVALID_REQUEST`。計算列が必要な場合は上流に生成列を置く）。
    * 単一列索引 `INDEX (<列>)` は、固定長の型（`BOOL`、数値型、`UUID`、`TIMESTAMP`、`DATE`、`INTERVAL`、およびそれらを基底とする[名目型](types.ja.md#名目型)）の列にだけ張れる（`ALTER TASK ... ADD INDEX` も同じ。長い文字列等が索引キー上限 `4 KiB` を超えて写しや発火が止まるのを防ぐためである）。
  * 上流（`EVENT` または親 `TABLE`）と `TASK` は同じ種類の区画（同じテナント型の `TENANT KEY` どうし、またはどちらも Global Shard）に置く。異なるテナント型どうし、またはテナント付きと Global の組み合わせは `INVALID_REQUEST` とする（区画を跨ぐ購読は持たない）。`CREATE TASK ... ON EVENT` の上流には `EVENT` のみを指定でき、Stream 等を指定した場合は `INVALID_REQUEST` とする。
  * 1 行の大きさは、定義列と `_headers` の符号化値の合計で `1 MiB` までとする（超過時は `SIZE_LIMIT_EXCEEDED`。ワーカーが先読みして保持するメモリを抑えるためである。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。保持容量の数え方は、定義列と `_headers` の合計バイト数と `64` バイトのうち大きい方とする。
  * 主キー、`ORDERING KEY`、`DELIVERING KEY` の列、およびそれらを参照する生成列の元になる列は、`UPDATE` でも `ON CONFLICT ... DO UPDATE` でも変更できない（`INVALID_REQUEST`）。
* **変更と依存保護：**
  * 列・索引・制約の変更は `TABLE` と同じ規則（[変更できるもの](schema-changes.ja.md#変更できるもの)）に従う。既存の行の走査・バックフィルを要する変更は `StartJob` RPC の `START JOB ALTER TASK <task> <操作>` で実行し、[`system.jobs`](system-views.ja.md#systemjobs) の `object_type` は `'TASK'` となる。イベント購読と定期の `TASK` で後から写す列を `ADD COLUMN` した場合は、既存の行には `NULL`（または上流の追加時既定値）が入る。
  * `ON TABLE ... SCHEDULE` の親テーブル、その `SCHEDULE` 列、および `TASK` が写している列は、その `TASK` が存在する間は削除（`DROP TABLE`、`DROP COLUMN`）できず、親テーブルの改名（`RENAME TO`）、列の改名（`RENAME COLUMN`）、および型の変更（どの型への `ALTER COLUMN ... SET DATA TYPE` も含む）もできない。
  * [`CANCEL IF ABSENT`](#親がないときcancel-if-absent) が参照する親テーブルとその `PRIMARY KEY` の列は、その `TASK` が存在する間は削除（`DROP TABLE`、`DROP COLUMN`）できず、親テーブルの改名（`RENAME TO`）、対象列の改名（`RENAME COLUMN`）、および基底型が一致しなくなる型の変更（`ALTER COLUMN ... SET DATA TYPE`）もできない。`CANCEL IF ABSENT` の引数にした `TASK` 自身の列も、削除（`DROP COLUMN`）ができない。親の `PRIMARY KEY` の列と引数の列の型の一致は、単発 DDL ではその文の時点、`ExecuteCatalogTx` ではコミットの時点で検査する。そのため、引数の列を写していない `TASK` では、名目型とその基底スカラー型の間の切り替えを、両方の列を 1 つの `ExecuteCatalogTx` で揃えれば、`TASK` を削除せずに行える。
  * 上の 2 項の拒否は `DEPENDENTS_EXIST`（`objectType = "TASK"`、`objectName = "<task_schema>.<task>"`）とする。同じ `DROP SCHEMA ... CASCADE` で `TASK` も同時に削除される場合の削除は拒否しない。`ON EVENT` が購読する `EVENT` と写している列の保護は[変更、削除、権限、観測](events.ja.md#変更削除権限観測)にある。

## システム列

`TASK` のシステム列は、参照できる場所と競合追跡の有無によって 2 種類に分かれる。

* **節目の列：** 1 つの依頼につき数回しか変化せず、OCC の競合検査の対象になる。`Query`、すべてのトランザクション（書き込み可能および `read_only = true`）、ならびに [`Watch`](api.ja.md#watch-とウォーターマーク) から読める。
* **貸出の列：** ワーカーへの貸出や再試行のたびに変化し、競合履歴には積まない。`Query` および `read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)だけで読め、書き込み可能なトランザクション（`dry_run = true` を含む）または `Watch` の文に名前を書いた場合は値によらず `INVALID_REQUEST` とする。

| 列 | 型 | 分類 | 内容 |
| --- | --- | --- | --- |
| `_state` | `STRING` | 節目 | 仕事の 8 つの状態（[状態と打ち切りの規則](#状態と打ち切りの規則)） |
| `_gen` | `UINT64` | 節目 | 最も新しい依頼の番号。初回 `INSERT` で `1` になり、依頼のたびに `1` 増える |
| `_rerequested` | `BOOL` | 節目 | 現在の世代の後に、次の依頼が待っているか |
| `_task_id` | `UUID` | 節目 | **現在の世代の ID**（UUIDv7）。再試行と `REDRIVE` では変わらず、世代が替わると新しくなる。外部 API の冪等キーに使う |
| `_created_at` | `TIMESTAMP` | 節目 | 行が入ったコミット時刻 |
| `_dead_at` | `Nullable(TIMESTAMP)` | 節目 | `'DEAD'` に入った時刻（`'DEAD'` 以外では `NULL`） |
| `_settled_at` | `Nullable(TIMESTAMP)` | 節目 | 終結した時刻（終結済み 4 状態以外では `NULL`） |
| `_source` | `STRING` | 節目 | 行の投入元（`'insert'`・`'event'`・`'schedule'`） |
| `_headers` | `Map(STRING, STRING)` | 節目 | 利用者のヘッダ。`ON EVENT` では元イベントから写し、`INSERT` と `DO UPDATE`（`excluded._headers` も可）だけで書ける（省略時は `MAP[]`） |
| `_caused_by` | `Array(UUID)` | 節目 | `ON EVENT` の自動写しでは元イベントの `ARRAY[_event_id]`、トランザクションからの投入では同じトランザクション内で決着した `TASK` の重複のない `_task_id` の並び（なければ `ARRAY[]`） |
| `_seq` | `UINT64` | 節目 | イベント購読と定期の `TASK` のみに存在し、台帳自身の区画内主キーとなる単調増加番号 |
| `_event_seq` | `Nullable(UINT64)` | 節目 | イベント購読の `TASK` のみに存在する上流 `EVENT` の `_seq`（手動 `INSERT` 行では `NULL`） |
| `_scheduled_at` | `TIMESTAMP` | 節目 | 定期の `TASK` のみに存在する予定時刻（手動 `INSERT` で指定可、省略時は `NOW()`） |
| `_delivery_state` | `Nullable(STRING)` | 貸出 | `'WAITING'`・`'RUNNING'`・`'RETRY_WAITING'`・`'DEFERRED'`・`'COMPENSATING'`。終結済みと `'DEAD'` では `NULL` |
| `_started_at` | `Nullable(TIMESTAMP)` | 貸出 | 現在の世代を最初にワーカーへ渡した時刻（外部へ影響した可能性がある印） |
| `_delivered_at` | `Nullable(TIMESTAMP)` | 貸出 | 直近にワーカーへ渡した時刻 |
| `_due_at` | `Nullable(TIMESTAMP)` | 貸出 | 次に状態が動く予定の時刻（貸出中は渡した時点の期限、再試行・先送り・予約待ち中は次の到来予定時刻） |
| `_deliver_count` | `UINT64` | 貸出 | 現在の世代の本処理の配信回数 |
| `_defer_count` | `UINT64` | 貸出 | 現在の世代の `DEFER` 先送り回数 |
| `_compensate_count` | `UINT64` | 貸出 | 現在の世代の補償の配信回数 |
| `_last_error` | `Nullable(STRING)` | 貸出 | 直近の失敗・先送り・親不在の理由（上限 `1 KiB`）。終結後も残る |

* 書き込みで値を指定できるシステム列は、`_headers`（`INSERT` および `ON CONFLICT ... DO UPDATE`）と、定期 `TASK` への手動 `INSERT` における `_scheduled_at` だけである。それ以外のシステム列への代入、および `UPDATE` 文での `_headers` への代入は `INVALID_REQUEST` とする。システム列に `INDEX` は張れず、`CREATE TASK` の列リストにも書かない。
* **`SELECT *` の列範囲：** `TASK` に対する `SELECT *`（および `RETURNING *`）は**利用者定義の列だけ**を返す。システム列は列名を明示したときだけ読み取り対象になる。文が定義列と節目の列のどちらを読んで何と競合するかを、SQL 文の字面だけで一意に決めるためである（[物理キーの分け方と競合](#物理キーの分け方と競合)）。DB が付与する主キー `_seq` は、ページングで補う一意キー、`Watch` が求める決定論的順序、および `EXPLAIN` の主キー表示において利用者定義の主キーと同一に扱う。

## 状態と打ち切りの規則

| `_state` | 意味 | 終結済みか |
| --- | --- | --- |
| `'PENDING'` | 本処理を待っているか、貸出中である（`DELIVER AT` 予約待ち・再試行待ち・先送り待ちを含む） | いいえ |
| `'CANCELLING'` | 取消を受け付け、現在の本処理の貸出が終わるのを待っている | いいえ |
| `'FAILED'` | 本処理を打ち切り、補償を待っているか、補償を貸出中である | いいえ |
| `'DEAD'` | 試行上限まで失敗したか `TERM` され、運用者の判断（`REDRIVE` または `DISMISS`）を待っている | いいえ |
| `'COMPLETED'` | 本処理が `ACK` で完了した | はい |
| `'CANCELLED'` | 補償を要さずに取り消された | はい |
| `'COMPENSATED'` | 補償が `ACK` で完了した | はい |
| `'DISMISSED'` | `DISMISS TASK` で破棄された、または `CANCEL IF ABSENT` の親不在で打ち切られた（補償のない世代では、一度渡した後のこともある） | はい |

`'RUNNING'` と `'COMPENSATING'` は `_state` には置かず、貸出の列 `_delivery_state` だけに置く。

* **打ち切りの規則：** 現在の世代の本処理をこれ以上試さないと決まったときの遷移先は、次の優先順でただ 1 つに決まる。
  1. その世代を一度でもワーカーへ渡しており（`_started_at IS NOT NULL`）、かつ補償のある世代（[最初に渡すときに決まること](#最初に渡すときに決まること)）であれば、`'FAILED'` に遷移して補償へ回す。
  2. そうでなく、次の依頼が待っていれば（`_rerequested = TRUE`）、直ちに次の世代を `'PENDING'` で始める。
  3. どちらでもなければ、失敗による打ち切りなら `'DEAD'`、取消なら `'CANCELLED'`、親の不在（`CANCEL IF ABSENT`）なら `'DISMISSED'` に遷移する。

| 現在の状態 | 依頼（`INSERT ... DO UPDATE`） | `CANCEL TASK` | 決着と期限切れ |
| --- | --- | --- | --- |
| `'PENDING'`（まだ一度も渡していない） | 新しい世代に置き換える | `'CANCELLED'` | — |
| `'PENDING'`（再試行待ち・先送り待ち） | 打ち切る（補償がなければ新しい値ですぐ始まる） | 打ち切る | — |
| `'PENDING'`（貸出中） | 次の依頼として待つ（`_rerequested = TRUE`） | `'CANCELLING'`（待っている次の依頼も消す） | `ACK`：次があれば次世代の `'PENDING'`、なければ `'COMPLETED'`。`NAK`・期限切れ・`DEFER`：次がなく残り回数があれば待って再試行、それ以外は打ち切る。`TERM`：打ち切る |
| `'CANCELLING'` | 次の依頼として待つ | 待っている次の依頼だけ消す | `ACK` は `RECEIPT_INVALID` で拒否。貸出が終わったら（`NAK`・`DEFER`・`TERM`・期限切れ）打ち切る |
| `'FAILED'` | 次の依頼として待つ | 待っている次の依頼だけ消す（補償自体は止めない） | 補償の `ACK`：次があれば次世代の `'PENDING'`、なければ `'COMPENSATED'`。補償の失敗（`NAK`・期限切れ・`DEFER`）：残り回数があれば待って再試行、尽きるか `TERM` なら `'DEAD'` |
| `'DEAD'`（本処理で止まった） | 新しい世代で始まる | `'CANCELLED'` | — |
| `'DEAD'`（補償で止まった） | 次の依頼として待つ（補償が片付くまで始まらない） | 待っている次の依頼だけ消す | — |
| 終結済み（4 状態） | 新しい世代で始まる | 対象にならない（0 件） | — |

* 1 行の仕事は常に高々 1 つだけ動き、待てる「次の依頼」も高々 1 つ（常に最後に書かれた最新の値）に合流する。終結すると待っていた次の依頼が直ちに始まるため、終結済みの行に `_rerequested = TRUE` が残ることはない。
* 新しい世代が始まるときは、新しい `_task_id` が採番され、`_deliver_count`・`_defer_count`・`_compensate_count`・`_started_at`・`_last_error` が初期値に戻る。補償のない世代（`max_compensate = 0`）は `'FAILED'` を通らずに `'DEAD'`（次が待っていれば次世代の `'PENDING'`）へ進むため、補償ワーカーがいないまま `'FAILED'` で滞留することはない。
* 補償は、実行中の本処理の貸出が終わるまで始めない。`'CANCELLING'` になった行への `Renew` は拒否してワーカーに停止を伝えるため、`'CANCELLING'` は長くてもその貸出の期限で終わる。

## 最初に渡すときに決まること

外部の決済・送信 API は同じ冪等キー（`_task_id`）に異なる金額や引数を送ると拒否するか最初の結果を返すため、補償のある仕事では 1 つの世代の途中でワーカーに渡す値を変えない。

* `max_compensate > 0` の `TASK` では、その世代を**最初にワーカーへ貸し出す時点**で次の 2 つを固定し、その世代が終結または破棄されるまで変えない。
  1. **値の控え：** その世代の再試行、補償、および `REDRIVE` には、常に初回貸出時に保存した控えの値（定義列と `_headers`）を渡す。初回貸出後の `UPDATE` は `SELECT` で見える台帳の値を書き換えるだけで、進行中の世代の配信値には影響しない（値を変えて新しく実行させたい場合は `INSERT ... ON CONFLICT DO UPDATE` で新しい世代を依頼する）。
  2. **補償の回数の上限：** 初回貸出後に `ALTER TASK` で `max_compensate` を `0` に引き下げても、すでに始まっていた世代の補償は消えない。逆に `0` から正の値へ引き上げた変更は、次の世代の初回貸出から効く。
* `max_compensate = 0` の `TASK` は値の控えを持たず、再試行にはその時点の最新の台帳の値を渡す（いずれの場合も、すでに貸出中のワーカーが受け取ったメッセージの値は途中で変わらない）。
* 値の控えのバイト数は、その行が現在属する容量枠（`'PENDING'`・`'CANCELLING'` の間は稼働枠 `max_bytes*`、`'FAILED'`・`'DEAD'` の間は失敗保護枠 `failed_max_bytes*`）に 1 回だけ計上し、世代が終わると解放する。貸出と決着自体は容量上限で拒否しないため、控えの加算によって一時的に上限を超えることがある（[設定と容量](#設定と容量)）。

## 利用者の文

| 文 | 意図 | 効く行と拒否条件 |
| --- | --- | --- |
| `INSERT` | 新しく仕事を頼む | 同じ主キーの行があれば `UNIQUE_VIOLATION` |
| `INSERT ... ON CONFLICT (...) DO UPDATE SET ...` | 合流させて仕事を頼む | どの状態の行にも効く（`WHERE` を付けた場合は条件を満たした行のみ） |
| `INSERT ... ON CONFLICT (...) DO NOTHING` | 行がまだなければ頼む | 同じ主キーの行がないときだけ挿入する |
| `UPDATE` | 記録の値を訂正する（**仕事は始まらず、止まらない**） | どの状態の行にも効く。主キー・`ORDERING KEY`・`DELIVERING KEY`・`DELIVER AT` の列は変更不可（`INVALID_REQUEST`） |
| `CANCEL TASK` | 仕事を止める（必要なら補償へ回す） | 終結していない行（終結済みの行は選ばず件数にも数えない） |
| `REDRIVE TASK` | 止まった向き（本処理または補償）のまま再開する | `'DEAD'` の行のみ（`'DEAD'` 以外の行は選ばず件数にも数えない） |
| `DISMISS TASK` | **補償を行わずに捨てる**（運用者が責任を持つ） | `'PENDING'`・`'FAILED'`・`'DEAD'` の非貸出の行。対象に貸出中（期限待ちを含む）または `'CANCELLING'` の行が 1 行でも含まれると文全体が `INVALID_STATE` |
| `DELETE` | 終結済みの作業記録を消す | 終結済み（4 状態）の行のみ。終結していない行（`'DEAD'` を含む）が 1 行でも含まれると文全体が `INVALID_STATE` |
| `TRUNCATE TASK <task> [FORCE]` | 区画内の行をすべて消す | `FORCE` なしでは、終結していない行が 1 行でも残っていれば `INVALID_STATE` |

```sql
{ CANCEL | REDRIVE | DISMISS } TASK <task> [AS <別名>]
  [WHERE <条件>]
  [ORDER BY <並べ替え項目>, ...]
  [LIMIT <式>]
  [RETURNING <項目>, ...];
```

```sql
-- 頼む（何度送っても 1 行のまま最新の値に合流する）
INSERT INTO billing.trial_reminder (user_id, remind_at)
  VALUES ($user, NOW() + 14d)
  ON CONFLICT (user_id) DO UPDATE SET remind_at = excluded.remind_at;

-- 取消（<対象の利用者 ID> は実際の値に置き換える）
CANCEL TASK billing.trial_reminder WHERE user_id = <対象の利用者 ID>;

-- 原因を直したので続ける／手で片付けたので閉じて記録を消す
REDRIVE TASK billing.charge_order WHERE _state = 'DEAD' AND order_id = $order_id;
DISMISS TASK billing.charge_order WHERE _state = 'DEAD' AND order_id = $order_id;
DELETE FROM billing.charge_order WHERE order_id = $order_id;

-- イベント購読・定期 TASK への手動投入
INSERT INTO billing.send_receipt (order_id, amount) VALUES ($order_id, $amount);
INSERT INTO billing.build_report (report_id, format, _scheduled_at)
  SELECT s.report_id, s.format, TIMESTAMP '2026-12-31T00:00:00Z'
  FROM billing.report_settings AS s
  WHERE s.report_id = $report_id;
```

* **`DO UPDATE` は同値でも新しい依頼になる：** `TASK` に対する `INSERT ... ON CONFLICT (...) DO UPDATE` で `DO UPDATE` の `WHERE` 条件を満たした既存行は、定義列の値が 1 つも変わらなくても新しい依頼となり、必ず `StepResult.changed_count` に数える（`TABLE` の `DO UPDATE` が同値行を `changed_count` に数えない規則の明示的な例外。[文の結果](sql.ja.md#文の結果)）。`DO UPDATE` の `WHERE` を満たさない行と `DO NOTHING` は依頼にならない。
* **`DO NOTHING` の重複防止範囲：** `DO NOTHING` はその主キーの行が `TASK` に残っている間だけ重複を防ぐ。`settled_max_age` や `settled_max_bytes` で終結行が消えた後は再び挿入されるため、永久に 1 回だけ実行する不変条件は同じトランザクションで業務 `TABLE` の状態列を更新し [`assert`](sql.ja.md#assert) で守る。
* **`CANCEL`・`REDRIVE`・`DISMISS` と `START JOB`：** 専用の 3 文は `UPDATE` と同じ節構成（`WHERE`・`ORDER BY`・`LIMIT`・`RETURNING`）と件数（`matched_count`・`changed_count`）を持つ。特定 1 行の遷移を必須とする場合は `assert`（`matched_eq = 1`）を添える。大量行に対する一括処理には `START JOB [CROSS TENANT] { UPDATE | DELETE | CANCEL TASK | REDRIVE TASK | DISMISS TASK | INSERT INTO <task> ... SELECT }` を使え、DML ジョブの塊が稼働枠満杯（`BUFFER_FULL`・`TENANT_QUOTA_EXCEEDED`）や貸出中拒否（`DISMISS` / `DELETE` の `INVALID_STATE`）に当たったときは、その塊を適用せずにジョブを `'FAILED'` で止め、原因解消後に `RESUME JOB` で再開する（[ジョブ](jobs.ja.md)）。
  * `REDRIVE TASK` は止まった向きのまま再開する（本処理で `'DEAD'` になった行は `'PENDING'`、補償で `'DEAD'` になった行は `'FAILED'` に戻し、`_task_id` は保ったまま配信・先送り・補償の回数を `0` に戻す。補償で止まった行を本処理へ戻すことはできない）。
  * `CANCEL TASK`・`REDRIVE TASK`・`DISMISS TASK`（ならびに `TASK` に対する `UPDATE` および `INSERT ... ON CONFLICT DO UPDATE`）では、変更前の行を見る `WHERE`・`SET`・`ORDER BY` と変更後の節目の値を見る `RETURNING` は異なる行状態スコープとし、両者をまたぐ [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) のメモ化共有や [`EXPLAIN`](sql.ja.md#explain) 行の統合は行わない（[索引の選び方](sql.ja.md#索引の選び方)）。また、`INSERT`・`UPDATE`・`DELETE`・`CANCEL TASK`・`REDRIVE TASK`・`DISMISS TASK` の `RETURNING` 句において、コミット時に値が定まる節目の列（またはそれに依存する式）を `@<table><key>(...)` のキー引数に渡すことはできない（`INVALID_REQUEST`）。
  * `DISMISS TASK` は一度渡した行でも未完の補償を飛ばして `'DISMISSED'` に閉じる操作である（次の依頼が待っていればその次世代を始める）。通常の停止には `CANCEL TASK` を使う。
* **1 トランザクション内の適用順と対話型 2 回検査：**
  * 同一トランザクション内の依頼（`INSERT` / `DO UPDATE`）、専用 3 文、`DELETE`、`TRUNCATE TASK`、`PURGE TENANT` は、コミットの直列化点における最新の貸出状態に対して**書いた順に 1 文ずつ**適用する。1 文でも拒否されればトランザクション全体が取り消され、各ステップの件数・`assert`・`PURGE TENANT` の未完了検査もこの順の中間状態で決まる。一括の `ExecuteTx` は確定時点で判定するため、並行する貸出遷移とは競合しない。
  * **対話型 `Transaction` と `dry_run`：** 対話型 `Transaction` では各ステップの実行時点でスナップショットと先行ステップの仮結果から件数・`RETURNING`・`assert`・`INVALID_STATE` を返し、コミットの直列化点で最新の貸出状態に対して順に再適用する。再適用で禁止操作や `assert` 違反になればそのエラーを返し、成功しても先に返した件数・`RETURNING`・後続文から見えた結果と観測可能な食い違いがあればトランザクション全体を `TX_CONFLICT` でアボートする（対話型のみ、この食い違いのときだけ貸出の動きと競合する）。`dry_run = true` は仮適用のみを行い、コミット時に決まる節目の `RETURNING` 列は拒否する。
  * **同一トランザクション内の後続文からの節目列参照：** 依頼または専用 3 文を実行した後、同じトランザクションの後続文がその対象行の節目の列を読むと、古い仮値を黙って返さないため `INVALID_STATE` とする。ただし、定義列と、新しく `INSERT` した行のうちその文の時点で確定している節目の列（`_state = 'PENDING'`・`_gen = 1`・`_rerequested = FALSE`・`_task_id`・`_source`・`_headers`・`_seq` 等）は後続文から読める（コミット時刻に依存する `_created_at` と `_caused_by` の参照、および対話型でのコミット時確定節目列の `RETURNING` は `INVALID_REQUEST`）。なお、`RETURNING` にコミット時点で決まる節目の列を書けるのは一括の `ExecuteTx`（`dry_run = false`）だけであり、その文を適用した直後の値を返す。
* **手動投入（`ON EVENT`・定期 `TASK`）：** どの投入経路の `TASK` にも `INSERT` 権限があれば手動で行を挿入できる。`_seq` は `AUTO_INCREMENT` と同じ規則で区画ごとに自動採番し、`ON EVENT` では上流の番号を `_event_seq`（手動行では `NULL`）に分けて持つため上流の写しと主キーが衝突しない。手動 `INSERT` で `_seq` や `_event_seq` を指定すること、および `_seq` 主キーの `TASK` に `ON CONFLICT` を書くことはできない（`INVALID_REQUEST`）。
* **権限・一時停止・削除・`DISK_FULL`：**
  * `TASK` のオブジェクト権限は、`TABLE` と同じ `SELECT`・`INSERT`・`UPDATE`・`DELETE`・`TRUNCATE`・`JOB` に加え、`CONSUME`（`Pull`・`Consume`・`Renew`・決着・`guards`）、`CANCEL`（`CANCEL TASK`）、`REDRIVE`（`REDRIVE TASK`）、`DISMISS`（`DISMISS TASK`）、`PAUSE`（`PAUSE TASK` / `RESUME TASK`）の 11 種である（[権限](security.ja.md#権限)）。`CREATE TASK` には、作成先名前空間の `CREATE` に加え、`ON EVENT` では上流 `EVENT` の `SUBSCRIBE`、`ON TABLE ... SCHEDULE` では親テーブルの `SELECT`、[`CANCEL IF ABSENT`](#親がないときcancel-if-absent) を指定する場合は参照するすべての親テーブルの `SELECT` 権限が要る（行を挿入する利用者やワーカーには親テーブルの権限を求めない）。
  * `{ PAUSE | RESUME } TASK <task>`（`Control` RPC）は新規の貸出と定期の自動発火を止める（進行中の貸出の決着・`Renew`、手動 `INSERT`、および `ON EVENT` の背景写しは続く）。`DROP TASK` は未終結の行も含めてすべて削除する。
  * 担当シャードが [`DISK_FULL`](operations.ja.md#ディスクの空きと書き込みの失敗) の間は、256 MiB の復旧余白を守り業務テーブル書き込み失敗による誤補償や `'DEAD'` 落下を防ぐため、**新規の貸出（本処理・補償とも）・`ON EVENT` の写し・定期の自動発火・および進行中貸出の `ack_wait` 期限切れ遷移をすべて止める**（[公式 SDK](sdk.ja.md) のワーカーランタイムも、`DISK_FULL` 応答時に自動 `NAK` を送らない）。`DISK_FULL` 中に受け付ける `TASK` のデータ・決着操作は、業務テーブルへの書き込みを含まない単独の決着・`Renew`・`CANCEL TASK`・`DISMISS TASK`・`TRUNCATE TASK [FORCE]`・`PURGE TENANT [FORCE]` と、期限到来済みの年齢削除（`dead_max_age`・`settled_max_age`）であり、`DROP TASK` と `PAUSE TASK`（`RESUME TASK` は拒否）は [`DISK_FULL` の一般規則](operations.ja.md#ディスクの空きと書き込みの失敗)に従って受け付ける。

## 配り方と親の不在確認

ワーカーへ行を貸し出すたび（再試行を含む）に、次の 7 つの門を順に確かめ、最後に親の不在確認（`CANCEL IF ABSENT`）を通った行を渡す。

1. 停止中（`PAUSE TASK`・`PAUSE BACKGROUND`・[`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)）でないこと（遮断中でも有効な `fence_token` を添えた保守の受信は `FENCE TENANT` だけを通過し、`PAUSE TASK` と `PAUSE BACKGROUND` は迂回しない）。
2. `DELIVER AT` の指定時刻または再試行・先送りの待機時刻を過ぎていること。
3. `ORDERING KEY` がある場合、その順序キーの先頭であること。
4. `max_delivering*`（および失敗保護枠）に空きがあること。
5. 探り配信によって止められていないこと。
6. `pace_*` の開始枠があること。
7. 同じシャード内のテナント間の公平順（配信可能テナント間の配信件数差は `1` 以内）であること。

* **`DELIVER AT (<列>)`：** 直接投入の `TASK` にだけ宣言できる。列の型は `TIMESTAMP` または `Nullable(TIMESTAMP)` とし、`NULL` と過去の時刻は即時配信可能、上限は `NOW() + 365d`（超過は `INVALID_VALUE`）とする。OS の時計（[時刻](transactions.ja.md#時刻)の規則 2）だけで判定し、指定時刻より前には貸し出さない。時刻の変更は依頼であるため `INSERT ... ON CONFLICT DO UPDATE` で行う。
* **`ORDERING KEY { (<列>, ...) | ALL }`（区画内の直列順序）：**
  * 列の組（式が必要な場合は生成列を使う）または区画全体を 1 列に並べる `ORDERING KEY ALL` を指定する。列の型は主キーに使えるスカラー型とその `Nullable` に限り、符号化した組の大きさは主キーと同じ `4 KiB` 以内とする（超過する `INSERT` は `INVALID_VALUE`、`ON EVENT` の写しと定期発火では `skipped_count` の `'TOO_LARGE'` としてスキップする）。組の中に `NULL` が 1 つでも含まれる行はどの順序キー列にも並ばず、他の行を待たない。
  * 同じ順序キー内の順番は「配信可能になったコミットの順」（同一コミット内では文の順、同一文内では挿入順）とする。未来の `DELIVER AT` を持つ行は指定時刻が到来した時点で末尾に並び、すでに並んでいた行も再依頼で未来の `DELIVER AT` に動かされると列を離れて到来時に末尾へ並び直す。次世代が始まるときも末尾に並ぶ。

| 同じ `ORDERING KEY` の先頭の行 | 後ろに並ぶ行の扱い |
| --- | --- |
| `'PENDING'`（再試行待ち・先送り待ちを含む）・`'CANCELLING'`・`'FAILED'`（補償中を含む） | **必ず待つ**（遮断や復元で無効化された貸出も、元の期限が過ぎるまで待つ） |
| `'DEAD'` | `on_dead = 'RELEASE'`（既定）なら追い越して進む。`on_dead = 'BLOCK'` なら待つ |
| 終結済み（4 状態）、または削除された行 | 進む |

  * 一度追い越しを許した行（`on_dead = 'RELEASE'` で `'DEAD'` になった行）は、後から `on_dead = 'BLOCK'` に変更しても元の先頭位置には戻らず、`REDRIVE TASK` すると末尾に並ぶ。`on_dead = 'BLOCK'` で先頭を止めている行は、`REDRIVE TASK` すると元の先頭位置のまま再開し、`ALTER TASK` で `on_dead = 'RELEASE'` に変えると止まっていた後続が直ちに進む。
* **`DELIVERING KEY (<列>, ...)`（相手別の同時貸出数上限）：** 同じキー値を持つ同時貸出数を `max_delivering_per_key` 件までに制限する（順序は縛らない）。型・`4 KiB` 上限・`NULL` の扱いは `ORDERING KEY` と同じであり、`ORDERING KEY` と併用できる。
* **同時数・ペース制御・探り配信・再試行バックオフ：**
  * `max_delivering_per_tenant` / `max_delivering` / `max_delivering_per_key` が数えるのは**現在貸出中の行（期限待ちを含む）だけ**であり、再試行待ちと先送り待ちは同時枠を占有しない。
  * **補償は本処理とは独立した同サイズの枠で数える：** 同時貸出数、`pace_*`、探り配信、および 1 シャード上限（`10,000` 件）は本処理（`WORK`）と補償（`COMPENSATE`）で別枠とする。本処理が詰まっても補償が止まらないようにするためである（下流から見た同時数と開始速度は最大で設定値の 2 倍になりうる）。
  * `pace_count`・`pace_period`・`pace_burst` は区画ごとに `pace_period` あたり `pace_count` 件（バースト上限 `pace_burst` 件、省略時は `pace_count` と同値）の貸出開始を単調経過時間（[時刻](transactions.ja.md#時刻)の規則 3）で制御する。状態は永続化せず、再起動やリーダー交代後は設定速度を超えないよう空の枠から始める。
  * **探り配信：** 設定不要で常時働く。単位は `DELIVERING KEY` があればそのキー値ごと、なければ区画ごととし、`NAK` または期限切れがその単位の同時数上限と同じ回数だけ連続すると同時貸出を `1` 件だけに絞り、`1` 件の `ACK` で元の同時数へ戻す（下流障害を表さない `DEFER` と `TERM` は連続失敗に数えない）。失敗継続中の単位だけをリーダーの有界メモリに保持し、上限を超えた古いエントリから忘れる（忘れた単位は通常配信に戻る）。
  * `NAK` と期限切れの後は `retry_delay_min` から指数バックオフ（ゆらぎ付き）で `retry_delay_max` まで待つ（`NAK ... DELAY <期間>` で上書き可）。`DEFER` は `_deliver_count` / `_compensate_count` を増やさず、`_defer_count` がすでに `max_defer` 以上の状態でさらに `DEFER` されたときは本処理なら打ち切り規則に従い、補償なら `'DEAD'` に遷移する。

### 親がないとき（`CANCEL IF ABSENT`）

* `CANCEL IF ABSENT (@[<schema>.]<table><<pk_cols>>(<列>, ...), ...)` は、本処理（`WORK`）の行をワーカーへ貸し出す直前（再試行を含む）に、各エントリが指す親テーブルの行が実在するかを主キー 1 点読み取りで確かめる。1 つでも不在であれば、貸し出さずに打ち切り規則（[状態と打ち切りの規則](#状態と打ち切りの規則)）を適用する（まだ一度も渡していなかった行は `'DISMISSED'` になる）。
  * **再試行時に確かめる値：** 再試行の貸出では、**その試行でワーカーへ渡す値（`max_compensate > 0` で初回配信時の[値の控え](#最初に渡すときに決まること)がある行では控えの値、控えがない行では現在の行の値）**を使って親行の存在を確かめる。
  * **引数の制限（自 `TASK` の通常列のみ）：** `(<列>, ...)` に書けるのは、その `TASK` 自身に定義された通常の列名の並びだけとする（[`docs/non-goals.ja.md`](../non-goals.ja.md) の「式は評価せず」を厳守する）。`_` 始まりのシステム列、`STORED` 生成列、定数リテラル、演算式・関数呼び出し、1 つの `@<table><<pk_cols>>(...)` 内での同一列名の重複指定、および `CANCEL IF ABSENT (...)` 内での正規化後 `@<schema>.<table><<k1>, ...>(<col1>, ...)` が一致する重複エントリは、すべて `CREATE TASK` 時に `INVALID_REQUEST` とする。
  * **参照先とスコープ・型・権限・上限：**
    * 参照先に指定できるのは同じデータベース内の通常の **`TABLE` の `PRIMARY KEY` のみ**とする（`UNIQUE` 制約・`EVENT`・`TASK`・Stream・Queue は `INVALID_REQUEST`）。`<<pk_cols>>` には親テーブルの `PRIMARY KEY` の宣言列集合を過不足なく書く（並び順は問わず、第 `i` 引数 `<列_i>` が第 `i` キー列 `<pk_col_i>` に対応する。親の `PRIMARY KEY` 宣言に含まれない `TENANT KEY` 列は書かない）。正規形では `<<pk_cols>>` を親の `PRIMARY KEY` の宣言順に並べ、引数 `<列>` も同じ順に入れ替える。重複エントリの判定、`_last_error`、および `system.tasks.cancel_if_absent` はこの正規形を使う。
    * `TENANT KEY` 付き `TASK` からは、同じテナント型の `TENANT` テーブル（先頭のテナントキーは暗黙に共有される）および `SHARED` テーブルを参照できる。グローバル `TASK`（Global Shard）からは、非テナントの `GLOBAL` テーブルおよび `SHARED` テーブルを参照できる。異なるテナント型の `TENANT` テーブル、`TENANT KEY` 付き `TASK` からの非 `SHARED` の `GLOBAL` テーブル、およびグローバル `TASK` からの `TENANT` テーブルへの参照は、すべて `INVALID_REQUEST` とする。
    * 各引数 `<列>` の基底型（`Nullable` を剥がした型）が対応する親 `PRIMARY KEY` 列の基底型と完全一致することを `CREATE TASK` 時に検査する（不一致は `TYPE_MISMATCH`）。
    * `CREATE TASK` 時に参照先テーブルすべての `SELECT` 権限を要求する（行を挿入する利用者やワーカーには要求しない）。
    * 1 つのテーブルを `CANCEL IF ABSENT` で参照する `TASK` の数には、上限を設けない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
    * 1 つの `TASK` に指定できるエントリ数は **`64` 件**までとし、`65` 件以上は `INVALID_VALUE` とする（親テーブル側の被参照 `FOREIGN KEY` 数上限 `64` とは独立した枠とする。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
  * **`NULL` 引数のスキップ・記述順評価・`_last_error` の正規形：**
    * 引数の列値に **1 つでも `NULL` が含まれるエントリ**は親存在確認をスキップし、打ち切らない。
    * 複数のエントリが同時に不在である場合は、`CANCEL IF ABSENT (...)` に書いた順に評価し、**最初に不在を検出したエントリ**で打ち切り規則（[状態と打ち切りの規則](#状態と打ち切りの規則)）を適用する。
    * 打ち切り時に `_last_error` へ記録する文字列は、[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)（EL-1）に準拠した正規化文字列 **`'parent absent: @<schema>.<table><<k1>, ...>(<col1>, ...)'`** とする（`CREATE TASK` 時にスキーマ名を省略していても解決済みの `<schema>.<table>` を常に書き、区切りは `', '`、`TENANT → TENANT` で暗黙共有される非宣言 `TENANT KEY` 列は含めない。例：`'parent absent: @billing.orders<order_id>(order_id)'`、`'parent absent: @public.orders<id>(order_id)'`）。この文字列の `@<schema>.<table><<k1>, ...>(<col1>, ...)` 部分は [`system.tasks.cancel_if_absent`](system-views.ja.md#systemtasks) と単一の共通フォーマッタで生成する。
* 一度渡した後の補償（`'FAILED'`）は親行が消えても止めず、補償の貸出時には親確認を行わない。補償が業務の行を読む場合は、その行を `DELETE` せず、状態の列で閉じる。
* 親行が `DELETE` されても、その仕事の貸出順が回ってくるまでは `SELECT` 上 `_state = 'PENDING'` のまま見える（親が不在の行は `WHERE @billing.orders<order_id>(t.order_id) IS NULL` で検索できる。親を消して同じ主キーで作り直した場合は新しい親が存在するため仕事も渡される）。

## `ON EVENT` の写し方と定期の自動発火

### `ON EVENT` の写し方

* `EMIT INTO <event>` は [`EVENT`](events.ja.md) に追記して直ちに完了し、購読側 `TASK` の件数や容量を一切読まない。購読側が一時停止中でも稼働枠満杯でも `EMIT INTO` は失敗しない。
* DB は背景処理で、区画ごとに `_seq` の昇順でイベントを読み、`TASK` の行へ値を写す。行の挿入と「どこまで写したか」の位置の前進は同じコミットで原子的に確定し、1 つのイベントは 1 つの `TASK` に高々 1 行だけ写される。手動の `DELETE` や `TRUNCATE TASK` で `TASK` の行を消しても写しの位置は巻き戻らない。写した後の `TASK` 行は上流 `EVENT` の `max_age` 削除の影響を受けない（背景写しであるため、`EMIT` 直後の `SELECT` ではまだ `TASK` に現れていないことがある。そのため、まだ写していない仕事は `CANCEL TASK` の対象にならない）。
* `START AT` は `CREATE TASK` の時点でのみ働く。`LATEST`（既定）は `CREATE TASK` のコミットより後に発行されたイベントから、`EARLIEST` は保持されている最初のイベントから、`TIMESTAMP <リテラル>` は `_emitted_at` が指定時刻以降である最初のイベントから `_seq` 順に写す（`START AT TIMESTAMP` に `CREATE TASK` のコミット時刻以前を指定した場合は、そのコミットより後に `EMIT` されたイベントは OS の時計が後ろへ動いて `_emitted_at` が指定時刻より前になってもすべて写す）。
* `TASK` の稼働枠が満杯の間、写しは止まって待機する（[`system.task_stats`](system-views.ja.md#systemtask_stats) / [`system.task_tenants`](system-views.ja.md#systemtask_tenants) の `blocked_reason` と未写し件数・最古時刻で観測できる）。
* **`max_age` または `TRUNCATE EVENT` による追い越しと欠け記録：** 待機中などに上流 `EVENT` の背景 `max_age` 削除または `TRUNCATE EVENT` が未写しのイベントを消した場合は、写しを止めずに**残っている最初のイベントから継続し、欠けを記録する**。背景 `max_age` 削除および `TRUNCATE EVENT` は写しの位置と直列に、開始位置以降で未写しのまま消去された実件数を理由別（期限切れと `TRUNCATE EVENT`）に数え、欠けた `_seq` の範囲とともに消去時点で `system.task_tenants`（Global では `system.task_stats`）、監視指標、および `warn` ログに出力する。欠損が許されない業務上の義務は、`EVENT` 経由ではなく元のトランザクションで直接 `TASK` に `INSERT` する。
* 過去の保持イベントを最初から読み直す場合は新しい `TASK` を `START AT EARLIEST` で作成して追いついた後に切り替え、特定条件の一部だけを補う場合は `INSERT INTO <task> ... SELECT ... FROM <event>` で手動投入する。

### 定期の自動発火（`ON SCHEDULE` と `ON TABLE ... SCHEDULE`）

DB は `TASK` と親テーブルの行の組ごと（`ON SCHEDULE` ではその `TASK` 全体で 1 つ）に「最後に数えた予定の時刻」を持ち、OS の時計（[時刻](transactions.ja.md#時刻)の規則 2）が次の予定時刻を過ぎたら `TASK` に行を 1 行挿入してその時刻を同じコミットで進める。

| 出来事 | 扱い |
| --- | --- |
| 既存の行があるテーブルに `CREATE TASK ... ON TABLE ... SCHEDULE` を作成した | `START JOB` 不要の**即時の DDL** として確定する。既存の行は `CREATE TASK` のコミット時刻より後の最初の予定から背景で数え始める（作成前の予定は出さず、`'MISSED'` にも数えない） |
| 親行を `INSERT` した、または親行の [`SCHEDULE`](types.ja.md#schedule) 列（または `ON SCHEDULE` の `SET schedule`）の値が変わった | そのコミットより後の最初の予定から数え始める。積めずに待っていた古い予定は新しい値では出さず `'MISSED'` に数える（同値の `UPDATE` や他列のみの `UPDATE` では変わらない） |
| サーバー停止、または稼働枠満杯・`DISK_FULL` で待っている間に複数の予定時刻が過ぎた | 過ぎた予定のうち**最新の 1 回だけ**を出し、残りは `skipped_count`（理由 `'MISSED'`）に数える |
| 意図して止めていた（`PAUSED` の `SCHEDULE` 値、`PAUSE TASK`、`FENCE TENANT`、`PAUSE BACKGROUND`） | 停止中に過ぎた予定は出さず `skipped_count` にも数えない。再開コミット時刻より後の最初の予定から出す |
| 前回の自動投入行が終わっていない（`overlap = 'SKIP'`、既定） | 今回は出さず、`skipped_count`（理由 `'STILL_RUNNING'`）に数える |
| 写す列が大きすぎて行（`1 MiB`）またはキー（`4 KiB`）の上限を超える | 今回は出さず、`skipped_count`（理由 `'TOO_LARGE'`）に数えて `warn` ログを出す |
| 親の行を `DELETE` した、または親テーブルを `TRUNCATE` / `PURGE TENANT` した | 「最後に数えた予定の時刻」も同じコミットで消え、以降は発火しない（すでに入った `TASK` の行は残る。連動して閉じる場合は [`CANCEL IF ABSENT`](#親がないときcancel-if-absent) を併用する） |
| OS の時計が後ろへ動いた | 現在の時刻から数え直す（すでに発火した予定時刻の行がもう 1 行入ることがある。[時刻の限界](transactions.ja.md#時刻の限界)） |

* **`overlap = 'SKIP'` における「前回」の判定：** その親の行（`ON SCHEDULE` ではその `TASK`）について**最後に自動発火で入れた行**を見る。
  * その行が `'PENDING'`・`'CANCELLING'`・`'FAILED'`（補償中を含む）であれば、補償と次回発火が並行しないよう今回は出さない（`'STILL_RUNNING'`）。
  * その行が終結済み（4 状態）または `'DEAD'` であれば、過去の失敗で翌回以降を止め続けないよう今回を出す。
  * 手動 `INSERT` の行は判定に含めない（また `'DEAD'` になった前回を後から `REDRIVE TASK` した行と新しい自動発火行が並行することはあるため、常に直列にする場合は `ORDERING KEY` に親の主キーを指定する）。`overlap = 'ALLOW'` は前回状態を見ずに毎回出す。
* **`every(<期間>)` の固定格子：** `every` の予定時刻は、単調経過時間（再起動や定期デプロイでリセットされる規則 3）ではなく、OS の時計（規則 2）上の次の UTC 固定格子で決める。
  * 予定の時刻 ＝ `1970-01-01T00:00:00Z + k × 間隔 + ずれ`（`k` は整数、`ずれ` ＝ `hash(TASK の内部 ID, テナント, 親行の主キー) mod 間隔`）。
  * 再起動・リーダー交代・デプロイ・`ALTER TASK ... RENAME TO` を挟んでも格子は動かず、多数の親行が同じ間隔（`every(15m)` など）を持っても発火時刻が自動的に分散する。作成・変更後の初回は `(0, 間隔]` 以内に到来し、その後は厳密に `間隔` ごとになる（前完了からの相対間隔ではない。夏時間のある地域で現地時刻を固定したい場合は `every(24h)` ではなく [`cron`](types.ja.md#schedule) を使う）。

## 設定と容量

| 項目 | 既定値 | 範囲 | 内容 |
| --- | --- | --- | --- |
| `max_delivering_per_tenant` / `max_delivering` | `16` | `1`〜`1,000` / `1`〜`10,000` | 同時貸出数上限（前者は `TENANT KEY` 付き、後者は Global。`ON SCHEDULE` も既定は `16`） |
| `max_delivering_per_key` | `1` | `1`〜`1,000` | `DELIVERING KEY` 宣言時のみのキー別同時貸出数上限 |
| `ack_wait` | `30s` | `1s`〜`1h` | 決着待ち時間（単調経過時間・規則 3。貸出開始時点の値をその貸出の間使う） |
| `max_deliver` / `max_defer` | `20` / `100` | `1`〜`1,000` | 本処理の最大配信回数 / 最大 `DEFER` 回数 |
| `max_compensate` | `0` | `0`〜`1,000` | 補償の最大配信回数（`0` は補償なし） |
| `retry_delay_min` / `retry_delay_max` | `1s` / `5m` | `1ms`〜`24h` | 再試行バックオフの最小・最大待ち時間（`retry_delay_min <= retry_delay_max`） |
| `pace_count` / `pace_period` / `pace_burst` | `NULL` | `1`〜`100,000` / `100ms`〜`24h` / `1`〜`100,000` | 区画ごとの貸出開始ペース。前 2 つは同時に指定するか両方 `NULL` とし、`pace_burst` 省略時は `pace_count` と同値 |
| `on_dead` | `'RELEASE'` | `'RELEASE'`・`'BLOCK'` | `ORDERING KEY` 宣言時のみの `'DEAD'` 先頭行の扱い |
| `overlap` | `'SKIP'` | `'SKIP'`・`'ALLOW'` | 定期 `TASK`（`ON SCHEDULE` / `ON TABLE ... SCHEDULE`）のみの重複発火制御 |
| `schedule` | 必須 | `SCHEDULE` の定数式 | `ON SCHEDULE` のみで指定する発火規則（`NULL` 不可） |
| `max_bytes` / `max_bytes_per_tenant` | `NULL` | `1MiB` 以上、または `NULL` | **稼働枠**（シャード上限 / `TENANT KEY` 付きテナント上限） |
| `failed_max_bytes` / `failed_max_bytes_per_tenant` | `NULL` | `1MiB` 以上、または `NULL` | **失敗保護枠**（シャード上限 / `TENANT KEY` 付きテナント上限） |
| `dead_max_age` | `NULL`（消さない） | `1s` 以上、または `NULL` | `'DEAD'` に入ってから背景削除するまでの期間。`on_dead = 'BLOCK'` とは併用不可（`INVALID_REQUEST`） |
| `settled_max_age` / `settled_max_bytes` | `24h` / `NULL` | `0s` 以上（`NULL` 不可） / `1MiB` 以上または `NULL` | **終結履歴枠**（終結してから背景削除するまでの期間 / 1 シャードあたりの上限） |

| 容量枠 | 計上する行 | 上限に達したときの振る舞い |
| --- | --- | --- |
| **稼働枠**（`max_bytes*`） | `'PENDING'`・`'CANCELLING'`（値の控えを含む） | 容量を増やす `INSERT`・依頼・`UPDATE`・本処理の `REDRIVE` は `BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED` で拒否する。`ON EVENT` の写しと定期発火は待機する。貸出・決着・受付済み次世代の開始は続く |
| **失敗保護枠**（`failed_max_bytes*`） | `'FAILED'`・`'DEAD'`（値の控えを含む） | 行を消さずに、**新しい本処理の貸出を止める**（`blocked_reason = 'FAILED_FULL'`）。補償の貸出と補償の `REDRIVE` は続く |
| **終結履歴枠**（`settled_max_*`） | 終結済みの 4 状態 | 古い終結行から背景で削除する |

* 失敗保護枠は新規の本処理貸出を止めるしきい値であり、すでに引き受けた仕事が `'FAILED'` や `'DEAD'` に遷移することは拒否しないため、保持量が上限を超えて使用率が `100%` 超になることがある。稼働枠と失敗保護枠の両方が満杯になると本処理の `REDRIVE`（`'DEAD'` → `'PENDING'`）は容量超過で通らないため（補償の `'DEAD'` → `'FAILED'` は失敗保護枠内のため稼働枠を増やさず実行可）、上限を引き上げるか不要な `'DEAD'` 行を `DISMISS TASK` して空きを作る。
* `dead_max_age` と `settled_max_age` は OS の時計と削除時計 `D` の両方で判定する（[時刻](transactions.ja.md#時刻)の規則 4）。`dead_max_age` は次の依頼が待っている行（`_rerequested = TRUE`）を削除しない。`settled_max_bytes` を設定すると終結行が期間前に追い出され、`INSERT ... DO NOTHING` で重複を防げる期間が短くなりうる。
* 1 つの `TASK` が 1 シャードで同時に貸出中にできる行数は、本処理と補償のそれぞれで固定上限 `10,000` 件までとする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **観測：** 宣言と設定は [`system.tasks`](system-views.ja.md#systemtasks)、シャード集約の稼働統計は [`system.task_stats`](system-views.ja.md#systemtask_stats)、テナント別の稼働統計は [`system.task_tenants`](system-views.ja.md#systemtask_tenants) で確認できる。

## 物理キーの分け方と競合

`TASK` は利用者の文による台帳更新とワーカーへの貸出遷移が同じ行に重なるため、書き手ごとに物理キー空間を分け、ワーカーの貸出遷移が通常の読み書きと偽に競合しない構造にする。

| 層 | キー空間の役割 | 保持する内容 | 書き込む操作 | 競合履歴（`CommitHistory`） |
| --- | --- | --- | --- | --- |
| **台帳** | 行本体・Row ID 対応表・利用者索引・一意制約 | 利用者定義列 | 利用者の DML、`ON EVENT` の写し、定期発火、期限削除 | 積む |
| **節目** | 行ごとの節目状態（1 行 1 キー） | 節目のシステム列 | 依頼、専用 3 文、節目の列が 1 つでも変わる遷移（次の依頼が待つ行で次世代を始める決着・期限切れを含む） | 積む |
| **節目（未終結索引）** | 未終結行索引（`(_state, 主キー)` 順、1 行 1 キー） | 終結していない 4 状態（`'PENDING'`・`'CANCELLING'`・`'FAILED'`・`'DEAD'`）の行一覧 | `_state` が変わるとき（旧状態のキーを消し、新状態のキーを足す） | 両方を積む |
| **貸出** | 貸出状態・待ち順・同時枠数・値の控え | 貸出のシステム列、`receipt`、期限 | 貸出、`NAK`、`DEFER`、期限切れ | **積まない** |
| **背景** | `ON EVENT` の写し位置、定期の「最後に数えた予定の時刻」 | 背景進行カーソル | `ON EVENT` の写し、定期発火 | 積まない（コミットの直列化点で検査） |

* `Pull`・`Consume` の貸出、`Renew`、`NAK`、`DEFER`、および `ack_wait` 期限切れが競合履歴（`CommitHistory`）へ積むバイト数は、節目のシステム列が変化しない限り **0 バイト**である（次の依頼が待っている行で次世代へ進む決着・期限切れでは `_task_id` と `_rerequested` が変化するため、節目キーを書いて競合履歴に積む）。状態列に対する 4,096 行単位のビットマップ索引は作らない。
* `WHERE` に `_settled_at IS NULL` または未終結の `_state` に対する等値条件（主キー先頭列の絞り込みとの組み合わせを含む）があるクエリは未終結行索引を使い、大量の終結済み履歴行を走査しない。
* **読んだ範囲と競合行列：** 書き込み可能なトランザクションが `TASK` を読むときは、探索に使った主キー・利用者索引・未終結行索引の範囲を `TABLE` と同じ規則で読んだ範囲に入れ、節目の列が結果に関わる候補行の節目キーを加える。ただし、**主キー 1 件の点読み取りで利用者定義列を一切読まず節目の列だけを読む文**では、台帳の行キーを読まずに節目キーだけを読む（そのため、同じ行に対する定義列の並行 `UPDATE` と競合しない）。`0` 件だった探索範囲も記録するため、「未終結行が `0` 件であることを確かめてから挿入する」2 つの並行トランザクションは片方が競合する。
* **背景処理の直列確認：** `ON EVENT` の写しと定期の自動発火は、コミットの直列化点でカーソル位置・`TASK` と上流オブジェクトの同一性・元イベントまたは親行の存在を一度に確かめ、`TRUNCATE`・`PURGE TENANT`・親行変更と重なった準備結果は破棄して読み直す（同じイベントの二重写しや消去後の書き戻しは起きない）。初回貸出時の控え読み取りも `UPDATE` と直列に扱う。

| 書き込みトランザクションが読んだもの | 貸出・`Renew`・`NAK`・`DEFER`（節目不変） | 同じ行の節目の列の変化（次世代開始を含む） | 同じ行の `UPDATE` | 同じ行への依頼 | 別の行への書き込み |
| --- | --- | --- | --- | --- | --- |
| **定義列のみ（主キー 1 件）** | 競合しない | 競合しない | **競合する** | **競合する** | 競合しない |
| **節目の列のみ（主キー 1 件）** | 競合しない | **競合する** | 競合しない（定義列も読んだときだけ競合） | **競合する** | 競合しない |
| **範囲や条件での探索** | 競合しない | 節目の列も読んだときだけ競合 | **競合する** | **競合する** | 探索範囲に出入りする行、使用索引値、読んだ行の定義列変更と競合 |
| **貸出の列** | 参照不可（`INVALID_REQUEST`） | 同左 | 同左 | 同左 | 同左 |

`Query` および `read_only = true` の読み取り専用トランザクションは、上のいずれとも競合しない。

## `receipt` と `guards`

ワーカーが決着の前に業務テーブルへ途中経過を書くトランザクションにも、「この貸出がまだ自分に属している」ことの証明（`guards`）を添付できる（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に加える）。

* `ExecuteTxRequest` と対話型 `BeginTx` は `repeated Guard guards`（各要素は `{ string task; string receipt; }`）を受け付け、`ExecuteTxResponse` と `CommitTxResult` は `optional bool guards_held` を返す。
* `guards` に含まれる `receipt` が 1 つでも無効であれば、コミットの直列化点でトランザクション全体を `RECEIPT_INVALID` によりアボートする。各 `task` に対する `CONSUME` 権限を要し、`100` 件を超える指定は `SIZE_LIMIT_EXCEEDED`、存在しない `TASK` 名は `OBJECT_NOT_FOUND`、別区画の `receipt` は `TENANT_MISMATCH`、`read_only = true` との併用は `INVALID_REQUEST` とする。
* **書き込みのないトランザクションでも必ず検査する：** `0` 行にしか一致しなかった `UPDATE` や確認用の `SELECT` だけからなる `ExecuteTx` に `guards` を付けた場合も、「書き込みがなければ検証を省略する」短絡より前に直列化点で `guards` を検査する（期限切れワーカーの確認読み取りに成功を返さないためである。読み取りのみの `ExecuteTx` にも `guards` を付けられる一方、`idempotency_key` は付けられない）。
* 決着の SQL 文は `ACK ON <task> $receipt`、`NAK ON <task> $receipt [DELAY <式>] [REASON <式>]`、`DEFER ON <task> $receipt DELAY <式> [REASON <式>]`、`TERM ON <task> $receipt [REASON <式>]` の 4 つとし、`DELAY` は `0` 以上 `24 時間` 以下、`REASON` は `1 KiB` までとする。決着の `receipt` も `guards` と同じ直列化点で検査する。
* `TASK` の `receipt` は、DB の歴史（DB ID と歴史 ID）、行、世代（`_task_id`）、貸出、およびテナントの遮断番号（`fence_epoch`）に結び付く。`DELETE` 後に同じ主キーで再挿入された行、次の世代、遮断後のテナント、および `osmia restore`・`osmia clone`・`osmia takeover` 後の DB には前の `receipt` は通用しない。`ack_wait` の予定時刻を過ぎていても、期限切れ遷移のエントリが確定する前であれば有効とする。
* `'CANCELLING'` の行に対する `ACK`・`guards`・`Renew` は `RECEIPT_INVALID`（`metadata` の `receiptCause = "cancel_requested"`、`guards_held = false`）で拒否し、`NAK`・`DEFER`・`TERM` はワーカーからの返却として受け付けて直ちに打ち切り規則へ進める。

### 冪等キーとの関係

`idempotency_key` を伴うトランザクションの検査順序は、**① 権限 → ② 遮断状態（`Fence`）→ ③ 冪等キーの記録照合 → ④ `guards` と決着の `receipt`** とする（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。

* 冪等キーの記録を `receipt` より先に照合するのは、応答を失った `ACK` の再送に対して自身の `ACK` で消費済みになった `receipt` を `RECEIPT_INVALID` にせず「すでに成功していた（`replayed = true`）」と返すためである。
* 記録が見つかった場合は文を再実行せず最初の応答を `replayed = true` で返し、リクエストに `guards` または `TASK` の決着が含まれていたときは、リーダーの現在の確定状態（取消・遮断・歴史変更を含む。期限切れ遷移の確定前なら有効）に照らしてすべての証明が今も有効なら `guards_held = true`、1 つでも無効なら `guards_held = false` を応答に付ける（`guards` も決着もないリクエストでは `guards_held` を付けない）。`guards_held` は応答時点の事実であり、次の書き込みでは改めて検査する。
* **冪等キーのリクエスト照合からの除外と単独パラメータ規則：** リクエスト内容の照合ハッシュには、`guards`、`TASK` 決着文の `<receipt>` パラメータ値、および [`after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) を含めない（再配信で `receipt` が変わっても `IDEMPOTENCY_KEY_REUSED` にならないようにするため）。`TASK` 決着文の `<receipt>` は単独の `$<名前>` パラメータで書かなければならず、**そのパラメータ名を同じリクエストの他の箇所（他の文や列への代入など）で参照した場合は `INVALID_REQUEST`** とする（照合対象外の値が業務列に書き込まれるのを構造で防ぐ）。

| 冪等キー記録 | 現在の証明 | サーバーの応答 | 公式 SDK（`TASK` ワーカー）の動き |
| --- | --- | --- | --- |
| なし | 有効 / 無効 | 実行して確定 / `RECEIPT_INVALID` で無副作用に拒否 | ハンドラを継続 / ハンドラを停止 |
| あり（途中の書き込み `t.Tx`） | 有効 / 無効 | 最初の応答（`replayed = true`）と `guards_held`（`true` / `false`） | `true` なら継続、`false` ならハンドラを停止 |
| あり（決着 `t.AckTx` 等） | どちらでも | 最初の応答（`replayed = true`）と `guards_held` | その決着は完了済みとして扱い、**別の決着を追加送信しない** |

* **公式 SDK の `TASK` ワーカー契約：** `NewTaskWorker` / `NewFailedTaskWorker` のハンドラに渡すハンドル `t` は、同一区画の読み取り（`QueryOne` など）にも渡せ、同一区画の途中書き込み `t.Tx`、完了書き込み `t.AckTx`（補償では `f.CompensateTx`）、待ち時間・理由を指定できる失敗 `t.Nak`、先送り `t.Defer`、および再試行しない失敗（理由指定可）の `t.Term` を提供し、すべて自動で `guards` または決着を添付する（`t.Tx`・`t.AckTx`・`f.CompensateTx` はいずれも文 `Step` を並べて 1 回の `ExecuteTx` で送る形に統一し、途中の `SELECT` 結果で分岐したい場合だけ `guards` を付けた対話型トランザクションを使う。証明なしで同一区画に書く `Scope()` は `TASK` ハンドラには設けない）。SDK が自動生成する冪等キーには操作種別・`_task_id`・向き（`WORK` / `COMPENSATE`）を含め、決着および無名の途中書き込みには貸出ごとの識別子も含める（1 回目の `NAK` 記録が 2 回目の `NAK` を短絡しないため）。再試行を跨いで 1 回にしたい途中書き込みには手順名を付けて `_task_id` と手順名から冪等キーを導出する（冪等キーは既定で 1 時間、長くても 7 日で切れる。それより長く、または `REDRIVE` を越えて 1 回だけにするなら、業務 `TABLE` に一意な記録を書く）。

## `Pull`・`Consume`・`Renew`

`TASK` の受信と期限延長には、単発取得の `Pull` RPC、双方向ストリームの `Consume` RPC、および WAL に書かない一括延長の `Renew` RPC を使う（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に加える）。

* **`Pull` と `Consume`：**
  * `Pull(PullRequest) returns (PullResponse)` は 1 回の RPC で仕事を取得する（サーバーレス等の非常駐ワーカー向け）。`task`、任意の `tenant`、`role`（`WORK` または `COMPENSATE`）、`max_tasks`（`1`〜`100`）、`max_wait`（`0s`〜`30s`）、および任意の `fence_token` を受け付ける。常駐ワーカー向けの `Consume`（`SubscribeInit`）も `TASK` に対して同じ `role`（`WORK` / `COMPENSATE`）と任意の `fence_token`（`tenant` 指定必須、当該遮断が解除されればストリーム終了）を受け付ける。範囲外の引数はどちらも `INVALID_VALUE` とする。
  * どちらも同じ 7 つの配り方の門を通り、同じ配信情報（`receipt`・`_task_id`・`_gen`・`_seq`［`ON EVENT` と定期の `TASK`］・`_scheduled_at`［定期の `TASK`］・`role`・各種回数・`ack_wait`・利用者定義列・`_headers`・`_caused_by`・および貸出コミットの [`stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp)）を返す。
  * `max_tasks` は上限であり、`Pull` も `Consume` も 1 回の貸出コミットの書き込み全体（初回貸出時の値の控えを含む）がトランザクション書き込み上限 `64 MiB` に収まる範囲（`Pull` では応答サイズ上限 `64 MiB` にも収まる範囲）で区切って貸し出し、見送った行の回数やクレジットは次の貸出コミットへ残す。`tenant` を指定しない `Pull` は `max_tasks` を要求クレジットとしてシャード間の公平配分に参加し、シャードの巡回開始位置を要求ごとにリセットしないことで偏りを防ぐ。通信断で応答が失われた貸出は `ack_wait` 経過後に再試行となり配信回数を `1` 消費する（応答の喪失が繰り返されると、ワーカーが一度も受け取らないまま試行上限に達して `'DEAD'` になりうる）。
* **`Renew` と `_due_at` の限界：**
  * `Renew(RenewRequest) returns (RenewResponse)` は `{ task, tenant, receipt, fence_token }` を `1`〜`1,000` 件まとめて受け付け、項目ごとの成否を返す。受け付けた時点からその貸出の `ack_wait` だけリーダーのメモリ上の期限を延ばし、**WAL には書き込まない**（リーダー交代時は単調経過時間の規則 3 により貸出時の `ack_wait` を最初から数え直すため、メモリ上の延長が消えても元の `ack_wait` より早く切れることはない）。
  * **`_due_at` の限界：** `Renew` は WAL と KV を書き換えないため、`SELECT` で見える貸出中の `_due_at` は貸出開始時点で決めた時刻のまま動かず、`_due_at < NOW()` は期限切れを意味しない。貸出が切れたかどうかは `_delivery_state` で判定する。

## `FENCE TENANT`・`PURGE TENANT`・復元と引き継ぎ

### `FENCE TENANT` と `PURGE TENANT`

* **減らない遮断番号 `fence_epoch`：** DB はテナントごとに単調増加する番号 `fence_epoch` を、現在遮断中の一覧（[`system.tenant_fences`](system-views.ja.md#systemtenant_fences)）とは独立した小さな永続記録として保持する。新しい遮断のたびに `1` 増やすだけ（同一 `fence_token` の再送では増えない）なので、貸出中の件数によらず $O(1)$ で確定し、`UNFENCE TENANT` や `PURGE TENANT` の後も消さずに残す。
* **`TASK` に対する遮断の振る舞い（無効化と元の期限までの待機）：** `TASK` に対して `FENCE TENANT` が行うことは、古い `fence_epoch` の `receipt` を無効にすること（`ACK`・`guards`・`Renew` を拒否）と、その貸出を**元の期限までの期限待ち**にすることの 2 つであり、仕事の向き（本処理か補償か）は変えない。
  * **元の期限が過ぎるまで次の貸出を始めない：** `receipt` を無効にしても古いワーカーが外部で期限まで動いている可能性があるため、元の期限が過ぎるまでその行の次の貸出（本処理も補償も）を始めない。
  * 期限待ちの間もその行は**貸出中と同一**に扱う（`_delivery_state` は `'RUNNING'` または `'COMPENSATING'` のまま、新規依頼は次として待ち、本処理への `CANCEL TASK` は `'CANCELLING'` にし、`DISMISS TASK` は `INVALID_STATE` で拒否し、`ORDERING KEY` も解放しない）。
  * 元の期限（同一リーダー中は最後の `Renew` 期限、リーダー交代・再起動時は貸出時の `ack_wait` の再計測、`PAUSE BACKGROUND` 中は停止）が過ぎたら通常の期限切れ規則に従って遷移し、このとき配信または補償の回数を **`1` だけ戻す**（同一貸出が複数回遮断されても戻すのは 1 回限り）。
* **遮断して空にしてから `PURGE TENANT` で消す手順：**
  1. `FENCE TENANT` で通常の読み書き、新規貸出、`ON EVENT` の写し、定期発火を止める。
  2. 残っている仕事を `TASK` ごとに片付ける。(a) 最後まで処理する場合は有効な `fence_token` を付けた保守の `Pull` / `Consume` で処理する（`ON EVENT` の `TASK` では保守受信中だけその区画の写しも進む）。(b) 引き継いで閉じる場合は残すべき義務を業務 `TABLE` から別区画へ引き継いだうえで `DISMISS TASK` で閉じ、不要なイベントは `TRUNCATE EVENT` で消す（[退会：Global で決め、引き継いでから消す](#退会global-で決め引き継いでから消す)）。
  3. `PURGE TENANT` で消す。`FORCE` なしでは未完了の `TASK`・未写しの `EVENT` が残っていれば `TENANT_NOT_DRAINED` で拒否し、`TASK` と `EVENT` に関する `pendingCategory` は **`'active'`（`'PENDING'`・`'CANCELLING'`・`'FAILED'`）→ `'dead'`（`'DEAD'`）→ `'unexpanded'`（`ON EVENT` でまだ写していないイベント）** の固定順で検査する（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。`PURGE TENANT FORCE` は検査を行わず、`TASK` の行・控え・写し位置・発火カーソルおよび `EVENT` を一括消去する（`fence_epoch` は保持する）。
  4. `UNFENCE TENANT` で遮断を解く（3 と同じトランザクションに並べられる）。

### 復元、複製、引き継ぎ

* [`osmia restore`](operations.ja.md#バックアップと復元) は既定で背景処理を静止した状態（`background_paused = TRUE`）のデータディレクトリを作成し（`osmia clone` と同じ）、状態確認後に `RESUME BACKGROUND` で再開する。[`osmia takeover`](operations.ja.md#引き継ぎ) は既定では静止起動にしない。
* `osmia restore`・`osmia clone`・`osmia takeover` のいずれでも DB の歴史が切り替わるため、前の歴史の [`stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) と **`TASK` の `receipt` はすべて無効になる**。切り口時点で貸出中だった `TASK` の行は、上の遮断時と同じ期限待ちとして扱い（起動時から貸出時の `ack_wait` を数え直し、配信・補償の回数を 1 回だけ `1` 戻す）、定期発火は再開コミットより後の予定から出す。切り口より後に外部システムで完了していた仕事は再実行されうる。

## シャードを跨ぐ仕事

### 基本原則（ワーカーが歩く）

`TASK` と `EVENT` では、DB がシャードを跨いで仕事やイベントを転送することはせず、別のシャードは外部決済 API やオブジェクトストレージと同じ「区画の外の相手」として扱う。

1. 仕事（`TASK` の行）は、その仕事を発生させたトランザクションと同じ区画に置き、業務 `TABLE` の更新と同一トランザクションで原子的に確定させる。
2. ワーカーは仕事を受け取り、相手区画に対して通常のトランザクションを開いて書き込み、元の区画へ戻って `ACK` する。
3. `ACK` の前にワーカーが停止すると同じ書き込みが再実行されるため、相手区画への書き込みは**主キー（`ON CONFLICT`）または版番号（`WHERE version < $version`）で必ず冪等にする**。

* 相手区画が `TENANT_FENCED` や `DISK_FULL` で一時的に書き込めないときは `DEFER` で待機し、相手ごとに主キーを 1 つに設計すれば何度更新が重なっても 1 相手 1 行に合流する。
* 自区画の `receipt`（`guards`）は別シャードでは照合できないため、公式 SDK は同一区画の `t.Tx` と別区画への `t.Remote(<テナント>)` / `t.RemoteGlobal()` をメソッド名で明確に区別し、両者の間で [`after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp) を自動伝播する（区画を跨げるのは相手テナント型の `ANY TENANT` と対象テーブル権限を持つワーカーのみであり、利用者向け JWT は引き続き単一テナントに縛られる）。

### 退会：Global で決め、引き継いでから消す

退会時に引き継ぐべき金銭等の義務は、課金前と返金待ちが混在する `TASK` の状態からではなく**業務 `TABLE` の状態**（例：`billing.orders` の `'CHARGING'`・`'VOIDING'`・`'REFUNDING'`）から決める。

```sql
-- すべて Global Shard：事実は TABLE、仕事は TASK に置く
CREATE TABLE ops.workspaces (
  workspace_id billing.workspace_id,
  status       STRING,
  PRIMARY KEY (workspace_id)
);

CREATE TABLE ops.closing_payments (
  workspace_id billing.workspace_id,
  order_id     INT64,
  payment_id   STRING,
  order_status STRING,
  paid_amount  Nullable(DECIMAL(12, 2)),
  result       Nullable(STRING),
  PRIMARY KEY (workspace_id, order_id)
);

CREATE TASK ops.settle_payment (
  workspace_id billing.workspace_id,
  order_id     INT64,
  PRIMARY KEY (workspace_id, order_id)
);

CREATE TASK ops.close_workspace (
  workspace_id billing.workspace_id,
  PRIMARY KEY (workspace_id)
) SET max_defer = 1000;

CREATE TASK ops.erase_files (
  workspace_id billing.workspace_id,
  purged_at    TIMESTAMP,
  PRIMARY KEY (workspace_id)
) SET max_defer = 1000;

-- 退会受付（1 トランザクション、1 文目に assert: matched_eq = 1）
UPDATE ops.workspaces SET status = 'CLOSED' WHERE workspace_id = $w AND status = 'ACTIVE';
INSERT INTO ops.close_workspace (workspace_id) VALUES ($w);

-- (1) 遮断中のテナントから未決着の支払い義務を 500 件ずつ読む
SELECT order_id, payment_id, status, paid_amount
FROM billing.orders
WHERE status IN ('CHARGING', 'VOIDING', 'REFUNDING')
  AND payment_id IS NOT NULL
  AND order_id > $after
ORDER BY order_id
LIMIT 500;

-- (2) Global Shard に事実と精算の仕事を 1 トランザクションで写す
INSERT INTO ops.closing_payments (workspace_id, order_id, payment_id, order_status, paid_amount)
  SELECT $w, u.order_id, u.payment_id, u.status, u.paid_amount
  FROM unnest($page) AS u(order_id INT64, payment_id STRING, status STRING, paid_amount Nullable(DECIMAL(12, 2)))
  ON CONFLICT (workspace_id, order_id) DO NOTHING;
INSERT INTO ops.settle_payment (workspace_id, order_id)
  SELECT p.workspace_id, p.order_id
  FROM ops.closing_payments AS p
  WHERE p.workspace_id = $w AND p.result IS NULL AND has($ids, p.order_id)
  ON CONFLICT (workspace_id, order_id) DO NOTHING;

-- (3) テナントの TASK を読んだ世代（_task_id）だけ 500 件ずつ閉じる（2 文目に assert: matched_eq = 読んだ件数）
SELECT _task_id FROM billing.charge_order WHERE _settled_at IS NULL ORDER BY order_id LIMIT 500;
DISMISS TASK billing.charge_order
  WHERE _settled_at IS NULL AND has($task_ids, _task_id)
  ORDER BY order_id
  LIMIT 500;
```

```go
osmia.NewTaskWorker(db, "ops.close_workspace", func(ctx context.Context, t *osmia.Task[CloseWorkspace]) error {
	// 遮断のトークンは、秘密鍵と ID から毎回同じ値を作る。再配信でも自分の遮断を続けられる
	ws := t.Remote(osmia.Tenant("billing.workspace_id", t.Row.WorkspaceID)).WithFence(fenceToken(t.Row.WorkspaceID))
	err := ws.Exec(ctx, `FENCE TENANT`, nil)
	if osmia.HasReason(err, "TENANT_FENCED") {
		return t.Defer(ctx, 30*time.Minute)
	}
	if err != nil {
		return err
	}
	if err := handOverPayments(ctx, t, ws); err != nil {
		return err
	}
	if err := ws.Exec(ctx, `TRUNCATE EVENT billing.order_paid`, nil); err != nil {
		return err
	}
	for _, task := range tenantTasks {
		err := closeTask(ctx, ws, task)
		if osmia.HasReason(err, "INVALID_STATE") {
			return t.Defer(ctx, time.Minute)
		}
		if err != nil {
			return err
		}
	}
	if err := ws.Tx(ctx, osmia.Step(`PURGE TENANT`, nil), osmia.Step(`UNFENCE TENANT`, nil)); err != nil {
		return err
	}
	return t.AckTx(ctx, osmia.Step(`INSERT INTO ops.erase_files (workspace_id, purged_at) VALUES ($w, NOW())
		ON CONFLICT (workspace_id) DO NOTHING`, osmia.Params{"w": t.Row.WorkspaceID}))
})
```

* `_task_id` で読んだ世代だけを `DISMISS TASK` して確定後に再読取するため、待っていた次世代が始まっても次の周回で閉じられ、遮断中は新規依頼が入らないため必ず有限回で収束する（次が待つ間 `_gen` はすでに次世代番号を指すため照合には `_task_id` を使う）。
* **途中で落ちても、最初から行えばよい：** 引き継ぎは主キーで 1 回になり、済んだ支払いは `result` が入っているため仕事を作り直さない。`500` 件ずつ小分けにするのは、応答と書き込みの上限（`64 MiB`）および読んだ範囲の上限（`4 MiB`）を超えないためである。
* **支払いの結果は `payment_id` で外部決済先に問い合わせて決める：** `ops.settle_payment` ワーカーは、`order_status` が `'CHARGING'` なら外部で確定済みかを照会して売上確定または取消にし、`'VOIDING'` と `'REFUNDING'` なら `payment_id` から導出した外部冪等キーで取消または返金を行う（テナント側の古いワーカーが同時に動いていても 1 回に収束し、結果が確定しない間は `result` を `NULL` のまま残して運用者に見せる）。
* 外部ストレージ上のテナント実体を消す `ops.erase_files` ワーカーは、固定日数の遅延ではなく [`system.server`](system-views.ja.md#systemserver) の `backup_restorable_from` が `purged_at` より後になるまで 1 日ずつ `DEFER` してから削除する（退会処理自体の遅延で保持期間内のバックアップが実体を失う事故を防ぐ）。

### 顧客から店舗への反映（合流）

```sql
CREATE TENANT TYPE account.customer_id AS UUID;
CREATE TENANT TYPE shop.shop_id AS UUID;

CREATE TABLE account.profiles (
  customer_id account.customer_id,
  one         INT64 DEFAULT 1,
  name        STRING,
  version     INT64,
  PRIMARY KEY (one),
  CHECK (one = 1)
) TENANT KEY (customer_id);

CREATE TABLE shop.card_holders (
  customer_id account.customer_id,
  shop_id     shop.shop_id,
  PRIMARY KEY (shop_id)
) TENANT KEY (customer_id);

CREATE TASK shop.sync_card (
  customer_id account.customer_id,
  shop_id     shop.shop_id,
  version     INT64,
  PRIMARY KEY (shop_id)
) TENANT KEY (customer_id)
  CANCEL IF ABSENT (@shop.card_holders<shop_id>(shop_id))
  SET max_defer = 1000;

CREATE TABLE shop.customers (
  shop_id     shop.shop_id,
  customer_id account.customer_id,
  name        Nullable(STRING),
  version     INT64 DEFAULT 0,
  PRIMARY KEY (customer_id)
) TENANT KEY (shop_id);

-- 顧客の名前変更（顧客区画の 1 トランザクション）
UPDATE account.profiles SET name = $name, version = version + 1 WHERE one = 1;
INSERT INTO shop.sync_card (shop_id, version)
  SELECT h.shop_id, (SELECT p.version FROM account.profiles AS p WHERE p.one = 1)
  FROM shop.card_holders AS h
  ON CONFLICT (shop_id) DO UPDATE SET version = excluded.version;
```

```go
osmia.NewTaskWorker(db, "shop.sync_card", func(ctx context.Context, t *osmia.Task[SyncCard]) error {
	p, err := osmia.QueryOne[Profile](ctx, t, `SELECT name, version FROM account.profiles WHERE one = 1`, nil)
	if err != nil {
		return err
	}
	err = t.Remote(osmia.Tenant("shop.shop_id", t.Row.ShopID)).Exec(ctx, `UPDATE shop.customers
		SET name = $name, version = $version WHERE customer_id = $customer AND version < $version`,
		osmia.Params{"name": p.Name, "version": p.Version, "customer": t.Tenant().ID})
	if osmia.HasReason(err, "TENANT_FENCED", "DISK_FULL") {
		return t.Defer(ctx, 30*time.Minute)
	}
	return err
})
```

* ハンドラ実行時に最新の `account.profiles` を読み、相手側では `version < $version` で古い上書きを防ぎ、処理中に次の更新が来ても `ACK` 後に次世代が 1 回だけ配信される（写しを無効化する際は行を `DELETE` せず最大の版番号を付けてトゥームストーン化する）。

### 全テナントの集計

```sql
-- すべて Global Shard
CREATE TABLE finance.daily_sales (
  day          DATE,
  workspace_id billing.workspace_id,
  amount       DECIMAL(18, 2),
  PRIMARY KEY (day, workspace_id)
);

CREATE TASK finance.start_day
  ON SCHEDULE
  SET schedule = cron('0 2 * * *', 'UTC');

CREATE TASK finance.collect_day (
  day          DATE,
  workspace_id billing.workspace_id,
  PRIMARY KEY (day, workspace_id)
) SET max_defer = 1000;

-- start_day ワーカー：対象テナントごとに 1 行へ展開して同一トランザクションで ACK する（$day は、受け取った _scheduled_at から作る）
INSERT INTO finance.collect_day (day, workspace_id)
  SELECT $day, w.workspace_id
  FROM ops.workspaces AS w
  WHERE w.status = 'ACTIVE'
  ON CONFLICT (day, workspace_id) DO NOTHING;

-- collect_day ワーカー：(a) t.Remote(テナント) で集計値を読む
SELECT coalesce(sum(amount), 0) AS amount FROM billing.orders WHERE paid_day = $day;

-- (b) t.AckTx（Global Shard）で合計値を冪等に上書きし ACK と同時確定する
INSERT INTO finance.daily_sales (day, workspace_id, amount)
  SELECT $day, w.workspace_id, $amount
  FROM ops.workspaces AS w
  WHERE w.workspace_id = $w AND w.status = 'ACTIVE'
  ON CONFLICT (day, workspace_id) DO UPDATE SET amount = excluded.amount;
```

### 全件が終わるのを待つ（同一区画内の合流）

```sql
CREATE TASK report.part (
  workspace_id billing.workspace_id,
  batch_id     UUID,
  part_no      INT64,
  PRIMARY KEY (batch_id, part_no)
) TENANT KEY (workspace_id);

CREATE TASK report.finish (
  workspace_id billing.workspace_id,
  batch_id     UUID,
  parts        INT64,
  PRIMARY KEY (batch_id)
) TENANT KEY (workspace_id)
  SET max_defer = 1000;

-- 子タスクの t.AckTx 内（1 文で条件付き起床と ACK をまとめる）：未終結の兄弟が 0 件のときだけ親タスクを即時起床させる（count(*) 全件走査は使わない）
INSERT INTO report.finish (batch_id, parts)
  SELECT $batch, $parts
  WHERE NOT EXISTS (
    SELECT 1 FROM report.part
    WHERE batch_id = $batch AND part_no != $me AND _settled_at IS NULL
  )
  ON CONFLICT (batch_id) DO UPDATE SET parts = excluded.parts;
```

* 親タスク（`report.finish`）は子タスク（`report.part`）と同じ最初のトランザクションで先に挿入しておく。親のワーカーも上と同じ `SELECT ... WHERE batch_id = $batch AND _settled_at IS NULL LIMIT 1` を実行し、未終結の子が 1 件でも残っていれば `DEFER` で `5 分` 後に確かめ直す（子の起床通知は遅延を減らすための合図にすぎず、正しさはすべて親ワーカーが担う）。`'DEAD'` の子がいる間も `_settled_at IS NULL` のため親は待ち続け、運用者が `REDRIVE TASK` または `DISMISS TASK` で子を片付けると進む。

### 外部の課金と補償

決済番号、確定金額、および返金義務は注文テーブル `billing.orders` に保持する（`'CHARGING'` → `'PAID'` → `'REFUNDING'` → `'REFUNDED'`；課金途中の取消は決済番号未発行なら `'CANCELLED'`、発行済みなら `'VOIDING'` → `'CANCELLED'`；課金断念時は `'FAILED'`）。

```sql
CREATE TASK billing.refund_order (
  workspace_id billing.workspace_id,
  order_id     INT64,
  payment_id   STRING,
  amount       DECIMAL(12, 2),
  PRIMARY KEY (order_id)
) TENANT KEY (workspace_id)
  SET max_deliver = 100;

-- 注文の受付（1 トランザクション）
INSERT INTO billing.orders (order_id, status, amount) VALUES ($id, 'CHARGING', $amount);
INSERT INTO billing.charge_order (order_id, amount) VALUES ($id, $amount);

-- 注文の取消（1 トランザクション、1 文目に assert: matched_eq = 1；3 文目の <対象の注文 ID> は 1 文目の $id と同じ値）
UPDATE billing.orders
  SET status = CASE
    WHEN status = 'PAID' THEN 'REFUNDING'
    WHEN payment_id IS NULL THEN 'CANCELLED'
    ELSE 'VOIDING'
  END
  WHERE order_id = $id AND status IN ('CHARGING', 'PAID');
INSERT INTO billing.refund_order (order_id, payment_id, amount)
  SELECT o.order_id, non_null(o.payment_id), non_null(o.paid_amount)
  FROM billing.orders AS o
  WHERE o.order_id = $id AND o.status = 'REFUNDING';
CANCEL TASK billing.charge_order WHERE order_id = <対象の注文 ID>;
```

```go
osmia.NewTaskWorker(db, "billing.charge_order", func(ctx context.Context, t *osmia.Task[ChargeOrder]) error {
	pi, err := stripe.CreateIntent(ctx, t.Row.Amount, t.ID().String())
	if err != nil {
		return err
	}
	if err := t.Tx(ctx, osmia.Step(`UPDATE billing.orders SET payment_id = $pi WHERE order_id = $id AND status = 'CHARGING'`,
		osmia.Params{"pi": pi, "id": t.Row.OrderID}).AssertMatchedEq(1)); err != nil {
		return err
	}
	// 再試行で 2 回呼ばれる。確定済みの pi は成功として返すように書く
	if err := stripe.Confirm(ctx, pi); err != nil {
		return err
	}
	return t.AckTx(ctx, osmia.Step(`UPDATE billing.orders SET status = 'PAID', paid_amount = $amount, paid_day = $day
		WHERE order_id = $id AND status = 'CHARGING'`, paid(t.Row)).AssertMatchedEq(1))
})

osmia.NewFailedTaskWorker(db, "billing.charge_order", func(ctx context.Context, f *osmia.FailedTask[ChargeOrder]) error {
	o, err := osmia.QueryOne[Order](ctx, f, `SELECT payment_id FROM billing.orders WHERE order_id = $id`, osmia.Params{"id": f.Row.OrderID})
	if err != nil {
		return err
	}
	if o.PaymentID != nil {
		if err := stripe.CancelOrRefund(ctx, *o.PaymentID); err != nil {
			return err
		}
	}
	return f.CompensateTx(ctx, osmia.Step(`UPDATE billing.orders
		SET status = CASE WHEN status = 'VOIDING' THEN 'CANCELLED' ELSE 'FAILED' END
		WHERE order_id = $id AND status IN ('CHARGING', 'VOIDING')`, osmia.Params{"id": f.Row.OrderID}))
})
```

* 注文の取消トランザクションと `charge_order` の `AckTx` は同じ `billing.orders` 行を更新するため Serializable OCC で必ず直列化され、先に `'PAID'` になっていれば `refund_order` が、そうでなければ `charge_order` の補償ワーカー（`NewFailedTaskWorker`）が排他的に後始末を担う。
* `billing.refund_order` のワーカーは、`_task_id` ではなく `payment_id` から作った冪等キーで返金し、`t.AckTx` で注文を `'REFUNDED'` にする（`ops.settle_payment` と同じキーなので、両方が動いても返金は 1 回になる）。

## 設計上の限界と運用上の注意

* **外部副作用の最後の 1 回：** 期限切れや遮断の直前に外部 API を呼び始めたワーカーは外部で完了しうるため、外部決済前に識別子を `t.Tx` で業務 `TABLE` に記録し、補償時は外部へ照会して決める。
* **シャード横断の少なくとも 1 回実行と `after_stamp`：** 相手区画の更新に `version < $version` 等を付け忘れると遅延ワーカーが新しい値を上書きしうる。また `after_stamp` を伝播しない独自クライアントでは PITR 復元時に限りシャード間の因果逆転が生じうる。
* **PITR 復元と `_task_id`：** `ON EVENT` の写しや定期発火より前の時点へ復元すると、同じイベントや予定から異なる `_task_id` の行が作られる。外部で復元を跨いで永久に 1 回にする場合は元イベントの `_event_id` または業務 `TABLE` の決済番号を外部冪等キーに使う。
* **取消・遮断の完了待ち：** `CANCEL TASK` と `FENCE TENANT` は進行中貸出の期限満了（リーダー交代時は再計測）を待つため即座には完了せず、コンテキストのキャンセルを無視して動き続けるワーカープロセス自体は DB からは強制停止できない。
* **合流による中間値の省略と継続依頼・デバウンス：** 同一主キーへの `DO UPDATE` 合流では最新値で 1 回だけ実行され中間値は届かない（各回が独立に必要なら主キーに回番号を含めるが、相手が長く止まると行が増えて容量上限に当たる）。また依頼が連続すると試行回数が `0` にリセットされ再試行待機も飛ばすため `'DEAD'` に到達せず、`DELIVER AT` によるデバウンスも新しい依頼で未来へ延長され続ける限り発火しない。`DO UPDATE` は同値でも仕事を起動するため、値の訂正のみには `UPDATE` を使う。
* **控えに残る値と明示破棄：** `UPDATE` で個人情報を伏せても進行中世代の控えは世代終結まで変わらない。また `DISMISS TASK`・`dead_max_age`・`DROP TASK`・`TRUNCATE TASK FORCE` は未完の補償を破棄する明示操作・設定である。
* **時計の進みと `PURGE TENANT` 後のログの穴：** OS の時計が未来へ進むと `DELIVER AT` と定期発火は早く動き、進んでいた間に書かれた `EVENT` は時計を戻した後も長く残って同じ区画の後続イベントの `max_age` 削除を待たせる。また大量のイベントを持つテナントを `PURGE TENANT` で消すと、それより前の他テナントのイベントが消えるまでログの穴の記録が残り、以後の `EMIT` がわずかに遅くなりうる（`max_age` がなければ残る）。
* **退会後の遅延書き込み・大規模合流と Global 定期集中・補償ワーカー不在：** 退会（`PURGE TENANT`）後にアプリの遅延書き込みが届くとテナントデータが再作成されうるため、退会済みテナント ID は再利用せず `ops.workspaces` と照合する。大きなバッチの子が一斉完了する合流では末尾数件の OCC 再試行が増え、また全テナントを対象とする `ON SCHEDULE` の定期タスクは Global Shard に集まる（その速度上限は未計測である）。`max_compensate > 0` の `TASK` で補償ワーカーを起動していないと `'FAILED'` のまま滞留して後続依頼や同一 `ORDERING KEY` も待つため、[`system.task_stats`](system-views.ja.md#systemtask_stats) の最古 `'FAILED'` 経過時間にアラートを設定する。
