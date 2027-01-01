# TASK

`TASK` は、これから実行する仕事と、その結果を 1 行 1 仕事として持つ台帳のオブジェクトである。仕事が必要になれば `TASK` に行を入れる。DB がその行をアプリケーションのワーカーに貸し出し、失敗すれば再試行し、結果を同じ行に残す。待っている仕事、失敗した仕事、完了した仕事は、すべて同じ `TASK` を `SELECT` すれば見える。

* **`TASK` の終結した行は期限で消える作業記録である：** 支払いの識別子、確定した金額、返金の義務のように、後から業務の根拠になる事実は [`TABLE`](tables.ja.md) に保存する。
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
  [ ( { <列の定義> | <制約> | <既定の LINK> | INDEX (<列>) }, ... ) [ TENANT KEY (<列>) ] ]
  [ ON EVENT <event> [ START AT { LATEST | EARLIEST | TIMESTAMP <リテラル> } ]
  | ON TABLE <table> SCHEDULE (<列>)
  | ON SCHEDULE ]
  [ DELIVER AT (<列>) ]
  [ ORDERING KEY { (<列>, ...) | ALL } ]
  [ DELIVERING KEY (<列>, ...) ]
  [ CANCEL IF ABSENT (<リンク名>, ...) ]
  [ SET <項目> = <値>, ... ];
```

DDL は 3 層の構造に従う（[DDL の設定項目の書き方](schema-changes.ja.md#ddl-の設定項目の書き方)）。`(...)` の中に列・制約・リンク・索引を書き、閉じ括弧の後ろにスコープ・上流対象・配り方を並べ、最後に括弧のない `SET` を書く。`SET` の項目は [`system.tasks`](system-views.ja.md#systemtasks) の設定列と 1 対 1 に対応し、すべて `ALTER TASK <task> SET <項目> = <値>, ...` で変更できる。中間の句と主キーは作成後に変更できない。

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
  PRIMARY KEY (order_id),
  LINK ord (order_id) TO billing.orders
) TENANT KEY (workspace_id)
  CANCEL IF ABSENT (ord)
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

* **列・制約・索引・リンクの規則：**
  * 直接投入の `TASK` は、`TABLE` と同じ列（[`NULL`](types.ja.md#null) の非 `Nullable` コレクション不変条件を含む）・制約（`PRIMARY KEY`・`UNIQUE`・`CHECK`）・`AUTO_INCREMENT`・既定の非強制 [`LINK`](tables.ja.md#リンク)・単一列索引（`INDEX (<列>)`）を持てる。ただし、行の `TTL`、`SHARED`、および強制リンク `LINK ... ENFORCED` は持てない（`INVALID_REQUEST`）。
  * イベント（`ON EVENT`）および定期（行ごと：`ON TABLE ... SCHEDULE`）の `TASK` は、上流の [`EVENT`](events.ja.md) または親の `TABLE` と**同じ名前・同じ型**の列だけを並べ、DB が値を写す（上流に名前がなければ `OBJECT_NOT_FOUND`、型が異なれば `TYPE_MISMATCH`）。
    * `TENANT KEY` 付き対象では `TENANT KEY` の列を、行ごとの定期では親テーブルの主キーの列をすべて含めなければならない（`INVALID_REQUEST`）。
    * `PRIMARY KEY`、`DEFAULT`、生成列、`CHECK`、`UNIQUE`、`AUTO_INCREMENT` は書けない（`INVALID_REQUEST`。計算列が必要な場合は上流に生成列を置く）。
    * 既定の非強制 `LINK` は書ける。単一列索引 `INDEX (<列>)` は、固定長の型（`BOOL`、数値型、`UUID`、`TIMESTAMP`、`DATE`、`INTERVAL`、およびそれらを基底とする[名目型](types.ja.md#名目型)）の列にだけ張れる（`ALTER TASK ... ADD INDEX` も同じ。長い文字列等が索引キー上限 `4 KiB` を超えて写しや発火が止まるのを防ぐためである）。
  * 上流（`EVENT` または親 `TABLE`）と `TASK` は同じ種類の区画（同じテナント型の `TENANT KEY` どうし、またはどちらも Global Shard）に置く。異なるテナント型どうし、またはテナント付きと Global の組み合わせは `INVALID_REQUEST` とする（区画を跨ぐ購読は持たない）。`CREATE TASK ... ON EVENT` の上流には `EVENT` のみを指定でき、Stream 等を指定した場合は `INVALID_REQUEST` とする。
  * 1 行の大きさは、定義列と `_headers` の符号化値の合計で `1 MiB` までとする（超過時は `SIZE_LIMIT_EXCEEDED`。ワーカーが先読みして保持するメモリを抑えるためである。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。保持容量の数え方は、定義列と `_headers` の合計バイト数と `64` バイトのうち大きい方とする。
  * 主キー、`ORDERING KEY`、`DELIVERING KEY` の列、およびそれらを参照する生成列の元になる列は、`UPDATE` でも `ON CONFLICT ... DO UPDATE` でも変更できない（`INVALID_REQUEST`）。
* **変更と依存保護：**
  * 列・索引・制約・リンクの変更は `TABLE` と同じ規則（[変更できるもの](schema-changes.ja.md#変更できるもの)）に従う。既存の行の走査・バックフィルを要する変更は `StartJob` RPC の `START JOB ALTER TASK <task> <操作>` で実行し、[`system.jobs`](system-views.ja.md#systemjobs) の `object_type` は `'TASK'` となる。イベント購読と定期の `TASK` で後から写す列を `ADD COLUMN` した場合は、既存の行には `NULL`（または上流の追加時既定値）が入る。
  * `ON TABLE ... SCHEDULE` の親テーブル、その `SCHEDULE` 列と `TASK` が写している列、ならびに `CANCEL IF ABSENT` が参照するリンクとその参照先テーブルは、その `TASK` が存在する間は削除できず、対象列の改名と型の変更もできない（`DEPENDENTS_EXIST`）。`ON EVENT` が購読する `EVENT` と写している列の保護は[変更、削除、権限、観測](events.ja.md#変更削除権限観測)にある。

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
* **`SELECT *` の列範囲：** `TASK` に対する `SELECT *`（および `RETURNING *`）は**利用者定義の列だけ**を返す。システム列は列名を明示したときだけ読み取り対象になる。文が定義列と節目の列のどちらを読んで何と競合するかを、SQL 文の字面だけで一意に決めるためである。DB が付与する主キー `_seq` は、ページングで補う一意キー、`Watch` が求める決定論的順序、および `EXPLAIN` の主キー表示において利用者定義の主キーと同一に扱う。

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
  * `DISMISS TASK` は一度渡した行でも未完の補償を飛ばして `'DISMISSED'` に閉じる操作である（次の依頼が待っていればその次世代を始める）。通常の停止には `CANCEL TASK` を使う。
* **1 トランザクション内の適用順と対話型 2 回検査：**
  * 同一トランザクション内の依頼（`INSERT` / `DO UPDATE`）、専用 3 文、`DELETE`、`TRUNCATE TASK`、`PURGE TENANT` は、コミットの直列化点における最新の貸出状態に対して**書いた順に 1 文ずつ**適用する。1 文でも拒否されればトランザクション全体が取り消され、各ステップの件数・`assert`・`PURGE TENANT` の未完了検査もこの順の中間状態で決まる。一括の `ExecuteTx` は確定時点で判定するため、並行する貸出遷移とは競合しない。
  * **対話型 `Transaction` と `dry_run`：** 対話型 `Transaction` では各ステップの実行時点でスナップショットと先行ステップの仮結果から件数・`RETURNING`・`assert`・`INVALID_STATE` を返し、コミットの直列化点で最新の貸出状態に対して順に再適用する。再適用で禁止操作や `assert` 違反になればそのエラーを返し、成功しても先に返した件数・`RETURNING`・後続文から見えた結果と観測可能な食い違いがあればトランザクション全体を `TX_CONFLICT` でアボートする（対話型のみ、この食い違いのときだけ貸出の動きと競合する）。`dry_run = true` は仮適用のみを行い、コミット時に決まる節目の `RETURNING` 列は拒否する。
  * **同一トランザクション内の後続文からの節目列参照：** 依頼または専用 3 文を実行した後、同じトランザクションの後続文がその対象行の節目の列を読むと、古い仮値を黙って返さないため `INVALID_STATE` とする。ただし、定義列と、新しく `INSERT` した行のうちその文の時点で確定している節目の列（`_state = 'PENDING'`・`_gen = 1`・`_rerequested = FALSE`・`_task_id`・`_source`・`_headers`・`_seq` 等）は後続文から読める（コミット時刻に依存する `_created_at` と `_caused_by` の参照、および対話型でのコミット時確定節目列の `RETURNING` は `INVALID_REQUEST`）。なお、`RETURNING` にコミット時点で決まる節目の列を書けるのは一括の `ExecuteTx`（`dry_run = false`）だけであり、その文を適用した直後の値を返す。
* **手動投入（`ON EVENT`・定期 `TASK`）：** どの投入経路の `TASK` にも `INSERT` 権限があれば手動で行を挿入できる。`_seq` は `AUTO_INCREMENT` と同じ規則で区画ごとに自動採番し、`ON EVENT` では上流の番号を `_event_seq`（手動行では `NULL`）に分けて持つため上流の写しと主キーが衝突しない。手動 `INSERT` で `_seq` や `_event_seq` を指定すること、および `_seq` 主キーの `TASK` に `ON CONFLICT` を書くことはできない（`INVALID_REQUEST`）。
* **権限・一時停止・削除・`DISK_FULL`：**
  * `TASK` のオブジェクト権限は、`TABLE` と同じ `SELECT`・`INSERT`・`UPDATE`・`DELETE`・`TRUNCATE`・`JOB` に加え、`CONSUME`（`Pull`・`Consume`・`Renew`・決着・`guards`）、`CANCEL`（`CANCEL TASK`）、`REDRIVE`（`REDRIVE TASK`）、`DISMISS`（`DISMISS TASK`）、`PAUSE`（`PAUSE TASK` / `RESUME TASK`）の 11 種である（[権限](security.ja.md#権限)）。`CREATE TASK` には、名前空間の `CREATE`（リンクを張る場合は参照先テーブルの名前空間の `ALTER`）に加え、`ON EVENT` では上流 `EVENT` の `SUBSCRIBE`、`ON TABLE ... SCHEDULE` では親テーブルの `SELECT` 権限が要る。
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

* `CANCEL IF ABSENT (<リンク名>, ...)` は、本処理の行をワーカーへ貸し出す直前に、指定した各リンクが指す親テーブルの行が実在するかを主キー 1 点読み取りで確かめる。1 つでも不在であれば貸し出さずに打ち切り規則を適用する（まだ一度も渡していなかった行は `'DISMISSED'` になり、`_last_error` に `'parent absent: <リンク名>'` を記録する）。
* 一度渡した後の補償（`'FAILED'`）は親行が消えても止めず、補償の貸出時には親確認を行わない。補償が業務の行を読む場合は、その行を `DELETE` せず、状態の列で閉じる。
* 指定できるリンクは、同じシャード内のテーブルの主キーを指す既定の `LINK` に限る（`TENANT KEY` 付き `TASK` から `SHARED` テーブルへのリンクや、ユニーク制約を指すリンクは `INVALID_REQUEST`）。リンク元の構成列に `NULL` が含まれる行ではそのリンクの親確認を行わない。
* 親行が `DELETE` されても、その仕事の貸出順が回ってくるまでは `SELECT` 上 `_state = 'PENDING'` のまま見える（親が不在の行は `WHERE t.ord.order_id IS NULL` で検索できる。親を消して同じ主キーで作り直した場合は新しい親が存在するため仕事も渡される）。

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
