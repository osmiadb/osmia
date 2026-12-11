# Consumer

Stream・Consumer・Queue の関係およびイベントの流れは[オブジェクトと名前空間](objects.ja.md#streamconsumerqueueschedule)に、1 オブジェクト完結の競合ワークキューは[Queue](queues.ja.md)にある。DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)に、配信用の gRPC ストリームは[API](api.ja.md)にある。

## `CREATE CONSUMER`

```sql
CREATE CONSUMER [IF NOT EXISTS] <consumer> ON <stream>
  [START AT { LATEST | EARLIEST | TIMESTAMP <リテラル> }]
  [WITH (<項目> = <値>, ...)];
ALTER CONSUMER <consumer> SET (<項目> = <値>, ...);
```

```sql
CREATE CONSUMER billing_worker ON billing.invoice_paid WITH (
  max_inflight_per_tenant = 4,
  ack_wait                = '30 seconds',
  max_deliver             = 5,
  max_defer               = 100
);

CREATE CONSUMER billing_audit_projector ON billing.invoice_paid
  START AT EARLIEST WITH (
    max_inflight_per_tenant = 8,
    ack_wait                = '30 seconds'
  );

CREATE CONSUMER catalog_listener ON directory.plan_catalog_changed
  START AT TIMESTAMP '2026-04-01T00:00:00Z' WITH (
    max_inflight = 16,
    ack_wait     = '30 seconds'
  );
```

| 初期位置句（作成時のみ） | 意味 |
| --- | --- |
| `START AT LATEST`（既定） | Consumer を作成したコミットより後に見えるようになるイベントから受け取り始める |
| `START AT EARLIEST` | 購読先 Stream に保持されている最初の可視イベントから受け取り始める |
| `START AT TIMESTAMP <リテラル>` | `_visible_at` がその時刻（`TIMESTAMP` 形式の文字列リテラル）以降のイベントから受け取り始める |

| 設定項目 | 既定値 | 内容 |
| --- | --- | --- |
| `max_inflight_per_tenant` | `16`（`TENANT KEY` Stream のみ） | 1 つのテナントについて、同時に処理中にできるイベントの数（`1`〜`10,000`）。`TENANT KEY` を宣言した Stream の Consumer にだけ設定でき、グローバル Stream（`TENANT KEY` なし）の Consumer に指定した場合はエラー（`INVALID_REQUEST`）とする |
| `max_inflight` | `16`（グローバル Stream のみ） | グローバル Stream（`TENANT KEY` なし）の Consumer において、同時に処理中にできるイベントの数（`1`〜`10,000`）。グローバル Stream の Consumer にだけ設定でき、`TENANT KEY` を宣言した Stream の Consumer に指定した場合はエラー（`INVALID_REQUEST`）とする |
| `ack_wait` | `'30 seconds'` | 配信してから決着を待つ時間。過ぎたら `receipt` を失効させ、指数バックオフ付きで再配信する（`deliver_count` が `max_deliver` 以上なら DLQ へ移す） |
| `max_deliver` | `20` | 先送り後の再配信を除いた配信の最大回数。この回数以上に達し、最後の配信が `NAK` か期限切れで終わったら、DLQ へ移す |
| `max_defer` | `100` | `DEFER` で先送りできる最大回数。この回数以上に達した状態でさらに `DEFER` されたら、DLQ へ移す |
| `retry_delay_min` | `'1 second'` | 遅延未指定の `NAK` または `ack_wait` 期限切れの後、最初に再配信するまでの待ち時間 |
| `retry_delay_max` | `'5 minutes'` | 遅延未指定の `NAK` または `ack_wait` 期限切れの後の待ち時間の上限 |
| `dead_letter_max_age` | `NULL`（上限なし） | DLQ に移したイベントを保持する期間 |
| `dead_letter_max_size` | `NULL`（上限なし） | 1 シャードあたり DLQ に保持する容量の上限（テナント単位ではなくシャード単位の予算であり、超えたらそのシャード内で `_dead_lettered_at` の古い DLQ イベントから削除する） |
| `completed_max_age` | `'24 hours'` | [`completed_events(<consumer>)`](#完了したイベントの記録と因果リンク) に完了・隔離の記録を保持する期間。`'0 seconds'` を指定すると完了記録を保存しない（無制限の肥大化を防ぐため `NULL` は指定できない） |
| `completed_max_size` | `'64 MiB'` | 1 シャードあたり `completed_events(<consumer>)` に保持する完了記録の容量の上限。超えたらそのシャードの古い記録から削除する（`NULL` は指定できない） |

* 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* 作成時の一回限りの初期位置指定 `START AT` を `WITH (<項目> = <値>, ...)` の外へ分離しているため、`WITH (<項目> = <値>, ...)` に書ける 10 項目（各 Consumer では `max_inflight_per_tenant` と `max_inflight` の一方を含む 9 項目）はすべて永続属性であり、すべて `ALTER CONSUMER <consumer> SET (...)` で変更でき、[`system.consumers`](system-views.ja.md#systemconsumers) の設定列と 1 対 1 に一致する（購読先 Stream は作成後に変えられない。購読後の位置移動は [`SEEK CONSUMER`](#seek) で行う）。
* Consumer は [Stream](streams.ja.md) にだけ作成でき、常に購読先 Stream の全体を購読する（`0` 個以上の Consumer を作成でき、各 Consumer が独立して全イベントを受け取る。Queue に `CREATE CONSUMER` を指定した場合は `OBJECT_NOT_FOUND` とする）。
* 一時的な Consumer は持たない。Stream の保持イベントを見るときは [Stream を読む](streams.ja.md#stream-を読む)（`FROM <stream>`）を、既存の Consumer の待機・処理中イベントを見るときは [未決着イベントを読む](#未決着イベントを読む)（`FROM <consumer>`）を使う。
* 既定値は、無設定で安全に運用できることを基準に決める（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。
  * `START AT LATEST`：既存の Stream へ新しく Consumer を追加したときに、過去の大量の保持イベントが意図せず一気に配信されるのを防ぐ。過去分も含めて投影したい場合は `START AT EARLIEST` または `START AT TIMESTAMP ...` を明示する。
  * `max_deliver = 20`（既定のバックオフと合わせて約 1 時間）：依存先の短時間障害や対応開始までの間にイベントを DLQ へ落とさず自動回復させる。回復見込みのない不測の失敗はワーカーが `TERM` で明示的に DLQ へ隔離する。
  * `max_defer = 100`：外部サービスのレート制限（HTTP 429 `Retry-After` など）やメンテナンス待機で `deliver_count` を消費せずに十分な回数だけ待機でき、かつアプリの不具合による無限先送りで処理中枠や順序キーが永久に塞がるのを防ぐ。
  * `dead_letter_max_age = NULL` / `dead_letter_max_size = NULL`：Stream の `max_age = NULL`・`max_size = NULL` と同じく、コミット済み・隔離済みのイベントを既定で黙って削除しない。なお `dead_letter_max_size` は 1 シャードあたりの合計上限であり、特定のテナントが大量に DLQ を出したときに他テナントの古い DLQ イベントも押し出しうるため、既定では `NULL` とし、自動破棄を許容する用途でだけ明示的に設定する。
  * `completed_max_age = '24 hours'` / `completed_max_size = '64 MiB'`：ペイロードを持たない固定長の完了メタデータだけを有限のリング予算で保持することで、「特定のイベントをどの Consumer や Queue がいつ処理し終えたか」を直近 24 時間そのまま SQL で調査でき、かつディスク消費がシャードあたり最大 `64 MiB` に必ず収まる（不要な場合は `completed_max_age = '0 seconds'` で無効化できる）。

## イベントの状態

Consumer（および [Queue](queues.ja.md)）は、受け取る対象のイベントごとに、次の状態のどれか 1 つを持つ。Stream 上では状態は Consumer ごとに独立している。

| 状態 | 意味 |
| --- | --- |
| 待機 | 見えるようになり、配信を待っている |
| 配信中 | ワーカーに配信され、決着を待っている |
| 再配信待ち | `NAK` されたか、`ack_wait` の期限が切れて、バックオフ後の次の配信を待っている |
| 先送り待ち | `DEFER` され、指定された遅延が過ぎて次に配信されるのを待っている |
| 完了 | `ACK` されたか（Consumer では `SEEK CONSUMER` で飛ばされた場合も含む）、配信を終えた |
| DLQ | DLQ に移った |

* 「処理中」は、配信中、再配信待ち、先送り待ちを合わせたものである。
* 「未処理」は、待機と処理中を合わせたものである。
* 「決着」は、ワーカーが配信に対して `ACK`、`NAK`、`DEFER`、`TERM` のどれかを確定する操作である。

状態は、次のきっかけで変わる。

| きっかけ | 変わり方 |
| --- | --- |
| イベントが見えるようになる | 待機になる |
| 待機または再配信待ちから配信する | 配信中になる。`deliver_count` を 1 増やし、新しい `receipt` を発行する |
| 先送り待ちから配信する | 配信中になる。`deliver_count` と `defer_count` は変えず、新しい `receipt` を発行する |
| `ACK` | 配信中から、完了になる（Queue では本体から破棄する） |
| `NAK`、または `ack_wait` の期限切れ | ただちにその配信の `receipt` を失効させ、すでに `deliver_count` が `max_deliver` 以上であれば DLQ になる（Queue では本体から DLQ へ移動する）。未満であれば配信中から再配信待ちになり（`defer_count` はそのまま残る）、遅延指定のない `NAK` および `ack_wait` 期限切れでは指数バックオフの待ち時間を適用する |
| `DEFER` | 配信中から、先送り待ちになり、`defer_count` を 1 増やす。すでに `defer_count` が `max_defer` 以上であれば、`defer_count` は増やさずに DLQ になる |
| `TERM` | 配信中から、DLQ になる（Queue では本体から DLQ へ移動する） |
| `INSERT INTO <consumer\|queue>`（[未決着イベントの直接投入](#未決着イベントの直接投入)） | 配信を経ずに指定した状態（`'PENDING'`・`'RETRY_WAITING'`・`'DEFERRED'`）で未決着列に入る |
| `INSERT INTO dead_letters()`（[直接投入](#直接投入)） | 配信を経ずに直接 DLQ に入る |
| `REDRIVE FROM dead_letters()` | DLQ から、待機になる。`deliver_count` と `defer_count` を 0 に戻す |
| `SEEK CONSUMER`（Consumer のみ） | 指定した位置より前のイベントは完了に、位置以降のイベントは待機になる（待機になるイベントの `deliver_count`、`defer_count`、`redrive_count` は 0 に、`last_error` は `NULL` に戻す）。DLQ のイベントは変わらない |
| Stream 保持の上限による削除（`max_age`、`DROP_OLDEST`） | Stream 上の DLQ 以外のイベントが、状態ごとなくなる |
| DLQ の上限による削除（`dead_letter_max_age`、`dead_letter_max_size`） | DLQ のイベントが、状態ごとなくなる |
| `DELETE FROM dead_letters()`（[削除](#削除)） | DLQ のイベントが、状態ごとなくなる |

* `TRUNCATE` と `PURGE` による削除は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。

### `receipt`

* `receipt` は、1 回の配信を表す文字列である。配信のたびに新しく発行する。中身に意味はなく、利用者は解釈しない。
* `receipt` は、その配信が配信中である間だけ有効である。次のどれかが起きると、無効になる。
  * その配信が決着した。
  * `ack_wait` の期限が切れた。
  * `SEEK CONSUMER` が、そのイベントのテナントを対象に実行された。
  * イベントが削除された。
  * 対象の Consumer または Queue が削除された。
* 無効な `receipt` を使った決着とリース延長（`Extend` RPC）は、`RECEIPT_INVALID` で失敗する。配信の `receipt` を [`CANCEL`](streams.ja.md#cancel) や `ExtendRequest.scheduled` に渡した場合と、未可視イベントの `receipt`（[未可視イベントの `receipt` と `EXTEND`](streams.ja.md#未可視イベントの-receipt-と-extend)）を `ACK`、`NAK`、`DEFER`、`TERM`、または `ExtendRequest.delivery` に渡した場合も、`RECEIPT_INVALID` とする。
* 配信の `EXTEND` は単一リースの `Extend` RPC（`ExtendRequest.delivery` に対象の `<consumer|queue>`、`TENANT KEY` 付き対象では `tenant` を指定）で送り、期限を受け付けた時点から `ack_wait` 後に延ばす。`receipt` の照合より先にカタログ上で対象の存在（Consumer でも Queue でもない場合を含め `OBJECT_NOT_FOUND`）、パーティション軸の一致（`INVALID_REQUEST`）、および必要な権限（対象の `CONSUME` 権限と、`TENANT KEY` 付き対象ではそのテナント型の `ANY TENANT` または同じテナントに縛られた JWT。不足時は `PERMISSION_DENIED`）を静的に確かめ、Fence 中のテナントでは `TENANT_FENCED`、別パーティションの `receipt` では `TENANT_MISMATCH`、別対象または無効な `receipt` では `RECEIPT_INVALID` を返す（空の `receipt` や `target` 未設定はそれぞれ `INVALID_VALUE`・`INVALID_REQUEST`）。延長の回数に上限はなく、`receipt` と、[未決着イベントを読む](#未決着イベントを読む)（`FROM <consumer|queue>`）の `_delivered_at` は変わらず、`_due_at` だけが新しい期限に更新される。
* 1 回の配信の `ack_wait` は、配信した時点の設定値で決まる。配信のメッセージは、この値を運ぶ（[API](api.ja.md#grpc-サービス定義)）。`EXTEND` で延ばす長さも、この値である。
* `ALTER CONSUMER` または `ALTER QUEUE` で `ack_wait` を変えても、すでに配信したイベントの期限は変わらない。変えた値は、変更の後の配信から使う。

## 配信と順序

* 1 つの Consumer または 1 つの Queue には何本でも `Consume` ストリームをつなげる。接続したワーカーは 1 つの消費グループとして配信を分け合い、各ワーカーが出したクレジットに応じて振り分けられる。
* テナント ID を持つイベントを購読できる認証情報の規則は、[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)にある。
* 同じ Tenant Shard に属するテナント（[`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) で遮断中のテナントを除く）の間では、ラウンドロビンで公平に配信する（再配信待ち・先送り待ちからの再配信を含め、配信件数の差は 1 を超えない）。Fence 中のテナントのイベントは `UNFENCE TENANT` まで配信しない。異なるシャードにまたがる配信では、入口ノードが対象シャード間でクレジットを配分する（[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)）。
* テナントごとに配信の割合を変える設定（重み）は、持たない。同じシャードに属するテナントは、同じ割合で配信を受ける。特定のテナントに多くの処理を割り当てたい場合は、そのテナントを専用シャードへピン留めするか、別の Stream（と Consumer）または Queue で受け取る。
* 配信のために使うメモリは、未処理のイベントを持つテナント（グローバル対象ではその対象）と順序キーの数に比例する。未処理のイベントのないテナントは、メモリを使わない。
* 同じテナント（グローバル対象ではその対象）の中では、見えるようになった順に配信する。この順は、`_visible_at` と `_seq` で決まる（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)）。`NAK`、`ack_wait` 期限切れ、または `DEFER` によってイベントの `_visible_at` は変わらず、待ち時間を過ぎた再配信待ち・先送り待ちのイベントと配信できる待機のイベントが同時にあるときは、元の `_visible_at` と `_seq` の順に配信する。
* `max_inflight_per_tenant`（`TENANT KEY` 付きの Consumer・Queue）および `max_inflight`（グローバルの Consumer・Queue）は、それぞれの範囲における処理中のイベント（配信中、再配信待ち、先送り待ち）を数える（[イベントの状態](#イベントの状態)）。処理中の数が上限以上である間は、その範囲の新たな待機のイベントを配信しない。ただし、すでに処理中として数えている再配信待ちと先送り待ちのイベントは、`ALTER` で上限を引き下げた後であっても、待ち時間が過ぎれば再配信する。
* 1 つの Consumer または Queue の、1 シャードの処理中のイベントの数には、固定の上限（`10,000`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）がある。上限に達した後のクレジットは、エラーにならずに待つ。
* `max_inflight_per_tenant = 1`（グローバル対象では `max_inflight = 1`）を指定すると、その範囲のイベントは同時に処理されず、見えるようになった順に 1 件ずつ処理される。`NAK`・期限切れ・`DEFER` されたイベントが完了するか DLQ に移るまで、後続イベントは配信しない。
* **再配信のバックオフ（遅延未指定の `NAK` と `ack_wait` 期限切れ）：** 遅延を指定しない `NAK` の後、および `delivered_at + ack_wait` に達して `deliver_count < max_deliver` で再配信待ちに移るときは、どちらも `deliver_count` に応じて `retry_delay_min` から倍々に待ち時間を延ばし、`retry_delay_max` で頭打ちにする（ゆらぎを加える。`defer_count` はこの計算に含めない）。これにより、巨大ペイロードや想定外入力でワーカープロセスが OOM・パニック終了して `NAK` を返せない場合でも、期限切れ直後の即時再配信による連続全滅ループ（Crash Loop）を防ぐ。`NAK` または `DEFER` で明示的に `DELAY` を指定した場合は、その時間だけ待つ。
* ワーカーとの `Consume` 接続が切れても、処理中のイベントは即座には再配信せず、`ack_wait` の期限切れを待ってから上のバックオフを経て再配信する。一時的な通信断でワーカー側の処理が継続している場合に外部副作用が二重に起きるのを防ぐためである（[性能より整合性と安全性](../principles.ja.md#性能より整合性と安全性)）。

### 順序キーによる直列配信

* 同じ順序キー（[順序キー](streams.ja.md#順序キー)）を持つイベントは、Consumer または Queue ごとに 1 件ずつ、見えるようになった順に配信する。前のイベントが完了するか DLQ に移るまで、次のイベントは配信しない。
* 異なる順序キーのイベントは並行して配信する。`max_inflight_per_tenant`（または `max_inflight`）とテナント間の公平な配信はそのまま適用し、テナント内では順序キーに止められていないイベントのうち最も古いものから配信する。
* `NAK`、期限切れ、または `DEFER` されたイベントは、完了するか DLQ に移るまで、その順序キーだけを止める。
* イベントが DLQ に移ったら、その順序キーの後続イベントの配信を再開する。1 件の不正なイベントでその順序キーの配信全体が止まり続けるのを防ぐためであり、後続を止める設定は持たない。
  * 1 件を飛ばすと後続を正しく処理できない場合は、業務更新および決着と同じトランザクション内で `dead_letters()` に同じ `_ordering_key` のイベントがあるかを確認し、あれば後続も `TERM` で DLQ に移す。原因の修正後に `REDRIVE FROM dead_letters(<target>) WHERE _ordering_key = $ordering_key` でまとめて戻すと、元の `_seq` 順で処理し直される。
* 時刻指定のイベントは、見えるようになった時点でその順序キーの待ち行列に並ぶ。再投入したイベントは、その順序キーの待ち行列の最後に並ぶ。
* Consumer で `SEEK CONSUMER` を実行すると、巻き戻した範囲のイベントを順序キーごとに再び順番に配信する。
* テナントのすべてのイベントを一列に処理したい場合は、順序キーではなく `max_inflight_per_tenant = 1` を使う。

## `ACK` / `NAK` / `DEFER` / `TERM`

```sql
ACK ON <consumer|queue> <receipt>;
NAK ON <consumer|queue> <receipt> [DELAY <式>] [REASON <式>];
DEFER ON <consumer|queue> <receipt> DELAY <式> [REASON <式>];
TERM ON <consumer|queue> <receipt> [REASON <式>];
```

```sql
ACK ON billing_worker $receipt;
NAK ON billing_worker $receipt DELAY INTERVAL '10 minutes';
NAK ON billing_worker $receipt REASON 'payment API timeout';
DEFER ON billing_worker $receipt DELAY INTERVAL '30 seconds' REASON 'rate limited (Retry-After: 30)';
TERM ON billing_worker $receipt REASON 'unexpected downstream payload';
```

* 受け取ったイベントの決着は、テーブル更新や `EMIT` を伴う場合も単独で決着する場合も、常に単一パーティションのトランザクション（`ExecuteTx` または `Transaction`、`CommitTx.steps` を含む）の `SqlStep` として確定する（[API](api.ja.md#設計方針)、[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。すべての入り口で対象 Consumer または Queue 名とパーティションを明示することで、[`osmia lint`](cli.ja.md#osmia-lint)・[`osmia query check`](cli.ja.md#osmia-query-check)・[文の統計](system-views.ja.md#文の統計)およびサーバーの認可層が `receipt` の中身に依存せず対象の存在・パーティション軸・`CONSUME` 権限を静的に検証・集計できる。
* 対象が存在しない（または Consumer でも Queue でもない）場合は `OBJECT_NOT_FOUND`、対象のパーティション軸（`TENANT KEY` 付きでは同じテナント型の `tenant`、グローバルでは Global Shard）とトランザクションの指定が合わない場合は `INVALID_REQUEST` とする。
* **失敗・先送り・異常の使い分け：**
  * **一時的な障害・待機：** 外部 API の一時失敗は `NAK`、レート制限やメンテナンス待機は `DEFER`、下流全体の長期停止は [`PAUSE CONSUMER`](#一時停止) または [`PAUSE QUEUE`](queues.ja.md#一時停止) で扱う。
  * **`DEFER` と `EMIT INTO ... VISIBLE AFTER` ＋ `ACK` の使い分け：** `DEFER` は対象のイベントを「処理中（先送り待ち）」のまま保つため、待機中も `max_inflight_per_tenant` / `max_inflight` の 1 枠を占有し、同じ `_ordering_key` の後続イベントを直列にブロックし続ける（同じ順序キーの後続に追い越させたくない短時間の `Retry-After` 待機に適する）。一方、後続イベントを止めずに数十分〜数日後の再試行や段階的ポーリングを予約したい場合は、同じトランザクション内で `EMIT INTO <target> ... VISIBLE AFTER ...` と現在の配信の **`ACK`** を原子的に確定して処理中枠と順序キーを解放する。
  * **想定内の業務失敗と状態補償：** 決済拒否、退会済み宛先、重複排除ロックの解放、業務テーブルの `status = 'FAILED'` 記録、ファンインの完了判定といったアプリケーションの正常な状態遷移は、DLQ を業務フローの分岐として使わず、同じトランザクション内でテーブル更新（および必要に応じた通知 Stream / Queue への `EMIT`）と **`ACK`** で原子的に完了させる。ワーカープロセスのクラッシュが繰り返された最終試行での自動補償は、公式 SDK の最終試行失敗コールバックで行う（[Consumer ランタイム](sdk.ja.md#consumer-ランタイム)）。
  * **想定外の毒イベント（Poison Event）の隔離：** バグや想定外データでアプリが処理しきれなかったイベントだけを、`TERM` または `max_deliver`・`max_defer` 到達によって [DLQ](#dlq) へ隔離し、順序キーと `max_inflight_per_tenant` の詰まりを解除して人間や運用ツールによる調査・再投入へ回す。
* `<receipt>` と `REASON` は `STRING` の式で、`DELAY` は `INTERVAL` の式で書く。`DELAY` の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* `NAK` の `DELAY` と、各決着の `REASON` に `NULL` が渡った場合は、指定なしとして扱う。`<receipt>` または `DEFER` の `DELAY` に `NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。
* `NAK` または `DEFER` の `DELAY`、あるいは `NAK`、`DEFER`、`TERM` の `REASON` が範囲・長さの規則に違反する場合は（`CommitTx.steps` を含め）`receipt` の照合より先に `INVALID_VALUE` でトランザクション全体をアボートする。
* `DEFER` は、失敗ではない待機のために、次の再配信で `deliver_count` を増やさずに指定時間後に同じイベントを再配信させる。すでに `defer_count` が `max_defer` 以上であれば、エラーにはせずコミット時に DLQ へ移す（`_dead_letter_reason = 'MAX_DEFER'`）。
* `NAK` と `DEFER` の遅延は、コミット時刻（[トランザクションの時刻](transactions.ja.md#トランザクションの時刻)）から数える。
* `NAK`、`DEFER`、`TERM` には `REASON` で任意の理由を付けられる。長さの上限は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。`REASON` を指定した場合は、その回で DLQ に移らないときもそのイベントの最後の理由を上書きし、指定しなかった場合はそれまでの理由を保つ。記録された理由は DLQ 移行時に `_last_error` として残る。
* `TERM` したイベントは DLQ へ移す。
* 決着はコミットしたときにだけ効く。トランザクションがアボートした場合、イベントは処理中のまま残り、`ack_wait` を過ぎるとバックオフを経て再配信される。
* コミットのときに `receipt` が指定した Consumer または Queue（およびトランザクションのテナント）の現在有効な配信 `receipt` であることを確かめる（[`receipt`](#receipt)）。別のテナントの `receipt` は `TENANT_MISMATCH`、別の対象や未可視イベントの `receipt`・期限切れや決着済みの `receipt` は `RECEIPT_INVALID` でトランザクション全体をアボートする。
* 1 つのトランザクションに同じ `receipt` を 2 回書いた場合（[`CANCEL`](streams.ja.md#cancel) との重複を含む）はエラー（`INVALID_REQUEST`）とする。
* リース延長（`EXTEND`）はトランザクションに含めず、単一リースの `Extend` RPC（`ExtendRequest.delivery`）で送る。公式 SDK の自動延長とハンドラ実行時間の上限は、[Consumer ランタイム](sdk.ja.md#consumer-ランタイム)にある。

## 未決着イベントを読む

```sql
-- 現在リトライバックオフ中・先送り中・配信中のイベントだけを、定義列・LINK・直近の失敗理由とあわせて調査する
SELECT w._seq, w._state, w._deliver_count, w._defer_count, w._due_at, w._last_error,
       w.invoice_id, w.invoice.status
FROM billing_worker AS w
WHERE w._state IN ('INFLIGHT', 'RETRY_WAITING', 'DEFERRED')
ORDER BY w._due_at ASC;

-- 特定の順序キーで先頭を塞いでいるイベントと、その後ろに並ぶ待機イベントを一括で確認する
SELECT w._seq, w._state, w._deliver_count, w._last_error, w.invoice_id
FROM billing_worker AS w
WHERE w._ordering_key = 'order:7'
ORDER BY w._seq ASC;
```

`FROM <consumer>`（および [`FROM <queue>`](queues.ja.md#queue-を読む)）は、その消費窓口で**まだ決着していない可視イベント**（[イベントの状態](#イベントの状態)における待機・配信中・再配信待ち・先送り待ちの 4 状態。すでに `ACK` で完了したイベントと DLQ に移ったイベントは含まない）を、配送状態と業務ペイロードを揃えて返す読み取り専用の面である。

* **列の構成（普遍列順規則）：** [Stream を読む](streams.ja.md#stream-を読む)の基本システム列 11 列の直後に次の配送状態システム列 7 列（合計 18 列の `_` システム列）を返し、その後に購読先 Stream または対象 Queue の定義列（`TENANT KEY` 列を含む、定義順）を続けて返す。購読先 Stream または対象 Queue に宣言された非強制 [`LINK`](tables.ja.md#リンク) も `w.<リンク名>.<列>` や `w.<リンク名>.(...)` でそのまま参照できる。配信中のワーカーが持つ有効な配信 `receipt` は、外部のクエリからワーカーの処理と競合して誤決着させる事故を防ぐため SQL の列には一切含めない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

| システム列 | 型 | 内容 |
| --- | --- | --- |
| `_state` | `STRING` | `'PENDING'`（待機）、`'INFLIGHT'`（配信中）、`'RETRY_WAITING'`（再配信待ち）、または `'DEFERRED'`（先送り待ち） |
| `_delivered_at` | `Nullable(TIMESTAMP)` | 直近の配信時刻。まだ配信されていない `'PENDING'`（`REDRIVE` や `SEEK CONSUMER` で待機に戻ったものを含む）では `NULL` |
| `_due_at` | `Nullable(TIMESTAMP)` | 現在の状態における時間遷移の予定時刻。`'INFLIGHT'` では現在の `ack_wait` 期限（`EXTEND` 反映後）、`'RETRY_WAITING'` では再配信バックオフまたは `NAK ... DELAY` が明ける時刻、`'DEFERRED'` では `DEFER ... DELAY` が明ける時刻、`'PENDING'` では `NULL` |
| `_deliver_count` | `UINT64` | これまでに配信した回数（先送り後の再配信を除く。`'PENDING'` では `0`） |
| `_defer_count` | `UINT64` | これまでに `DEFER` で先送りした回数（初期値および `REDRIVE`・`SEEK CONSUMER` によるリセット後は `0`） |
| `_redrive_count` | `UINT64` | これまでに `REDRIVE` で DLQ から戻された回数（`SEEK CONSUMER` で待機に戻ると `0`） |
| `_last_error` | `Nullable(STRING)` | 直近の `NAK` または `DEFER` で付けた理由（`REDRIVE` 後も保持され、`SEEK CONSUMER` で待機に戻ると `NULL`。一度も付いていなければ `NULL`） |

* **読み取り専用 RPC 境界（OCC 競合の排除）と権限：**
  * `FROM <consumer>` と `FROM <queue>` は、読み取り専用の **`Query` RPC**（単一パーティションの通常 `SELECT` および横断の `CROSS TENANT SELECT`）および **`BeginTx.read_only = true` の[読み取り専用の対話型トランザクション](transactions.ja.md#読み取り専用の対話型トランザクション)**（単一パーティションの通常 `SELECT`）でのみ実行できる。`ExecuteTx` または書き込み可能な `Transaction`（`BeginTx.read_only = false`）の文（サブクエリ・`WITH`・`INSERT ... SELECT`・`EMIT ... FROM` を含む）の中で参照した場合はエラー（`INVALID_REQUEST`）とする。これにより、[`osmia export`](cli.ja.md#osmia-export-と-osmia-import) や複数ページの単一スナップショット走査を可能にしつつ、書き込みトランザクションが並行ワーカーの配信・`EXTEND`・`ACK` と `TX_CONFLICT` を起こす余地をなくし、高頻度の配信状態遷移を OCC の競合履歴から完全に切り離す。
  * 必要な権限は、名指しした対象 Consumer または対象 Queue 自身の `SELECT` 権限である（`LINK` をたどる場合はたどり先テーブルの `SELECT` 権限、`CROSS TENANT` クエリでは対象テナント型の `CROSS TENANT SELECT` 権限も要る。[権限](security.ja.md#権限)）。
* **静的な走査キー選択とページング：**
  * Stream や Queue に大量の `'PENDING'` イベントがある場合でも処理中イベントや特定の順序キーを即座に調査できるよう、文の字面から次の優先順で走査パスを静的に決める（パラメータの実行時の値にはよらない。[索引の選び方](sql.ja.md#索引の選び方)、[`EXPLAIN`](sql.ja.md#explain)）。
    1. **順序キー走査（`key_type = 'ORDERING_KEY'`）：** `WHERE` の一番外側の `AND` に `_ordering_key` に対する等しい条件（`=`、`IN`、`has(<配列式>, _ordering_key)`）があるとき、該当する順序キーの未決着列だけを `_seq` 順に読む（`range_columns` は `_ordering_key`、さらに `_seq` の条件があれば `[_ordering_key, _seq]`）。
    2. **配送状態走査（`key_type = 'DELIVERY_STATE'`）：** 1 に当たらず、`WHERE` の一番外側の `AND` に `_state` の等しい条件（`=`、`IN`、`has(<配列式>, _state)`）、`_state != 'PENDING'`（または `_state <> 'PENDING'`）、もしくは `'PENDING'` では常に `NULL` である `_due_at` への非 `NULL` 比較条件（`=`、`<`、`<=`、`>`、`>=`、`BETWEEN`）があるとき、該当する状態バケット（処理中 3 状態のみに定まる場合は 1 シャード最大 `10,000` 件の有界な処理中索引のみ）を走査する（`range_columns` は条件で絞られた `_state`・`_due_at`・`_seq`）。
    3. **未決着番号走査（`key_type = 'EVENT_SEQ'`）：** 1 にも 2 にも当たらないとき、未決着イベント全体を `_seq` 順に走査する（`range_columns` は条件があれば `[_seq]`、なければ空）。
  * [ページング](api.ja.md#ページング)で補う一意なキーは `_seq` である。キーの順に読める `ORDER BY`（`key_ordered = TRUE`）は、すべての走査パスにおける `_seq` だけのもの、および文の字面から `'PENDING'` が静的に除外される 2 の走査（`_state` リテラルが `'INFLIGHT'`・`'RETRY_WAITING'`・`'DEFERRED'` の部分集合である等価／`IN` 条件、`_state != 'PENDING'`、または `_due_at` への非 `NULL` 比較条件がある文）における `_due_at` だけのものである。

### 未決着イベントの直接投入

```sql
INSERT INTO <consumer|queue> (<列>, ...)
  { VALUES (<式>, ...), ... | <SELECT クエリ> }
  [RETURNING <列>, ...];
```

```sql
-- 結合テストの初期データとして未決着イベントを直接投入する
INSERT INTO billing.payment_retries (
  invoice_id, attempt_note, _ordering_key
) VALUES (
  $invoice_id, 'initial retry seed', 'cust:42'
) RETURNING _event_id, _seq;

-- unnest パラメータから複数件の未決着イベントを配送状態付きで一括復元する
INSERT INTO billing_worker (
  invoice_id, amount, _ordering_key, _name, _headers,
  _state, _due_at, _deliver_count, _defer_count, _redrive_count, _last_error
)
SELECT
  u.invoice_id, u.amount, u.ordering_key, u.name, u.headers,
  u.state, u.due_at, u.deliver_count, u.defer_count, u.redrive_count, u.last_error
FROM unnest($unsettled_events) AS u(
  invoice_id, amount, ordering_key, name, headers,
  state, due_at, deliver_count, defer_count, redrive_count, last_error
);
```

* **目的と配信分離（`EV-2`・`EV-3`）：** [`osmia import`](cli.ja.md#osmia-export-と-osmia-import) による未決着イベント状態の復元や結合テストの初期データ投入のため、指定した Consumer または Queue の未決着列へイベントを直接格納する。対象が Consumer の場合も**その Consumer にだけ**配信対象として格納され、同じ Stream を購読する他の Consumer には一切配信されず、`FROM <stream>` の共有保持ログにも現れない（購読先 Stream の `max_age` を過ぎても、その Consumer で完了するか DLQ に移るまで保持する。後にその Consumer で `SEEK CONSUMER` を実行した場合、まだ未決着で残っている直接投入イベントには位置に応じた通常の状態変更が働き、すでに `ACK` で完了して回収された直接投入イベントは `FROM <stream>` に存在しないため再び現れない）。対象がテーブル・Consumer・Queue のいずれとしても存在しない場合は `OBJECT_NOT_FOUND` とし、`ON CONFLICT` と `START JOB` は指定できない（`INVALID_REQUEST`）。
* **パーティション軸と必要な権限：** `TENANT KEY` 付き対象（`TENANT KEY` Stream 上の Consumer、または `TENANT KEY` Queue）では同じテナント型をリクエストの `tenant` に指定した書き込みトランザクションからのみ実行でき、グローバル対象ではテナント未指定（Global Shard）の書き込みトランザクションからのみ実行できる（合わない場合は `INVALID_REQUEST`）。必要な権限は対象 Consumer または対象 Queue の `INSERT` 権限（[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）である。
* **書き込める列・既定値・状態整合検査：** `(<列>, ...)` は必須とし（省略は `SQL_SYNTAX`）、購読先 Stream または対象 Queue の非生成列（`TENANT KEY` 列の省略時自動補完と不一致時の `TENANT_MISMATCH`、省略した通常列への `DEFAULT` 適用、生成列の自動計算、`NOT NULL`・`CHECK` 制約の検証、定義列と `_headers` の大きさの上限、および単独 `FROM unnest($<名前>) AS <別名>(<列>, ...)` での列型省略は同期 [`EMIT INTO`](streams.ja.md#emit) および [`INSERT INTO dead_letters()`](#直接投入) と同じ）に加えて、次の 9 個のシステム列を指定できる（それ以外の読み取り専用システム列 `_event_id`・`_seq`・`_emitted_at`・`_visible_at`・`_delivered_at`・`_schedule`・`_scheduled_at`・`_schedule_trigger`・`_caused_by`、生成列、または重複した列名を書いた場合は `INVALID_REQUEST`、存在しない列名は `OBJECT_NOT_FOUND`）。
  * `_ordering_key`（`Nullable(STRING)`、省略時 `NULL`）
  * `_name`（`Nullable(STRING)`、省略時 `NULL`。すでに可視化済みのイベントのメタデータ記録であり、未可視予約名の一意性検査は行わない）
  * `_headers`（`Map(STRING, STRING)`、省略時 `MAP[]`、`NULL` は `INVALID_VALUE`）
  * `_state`（`STRING`：`'PENDING'`・`'RETRY_WAITING'`・`'DEFERRED'` のいずれか、省略時 `'PENDING'`。有効な配信 `receipt` を外部から生成させないため `'INFLIGHT'` を含むそれ以外の値または `NULL` は `INVALID_VALUE`）
  * `_due_at`（`Nullable(TIMESTAMP)`、省略時 `NULL`。コミット時刻より `24 時間`（[設定値の範囲](limits.ja.md#設定値の範囲)の `NAK` / `DEFER` の `DELAY` 上限）を超えて先の時刻は `INVALID_VALUE`）
  * `_deliver_count`（`UINT64`、省略時は `_state = 'PENDING'` なら `0`、`'RETRY_WAITING'` または `'DEFERRED'` なら `1`。`NULL` は `INVALID_VALUE`）
  * `_defer_count`（`UINT64`、省略時は `_state = 'DEFERRED'` なら `1`、それ以外なら `0`。`NULL` は `INVALID_VALUE`）
  * `_redrive_count`（`UINT64`、省略時 `0`。`NULL` は `INVALID_VALUE`）
  * `_last_error`（`Nullable(STRING)`、省略時 `NULL`。`1 KiB` 超は `INVALID_VALUE`）
  * **状態ごとの整合条件（違反はいずれも `INVALID_VALUE`）：** `_state = 'PENDING'` では `_due_at IS NULL`・`_deliver_count = 0`・`_defer_count = 0`、`_state = 'RETRY_WAITING'` では `_due_at IS NOT NULL`・`_deliver_count >= 1`、`_state = 'DEFERRED'` では `_due_at IS NOT NULL`・`_deliver_count >= 1`・`_defer_count >= 1` を満たさなければならない。
* **コミット時の確定値・並び順・上限検査（`EV-6`・`EV-7`・`EV-9`）・`RETURNING`：** コミット時にリーダーが各行へ新しい `_event_id`、購読先 Stream または対象 Queue 上の単調増加 `_seq`（同一文内では入力順）、およびコミット時刻の `_emitted_at`・`_visible_at` を与える（`_delivered_at`・`_schedule`・`_scheduled_at`・`_schedule_trigger` は `NULL`、`_caused_by` は[完了したイベントの記録と因果リンク](#完了したイベントの記録と因果リンク)に従う）。`'PENDING'` の行はそのパーティションの待ち行列（順序キーがあればその待ち行列）に `_seq` 順で並び、`'RETRY_WAITING'` と `'DEFERRED'` の行は処理中（順序キーがあればその順序キーをブロックした状態）として格納され、`_due_at` がコミット時刻以前であれば即座に、後であれば `_due_at` 到達時に配信対象となる。`_state` が `'RETRY_WAITING'` または `'DEFERRED'` の行を含む投入によって対象範囲の処理中イベント数が `max_inflight_per_tenant`（グローバル対象では `max_inflight`）または 1 シャード上限 `10,000` を超える場合は `SIZE_LIMIT_EXCEEDED`（`limit` は `inflight_events`。[上限を超えたときのエラー](limits.ja.md#上限を超えたときのエラー)）とし、保持容量が対象 Queue（Consumer では購読先 Stream）の `max_size` または `max_size_per_tenant` を超える場合は `'DROP_OLDEST'` であっても未決着イベントを捨てずにそれぞれ `BUFFER_FULL` または `TENANT_QUOTA_EXCEEDED` とする（`EV-7`、`EV-9`）。格納した件数を返し、`RETURNING` には `FROM <consumer|queue>` の全列（システム列 18 列および定義列、`RETURNING *` はその順）を書ける。コミットのときに決まる `_seq`・`_emitted_at`・`_visible_at`・`_caused_by`（およびそれらを含む `RETURNING *`）は一括トランザクション `ExecuteTx` と `CommitTx.steps` で書け、対話型トランザクションの途中ステップ `TransactionRequest.execute` では書けない（`INVALID_REQUEST`）。

## DLQ

* Consumer または Queue を作ると、その対象専用の型付き隔離領域（DLQ）が自動で用意される。対象を削除すると、その DLQ も削除される。
* `deliver_count` が `max_deliver` 以上に達し最後の配信が `NAK` か期限切れで終わったイベント、`defer_count` が `max_defer` 以上に達した状態でさらに `DEFER` されたイベント、および `TERM` されたイベントを DLQ へ移す。移行したイベントは元の定義列（`TENANT KEY` 列を含む）の値をそのまま引き継ぐ。
* DLQ は `dead_letter_max_age` と `dead_letter_max_size` の範囲で保持し、上限が設定されていてそれに達した場合はそのシャード内の古い DLQ イベントから削除する。
* DLQ の容量は、Stream や Queue の `max_size` と `max_size_per_tenant` に数えない。
* DLQ は SQL の `dead_letters(<consumer|queue>)` で読める（`Query`・`ExecuteTx`・`Transaction` のいずれでも参照でき、必要な権限は対象 Consumer または対象 Queue の `SELECT` 権限である）。定義列（`TENANT KEY` 列を含む）と非強制 `LINK` を引き継ぐため、`CAST` や JSON パースなしで業務テーブルをサブクエリや `LINK` で読み合わせて、テナント別・エラー別に調査できる。[ページング](api.ja.md#ページング)で補う一意なキーは `_event_id` であり、キーの順に読める `ORDER BY` は `_dead_lettered_at` だけのものである。`_dead_lettered_at`、`_event_id`、および `_ordering_key`（`CROSS TENANT` クエリでは `TENANT KEY` の列も）への条件は走査範囲とトランザクションの読んだ範囲（[競合の条件](transactions.ja.md#競合の条件)）を狭めるため、決着トランザクション内で同じ `_ordering_key` の先行 DLQ の有無を検査しても他の順序キーの DLQ 移行とは競合しない。
* [`osmia import`](cli.ja.md#osmia-export-と-osmia-import) による DLQ 状態の復元や結合テストの初期データ投入では、`INSERT INTO dead_letters(<consumer|queue>)`（[直接投入](#直接投入)）によって、他の Consumer やワーカーへ配信することなく指定した対象の DLQ へイベントを直接格納できる。

### DLQ のイベントの列

`dead_letters(<consumer|queue>)` は、[Stream を読む](streams.ja.md#stream-を読む)のシステム列 11 列の直後に次のシステム列 6 列を返し、その後に購読先 Stream または対象 Queue の定義列（`TENANT KEY` 列を含む、定義順）を返す。

| システム列 | 型 | 内容 |
| --- | --- | --- |
| `_dead_lettered_at` | `TIMESTAMP` | DLQ に移った時刻 |
| `_dead_letter_reason` | `STRING` | `'MAX_DELIVER'`（`deliver_count` が `max_deliver` 以上で `NAK` または期限切れになった）、`'MAX_DEFER'`（`defer_count` が `max_defer` 以上でさらに `DEFER` された）、または `'TERM'` |
| `_deliver_count` | `UINT64` | DLQ に移るまでに配信した回数（先送り後の再配信を除く） |
| `_defer_count` | `UINT64` | DLQ に移るまでに `DEFER` で先送りした回数 |
| `_redrive_count` | `UINT64` | 再投入した回数。Consumer で `SEEK CONSUMER` によりイベントが待機に戻ると 0 に戻る |
| `_last_error` | `Nullable(STRING)` | 最後に `NAK`、`DEFER`、または `TERM` で付けた理由。一度も付いていなければ `NULL` |

### 直接投入

```sql
INSERT INTO dead_letters(<consumer|queue>) (<列>, ...)
  { VALUES (<式>, ...), ... | <SELECT クエリ> }
  [RETURNING <列>, ...];
```

```sql
-- 結合テストの初期データとして DLQ に毒イベントを直接投入する
INSERT INTO dead_letters(billing_worker) (
  invoice_id, amount, _dead_letter_reason, _last_error, _deliver_count
) VALUES (
  $invoice_id, $amount, 'MAX_DELIVER', 'payment gateway HTTP 502: ...', 20
) RETURNING _event_id, _seq;

-- unnest パラメータから複数件の DLQ イベントを一括復元する（osmia import と同じ形、...）
INSERT INTO dead_letters(billing_worker) (
  invoice_id, amount, _ordering_key, _name, _headers,
  _dead_letter_reason, _last_error, _deliver_count, _redrive_count, _defer_count
)
SELECT
  u.invoice_id, u.amount, u.ordering_key, u.name, u.headers,
  u.reason, u.last_error, u.deliver_count, u.redrive_count, u.defer_count
FROM unnest($dlq_events) AS u(
  invoice_id, amount, ordering_key, name, headers,
  reason, last_error, deliver_count, redrive_count, defer_count
);
```

* **目的と配信非経由（`EV-3`）：** 他の Consumer やワーカーへ一切配信することなく、指定した Consumer または Queue の DLQ へイベントを直接格納する。対象が存在しない（または Consumer でも Queue でもない）場合は `OBJECT_NOT_FOUND` とする。`ON CONFLICT` と `START JOB` は指定できない（`INVALID_REQUEST`）。
* **パーティション軸と必要な権限：** `TENANT KEY` 付き対象（`TENANT KEY` Stream 上の Consumer、または `TENANT KEY` Queue）では同じテナント型をリクエストの `tenant` に指定したトランザクションからのみ実行でき、グローバル対象ではテナント未指定（Global Shard）のトランザクションからのみ実行できる（合わない場合は `INVALID_REQUEST`）。必要な権限は対象 Consumer または Queue の `INSERT` 権限（[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）である。
* **書き込める列と既定値・検査：** `(<列>, ...)` は必須とし（省略は `SQL_SYNTAX`）、購読先 Stream または対象 Queue の非生成列（`TENANT KEY` 列の省略時自動補完と不一致時の `TENANT_MISMATCH`、省略した通常列への `DEFAULT` 適用、生成列の自動計算、`NOT NULL`・`CHECK` 制約の検証、および定義列と `_headers` の大きさの上限は同期 [`EMIT INTO`](streams.ja.md#emit) と同じ）に加えて、次の 8 個のシステム列を指定できる（それ以外の読み取り専用システム列 `_event_id`・`_seq`・`_emitted_at`・`_visible_at`・`_dead_lettered_at`・`_schedule`・`_scheduled_at`・`_schedule_trigger`・`_caused_by`、生成列、または重複した列名を書いた場合は `INVALID_REQUEST`、存在しない列名は `OBJECT_NOT_FOUND`）。単独の `FROM unnest($<名前>) AS <別名>(<列>, ...)` ではテーブルへの `INSERT` と同じく `<別名>` の列型を省略できる（[配列を行に展開する](expressions.ja.md#配列を行に展開する)）。
  * `_ordering_key`（`Nullable(STRING)`、省略時 `NULL`）
  * `_name`（`Nullable(STRING)`、省略時 `NULL`。すでに隔離されたイベントのメタデータ記録であり、未可視予約名の一意性検査は行わない）
  * `_headers`（`Map(STRING, STRING)`、省略時 `MAP[]`、`NULL` は `INVALID_VALUE`）
  * `_dead_letter_reason`（`STRING`：`'MAX_DELIVER'`・`'MAX_DEFER'`・`'TERM'` のいずれか、省略時 `'TERM'`。それ以外または `NULL` は `INVALID_VALUE`）
  * `_last_error`（`Nullable(STRING)`、省略時 `NULL`。`1 KiB` 超は `INVALID_VALUE`）
  * `_deliver_count`（`UINT64`、省略時 `1`。`0` または `NULL` は `INVALID_VALUE`）
  * `_redrive_count`（`UINT64`、省略時 `0`。`NULL` は `INVALID_VALUE`）
  * `_defer_count`（`UINT64`、省略時 `0`。`NULL`、または `_dead_letter_reason = 'MAX_DEFER'` のときの `0` は `INVALID_VALUE`）
* **コミット時の確定値・容量上限・`RETURNING`：** コミット時にリーダーが各行へ新しい `_event_id`、購読先 Stream または対象 Queue 上の単調増加 `_seq`、およびコミット時刻の `_emitted_at`・`_visible_at`・`_dead_lettered_at` を与え（`_schedule`・`_scheduled_at`・`_schedule_trigger` は `NULL`、`_caused_by` は[完了したイベントの記録と因果リンク](#完了したイベントの記録と因果リンク)に従う。直接投入は配信の決着ではないため `completed_events()` には記録しない）、`dead_letter_max_size` の上限（古い DLQ イベントからの削除）を適用する。格納した件数を返し、`RETURNING` には `dead_letters()` の全列（システム列 17 列および定義列、`RETURNING *` はその順）を書ける。コミットのときに決まる `_seq`・`_emitted_at`・`_visible_at`・`_dead_lettered_at`・`_caused_by`（およびそれらを含む `RETURNING *`）は一括トランザクション `ExecuteTx` と `CommitTx.steps` で書け、対話型トランザクションの途中ステップ `TransactionRequest.execute` では書けない（`INVALID_REQUEST`）。

### 再投入

```sql
REDRIVE FROM dead_letters(<consumer|queue>) [AS <別名>]
  [WHERE <条件>]
  [LIMIT <n>]
  [RETURNING <列>, ...];
```

```sql
-- 型付き列と失敗理由で絞って再投入し、戻したイベント ID を受け取る
REDRIVE FROM dead_letters(email.welcome_jobs) AS d
  WHERE d._dead_letter_reason = 'MAX_DELIVER'
    AND d._dead_lettered_at > $since
  LIMIT 10
  RETURNING d._event_id, d.recipient;

-- テーブルのデータを修正してから同じトランザクションで再投入する
BEGIN FOR TENANT billing.workspace_id '019512ef-0000-7000-8000-000000000001';
  UPDATE billing.invoices SET amount = $amount WHERE id = $invoice_id;
  REDRIVE FROM dead_letters(billing_worker) WHERE invoice_id = $invoice_id;
COMMIT;

-- イベントの列の値自体が壊れていた場合は、修正した値で再 EMIT して DLQ から消す
BEGIN FOR TENANT billing.workspace_id '019512ef-0000-7000-8000-000000000001';
  EMIT INTO billing.invoice_paid (invoice_id, amount)
    VALUES (d.invoice_id, $amount)
    ORDERING KEY d._ordering_key
    HEADERS d._headers
    FROM dead_letters(billing_worker) AS d
    WHERE d._event_id = $event_id;
  DELETE FROM dead_letters(billing_worker) WHERE _event_id = $event_id;
COMMIT;
```

* **対象の選択と `RETURNING`：** `dead_letters(<consumer|queue>)` で `SELECT`・`DELETE` と同じテーブル値表現を使い（任意の `AS <別名>` でリンクパス `d.<リンク名>.<列>` も記述可）、`WHERE` と `RETURNING` には `dead_letters()` の列（システム列 17 列および定義列、`WHERE` 内のサブクエリを含む）を書ける（`RETURNING` の列値は再投入前の DLQ 行の値、すなわち今回の再投入でリセットされる前の `_deliver_count`・`_defer_count`・`_redrive_count` 等を返す）。`WHERE` を省略するとそのトランザクションから見える全件を対象とし、`LIMIT` を指定すると `_dead_lettered_at` の古い順にその件数までを戻す。戻した件数を返し、[`assert`](sql.ja.md#assert) で検証できる。事前の確認には同じ条件で `SELECT count(*) FROM dead_letters(<target>) WHERE ...` を使う。
* **移動と状態のリセット：** コミット時に DLQ から待ち行列へ移動する（コピーではなく移動。アボート時は DLQ に残る）。Consumer の場合はその Consumer にだけ配信され、同じ Stream の他 Consumer には配信されない。`_deliver_count` と `_defer_count` は 0 に戻し、配信時に `_redrive_count` は 1 増えた値として数え続ける（`_last_error` はそのまま残る）。`_event_id` と `_seq` は変わらず、`receipt` は配信のたびに新しくなる。
* **並び順・保持・Queue 容量検査：** コミット時点で見えるようになったものとして、そのパーティションの待ち行列（順序キーがあればその待ち行列）の末尾に並べる。同じ文で戻したイベントどうしは、`_seq` 順に並べる。再投入したイベントにも `max_inflight_per_tenant` / `max_inflight` を適用する。Consumer で再投入したイベントは、Stream の `max_age` を過ぎていても完了するか DLQ に移るまで保持する。対象が [Queue](queues.ja.md) の場合、または対象が Consumer で元のイベントが購読先 Stream 本体の保持対象からすでに外れている（[`INSERT INTO dead_letters(<consumer>)`](#直接投入) による直接投入分および Stream から期限・容量削除済みの分）場合は、未決着列が保持するイベント容量が対象 Queue または購読先 Stream の `max_size`（超過時は `BUFFER_FULL`）および `max_size_per_tenant`（超過時は `TENANT_QUOTA_EXCEEDED`）を超えないことを検査する（`on_full = 'DROP_OLDEST'` の Stream でも再投入イベントは捨てずに拒否する。`EV-9`）。
* **テナントとトランザクション：** 対象と、要る権限（対象の `REDRIVE` 権限、および `TENANT KEY` 付きではそのテナント型の `ANY TENANT`）は、[権限](security.ja.md#権限)および[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。他の DML や `EMIT` と原子的に確定できる。トランザクションの上限を超える場合は `TX_TOO_LARGE` となり、`LIMIT` 付きで戻した件数が 0 になるまで繰り返す。
* **配信の速さ：** 再投入に専用のレート制限は設けない。再投入したイベントの配信速度は、通常の配信と同じくワーカーのクレジットと `max_inflight_per_tenant` / `max_inflight` で制御する。
* **CLI：** `osmia dlq redrive <consumer|queue> [--where <条件>] [--dry-run]` で、対象件数の内訳を確認し、`LIMIT` 付きで分割しながら安全に再投入できる。

### 削除

```sql
DELETE FROM dead_letters(<consumer|queue>) [AS <別名>]
  [WHERE <条件>]
  [LIMIT <n>]
  [RETURNING <列>, ...];
```

```sql
-- 再投入しないと決めたイベントを消す
DELETE FROM dead_letters(email.welcome_jobs)
  WHERE _dead_letter_reason = 'TERM' AND _dead_lettered_at < $before;
```

* DLQ のイベントを、その Consumer または Queue の DLQ から消す。Stream に残っているイベントと、他の Consumer には、影響しない。
* `WHERE` と `RETURNING` には、`dead_letters()` の列（システム列 17 列と定義列）を書ける。`WHERE` を省略すると、そのトランザクションから見える DLQ のイベントを、すべて消す。
* `LIMIT` を指定すると、`_dead_lettered_at` の古い順に、その件数までを消す（[再投入](#再投入)の `LIMIT` と同じ）。
* 対象になるイベントの範囲と、要る権限（対象の `DELETE` 権限、および `TENANT KEY` 付きではそのテナント型の `ANY TENANT`）は、[権限](security.ja.md#権限)および[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。
* コミットしたときに消える。他の DML や `EMIT` と、同じトランザクションで確定できる。
* 消したイベントは、`REDRIVE` で戻せない。その対象には配信しない。ただし Consumer において購読先 Stream にイベントがまだ残っている場合は、`SEEK CONSUMER` で巻き戻すと再び配信の対象になる。DLQ の上限によって削除されたイベントも、同じである。
* 消した件数を返す（[文の結果](sql.ja.md#文の結果)）。
* 消す量は、トランザクションの書き込みの上限に数える。上限を超える場合は、`LIMIT` 付きで、消した件数が 0 になるまで繰り返す。
* イベント系で `INSERT` を書けるのは `<consumer|queue>`（[未決着イベントの直接投入](#未決着イベントの直接投入)）および `dead_letters(<consumer|queue>)`（[直接投入](#直接投入)）だけであり、`DELETE` を書けるのは `dead_letters(<consumer|queue>)` だけである。`FROM <stream>`、`scheduled_events()`、`completed_events()` には `INSERT` も `DELETE` も書けない。イベントの発行には [`EMIT`](streams.ja.md#emit) を、まだ見えていないイベントの取り消しには [`CANCEL`](streams.ja.md#cancel) を使う。
* **CLI：** `osmia dlq delete <consumer|queue> [--where <条件>] [--dry-run]` で、対象の件数と内訳を確かめ、分割しながら消せる。

## 完了したイベントの記録と因果リンク

```sql
SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _defer_count, _last_error
FROM completed_events(billing_worker)
WHERE _completed_at >= NOW() - INTERVAL '1 hour'
ORDER BY _completed_at DESC;
```

消費と同時にイベント本体を破棄する [Queue](queues.ja.md) や複数段の非同期パイプラインにおいて、アプリケーション側に別途監査テーブルを作らなくても「特定の `_event_id` をどの Consumer または Queue がいつ完了・隔離し、そこからどの下流イベントが派生したか」を SQL でそのまま追跡できるよう、**ペイロードを持たない有界の完了記録 `completed_events(<consumer|queue>)`** と **トランザクション内の自動因果リンク `_caused_by`** を提供する（`EV-12`）。

* **記録のタイミングと `completed_events(<consumer|queue>)` の列：**
  * 対象 Consumer または Queue の設定 `completed_max_age` が `'0 seconds'` より大きい間、イベントの配信が **`ACK` で完了**したとき、または **`TERM`・`max_deliver` 到達・`max_defer` 到達で DLQ へ移行**したときに、そのコミット（期限切れによる DLQ 移行では期限切れ遷移の確定エントリ）と同じ `LSN` で 1 件の完了記録を書く（Consumer の `SEEK CONSUMER` による位置移動や `REDRIVE` 前の途中 `NAK` / `DEFER` では完了記録を書かない。`REDRIVE` 後に再び `ACK` または DLQ 移行したときは、その時点の新しい完了記録が追加される）。
  * Queue の即時破棄とディスク効率を損なわないよう、イベントの通常定義列や `_headers` は複製しない。列順は他のすべてのイベント読み取り面（[Stream を読む](streams.ja.md#stream-を読む)）と同じく、先頭に固定の `_` システム列 8 列を並べ、対象が `TENANT KEY` を宣言している場合にのみその保持定義列（`<TENANT KEY の列>`）を末尾（9 列目）に続ける（そのため、`1..8` 列目のシステム列の位置はグローバル対象と `TENANT KEY` 対象で変わらない）。

| 列 | 型 | 内容 |
| --- | --- | --- |
| `_event_id` | `UUID` | イベントの ID |
| `_seq` | `UINT64` | 購読先 Stream または対象 Queue におけるイベントの番号 |
| `_completed_at` | `TIMESTAMP` | `ACK` または DLQ 移行が確定した時刻 |
| `_outcome` | `STRING` | `'ACK'`、`'TERM'`、`'MAX_DELIVER'`、または `'MAX_DEFER'` |
| `_deliver_count` | `UINT64` | 確定時点までに配信した回数（先送り後の再配信を除く） |
| `_defer_count` | `UINT64` | 確定時点までに `DEFER` で先送りした回数 |
| `_redrive_count` | `UINT64` | 確定時点までに `REDRIVE` された回数 |
| `_last_error` | `Nullable(STRING)` | 最後に `NAK`・`DEFER`・`TERM` で付いていた理由（なければ `NULL`） |
| `<TENANT KEY の列>` | 対象のテナント型 | 購読先 Stream または対象 Queue が `TENANT KEY` を宣言している場合のみ末尾にその定義列名とテナント型で返す（グローバル対象では持たない） |

* **保持・容量上限・可観測性・消去：**
  * 各シャードで `completed_max_age` を過ぎた記録と `completed_max_size` を超えた古い記録（`_completed_at` 昇順）を自動削除する。この容量は Stream・Queue の `max_size`・`max_size_per_tenant` および `dead_letter_max_size` には数えない。`ALTER { CONSUMER | QUEUE } ... SET (completed_max_age = '0 seconds')` に変更すると新規記録を止め、既存の記録もバックグラウンドで回収する。現在保持されている完了記録の件数と使用バイト数は [`system.consumer_stats`](system-views.ja.md#systemconsumer_stats) / [`system.queue_stats`](system-views.ja.md#systemqueue_stats)（テナント別は [`system.consumer_tenants`](system-views.ja.md#systemconsumer_tenants) / [`system.queue_tenants`](system-views.ja.md#systemqueue_tenants)）の `completed_count`・`completed_size_bytes` および `osmia_completed_events`・`osmia_completed_size_bytes`（[監視指標](operations.ja.md#監視指標)）で確認でき、リングバッファの上限飽和を外から検知できる。
  * `TRUNCATE STREAM`、`TRUNCATE QUEUE`、`PURGE TENANT`（物理消去 24 時間上限 `SE-8` を含む）、`DROP CONSUMER`、および `DROP QUEUE` は、対象範囲の完了記録も即座に消す。
* **読み取り専用 RPC 境界・権限・ページング：**
  * `completed_events(<consumer|queue>)` は [`FROM <consumer|queue>`](#未決着イベントを読む)と同じく読み取り専用の **`Query` RPC**（単一パーティションおよび `CROSS TENANT` クエリ）および **`BeginTx.read_only = true` の[読み取り専用の対話型トランザクション](transactions.ja.md#読み取り専用の対話型トランザクション)**（単一パーティション）でのみ参照でき、`ExecuteTx` または書き込み可能な `Transaction`（`BeginTx.read_only = false`）の中で参照した場合はエラー（`INVALID_REQUEST`）とする。有界のリングバッファであるため、書き込みトランザクション内の業務冪等判定に誤用させず、完了記録の追加・エビクションを OCC の競合履歴に含めないためである。
  * 必要な権限は、`FROM <consumer|queue>` および `dead_letters(<consumer|queue>)` と同じく、名指しした対象 Consumer の `SELECT` 権限または対象 Queue の `SELECT` 権限に統一される（`TENANT KEY` 対象を `CROSS TENANT` クエリで横断参照するときは、あわせてそのテナント型の `CROSS TENANT SELECT` 権限を要する。[権限](security.ja.md#権限)、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
  * [ページング](api.ja.md#ページング)で補う一意なキーは `(_completed_at, _seq)`（`_completed_at` がすでに `ORDER BY` にある場合は `_seq`）であり、キーの順に読める `ORDER BY` は `_completed_at` だけのものである。`_completed_at`、`_event_id`、および `CROSS TENANT` での `TENANT KEY` の列への条件は走査範囲を狭め、`Query` 上の [`EXPLAIN`](sql.ja.md#explain) にも `object_type = 'CONSUMER'`（または `'QUEUE'`）、`key_type = 'COMPLETED_AT'` として現れる。
* **トランザクション内の自動因果リンク（`_caused_by`）：**
  * 1 つのトランザクション（`ExecuteTx` または `Transaction`、`CommitTx.steps` を含む）の中で 1 件以上の Consumer または Queue 配信を決着（`ACK`・`NAK`・`DEFER`・`TERM`。未可視予約を取り消す `CANCEL`・`REDRIVE`・`SEEK CONSUMER` は含めない）し、同じトランザクションの中でイベントを発行または直接投入（同期 `EMIT INTO`、非同期 `EMIT ASYNC INTO`、`TRIGGER SCHEDULE`、`INSERT INTO <consumer|queue>`、または `INSERT INTO dead_letters()`）すると、ステップの実行順にかかわらずコミット時に、発行・投入されたすべてのイベントのシステム列 `_caused_by`（`Array(UUID)`）へそのトランザクション内で決着した配信の重複のない `_event_id` が決着の実行順（初出順）で自動的に記録される（決着を含まないトランザクションが出したイベントでは空配列 `[]` となる。記録するのはそのトランザクションで決着した直接の起因イベントだけであり、起因イベント自身が持つ `_caused_by` は畳み込まない）。
  * これにより、`DML → EMIT → ACK` の順で書くトランザクションや、コールバック終了時に `CommitTx.steps`（または一括末尾の `ExecuteTxRequest.steps`）へ `ACK ON <target> $receipt` を自動添付する公式 SDK の `msg.Transaction`（[Consumer ランタイム](sdk.ja.md#consumer-ランタイム)）でもそのまま因果リンクが記録され、1 つのトランザクションで複数件の配信をまとめて決着して集約イベントを出すファンイン処理では、集約元のすべての `_event_id` が記録される（独立した 1 対 1 の配信処理は、配信ごとに別トランザクションとして実行する）。
  * `_caused_by` はコミットのときに決まる項目である（[`EMIT`](streams.ja.md#emit)、[直接投入](#直接投入)、[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。`EMIT ASYNC INTO` の Outbox 転送でもそのまま宛先 Stream または Queue へ引き継がれるため（`EV-11`）、テナント軸やグローバル領域をまたぐ非同期イベント連鎖でも `WHERE has(_caused_by, $upstream_event_id)` で下流イベントを正確にたどれる。

## `SEEK`

```sql
SEEK CONSUMER <consumer>
  TO { EARLIEST | LATEST | TIMESTAMP <式> | SEQ <式> };
```

```sql
SEEK CONSUMER billing_audit_projector TO EARLIEST;
SEEK CONSUMER billing_audit_projector TO LATEST;
SEEK CONSUMER billing_audit_projector TO TIMESTAMP NOW() - INTERVAL '2 hours';
SEEK CONSUMER billing_audit_projector TO SEQ 12345;
```

| 指定 | 意味 |
| --- | --- |
| `TO EARLIEST` | 保持されている最初のイベントから受け取り直す |
| `TO LATEST` | すでに見えているイベントを飛ばし、これから見えるようになるイベントだけを受け取る |
| `TO TIMESTAMP` | `_visible_at` がその時刻以降のイベントから受け取り直す |
| `TO SEQ` | `_seq` がその値以上のイベントから受け取り直す |

* `SEEK CONSUMER` は Stream を購読する Consumer 専用の操作である（Queue は完了済みイベントを破棄するため `SEEK` を持たず、Queue 名を指定した場合は `OBJECT_NOT_FOUND` とする）。対象と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。対象でないテナントの配信には影響しない。
* `SEEK CONSUMER` を実行すると、対象のパーティションで配信中だったイベントの `receipt` は、すぐに無効になる（[`receipt`](#receipt)）。処理中だったイベントは、`max_inflight_per_tenant`（または `max_inflight`）の数からすぐに外れる。
* `SEEK CONSUMER` は、DLQ のイベントには影響しない。巻き戻した範囲に DLQ のイベントがあっても、再配信しない。戻すには [`REDRIVE`](#再投入) を使う。
* `SEEK CONSUMER` は、他の文と同じトランザクションに入れられる。たとえば Read モデルのテーブルの初期化と `SEEK CONSUMER` を同一トランザクションで確定すれば、ワーカーを止めずに再構築できる。

```sql
DELETE FROM hourly_sales;
SEEK CONSUMER billing_audit_projector TO TIMESTAMP NOW() - INTERVAL '2 hours';
```

## 一時停止

```sql
{ PAUSE | RESUME } CONSUMER <consumer>;
```

```sql
PAUSE CONSUMER billing_worker;
RESUME CONSUMER billing_worker;
```

Consumer の配信を、一時的に止める。依存先の障害の間に処理を止める場合などに使う（Queue の一時停止は [`PAUSE / RESUME QUEUE`](queues.ja.md#一時停止) にある）。

* これらの文は、運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。必要な権限は、[権限](security.ja.md#権限)にある。
* `PAUSE CONSUMER` は Meta Shard で確定した後、全データシャードへ停止を通知して適用を確認（応答しないシャードがある場合は Schema Lease の満了を待つ）してから成功を返す。そのため、`PAUSE CONSUMER` が成功を返した後、`RESUME CONSUMER` まで、その Consumer はどのシャードからも配信しない（`EV-10`）。待機のイベントも、再配信待ちのイベントも、先送り待ちのイベントも、配信しない。
* 配信中のイベントは、止めた後も、決着と `EXTEND` を受け付ける。
* `ack_wait` の期限および `NAK`・期限切れバックオフ・`DEFER` の遅延は、止めている間も進む。期限が切れたイベントは、再配信待ち（`deliver_count >= max_deliver` なら DLQ）になる。
* 止めている間も、新しく見えるようになったイベントは待機になる。保持の上限による削除も働く。
* `RESUME CONSUMER` の後は、溜まったイベントを、通常の順で配信する。処理しない場合は、再開の前に `SEEK CONSUMER ... TO LATEST` を実行する（[`SEEK`](#seek)）。
* `Consume` ストリームは、切らない。
* `SEEK CONSUMER`、`INSERT INTO <consumer>`、`INSERT INTO dead_letters()`、`REDRIVE`、`DELETE FROM dead_letters()` は、止めている間も実行できる。
* 止めた状態は、再起動、リーダーの交代、復元の後も変わらない。
* すでに止まっている Consumer への `PAUSE CONSUMER` と、すでに動いている Consumer への `RESUME CONSUMER` はエラーとせず、`paused_at` を書き換えずに現在のカタログ版が全データシャードへ適用済みであることを確認してから `changed = false` で成功を返す（新たに状態を切り替えたときは `changed = true`。通信断後の再送や複数ワーカーからの同時一時停止でも、成功を返した時点で `EV-10` が成り立つ）。
* 状態は、[`system.consumer_stats`](system-views.ja.md#systemconsumer_stats) で見られる。
