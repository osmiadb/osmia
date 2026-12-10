# Consumer

Stream と Consumer の関係およびイベントの流れは[オブジェクトと名前空間](objects.ja.md#stream-と-consumer)にある。DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)に、配信用の gRPC ストリームは[API](api.ja.md)にある。

## `CREATE CONSUMER`

```sql
CREATE CONSUMER [IF NOT EXISTS] <consumer> ON <stream> [(<項目> = <値>, ...)];
ALTER CONSUMER <consumer> SET (<項目> = <値>, ...);
```

```sql
CREATE CONSUMER billing_worker ON billing.invoice_paid (
  max_inflight_per_tenant = 4,
  ack_wait                = '30 seconds',
  max_deliver             = 5,
  max_defer               = 100,
  dead_letter_max_age     = '30 days',
  dead_letter_max_size    = '1 GiB'
);

CREATE CONSUMER email_worker ON email.welcome_jobs (
  max_inflight = 16,
  ack_wait     = '30 seconds'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `start_at` | `'LATEST'` | どこから受け取り始めるか。`'EARLIEST'` は保持されている最初から、`'LATEST'` は Consumer を作成した後に見えるようになるイベントから、時刻を書けば `_visible_at` がその時刻以降のイベントから。`'LIMITS'` の Stream の Consumer にだけ働く。`'WORKQUEUE'` の Stream の Consumer には、書けない。その Consumer は、保持されている可視イベントをすべて受け取る（[`CREATE STREAM`](streams.ja.md#create-stream)） |
| `max_inflight_per_tenant` | `16`（`TENANT KEY` Stream のみ） | 1 つのテナントについて、同時に処理中にできるイベントの数。`TENANT KEY` を宣言した Stream の Consumer にだけ設定でき、グローバル Stream（`TENANT KEY` なし）の Consumer に指定した場合はエラー（`INVALID_REQUEST`）とする |
| `max_inflight` | `16`（グローバル Stream のみ） | グローバル Stream（`TENANT KEY` なし）の Consumer において、同時に処理中にできるイベントの数。グローバル Stream の Consumer にだけ設定でき、`TENANT KEY` を宣言した Stream の Consumer に指定した場合はエラー（`INVALID_REQUEST`）とする |
| `ack_wait` | `'30 seconds'` | 配信してから ACK を待つ時間。過ぎたら再配信する |
| `max_deliver` | `20` | 先送り後の再配信を除いた配信の最大回数。この回数以上に達し、最後の配信が `NAK` か期限切れで終わったら、DLQ へ移す |
| `max_defer` | `100` | `DEFER` で先送りできる最大回数。この回数以上に達した状態でさらに `DEFER` されたら、DLQ へ移す |
| `retry_delay_min` | `'1 second'` | 遅延を指定しない `NAK` の後、最初に再配信するまでの待ち時間 |
| `retry_delay_max` | `'5 minutes'` | 遅延を指定しない `NAK` の後の待ち時間の上限 |
| `dead_letter_max_age` | `NULL`（上限なし） | DLQ に移したイベントを保持する期間 |
| `dead_letter_max_size` | `NULL`（上限なし） | 1 シャードあたり DLQ に保持する容量の上限。超えたらそのシャードの古いイベントから削除する |
| `completed_max_age` | `'24 hours'` | [`completed_events(<consumer>)`](#完了したイベントの記録と因果リンク) に完了・隔離の記録を保持する期間。`'0 seconds'` を指定すると完了記録を保存しない（無制限の肥大化を防ぐため `NULL` は指定できない） |
| `completed_max_size` | `'64 MiB'` | 1 シャードあたり `completed_events(<consumer>)` に保持する完了記録の容量の上限。超えたらそのシャードの古い記録から削除する（`NULL` は指定できない） |

* 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* Consumer は常に購読先 Stream の全体を購読する（部分購読のフィルタは持たない）。
* `'LIMITS'` の Stream には `0` 個以上の Consumer を作成でき、各 Consumer が独立して全イベントを受け取る。`'WORKQUEUE'` の Stream に作成できる Consumer は最大 `1` 個とし、すでに Consumer がある `'WORKQUEUE'` の Stream に 2 個目の Consumer を作ろうとした場合はエラー（`INVALID_REQUEST`）とする。
  * 理由：複数のワーカープロセスで負荷を分散するには、1 つの Consumer に複数の `Consume` ストリームをつなぐ（[配信と順序](#配信と順序)）。Stream 全体を購読するモデルでは `'WORKQUEUE'` に 2 つ目の Consumer を置く意味がなく、最大 `1` 個に限定することで Consumer 間の競合規則が不要になる。
* `'WORKQUEUE'` の Stream で `DROP CONSUMER` により Consumer を削除したときは、その Consumer の DLQ（および [`REDRIVE`](#再投入) で待機に戻したイベント）を削除し、通常の待機と処理中にあったイベントは未消費の可視イベントとして元の `_visible_at` と `_seq` の順で Stream に戻る（後から Consumer を作成すると再び配信対象に入る）。
* 一時的な Consumer は持たない。その場で中身を見るときは、[Stream を読む](streams.ja.md#stream-を読む)を使う。
* `ALTER CONSUMER` で変更できるのは、`ack_wait`、`max_deliver`、`max_defer`、`retry_delay_min`、`retry_delay_max`、`max_inflight_per_tenant`（`TENANT KEY` Stream の Consumer のみ）、`max_inflight`（グローバル Stream の Consumer のみ）、`dead_letter_max_age`、`dead_letter_max_size`、`completed_max_age`、`completed_max_size` とする。購読する Stream は変えられない。`start_at` は作成時にだけ意味を持つ。
* 既定値は、無設定で安全に運用できることを基準に決める（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。
  * `start_at = 'LATEST'`：既存の `'LIMITS'` Stream へ新しく Consumer を追加したときに、過去のイベントが一気に配信されるのを防ぐ。
  * `max_deliver = 20`（既定のバックオフと合わせて約 1 時間）：依存先の短時間障害や対応開始までの間にイベントを DLQ へ落とさず自動回復させる。回復見込みのない不測の失敗はワーカーが `TERM` で明示的に DLQ へ隔離する。
  * `max_defer = 100`：外部サービスのレート制限（HTTP 429 `Retry-After` など）やメンテナンス待機で `deliver_count` を消費せずに十分な回数だけ待機でき、かつアプリの不具合による無限先送りで処理中枠や順序キーが永久に塞がるのを防ぐ。
  * `dead_letter_max_age = NULL` / `dead_letter_max_size = NULL`：Stream の `max_age = NULL`・`max_size = NULL` と同じく、コミット済み・隔離済みのイベントを既定で黙って削除しない。古い隔離イベントの自動破棄を許容する用途では、利用者が明示的に上限を設定する。
  * `completed_max_age = '24 hours'` / `completed_max_size = '64 MiB'`：ペイロードを持たない固定長の完了メタデータだけを有限のリング予算で保持することで、「`'WORKQUEUE'` を含む特定のイベントをこの Consumer がいつ処理し終えたか」を直近 24 時間そのまま SQL で調査でき、かつディスク消費がシャードあたり最大 `64 MiB` に必ず収まる（不要な Consumer では `completed_max_age = '0 seconds'` で無効化できる）。

## イベントの状態

Consumer は、受け取る対象のイベントごとに、次の状態のどれか 1 つを持つ。状態は Consumer ごとに独立している。

| 状態 | 意味 |
| --- | --- |
| 待機 | 見えるようになり、配信を待っている |
| 配信中 | ワーカーに配信され、決着を待っている |
| 再配信待ち | `NAK` されたか、期限が切れて、次の配信を待っている |
| 先送り待ち | `DEFER` され、指定された遅延が過ぎて次に配信されるのを待っている |
| 完了 | `ACK` されたか、`SEEK` で飛ばされた。配信しない |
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
| `ACK` | 配信中から、完了になる |
| `NAK`、または `ack_wait` の期限切れ | 配信中から、再配信待ちになる（`defer_count` はそのまま残る）。すでに `deliver_count` が `max_deliver` 以上であれば、DLQ になる |
| `DEFER` | 配信中から、先送り待ちになり、`defer_count` を 1 増やす。すでに `defer_count` が `max_defer` 以上であれば、`defer_count` は増やさずに DLQ になる |
| `TERM` | 配信中から、DLQ になる |
| `REDRIVE` | DLQ から、待機になる。`deliver_count` と `defer_count` を 0 に戻す |
| `SEEK` | 指定した位置より前のイベントは完了に、位置以降のイベントは待機になる（待機になるイベントの `deliver_count`、`defer_count`、`redrive_count` は 0 に、`last_error` は `NULL` に戻す）。DLQ のイベントは変わらない |
| 保持の上限による削除（`max_age`、`DROP_OLDEST`） | DLQ 以外のイベントが、状態ごとなくなる |
| DLQ の上限による削除（`dead_letter_max_age`、`dead_letter_max_size`） | DLQ のイベントが、状態ごとなくなる |
| `DELETE FROM dead_letters()`（[削除](#削除)） | DLQ のイベントが、状態ごとなくなる |

* `'WORKQUEUE'` の Stream は、イベントが完了または DLQ になったときに、そのイベントを Stream から破棄する。
* `TRUNCATE` と `PURGE` による削除は、[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)にある。

### `receipt`

* `receipt` は、1 回の配信を表す文字列である。配信のたびに新しく発行する。中身に意味はなく、利用者は解釈しない。
* `receipt` は、その配信が配信中である間だけ有効である。次のどれかが起きると、無効になる。
  * その配信が決着した。
  * `ack_wait` の期限が切れた。
  * `SEEK` が、そのイベントのテナントを対象に実行された。
  * イベントが削除された。
  * Consumer が削除された。
* 無効な `receipt` を使った決着と `EXTEND` は、`RECEIPT_INVALID` で失敗する。配信の `receipt` を [`CANCEL`](streams.ja.md#cancel) に渡した場合と、未可視イベントの `receipt`（[未可視イベントの `receipt` と `EXTEND`](streams.ja.md#未可視イベントの-receipt-と-extend)）を `ACK`、`NAK`、`DEFER`、`TERM` に渡した場合も、`RECEIPT_INVALID` とする。
* `EXTEND` は、期限を、受け付けた時点から `ack_wait` 後に延ばす。延長の回数に上限はない。`receipt` と、[`system.inflight`](system-views.ja.md#systeminflight) の `delivered_at` は変わらない。
* 1 回の配信の `ack_wait` は、配信した時点の設定値で決まる。配信のメッセージは、この値を運ぶ（[API](api.ja.md#grpc-サービス定義)）。`EXTEND` で延ばす長さも、この値である。
* `ALTER CONSUMER` で `ack_wait` を変えても、すでに配信したイベントの期限は変わらない。変えた値は、変更の後の配信から使う。

## 配信と順序

* 1 つの Consumer には何本でも `Consume` ストリームをつなげる。接続したワーカーは 1 つの Consumer として配信を分け合い、各ワーカーが出したクレジットに応じて振り分けられる。
* テナント ID を持つイベントを購読できる認証情報の規則は、[トランザクションの外の RPC](tenants.ja.md#トランザクションの外の-rpc)にある。
* 同じ Data Shard に属するテナント（[`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) で遮断中のテナントを除く）の間では、ラウンドロビンで公平に配信する（再配信待ち・先送り待ちからの再配信を含め、配信件数の差は 1 を超えない）。Fence 中のテナントのイベントは `UNFENCE TENANT` まで配信しない。異なるシャードにまたがる配信では、入口ノードが対象シャード間でクレジットを配分する（[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)）。
* テナントごとに配信の割合を変える設定（重み）は、持たない。同じシャードに属するテナントは、同じ割合で配信を受ける。特定のテナントに多くの処理を割り当てたい場合は、そのテナントを専用シャードへピン留めするか、別の Stream と Consumer で受け取る。
* 配信のために使うメモリは、未処理のイベントを持つテナント（グローバル Stream ではその Stream）と順序キーの数に比例する。未処理のイベントのないテナントは、メモリを使わない。
* 同じテナント（グローバル Stream ではその Stream）の中では、見えるようになった順に配信する。この順は、`_visible_at` と `_seq` で決まる（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)）。`NAK` や `DEFER` によってイベントの `_visible_at` は変わらず、待ち時間を過ぎた再配信待ち・先送り待ちのイベントと配信できる待機のイベントが同時にあるときは、元の `_visible_at` と `_seq` の順に配信する。
* `max_inflight_per_tenant`（`TENANT KEY` Stream の Consumer）および `max_inflight`（グローバル Stream の Consumer）は、それぞれの範囲における処理中のイベント（配信中、再配信待ち、先送り待ち）を数える（[イベントの状態](#イベントの状態)）。処理中の数が上限以上である間は、その範囲の新たな待機のイベントを配信しない。ただし、すでに処理中として数えている再配信待ちと先送り待ちのイベントは、`ALTER CONSUMER` で上限を引き下げた後であっても、待ち時間が過ぎれば再配信する。
* 1 つの Consumer の、1 シャードの処理中のイベントの数には、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限に達した後のクレジットは、エラーにならずに待つ。
* `max_inflight_per_tenant = 1`（グローバル Stream では `max_inflight = 1`）を指定すると、その範囲のイベントは同時に処理されず、見えるようになった順に 1 件ずつ処理される。`NAK` または `DEFER` されたイベントが完了するか DLQ に移るまで、後続イベントは配信しない。
* 遅延を指定しない `NAK` の後は、`deliver_count` に応じて `retry_delay_min` から倍々に待ち時間を延ばし、`retry_delay_max` で頭打ちにする（ゆらぎを加える。`defer_count` はこの計算に含めない）。`NAK` または `DEFER` で遅延を指定した場合は、その時間だけ待つ。`ack_wait` を過ぎた場合は、すぐに再配信する。
* ワーカーとの `Consume` 接続が切れても、処理中のイベントは即座には再配信せず、`ack_wait` の期限切れを待ってから再配信する。一時的な通信断でワーカー側の処理が継続している場合に外部副作用が二重に起きるのを防ぐためである（[性能より整合性と安全性](../principles.ja.md#性能より整合性と安全性)）。

### 順序キーによる直列配信

* 同じ順序キー（[順序キー](streams.ja.md#順序キー)）を持つイベントは、Consumer ごとに 1 件ずつ、見えるようになった順に配信する。前のイベントが完了するか DLQ に移るまで、次のイベントは配信しない。
* 異なる順序キーのイベントは並行して配信する。`max_inflight_per_tenant` とテナント間の公平な配信はそのまま適用し、テナント内では順序キーに止められていないイベントのうち最も古いものから配信する。
* `NAK` または `DEFER` されたイベントは、完了するか DLQ に移るまで、その順序キーだけを止める。
* イベントが DLQ に移ったら、その順序キーの後続イベントの配信を再開する。1 件の不正なイベントでその順序キーの配信全体が止まり続けるのを防ぐためであり、後続を止める設定は持たない。
  * 1 件を飛ばすと後続を正しく処理できない場合は、業務更新および決着と同じトランザクション内で `dead_letters()` に同じ `_ordering_key` のイベントがあるかを確認し、あれば後続も `TERM` で DLQ に移す。原因の修正後に `REDRIVE CONSUMER <consumer> WHERE _ordering_key = $ordering_key` でまとめて戻すと、元の `_seq` 順で処理し直される。
* 時刻指定のイベントは、見えるようになった時点でその順序キーの待ち行列に並ぶ。`'WORKQUEUE'` の Stream で Consumer の削除後に新しく Consumer を作成したときは、保持中のイベントが元の `_visible_at` と `_seq` の位置に並ぶ。再投入したイベントは、その順序キーの待ち行列の最後に並ぶ。
* `SEEK` すると、巻き戻した範囲のイベントを順序キーごとに再び順番に配信する。
* テナントのすべてのイベントを一列に処理したい場合は、順序キーではなく `max_inflight_per_tenant = 1` を使う。

## `ACK` / `NAK` / `DEFER` / `TERM`

```sql
ACK ON <consumer> <receipt>;
NAK ON <consumer> <receipt> [DELAY <式>] [REASON <式>];
DEFER ON <consumer> <receipt> DELAY <式> [REASON <式>];
TERM ON <consumer> <receipt> [REASON <式>];
```

```sql
ACK ON billing_worker $receipt;
NAK ON billing_worker $receipt DELAY INTERVAL '10 minutes';
NAK ON billing_worker $receipt REASON 'payment API timeout';
DEFER ON billing_worker $receipt DELAY INTERVAL '30 seconds' REASON 'rate limited (Retry-After: 30)';
TERM ON billing_worker $receipt REASON 'unexpected downstream payload';
```

* 受け取ったイベントの決着を、テーブルの更新や `EMIT` と同じトランザクションで確定できる。トランザクション内の構造化 `Settlement`（`TxStep.settle` および `CommitTx.steps`）でも対象 Consumer 名 `target` と `receipt` を指定して同じ操作を行える（トランザクションの外の `Settle` RPC では不透明な `receipt` から担当シャードへ直接ルーティングする。[API](api.ja.md#設計方針)。対象を省いた旧 `ACK <receipt>` 等の構文は対象明示構文の実装と同時に退役させる）。文と構造化ステップに対象 `<consumer>` を明示することで、[`osmia lint`](cli.ja.md#osmia-lint)・[`osmia query check`](cli.ja.md#osmia-query-check)・[文の統計](system-views.ja.md#文の統計)が外部の設定ヒントなしに SQL とスキーマだけで対象 Consumer の存在・パーティション軸・`CONSUME` 権限を静的に検証・集計できる。
* `<consumer>` が存在しない場合は `OBJECT_NOT_FOUND`、`<consumer>` の購読先 Stream のパーティション軸（`TENANT KEY` Stream では同じテナント型の `tenant`、グローバル Stream では Shard 0）とトランザクションの指定が合わない場合は `INVALID_REQUEST` とする。
* **失敗と異常の使い分け：**
  * **一時的な障害・待機：** 外部 API の一時失敗は `NAK`、レート制限やメンテナンス待機は `DEFER`、下流全体の長期停止は [`PAUSE CONSUMER`](#一時停止) で扱う。
  * **想定内の業務失敗と状態補償：** 決済拒否、退会済み宛先、重複排除ロックの解放、業務テーブルの `status = 'FAILED'` 記録、ファンインの完了判定といったアプリケーションの正常な状態遷移は、DLQ を業務フローの分岐として使わず、同じトランザクション内でテーブル更新（および必要に応じた通知 Stream への `EMIT`）と **`ACK`** で原子的に完了させる。ワーカープロセスのクラッシュが繰り返された最終試行での自動補償は、公式 SDK の最終試行失敗コールバックで行う（[Consumer ランタイム](sdk.ja.md#consumer-ランタイム)）。
  * **想定外の毒イベント（Poison Event）の隔離：** バグや想定外データでアプリが処理しきれなかったイベントだけを、`TERM` または `max_deliver`・`max_defer` 到達によって [DLQ](#dlq) へ隔離し、順序キーと `max_inflight_per_tenant` の詰まりを解除して人間や運用ツールによる調査・再投入へ回す。
* `<receipt>` と `REASON` は `STRING` の式で、`DELAY` は `INTERVAL` の式で書く。`DELAY` の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* `NAK` の `DELAY` と、各決着の `REASON` に `NULL` が渡った場合は、指定なしとして扱う（Protobuf の `Nak`、`Defer`、`Term` では、`reason` の空文字列を指定なしとして扱う）。`<receipt>` または `DEFER` の `DELAY` に `NULL` が渡った場合（および Protobuf の `Defer` で `delay` を省略した場合）はエラー（`INVALID_VALUE`）とする。
* `Settle` RPC で `Nak` または `Defer` の `delay`、あるいは `Nak`、`Defer`、`Term` の `reason` が `INVALID_VALUE` となる場合は、RPC 全体を断らず、その要素の `SettleResult.error_reason` に `INVALID_VALUE` を返し、他の要素は独立に適用する（値の検査は `receipt` の照合より先に行う）。トランザクション内の SQL 文および構造化 `Settlement`（`TxStep.settle` と `CommitTx.steps`）では、トランザクション全体を `INVALID_VALUE` でアボートする。
* `DEFER` は、失敗ではない待機（外部サービスのレート制限やメンテナンス待機、ワーカー終了時の未着手イベントの返却など）のために、次の再配信で `deliver_count` を増やさずに指定時間後に同じイベントを再配信させる。すでに `defer_count` が `max_defer` 以上であれば、エラーにはせずコミット時に DLQ へ移す（`_dead_letter_reason = 'MAX_DEFER'`）。
* `NAK` と `DEFER` の遅延は、コミット時刻（[トランザクションの時刻](transactions.ja.md#トランザクションの時刻)）から数える。
* `NAK`、`DEFER`、`TERM` には `REASON` で任意の理由を付けられる。長さの上限は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。`REASON` を指定した場合は、その回で DLQ に移らないときもそのイベントの最後の理由を上書きし、指定しなかった場合はそれまでの理由を保つ。記録された理由は DLQ 移行時に `_last_error` として残る。
* `TERM` したイベントは DLQ へ移す。
* 決着はコミットしたときにだけ効く。トランザクションがアボートした場合、イベントは処理中のまま残り、`ack_wait` を過ぎると再配信される。
* コミットのときに `receipt` が指定した `<consumer>`（およびトランザクションのテナント）の現在有効な配信 `receipt` であることを確かめる（[`receipt`](#receipt)）。別のテナントの `receipt` は `TENANT_MISMATCH`、別の Consumer や未可視イベントの `receipt`・期限切れや決着済みの `receipt` は `RECEIPT_INVALID` でトランザクション全体をアボートする。
* 1 つのトランザクションに同じ `receipt` を 2 回書いた場合（[`CANCEL`](streams.ja.md#cancel) や構造化 `Settlement` との重複を含む）はエラー（`INVALID_REQUEST`）とする。
* `EXTEND` はトランザクションに含めない（`Settle` RPC で送る）。公式 SDK の自動延長とハンドラ実行時間の上限は、[Consumer ランタイム](sdk.ja.md#consumer-ランタイム)にある。

## DLQ

* Consumer を作ると、その Consumer 専用の型付き隔離領域（DLQ）が自動で用意される。Consumer を削除すると、その DLQ も削除される。
* `deliver_count` が `max_deliver` 以上に達し最後の配信が `NAK` か期限切れで終わったイベント、`defer_count` が `max_defer` 以上に達した状態でさらに `DEFER` されたイベント、および `TERM` されたイベントを DLQ へ移す。移行したイベントは購読先 Stream の型付き列（`TENANT KEY` 列を含む）の値をそのまま引き継ぐ。
* DLQ は `dead_letter_max_age` と `dead_letter_max_size` の範囲で保持し、上限が設定されていてそれに達した場合は古いイベントから削除する。
* DLQ の容量は、Stream の `max_size` と `max_size_per_tenant` に数えない。
* DLQ は SQL の `dead_letters(<consumer>)` で読める。購読先 Stream の型付き列（`TENANT KEY` 列を含む）を引き継ぐため、`CAST` や JSON パースなしで業務テーブルをサブクエリで読み合わせて、テナント別・エラー別に調査できる。[ページング](api.ja.md#ページング)で補う一意なキーは、`_event_id` である。キーの順に読める `ORDER BY` は、`_dead_lettered_at` だけのものである。
* [`osmia import`](cli.ja.md#osmia-export-と-osmia-import) による DLQ 状態の復元や結合テストの初期データ投入では、`ExecuteTx` の構造化 `DeadLetterMutation`（[設計方針](api.ja.md#設計方針)）によって、同じ Stream の他の Consumer へ配信することなく指定した Consumer の DLQ へイベントを直接格納できる。
  * 各要素は対象 `consumer`、購読先 Stream の通常列を指定する `columns` と `values`、`headers`、任意の `ordering_key` と `name`、`dead_letter_reason`（`'MAX_DELIVER'`、`'MAX_DEFER'`、または `'TERM'`。それ以外は `INVALID_VALUE`）、任意の `last_error`（1 KiB 超は `INVALID_VALUE`）、`deliver_count`（1 以上。`0` は `INVALID_VALUE`）、`redrive_count`、`defer_count`（`dead_letter_reason = 'MAX_DEFER'` で `0` の場合は `INVALID_VALUE`）を持ち、`TENANT KEY` Stream の Consumer では同じテナント型を `tenant` に指定したトランザクションでそのテナントの DLQ に、グローバル Stream の Consumer ではテナント未指定（Shard 0）のトランザクションでその Consumer の DLQ に入る（パーティション軸が合わない場合は `INVALID_REQUEST`）。`columns`・`values`（`TENANT KEY` 列の省略時自動補完と不一致時の `TENANT_MISMATCH`、省略列への `DEFAULT` 適用、生成列の計算、`NOT NULL`・`CHECK` 制約検証）と `headers`・イベントサイズの上限は購読先 Stream への同期 `EMIT INTO` と同じ規則で検証し、コミット時にリーダーが新しい `_event_id` と対象 Stream の単調増加 `_seq`、およびコミット時刻の `_emitted_at`・`_visible_at`・`_dead_lettered_at` を与え（`_schedule`・`_scheduled_at`・`_schedule_trigger` は `NULL`、`_caused_by` は同じトランザクションで先に決着した配信があればその `_event_id` 列）、`dead_letter_max_size` の上限（古いイベントからの削除）を適用する。必要な権限は対象 Consumer の `REDRIVE` と `DELETE` の両方（`TENANT KEY` Stream ではそのテナント型の `ANY TENANT` も）とする。

### DLQ のイベントの列

`dead_letters(<consumer>)` は、[Stream を読む](streams.ja.md#stream-を読む)のシステム列 11 列の直後に次のシステム列 6 列を返し、その後に購読先 Stream の定義列（`TENANT KEY` 列を含む、定義順）を返す。

| システム列 | 型 | 内容 |
| --- | --- | --- |
| `_dead_lettered_at` | `TIMESTAMP` | DLQ に移った時刻 |
| `_dead_letter_reason` | `STRING` | `'MAX_DELIVER'`（`deliver_count` が `max_deliver` 以上で `NAK` または期限切れになった）、`'MAX_DEFER'`（`defer_count` が `max_defer` 以上でさらに `DEFER` された）、または `'TERM'` |
| `_last_error` | `Nullable(STRING)` | 最後に `NAK`、`DEFER`、または `TERM` で付けた理由。一度も付いていなければ `NULL` |
| `_deliver_count` | `UINT64` | DLQ に移るまでに配信した回数（先送り後の再配信を除く） |
| `_redrive_count` | `UINT64` | 再投入した回数。`SEEK` でイベントが待機に戻ると 0 に戻る |
| `_defer_count` | `UINT64` | DLQ に移るまでに `DEFER` で先送りした回数 |

### 再投入

```sql
REDRIVE CONSUMER <consumer>
  [WHERE <条件>]
  [LIMIT <n>];
```

```sql
-- 型付き列と失敗理由で絞って再投入する
REDRIVE CONSUMER email_worker
  WHERE _dead_letter_reason = 'MAX_DELIVER'
    AND _dead_lettered_at > $since
  LIMIT 10;

-- テーブルのデータを修正してから同じトランザクションで再投入する
BEGIN FOR TENANT billing.workspace_id '019512ef-0000-7000-8000-000000000001';
  UPDATE billing.invoices SET amount = $amount WHERE id = $invoice_id;
  REDRIVE CONSUMER billing_worker WHERE invoice_id = $invoice_id;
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

* **対象の選択：** `WHERE` には `dead_letters()` と同じ列（システム列および購読先 Stream の定義列、サブクエリを含む）を使った条件を書く。`WHERE` を省略すると全件を対象とする。`LIMIT` を指定すると `_dead_lettered_at` の古い順にその件数までを戻す。戻した件数を返し、[`assert`](sql.ja.md#assert) で検証できる。事前の確認には同じ条件で `SELECT count(*) FROM dead_letters(<consumer>) WHERE ...` を使う。
* **移動と状態のリセット：** コミット時に DLQ から待ち行列へ移動する（コピーではなく移動。アボート時は DLQ に残る）。その Consumer にだけ配信され、`'LIMITS'` Stream の他 Consumer には配信されない。`_deliver_count` と `_defer_count` は 0 に戻し、`_redrive_count` は数え続ける（`_last_error` はそのまま残る）。`_event_id` と `_seq` は変わらず、`receipt` は配信のたびに新しくなる。
* **並び順と保持：** コミット時点で見えるようになったものとして、そのテナントの待ち行列（順序キーがあればその待ち行列）の末尾に並べる。同じ文で戻したイベントどうしは、テナントごとに `_seq` 順に並べる。再投入したイベントにも `max_inflight_per_tenant` を適用する。再投入したイベントは、完了するか DLQ に移るまで保持する（Stream の `max_age` を過ぎたイベントや `'WORKQUEUE'` の Consumer でも再投入できる）。
* **テナントとトランザクション：** 対象と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。他の DML や `EMIT` と原子的に確定できる。トランザクションの上限を超える場合は `TX_TOO_LARGE` となり、`LIMIT` 付きで戻した件数が 0 になるまで繰り返す。
* **配信の速さ：** 再投入に専用のレート制限は設けない。再投入したイベントの配信速度は、通常の配信と同じくワーカーのクレジットと `max_inflight_per_tenant` で制御する。
* **CLI：** `osmia dlq redrive <consumer> [--where <条件>] [--dry-run]` で、対象件数の内訳を確認し、`LIMIT` 付きで分割しながら安全に再投入できる。

### 削除

```sql
DELETE FROM dead_letters(<consumer>) [WHERE <条件>] [LIMIT <n>] [RETURNING <列>, ...];
```

```sql
-- 再投入しないと決めたイベントを消す
DELETE FROM dead_letters(email_worker)
  WHERE _dead_letter_reason = 'TERM' AND _dead_lettered_at < $before;
```

* DLQ のイベントを、その Consumer の DLQ から消す。Stream に残っているイベントと、他の Consumer には、影響しない。
* `WHERE` と `RETURNING` には、`dead_letters()` の列（システム列と購読先 Stream の定義列）を書ける。`WHERE` を省略すると、そのトランザクションから見える DLQ のイベントを、すべて消す。
* `LIMIT` を指定すると、`_dead_lettered_at` の古い順に、その件数までを消す（[再投入](#再投入)の `LIMIT` と同じ）。
* 対象になるイベントの範囲と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。
* コミットしたときに消える。他の DML や `EMIT` と、同じトランザクションで確定できる。
* 消したイベントは、`REDRIVE` で戻せない。その Consumer には、配信しない。ただし、`'LIMITS'` の Stream にイベントが残っている場合は、`SEEK` で巻き戻すと、再び配信の対象になる。DLQ の上限によって削除されたイベントも、同じである。
* 消した件数を返す（[文の結果](sql.ja.md#文の結果)）。
* 消す量は、トランザクションの書き込みの上限に数える。上限を超える場合は、`LIMIT` 付きで、消した件数が 0 になるまで繰り返す。
* `DELETE` を書けるのは、`dead_letters()` だけである。`FROM <stream>`、`scheduled_events()`、`completed_events()` には、書けない。まだ見えていないイベントを取り消すには、[`CANCEL`](streams.ja.md#cancel) を使う。
* **CLI：** `osmia dlq delete <consumer> [--where <条件>] [--dry-run]` で、対象の件数と内訳を確かめ、分割しながら消せる。

## 完了したイベントの記録と因果リンク

```sql
SELECT _event_id, _seq, _completed_at, _outcome, _deliver_count, _defer_count, _last_error
FROM completed_events(billing_worker)
WHERE _completed_at >= NOW() - INTERVAL '1 hour'
ORDER BY _completed_at DESC;
```

`'WORKQUEUE'` Stream（消費と同時にイベント本体を破棄する）や複数段の非同期パイプラインにおいて、アプリケーション側に別途監査テーブルを作らなくても「特定の `_event_id` をどの Consumer がいつ完了・隔離し、そこからどの下流イベントが派生したか」を SQL でそのまま追跡できるよう、**ペイロードを持たない有界の完了記録 `completed_events(<consumer>)`** と **トランザクション内の自動因果リンク `_caused_by`** を提供する（`EV-12`）。

* **記録のタイミングと `completed_events(<consumer>)` の列：**
  * Consumer の設定 `completed_max_age` が `'0 seconds'` より大きい間、イベントの配信が **`ACK` で完了**したとき、または **`TERM`・`max_deliver` 到達・`max_defer` 到達で DLQ へ移行**したときに、そのコミット（期限切れによる DLQ 移行では期限切れ遷移の確定エントリ）と同じ `LSN` で 1 件の完了記録を書く（`SEEK` による位置移動や `REDRIVE` 前の途中 `NAK` / `DEFER` では完了記録を書かない。`REDRIVE` 後に再び `ACK` または DLQ 移行したときは、その時点の新しい完了記録が追加される）。
  * `'WORKQUEUE'` の即時破棄とディスク効率を損なわないよう、イベントの定義列や `_headers` は複製せず、次の固定メタデータ列だけを返す。

| 列 | 型 | 内容 |
| --- | --- | --- |
| `_event_id` | `UUID` | イベントの ID |
| `_seq` | `UINT64` | 購読先 Stream におけるイベントの番号 |
| `<TENANT KEY の列>` | 購読先 Stream のテナント型 | 購読先 Stream が `TENANT KEY` を宣言している場合のみ、その定義列名とテナント型で返す（グローバル Stream の Consumer では持たない） |
| `_completed_at` | `TIMESTAMP` | `ACK` または DLQ 移行が確定した時刻 |
| `_outcome` | `STRING` | `'ACK'`、`'TERM'`、`'MAX_DELIVER'`、または `'MAX_DEFER'` |
| `_deliver_count` | `UINT64` | 確定時点までに配信した回数（先送り後の再配信を除く） |
| `_defer_count` | `UINT64` | 確定時点までに `DEFER` で先送りした回数 |
| `_redrive_count` | `UINT64` | 確定時点までに `REDRIVE` された回数 |
| `_last_error` | `Nullable(STRING)` | 最後に `NAK`・`DEFER`・`TERM` で付いていた理由（なければ `NULL`） |

* **保持・容量上限・消去：**
  * 各シャードで `completed_max_age` を過ぎた記録と `completed_max_size` を超えた古い記録（`_completed_at` 昇順）を自動削除する。この容量は Stream の `max_size`・`max_size_per_tenant` および `dead_letter_max_size` には数えない。`ALTER CONSUMER ... SET (completed_max_age = '0 seconds')` に変更すると新規記録を止め、既存の記録もバックグラウンドで回収する。
  * `TRUNCATE STREAM`、`PURGE TENANT`（物理消去 24 時間上限 `SE-8` を含む）、および `DROP CONSUMER` は、対象範囲の完了記録も即座に消す。
* **権限・ページング・競合範囲：**
  * `completed_events(<consumer>)` を読むのに必要な権限は、購読先 Stream の `SELECT` 権限（`TENANT KEY` Stream を `tenant` 未指定の `Query` で横断参照するときは、あわせてそのテナント型の `CROSS TENANT SELECT` 権限）である（[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
  * [ページング](api.ja.md#ページング)で補う一意なキーは `(_completed_at, _seq)`（`_completed_at` がすでに `ORDER BY` にある場合は `_seq`）であり、キーの順に読める `ORDER BY` は `_completed_at` だけのものである。`_completed_at`、`_event_id`、および `TENANT KEY` の列への条件は走査範囲とトランザクションの読んだ範囲（[競合の条件](transactions.ja.md#競合の条件)）を狭め、[`EXPLAIN`](sql.ja.md#explain) にも `object_type = 'completed_events'` として現れる。
* **トランザクション内の自動因果リンク（`_caused_by`）：**
  * 1 つのトランザクション（`ExecuteTx` または `Transaction`）の中で 1 件以上の Consumer 配信を決着（`ACK`・`NAK`・`DEFER`・`TERM`、SQL 文・構造化 `TxStep.settle`・`CommitTx.steps` のいずれも含む）した**後**にイベントを発行（同期 `EMIT INTO`、非同期 `EMIT ASYNC INTO`、`TRIGGER SCHEDULE`、または構造化 `TxStep.emit`）すると、発行された各イベントのシステム列 `_caused_by`（`Array(UUID)`）に、その時点までに同じトランザクション内で決着した配信の `_event_id` が決着の実行順で自動的に記録される（決着より前に発行したイベントや、決着を含まないトランザクションが出したイベントでは空配列 `[]` となる）。
  * `_caused_by` は `EMIT ASYNC INTO` の Outbox 転送でもそのまま宛先 Stream へ引き継がれるため（`EV-11`）、テナント軸やグローバル領域をまたぐ非同期イベント連鎖でも `WHERE has(_caused_by, $upstream_event_id)` で下流イベントを正確にたどれる。

## `SEEK`

```sql
SEEK CONSUMER <consumer>
  TO { EARLIEST | LATEST | TIMESTAMP <式> | SEQ <式> };
```

```sql
SEEK CONSUMER billing_projector TO EARLIEST;
SEEK CONSUMER billing_projector TO LATEST;
SEEK CONSUMER billing_projector TO TIMESTAMP NOW() - INTERVAL '2 hours';
SEEK CONSUMER billing_projector TO SEQ 12345;
```

| 指定 | 意味 |
| --- | --- |
| `TO EARLIEST` | 保持されている最初のイベントから受け取り直す |
| `TO LATEST` | すでに見えているイベントを飛ばし、これから見えるようになるイベントだけを受け取る |
| `TO TIMESTAMP` | `_visible_at` がその時刻以降のイベントから受け取り直す |
| `TO SEQ` | `_seq` がその値以上のイベントから受け取り直す |

* 対象と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。対象でないテナントの配信には影響しない。
* `SEEK` を実行すると、対象のテナントで配信中だったイベントの `receipt` は、すぐに無効になる（[`receipt`](#receipt)）。対象のテナントで処理中だったイベントは、`max_inflight_per_tenant` の数からすぐに外れる。
* `SEEK` は、DLQ のイベントには影響しない。巻き戻した範囲に DLQ のイベントがあっても、再配信しない。戻すには [`REDRIVE`](#再投入) を使う。
* `'WORKQUEUE'` の Stream の Consumer に対する `SEEK` はエラー（`INVALID_REQUEST`）とする。
* `SEEK` は、他の文と同じトランザクションに入れられる。たとえば Read モデルのテーブルの初期化と `SEEK` を同一トランザクションで確定すれば、ワーカーを止めずに再構築できる。

```sql
DELETE FROM hourly_sales;
SEEK CONSUMER billing_projector TO TIMESTAMP NOW() - INTERVAL '2 hours';
```

## 一時停止

```sql
{ PAUSE | RESUME } CONSUMER <consumer>;
```

```sql
PAUSE CONSUMER email_worker;
RESUME CONSUMER email_worker;
```

Consumer の配信を、一時的に止める。依存先の障害の間に処理を止める場合などに使う。

* これらの文は、運用制御の文であり、`Control` RPC で送る（[文の送り方](sql.ja.md#文の送り方)）。必要な権限は、[権限](security.ja.md#権限)にある。
* `PAUSE CONSUMER` は Meta Raft で確定した後、全 Data Shard へ停止を通知して適用を確認（応答しないシャードがある場合は Schema Lease の満了を待つ）してから成功を返す。そのため、`PAUSE CONSUMER` が成功を返した後、`RESUME CONSUMER` まで、その Consumer はどのシャードからも配信しない（`EV-10`）。待機のイベントも、再配信待ちのイベントも、先送り待ちのイベントも、配信しない。
* 配信中のイベントは、止めた後も、決着と `EXTEND` を受け付ける。
* `ack_wait` の期限および `NAK` と `DEFER` の遅延は、止めている間も進む。期限が切れたイベントは、再配信待ちになる。
* 止めている間も、新しく見えるようになったイベントは待機になる。保持の上限による削除も働く。
* `RESUME CONSUMER` の後は、溜まったイベントを、通常の順で配信する。処理しない場合は、再開の前に `SEEK ... TO LATEST` を実行する（[`SEEK`](#seek)）。
* `Consume` ストリームは、切らない。
* `SEEK`、`REDRIVE`、`DELETE FROM dead_letters()` は、止めている間も実行できる。
* 止めた状態は、再起動、リーダーの交代、復元の後も変わらない。
* 止まっている Consumer への `PAUSE CONSUMER` と、止まっていない Consumer への `RESUME CONSUMER` は、エラー（`INVALID_STATE`）とする。
* 状態は、[`system.consumers`](system-views.ja.md#systemconsumers) で見られる。
