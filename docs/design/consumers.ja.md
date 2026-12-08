# Consumer

Stream と Consumer の関係およびイベントの流れは[オブジェクトと名前空間](objects.ja.md#stream-と-consumer)にある。DDL の設定項目の書き方は[スキーマの変更](schema-changes.ja.md#ddl-の設定項目の書き方)に、配信用の gRPC ストリームは[API](api.ja.md)にある。

## `CREATE CONSUMER`

```sql
CREATE CONSUMER [IF NOT EXISTS] <consumer> ON <stream> [(<項目> = <値>, ...)];
ALTER CONSUMER <consumer> SET (<項目> = <値>, ...);
```

```sql
CREATE CONSUMER email_worker ON async_jobs (
  filter                  = 'email.send.*',
  max_inflight_per_tenant = 4,
  ack_wait                = '30 seconds',
  max_deliver             = 5,
  max_defer               = 100,
  dead_letter_max_age     = '30 days',
  dead_letter_max_size    = '1 GiB'
);
```

| 項目 | 既定値 | 内容 |
| --- | --- | --- |
| `filter` | `'#'`（`_` で始まる予約 `TYPE` を除くすべての `TYPE`） | 受け取る `TYPE` のパターン（[フィルタ](#フィルタ)） |
| `start_at` | `'LATEST'` | どこから受け取り始めるか。`'EARLIEST'` は保持されている最初から、`'LATEST'` は Consumer を作成した後に見えるようになるイベントから、時刻を書けば `visible_at` がその時刻以降のイベントから。`'LIMITS'` の Stream の Consumer にだけ働く。`'WORKQUEUE'` の Stream の Consumer には、書けない。その Consumer は、保持されているイベントのうち、フィルタに一致するものをすべて受け取る（[`CREATE STREAM`](streams.ja.md#create-stream)） |
| `max_inflight_per_tenant` | `16` | 1 つのテナントについて、同時に処理中にできるイベントの数 |
| `ack_wait` | `'30 seconds'` | 配信してから ACK を待つ時間。過ぎたら再配信する |
| `max_deliver` | `20` | 先送り後の再配信を除いた配信の最大回数。この回数以上に達し、最後の配信が `NAK` か期限切れで終わったら、DLQ へ移す |
| `max_defer` | `100` | `DEFER` で先送りできる最大回数。この回数以上に達した状態でさらに `DEFER` されたら、DLQ へ移す |
| `retry_delay_min` | `'1 second'` | 遅延を指定しない `NAK` の後、最初に再配信するまでの待ち時間 |
| `retry_delay_max` | `'5 minutes'` | 遅延を指定しない `NAK` の後の待ち時間の上限 |
| `dead_letter_max_age` | `'14 days'` | DLQ に移したイベントを保持する期間。`NULL` と書くと、上限を設けない |
| `dead_letter_max_size` | `'1 GiB'` | 1 シャードあたり DLQ に保持する容量の上限。超えたらそのシャードの古いイベントから削除する。`NULL` と書くと、上限を設けない |

* 値の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* 一時的な Consumer は持たない。その場で中身を見るときは、[Stream を読む](streams.ja.md#stream-を読む)を使う。
* `ALTER CONSUMER` で変更できるのは、`filter`、`ack_wait`、`max_deliver`、`max_defer`、`retry_delay_min`、`retry_delay_max`、`max_inflight_per_tenant`、`dead_letter_max_age`、`dead_letter_max_size` とする。購読する Stream は変えられない。`start_at` は作成時にだけ意味を持つ。
* 既定値は、無設定で安全に運用できることを基準に決める（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。
  * `start_at = 'LATEST'`：既存の Stream へ新しく Consumer を追加したときに、過去のイベントが一気に配信されるのを防ぐ。
  * `max_deliver = 20`（既定のバックオフと合わせて約 1 時間）：依存先の短時間障害や対応開始までの間にイベントを DLQ へ落とさず自動回復させる。回復見込みのない失敗はワーカーが `TERM` で明示的に DLQ へ送る。
  * `max_defer = 100`：外部サービスのレート制限（HTTP 429 `Retry-After` など）やメンテナンス待機で `deliver_count` を消費せずに十分な回数だけ待機でき、かつアプリの不具合による無限先送りで処理中枠や順序キーが永久に塞がるのを防ぐ。
  * `dead_letter_max_age = '14 days'` / `dead_letter_max_size = '1 GiB'`：長期休暇をまたいでも調査前に消えず、かつ障害時の大量退避でディスクや本来の配信を止めない上限とする。

### フィルタ

* フィルタのワイルドカードは、`*` がちょうど 1 階層に、`#` が 0 階層以上に一致する（AMQP トピックの記法）。たとえば `email.#` は、`email` と `email.send.welcome` の両方に一致する。
* `_` で始まる予約 `TYPE`（[`TYPE`](streams.ja.md#type)）は、フィルタの最初の階層が文字 `_` で始まるとき（`'_dlq.#'`、`'_dlq.public.email_worker'` など）にだけ一致する。最初の階層が `*` または `#` のフィルタ（既定の `'#'`、`'*.#'`、`'#._dlq.#'` など）は、`_` で始まる `TYPE` に一致しない。
* `'WORKQUEUE'` の Stream では、`CREATE CONSUMER` でも `ALTER CONSUMER` でも、ワイルドカードを含めて他の Consumer とフィルタが重なる指定はできない（`INVALID_REQUEST`）。最初の階層が `_` で始まらないフィルタと、`_` で始まるフィルタは、一致する `TYPE` の集合が交わらないため重ならない。
* `ALTER CONSUMER` で `filter` を変えたとき、まだ見えていないイベントは、見えるようになる時点で新しいフィルタで判定する。すでに配信中・再配信待ち・先送り待ち・DLQ にあるイベントと、[`REDRIVE`](#再投入) で待機に戻したイベントは、そのままその Consumer に残り、完了するか DLQ に移るまで処理される。
* `'LIMITS'` の Stream で `filter` を変えたとき、待機のイベント（`REDRIVE` で戻したものを除く）のうち新しいフィルタに一致しないものは、待機から外れて完了になる（Stream のイベントは消えない）。変更より前に見えていたイベントのうち変更前のフィルタに一致していなかったものは、自動では待機に入らない（過去の保持イベントを新しいフィルタで受け取り直すには [`SEEK`](#seek) を使う）。
* `'WORKQUEUE'` の Stream で `filter` を変えたとき、待機のイベント（`REDRIVE` で戻したものを除く）のうち新しいフィルタに一致しないものは待機から外れ、その時点でフィルタが一致する他の Consumer があればその待機に、なければどの Consumer のフィルタにも一致しないイベントに戻る。どの Consumer のフィルタにも一致せず Stream に残っていた見えているイベントのうち新しいフィルタに一致するものは、元の `visible_at` と `seq` の順で待機に入る。`DROP CONSUMER` で Consumer を削除したときも、`REDRIVE` で戻したものを除く未処理のイベントは、同じ規則で他の Consumer の待機または一致しないイベントに移る（`REDRIVE` で戻したイベントは DLQ とともに消える）。

## イベントの状態

Consumer は、受け取る対象のイベントごとに、次の状態のどれか 1 つを持つ。状態は Consumer ごとに独立している。

| 状態 | 意味 |
| --- | --- |
| 待機 | 見えるようになり、配信を待っている |
| 配信中 | ワーカーに配信され、決着を待っている |
| 再配信待ち | `NAK` されたか、期限が切れて、次の配信を待っている |
| 先送り待ち | `DEFER` され、指定された遅延が過ぎて次に配信されるのを待っている |
| 完了 | `ACK` されたか、`SEEK` で飛ばされたか、`'LIMITS'` の Stream で `filter` の変更により待機から外れた。配信しない |
| DLQ | DLQ に移った |

* 「処理中」は、配信中、再配信待ち、先送り待ちを合わせたものである。
* 「未処理」は、待機と処理中を合わせたものである。
* 「決着」は、ワーカーが配信に対して `ACK`、`NAK`、`DEFER`、`TERM` のどれかを確定する操作である。

状態は、次のきっかけで変わる。

| きっかけ | 変わり方 |
| --- | --- |
| フィルタに一致するイベントが見えるようになる | 待機になる |
| 待機または再配信待ちから配信する | 配信中になる。`deliver_count` を 1 増やし、新しい `receipt` を発行する |
| 先送り待ちから配信する | 配信中になる。`deliver_count` と `defer_count` は変えず、新しい `receipt` を発行する |
| `ACK` | 配信中から、完了になる |
| `NAK`、または `ack_wait` の期限切れ | 配信中から、再配信待ちになる（`defer_count` はそのまま残る）。すでに `deliver_count` が `max_deliver` 以上であれば、DLQ になる |
| `DEFER` | 配信中から、先送り待ちになり、`defer_count` を 1 増やす。すでに `defer_count` が `max_defer` 以上であれば、`defer_count` は増やさずに DLQ になる |
| `TERM` | 配信中から、DLQ になる |
| `REDRIVE` | DLQ から、待機になる。`deliver_count` と `defer_count` を 0 に戻す |
| `SEEK` | 指定した位置より前のイベントは完了に、位置以降のイベントのうちその時点のフィルタに一致するものは待機になる（待機になるイベントの `deliver_count` と `defer_count` は 0 に、`last_error` は `NULL` に戻す）。DLQ のイベントは変わらない |
| `ALTER CONSUMER` による `filter` の変更 | 配信中・再配信待ち・先送り待ち・DLQ のイベントと、`REDRIVE` で戻した待機のイベントは変わらない。その他の待機のイベントと、`'WORKQUEUE'` の一致していなかったイベントは、[フィルタ](#フィルタ)の規則で移る |
| 保持の上限による削除（`max_age`、`DROP_OLDEST`） | DLQ 以外のイベントが、状態ごとなくなる |
| DLQ の上限による削除（`dead_letter_max_age`、`dead_letter_max_size`） | DLQ のイベントが、状態ごとなくなる |
| `DELETE FROM dead_letters()`（[削除](#削除)） | DLQ のイベントが、状態ごとなくなる |

* `'WORKQUEUE'` の Stream は、イベントが完了または DLQ になったときに、そのイベントを Stream から破棄する。
* イベントが DLQ になるときのシステムイベントの発行規則は、[DLQ 移行イベント](#dlq-移行イベント)にある。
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
* テナントなしのイベントは、まとめて 1 つのテナントと同じように、ラウンドロビンに加わる。
* 配信のために使うメモリは、未処理のイベントを持つテナントと順序キーの数に比例する。未処理のイベントのないテナントは、メモリを使わない。
* テナントの中では、見えるようになった順に配信する。この順は、`visible_at` と `seq` で決まる（[時刻指定のイベント](streams.ja.md#時刻指定のイベント)）。`NAK` や `DEFER` によってイベントの `visible_at` は変わらず、待ち時間を過ぎた再配信待ち・先送り待ちのイベントと配信できる待機のイベントが同時にあるときは、元の `visible_at` と `seq` の順に配信する。
* `max_inflight_per_tenant` は、処理中のイベント（配信中、再配信待ち、先送り待ち）を数える（[イベントの状態](#イベントの状態)）。処理中の数が `max_inflight_per_tenant` 以上である間は、そのテナントの新たな待機のイベントを配信しない。ただし、すでに処理中として数えている再配信待ちと先送り待ちのイベントは、`ALTER CONSUMER` で `max_inflight_per_tenant` を引き下げた後であっても、待ち時間が過ぎれば再配信する。
* テナントなしのイベントには、`max_inflight_per_tenant` を適用しない。
* 1 つの Consumer の、1 シャードの処理中のイベントの数には、テナントなしのイベントを含めて、上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。上限に達した後のクレジットは、エラーにならずに待つ。
* `max_inflight_per_tenant = 1` を指定すると、同じテナントのイベントは同時に処理されず、見えるようになった順に 1 件ずつ処理される。`NAK` または `DEFER` されたイベントが完了するか DLQ に移るまで、そのテナントの後続イベントは配信しない。
* 遅延を指定しない `NAK` の後は、`deliver_count` に応じて `retry_delay_min` から倍々に待ち時間を延ばし、`retry_delay_max` で頭打ちにする（ゆらぎを加える。`defer_count` はこの計算に含めない）。`NAK` または `DEFER` で遅延を指定した場合は、その時間だけ待つ。`ack_wait` を過ぎた場合は、すぐに再配信する。
* ワーカーとの `Consume` 接続が切れても、処理中のイベントは即座には再配信せず、`ack_wait` の期限切れを待ってから再配信する。一時的な通信断でワーカー側の処理が継続している場合に外部副作用が二重に起きるのを防ぐためである（[性能より整合性と安全性](../principles.ja.md#性能より整合性と安全性)）。

### 順序キーによる直列配信

* 同じ順序キー（[順序キー](streams.ja.md#順序キー)）を持つイベントは、Consumer ごとに 1 件ずつ、見えるようになった順に配信する。前のイベントが完了するか DLQ に移るまで、次のイベントは配信しない。
* 異なる順序キーのイベントは並行して配信する。`max_inflight_per_tenant` とテナント間の公平な配信はそのまま適用し、テナント内では順序キーに止められていないイベントのうち最も古いものから配信する。
* `NAK` または `DEFER` されたイベントは、完了するか DLQ に移るまで、その順序キーだけを止める。
* イベントが DLQ に移ったら、その順序キーの後続イベントの配信を再開する。1 件の不正なイベントでその順序キーの配信全体が止まり続けるのを防ぐためであり、後続を止める設定は持たない。
  * 1 件を飛ばすと後続を正しく処理できない場合は、業務更新および決着と同じトランザクション内で `dead_letters()` に同じ順序キーのイベントがあるかを確認し、あれば後続も `TERM` で DLQ に移す。原因の修正後に `REDRIVE ... WHERE ordering_key = ?` でまとめて戻すと、元の `seq` 順で処理し直される。
* 時刻指定のイベントは、見えるようになった時点でその順序キーの待ち行列に並ぶ。`'WORKQUEUE'` の Stream で `filter` の変更や他の Consumer の削除により待機に入ったイベントは、元の `visible_at` と `seq` の位置に並ぶ（それより新しいイベントがすでに配信済みであっても巻き戻さず、同じ順序キーで処理中のイベントがあればその決着を待つ）。再投入したイベントは、その順序キーの待ち行列の最後に並ぶ。
* `SEEK` すると、巻き戻した範囲のイベントを順序キーごとに再び順番に配信する。
* テナントのすべてのイベントを一列に処理したい場合は、順序キーではなく `max_inflight_per_tenant = 1` を使う。

## `ACK` / `NAK` / `DEFER` / `TERM`

```sql
ACK <receipt>;
NAK <receipt> [DELAY <式>] [REASON <式>];
DEFER <receipt> DELAY <式> [REASON <式>];
TERM <receipt> [REASON <式>];
```

```sql
ACK ?;
NAK ? DELAY INTERVAL '10 minutes';
NAK ? REASON 'payment API timeout';
DEFER ? DELAY INTERVAL '30 seconds' REASON 'rate limited (Retry-After: 30)';
TERM ? REASON 'invalid order';
```

* 受け取ったイベントの決着を、テーブルの更新や `EMIT` と同じトランザクションで確定できる。構造化フィールド（`Settlement`）でも同じ操作を行える（[API](api.ja.md#設計方針)）。
* `<receipt>` と `REASON` は `STRING` の式で、`DELAY` は `INTERVAL` の式で書く。`DELAY` の範囲は、[設定値の範囲](limits.ja.md#設定値の範囲)にある。
* `NAK` の `DELAY` と、各決着の `REASON` に `NULL` が渡った場合は、指定なしとして扱う（Protobuf の `Nak`、`Defer`、`Term` では、`reason` の空文字列を指定なしとして扱う）。`<receipt>` または `DEFER` の `DELAY` に `NULL` が渡った場合（および Protobuf の `Defer` で `delay` を省略した場合）はエラー（`INVALID_VALUE`）とする。
* `Settle` RPC で `Nak` または `Defer` の `delay`、あるいは `Nak`、`Defer`、`Term` の `reason` が `INVALID_VALUE` となる場合は、RPC 全体を断らず、その要素の `SettleResult.error_reason` に `INVALID_VALUE` を返し、他の要素は独立に適用する（値の検査は `receipt` の照合より先に行う）。トランザクション内の SQL 文および `ExecuteTxRequest.settlements` では、トランザクション全体を `INVALID_VALUE` でアボートする。
* `DEFER` は、失敗ではない待機（外部サービスのレート制限やメンテナンス待機、ワーカー終了時の未着手イベントの返却など）のために、次の再配信で `deliver_count` を増やさずに指定時間後に同じイベントを再配信させる。すでに `defer_count` が `max_defer` 以上であれば、エラーにはせずコミット時に DLQ へ移す（`dead_letter_reason = 'MAX_DEFER'`）。
* `NAK` と `DEFER` の遅延は、コミット時刻（[トランザクションの時刻](transactions.ja.md#トランザクションの時刻)）から数える。
* `NAK`、`DEFER`、`TERM` には `REASON` で任意の理由を付けられる。長さの上限は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。`REASON` を指定した場合は、その回で DLQ に移らないときもそのイベントの最後の理由を上書きし、指定しなかった場合はそれまでの理由を保つ。記録された理由は DLQ 移行時に `last_error` として残る。
* `TERM` したイベントは DLQ へ移す。
* 決着はコミットしたときにだけ効く。トランザクションがアボートした場合、イベントは処理中のまま残り、`ack_wait` を過ぎると再配信される。
* コミットのときに `receipt` が有効であることを確かめる（[`receipt`](#receipt)）。無効な場合は、トランザクション全体をアボートする（`RECEIPT_INVALID`）。
* 1 つのトランザクションに同じ `receipt` を 2 回書いた場合（[`CANCEL`](streams.ja.md#cancel) や構造化 `Settlement` との重複を含む）はエラー（`INVALID_REQUEST`）とする。
* `EXTEND` はトランザクションに含めない（`Settle` RPC で送る）。公式 SDK の自動延長とハンドラ実行時間の上限は、[Consumer ランタイム](sdk.ja.md#consumer-ランタイム)にある。

## DLQ

* Consumer を作ると、その Consumer 専用の DLQ が自動で用意される。Consumer を削除すると、その DLQ も削除される。
* `deliver_count` が `max_deliver` 以上に達し最後の配信が `NAK` か期限切れで終わったイベント、`defer_count` が `max_defer` 以上に達した状態でさらに `DEFER` されたイベント、および `TERM` されたイベントを DLQ へ移す。移行したイベントは元のテナント ID を引き継ぐ。
* DLQ は `dead_letter_max_age` と `dead_letter_max_size` の範囲で保持し、上限に達した場合は古いイベントから削除する。
  * **原則の例外（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）：** DLQ が詰まって本来の配信やディスク容量を圧迫するのを防ぐため、既定でデータを失わない原則の例外とする。
* DLQ の容量は、Stream の `max_size` と `max_size_per_tenant` に数えない。
* DLQ は SQL の `dead_letters(<consumer>)` で読める。元のテナント ID を引き継ぐため、業務テーブルをサブクエリで読み合わせて、テナント別・エラー別に調査できる。[ページング](api.ja.md#ページング)で補う一意なキーは、`event_id` である。キーの順に読める `ORDER BY` は、`dead_lettered_at` だけのものである。
* [`osmia import`](cli.ja.md#osmia-export-と-osmia-import) による DLQ 状態の復元や結合テストの初期データ投入では、`ExecuteTx` の構造化 `DeadLetterMutation`（[設計方針](api.ja.md#設計方針)）によって、同じ Stream の他の Consumer へ配信することなく指定した Consumer の DLQ へイベントを直接格納できる。
  * 各要素は対象 `consumer`、`type`、`headers`、`payload`、任意の `ordering_key` と `name`、`dead_letter_reason`（`'MAX_DELIVER'`、`'MAX_DEFER'`、または `'TERM'`。それ以外は `INVALID_VALUE`）、任意の `last_error`（1 KiB 超は `INVALID_VALUE`）、`deliver_count`（1 以上。`0` は `INVALID_VALUE`）、`redrive_count`、`defer_count`（`dead_letter_reason = 'MAX_DEFER'` で `0` の場合は `INVALID_VALUE`）を持ち、トランザクションのテナント ID（省略時はテナントなし）でその Consumer の DLQ に入る。`type` と `headers`・`payload` の規則と上限は `EMIT` と同じとし（`_` で始まる予約 `TYPE` と予約ヘッダは `INVALID_VALUE`）、コミット時にリーダーが新しい `event_id` と対象 Stream の単調増加 `seq`、およびコミット時刻の `emitted_at`・`visible_at`・`dead_lettered_at` を与え、`dead_letter_max_size` の上限（古いイベントからの削除）を適用する。必要な権限は対象 Consumer の `REDRIVE` と `DELETE` の両方（テナント指定時は `ANY TENANT` も）とする。

### DLQ のイベントの列

`dead_letters(<consumer>)` は、[Stream を読む](streams.ja.md#stream-を読む)の列に加えて次の列を返す。

| 列 | 型 | 内容 |
| --- | --- | --- |
| `dead_lettered_at` | `TIMESTAMP` | DLQ に移った時刻 |
| `dead_letter_reason` | `STRING` | `'MAX_DELIVER'`（`deliver_count` が `max_deliver` 以上で `NAK` または期限切れになった）、`'MAX_DEFER'`（`defer_count` が `max_defer` 以上でさらに `DEFER` された）、または `'TERM'` |
| `last_error` | `Nullable(STRING)` | 最後に `NAK`、`DEFER`、または `TERM` で付けた理由。一度も付いていなければ `NULL` |
| `deliver_count` | `UINT64` | DLQ に移るまでに配信した回数（先送り後の再配信を除く） |
| `redrive_count` | `UINT64` | これまでに再投入した回数 |
| `defer_count` | `UINT64` | DLQ に移るまでに `DEFER` で先送りした回数 |

### DLQ 移行イベント

イベントが DLQ へ移る遷移を同じトランザクション（または同じ期限切れの確定エントリ）の中で検知し、重複排除ロックの解放、業務行の最終失敗への更新、ファンインの完了判定といった補償処理を別の Consumer で走らせるために、DB は予約 `TYPE` のシステムイベントを同じ Stream に発行する。

```sql
CREATE CONSUMER email_dlq_handler ON async_jobs (
  filter = '_dlq.public.email_worker'
);
```

* **発行の条件と再帰の防止：**
  * `TYPE` が `_` で始まらないイベントが配信から Consumer の DLQ へ移るとき（`deliver_count` が `max_deliver` 以上での `NAK` または `ack_wait` の期限切れ、`defer_count` が `max_defer` 以上での `DEFER`、および `TERM`）、その確定エントリのカタログ版において、同じ Stream に次の条件をすべて満たす削除中でない Consumer（[一時停止](#一時停止)中の Consumer を含む）が 1 つ以上あれば、同じ Data Shard の同じ確定エントリで DLQ 移行イベントを 1 件発行する（`EV-11`）。
    * `filter` が `'_dlq.<consumer_schema>.<consumer_name>'` に一致する（既定の名前空間 `public` も省略しない）。
    * `start_at` が `'EARLIEST'`、`'LATEST'`、またはその確定エントリの時刻以前である。
  * 条件を満たす Consumer が 1 つもない場合、および DLQ へ移ったイベント自身の `TYPE` が `_` で始まる場合は、発行しない。これにより、受け取り手のいない Stream に不要なイベントが残らず、DLQ 移行イベントを処理する Consumer 自身が失敗や先送り上限で DLQ へ移っても連鎖的な再発行は 1 段で必ず止まる。
  * 後から条件を満たす Consumer を作成（`start_at = 'EARLIEST'` を含む）したり、`ALTER CONSUMER` で `filter` を広げたりしても、過去に DLQ へ移ったイベントの移行イベントを遡って発行することはない。
  * [`REDRIVE`](#再投入) で待機に戻したイベントが再び DLQ へ移った場合も、その時点で上の条件を満たせば新たに 1 件発行する（`_dlq_redrive_count` は増えた値になる）。
  * 構造化 `DeadLetterMutation` による DLQ への直接格納（[DLQ](#dlq)）、保持の上限による削除（`max_age`、`DROP_OLDEST`）、DLQ の上限による削除（`dead_letter_max_age`、`dead_letter_max_size`）、[`DELETE FROM dead_letters()`](#削除)、[`CANCEL`](streams.ja.md#cancel)、`TRUNCATE STREAM`、`PURGE TENANT`、`DROP` では発行しない。
* **発行するイベントの中身：**

| 属性 | 値 |
| --- | --- |
| `event_id` | 新たに採番する UUIDv7（元のイベントの `event_id` とは別） |
| `seq` | その Stream とテナントの組（またはテナントなし）で新たに採番する番号 |
| `emitted_at`、`visible_at` | 元のイベントの `dead_lettered_at` と同じ時刻 |
| `type` | `'_dlq.<consumer_schema>.<consumer_name>'`（[名前の規則](limits.ja.md#名前の規則)に収まる最大 3 階層・132 バイト） |
| `tenant` | 元のイベントの `tenant` |
| `ordering_key` | 元のイベントの `ordering_key` |
| `name` | `NULL` |
| `headers` | 元のイベントのすべてのヘッダ（Schedule が付けた予約ヘッダを含む）に、下記の `_dlq_*` 予約ヘッダを加えたもの |
| `payload` | 元のイベントの `payload` |

  * 付与する予約ヘッダは、`_dlq_consumer`（`<consumer_schema>.<consumer_name>`）、`_dlq_event_id`（元の `event_id` を文字列にした形。[文字列との変換](types.ja.md#文字列との変換)）、`_dlq_seq`（元の `seq` の 10 進文字列）、`_dlq_type`（元の `type`）、`_dlq_reason`（`'MAX_DELIVER'`、`'MAX_DEFER'`、または `'TERM'`）、`_dlq_deliver_count`（DLQ に移るまでに配信した回数の 10 進文字列）、`_dlq_redrive_count`（これまでに再投入した回数の 10 進文字列）、`_dlq_defer_count`（DLQ に移るまでに `DEFER` で先送りした回数の 10 進文字列）、および `last_error` が `NULL` でないときに限り `_dlq_last_error`（`last_error` の文字列。`NULL` のときはキーを持たない）とする。
* **順序・トランザクション応答・競合・権限：**
  * 1 つの確定エントリの中で複数のイベントが DLQ へ移る場合、トランザクションおよび `Settle` RPC ではリクエスト内の決着の順、`ack_wait` の期限切れでは同じテナント（およびテナントなし）の中で期限の早い順（同じ期限では元の `seq` の小さい順）に発行する。同じトランザクション内の `EMIT` と決着では、実行順に従って `seq` を振る。
  * 元のイベントの Consumer では DLQ 移行と同時に同じ `ordering_key` の後続イベントの配信が再開され、DLQ 移行イベントを受け取る別の Consumer では同じ `ordering_key` を持つ移行イベントどうしがこの `seq` 順に直列配信される（[順序キーによる直列配信](#順序キーによる直列配信)）。
  * DLQ 移行イベントは DB が内部で発行するため、一括トランザクションおよび対話型トランザクションの応答の `emits` には含めない（[対話型トランザクションの結果](transactions.ja.md#対話型トランザクションの結果)）。そのため、同じトランザクションで `EMIT` したイベントの `seq` は連続しないことがある（[識別子](streams.ja.md#識別子)）。
  * DLQ 移行イベントの追加は、`FROM <stream>` で読んだ範囲に対する書き込みとして競合判定に数える（[競合の条件](transactions.ja.md#競合の条件)）。決着に必要な権限は[権限](security.ja.md#権限)に、元の Consumer を削除するときの扱いは[削除](schema-changes.ja.md#削除)にある。
* **容量の上限・`on_full`・`DISK_FULL` との関係：**
  * 発行した DLQ 移行イベントは通常の可視イベントと同じく保持し（`'WORKQUEUE'` では受け取る Consumer が完了または DLQ に移した時点で破棄する）、その大きさ（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を Stream の `max_size` と `max_size_per_tenant` に数える。
  * **`on_full = 'DROP_OLDEST'`：** 通常の `EMIT` と同じく、そのシャード内の古い可視イベントから削除して受け入れる。削除対象に処理中のイベントが含まれる場合、その配信の `receipt` は無効になる（同じトランザクション内の後続の決着も含めて `RECEIPT_INVALID` になる。[`receipt`](#receipt)）。同じ確定エントリで先に発行した DLQ 移行イベントも古い順に削除対象になりうる。
  * **`on_full = 'REJECT'` および `DISK_FULL`：** 決着や `ack_wait` の期限切れが容量上限で詰まったり、移行イベントだけが欠落したりするのを防ぐため、`on_full = 'REJECT'` の Stream が `max_size` または `max_size_per_tenant` に達していても、またシャードが `DISK_FULL` で書き込みを断っていても（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）、DLQ への移動と DLQ 移行イベントの発行は拒否せず確定させる。その結果、保持容量が `max_size` または `max_size_per_tenant` を一時的に超えることがあり、上限以上である間は次の規則で増加を抑える。
    * 新しい `EMIT`、`TRIGGER SCHEDULE`、および Schedule の自動発火は、通常の `on_full = 'REJECT'` の規則どおり拒否または待機する。
    * **`REDRIVE CONSUMER <consumer>`：** `<consumer>` の DLQ 移行イベントを受け取る条件を満たす Consumer が同じ Stream にあり、かつ再投入の対象として選ばれたイベントに `TYPE` が `_` で始まらないイベントが 1 件以上含まれるとき、シャードの保持容量がすでに `max_size` 以上なら `STREAM_FULL`、対象イベントのテナントの保持容量がすでに `max_size_per_tenant` 以上なら `TENANT_QUOTA_EXCEEDED` で失敗する。
    * **`SEEK CONSUMER <consumer>`（`TO LATEST` を除く）：** `<consumer>` の現在の `filter` の最初の階層が `_` で始まらず、かつ `<consumer>` の DLQ 移行イベントを受け取る条件を満たす Consumer が同じ Stream にあるとき、シャードの保持容量がすでに `max_size` 以上なら `STREAM_FULL`、対象テナントの保持容量がすでに `max_size_per_tenant` 以上なら `TENANT_QUOTA_EXCEEDED` で失敗する。`SEEK ... TO LATEST`、および `filter` の最初の階層が `_` で始まる Consumer に対する `SEEK` と `REDRIVE` は拒否しない。
    * **原則の例外（[性能より整合性と安全性](../principles.ja.md#性能より整合性と安全性)）：** 満杯のときに DLQ 移行イベントだけを捨てると、アプリ側のロック解放・最終失敗更新・ファンイン完了が欠落して業務状態が壊れる。確定済みの試行からの終端遷移は上限を超えても必ず記録し、新しい投入・再投入・巻き戻しを入口で止めることで、補償用 Consumer が消費して空きを戻せば `REDRIVE` で安全に復旧でき、超過分も進行中の試行からの最大 1 回分に有界に保たれる。

### 再投入

```sql
REDRIVE CONSUMER <consumer>
  [WHERE <条件>]
  [LIMIT <n>];
```

```sql
-- 条件と件数を絞って再投入する
REDRIVE CONSUMER email_worker
  WHERE type = 'email.send.welcome'
    AND dead_letter_reason = 'MAX_DELIVER'
    AND dead_lettered_at > ?
  LIMIT 10;

-- データを修正してから同じトランザクションで再投入する
BEGIN FOR TENANT 'tenant_42';
  UPDATE customers SET email = ? WHERE id = 7;
  REDRIVE CONSUMER email_worker WHERE dead_letter_reason = 'MAX_DELIVER';
COMMIT;
```

* **対象の選択：** `WHERE` には `dead_letters()` と同じ列を使った条件（サブクエリを含む）を書く。`WHERE` を省略すると全件を対象とする。`LIMIT` を指定すると `dead_lettered_at` の古い順にその件数までを戻す。戻した件数を返し、[`assert`](sql.ja.md#assert) で検証できる。事前の確認には同じ条件で `SELECT count(*) FROM dead_letters(<consumer>) WHERE ...` を使う。
* **移動と状態のリセット：** コミット時に DLQ から待ち行列へ移動する（コピーではなく移動。アボート時は DLQ に残る）。現在の `filter` に一致しない `TYPE` のイベントも再投入できる。その Consumer にだけ配信され、`'LIMITS'` Stream の他 Consumer には配信されない。`deliver_count` と `defer_count` は 0 に戻し、`redrive_count` は数え続ける（`last_error` はそのまま残る）。`event_id` と `seq` は変わらず、`receipt` は配信のたびに新しくなる。
* **並び順と保持：** コミット時点で見えるようになったものとして、そのテナントの待ち行列（順序キーがあればその待ち行列）の末尾に並べる。同じ文で戻したイベントどうしは、テナントごとに `seq` 順に並べる。再投入したイベントにも `max_inflight_per_tenant` を適用する。再投入したイベントは、完了するか DLQ に移るまで保持する（Stream の `max_age` を過ぎたイベントや `'WORKQUEUE'` の Consumer でも再投入できる）。
* **テナントとトランザクション：** 対象と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。他の DML や `EMIT` と原子的に確定できる。トランザクションの上限を超える場合は `TX_TOO_LARGE` となり、`LIMIT` 付きで戻した件数が 0 になるまで繰り返す。`on_full = 'REJECT'` の Stream が容量の上限に達しているときの制限は、[DLQ 移行イベント](#dlq-移行イベント)にある。
* **配信の速さ：** 再投入に専用のレート制限は設けない。再投入したイベントの配信速度は、通常の配信と同じくワーカーのクレジットと `max_inflight_per_tenant` で制御する。
* **CLI：** `osmia dlq redrive <consumer> [--where <条件>] [--dry-run]` で、対象件数の内訳を確認し、`LIMIT` 付きで分割しながら安全に再投入できる。

### 削除

```sql
DELETE FROM dead_letters(<consumer>) [WHERE <条件>] [LIMIT <n>] [RETURNING <列>, ...];
```

```sql
-- 再投入しないと決めたイベントを消す
DELETE FROM dead_letters(email_worker)
  WHERE type = 'email.send.welcome' AND dead_lettered_at < ?;
```

* DLQ のイベントを、その Consumer の DLQ から消す。Stream に残っているイベントと、他の Consumer には、影響しない。
* `WHERE` と `RETURNING` には、`dead_letters()` の列を書ける。`WHERE` を省略すると、そのトランザクションから見える DLQ のイベントを、すべて消す。
* `LIMIT` を指定すると、`dead_lettered_at` の古い順に、その件数までを消す（[再投入](#再投入)の `LIMIT` と同じ）。
* 対象になるイベントの範囲と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。
* コミットしたときに消える。他の DML や `EMIT` と、同じトランザクションで確定できる。
* 消したイベントは、`REDRIVE` で戻せない。その Consumer には、配信しない。ただし、`'LIMITS'` の Stream にイベントが残っており、その時点の `filter` に一致する場合は、`SEEK` で巻き戻すと、再び配信の対象になる。DLQ の上限によって削除されたイベントも、同じである。
* 消した件数を返す（[文の結果](sql.ja.md#文の結果)）。
* 消す量は、トランザクションの書き込みの上限に数える。上限を超える場合は、`LIMIT` 付きで、消した件数が 0 になるまで繰り返す。
* `DELETE` を書けるのは、`dead_letters()` だけである。`FROM <stream>` と `scheduled_events()` には、書けない。まだ見えていないイベントを取り消すには、[`CANCEL`](streams.ja.md#cancel) を使う。
* **CLI：** `osmia dlq delete <consumer> [--where <条件>] [--dry-run]` で、対象の件数と内訳を確かめ、分割しながら消せる。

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
| `TO TIMESTAMP` | `visible_at` がその時刻以降のイベントから受け取り直す |
| `TO SEQ` | `seq` がその値以上のイベントから受け取り直す |

* 受け取り直す対象は、その時点の `filter` に一致するイベントである（[フィルタ](#フィルタ)）。
* 対象と、要る権限は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。対象でないテナントの配信には影響しない。
* `SEEK` を実行すると、対象のテナントで配信中だったイベントの `receipt` は、すぐに無効になる（[`receipt`](#receipt)）。対象のテナントで処理中だったイベントは、`max_inflight_per_tenant` の数からすぐに外れる。
* `SEEK` は、DLQ のイベントには影響しない。巻き戻した範囲に DLQ のイベントがあっても、再配信しない。戻すには [`REDRIVE`](#再投入) を使う。
* `'WORKQUEUE'` の Stream の Consumer に対する `SEEK` はエラー（`INVALID_REQUEST`）とする。`on_full = 'REJECT'` の Stream が容量の上限に達しているときの制限は、[DLQ 移行イベント](#dlq-移行イベント)にある。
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
* 止めている間も、フィルタに一致するイベントは待機になる。保持の上限による削除も働く。
* `RESUME CONSUMER` の後は、溜まったイベントを、通常の順で配信する。処理しない場合は、再開の前に `SEEK ... TO LATEST` を実行する（[`SEEK`](#seek)）。
* `Consume` ストリームは、切らない。
* `SEEK`、`REDRIVE`、`DELETE FROM dead_letters()` は、止めている間も実行できる。
* 止めた状態は、再起動、リーダーの交代、復元の後も変わらない。
* 止まっている Consumer への `PAUSE CONSUMER` と、止まっていない Consumer への `RESUME CONSUMER` は、エラー（`INVALID_STATE`）とする。
* 状態は、[`system.consumers`](system-views.ja.md#systemconsumers) で見られる。
