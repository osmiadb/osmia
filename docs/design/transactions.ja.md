# トランザクション

* すべてのトランザクションは Serializable である。結果は、トランザクションをコミット順に一つずつ実行した場合と一致する。ただし、次の 2 つは、この比較に含めない。
  * 文を実行した時点で決まる値。自動採番の番号、`uuidv7()` と `uuidv4()` の値、`NOW()` の値である。
  * キーの順に読める[ページング](api.ja.md#ページング)で、1 ページの走査量の上限（`64 MiB`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）がページを打ち切る位置。コミットしたトランザクションが直列実行より短い先頭部分（逆順の走査では末尾部分）と空でない続きのトークンを返した場合と、コミットしたトランザクションが空のトークンで終端まで読んだ一方、直列実行が読み飛ばされたエントリの走査量で上限に達してより短い先頭部分（逆順の走査では末尾部分）と空でない続きのトークンを返した場合の両方を含む。打ち切り位置は内部の格納サイズ、読み飛ばすエントリ、走査バイト数の数え方に依存し、API は最終ページ以外の行数を約束しないためである（打ち切り時に保たれる不変条件は[ページング](api.ja.md#ページング)にある）。
* 分離レベルの選択肢は持たない。
* トランザクションの送り方は2つある。どちらも同じ保証を持つ。

| 送り方 | 内容 | 競合したとき |
| --- | --- | --- |
| **一括トランザクション（batch transaction）** | すべての文を1回の RPC でまとめて送る | サーバーが自動でやり直す。利用者には競合が見えない（例外は下記） |
| **対話型トランザクション（interactive transaction）** | 文を一つずつ送り、途中の結果をアプリが見て次の文を決められる | アボートする。公式 SDK が自動でやり直す |

どちらの送り方でも、1 つの書き込みトランザクションの書き込み先は必ず 1 つのシャード（単一テナントの Tenant Shard、全非テナントデータを合意する単一の Global Shard、またはカタログ専用の Meta Shard）に閉じる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)。[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) も送信元シャードの Outbox にだけ書き込み、コミット後に非同期配送するため 1 シャードに閉じる）。データトランザクション（`ExecuteTx` と `Transaction`）は担当シャードのスナップショット（Tenant Shard のトランザクションが `SHARED` テーブルを読む場合は、同じカタログ版に揃えて固定したローカル参照ミラー `RefKV` のスナップショットを併せて使う）から読み、書き込みはコミットまで溜めておく。複数のトランザクションは並行に実行する。コミットはシャードごとに 1 つずつ順に確定する。この順を、そのシャードのコミット順と呼ぶ。長いトランザクションがあっても、他のトランザクションの実行は止まらない。

テーブルへの書き込みは、同じトランザクションの中の後の文から読める。即座に完了する DDL と認証・権限の文は Meta Shard 専用の `ExecuteCatalogTx` として実行し、データプレーンの `ExecuteTx` / `Transaction` とは完全に分離する（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。同じ `ExecuteCatalogTx` の中の後の文からは、前の DDL による定義の変更が見える。複数の塊に分けて非同期に進むバックグラウンドのジョブの登録は専用の単一 RPC `StartJob` に分離し、データトランザクションにもカタログトランザクションにも混ぜない（[登録](jobs.ja.md#登録)）。Stream・Queue・Consumer への操作は、コミットするまで読み取りに現れない（[Stream を読む](streams.ja.md#stream-を読む)、[Queue を読む](queues.ja.md#queue-を読む)）。

## 一括トランザクションのやり直し

* 一括トランザクションが競合した場合、サーバーは一括の中身をすべて持っているので、利用者に返さずにやり直す。
* やり直しを何度か繰り返しても通らない場合は、同一シャード内の競合については最後に直列に実行して、必ず通す。
* ただし、直列に実行すると他のトランザクションのコミットを待たせるため、直列に切り替えるのは、実行時間の短い一括だけとする。どこまでを短いとするかは、実装が決める。実行時間の長い一括が競合し続けた場合、または並行する `SHARED` テーブルの更新・スキーマ変更と競合し続けた場合は、`TX_CONFLICT` を返す。そのため、アプリは、一括トランザクションも `TX_CONFLICT` を返すことがある、という前提で書く。公式 SDK は、自動でやり直す。

## 競合の条件

コミットするとき、リーダーは次の条件を確かめ、満たしていれば競合とする。

> スナップショットを取ってからコミットするまでの間に、他のトランザクションが、自分の読んだ範囲に書き込んでコミットしていた。

| 操作 | 読んだ範囲に含めるもの |
| --- | --- |
| `SELECT` | 走査したキーの範囲。キーの順に読める[ページング](api.ja.md#ページング)では、そのページが実際に走査した範囲に限る。その範囲は、走査を始めた境界（初回の端、または渡されたトークンの境界）から、先読みで確かめたエントリ、走査量の上限内に収まった最後のエントリ（上限を超えた最初のエントリおよびその直前の隙間を含まない）、範囲の終端のうち、実際に達した位置までである |
| `UPDATE`、`DELETE` | `WHERE` で走査したキーの範囲。`LIMIT` の数の行を読んで走査をやめた文（[`UPDATE` と `DELETE`](sql.ja.md#update-と-delete)）では、走査を始めた端から、最後に選んだ行までの範囲に限る |
| `INSERT`（テーブル） | 主キーのキーと、挿入する行の制約の列の値がどれも `NULL` でないユニーク制約の、その値の範囲（[キーの種類](architecture.ja.md#キーの種類)）。そこにキーがまだないことを読んだとみなす |
| 候補キー参照 [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（Milestone 57）およびリンクをたどる読み取り（[リンクをたどる](expressions.ja.md#リンクをたどる)） | `@<table><key>(...)` では、引数がすべて非 `NULL` のときに読んだ対象テーブルの主キー点または `UNIQUE` 制約の値の組の範囲（対象行が不在で `NULL` だった場合、`.id` のようなキー列のみの参照、および関係横断の `WHERE` / `ORDER BY` で走査した索引または主キーの範囲を含む。引数に 1 つでも `NULL` がある呼び出しと、[`FROM ... LET`](sql.ja.md#行ローカル束縛from--let) で一度も到達しなかった束縛は KV 読み取りも範囲記録も行わない）。旧リンクのたどりも同じ規則に従う（ただし旧 `LINK ... ENFORCED` のキー列ショートカットは `@<table><key>` にはない） |
| セミジョインの読み取り（[索引の選び方](sql.ja.md#索引の選び方)） | 引き戻しでは、内側の行のキーを読んだ範囲と、外側の読み取りをキーで狭めた範囲。遅延探索では、外側の読み取りの範囲と、条件を評価した外側の行のキーごとに内側の行を読んだ範囲。遅延探索は、どの行のキーでもない内側の行への書き込みとは競合しない |
| [外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)の検査（Milestone 57）および強制リンクの検査（[リンクの検査](tables.ja.md#リンクの検査)） | `FOREIGN KEY`（または廃止前の `LINK ... ENFORCED`）にすべて非 `NULL` の値の組を書く文では、参照先キーの種類に応じて次を記録する。主キーを指すリンクでは、親テーブルが現在内部の行番号（Row ID）を付与しており（`SHARED` テーブルでは少なくとも 1 つの `INDEX` がある間のみ、非 `SHARED` テーブルでは常時）かつ親行が 0 でない行番号を持つ場合に限り、その親行の内部の行番号の対応エントリ（`row_id_map`）のキーを記録する。それ以外（索引のない `SHARED` テーブル、`SHARED` テーブルで `ADD INDEX` のバックフィル待ちの行、親行が存在しない場合、およびトランザクション実行中に追加されたリンクのコミット時の再検証）では、親行の主キーのキーを記録する。`row_id_map` を記録したときは、親行のキー以外の列の並行 `UPDATE` と競合しない。`row_id_map` を記録したときも主キーのキーへフォールバックしたときも、並行する `DELETE`（内部の行番号を付与しているテーブルではディスク上にエントリがなくても削除履歴を記録する。索引のない `SHARED` テーブルは主キーのキーへのフォールバックで守る）と、同じ主キーの `DELETE` と `INSERT` による作り直しとは、どちらが先にコミットしても、競合（`TX_CONFLICT`）するか参照整合性エラー（`REFERENCE_VIOLATION` / `DEPENDENTS_EXIST`）になる。`TRUNCATE TABLE`・`DROP TABLE`・`PURGE TENANT` が子のトランザクションより先にコミットした場合、子のトランザクションは競合するか失敗する。子が先にコミットした場合、`PURGE TENANT`、または子の行も一緒に消す `TRUNCATE TABLE` / `DROP TABLE` はコミットでき、子の行も消える。ユニーク制約を指すリンクでは、そのユニーク制約上の値の組の範囲を記録する。文の中で指す行ごとに 1 回読む。行の削除、および参照先ユニーク制約の値の組を変える更新では、そのテーブルを指す `FOREIGN KEY` および強制リンクごとに、その行を指す子側の索引または主キー前方一致の範囲（主キーは変更できない。[主キー](tables.ja.md#主キー)）。後から、その範囲に行が足されると、競合する（既定の非強制 `LINK` は書き込み時・削除時の検査を行わない） |
| `SHARED` テーブルの読み取り（[テナントなしのデータ](tenants.ja.md#テナントなしのデータ)） | Global Shard のトランザクションでは同一シャード内のテーブル読み取りと同じ規則に従う。Tenant Shard の書き込みトランザクションが `SHARED` テーブルを読んだ場合（`SELECT`、サブクエリ、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)、および旧非強制 `LINK` による参照を含む）は、ローカル参照ミラー `RefKV` 上で走査・参照したその `SHARED` テーブルのキーの範囲。固定した `RefKV` スナップショットより後に、Global Shard でその範囲への書き込み（`INSERT`、`UPDATE`、`DELETE`、`TRUNCATE TABLE`、バックグラウンド `TTL`）がコミットされていればローカル `RefCommitHistory` により競合とする（`SHARED` テーブルや列の定義変更・削除は[実行中のトランザクションへの影響](schema-changes.ja.md#実行中のトランザクションへの影響)に従う） |
| 自動採番、`SET AUTO_INCREMENT`、ID 生成関数 | 含めない。採番はトランザクションの外で行い、`SET AUTO_INCREMENT` は現在のカウンタより大きい値へ単調に進めるだけとする（欠番を許すため、これで問題ない） |
| `NAMED` のない `EMIT`、`INSERT INTO dead_letters()` | 含めない |
| `NAMED` を付けた `EMIT` | その名前。その名前の、まだ見えていないイベントがあるかどうかを読んだとみなす。その名前のイベントが、足される、取り消される、見えるようになることを、書き込みとして数える |
| `FROM <stream>`、`scheduled_events()`、`dead_letters()` | 読んだイベントの範囲（キーの順に読める[ページング](api.ja.md#ページング)では、そのページの走査開始境界から、先読みで確かめたエントリ、走査量の上限内に収まった最後のエントリ（上限を超えた最初のエントリおよびその直前の隙間を含まない）、範囲の終端のうち実際に達した位置まで）。その範囲にイベントが足される、消える、見えるようになることを、書き込みとして数える（並行ワーカーの配信・`EXTEND`・決着で絶えず変化する `unsettled_events()`、および `system.*` システムビューは競合履歴を持たないため書き込みトランザクション内では実行できない） |
| `REDRIVE`、`DELETE FROM dead_letters()` | `WHERE` で読んだ DLQ の範囲 |
| 決着、`RECEIPT` を指定した `CANCEL` | 含めない。`receipt` が有効であることを、コミットのときに確かめる |
| `NAMED` を指定した `CANCEL` | その名前。その名前の、まだ見えていないイベントを読んだとみなす。その名前のイベントが、足される、取り消される、見えるようになる、`Extend` で延ばされることを、書き込みとして数える |
| `FROM <event>`（[`EVENT` を読む](events.ja.md#event-を読む)） | 走査したイベントの範囲（`_seq` または `_emitted_at` で狭めた範囲）。その範囲への並行 `EMIT INTO` および削除と競合する |
| `TASK` の読み書き・依頼・専用 3 文（[物理キーの分け方と競合](tasks.ja.md#物理キーの分け方と競合)） | 探索に使った主キー・利用者索引・未終結行索引の範囲と、節目の列が結果に関わる候補行の節目キー（主キー 1 件の点読み取りで定義列を読まず節目の列だけを読む文は節目キーのみ）。ワーカーの貸出・`Renew`・`NAK`・`DEFER`・期限切れは節目が変わらない限り競合履歴に積まない（一括の依頼・専用 3 文はコミット時点の貸出状態に適用し、対話型のみ仮結果と確定結果が食い違ったときに `TX_CONFLICT` となる） |
| `TRUNCATE`、`PURGE TENANT` | 含めない。コミットの時点の状態に対して働く |
| `FENCE TENANT`、`UNFENCE TENANT` | そのテナントの Fence 状態のキー |
| DDL、認証・権限の文 | 変える定義と、実行のときに確かめた条件。条件とは、名前が使われていないこと、依存するものが残っていないこと、`DROP` 対象のテーブルに未完了のジョブがないこと（[削除](schema-changes.ja.md#削除)）、などである |

* 走査したキーの範囲は、索引で絞り込めば狭くなる。複数の単一列索引を結合して読む文は、それぞれの索引で走査した範囲をすべて読んだ範囲に含めるため、いずれかの条件に一致する並行書き込みと競合する（読み取り専用 `Query` は競合しない。読み書きトランザクションで狭い競合範囲が要る場合は、主キーまたはユニーク制約で引く）。実行時に省略された [`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) 条件は索引の走査を行わないため、その索引の範囲は読んだ範囲に含めない。すべての `SET` 項目が `OPTIONAL` で省略された `UPDATE` は、書き込みは行わないが `WHERE` で走査したキーの範囲を読んだ範囲に含める。索引を使わずに全件を走査すると、テーブル全体が範囲になり、そのテーブルへのどの書き込みとも競合する。
* 索引で絞り込んだ候補の行について、`row_id` から値を引く向きで単一列索引を読む読み取り（`ORDER BY` の索引の値を候補ごとに読む場合など）は、その索引の範囲全体ではなく、その索引で読んだ候補の `row_id` の集合を、読んだ範囲に含める。後から、その集合のいずれかの `row_id` について、その索引の値を足す、書き換える、消す書き込みがコミットされると競合する。集合に含まれない `row_id` の行への書き込みとは競合しない。範囲の削除（`TRUNCATE TABLE`、`PURGE TENANT`、`DROP TABLE`、`ALTER TABLE ... DROP INDEX`）は、消す範囲が集合のいずれかの `row_id` に及ぶ場合に競合する。1 つの文が同じ索引の候補を何回かに分けて読んだ場合は、その和集合を 1 つの読み取りとする。
* テナントを指定したトランザクションが `TENANT KEY` を宣言したテーブルで読む範囲は、全件を走査しても、索引で読んでも、そのテナント（テナント型とテナント ID の組）のキーの中に収まる。そのため、異なるテナントのトランザクションどうしは、`TENANT KEY` を宣言したテーブルの読み書きでは競合しない（[キーの種類](architecture.ja.md#キーの種類)）。
* [`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文で、`UNIQUE_VIOLATION`・`REFERENCE_VIOLATION`・`NAMED_EVENT_EXISTS` を検出してスキップした行についても、その検査のために読んだ主キー・一意制約・参照先キー（親行が存在しない主キー `FOREIGN KEY` / 主キーリンクの `REFERENCE_VIOLATION` では参照先の主キーのキー、ユニーク制約を指す `FOREIGN KEY` / リンクではその値の組の範囲）・イベント名のキーはトランザクションの読んだ範囲に残す。スキップの判断自体がスナップショットの状態に依存しており、コミット前に別トランザクションがそのキーを更新・削除・挿入した場合は競合させて再試行し、Serializable な実行順を保つためである。
* 決着と `CANCEL` は、コミットのときに `receipt` が有効であることを確かめる。無効であれば、アボートする（`RECEIPT_INVALID`）。
* 定義を使うだけの文（クエリと DML）は、定義を、読んだ範囲に含めない。使っている定義が途中で変わった場合の扱いは、[実行中のトランザクションへの影響](schema-changes.ja.md#実行中のトランザクションへの影響)にある。
* `Query` および一括の読み取り専用トランザクション（`ExecuteTxRequest.read_only = true`）は、競合でアボートすることはない（対話型の `BeginTx.read_only = true` は、`BeginTx` 後に更新されていた `SHARED` テーブルを遅延参照したときに限り直列化順序保護のため `TX_CONFLICT` でやり直しうる。[読み取り専用のトランザクション](#読み取り専用のトランザクション)）。
* 書き込んだトランザクションのスナップショットが、conflict history が時間（330 秒）または上限のために捨てたエントリより前にある場合も、競合とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。リーダーは、スナップショットの後に何が書かれたかを、もう確かめられないためである。
* 履歴が時間や上限のためにエントリを捨てたときに、古いスナップショットを `SNAPSHOT_EXPIRED` で終わらせずに、競合とするのは、履歴が要るのは書き込むトランザクションだけだからである。古いスナップショットを終わらせると、履歴を使わない長い読み取りも終わる。競合した後のやり直しは、新しいスナップショットを取るので、履歴の中に戻る。履歴を残す時間より短く終わるトランザクションは、履歴の上限では、もう競合しない。それより長くかかる書き込みトランザクションは、同じ量の書き込みが続く間、やり直しても競合する。ノードのメモリの上限が書き込みの量に対して小さい場合は、ノード全体の履歴の上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）で履歴を残す時間が 5 分より短くなり、長い書き込みトランザクション（対話型、直列に切り替わらない実行時間の長い一括、および `SHARED` テーブルを読む一括）が `TX_CONFLICT` になることがある。
* 文が読む範囲は、[`EXPLAIN`](sql.ja.md#explain) で確かめられる。競合した読み取りは、`TX_CONFLICT` の `metadata` で分かる（[エラー](api.ja.md#エラー)）。

## アボートの種類

| 種類 | 例 | やり直し |
| --- | --- | --- |
| 競合 | 上の条件を満たした | 一括はサーバーが、対話型は公式 SDK が、自動でやり直す |
| それ以外 | `receipt` の失効、制約違反、[`assert`](sql.ja.md#assert) の失敗、スナップショットを保持できる時間の超過 | やり直さず、アプリに返す |

## 一括と対話型の使い分け

* 途中の結果をアプリのコードで見て、次に何をするかを決める場合は、対話型を使う。決めない場合は、一括で送れる。迷ったら対話型を使えば、正しく動く。
* 同じ行を多くのトランザクションが取り合う処理（在庫や残高の増減など）は、SQL の式と `assert` で書いて一括で送る。一括なら、取り合いが激しくてもサーバーが直列の実行に切り替えて通す。対話型で「読む、計算する、書く」と書くと、競合によるやり直しが続く。
* 多少古くてもよい値は、トランザクションの外で `Query` を使って読む。トランザクションの外で読んだ値は、競合の判定に含まれない。

### 読み取り専用のトランザクション

* **書き込みトランザクションからの非 OCC 読み取り面の完全排除（`TX-3`）：** 書き込み可能なトランザクション（`read_only = false` の `ExecuteTx` および `Transaction`、`dry_run = true` を含む）の中で参照できる読み取り対象は、OCC の競合履歴を持つ対象（テーブル、[`FROM <event>`](events.ja.md#event-を読む)、[`TASK`](tasks.ja.md#システム列) の定義列と節目のシステム列、`FROM <stream>`、`scheduled_events()`、`dead_letters()`）だけとする（`TASK` の貸出のシステム列は `Query` と `read_only = true` 専用であり、書き込み可能なトランザクションでは `INVALID_REQUEST` とする）。競合履歴を持たない [`unsettled_events()`](consumers.ja.md#未決着イベントを読む)、および [`system.auto_increments`](system-views.ja.md#systemauto_increments) を含むすべての `system.*` システムビューを書き込み可能なトランザクション内で参照した場合は、例外なくエラー（`INVALID_REQUEST`）とする。
* **一括と対話型の完全同型な読み取り専用スナップショット（`ExecuteTxRequest.read_only = true` ≅ `BeginTx.read_only = true`）：** `ExecuteTxRequest.read_only = true` の一括トランザクション、および `BeginTx.read_only = true`（[`osmia sql`](cli.ja.md#osmia-sql) の `BEGIN READ ONLY [FOR TENANT <型名> '<テナント ID>']`）の対話型 `Transaction` は、担当データシャード（`tenant` 指定時は担当 Tenant Shard、省略時は Global Shard）の単一スナップショット（`SHARED` テーブルを読む場合は同じ `catalog_version` に揃えたローカル `RefKV` スナップショットを含む）を固定したまま、複数の `SELECT`（`SqlStep` の[ページング](api.ja.md#ページング)および [`assert`](sql.ja.md#assert) を含む）および `EXPLAIN <SELECT>` を実行し、応答ヘッダにそのスナップショットの `x-osmia-catalog-version` を、応答メッセージにスナップショットの [`watermark`](api.ja.md#watch-とウォーターマーク) を返す。
* 書き込みを行わないことが開始時点で確定しているため、単一パーティションの `unsettled_events(<consumer|queue>)`、およびモード ①・② の [`system.auto_increments`](system-views.ja.md#systemauto_increments)（モード ① とモード ② の双方で単一データシャードの KV MVCC スナップショット上に同一 `LSN` の永続論理状態として完結し、論理書き出しで行と同一スナップショット保全を要する唯一の状態ビュー）も同じスナップショット上で読み取れる（`CROSS TENANT` クエリおよび他の `system.*` ビューは `Query` RPC 専用であり `INVALID_REQUEST` とする）。`SELECT` と `EXPLAIN <SELECT>` 以外の文（`EXPLAIN <DML>` を含む）、ならびに `read_only = true` と `dry_run = true` または空でない `idempotency_key`・`idempotency_ttl`・`idempotency_fingerprint` の併用は、エラー（`INVALID_REQUEST`）とする。
* 読んだ範囲の記録（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)の `4 MiB` 上限）を一切持たず、並行する書き込みやワーカーの配信・`EXTEND`・決着と競合しない（唯一の例外は、対話型の `BeginTx.read_only = true` において `BeginTx` 時に記録した `local_ref_floor` より後に参照対象の `SHARED` テーブルが更新されていた場合、または `catalog_version` が変化していた場合の直列化順序保護による `TX_CONFLICT` のみである。開始時点で全ステップが揃う `ExecuteTxRequest.read_only = true` では `TX_CONFLICT` は起きない）。対話型の `CommitTx`、`RollbackTx`、またはストリーム切断（ならびに一括の `ExecuteTxRequest.read_only = true` 完了）では Journal へ何も書き込まずにスナップショットを解放する。高可用性構成でのレプリカ振り分けは、[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)にある。

## 読み取りの一貫性

* トランザクションは、担当シャードで開始した時点までにコミットされた最新の状態を、スナップショットとして読む。すべての書き込みトランザクションは書き込み先が 1 つのシャードに閉じ、Tenant Shard のすべてのスナップショット開始点における当該テナントの進行中チケット整列、ならびに `SHARED` テーブル参照時のローカル参照ミラー `RefKV` の同時存在確認・競合検証規則（[`SHARED` テーブルの参照投影（`RefKV`）](architecture.ja.md#shared-テーブルの参照投影refkv)）を満たすため、2 相コミットなしで実時間順を保つ Serializable（Strict Serializable、`TX-3`・`TX-4`）である（Global Shard のトランザクションは `SHARED` テーブル自身の正本を保持するため、単一シャード内のスナップショットだけで完結する）。
* **Tenant Shard からの `SHARED` テーブルの読み取りと障害隔離：**
  * `SHARED` テーブルを参照しない `Query`・`Watch`・`ExecuteTx`、および対話型 `Transaction` の `BeginTx` は、Global Shard との通信を一切行わず、Global Shard の一時的なクォーラム喪失の影響を受けない。
  * Tenant Shard の対話型 `Transaction`（`read_only = true` を含む）は、ローカルの `local_ref_floor` を先に記録した直後に担当シャードスナップショット `d_snap` を固定して即座に開始し（ステップ 1 先頭での暗黙のスナップショット前進特例は持たない）、実際に `SHARED` テーブルに触れた最初のステップで同じ `catalog_version` の `RefKV` スナップショット `g_fix` を固定する（`catalog_version` が進んでいた場合は `TX_CONFLICT`）。`g_fix` を固定した時点、および後続ステップで新たな `SHARED` テーブルに触れるたびに、ローカル `RefCommitHistory` の区間 `(local_ref_floor, g_fix]` にその `SHARED` テーブルへの更新がないことを確かめ、あれば直列化順序の逆転を防ぐため `TX_CONFLICT` とし、公式 SDK が自動でやり直す。
* リクエストに `min_catalog_version` または `min_watermark` が付いている場合は、入口の `ShardMap` 世代・担当シャード（および `SHARED` テーブルに関わる場合はローカル `RefKV`）・ローカルカタログ版がその位置以上に追いついてから開始する（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)、[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)）。
* 単一シャードの `Query`（および `Watch` の初回評価）は、そのシャードで開始した時点までにコミットされた最新の状態を読む。高可用性構成のフォロワー／Read-only Learner での実行でも、`ReadIndex` により同じ線形化可能性を保つ（[読み取りの一貫性](high-availability.ja.md#読み取りの一貫性)）。`Watch` の `WATCH_STATE_CHANGED`（`watermark = W`）は対象シャードの状態適用および `RefKV` 投影が公開された後にのみ送出されるため、同一データシャード内のデータ変更に対しては `min_watermark` なしでも直後の `Query` およびトランザクションがその変化以降の状態を読み、さらに `min_watermark = W` を添えた `Query`・`ExecuteTx`・`Transaction`（公式 SDK の `WatchQuery` 等が自動添付）はカタログ変更・`SHARED` テーブル変更・シャードの移動や分割をまたいで任意のレプリカへ送っても必ず `W` 以降の状態を読む（[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)）。
* `CROSS TENANT [EXCLUDING FENCED] <query>` の横断 `Query` は、対象の各 Tenant Shard（および `SHARED` テーブルを参照する場合は各ワーカーのローカル `RefKV`）の線形化可能な最新スナップショットを並列に読んで結合する。異なるシャード間の厳密な同一瞬間スナップショットは約束しない。

## 時刻

* 各トランザクションは、開始した時点の時刻（トランザクション時刻）を持つ。[`NOW()`](expressions.ja.md#時刻)はこの時刻を返し、同じトランザクションの中では何度呼んでも同じ値になる。
* 一括トランザクションをサーバーがやり直す場合は、やり直すたびに、その試行を始めた時刻になる。
* 各トランザクションは、コミットした時点の時刻（コミット時刻）も持つ。後のコミットのほうが、早い時刻になることがある（[時刻の限界](#時刻の限界)）。順序が要る処理は、時刻ではなく、Stream の `_seq` を使う。
* `uuidv7()` の値の順は、[ID の生成](expressions.ja.md#id-の生成)にある。
* テストで仮想時計（[開発とテスト](operations.ja.md#開発とテスト)）を進めると、下の 5 つの規則が使う時計も、すべて進む。

OS の時計は、狂ったり、後ろへ動いたりする。そのため DB は、時計を次の 5 つの規則で使い分ける。

1. **順序は、戻らない番号で決める。** 各シャードは、コミットのたびに、前より大きい番号を付ける。この番号を、論理時刻（HLC）と呼ぶ。値は、ふだんは OS の時計の時刻とほぼ同じである。時計が後ろへ動いても、再起動しても、リーダーが替わっても、番号は戻らない。別のシャードのコミットを受けて行うコミット（[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) の格納など）の番号は、元のコミットの番号より大きい。イベントを配信する順、`uuidv7()`、バックアップの切り口に使う。
2. **時刻は、OS の時計の時刻である。** 時計を直すと、すぐに正しい時刻になる。`NOW()`、コミット時刻、`VISIBLE AT` と `VISIBLE AFTER`、`NAK` と `DEFER` の遅延、[`TASK`](tasks.ja.md#配り方と親の不在確認) の `DELIVER AT` と定期の予定、Schedule、トークンの期限、復元する時点が、これに当たる。
3. **動いている処理の制限時間は、実際に過ぎた時間（経過時間）で数える。** OS の時計を変えても、長さは変わらない。配信中のイベントの `ack_wait`、`TASK` の貸出の `ack_wait` と `pace_*`、およびスナップショットを保持できる時間が、これに当たる。サーバーの定期の仕事の間隔も、経過時間で数える。再起動した後と、リーダーが替わった後は、`ack_wait` を、はじめから数え直す。
4. **期限による削除は、OS の時計だけでは決めない。** 時計が誤って何日も進んだときに、データを一度に消さないためである。各ノードは、削除のために、もう 1 つの時刻 `D` を持つ。`D` は OS の時計を追いかけるが、サーバーが 1 時間動く間に、最大 25 時間しか進まない。期限が来たとするのは、OS の時計と `D` の両方が期限を過ぎたときである。ふだんは、`D` は OS の時計と同じなので、削除は遅れない。行の `TTL`、[`EVENT`](events.ja.md#容量と保持期間) の `max_age`、[`TASK`](tasks.ja.md#設定と容量) の `dead_max_age` と `settled_max_age`、Stream の `max_age`、冪等キー、DLQ のイベント、ジョブの記録、統計、バックアップの保持の期間が、これに当たる。新しい DB と、復元または複製した DB の `D` は、最初に起動したときの OS の時計から始まる。
5. **ほかの動作は、OS の時計に頼らない。** 時計の指す時刻が 1970 年から 2262 年の間なら、狂っていても、サーバーは起動し、動く。

### 時刻の限界

DB は、次のことを防がない。時計を直しても、すでに起きたことは、元に戻らない。

* **時計が進んでいる間：** 待っているイベントと Schedule が、早く動く。スリープから戻ったときと、見分けられないためである。期限による削除も、早くなる。早くなる長さは、最大で、時計が進んでいた時間の 24 倍に 25 分を足した長さである（5 分なら 2 時間 25 分）。
* **時計が遅れている間：** 待っているイベントと Schedule が、遅れた幅だけ遅く動く。
* **時計が狂っている間に書いた時刻と期限：** 時計を直しても、変わらない。たとえば、時計が 1 日進んでいる間に `VISIBLE AFTER 1h` で送ったイベントは、1 日遅く見えるようになる。1 日遅れている間に送ったものは、時計を直すと、すぐに見えるようになる。`TTL` の期限も、同じようにずれる。
* **時計が進んでいる間に書いたデータ：** 期限による削除が、進んだ幅だけ遅くなる。`max_age` では、同じテナントの後のイベントの削除も、そのイベントを待つ。`EMIT ASYNC INTO` の配送の記録も、進んだ幅だけ長く残る。どれも、容量を使うだけである。
* **時計が後ろへ動いたとき：** コミット時刻が、動いた幅だけ戻る。小さな補正でも、同じである。Schedule の同じ予定がもう一度動くことと、期限の切れたトークンがまた使えることもある。
* **サーバーが止まっていた後と、OS がスリープした後：** 期限による削除が遅れる。その間は、冪等キーも長く有効になる。10 時間の後なら、約 25 分で追いつく。動く時間が 1 日に約 1 時間より短いサーバーは、追いつかない。容量の上限による削除は、遅れない。
* **時計が狂ったまま、新しい DB か、復元または複製した DB を起動したとき：** 時計が進んでいると、期限による削除が、進んだ幅だけ早くなる。1970 年のように大きく遅れていると、時計を直しても、2 年以上、期限による削除がほとんど動かない。時計を直した後に [`osmia clone`](cli.ja.md#osmia-clone) で複製した DB では、正しく動く。電源を切ると時計が止まる機械では、OS の時刻を合わせてから、サーバーを起動する。
* **時計の狂ったノードがリーダーである間：** そのシャードの時刻も狂う。順序は狂わない。

## 一括トランザクションの結果

* `steps` が空の一括（`ExecuteTx` で `steps` が 0 件、または `ExecuteCatalogTx` で `statements` が 0 件）は、エラー（`INVALID_REQUEST`）とする。空の一括は、クライアントの誤りであることが多いためである。
* 結果（`ExecuteTxResponse.results`）は、`ExecuteTxRequest.steps` の各ステップ（`SqlStep`）と 1 対 1 に対応し、送った順に `StepResult`（`returned_row_indices` および [`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) の `row_errors` を含む。[文の結果](sql.ja.md#文の結果)）として返す（`ExecuteTxResponse.watermark` には確定したコミット位置、読み取り専用または `dry_run = true` では読んだスナップショット位置の [`watermark`](api.ja.md#watch-とウォーターマーク) を、`ExecuteTxResponse.stamp` には確定したコミットまたは読んだスナップショットの最大論理時刻の署名付き [`stamp`](#シャードを跨ぐ順序stamp-と-after_stamp) を返す）。
* `ExecuteTxRequest.dry_run = true` または `ExecuteCatalogTxRequest.dry_run = true` を指定した場合は、担当シャードの最新スナップショット（`ExecuteCatalogTx` ではオーバーレイカタログ）の上で権限検査・型検査・制約検査・`ON ROW ERROR SKIP` の行エラー捕捉・`assert` を含む全ステップを実行し、Journal への提案を行わずに書き込みを破棄して結果だけを返す（状態は一切変更されず、イベントも出ず、トークンも永続化されない。`dry_run = true` に `read_only = true` または空でない `idempotency_key` を併用した場合は `INVALID_REQUEST` とする。ジョブ登録の事前検証は `StartJobRequest.dry_run = true` で、複数マイグレーションファイルの連続事前検証は `ApplyMigrationRequest.dry_run = true` で行う。[登録](jobs.ja.md#登録)、[`osmia migrate up`](migrations.ja.md#osmia-migrate-up)）。
* 途中で失敗した場合は全体を取り消し、部分的な結果は返さない。エラーだけを返す。
* 一括の中に `SELECT` を書ける。同じ一括の中で先に実行したステップがテーブルに書いた内容もそのまま読める。
* 応答の大きさ（`StepResult.row_errors` および `returned_row_indices` を含む）には上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。大量の行を読む場合は `Query` を使う。
* 応答が上限を超える一括は、コミットしない。何も反映しない。エラーを返したトランザクションの効果は現れないためである（[原子性・分離性・永続性](../guarantees.ja.md#原子性分離性永続性)）。
* 先行するステップが返した列を、同じ `steps` 列内の後続ステップの `$<名前>` パラメータへ渡すには `SqlStep.step_params`（`map<string, StepRef>`）を使う（`ExecuteTxRequest.steps`（`read_only = true` と `dry_run = true` を含む）でのみ利用でき、`ExecuteCatalogTxRequest.statements` と `TransactionRequest.execute` では `INVALID_REQUEST` とする）。SQL 自体は純粋な単一文のまま保つ。前のステップの結果によって後のステップを実行するかどうかを変える条件分岐は持たない。アプリのコードで分岐する必要がある場合は、対話型トランザクションを使う。
  * **構造とパラメータ名の検査：** `step_params` のキーは[名前の規則](limits.ja.md#名前の規則)に従い（違反は未反映の `INVALID_VALUE`）、その文の `$<名前>` に存在し、`SqlStep.params` と重複せず、先行ステップ `0 <= step < current` を指すこと（いずれも違反は `INVALID_REQUEST`）。`projection` は必須とし、`column` は空でない 1 列名、`columns.names` は 1 個以上の重複しない空でない列名とする（違反は `INVALID_REQUEST`）。`ORDER BY SWITCH ... DEFAULT` を除き、制御パラメータがすべて `step_params` で束縛されて省略不能になる `OPTIONAL` 項は `INVALID_REQUEST` とする。
  * **参照列とコミット時確定列の境界：** 参照先の先行ステップは 1 列以上の出力列を持ち、各指定列名はクォート付き別名を含む大文字・小文字の完全一致でちょうど 1 列に一致すること（列なし・存在しない列・重複列名は `INVALID_REQUEST`）。コミットのときに決まる列（`_seq`、`_emitted_at`、`_visible_at`、`_caused_by`、`_dead_lettered_at`、`AT` 省略時の `_scheduled_at`、およびこれらを含む式）を参照した `step_params` は、結果行数が 0 のときや `dry_run = true` のときも含めて `INVALID_REQUEST` とする（`dry_run = true` ではその先行ステップ自身の `stepIndex` で拒否され、`dry_run = false` では参照側の消費ステップで拒否される）。同じ文のコミット前に決まる列（`_event_id`、`_receipt`、`_ordering_key`、`_name`、`_headers`、および定義列・生成列）はそのまま参照できる。
  * **単一行（`StepRef.column`）と行集合（`StepRef.columns`）：** 静的型検査は行数検査より先に行う。`column` は基底・名目型（比較文脈の任意桁 `DECIMAL` および基底型引数関数を含む）を検査し、一致しない場合は `TYPE_MISMATCH`（`sqlOffset` 付き）、参照先の行数が `1` でない場合は消費ステップの `stepIndex` を付けて `INVALID_STATE` とする（セル値は出さない）。セルが `NULL` のときは `NULL` 値として、非 `NULL` のときはその値として渡す（非 `NULL` 厳密な `CAST($p AS T)` は実行時に `NULL` なら `TYPE_MISMATCH`）。`columns` は期待型が `Array(...)` であることを要求する。2 列以上は `Array(Struct(...))` へ位置対応で（各フィールドの型・名目型・`NULL` 許容性を含めて）照合する。1 列はまず非 `NULL` 化した列型と要素型との平坦一致（`Nullable(T)` 列から非 `NULL` な `Array(T)` への束縛を静的に許し、実行時に `NULL` セルが現れた場合は SQL 実行前に `TYPE_MISMATCH`（`sqlOffset` 付き、Row-Indexed な文では `rowIndex` 付き）で失敗させ、0 行または全セル非 `NULL` なら成功する）を優先し、一致しない場合だけ 1 フィールド `Struct` への包み込み（`Array(Struct(<f> <T>))`、nullability を含めて照合）を検査する。
  * **統合・`CountBound`・ページング・やり直し：** 解決した `step_params` を `SqlStep.params` と統合した後に、[`assert`](sql.ja.md#assert) の `CountBound`（`param` / `param_len`）の事前解決・`OPTIONAL` 検査・値の検査・ページングの指紋計算（[`ページング`](api.ja.md#ページング)）を行う。したがって `matched_eq = { param_len = "ids" }` や `changed_eq = { param = "qty" }` を `step_params` にそのまま組み合わせられる（たとえば 0 行が射影されたときの `matched_eq = { param_len = "ids" }` と `changed_min = 1` は実行前に `INVALID_VALUE` となる）。射影値のキャッシュと保持期間は 1 回の実行試行（`ExecuteTx` の並行実行・直列実行の各試行）に閉じ、競合のやり直しや直列実行への切り替えでは新しいスナップショットでステップ 0 から作り直す。キャッシュヒット時も宛先パラメータの型・位置検査と作業メモリ課金（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）は毎回実行する。

## 対話型トランザクションの結果

* 対話型トランザクションの `TransactionRequest.execute` にも、一括と同じ `SqlStep`（任意の `assert` および `page_size` / `page_token` を含む。ただし `step_params` は指定できず、`INVALID_REQUEST` とする）を 1 つずつ送れる。ステップが 1 つでも失敗したら、トランザクション全体をアボートする（[`ON ROW ERROR SKIP`](sql.ja.md#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文で行単位エラーが `StepResult.row_errors` に捕捉され、`assert` も満たした場合はステップ自体は成功としてトランザクションを維持するため、アプリが `row_errors` を見て続行・コミット・ロールバックを判断できる）。SAVEPOINT は持たない。
* コミットのときに決まる項目（`_seq`、`_emitted_at`、`_visible_at`、`_caused_by`、`INSERT INTO dead_letters()` の `_dead_lettered_at`、`AT` を省略した `TRIGGER SCHEDULE` の `_scheduled_at`、およびそれらを含む `RETURNING *`）は、対話型トランザクション（`TransactionRequest.execute`）の `EMIT ... RETURNING`、`TRIGGER SCHEDULE ... RETURNING`、および `INSERT INTO dead_letters(<consumer|queue>) ... RETURNING` では返せない（`INVALID_REQUEST`。これらを返すには一括トランザクション `ExecuteTx` を使う。[`EMIT`](streams.ja.md#emit)、[直接投入](consumers.ja.md#直接投入)）。`_event_id`、`_receipt`、その他のシステム列、および Stream・Queue の定義列は対話型トランザクションでもそのまま返せる。
* 一括と対話型のどちらでも、`RETURNING` でコミットのときに決まる列は [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) の引数に渡せない。
* `CommitTx` は任意の `after_stamp` を持ち、`CommitTxResult` は `{ bool replayed; string watermark; string stamp; }` を返す（ステップの結果は持たない。なお、`TASK` の証明を実装する Milestone 以降は `CommitTxResult` が `optional bool guards_held` も持つ）。クライアントは 1 本のストリーム上で、先行する応答を待たずに `BeginTx`、0 個以上の `TransactionRequest.execute`、および `CommitTx` または `RollbackTx` を続けて送信できる。サーバーはそれらを到着した順に実行する。`BeginTx` が記録済みの `idempotency_key` を再生したとき、エラーが発生したとき（`BeginTx` やいずれかのステップでのエラーを含む）、または `CommitTx` もしくは `RollbackTx` でトランザクションが終わったとき、サーバーはそのストリーム上ですでに送られている後続のメッセージ（失敗したステップの後に続けて送られた `CommitTx` を含む）を読まず、実行せずにストリームを閉じる。クライアントが応答を読まずに大きな結果を返すステップを多数送った場合は、標準の gRPC のフロー制御が働く。

## シャードを跨ぐ順序（`stamp` と `after_stamp`）

バックアップからの PITR 復元は全データシャードを 1 つの論理時刻（HLC）で切り出す。アプリケーションのワーカーがシャード A を読んで（または書いて）から別のシャード B に書き込むとき、シャード間の時計のずれで B のコミット論理時刻が A より小さくなると、復元した切り口で「B の結果だけが存在し、原因となった A の状態が巻き戻っている」（または「仕事は完了したのに相手シャードの更新が欠けている」）逆転が生じうる。これを 2 相コミットなしで防ぐため、署名付きの因果順序番号 `stamp` を応答で返し、後続の書き込み要求に `after_stamp` として渡せるようにする。

* **応答に付ける `stamp`（書き込みと読み取りの双方）：**
  * コミットした書き込み（`ExecuteTxResponse`・`CommitTxResult`）は、そのコミットが確定した論理時刻の `stamp` を返す。
  * 読み取り（`Query`、`read_only = true` の `ExecuteTx` / `Transaction`、フォロワーおよび Read-only Learner での読み取り）、`0` 行だった書き込み、および `dry_run = true` の実行は、実際に読んだ各スナップショット（Tenant Shard のトランザクションが `SHARED` テーブルを読んだときの Global Shard 側 `RefKV` スナップショットを含む）までに適用済みの論理時刻の**最大値**の `stamp` を返す（`CROSS TENANT` の `Query` は読んだ全シャードの最大値を返し、`SHARED` テーブルを読んだ書き込みコミットも読んだ `SHARED` 側の番号より大きい論理時刻で確定する）。[`Pull` と `Consume`](tasks.ja.md#pullconsumerenew) の配信メッセージは、その貸出コミットの `stamp` を返す。
  * 読み取り応答にも `stamp` を返すのは、「シャード A を読んでシャード B に書く」処理でも切り口の因果逆転を防ぐためである。
* **要求に付ける `after_stamp`：**
  * `ExecuteTxRequest` と対話型 `CommitTx` に任意の `after_stamp` を指定できる。受け取ったデータシャードは、`after_stamp` が表す論理時刻より**厳密に大きい**論理時刻でコミットする（[時刻](#時刻)の規則 1、`TX-7`）。
  * `read_only = true` または `dry_run = true` のリクエストに空でない `after_stamp` を指定した場合は `INVALID_REQUEST` とする。`1 µs` 進めるとバックアップ切り口のナノ秒時刻で表せなくなる端の番号は `INVALID_VALUE` で拒否する。
* **辞書順比較の約束と SDK の伝播：**
  * `stamp` は ASCII 文字列であり、先頭の `83` バイトが DB の身元と歴史、その次が順序を保つ番号、最後が署名である。利用者は中身を解釈せず、先頭 `83` バイトの一致と文字列の大小だけを使う。**先頭 `83` バイト（DB の身元と歴史）が一致する 2 つの `stamp` は、ASCII 文字列としての辞書順（`<` / `>`）の大小が論理時刻番号の大小と厳密に一致する。**
  * 公式 SDK の `TASK` ワーカーは、ハンドラの中で観測した最大の `stamp` を文字列比較で保持して次の書き込みの `after_stamp` に自動添付する（並列に得た複数の応答も大きい方を残すだけでよい。先頭 `83` バイトの歴史プレフィックスが異なる新しい `stamp` を受け取ったときは、`max` を取らず古い `stamp` を新しい `stamp` で置き換える）。
* **署名鍵と異常値に対する検証順序：**
  * 署名鍵はインスタンス作成時に Meta Shard で生成して永続化し、外部には公開しない。署名の鍵はデータディレクトリとバックアップの送り先にそのまま含まれるため、どちらも読める権限は管理者に限る。鍵を作り直すのは [`osmia restore`](operations.ja.md#バックアップと復元)・[`osmia clone`](cli.ja.md#osmia-clone)・[`osmia takeover`](operations.ja.md#引き継ぎ) によって DB の歴史が変わるときだけであり、同じ歴史の中では回転しないため長時間待機したワーカーの `stamp` も有効なまま通る。
  * `after_stamp` の検証は、**① 形式（不正なら `INVALID_VALUE`）→ ② DB の身元と歴史（不一致なら `WATERMARK_INVALID`）→ ③ 署名（不一致なら `INVALID_VALUE`）→ ④ 範囲（`1 µs` 進めるとナノ秒時刻で表せなくなる端の番号なら `INVALID_VALUE`）** の固定順で行い、いずれかで失敗した場合はシャードの論理時計を一切進めない（「現在の OS 時計から離れすぎた値を断る」検査は行わない。一度時計が進んだシャードでは正当な `stamp` も進んでいるためである）。
* **冪等キー記録との統合：** 冪等キーの記録には署名前の生の論理時刻番号を保存し、[`osmia restore`](operations.ja.md#バックアップと復元)・[`osmia clone`](cli.ja.md#osmia-clone)・[`osmia takeover`](operations.ja.md#引き継ぎ) で歴史が変わった後の再生（`replayed = true`）では元のコミット番号を現在の歴史の署名鍵で再署名した `stamp` として返す（`watermark` と同じ扱いであり、後から見た番号は混ぜない）。`stamp` の番号は因果順序にのみ使い、TTL 等の期限判定とは比較しない。

## 冪等キー（`idempotency_key`）

* キーは、対象となる 1 つのシャードとテナントの組ごとに一意とする（テナント付きデータトランザクションおよび単一テナントの `StartJob` はテナント型とテナント ID の組ごと、テナント未指定のデータトランザクションおよび非テナントの `StartJob` は Global Shard で 1 つの組、`ExecuteCatalogTx` および Meta Shard に登録する `StartJob` は Meta Shard で 1 つの組として扱う）。
* キーは、コミットと同時に記録する。コミットしたトランザクションまたは `StartJob` のキーが記録されないことはない。コミットしていない操作のキーが記録されることもない。アボートしたトランザクションや失敗した `StartJob` のキーは記録しない。やり直せば、もう一度実行される。
* 記録済みのキーの照合（記録済みの応答の返却および `IDEMPOTENCY_KEY_REUSED` の判定）よりも前に、すべての RPC 共通の順序として ① **届いたリクエスト自身に対する、呼び出し元の認証情報のスコープとロール権限**、次に ② **遮断状態の照合**（現在対象テナントが [`FENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant) によってリクエストの `fence_token` と異なるトークンで遮断中でないこと。同節が許す遮断の取得・交代・解除は、その規則に従う）、最後に ③ **記録済みの操作に対する権限**（元のコミットされた操作が要したすべての権限（その後に対象オブジェクトが削除された場合は、データプレーンの `ExecuteTx`・`Transaction`・DML `StartJob` ではデータ漏洩を防ぐためその名前空間の `ALL` 権限または `admin` ロール、`ExecuteCatalogTx` の DDL では元の文が要したその名前空間の `DROP` 等の権限または名前空間削除後の `CREATE SCHEMA`／`admin` ロール。名前変更に対しては内部オブジェクト ID で判定する）を現在の認証情報が満たすこと。[権限](security.ja.md#権限)、[権限の変更・失効が効くタイミング](security.ja.md#権限の変更失効が効くタイミング)）を確かめる。権限が足りない呼び出し元には `PERMISSION_DENIED` を、別の遮断トークンで遮断中のテナントへ届いたリクエスト（遮断前に `fence_token` なしで記録されたキーの再送を含む）には `TENANT_FENCED` を返し、記録済みの応答もキーの有無も返さない（トークンを入れ替えた後でも必要な権限を持っていれば再生され、また遮断中にコミットした操作や `UNFENCE TENANT` の応答喪失後の再送も、現在別のトークンで遮断されておらず開始リクエストの `fence_token` ダイジェストが一致し、かつ③を満たすため、②を通過したものとして扱い、そのまま再生される）。なお、即座に再生できない場合（キー内容の不一致や記録済み権限の不足を含む）は先に①として届いたリクエスト自身の束縛・権限検査を実行し、届いたリクエストが権限不足であれば②より前に、内容不一致時の束縛失敗であれば②の後、③より前に、そのリクエスト自身のエラーを返して `IDEMPOTENCY_KEY_REUSED` や記録済みオブジェクト名を漏らさない（同一リクエストかつ記録済み権限不足で対象削除により `OBJECT_NOT_FOUND` になった場合は、記録済みオブジェクトやキーのメタデータを含まない一般的な `PERMISSION_DENIED` を返す）。
* 記録済みのキーで同じ種類の RPC かつ同じ開始リクエストが届いた場合は、実行せずに最初の応答（`ExecuteTxResponse` および `ExecuteCatalogTxResponse` では各ステップの `StepResult.row_errors` と `returned_row_indices` を含む。記録できる応答の大きさの上限は[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある）をそのまま返し、`replayed` を付ける（`ExecuteTxResponse` および `CommitTxResult` の `watermark` と `stamp` は記録された元のコミット位置と論理時刻を返し、[`osmia restore`](operations.ja.md#バックアップと復元)、[`osmia clone`](cli.ja.md#osmia-clone)、または `osmia takeover` で [DB の身元](api.ja.md#watch-とウォーターマーク)が変わった後に再生された場合は元のコミット位置を保ったまま現在の身元で符号化・署名して返す）。
  * 記録の照合は、`min_watermark` の検査より前に行う。記録済みのキーの再送は、前の歴史の `min_watermark` が付いていても、最初の応答を返す。記録のないキーに前の歴史の `min_watermark` が付いている場合は、何も実行せずに `WATERMARK_INVALID` とする。
  * 最初の応答の中の `next_page_token` と `prev_page_token` は、記録したままで返す。DB の身元が変わった後にそれを送ると `INVALID_VALUE` になるので、最初のページから読み直す。
* 記録は RPC の種類（`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、`StartJob`）を区別して保持する。記録済みのキーを異なる種類の RPC で使った場合、または同じ種類の RPC で中身の違う開始リクエストを送った場合は、実行せずに `IDEMPOTENCY_KEY_REUSED` のエラーとする（一括で記録したキーを対話型で再生する変換や、その逆は行わない）。同じ開始リクエストとは、次のとおりである。
  * 単一 RPC（`ExecuteTxRequest`、`ExecuteCatalogTxRequest`、または `StartJobRequest`）：`tag`、因果読取下限 `min_watermark`、因果書込下限 [`after_stamp`](#シャードを跨ぐ順序stamp-と-after_stamp)、ならびに [`TASK` の `guards` と決着文の単独 `<receipt>` パラメータ値](tasks.ja.md#冪等キーとの関係)を除くすべての項目（ステップ配列の順序と内容、`params` マップのキーの UTF-8 バイト順正規化と未指定／`null_value` の区別、`step_params` マップのキーの UTF-8 バイト順正規化と `step` / `column` / `columns.names` 順序、`assert` の `CountBound`（`op` および `count` / `param` / `param_len`）、`idempotency_ttl`、ならびに `ExecuteTxRequest.fence_token` と `StartJobRequest.fence_token` の SHA-256 ダイジェスト（未指定は空））が等しいリクエスト。
  * 対話型トランザクション（`BeginTx`）：`BeginTx` の `tag`、`min_watermark`、および [`guards`](tasks.ja.md#冪等キーとの関係) を除くすべての開始項目（`CommitTx` の `after_stamp` も照合に含めない）（`tenant`、`idempotency_key`、`idempotency_ttl`、`fence_token` の SHA-256 ダイジェスト、および任意の操作識別子 `idempotency_fingerprint`）が等しいリクエスト。各ステップ（`TransactionRequest.execute`）の文は比べない（やり直すたびに送る文が変わりうるためである）。
* 対話型トランザクションの `BeginTx` には、同じテナントまたは Global Shard の中で複数の Consumer や異なる対話型処理が同じ業務 ID（`_event_id` や注文 ID など）を `idempotency_key` に使ったときの衝突を `IDEMPOTENCY_KEY_REUSED` で検出するため、任意のバイト列 `idempotency_fingerprint`（0〜64 バイト。[名前の規則](limits.ja.md#名前の規則)）を指定できる。`idempotency_key` が空のリクエストに `idempotency_ttl` または空でない `idempotency_fingerprint` を指定した場合は `INVALID_REQUEST`、`idempotency_fingerprint` が 64 バイトを超える場合は `INVALID_VALUE` とする。観測用の [`tag`](api.ja.md#tag) とは独立した項目であるため、`tag` の名前を変えても記録済みのキーの再送は壊れない。
* 同じキーのリクエストが同時に届いた場合は、どちらか一方だけを実行する。もう一方は確定後に上の記録済みのキーと同じ照合を行い、権限・遮断検査と開始リクエストの照合を通過すれば最初の応答（`replayed` 付き）を返し、満たさなければ対応するエラーを返す。
* TTL の既定値は 1 時間とする。指定できる範囲は、1 秒以上、7 日以下である。範囲の外の値は、エラー（`INVALID_VALUE`）とする。1 時間は、SDK のやり直しやデプロイ・再起動の後にクライアントが再送するまでをまかなえる長さである。外部サービスからの数日後の再送のように長く重複を防ぎたい場合は、利用者が TTL を指定する。上限の 7 日は、数日間にわたる Webhook の再送にも余裕をもって対応できる長さとして決める。
* 公式 SDK は、利用者がキーを付けていなければ、キーを自動で付ける。利用者が付けたキーと、仕組みも TTL の既定値も同じである。
* キーは、コミット時刻から TTL が過ぎるまで有効である。過ぎたかどうかは、[時刻](#時刻)の 4 で決める。その後に同じキーで届いたリクエストは、新しい操作として実行する。
* そのテナントの `PURGE TENANT` は、TTL の前でも、キーを無効にする。`PURGE TENANT` は、そのテナントの冪等キーの記録も消すためである（[`TRUNCATE` と `PURGE`](tenants.ja.md#truncate-と-purge)）。その後に同じキーで届いたリクエストは、新しい操作として実行する。
  * 理由：`PURGE TENANT` は、そのテナントのものを何も残さないと約束している。キーには、業務の ID が入ることが多い。パージの後は、そのテナントの行も消えているので、再送がもう一度効いても、残っているものが二重になることはない。
* 記録は、コミット時刻に TTL を足した時刻を、期限として持つ。記録は、期限を過ぎたと決まってから 1 時間以内に消える。
* 記録を消す時点は、結果を変えない。期限の後に届いたリクエストは、記録がまだ残っていても、新しい操作として実行するためである。
* 期限を過ぎたと決まった後にリーダーが替わった場合と、サーバーが起動した場合は、記録は、替わった時点または起動した時点から 1 時間以内に消える。
  * 理由：リーダーのない間と、止まっている間は、記録を消せない。
* 記録の量の上限と、それを示す指標は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
* 一括トランザクション（`ExecuteTx`）で、すべてのステップが読み取りだけ（`SELECT` または `EXPLAIN`）のときに空でない `idempotency_key` を指定した場合は、`read_only = false` であっても実行前にエラー（`INVALID_REQUEST`）とし、記録を残さない。この判定は実行前の文の区分（`SELECT`・`EXPLAIN`）だけで行い、各ステップが一致・変更した行数には依存しない（書き込み区分の文を 1 つ以上含む一括は、その文が 0 行にしか一致しなくても記録と再生を保つ）。
* 対話型トランザクションでは、開始のとき（`BeginTx`）にキーを指定する。次の点が、一括トランザクションと異なる。
  * 開始のときにキーが記録済みであり、上の権限・遮断検査と `BeginTx` の開始項目（`tag`、`min_watermark`、および `guards` を除く）の照合を通過した場合は、文を実行せずに（ストリーム上ですでに送られている後続のメッセージも読まずに）、最初のコミットの応答（`CommitTxResult`：`replayed`・`watermark`・`stamp` を持ち、ステップの結果は持たない）を返してストリームを閉じる（[対話型トランザクションの結果](#対話型トランザクションの結果)）。
  * `read_only = false` の対話型トランザクションに `idempotency_key` を付けた場合は、読み取りだけのステップや 0 ステップで `CommitTx` しても、空の `CommitTxResult`（行を含まない）の記録を残す。開始時点（`BeginTx`）では後続の文が分からず、読み取り結果に応じて書き込みを行わずに正常コミットする経路もあるため、一括のような実行前の文区分検査は行わない（読み取り専用の対話型トランザクションには `BeginTx.read_only = true` を使う）。
  * 同じキーのトランザクションが進行中なら、それが終わるまで開始を待つ。進行中のコミットが成功したかどうかを、確かめてから答えるためである。待つ時間は、長くても、スナップショットを保持できる時間までである（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。

## 関連する仕様

* トランザクションにテナント ID を指定したときの規則は、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。
* スナップショットを保持できる時間とトランザクションの大きさの上限は、[大きさと時間の上限](limits.ja.md#大きさと時間の上限)にある。
* エラーの種類と、公式 SDK がやり直すかどうかは、[エラー](api.ja.md#エラー)にある。
* `ACK` / `NAK` / `DEFER` / `TERM` および `CANCEL` をトランザクションで確定する規則は、[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term)および[`CANCEL`](streams.ja.md#cancel)にある。
