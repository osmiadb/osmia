# 公式 SDK の契約

OsmiaDB の公式 SDK（パッケージ名 `osmiadb`）は、対応するすべてのプログラミング言語で共通の振る舞いを保証する。サーバーとのワイヤ仕様は[API](api.ja.md)に、トランザクションの保証は[トランザクション](transactions.ja.md)に、配信と決着の規則は[Consumer](consumers.ja.md)および[Queue](queues.ja.md)にある。

## 接続・認証・機能レベル

* サーバーとの通信には正規プロトコルの gRPC（Protobuf）を用いる。
* 接続時に `GetServerInfo` を呼び出してサーバーのバージョンと機能レベルを取得する。サーバーが対応していない機能が呼ばれた場合は、リクエストを送信する前に分かりやすいエラーを返す（[アップグレード](operations.ja.md#アップグレード)）。
* クラスタの任意のノードまたはロードバランサへ接続する。担当シャードやリーダーへの転送はサーバー側が行うため、SDK は `ShardMap` や各ノードのアドレスを保持しない（[クライアントからの接続](high-availability.ja.md#クライアントからの接続)）。
* **DDL の Read-Your-Writes 伝播：** SDK は `ExecuteCatalogTx` および Meta Shard 宛ての `StartJob` 応答の `x-osmia-catalog-version` をセッション内で記憶し、後続のデータトランザクション（`ExecuteTx`・`Transaction`）、`ExecuteCatalogTx`、`StartJob`、`Query`、`Consume`、`Extend`、`Control` に `x-osmia-min-catalog-version` を自動添付する。これにより、DDL 完了直後の `INSERT`・参照・ジョブ起動・Consumer 購読・運用制御が確実に新しいスキーマを見る。
* 認証トークンには[静的トークン](security.ja.md#静的トークン)のほか、トークンを動的に取得するコールバック（短命 JWT の更新用）を渡せるようにする。`UNAUTHENTICATED` を受けた場合、コールバックが設定されていれば新しいトークンを取得して再接続・再試行する。また、暗号論的乱数から正規形式の静的トークン（`osmia_tok_<43文字>`）とその SHA-256 検証子（小文字 16 進数 64 桁）の組を生成するヘルパーと、正規形式の `fence_token`（`osmia_fence_<43文字>`）を生成するヘルパーを提供する。

## 自動やり直しと冪等性

* 利用者が `idempotency_key` を指定していない書き込みトランザクション（`ExecuteTx`、`Transaction`、および `ExecuteCatalogTx`）とジョブ起動（`StartJob`）には、SDK が自動で一意な `idempotency_key` を付与する（[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。
* エラーごとのやり直し要否は[エラー](api.ja.md#エラー)の表に従う（`ABORTED` と `UNAVAILABLE` と `SERVER_BUSY`、および `idempotency_key` が付いているときの `UNKNOWN` と `DEADLINE_EXCEEDED`）。
* gRPC コードと `reason` の組がエラーの表にない場合は、gRPC コードだけでやり直しを決める。`ABORTED` と `UNAVAILABLE` は、やり直す。`UNKNOWN` と `DEADLINE_EXCEEDED` は、`idempotency_key` が付いているときだけやり直す。他のコードは、やり直さない。例は、`ErrorInfo` のないエラー、SDK が知らない `reason`、表と違う gRPC コードで届いた `reason` である。
* `Query` は、その `Query` RPC の最初の行をアプリに渡す前にだけ、やり直す（[ページング](api.ja.md#ページング)で複数ページを自動でたどるイテレータでは、各ページの `Query` RPC ごとに、そのページの最初の行を渡す前にだけやり直す）。行を渡した後のエラーは、やり直さずにアプリに返す。やり直すと別のスナップショットを読むので、アプリが同じ行を 2 回受け取ったり、2 つのスナップショットの行が混ざったりするためである。やり直しのために結果をすべてメモリに持つことは、しない。結果の大きさには上限がないためである（[`Query` の結果](api.ja.md#query-の結果)）。
* やり直しにはゆらぎ付きの指数バックオフを用い、呼び出し元のコンテキストやタイムアウト期限を尊重して打ち切る。
* 対話型トランザクションでコミットの結果が分からない場合（`UNKNOWN`、`DEADLINE_EXCEEDED`）は、同じキーで開始し直す。記録済みと返ってきた場合は、コールバックをやり直さずに、成功として返す。記録済みでなければ、コールバックをやり直す。
* 利用者が指定したキーが、呼び出しの時点で記録済みだった場合は、コールバックを実行せずに、`replayed` を付けて返す。

## トランザクション API

* **対話型データトランザクション（主な入り口）：** コールバック関数を受け取る API（例：`db.Transaction(ctx, opts, func(tx) error)`。`opts.Tenant` 省略時は単一の Global Shard トランザクションとなり、`GLOBAL` テーブル・`SHARED` テーブル・グローバル Stream・グローバル Queue をそのまま原子的に読み書きできる）を提供する。`tx` 上では SQL 文（`SqlStep`、任意の件数条件 `assert` およびページング指定を含む）を実行順に送れるほか、最終コミット往復に同乗させる `CommitTx.steps`（`repeated SqlStep`）も添えられる。競合（`ABORTED`）や一時的な接続断（`UNAVAILABLE`）が発生した場合は、コールバック関数ごと自動でやり直す。コールバックがエラーを返した場合やパニックした場合はロールバックする。
* **一括データトランザクションとカタログトランザクション：** 複数の `SqlStep`（各ステップの `assert` を含む）を記述順の `steps` として 1 回の `ExecuteTx` に束ねて送る API と、即座に完了する DDL・認証と権限の文を 1 回の `ExecuteCatalogTx` に束ねて送る API を提供する。
* **3 値状態の名前付きパラメータと `unnest` バッチ値構築：** SQL 文のパラメータ（`Query`、`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、`StartJob`、`Control`）は先頭の `$` を除いたパラメータ名のマップとして受け取り、キー不在（未指定 / [`OPTIONAL`](sql.ja.md#オプショナルな条件と代入optional) の省略）・明示的な `NULL`（`null_value`）・型付きの値の 3 状態を混同せずに送信できる表現を提供する（言語の `nil` / `undefined` ひとつに未指定と明示 `NULL` を潰さない。[実行規則](sql.ja.md#実行規則)）。あわせて、`FROM unnest($rows)` による複数行 `INSERT`（通常テーブル・Append-Only テーブル・`dead_letters()`）や一括 `EMIT` に渡す `Array(Struct(...))` パラメータを型安全に組み立てる値ヘルパーを提供する。
* **未可視イベントのリース延長：** `VISIBLE AFTER` で発行された `receipt` について、処理の実行中に期限が切れる前に自動で `Extend`（`ExtendRequest.scheduled` に対象の Stream または Queue 名、`TENANT KEY` 対象では `tenant` を指定）を送り続けるヘルパーを提供する（[未可視イベントの `receipt` と `EXTEND`](streams.ja.md#未可視イベントの-receipt-と-extend)）。呼び出し元のコンテキストがキャンセルされるか期限に達したとき、またはコールバックが返ったときは、ただちに延長を止める。`Extend` が `RECEIPT_INVALID` で失敗したとき、または一時的な失敗が続いてローカルの単調時計で見積もった期限（直近の起点または `Extend` 送信開始時刻に期間を足した時刻）までに延長できなかったときは、ただちに処理のコンテキストをキャンセルして延長を止める。
* **読み取り専用クエリとページング：** `Query` ストリームをイテレータとして提供するほか、[ページング](api.ja.md#ページング)の 1 ページを取得して `rows`・`next_page_token`・`prev_page_token` を返す API（`Query` と対話型トランザクション内の両方）と、`next_page_token` が空になるまで自動で次ページをたどるイテレータを提供する。
  * 1 ページを取得する API は、`page_size` 行がそろうか、範囲の終端に達するまで、続きのリクエストを送ってから返す。返す行が `page_size` より少ないのは、終端に達したときだけである。サーバーは、走査量の上限で、`page_size` より少ない行と続きのトークンを返すことがある（[ページング](api.ja.md#ページング)）。アプリが行の数で終わりを判断しても、誤らないようにするためである。呼び出しの期限は、送るリクエストの全体に働く。
* **ジョブ起動・待機と運用制御の文：** バックグラウンドの DDL / DML ジョブ（`START JOB ...`）を 1 つ `StartJob` で登録して `job_id`（および `replayed`）を返す API（例：`db.StartJob(ctx, opts, sql, params)`。[登録](jobs.ja.md#登録)）と、登録後に `system.jobs` を監視して完了（`SUCCEEDED` / `FAILED` / `KILLED`）まで待つヘルパー（例：`db.WaitJob(ctx, opts, jobID)`。`opts.Tenant` 指定時はその単一テナントのモード ① `Query`、省略時は Meta Shard・Global Shard の非テナントジョブを読むモード ② `Query` を送り、Tenant Shard への不要なファンアウトなしに `SELECT ON TABLE system.jobs` 権限だけで待機できる）を提供する。また、運用制御の文を 1 つ、`Control` で送る API を提供する。`Control` には冪等キーを付けない。やり直しの規則は、[文の送り方](sql.ja.md#文の送り方)にある。
* テナントは種類（`<schema>.<type>`）と ID の組（型付き `TenantKey`）として各トランザクション、ジョブ起動、またはクエリの呼び出しオプションで指定し、単一テナントの `Query`・`ExecuteTx`・`Transaction` にはあわせて [`fence_token`](tenants.ja.md#fence-tenant-と-unfence-tenant) も呼び出しオプションで指定できる（`tenant` を省略した呼び出しに `fence_token` を指定した場合は送信前にクライアント側でエラーとする）。接続オブジェクトに可変のテナント状態は持たせない（[対話型トランザクションでの指定](tenants.ja.md#対話型トランザクションでの指定)）。テナントを、認証情報から補わない（[テナント ID を指定できる認証情報](tenants.ja.md#テナント-id-を指定できる認証情報)）。
* `tag` も、各トランザクション、ジョブ起動、またはクエリの呼び出しオプションで指定する（[`tag`](api.ja.md#tag)）。
* `traceparent` ヘッダは、各呼び出しに付けられる（[エラーとログの突き合わせ](errors-and-logs.ja.md#エラーとログの突き合わせ)）。

## Consumer ランタイム

* **クレジット制フロー制御：** 利用者が指定した並列度（同時処理数）に合わせて自動で `PullCredit` を補充し、処理能力を超えるイベントをメモリに滞留させない。1 つの配信が占める並列枠はハンドラ自身の実行が返るまで解放せず、タイムアウト後にまだ返っていないハンドラがある間はその枠の `PullCredit` を補充しない。ローカルで未着手のまま受信時点からの単調時計で `ack_wait` を過ぎたイベントは、ハンドラを起動せずに破棄して枠を空ける。
* **配信テナント固定トランザクション（`msg.Transaction`）：** Consumer または Queue の配信メッセージ `msg` から直接トランザクションを開始するヘルパー（例：`msg.Transaction(ctx, opts, func(tx) error)`）を提供する。`TENANT KEY` 付き対象の配信では `DeliveredMessage.tenant`（種類と ID の組）にトランザクションの `tenant` を固定し（`opts` で異なる `tenant` を渡した場合は送信前にクライアント側でエラーとし、グローバル Stream・グローバル Queue の配信では `tenant` なしの Global Shard トランザクションを開始する）、コールバック内でその配信を明示的に `ACK`・`NAK`・`DEFER`・`TERM` せずに正常終了した場合は、対話型トランザクションの `CommitTx.steps`（一括ヘルパーでは末尾の `ExecuteTxRequest.steps`）に購読中の対象名 `target`（Consumer 名または Queue 名）を明示した `ACK ON <target> $receipt` の `SqlStep` を自動添付して書き込みと決着を 1 回のコミットで原子的に確定する。
* **ハンドラの決着：** ハンドラは、`msg.Transaction`、テーブルの更新や `EMIT` と同じトランザクション内、または明示的な決着呼び出しで配信を `ACK`・`NAK`・`DEFER`・`TERM` できる（[`ACK` / `NAK` / `DEFER` / `TERM`](consumers.ja.md#ack--nak--defer--term)）。その配信を決着せずにハンドラが返った場合は、実行時間の上限に達しておらずリースも失っていなければ、正常終了では `ACK` を、エラー終了またはパニック（未捕捉例外）ではその内容を理由とした遅延指定なしの `NAK` を、その配信の `Extend` 送信を止めた後に単発の `ExecuteTx`（`DeliveredMessage.tenant` と購読中の対象名 `target` を指定した `ACK ON <target> $receipt` または `NAK ON <target> $receipt REASON $reason` の `SqlStep`）で自動で送る。ハンドラ内で決着済みの配信や、ローカルの単調時計で見積もったリース期限（配信受信時刻または最後に成功した `Extend` の送信開始時刻に `ack_wait` を足した時刻）をすでに過ぎた配信には、自動の決着を送らない（境界時刻の競合による `RECEIPT_INVALID` は無視する）。データベースの更新を伴う処理では、上限境界での二重更新を防ぐため、更新と決着を同じトランザクションに含める。
* **自動リース延長（`EXTEND`）：** ハンドラの実行中は、ハンドラ実行時間の上限に達するまで、期限が切れる前に自動で `Extend`（`ExtendRequest.delivery` に購読中の対象名、`TENANT KEY` 付き対象では `DeliveredMessage.tenant` を指定）を送り続け、正常に処理が続いているイベントの誤った再配信を防ぐ。期限までの長さは、配信のメッセージの `ack_wait` で受け取る。現在の推定リース期限がすでにハンドラ実行時間の上限以降に届いている場合は追加の `EXTEND` を送らず、送る `EXTEND` リクエストの期限もハンドラ実行時間の上限を超えないようにする。`EXTEND` が `RECEIPT_INVALID` で失敗したとき、または一時的な失敗が続いて推定リース期限までに延長できなかったときは、ただちにハンドラのコンテキストをキャンセルして `EXTEND` を止め、ハンドラが返った後の自動決着も行わない。
* **ハンドラ実行時間の上限：** 1 回の配信に対するハンドラの実行時間には上限を設け、その期限時刻を参照できるコンテキスト（またはキャンセル信号と期限時刻）をハンドラに渡す（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)）。未指定のときの既定値は、`5 分` と配信メッセージの `ack_wait` のうち長い方とする。上限は Consumer 購読の設定で変更でき、上限を設けない場合は明示的な指定を要する（未指定やゼロ値を上限なしとして扱わず、0 以下の期間は購読を始める前にエラーとする）。
  * 上限に達したら、ハンドラのコンテキストをキャンセルし、送信中のリクエストを含めてその配信に対する `EXTEND` をただちに止める。
  * ハンドラ自身の実行がまだ返っていない間は、外側から切り離して枠を解放したり `NAK` を送ったりしない。キャンセルに応答せず動き続けているハンドラがあるうちに再配信を始めると、データベース外の副作用や決着を含まない別トランザクションが二重に走る危険があるため、サーバー側の `ack_wait` の期限切れを待ってから再配信させる（[配信と順序](consumers.ja.md#配信と順序)、[古い処理からの保護](../guarantees.ja.md#古い処理からの保護)）。
  * 上限に達した後にハンドラが返った時点で、その配信がまだ決着しておらずローカルの単調時計で見積もったリース期限も過ぎていなければ、理由を付けた遅延指定なしの `NAK` を単発の `ExecuteTx`（`NAK ON <target> $receipt REASON $reason` の `SqlStep`）で送る（境界時刻の競合による `RECEIPT_INVALID` は無視する）。上限に達した後は、ハンドラがエラーを返さずに終了しても自動の `ACK` は送らない。
* **最終試行の失敗コールバック（任意の補償フック）：** Consumer または Queue の購読には、通常のハンドラとは別に、失敗補償用のコールバックと発火する配信回数の閾値（省略時は購読対象の `max_deliver`）を任意で登録できるようにする。受け取った配信の `deliver_count` がその閾値以上に達している場合、ランタイムは通常のハンドラを呼ばずに失敗コールバックだけを呼び出す（自動リース延長・実行時間の上限・未決着時の自動決着の規則は通常のハンドラと同じとする）。これにより、それまでの試行がプロセスの強制終了（OOM や `kill -9`）や `ack_wait` の期限切れで終わって通常のハンドラ内で失敗を捕捉できなかった場合でも、DLQ へ移る前の最後の配信でテーブルの状態更新（処理中ロックの解除、`status = 'FAILED'` の記録、親ジョブの進行など）と `ACK` を 1 つのトランザクションで原子的に確定できる（[DLQ](consumers.ja.md#dlq)）。失敗コールバックを登録していない場合、または失敗コールバック自身がエラー・パニック・`NAK`・期限切れで終わった場合は、通常の再配信および DLQ 移行の規則に従う。
* **決着理由の安全な送信：** `NAK`、`DEFER`、`TERM` の `reason` が上限（1 KiB）を超える場合は、送信前に UTF-8 の文字境界で上限以内に切り詰める（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。失敗や待機の処理の途中でトランザクションがアボートするのを防ぐためである。
* **自動再接続：** シャードリーダー交代やノード停止で `Consume` ストリームが切断された場合は、指数バックオフ付きで自動的に再接続し、指定した並列度から実行中のハンドラ数（タイムアウト後にまだ返っていないものを含む）と有効な未着手イベント数を引いた数だけクレジットを再発行する。
* **Graceful Shutdown：** 停止指示を受けたら新規の `PullCredit` 送信を止め、ローカルの未着手イベント（およびストリームを閉じるまでに届いた未着手イベント）のうち推定リース期限内のものを、1 件ずつ並列の単発 `ExecuteTx`（`DEFER ON <target> $receipt DELAY INTERVAL '0 seconds'` の `SqlStep`。境界競合時の `RECEIPT_INVALID` は無視し、1 件の失効が他の返却を巻き込まないようにする）でただちに返却する。実行中のハンドラについては停止猶予時間（呼び出し側が渡した停止の期限）まで完了を待ち、その間は各ハンドラの上限の範囲で `EXTEND` を続ける。停止猶予時間に達しても返らないハンドラがある場合は、それらのコンテキストをキャンセルして `EXTEND` を止め、まだ返っていないハンドラの配信には `NAK` も `DEFER` も送らずにストリームを閉じて期限超過エラーを返す。

## 型の正規化と変換

* 各言語の標準 UUID 型は、小文字でハイフン付きの標準形式へ変換して送信する（[`UUID`](types.ja.md#uuid)）。
* テナント指定（`TenantKey`）の ID に `UUID` や整数型（または [`CREATE TENANT TYPE`](types.ja.md#テナント型) に対応する生成型）が渡された場合は、テナントの種類（`<schema>.<type>`）を保ったまま [テナント ID](tenants.ja.md#テナント-id) の規則に従って正規化した文字列に変換して送信する。
* `DECIMAL`、`TIMESTAMP`、`DATE`、`INTERVAL`、`Array(T)` などの各型は、[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)に従って暗黙の精度劣化なく受け渡す。
* **コレクションの空値と `NULL` の分離：** 非 `Nullable` の `Array(T)`・`Map(K, V)`（保存列および非 `Nullable` パラメータ）に対して、言語の未初期化スライスやゼロ値マップ（Go の `[]T(nil)` や `map[K]V(nil)` など）が渡された場合は、`null_value` ではなく空の `ArrayValue`・`MapValue` へ正規化して送信し、サーバーから受け取った空の `ArrayValue`・`MapValue` も非 `nil` の空コレクションへ復号する。反対に、式の評価結果や `Nullable` パラメータとして `Nullable(Array(T))`・`Nullable(Map(K, V))` を扱う場合は、`Value.null`（コレクション自体の不在）と空の `ArrayValue`・`MapValue`（要素 0 個）を `Null` ラッパー（または言語の `T[] | null`）で厳密に区別する（[`NULL`](types.ja.md#null)、[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)）。
* 名目型（[名目型](types.ja.md#名目型)）は、実行時のパラメータと結果の `Value`（`Consume` の `DeliveredMessage.values` を含む）では基底スカラー型と同じ規則で変換し、結果メタデータの `Column.type`（`DeliveredMessage.columns` を含む）には `<schema>.<type>` をそのまま保持する（呼び出し側やコード生成ツールが、`Query` と `Consume` の両方で言語ごとの区別された型へ 1 対 1 に対応付けられるようにするため）。
* **`Consume` 配信の列名照合と前方互換性：** 型付きイベントを構造体やレコードへ復号するときは、列の位置（順序）ではなく `DeliveredMessage.columns` の `Column.name` でフィールドを対応付ける。即時のオンライン `ALTER { STREAM | QUEUE } ... ADD COLUMN`（[変更できるもの](schema-changes.ja.md#変更できるもの)）を実行した直後のローリングデプロイ中に古いワーカーが新しい列を含む配信を受け取っても失敗しないよう、受け手の型に存在しない未知の列はエラーにせず読み飛ばす（[互換性](operations.ja.md#互換性)）。反対に、受け手の型が要求する列が配信メッセージに存在しない場合（`DROP COLUMN` や `RENAME COLUMN` 後など）または列の型が一致しない場合は、黙ってゼロ値で埋めずに復号エラーとし、[Consumer ランタイム](#consumer-ランタイム)の失敗規則に従う。

## 静的クエリ検証と型付きコード生成

* 各言語の公式型付きコード生成器（Go では `sdk/go/cmd/osmiadb-codegen-go`、他言語の公式 SDK リポジトリではそれぞれの言語の生成器）は、SQL パーサや型推論器を言語ごとに再実装せず、[`osmia query check --format json`](cli.ja.md#osmia-query-check) が出力する言語中立の正規 JSON IR（`schema_version: 1`）だけを入力とする（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* 生成コードは、公開している公式 SDK のランタイム API の上に次の型安全な契約を構成する。
  * **名目型・テナント型と `TENANT KEY` の単一化：** `CREATE TYPE` および `CREATE TENANT TYPE` の名目型（`<schema>.<type>`）ごとに基底スカラー型や他の名目型と混同できない独立した型を生成する。マニフェストで `tenant = "<schema>.<type>"` を宣言した操作では、`tenant_scoped` の値にかかわらず `tenant` 引数に生の `string` ではなくその `TENANT TYPE` の生成型を必須とする（サーバーが認証情報から `tenant` を暗黙補完しない契約と一致させる）。`tenant = "none"`（Global Shard 操作、`CROSS TENANT` クエリ、または Meta Shard に登録するジョブ）の操作でのみ生成関数の引数から `tenant` 自体を省き、渡し忘れ・異種テナント型の取り違え・誤指定をコンパイル時に防ぐ。
  * **3 値パラメータ・共起グループと `Nullable` コレクション：** 正規 JSON IR の `omissible`・`nullable`・`optional_group` に従い、必須の `T`（`Nullable` 入力では `Nullable<T>`）、省略可能な `Opt<T>`（未指定 / 値）、省略も明示 `NULL` 指定も可能な `Opt<Nullable<T>>`（未指定 / `NULL` / 値）、および `optional_groups` ごとの束ね構造体を生成し、ワイヤ上の `params` マップ（キー不在 vs `null_value` vs 値）へ正確に変換する。結果列およびパラメータの非 `Nullable` な `Array(T)`・`Map(K, V)` は各言語の素のコレクション型に、`LINK`・`Nullable(Struct)`・スカラーサブクエリ・`Map` 参照などで不在になりうる `Nullable(Array(T))`・`Nullable(Map(K, V))` は `Nullable` ラッパー型（`Nullable<Array<T>>` / `T[] | null`）に対応付ける（[型の正規化と変換](#型の正規化と変換)）。
  * **閉じたソート分岐とページング：** [`ORDER BY SWITCH`](sql.ja.md#動的な並べ替えorder-by-switch) のラベル集合から閉じた列挙型（または文字列リテラル Union 型）を生成し、`paginated = true` の操作では `page_size`・`page_token` を受け取って型付き行スライスと `next_page_token`・`prev_page_token`（および次ページ自動反復イテレータ）を返すラッパーを生成する。
  * **トランザクション・カタログ操作・ジョブ起動・イベント配信・制約エラー：** `[[batch_tx]]`（順序付き `steps` に沿って複数の SQL 文・`FROM unnest` バッチ書き込み・`last_insert_value()`・`EMIT`・決着と各ステップの `assert` を束ねる 1 関数）、宣言されたステップメソッドだけを持つ専用ハンドルをコールバックへ渡して未検証の生 SQL 実行を構造で防ぐ `[[interactive_tx]]`、`ExecuteCatalogTx` を呼び出す `[[catalog_tx]]`、`StartJob` を呼び出して区別された `JobID` 型（および `replayed`）を返す `[[job]]`、上の列名照合・未知追加列読み飛ばし規則に従う Stream（各 Consumer）および Queue ごとの型付き `Consume` ハンドラ登録ラッパー、ならびにテーブル・Stream・Queue の一意制約・`CHECK` 制約・`LINK` 名に対する型付きエラー判定ヘルパーを生成する。
  * **`tag` の自動結線：** マニフェストの操作 `name` を定数としてすべての生成リクエストの [`tag`](api.ja.md#tag) に自動設定し、[`system.statement_stats`](system-views.ja.md#systemstatement_stats) および `TX_CONFLICT` の `metadata` と 1 対 1 で突き合わせられるようにする。

## テスト支援

* `--in-memory` で起動したテスト用サーバーに対して、`TestService` で仮想時計を進め、止め、読むヘルパー（[テスト用サービス](api.ja.md#テスト用サービス)）と、テスト中に `EMIT` されたイベントを検証するヘルパーを提供する（[開発とテスト](operations.ja.md#開発とテスト)）。
  * 止めた仮想時計を、指定した時刻まで進めるヘルパーも提供する。止まっている時刻から指定した時刻までの差を、`AdvanceClock` に渡す。
