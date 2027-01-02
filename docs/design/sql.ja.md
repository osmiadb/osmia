# SQL

この文書は、OsmiaDB の SQL の構文の記法、字句規則、書ける文の全体像と送り方、標準 SQL のスコープ、実行規則、`EXPLAIN`、文の結果と `assert`、`UPDATE` と `DELETE`、`upsert`、および行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）を定める。各機能の構文の詳細は、それぞれの仕様書にある。

## 構文の記法

各仕様書は、文の構文を次の記法で書く。

| 記法 | 意味 |
| --- | --- |
| 大文字の語 | キーワード。そのまま書く |
| `<名前>` | 利用者が置き換える部分 |
| `[ ]` | 省略できる部分 |
| `{ A \| B }` | どれか 1 つを選ぶ |
| `, ...` | 直前の要素を、`,` で区切って繰り返せる |

* 構文の後に示す SQL の例は、説明のためのものである。構文と例が食い違う場合は、構文に従う。

## 字句規則

字句規則は標準 SQL に従う。異なる点と、標準が決めていない点は次のとおりである。

* オブジェクトの名前は、小文字で書く。大文字を小文字に読み替えることはしない（[名前の規則](limits.ja.md#名前の規則)）。
* `SELECT` と `RETURNING` の項目に `AS` で付ける結果の列の名前は、引用符で囲めば大文字を使え、書いたとおりの大文字と小文字を保つ。`Struct` のフィールドの名前は、引用符で囲んでも小文字で書く（[名前の規則](limits.ja.md#名前の規則)）。
* 組み込み関数の名前と組み込みの型の名前は、キーワードと同じく、大文字と小文字を区別しない。
* 文の終わりの `;` は、あってもなくてもよい。

### 予約語

予約語の一覧は [`defs/reservedwords.txtpb`](../../defs/reservedwords.txtpb) にある。予約語は、引用符で囲まなければ名前に使えない。

* 一覧にない語は、キーワードであっても名前に使える。`EMIT`、`VISIBLE`、`OPTIONAL`、`SWITCH`、`ON ROW ERROR SKIP` の `ROW`・`ERROR`・`SKIP`、ならびに Milestone 57 で加わる `LET`・`FOREIGN`・`KEY`・`REFERENCES` のような文や句のキーワードは、書かれた位置で見分ける（予約語は 1 語も増やさない）。
* 引用符で囲んだ名前は、キーワードとして扱わない。
* 予約語を増やすことは、互換性を壊す変更として扱う（[互換性](operations.ja.md#互換性)）。
* `INNER`、`JOIN`、`LEFT`、`OFFSET` は、文法のどこにも現れない（[SQL のスコープ](#sql-のスコープ)。`CROSS` はテナント横断読み取りを明示する最上位の `CROSS TENANT <query>` と全テナント横断 DML ジョブの `START JOB CROSS TENANT ...` にだけ現れ、`CROSS JOIN` は持たない）。それでも予約語に残す。外した後で構文を足すと、予約語を増やすことになるためである。

## 文の一覧

OsmiaDB は、標準 SQL のクエリ・DML・DDL に加えて、Stream・Consumer・テナント・認証・運用を操作する独自の SQL 文を持つ。文は、区分に分かれる。区分は、文を送れる RPC（[文の送り方](#文の送り方)）と、`EXPLAIN` を付けられるかどうかを決める。文と区分の一覧は [`defs/statements.txtpb`](../../defs/statements.txtpb) にある。

* クエリ：`SELECT`（`Query` RPC 専用の `CROSS TENANT [EXCLUDING FENCED] <query>`、および `Query` RPC と読み取り専用トランザクション専用の `unsettled_events()` を含む）は、テーブル、`FROM <stream>`、`unsettled_events()`、`scheduled_events()`、`dead_letters()`、`system.*` ビューを読む（このうち単一パーティションの決定論的な OCC 対応 `SELECT` は `Watch` RPC でも送れる）。仕様の正本は、[SQL のスコープ](#sql-のスコープ)、[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)、[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)、[`EXPLAIN`](#explain)、[Stream を読む](streams.ja.md#stream-を読む)、[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)、[Queue を読む](queues.ja.md#queue-を読む)、[因果リンク](consumers.ja.md#因果リンク)、[システムビュー](system-views.ja.md)である。
* テーブル DML：`INSERT` は、`ON CONFLICT` と `INSERT ... SELECT` を含む。`UPDATE`、`DELETE`、`TRUNCATE TABLE`、`SET AUTO_INCREMENT` を含む。すべて `ExecuteTx` または `Transaction` で送り、その場で件数と可視性が確定する。仕様の正本は、[`upsert`](#upsert)、[テーブル](tables.ja.md#自動採番)、[テナント](tenants.ja.md#truncate-と-purge)である。
* イベント操作（Stream / Queue / Consumer / Schedule DML）：`EMIT [ASYNC] INTO <stream|queue>`、対象を明示した `ACK / NAK / DEFER / TERM ON <consumer|queue|schedule>`、`CANCEL ON <stream|queue> { RECEIPT | NAMED }`、`INSERT INTO dead_letters(<consumer|queue>)`、`REDRIVE FROM dead_letters(<consumer|queue|schedule>)`、`DELETE FROM dead_letters(<consumer|queue|schedule>)`、`TRUNCATE STREAM`、`TRUNCATE QUEUE`、`TRIGGER SCHEDULE` を含む。仕様の正本は、[Stream](streams.ja.md)、[Queue](queues.ja.md)、[Consumer](consumers.ja.md)、[Schedule](schedules.ja.md)、[テナント](tenants.ja.md#truncate-と-purge)である。
* テナント操作（`tenant`）：`PURGE TENANT`、`FENCE TENANT`、`UNFENCE TENANT` を含む。リクエストに `tenant` を指定したデータプレーンの書き込みトランザクション（`ExecuteTx` および `Transaction`）でのみ実行でき（`tenant` 省略および `read_only = true` は `INVALID_REQUEST`）、`EXPLAIN` は付けられない（`INVALID_REQUEST`）。仕様の正本は、[テナント](tenants.ja.md#truncate-と-purge)、[`FENCE TENANT` と `UNFENCE TENANT`](tenants.ja.md#fence-tenant-と-unfence-tenant)である。
* DDL：`CREATE / DROP TYPE`（`CREATE TENANT TYPE` を含む）、`CREATE / ALTER / DROP TABLE`、`CREATE / ALTER / DROP STREAM`、`CREATE / ALTER / DROP QUEUE`、`CREATE / ALTER / DROP CONSUMER`、`CREATE / ALTER / DROP SCHEDULE` は、次の 3 層構造に従う。(1) `(...)` 内の構造要素（列、主キー・`UNIQUE`・`CHECK`・Milestone 57 の [`FOREIGN KEY ... REFERENCES`](tables.ja.md#外部キー制約foreign-key)、`ADD` / `DROP` / `RENAME` / `ALTER COLUMN`、Milestone 58 で廃止する `LINK ... [ENFORCED]`、`INDEX`）、(2) 閉じ括弧の後のスコープ・対象句（`ON <stream>`、`START AT ...`、`FOR '<issuer>'`、`TENANT KEY (<列>)`、`SHARED`）、(3) 括弧なしの `SET <列> = <式>, ...`（`CREATE` と `ALTER` の両方で使い、`system.*` の設定列と 1 対 1 に対応する。`WITH` は CTE の `WITH name AS (...)` 専用とする）。即座に完了する DDL と認証・権限の文は Meta Shard 専用の `ExecuteCatalogTx` として実行し、データプレーンの `ExecuteTx` / `Transaction` とは分離する（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。仕様の正本は、[オブジェクトと名前空間](objects.ja.md)、[型](types.ja.md#名目型)、[テーブル](tables.ja.md)、[Stream](streams.ja.md)、[Queue](queues.ja.md)、[Consumer](consumers.ja.md)、[Schedule](schedules.ja.md)、[スキーマの変更](schema-changes.ja.md)である。
* 認証・権限：仕様の正本は、[認証と権限](security.ja.md)である。
* ジョブ起動：`START JOB ALTER TABLE <テーブル> <操作>` および `START JOB [CROSS TENANT] { UPDATE ... | DELETE ... | INSERT INTO ... SELECT ... }` を含む。複数の塊に分けてバックグラウンドで進む DDL ジョブと DML ジョブを専用の単一 RPC `StartJob` で登録する（DML のジョブ起動文には `EXPLAIN` を付けられる）。仕様の正本は、[ジョブ](jobs.ja.md)および[変更できるもの](schema-changes.ja.md#変更できるもの)である。
* ジョブ制御（`job_control`）：`{ PAUSE | RESUME | KILL } JOB <式>` を含む。登録済みジョブの状態を専用の単一 RPC `ControlJob`（単一テナント DML ジョブでは `tenant` 指定、非テナントジョブでは `tenant` 省略）で操作し、`EXPLAIN` は付けられない（`INVALID_REQUEST`）。仕様の正本は、[状態と操作](jobs.ja.md#状態と操作)である。
* 運用制御（`PAUSE / RESUME QUEUE` および `KILL WATCH` を含む）：仕様の正本は、[一時停止](consumers.ja.md#一時停止)、[一時停止](queues.ja.md#一時停止)、[一時停止](schedules.ja.md#一時停止)、[Outbox の一時停止と手動破棄](streams.ja.md#outbox-の一時停止と手動破棄)、[バックグラウンドの静止と複製](operations.ja.md#バックグラウンドの静止と複製)、[`system.queries` と `KILL QUERY`](system-views.ja.md#systemqueries-と-kill-query)、[`system.watches` と `KILL WATCH`](system-views.ja.md#systemwatches-と-kill-watch)、[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)である。
* クライアントディスパッチ（トランザクション制御）：`BEGIN`（`CATALOG`、`READ ONLY`、および `FOR TENANT` を含む）、`COMMIT`、`ROLLBACK` は、`osmia sql`（および `osmia fmt`・`osmia lint`）が解釈する。サーバーの SQL 受付 RPC に送った場合は `INVALID_REQUEST` とする。単発の期限延長は `Extend` RPC で送る。仕様の正本は、[テナント](tenants.ja.md#対話型トランザクションでの指定)、[CLI](cli.ja.md#osmia-sql)、[API](api.ja.md)である。
* **`EVENT` と `TASK` で加わる文の区分（実装する各 Milestone で [`defs/statements.txtpb`](../../defs/statements.txtpb) に反映する）：**
  * クエリ：`FROM <event>` および `FROM <task>` の `SELECT`（`Watch` RPC では `FROM <event>` と、貸出列を参照しない単一区画の決定論的な `FROM <task>` に対応）。仕様の正本は、[`EVENT` を読む](events.ja.md#event-を読む)、[`TASK` — システム列](tasks.ja.md#システム列)、[物理キーの分け方と競合](tasks.ja.md#物理キーの分け方と競合)である。
  * データプレーン操作（`ExecuteTx` / `Transaction`）：`EMIT INTO <event> [ (<列>, ...) { VALUES ... | <クエリ> } ]`、`TASK` に対する `INSERT`（`ON CONFLICT` と `INSERT ... SELECT` を含む）・定義列の `UPDATE`・終結済み行の `DELETE`・`TRUNCATE EVENT`・`TRUNCATE TASK [FORCE]`・専用 3 文 `CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK`、および `TASK` を対象とする決着 `ACK` / `NAK` / `DEFER` / `TERM ON <task> <receipt>`（`<receipt>` は単独パラメータ必須）。
  * カタログ・ジョブ・運用制御：即時 DDL の `CREATE / ALTER / DROP EVENT` と `CREATE / ALTER / DROP TASK`（`ExecuteCatalogTx`）、バックグラウンド DDL / DML ジョブの `START JOB ALTER TASK <task> <操作>` および `TASK` を対象とする `START JOB [CROSS TENANT] { INSERT INTO ... SELECT ... | UPDATE ... | DELETE ... | CANCEL TASK ... | REDRIVE TASK ... | DISMISS TASK ... }`（`StartJob`）、ならびに `PAUSE / RESUME TASK <task>`（`Control`）。ワーカーの単発取得と WAL なし一括期限延長は `Pull` RPC と `Renew` RPC で送る（[`Pull`・`Consume`・`Renew`](tasks.ja.md#pullconsumerenew)）。

### 文の送り方

文の区分ごとに、送れる RPC と、テナント ID を指定したリクエストで送れるかどうかが決まっている（[gRPC サービス定義](api.ja.md#grpc-サービス定義)）。対応は [`defs/statements.txtpb`](../../defs/statements.txtpb)（`classes`）にある。

* 送れない組み合わせは、エラー（`INVALID_REQUEST`）とする。
* DDL と認証・権限の文をテナント ID を指定したトランザクションに書けない理由は、[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)にある。
* **データプレーン（`ExecuteTx` と `Transaction`）・カタログプレーン（`ExecuteCatalogTx`）・ジョブプレーン（`StartJob` / `ControlJob`）・運用制御（`Control`）の境界：** 単一データシャード（Tenant Shard または Global Shard）の 1 回の Raft コミットに閉じる同期・原子的なデータ操作（テーブル DML、Stream / Queue / Consumer / Schedule 操作、テナント操作 `PURGE TENANT`・`FENCE TENANT`・`UNFENCE TENANT`）は同じ `SqlStep` を共有する `ExecuteTx` と `Transaction` で送る。Meta Shard の 1 回のカタログコミットに閉じる即時の定義変更・認証と権限は専用の `ExecuteCatalogTx` で送る。複数の塊（別々のトランザクション）に分けて非同期に進むバックグラウンドジョブの登録（`START JOB ALTER TABLE ...` および `START JOB [CROSS TENANT] ...`）は専用の単一 RPC `StartJob` に（[登録](jobs.ja.md#登録)）、登録済みジョブの状態操作（`{ PAUSE | RESUME | KILL } JOB <式>`）は同じく任意の `tenant` を持つ専用の単一 RPC `ControlJob` に分離する（単一テナント DML ジョブでは `tenant` 指定で担当 Tenant Shard のみへ、非テナントジョブでは `tenant` 省略で Meta Shard・Global Shard のみへ転送し、Tenant Shard への不要なファンアウトを行わない。[状態と操作](jobs.ja.md#状態と操作)）。これに対し、インスタンス・クラスタ単位で複数シャードへの同期完了待ちやシャード横断の走査を伴う操作（`PAUSE / RESUME BACKGROUND`、`PAUSE / RESUME OUTBOX`、`PAUSE / RESUME CONSUMER`、`PAUSE / RESUME QUEUE`、`PAUSE / RESUME SCHEDULE`、`DROP OUTBOX`、`ALTER CLUSTER`）および Raft の外にある実行中プロセスのメモリ状態を止める操作（`KILL QUERY`、`KILL WATCH`）は、トランザクション外の運用制御の文として `tenant` を持たない `Control` RPC に分離する。
* `Control` と `ControlJob` の文は、トランザクションではない。実行した時点で効き、取り消せない。どちらも 1 つの文だけを送り、冪等キーと `dry_run` は持たない（`Control` は `tenant` も持たない）。
* **目標状態への収束とバリア再確認（収束的冪等性）：** `Control` と `ControlJob` のすべての文は、すでに対象が要求された目標の状態にあるとき（通信断やタイムアウトで応答を失った後の再送や、複数ワーカー・運用スクリプトからの重複送信を含む）もエラーにせず、**対象シャードへのカタログ適用確認・チャンク停止確認・フォーマット移行完了確認のバリアを最後まで満たしたうえで成功（`changed = false`）を返す**（矛盾する前提状態や終端状態で目標状態へ到達できない場合にのみ `INVALID_STATE` とする。文ごとの遷移条件は各正本にある）。そのため、`Control` または `ControlJob` が成功を返した時点では `changed` の真偽にかかわらず対応する停止・静止・移行の不変条件が成り立ち、`system.*` ビューの `SELECT` 権限を持たない最小権限の呼び出し側も同じ文を再送するだけで安全に収束できる。
* **やり直しの規則：** サーバーが未実行を保証して返す一時エラー（`LEADER_UNAVAILABLE`、`ISSUER_KEYS_UNAVAILABLE`、`SERVER_BUSY` 等）では公式 SDK が自動でやり直し、結果が分からないエラー（`UNKNOWN`、`DEADLINE_EXCEEDED`、および `ErrorInfo` を持たない通信切断 `UNAVAILABLE`）では `ControlResponse.count` や `changed` を上書きしないよう自動ではやり直さない（[自動やり直しと冪等性](sdk.ja.md#自動やり直しと冪等性)）。結果が分からないエラーを受けた呼び出し側は、同じ文をそのまま送り直して目標の状態へ収束させられる。

## SQL のスコープ

SQL の構文は、OLTP とアプリ内蔵の時系列集計（管理画面・顧客向けレポート・監査ログ）の実務に必要な範囲へ明確に絞る。

日常的に書く SQL とテーブル上の時系列集計は素直に書けるようにし、ペタバイト級の全社 BI のような大規模 OLAP は外部の分析基盤へ委ねる。実装を複雑にするものや、実行時間が読めないものは持たない。

| 機能 | 扱い |
| --- | --- |
| 厳格な型定義、名目型とテナント型（`CREATE [TENANT] TYPE`）、主キー、単一列ビットマップ索引（読み取り時の集合演算結合）、ユニーク制約、`CHECK` 制約、外部キー制約（`FOREIGN KEY ... REFERENCES`、Milestone 57）、生成列（`STORED`）、`Array(T)` の列への multi-valued index、自動採番、`SHARED` 共有テーブル | 採用（[型](types.ja.md#名目型)、[テーブル](tables.ja.md)、[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)、[テナント](tenants.ja.md#テナントなしのデータ)） |
| 時系列・暦関数とギャップ補完（`GROUP BY ... FILL`、`to_date`、`to_timestamp`、`parse_timestamp`、`add_months`、`date_trunc`、`time_bucket`、`date_part`、`percentile`）、条件付き集計（`FILTER (WHERE ...)`）、および決定論的スケッチ集計（`approx_count_distinct`、`approx_percentile`） | 採用（[時系列バケットの補完（`GROUP BY ... FILL`）](#時系列バケットの補完group-by--fill)、[式と関数](expressions.ja.md)） |
| 演算子、条件式、組み込み関数（`non_null` を含む）、候補キー参照関数（`@<table><key>`、Milestone 57）、インライン `Func`・パイプライン `\|>`・ラムダ `{(...) -> ...}`（Milestone 57）、集計関数、ID 生成関数、名前付きパラメータ（`$<名前>`）と静的パラメータ型推論 | 採用（[式と関数](expressions.ja.md)、[候補キー参照関数（`@<table><key>`）](expressions.ja.md#候補キー参照関数tablekey)、[`Func` 型とパイプラインとラムダ](expressions.ja.md#func-型とパイプラインとラムダ)） |
| `SELECT` の基本（`WHERE`、`ORDER BY`、`LIMIT`、`DISTINCT`、`GROUP BY` / `HAVING`）、行ローカル束縛（`FROM ... LET`、Milestone 57）、宣言的な動的句（`OPTIONAL`、`ORDER BY SWITCH`）、および `FROM unnest(...)` | 採用（[行ローカル束縛（`FROM ... LET`）](#行ローカル束縛from--let)、[オプショナルな条件と代入（`OPTIONAL`）](#オプショナルな条件と代入optional)、[動的な並べ替え（`ORDER BY SWITCH`）](#動的な並べ替えorder-by-switch)、[配列を行に展開する](expressions.ja.md#配列を行に展開する)） |
| `OFFSET` | 持たない。結果の分割読み取りは、リクエストのページングで行う（[行の順序](#行の順序)、[ページング](api.ja.md#ページング)） |
| `JOIN`（`INNER`、`LEFT`、`CROSS`、`RIGHT`、`FULL`）と、`FROM` の複数の項目 | 持たない。候補キー（`PRIMARY KEY` / `UNIQUE`）を引く関連行は [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・[`FROM ... LET`](#行ローカル束縛from--let)（Milestone 57。Milestone 58 までは旧 `LINK` も並存）でたどり、それ以外の関係はサブクエリで読む（下記）。`FROM` に 2 つの項目を書けるのは、配列の列を行に展開する `unnest` だけである（[配列を行に展開する](expressions.ja.md#配列を行に展開する)） |
| サブクエリ（`IN`、`EXISTS`、1 列および 2 列以上のスカラーサブクエリ、`ARRAY(<query>)`。相関するものを含む） | 採用。相関を外して結合に書き換えるような最適化はしない（[入れ子の結果](expressions.ja.md#入れ子の結果)）。`WHERE` のセミジョインは、結果の行を変えずに、内側の行の読み方を実行時に選ぶ（[索引の選び方](#索引の選び方)） |
| `WITH`（共通テーブル式） | 再帰しないものだけを採用。木構造は、経路を列に持つ（materialized path）などの設計で表す |
| `UNION` / `UNION ALL`、`INSERT ... SELECT`、`RETURNING`（`INSERT`、`UPDATE`、`DELETE`） | 採用 |
| upsert（`INSERT ... ON CONFLICT`）と一括書き込みの行単位エラー捕捉（`ON ROW ERROR SKIP`） | 採用（下記） |
| `EXPLAIN` | 採用（[`EXPLAIN`](#explain)） |
| ウィンドウ関数、再帰する `WITH`、`MERGE` | 持たない |
| `UPDATE ... FROM`、`DELETE ... USING` | 持たない。サブクエリまたは [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) で書く |
| `SELECT ... FOR UPDATE` / `SKIP LOCKED` | 持たない。Serializable なのでロックは要らず、ワークキューは `CREATE QUEUE` で作る |
| ビュー、トリガー、ストアドプロシージャ、カタログに保存するユーザー定義関数（`CREATE FUNCTION`）、一時テーブル、シーケンス | 持たない。トリガーの役目は `EMIT` と [`TASK`](tasks.ja.md)（および移行期の Consumer・Queue）が担い、カタログに保存する業務ロジックは置かない（1 文の中でコンパイル時にインライン展開される式専用のラムダ `{(...) -> ...}` と [`FROM ... LET`](#行ローカル束縛from--let) だけを Milestone 57 で持つ） |
| リンク（テーブル・Stream・Queue および `SHARED` 横断の既定 `LINK` と同一合意シャードのテーブル間の `LINK ... ENFORCED`）と、リンクをたどる `.` および複数項目射影 `.(...)` | Milestone 57 の間のみ並存し、**Milestone 58 で廃止**する（参照整合性は [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)、関連行の読み取りは [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) へ分離し、`Struct` 上の `.` と複数項目射影 `.(...)` はそのまま残す。[リンク](tables.ja.md#リンク)、[リンクをたどる](expressions.ja.md#リンクをたどる)） |
| 外部キー（`FOREIGN KEY`、`REFERENCES`） | **Milestone 57 で採用**（`RESTRICT` 専用。同一合意シャード内のテーブル間の参照整合性を強制し、旧 `LINK ... ENFORCED` を置き換える。[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)） |
| 塊に分けて実行する、原子的でない更新、削除、挿入 | 採用。`START JOB [CROSS TENANT] { UPDATE ... \| DELETE ... \| INSERT INTO ... SELECT ... }` を専用の `StartJob` RPC で送る（[バックグラウンドの `UPDATE` と `DELETE`](jobs.ja.md#バックグラウンドの-update-と-delete)、[バックグラウンドの `INSERT ... SELECT`](jobs.ja.md#バックグラウンドの-insert--select)） |

* **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 多くの DB は `JOIN` を持つ。OsmiaDB は持たない。
  * 候補キー（`PRIMARY KEY` または `UNIQUE` 制約）で結ばれる 1 行の参照は、[候補キー参照関数 `@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)と[`FROM ... LET`](#行ローカル束縛from--let)（Milestone 57。Milestone 58 までは旧[リンク](expressions.ja.md#リンクをたどる)も並存）でたどる。1 つの行と、それを指す行の一覧は、`ARRAY(<query>)` で読む（[入れ子の結果](expressions.ja.md#入れ子の結果)）。候補キー以外の関係は、`EXISTS`、`IN`、スカラーのサブクエリで読む。そのため、関係の形ごとに、書き方が 1 つになる（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
  * 平らな結合が親の行を子の数だけ繰り返す誤りと、`INNER` と `LEFT` の取り違え（`ON` の条件を `WHERE` に書く誤りを含む）は、書けない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * 代わりに、決まった形のない調査のクエリは長くなる。候補キー以外の関係から列を読み、合う行のない行を落とす文は、同じ条件を、スカラーのサブクエリと `EXISTS` の両方に書く。
  * `JOIN` を書いた文は、他の持たない構文と同じく、エラー（`SQL_SYNTAX`）とする（[エラー](api.ja.md#エラー)）。

## 実行規則

* 使うキーと索引は、[索引の選び方](#索引の選び方)の規則で文の字面とスキーマから静的に決まる。統計情報から結合順を探索するような、コストに基づくオプティマイザは持たない。実行計画と競合の範囲を予測できるようにするためである。
* パラメータは `$<名前>` で名前指定する（位置指定の `?` は持たず、`SQL_SYNTAX` とする）。`<名前>` は[名前の規則](limits.ja.md#名前の規則)に従う（違反は `INVALID_VALUE`）。
  * リクエストの `params`（`map<string, Value>`。[gRPC サービス定義](api.ja.md#grpc-サービス定義)）におけるキー不在は**未指定（Omitted）**、`null_value` を持つ `Value` は**明示的な `NULL`**、型付きの値を持つ `Value` は**値**を表す。種類（`Value.kind`）が未設定の空の `Value`、文の中に一度も現れないパラメータ名のキー、または必須パラメータ（下記の [`OPTIONAL`](#オプショナルな条件と代入optional) および `DEFAULT` 付きの [`ORDER BY SWITCH`](#動的な並べ替えorder-by-switch) の制御対象でないパラメータ）のキー不在は、エラー（`INVALID_REQUEST`）とする。
  * **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 標準 SQL や多くの DB は `?` や `$1` の位置指定パラメータを持つ。OsmiaDB は `$<名前>` の名前付きパラメータだけを持つ（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。位置指定は引数の順番の取り違えと型付きコード生成時の引数名欠落を招き、同じ値を文の複数箇所で参照するときも重複渡しが必要になるためである（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* `INSERT`、`INSERT ... SELECT`（`INSERT INTO dead_letters(<consumer|queue>)` を含む）、および `VALUES` を伴う `EMIT` は、対象（テーブル・`dead_letters(...)`・Stream・Queue）の後に、書き込む列の一覧を書く。一覧のない文は、エラー（`SQL_SYNTAX`）とする（全通常列が省略可能な Stream・Queue で `VALUES` ごと省略する `EMIT` を除く。[`EMIT`](streams.ja.md#emit)）。
* **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 多くの DB は、列の一覧のない `INSERT` を受け付け、値をテーブルの列の順に割り当てる。OsmiaDB は受け付けない。
  * 列の順と数に頼る文は、列を足す（[変更できるもの](schema-changes.ja.md#変更できるもの)の `ADD COLUMN`）と、失敗するか、型が合えば値を別の列へ黙って入れる。列の一覧を書いた文では、列を足した後も、値が別の列へずれない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * 値を列の順に割り当てる形がないので、生成列を飛ばすような、その形のためだけの規則も要らない。
* `INSERT ... VALUES` または `EMIT ... VALUES` の 1 つの組の値の数が、指定した列の数と違う場合は、エラー（`INVALID_REQUEST`）とする。値の数は文法では決まらず、文の形が列の数と合わないという誤りなので、パラメータの数の誤りと同じに扱う。
* 1 つの `SqlStep` には 1 つの文だけを書ける。1 つの文字列に複数の文は書けない。
* 句に書く値は式であり、型の規則に従う。文字列リテラルは、句が期待する型のリテラルとして扱う（[定数リテラルの型](types.ja.md#定数リテラルの型)）。

### 行ローカル束縛（`FROM ... LET`）

Milestone 57 で導入し、クエリの起点行集合を変えずに同一行内の値または [`Func` 式](expressions.ja.md#func-型とパイプラインとラムダ)を名前で共有する `FROM ... LET` 句を定める。

```sql
SELECT <選択リスト>
FROM <項目> [, unnest(<式>) [AS <名前>]]
[LET <名前> = <式>, ...]
[WHERE <条件>] ...
```

```text
-- ① 1 段参照・複数項目射影・非 Nullable 確定（組み込み関数は ident(...) 専用）
SELECT o.id,
       @customers<id>(o.customer_id).name                 AS customer_name,
       @customers<id>(o.customer_id).(id, name, status)   AS customer,
       non_null(@customers<id>(o.customer_id).name)       AS strict_customer_name
FROM orders AS o
WHERE o.id = $order_id;

-- ② 3 段参照（LET 共有 / パイプ連鎖 / ラムダによる NULL 短絡 Struct 構築）
SELECT o.id,
       c.name     AS customer_name,
       co.name    AS company_name,
       r.tax_rate AS tax_rate
FROM orders AS o
LET c  = @customers<id>(o.customer_id),
    co = @companies<id>(c.company_id),
    r  = @regions<code>(co.region_code)
WHERE o.id = $order_id;

SELECT o.id,
       o.customer_id
         |> @customers<id>.company_id
         |> @companies<id>.region_code
         |> @regions<code>.tax_rate AS tax_rate
FROM orders AS o
WHERE o.id = $order_id;

SELECT o.id,
       o.customer_id |> @customers<id> |> {(c) ->
         c.company_id |> @companies<id> |> {(co) ->
           STRUCT(
             c.name AS customer_name,
             co.name AS company_name,
             (co.region_code |> @regions<code>.tax_rate) AS tax_rate
           )
         }
       } AS summary
FROM orders AS o
WHERE o.id = $order_id;

-- ③ LET 関数束縛（Nullable 引数切り替え・パイプ専用呼び出し・射影合成の括り出し）
SELECT o.id,
       (o.price, o.discount) |> net_price AS total,
       o.customer_id |> find_customer.name AS customer_name
FROM orders AS o
LET net_price = {(price DECIMAL(12, 2), discount Nullable(DECIMAL(12, 2))) ->
      price - COALESCE(discount, 0)
    },
    find_customer = @customers<id>
WHERE o.id = $order_id;

-- ④ 1 対多・値呼び UUID 共有・集計結果のパイプ適用
SELECT a.id,
       uuidv7() |> {(id) -> STRUCT(id AS primary_id, id AS trace_id)} AS trace,
       ARRAY(
         SELECT non_null(t).(id, name, color)
         FROM article_tags AS at
         LET t = @tags<id>(at.tag_id)
         WHERE at.article_id = a.id AND t IS NOT NULL
         ORDER BY at.seq ASC
       ) AS tags
FROM articles AS a
WHERE a.id = $article_id;

SELECT o.customer_id,
       SUM(o.amount) |> {(total) -> total * 1.1} AS total_with_tax
FROM orders AS o
GROUP BY o.customer_id;

-- ⑤ UPDATE（更新前 SET と更新後 RETURNING の行状態スコープ分離・複合キー）
UPDATE orders AS o
SET unit_price         = (o.catalog_id, o.sku) |> @products<catalog_id, sku>.price,
    prev_assignee_name = @users<email>(o.assignee_email).name,
    assignee_email     = lower(trim($assignee_email))
WHERE o.id = $order_id
RETURNING o.id,
          o.unit_price,
          @users<email>(o.assignee_email).name AS assignee_name;
```

* **書ける場所と禁止される場所：**
  * `<query>` を書けるすべての位置（最上位の `SELECT`、サブクエリ、`WITH` の共通テーブル式、`INSERT INTO ... <query>`、[`EMIT INTO <event> <query>`](events.ja.md#emit-into-とシステム列)、`EXISTS (<query>)`、`IN (<query>)`、`ARRAY(<query>)`、`CROSS TENANT <query>`、`EXPLAIN` の対象、集合演算の各枝など）で、`FROM <項目>`（2 項目の `, unnest(...)` を伴う場合はその後ろ）の直後、`WHERE` の前に `LET <名前> = <式>, ...` を書ける。
  * 旧 `EMIT ... VALUES (...) FROM ...` には `LET` を追加しない。
  * `UPDATE`・`DELETE`・および [`TASK`](tasks.ja.md#利用者の文) の専用 3 文には文レベルの `LET` を持たない（更新前の `WHERE` / `SET` と更新後の `RETURNING` で行の状態時点が異なり誤用の温床になるためであり、式内の多段参照や局所束縛は [`|>` と `{(...) -> ...}`](expressions.ja.md#func-型とパイプラインとラムダ) で書く）。
* **名前解決・スコープ衝突規則・集計禁止：**
  * `LET` の並びでは、自分より前に宣言された `LET` 変数だけを参照できる。前方参照および循環参照は `INVALID_REQUEST` とする。
  * **`FROM ... LET` 変数の衝突禁止（`FROM` と同一の句スコープ）：** `LET` 変数名が、同じクエリブロックの `FROM` 範囲名（別名があれば別名、なければテーブル名）、先行する `LET` 変数名、または **`FROM` 対象の列名**のいずれかと一致する場合は、無修飾識別子の曖昧さを防ぐためバインド時に `INVALID_REQUEST` とする（内側の閉じた関数スコープを持つラムダ仮引数 `{(<param>, ...) -> ...}` が `FROM` 列名との一致を許容する規則との違いは [`Func` 型とパイプラインとラムダ](expressions.ja.md#func-型とパイプラインとラムダ)にある）。
  * `LET` の右辺 `<式>` の中に集計関数は書けない（`INVALID_REQUEST`）。`SELECT SUM(net) FROM orders AS o LET net = ...` のように、集計関数の引数として値 `LET` 変数を参照することはできる。
* **評価意味論（値呼び・到達時オンデマンドメモ化・`GROUP BY` 整合）：**
  * **値呼びと到達時オンデマンドキャッシュ（先行巻き上げ禁止）：** 値を束縛する `LET x = <式>` は先行評価・先行巻き上げ（Hoisting）を一切行わない。[評価の順](expressions.ja.md#評価の順)に従ってその行で最初に `x` へ到達した時点で 1 回だけ `<式>` を評価し、同一行内の後続参照でその値を共有する。`WHERE`・`AND` / `OR`・`CASE`・省略された [`OPTIONAL`](#オプショナルな条件と代入optional)・`LIMIT`・ページング打ち切りによって一度も `x` に到達しなかった行では評価せず、式の評価エラーも KV 読み取りも OCC 読取範囲の記録も一切発生しない。
  * **`GROUP BY` との整合：** `Func` 展開後の DAG において、選択リスト・`HAVING`・`ORDER BY` の集計関数の外側で参照される起点行の列がすべて `GROUP BY` キーに含まれていれば、値 `LET` 変数（およびそこから続く式）をそのまま参照でき、グループごとに 1 回評価する。`GROUP BY` のキーに書いた式（`c.region` など）は、同じ式をそのまま書ける。キーの式が内部で読む起点行の列は、キーに含まれる列に数えない（`GROUP BY c.region` があっても `c.name` は書けない）。`CROSS TENANT` クエリで `TENANT(T)` テーブルを引く `@<table><key>` では、起点の行の `TENANT KEY` 列も参照する列に数える（`GROUP BY` のキーになければ `INVALID_REQUEST`）。

#### 2 フェーズ静的解析と索引抽出

非再帰 `LET` の多段連鎖によるバインダメモリ爆発・1 行あたりの CPU 爆発・プランナ爆発を防ぐため、`Func` と `LET` を含む文の静的解析を次の 2 フェーズで行う。

1. **フェーズ 1（`Func` 適用のみの展開と上限検査）：**
   * 各 `LET` 右辺および各句内の `Func` 適用（`@<table><key>`・ラムダ・`LET` 束縛された `Func`）だけを展開し、値を束縛する `LET` 変数への参照は木として複製せず DAG 参照ノードのまま保持する（ラムダ実引数は値呼び意味論を保つ）。
   * 文全体の `Func` 展開後のべ式ノード数が **`100,000`** を超えた場合、または展開後の文の入れ子深さが **`1,000` 段**を超えた場合は、バインド時にエラー（`INVALID_VALUE`）とする（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
2. **フェーズ 2（値 `LET` の DAG メモ化と極性付き索引抽出）：**
   * 型検査、`GROUP BY` 起点列集合の算出、集計有無検査、および入れ子読み取り段数の算出は、値 `LET` を複製せず DAG メモ化（$O(|\text{DAG}|)$）で行う。
   * `WHERE` の一番外側の `AND` 項収集は訪問済み集合で重複ノードを飛ばす（たとえば `LET k1 = (a = 1), k2 = (b = 2) WHERE k1 AND k2` でも複合主キーの直接引きがそのまま効く）。
   * ビットマップ索引抽出は **`(let_id, polarity ∈ {POS, NEG})`** をキーにメモ化する（状態数最大 $2|\text{DAG}|$、計算量 $O(|\text{DAG}|)$）。`NOT` の下の負極性（`NEG`）と `IS NULL` では、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) の参照先の索引を、すべての段が `FOREIGN KEY` に対応する参照に限って使用する。不在行（`NULL`）に対する 3 値論理の誤判定を防ぎ、かつノード数上限超過による黙っての全件走査フォールバックを一切起こさない。

### オプショナルな条件と代入（`OPTIONAL`）

```sql
-- 検索条件のオプショナルな絞り込み（未指定の OPTIONAL 項は走査も競合範囲記録も行わない）
SELECT id, title, status, assignee_id
FROM tasks
WHERE project_id = $project_id
  AND OPTIONAL (status = $status)
  AND OPTIONAL (assignee_id IS NOT DISTINCT FROM $assignee_id)
  AND OPTIONAL (due_date >= $due_from AND due_date < $due_to)
ORDER BY created_at DESC;

-- PATCH 部分更新（未指定の OPTIONAL 代入項は既存の列値を保つ）
UPDATE tasks
SET OPTIONAL title       = $title,
    OPTIONAL assignee_id = $assignee_id,
    OPTIONAL due_date    = $due_date,
    updated_at           = NOW()
WHERE id = $id
RETURNING id, updated_at;
```

* クライアント側で AST を刈り取って最大 $2^N$ 通りの SQL 文字列を組み立てると、[文の統計](system-views.ja.md#文の統計)の `fingerprint` が爆発し、誤って必須の `WHERE` 条件が消えて全件更新・全件削除になる事故も防げない。そのため、省略を許す条件項と代入項だけを SQL 上で `OPTIONAL`（文脈キーワード）として宣言する。
* `OPTIONAL` を書ける場所は、次の 2 か所に限る。それ以外の場所（`OR`・`NOT`・括弧 `(...)` の内側、`OPTIONAL` の入れ子、`SELECT` の選択リスト、`FILTER (WHERE ...)`、`CHECK` 制約など）に `OPTIONAL (...)` を書いた場合は、エラー（`SQL_SYNTAX`）とする。
  1. **条件項 `OPTIONAL (<条件>)`：** `WHERE`（`SELECT`、`UPDATE`、`DELETE`、`START JOB [CROSS TENANT] UPDATE`、`START JOB [CROSS TENANT] DELETE`、`INSERT ... ON CONFLICT DO UPDATE`、`EMIT ... FROM`、`REDRIVE FROM dead_letters()`）および `HAVING`（`SELECT`）の条件全体、または最上位の `AND` の直接の項。すべての項が `OPTIONAL` であり実行時にすべて省略された場合は、その `WHERE` または `HAVING` がないものとして扱う（`OPTIONAL` を付けない項は決して省略できない）。
  2. **代入項 `OPTIONAL <列> = <式>`：** `UPDATE`、`START JOB [CROSS TENANT] UPDATE`、および `INSERT ... ON CONFLICT DO UPDATE` の `SET` 句の各代入項。
* **制御パラメータ集合と All-or-Nothing 規則：**
  * 文の中で `OPTIONAL` の外（および `DEFAULT` のない `ORDER BY SWITCH $<パラメータ>`）に現れるすべてのパラメータの集合を必須パラメータ集合 $P_{\text{req}}$ とし、$i$ 番目の `OPTIONAL` 項の中に現れるパラメータの集合を $P_i$ としたとき、その項の制御パラメータ集合を $P_i^{\text{opt}} = P_i \setminus P_{\text{req}}$ と定める。
  * $P_i^{\text{opt}}$ が空集合となる `OPTIONAL` 項（パラメータを 1 つも含まない項や、必須パラメータだけを参照する項）は、省略の契機を持たない記述誤りであるためバインド時にエラー（`INVALID_REQUEST`）とする。
  * 実行時、$P_i^{\text{opt}}$ に属するすべてのパラメータ名がリクエストの `params` に存在するときその項を**有効**とし、すべてが不在のとき**省略**とする。一部だけが存在し残りが不在の部分指定は、エラー（`INVALID_REQUEST`）とする（たとえば上の `OPTIONAL (due_date >= $due_from AND due_date < $due_to)` で `$due_from` だけを送って `$due_to` を省いた場合）。
* **省略時および `NULL` 指定時の実行意味論：**
  * 省略された `WHERE` / `HAVING` の `OPTIONAL` 項は、単一列ビットマップ索引や主キーの走査、中の式やサブクエリ（相関サブクエリや `IN (<query>)` を含む）の評価、およびトランザクションの読んだ範囲（[競合の条件](transactions.ja.md#競合の条件)）への記録を一切行わない。
  * キーが存在し値として `null_value`（`NULL`）が渡された場合は省略とはならず、有効な項として通常の SQL 規則で評価する。これにより、`<列> IS NOT DISTINCT FROM $param`（未指定なら絞り込まず、`NULL` を渡せば `<列> IS NULL` で絞る）や `SET OPTIONAL <列> = $param`（未指定なら既存値を保ち、`NULL` を渡せば列を `NULL` にクリアする）の 3 値状態が 1 本の SQL で表現できる。
  * `UPDATE ... SET` で実行時に有効な代入項が `0` 個になった場合（すべての `SET` 項が `OPTIONAL` で省略された場合）も、エラーとはせず `WHERE` の走査と読んだ範囲の記録を行い、一致した行の件数（`matched_count`）と `RETURNING` の行を返す（`changed_count` は `0` とし、行・生成列・索引・WAL への書き込みは行わず、書き込みバイト数は `0` とする。`INSERT ... ON CONFLICT DO UPDATE` で衝突時に有効な代入項が `0` 個になった場合も同様に、既存行を書き換えずに `matched_count` を `1`、`changed_count` を `0` として `RETURNING` を返す。ただし [`TASK`](tasks.ja.md#利用者の文) では、この場合も新しい依頼として受け付ける。[文の結果](#文の結果)）。ただし、バックグラウンドの `START JOB [CROSS TENANT] UPDATE ...`（[書ける文](jobs.ja.md#書ける文)）では、登録時点で有効な代入項が `0` 個のリクエストはエラー（`INVALID_REQUEST`）とする。
  * 無条件に `updated_at = NOW()` を `SET` に書いた場合は、`OPTIONAL` 代入項がすべて省略されたときや他の列値が既存値と等しいときでも、時刻が既存値と異なれば行が変更されたとみなして `changed_count` を増やし、物理的な書き込みを行う。値が変わっていないときに書き込みも `changed_count` も起こさない PATCH にする場合は、無条件の `updated_at = NOW()` を書かない。

### 時系列バケットの補完（`GROUP BY ... FILL`）

```sql
SELECT date_trunc('day', occurred_at, $tz) AS day,
       count(*) AS events,
       count(*) FILTER (WHERE status = 'ERROR') AS errors,
       coalesce(sum(amount), 0) AS revenue
FROM order_facts
WHERE occurred_at >= $start_at AND occurred_at < $end_at
GROUP BY day
FILL FROM $start_at TO $end_at STEP '1 day' TIME ZONE $tz
ORDER BY day ASC;
```

* `GROUP BY` のキーが `TIMESTAMP`（または `TIMESTAMP` を基底とする[名目型](types.ja.md#名目型)）の式 1 つだけである `SELECT` では、`GROUP BY <キー>` の直後に `FILL FROM <開始式> TO <終了式> STEP <ステップ> [TIME ZONE <tz式>]` を書ける（`GROUP BY` が 2 列以上の場合や `TIMESTAMP` 以外の型の場合は `INVALID_REQUEST`）。
* `<開始式>` と `<終了式>` はテーブルの列を参照しない `TIMESTAMP`（または `<キー>` と同じ名目型）の式とする（評価結果が `NULL`、または `<終了式> < <開始式>` の場合は `INVALID_VALUE`）。
* `GROUP BY` の `<キー>` の式自体が、`date_trunc` または `time_bucket` でなければならない（それ以外は `INVALID_REQUEST`）。`STEP` の型は `<キー>` の関数で決まる（`date_trunc` は文字列リテラル、`time_bucket` は `INTERVAL` リテラル。それ以外は `TYPE_MISMATCH`）。
  * `<キー>` が `date_trunc` の場合：`STEP` には `date_trunc` の `unit` と一致する `'1 {year|quarter|month|week|day|hour|minute|second}'`（複数形の `s` も可）の文字列リテラルを書き（書式不正は `INVALID_VALUE`、単位の不一致は `INVALID_REQUEST`）、`TIME ZONE <tz式>` を必須とする（省略は `INVALID_REQUEST`）。`<tz式>` はテーブルの列を参照しない `STRING`（または `STRING` を基底とする名目型）の式（文字列リテラルや `$<名前>` など）で、`date_trunc` の第 3 引数と同じ式でなければならず（不一致は `INVALID_REQUEST`）、評価結果が `NULL` または未知の IANA タイムゾーン名の場合は `INVALID_VALUE` とする（[時刻](expressions.ja.md#時刻)）。
  * `<キー>` が `time_bucket` の場合：`STEP` には `time_bucket` の `width` と同じ正の [`INTERVAL`](types.ja.md#interval) リテラル（文字列リテラルなどは `TYPE_MISMATCH`、0 以下は `INVALID_VALUE`、`width` との不一致は `INVALID_REQUEST`）を書き、`TIME ZONE` は指定できない（指定した場合は `INVALID_REQUEST`）。
* サーバーは `<開始式>` を `<キー>` と同じ規則（`date_trunc` では `STEP` と `TIME ZONE`、`time_bucket` では `STEP` と `origin`）でバケット開始時刻へ切り下げた位置から `<終了式>` 未満（半開区間 `[aligned_start, end)`）までの連続バケットを生成する（生成バケット数が上限を超える場合は `SIZE_LIMIT_EXCEEDED`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。入力行が 0 行のバケットでは、各集計関数を空入力値（`count`・`approx_count_distinct` は `0`、その他は `NULL`）として選択リストの式と `HAVING` を評価する。

### 行の順序

* `ORDER BY` のない文が返す行の順序は、決めない。同じ文でも、索引を足すと順序が変わることがある。主キーの順のような順序を決めると、索引を使うたびに並べ替えが要るためである。
* `ORDER BY` のキーが等しい行どうしの順序も、決めない。ページングでは、サーバーが末尾に一意なキーを補って全順序を決める（[ページング](api.ja.md#ページング)）。
* `LIMIT` は、`ORDER BY` がなくても書ける。返す行の集合は、決めない。行があるかどうかを確かめる場合や、どれでもよい N 行を読む場合に使う。
* `LIMIT` の値が負か `NULL` の場合は、エラー（`INVALID_VALUE`）とする。文の形は正しく、値が行の数として取れる範囲の外にあるためである。
* `OFFSET` は持たない。書いた文は、他の持たない構文と同じく、エラー（`SQL_SYNTAX`）とする（[エラー](api.ja.md#エラー)）。結果を分けて順に読むには、リクエストのページングを使う（[ページング](api.ja.md#ページング)）。
* **広く定着した標準との違い（[広く定着した標準に従う](../principles.ja.md#広く定着した標準に従う)）：** 多くの DB は `OFFSET` を持つ。OsmiaDB は持たない。
  * `OFFSET` は、読み飛ばす行を先頭から走査するため、ページが深くなるほど遅くなる。索引を足しても、速くならない。データが少ないテストでは見えず、データが増えた後に初めて現れ、索引では直せない性能劣化を残さない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * `WHERE` に再開位置の比較を自分で書く方法では、`NULL` の 3 値論理、`ASC` と `DESC` の混在、一意なキーの書き落としによる行の重複と欠落が起き、1 ページ目と 2 ページ目以降で文も分かれる。ページングをリクエストの項目に一本化することで、最初のページも続きのページも、同じ 1 つの文で読めるようにする（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。

### 動的な並べ替え（`ORDER BY SWITCH`）

```sql
ORDER BY SWITCH $<パラメータ> [DEFAULT '<ラベル>']
  WHEN '<ラベル>' THEN <並べ替え項目>, ...
  [WHEN '<ラベル>' THEN <並べ替え項目>, ...]
END
```

```sql
SELECT id, title, due_date, priority, created_at
FROM tasks
WHERE project_id = $project_id
ORDER BY SWITCH $sort DEFAULT 'newest'
  WHEN 'newest'   THEN created_at DESC
  WHEN 'oldest'   THEN created_at ASC
  WHEN 'due_soon' THEN due_date ASC NULLS LAST, priority DESC
END;
```

* 一覧画面で並べ替えの列や向きを切り替えるときに、SQL 文字列の分割や `CASE` 式による索引不能な並べ替えを起こさず、[ページング](api.ja.md#ページング)と静的な索引検査をそのまま効かせるための閉じたラベル分岐構文である。最上位の `SELECT`（`UNION` を伴うクエリを含む）の `ORDER BY` に書ける（サブクエリ・`WITH`・`EMIT ... FROM` の内側の `ORDER BY` に書いた場合は `INVALID_REQUEST`）。`SWITCH` は文脈キーワードである。
* 分岐（`WHEN`）の数は `1` 個以上 `64` 個以下とし（超過は `INVALID_VALUE`）、各 `'<ラベル>'` は空でない文字列リテラルで、[名前の規則](limits.ja.md#名前の規則)のオブジェクト名と同じ文字種と長さ（小文字の英字・数字・`_`、先頭は英字か `_`、63 バイト以内）に従い、互いに重複してはならない（違反は `INVALID_VALUE`、文字列リテラル以外は `SQL_SYNTAX`）。`DEFAULT '<ラベル>'` を書く場合、そのラベルはいずれかの `WHEN` に定義されていなければならない（未定義は `INVALID_REQUEST`）。未知の文字列を黙って受け入れる `ELSE` は持たない（`SQL_SYNTAX`）。
* `$<パラメータ>` の基底型は `STRING` に推論される。`DEFAULT` がない場合、`$<パラメータ>` は必須パラメータ（$P_{\text{req}}$）となり、`DEFAULT` がある場合（かつ他の必須位置に現れない場合）は `params` でキーが省略されたときに `DEFAULT` のラベルを選ぶ。実行時に渡された値が `NULL`、またはどの `WHEN` にも一致しない文字列である場合は、エラー（`INVALID_VALUE`）とする。
* [ページング](api.ja.md#ページング)における一意なキーの自動補完は、選ばれた分岐ごとに独立に行い、**その分岐の最後の並べ替え項目と同じ向き（`ASC` または `DESC`）**で末尾に補う。ある分岐がキーの順に読める読み取りになり別の分岐がヒープ並べ替えになる文も実行でき、分岐ごとの索引利用とキー順ページング可否は [`EXPLAIN`](#explain) の `sort_branch`・`key_ordered` 列および [`osmia query check`](cli.ja.md#osmia-query-check) で静的に確かめられる。

### 索引の選び方

文がテーブルを読むたびに、使うキーと索引を、文の字面・スキーマ・リクエストのテナント ID 指定の有無だけから、次の規則で決定論的に決める。統計情報やデータの偏りにはよらない。

* 範囲を狭める条件は、`WHERE` の条件の中の次の形のものである。`<式>` は、読むテーブルの列を参照しない式である。外側のクエリの列、パラメータ、リテラルを含められる。
  * 評価するたびに値が変わりうる式（`uuidv7()`、`uuidv4()`、それらを含む式）は、`<式>` に含めない。そのような式との条件は、範囲を狭めない。これらの関数は行ごとに評価し、文で一度だけの値に置き換えないので（[ID の生成](expressions.ja.md#id-の生成)）、範囲の端が 1 つに決まらないためである。
  * 等しい条件：`<列> = <式>`、`<列> IS NOT DISTINCT FROM <式>`（実行時の `<式>` の値が非 `NULL` のときは `<列> = <式>` と同じ等価範囲、`NULL` のときは `<列> IS NULL` と同じ `NULL` 範囲を読む）、`<列> IN (<式>, ...)`、`<列> IN (<query>)`、`<列> IS NULL`、スカラー列（主キー列を含む）に対する `has(<配列式>, <列>)`（`<列> IN (...)` と同じ等価範囲の和集合として読み、実行時に `<配列式>` が空配列 `[]` のときは非 `NULL` 行で `FALSE`・`NULL` 行で `UNKNOWN`、`<配列式>` が `NULL` のときは全行で `UNKNOWN` となり `NOT` の下でも補集合に反転せず走査 `0` 件とする。要素集合の作業メモリ計上は `IN` に従う）、および `Array(T)` の列への `has`、`has_any`、`has_all`（右辺の `<式>` または `<配列式>` が `NULL` のときは全行で `UNKNOWN` とする）
  * 範囲の条件：`<列>` と `<式>` の `<`、`<=`、`>`、`>=`、`BETWEEN`
  * リンクをまたぐ条件：`<リンクパス>.<列>` に対する上の等しい条件と範囲の条件（`<リンクパス>.<列>` 側と自テーブルのリンク構成列側の双方に使える主キーまたは索引があるとき）
* `<列> IN (<query>)` が範囲を狭めるのは、クエリが外側のクエリを参照せず、評価するたびに新しい値を返す関数（`uuidv7()`、`uuidv4()`）を呼ばない場合である。それ以外の `IN (<query>)` と、`NOT IN (<query>)` は、範囲を狭めない。セミジョインの `IN (<query>)` は、引き戻しで読むときだけ範囲を狭める（下のセミジョインの規則）。
  * クエリは、1 回だけ実行する。読み取りは、クエリが返す値ごとに 1 つの範囲を読む。値の集合は、文の作業メモリに数える（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
  * 読んだ範囲には、値ごとの範囲と、クエリが読んだ範囲が入る（[競合の条件](transactions.ja.md#競合の条件)）。
  * 例：`WHERE t.id IN (SELECT tt.task_id FROM task_tags AS tt WHERE tt.tag_id = $tag_id)` は、`tasks` の読み取りを該当タグを持つタスクに狭め、他の単一列ビットマップ条件ともそのまま集合演算で結合する。
* 組の `IN`（[組の `[NOT] IN`](expressions.ja.md#組の-not-in)）は、組の式がどれも読むテーブルの異なる列で、一覧の組の式がどれも `<式>` であるとき、範囲を狭める。`<query>` の組の `IN` は、`<列> IN (<query>)` と同じ条件のときに狭める。`NOT IN` は、狭めない。
  * 組の列が、主キーまたは `UNIQUE` 制約の先頭からの列（組の中の順は問わない）であれば、それらの列の等しい条件として、組ごとに 1 つのキーの範囲を読む。列ごとの値を組み合わせた範囲は読まない。例：`(a, b) IN ((1, 2), (2, 1))` は、`a = 1 AND b = 1` の範囲を読まない。
  * そうでなければ、下の 2 の結合で、組ごとに各列の単一列ビットマップ索引の `=` を積集合でつなぎ、組どうしを和集合でつなぐ。
* **セミジョイン：** `WHERE` の一番外側の `AND` の項（`OPTIONAL` の外）にある `IN (<query>)`（組の `IN` を含む。`NOT` を付けないもの）と `EXISTS (<query>)` のうち、次の条件を満たすものを、セミジョインと呼ぶ。セミジョインは、読むテーブルの行（外側の行）のキーと等しいキーを、`<query>` が読むテーブルの行（内側の行）が持つときに `TRUE` になる。
  * `IN` のキーは左辺の式（組では左辺の各式）で、内側のキーは `<query>` の選択リストの列である。`<query>` は外側のクエリを参照しない。
  * `EXISTS` のキーは、`<query>` の `WHERE` の一番外側の `AND` にある `<内側の列> = <外側の列>` の項の外側の列で、内側のキーはその内側の列である。`<query>` は、これらの項でだけ外側のクエリを参照する。
  * `IN` の `<query>` の `WHERE` の項と、`EXISTS` の `<query>` の `WHERE` の他の項は、内側のテーブルの列と定数とパラメータだけを比べる条件（比較演算子、`IS [NOT] DISTINCT FROM`、`IN (<式>, ...)`、`BETWEEN`、`IS NULL`、およびそれらの `AND`、`OR`、`NOT`）である。引き戻しはこれらの条件を内側のすべての行で評価し、遅延探索は探したキーの内側の行でだけ評価するので、評価が失敗しない条件に限る。
  * キーは、外側の 1 つのテーブルの列だけを読む。`<query>` は、文のテナントの 1 つのテーブルだけを読み、`GROUP BY`、集計関数、`UNION`、`LIMIT`、`ORDER BY SWITCH`、サブクエリ、パス、評価するたびに値が変わる式を持たない。`ORDER BY` の項目と、`EXISTS` の選択リストの式は、内側のテーブルの列、定数、パラメータだけである。2 つの読み方は、これらを異なる行で評価するか、評価しないので、失敗しうる式が、一方の読み方でだけ文を失敗させないようにするためである。内側のキーの列のどれかは、単一列ビットマップ索引を持つか、主キーまたは `UNIQUE` 制約の先頭の列である。
  * `CROSS TENANT` のクエリは、セミジョインを持たない。
* 文は、セミジョインの内側の行を、次のどちらかの読み方で読む。どちらで読んでも、結果の行は同じである。
  * **引き戻し：** 内側の行のキーを 1 回だけ読み、外側の読み取りを、そのキーの `IN` と同じ規則で狭める。`EXISTS` では、外側の列（の組）の `IN` として狭める。
  * **遅延探索：** 内側の行を先に読まない。外側の行を順に読み、条件を評価する行ごとに、その行のキーの内側の行だけを読む。`LIMIT` やページングで止めた後の行のキーは、読まない。
* 文は、セミジョインを最初に読むときに読み方を選び、文が終わるまで変えない。外側の他の条件が残す候補の行の数と、内側のキーの数を、実行時に比べて、少ない側から読む。内側のキーが候補の行より多いときは、遅延探索で読む。そうでないときに引き戻しで読むかどうかは、数えるキーの上限によるので、約束しない。
  * 理由：小さい側から読むと、読む行と、読んだ範囲が少なくなる。遅延探索の読んだ範囲は探したキーだけなので、他のキーの内側の行への書き込みと競合しない。
* `<式> = <列>` および `<式> IS NOT DISTINCT FROM <列>` も、それぞれ `<列> = <式>` および `<列> IS NOT DISTINCT FROM <式>` と同じに範囲を狭める。演算の結果は両辺の順によらないので、書き方によって読む範囲が変わらないようにするためである（リンクをまたぐ `<リンクパス>.<列> IS NOT DISTINCT FROM <式>` も、`<式>` が非 `NULL` なら等価条件、`NULL` なら `<リンクパス>.<列> IS NULL` と同じに扱う）。
* **テナントの中で定数になるリンクパス：** リンクパスの最初のリンクの構成列が、読むテーブルの `TENANT KEY` の列だけである場合（例：`TENANT KEY (workspace_id)` のテーブルの `d.workspace`、およびそこから `SHARED` テーブルへ続く `d.workspace.plan.history_for`）、そのパスの値は 1 つのテナントの中で 1 つに決まる。このパスは、テナントごとに 1 回だけ、たどる先の行を主キーで読んで値を決め、`<式>` と同じく読むテーブルの列を参照しない式として扱う。
  * パスの値が決まった結果、条件が恒偽になるテナント（例：`d.workspace.plan.history_for IS NULL` が偽になるテナント）では、そのテーブルを走査しない。
  * `<列> + <パス>` または `<列> - <パス>` と `<式>` の範囲の条件（例：`uploaded_at + workspace.plan.files_for <= NOW()`）は、`<列>` の範囲の条件に変えて、`<列>` の主キーまたは索引（例：`INDEX (uploaded_at)`）の範囲で読む。変えた後も、元の式を行ごとに評価した場合と同じ行だけを返す。範囲の端の行と、演算のオーバーフローの扱いも変わらない。
  * この規則は、テナントを指定した文と、行の TTL の期限切れの探索（[行の TTL](tables.ja.md#行の-ttl)）に働く。`CROSS TENANT <query>` でも、条件が恒偽になるテナントは走査しない。料金プランのように行の外で決まる値で絞り込む文と TTL が、テナントの行数によらずに必要な範囲だけを読めるようにするためである。
* 使うキーと索引は、次の優先順で決める。
  1. **主キーまたは `UNIQUE` 制約による直接引き（全列の等価条件）：** 一番外側の `AND` に主キーの全列、またはいずれかの `UNIQUE` 制約の全列に対する単一の `=` 条件がある場合（3 値論理の `=` は `NULL` に一致しないため、`UNIQUE` 制約の全列が `=` で一致する行は、列が `NULL` を許すかどうかによらず高々 1 行である）、またはそのテーブルの読み取り（`WHERE` の他の条件および `ORDER BY`）に単一列ビットマップ索引が一切関与せず主キー全列もしくはいずれかの `UNIQUE` 制約全列に対する等しい条件（`=`、`IN`）がある場合は、そのキーだけで直接読む（ビットマップ索引は使わない）。複数の候補がある場合は主キーを優先し、`UNIQUE` 制約どうしでは名前が UTF-8 バイト順で最も前のものを選ぶ。
  2. **単一列ビットマップ索引、主キー範囲（`BitmapPK`）、`UNIQUE` 制約範囲（`BitmapUnique`）の結合：** 1 に当たらない場合、`WHERE` の条件式（`AND`、`OR`、`NOT` でつながった絞り込み条件）に現れる次の条件をすべて `row_id` のビットマップに対する集合演算（`AND` は積集合、`OR` は和集合、`NOT` は 3 値論理の補集合）で結合して候補の `row_id` を絞る。`OR` の一方の枝に索引のない条件がある場合は、その `OR` 全体は索引で絞らず残余条件として評価する。
     * 単一列ビットマップ索引（`INDEX (<列>)`）を持つ列への条件。
     * **主キーへの条件（`BitmapPK`）：** テーブルがビットマップ索引を持つとき、主キーへの `=`、`IN (<式>, ...)`、`IN (<query>)`、範囲条件、および**複合主キーの前方一致条件**も、重複した単一列索引なしにそのまま `row_id` ビットマップとして他のビットマップ条件と結合する。
     * **`UNIQUE` 制約への条件（`BitmapUnique`）：** テーブルがビットマップ索引を持つとき、`UNIQUE` 制約の列への `=`、`IN (<式>, ...)`、`IN (<query>)`、範囲条件、`IS NULL`、`IS NOT DISTINCT FROM`、および**複合 `UNIQUE` 制約の前方一致条件**も、`row_id` ビットマップとして他のビットマップ条件と結合する。ただし、狭める列が `BitmapPK` で狭められる列である場合と、狭める列が 1 列でその列に単一列索引（`INDEX (<列>)`）がある場合は、`BitmapPK` またはその単一列索引を使う。1 つの条件を複数の `UNIQUE` 制約で狭められる場合は、狭める先頭からの列が最も長いもの、同じ長さなら名前が UTF-8 バイト順で最も前のものを使う。
     * **リンクをまたぐ条件：** 一番外側の `AND` に書いたリンク先の条件（`t.<リンク>.<列>`、多段リンクを含む）は、自テーブル側の絞り込みや `LIMIT`・ページングによって読む行が少なければ、リンク先に条件に合う行が多いことだけを理由に書き込みトランザクションが読取記録の上限（`TX_TOO_LARGE`）で失敗しない。
       * `OR` の中など一番外側の `AND` の外に書いたリンク条件では、リンク先に一致する行が多いと `TX_TOO_LARGE` になりうる（必要に応じて文を分ける）。
       * `<リンクパス>.<列> IS NULL`（`<式> = NULL` 時の `IS NOT DISTINCT FROM` を含む）と `NOT (<条件>)` をリンク先の索引で絞れるのは、強制リンク（`LINK ... ENFORCED`）の段だけからなるパスに限る（非強制 `LINK` ではリンク切れの行が `NULL` になるため、`TX-5` を守るために自テーブル側から評価する）。
     * **`ORDER BY` の索引利用：** `ORDER BY` が、単一列ビットマップ索引を持つスカラー列 1 つ以上（項目ごとに `ASC` または `DESC`、`NULLS FIRST` または `NULLS LAST` を任意に指定でき、その後に主キーの残りの列をすべて同じ向きで続けてもよい）、主キーの前方一致（1 列以上がすべて同じ向き `ASC` または `DESC`）、**`UNIQUE` 制約の全列**（制約の列の順にすべて同じ向きで、後ろにその制約または主キーの列を続けてもよい。ただし、どの列も `Nullable` でないか、一番外側の `AND` の項で `OPTIONAL` の外にある等しい条件 `=`・範囲の条件・`IS NOT NULL` が、その列が `NULL` の行を除く場合に限る）、または **1 段の強制リンク（`LINK ... ENFORCED`）先**の単一列索引／主キー先頭列 1 つ（`ORDER BY s.<強制リンク>.<列> [ASC | DESC] [NULLS FIRST | NULLS LAST]`）である場合、その索引の順で候補を並べ替える（`key_ordered = TRUE`。索引を持つ列が 2 つ以上なら、先の項目の索引の値が等しい候補どうしを次の項目の索引の値で順に並べ、すべて等しい候補どうしは主キーで並べる。既定の非強制 `LINK` ではリンク切れ行が参照先索引に存在しないため参照先索引順走査は使わず、子側走査＋前方メモ化参照の `key_ordered = FALSE` とする）。複数に当たる場合は、単一列ビットマップ索引、主キー、`UNIQUE` 制約の順に優先し、`UNIQUE` 制約どうしでは名前が UTF-8 バイト順で最も前のものを使う。`UNIQUE` 制約の順で読む行は、その列の値の組がどれも異なるので、後ろの列によらず `ORDER BY` の順に並ぶ。`NULL` の行どうしは値が等しく並ばないので、`NULL` を持ちうる列の制約では、どの実行でも `NULL` の行が残らない場合に限る。`OPTIONAL(...)` の中の条件と `ORDER BY SWITCH` の分岐は、実行ごとに省略や選択が変わり、実行計画は文の字面から静的に決まるので、この判断に数えない。`ORDER BY s.<強制リンク>.<列>` では、同じ親または同じ値を持つ行どうし、および `NULL` 群（リンク未設定の行と参照先列が `NULL` の行は 1 つの `NULL` 群にまとまる）を自テーブル `S` の主キー順（`ORDER BY` の指定と同じ `ASC` または `DESC` の向き）でタイブレークする。
  3. **主キー・`UNIQUE` 制約の前方一致または全件走査：** 2 で使えるビットマップ索引が 1 つもない場合、一番外側の `AND` の等しい条件と範囲の条件で先頭列から最も長く一致する主キーまたは `UNIQUE` 制約（同じ長さなら主キー、次いで名前がバイト順で前の `UNIQUE` 制約）を走査する。いずれも一致しなければ主キーで全件を走査する（ただし `ORDER BY` が 2 の索引順で読める場合はその順で読む）。
* 選んだキーまたは `ORDER BY` 用の索引の順に沿って走査し、条件に合う行が、主キーを補った `ORDER BY` の順か、その逆順に 1 回ずつ現れる読み取りを、キーの順に読める読み取りと呼ぶ。[ページング](api.ja.md#ページング)は、この読み取りを途中で打ち切り、続きから読める。
* `ORDER BY` と `DISTINCT` が使わない選択リストのリンクパス（`x.(...)` を含む）および相関サブクエリ（スカラーサブクエリ・`ARRAY(<query>)`）は、`LIMIT` またはページングの 1 ページ分の出力行が確定した後に、対象キーの昇順でまとめて前方マルチシークして評価する（[評価の順](expressions.ja.md#評価の順)）。
* 選ぶキーと索引の候補（および `EXPLAIN` の出力）は、文の字面とスキーマと、リクエストがテナント ID を指定しているかどうかだけで静的に決まる。パラメータの値、行の数、実行時のビットマップ濃度の大小には、よらない。セミジョインでは引き戻しと遅延探索の両方の読み方の読み取りを、実行時に複数の幅を選びうるときはその各幅の読み取りを、すべて候補として返す。[`OPTIONAL`](#オプショナルな条件と代入optional) を持つ文では各 `OPTIONAL` 項が使う索引が `optional = TRUE` として静的に列挙され（実行時に省略された項の走査と読んだ範囲への記録だけをスキップし、残った有効な項の走査計画は変えない）、[`ORDER BY SWITCH`](#動的な並べ替えorder-by-switch) を持つ文では共通の `WHERE` 読み取りに加えて分岐ごとの並べ替え索引が `sort_branch` ごとに静的に定まる（[競合の条件](transactions.ja.md#競合の条件)）。
  * `CROSS TENANT <query>` で `FROM` が `TENANT KEY` を宣言したテーブルを読むときは、各 Tenant Shard 内でテナントごとにキーがまとまっているため、単一テナントの索引範囲には狭めず主キー（`WHERE` に `TENANT KEY` 列の絞り込みがあればそのテナント範囲）で読む。パスの読み取りはこれに当たらず、パスが始まる行のテナント（またはローカル `RefKV` の `SHARED` テーブル）の中で 1 つのキーを読む（[リンクとテナント](tenants.ja.md#リンクとテナント)）。`EXPLAIN CROSS TENANT <query>` がこの読み方を示す。
* 索引やユニーク制約を作ったり消したりすると、すでにある文が使うキーや索引が変わることがある。文が返す行の集合は、変わらない（[索引](tables.ja.md#索引)）。行の順序は、変わることがある（[行の順序](#行の順序)）。

* **候補キー参照 [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・`FOREIGN KEY`・決定論的 CSE と行状態スコープ境界（Milestone 57）：**
  * **射影プッシュダウン：** 後続の `.col`・`.(...)`・`IS [NOT] NULL`・ラムダ内参照から必要な列集合を静的に集め、ストレージからはその列だけを復号する（`IS [NOT] NULL` やキー列のみの参照では行本体や `16 KiB` 超の大値セルを読まない）。
  * **選択リストの一括前方マルチシーク：** `ORDER BY` と `DISTINCT` が使わない選択リストの `@<table><key>` は、`LIMIT` またはページングの 1 ページ分の出力行が確定した後に、キャッシュ未ヒットの行について対象キー昇順の前方マルチシークで一括取得する。
  * **`WHERE` の関係横断絞り込みとテナント内定数巻き上げ：** 一番外側の `AND`（正極性 `POS`）の `@<table><key>(...).col = ...`（および範囲条件）は上のリンクをまたぐ条件と同じく自テーブル側と参照先側の双方に使える主キー／`UNIQUE`／単一列索引があるとき双方向適応ビットマップで絞り込み、片方の側にだけ索引がある場合は、外側を走査して参照先を主キーで 1 点引きする（`IS NULL` および `NOT` 下の負極性 `NEG` で参照先の索引へ引き戻すのは、すべての段が [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key) に対応する参照に限る。`FOREIGN KEY` のない段では、親の行がない子の行が参照先の索引では求まらないため、自テーブル側から評価する）。また、引数が自テーブルの `TENANT KEY` 列のみからなる `@<table><key>`（およびそこから `SHARED` テーブルへ続く式）はクエリと [`SET ttl`](tables.ja.md#宣言の規則) の双方でテナントごとに 1 回だけ評価して定数へ巻き上げ、`<列> ± <定数式>` の範囲索引変換に使う。
  * **`ORDER BY` の `key_ordered`：** `@<table><key>` の返り値型が常に `Nullable(Struct(...))` であることとは直交して、**1 段の主キー [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)**（構成列に `Nullable` 列を含む場合も含む）に対応する `@<親><<主キー>>(s.<構成列>, ...).<列>` であり、かつ参照先 `<親>` の `<列>` に単一列 `INDEX`（または主キー先頭列）がある場合は、上の 1 段強制リンクと同じく参照先索引順走査（`key_ordered = TRUE`、同値および `NULL` 群は自テーブル主キー順タイブレーク）を使う。それ以外（`FOREIGN KEY` のない参照、2 段以上、`UNIQUE` 制約参照）は子側走査＋有界ヒープ並べ替え（`key_ordered = FALSE`）とする。
  * **同一行状態スコープ内の決定論的 CSE と更新前後のスコープ分離：**
    * 同一行状態スコープ内では、値 `LET` 経由の共有、または同一の型付き正規化引数式を持つ決定論的なインライン `@<table><key>(args)` 呼び出しを 1 読み取りに集約し、到達時オンデマンドキャッシュを共有する。ただし **`uuidv7()` または `uuidv4()` を直接引数に含むインライン呼び出しは集約しない**（値 `LET` で一度束縛した場合のみ共有する。トランザクション内で定数の `NOW()` は決定論的式として集約する）。
    * **`UPDATE`・`INSERT ... ON CONFLICT DO UPDATE`・および [`TASK`](tasks.ja.md#利用者の文) の `CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK` における前後スコープ分離：** 変更前の行を見る句（`WHERE`・`SET`・`ORDER BY`）と変更後の行を見る `RETURNING` は**異なる行状態スコープ**とし、両者をまたぐメモ化キャッシュ共有も `EXPLAIN` 行の統合も一切行わない。`RETURNING` の `@<table><key>` は、その文の書き込みをすべて適用した後のテーブルを読む。`ON CONFLICT` のない `INSERT` と `DELETE` でも同じで、書き込みの前に読んだ値を使い回さない。

## `EXPLAIN`

```sql
EXPLAIN <文>;
```

```sql
EXPLAIN SELECT * FROM invoices WHERE status = $status ORDER BY id DESC;
EXPLAIN UPDATE orders SET customer_name = $customer_name WHERE customer_id = $customer_id;
```

`EXPLAIN` は、文がテーブル・Stream・Queue・Consumer をどう読むかを返す。使うキー・走査範囲と、トランザクション内で実行できる文における競合判定の範囲が分かる（[競合の条件](transactions.ja.md#競合の条件)）。

* [`defs/statements.txtpb`](../../defs/statements.txtpb) で `explain: true` の区分の文（クエリ、テーブル DML、イベント操作、および DML のジョブ起動文に対する `EXPLAIN START JOB [CROSS TENANT] ...`）に付けられる。それ以外の区分の文（DDL や `START JOB ALTER TABLE ...` など）には、付けられない。
* 文は、実行しない。そのため、どの文に付けても、クエリとして扱う。`Query` でも送れる（[文の送り方](#文の送り方)。ただし `CROSS TENANT [EXCLUDING FENCED] <query>` と `START JOB CROSS TENANT` の `EXPLAIN` は `Query` RPC でのみ、単一パーティションの `unsettled_events()`・`system.auto_increments` を含む `SELECT` の `EXPLAIN` は `Query` RPC および `read_only = true` の読み取り専用トランザクションでのみ実行でき、それ以外のトランザクションでは `INVALID_REQUEST` とする）。
* パラメータは、元の文と同じように渡す。必要な権限は、元の文と同じである。
* 文が読むテーブル・Stream・Queue・Consumer ごとに、使用するキー（`PRIMARY_KEY`、`UNIQUE`、またはイベント系の走査キー）および単一列索引（絞り込み用の各索引および `ORDER BY` 用の索引）ごとに 1 行を返す。1 つのキーでも、実行時に選びうる幅や別のリンク読み取りがある場合は、それぞれに 1 行を返す。行は、対象が文に現れる順に並ぶ。1 つの読み取りで `PRIMARY_KEY`、`UNIQUE` 制約（`'UNIQUE'`）、単一列索引（`'INDEX'`）のうち 2 つ以上を併せて使う場合は、`PRIMARY_KEY` の行を先に置き、次に `'UNIQUE'` の行を `key_name`（制約名）の UTF-8 バイト順に、その後に `'INDEX'` の行を `key_name`（列名）の UTF-8 バイト順に並べ、同じキーの行どうしは `range_columns` が短い順に並べる。サブクエリと `WITH` が読む対象も、含める。
* **行にする読み取り（走査パスと `TX_CONFLICT` 項目の対応）：** 行にするのは、ストレージのキー範囲を走査するすべての読み取りである。`object_type` は常に `UPPER_SNAKE_CASE` のカタログオブジェクト種別（`'TABLE'`、実装する各 Milestone 以降の `'EVENT'`・`'TASK'`、ならびに `'STREAM'`、`'QUEUE'`、`'CONSUMER'`、または `'SCHEDULE'`）だけを返し、走査する索引や副空間の違いは `key_type` で直交して表す。すなわち、テーブル（`object_type = 'TABLE'`、`key_type` は `'PRIMARY_KEY'`・`'UNIQUE'`・`'INDEX'`）、[`FROM <event>`](events.ja.md#event-を読む)（`object_type = 'EVENT'`、`key_type = 'EVENT_SEQ'`）、[`FROM <task>`](tasks.ja.md#物理キーの分け方と競合)（`object_type = 'TASK'`、`key_type` は `'PRIMARY_KEY'`・`'UNIQUE'`・`'INDEX'` および未終結行索引）、`FROM <stream>`（`object_type = 'STREAM'`、`key_type = 'EVENT_SEQ'`）、`scheduled_events(<stream|queue>)`（`object_type` は `'STREAM'` または `'QUEUE'`、`key_type = 'VISIBLE_AT'`）、`dead_letters(<consumer|queue|schedule>)`（`object_type` は `'CONSUMER'`、`'QUEUE'`、または `'SCHEDULE'`、`key_type = 'DEAD_LETTERED_AT'`。`REDRIVE FROM dead_letters()` と `DELETE FROM dead_letters()` の読み取りを含む）、ならびに `Query` RPC および読み取り専用トランザクション専用の `unsettled_events(<consumer|queue|schedule>)`（`object_type` は `'CONSUMER'`、`'QUEUE'`、または `'SCHEDULE'`、`key_type` は `'ORDERING_KEY'`・`'DELIVERY_STATE'`・`'EVENT_SEQ'` のいずれか。[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)）である（トランザクション内で実行できる読み取りの行は、[競合の条件](transactions.ja.md#競合の条件)および[エラー](api.ja.md#エラー)の `TX_CONFLICT` メタデータと 1 対 1 で一致する。実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に反映し、`key_type` から `'TIME_INDEX'` を除く）。行にしないのは、`system.*` システムビューと `unnest` だけである。
* 走査しない点検査のうち、`INSERT` がキー不在を読んだとみなす読み取りや `NAMED` イベントの名前の点読み取りは行にしない（[エラー](api.ja.md#エラー)）。
* パス（[リンクをたどる](expressions.ja.md#リンクをたどる)）は、行を読むリンク段（例：`t.<リンク>`）ごとに、その段の対象テーブルで使うキーおよび単一列索引の行（同じ段で非主キー列の取得と `WHERE` / `ORDER BY` の単一列索引を併せて使う場合は、上の規則どおり `PRIMARY_KEY` の後に `key_name` 順の `'INDEX'`）を返す。ユニーク制約を指すリンクの段は、パスとして行を読むとき、`PRIMARY_KEY` に代えて、その制約の `'UNIQUE'` の行を返す。リンクをまたぐ `WHERE` や `ORDER BY` がその段を使うときは、`PRIMARY_KEY` の行と `'UNIQUE'` の行（および `'INDEX'` の行）を上の規則の順に返す。強制リンク（`LINK ... ENFORCED`）で参照先のキー（主キー、またはリンクが指すユニーク制約）の列だけをたどる段（`t.project.id` や `t.project.(id)`）は対象テーブルを読まないため行を返さないが、既定の非強制 `LINK`（`ENFORCED` なし）では参照先のキーの列だけへたどる段も、対象テーブルにそのキーの行があるかを確認するため、そのキーの行（`PRIMARY_KEY`、またはユニーク制約の `'UNIQUE'`）を返す。パスの行は、パスが始まる読み取りの行のすぐ後に置き、1 つの読み取りから始まる異なるリンク段は文に初めて現れる順に並べる。なお、リンクをまたぐ `WHERE` や `ORDER BY` がある場合、起点側の読み取り（`path = 't'`）にもそのリンクが使うキー（主キー前方一致なら `PRIMARY_KEY`、そうでなければ各構成列の `'INDEX'`。ただし単一列の主キー列を含む場合はその列に `PRIMARY_KEY`）が含まれる。
* 強制リンクの検査の読み取り（[リンクの検査](tables.ja.md#リンクの検査)）も、走査しなくても、行にする。検査の行は、他のすべての行の後に置く。親の `DELETE`、およびリンクが指すユニーク制約の列を書く `UPDATE` と `ON CONFLICT DO UPDATE` で子のテーブルの強制リンクを検査するときは、そのリンクが主キー前方一致なら `PRIMARY_KEY`（`range_columns` はリンクの構成列）の 1 行を、そうでなければ各構成列の `'INDEX'`（`range_columns` はその列。単一列の主キー列を含む場合はその列のみ `PRIMARY_KEY`）を `key_name` 順に返す。検査の読み取りも、競合の判定に入るためである（既定の非強制 `LINK` は検査を行わないため検査の行を返さない）。
* 行にする読み取りがない文では、0 行を返す。
* 結果の列の一覧は [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb)（`EXPLAIN`）にある。

* テーブルでは、`range_columns` は、使うキーの列を、先頭から並べたものである。条件によって範囲を狭めている列までを含む。使うキーとは、`key_type` と `key_name` が示すキーである（単一列索引の `key_type` は `'INDEX'`、`key_name` は列名とし、`ORDER BY` の並べ替えだけに使う索引では `range_columns` を空とする）。
* Stream・Queue・Consumer・Schedule の読み取りでは、`range_columns` は条件によって範囲を狭めている列（`FROM <stream>` では `_seq`・`_emitted_at`、`unsettled_events()` では選ばれた走査パスに応じた `_ordering_key`・`_state`・`_due_at`・`_seq`、`scheduled_events()` では `_visible_at`・`_seq`・`_name`・`_event_id`、`dead_letters()` では `_dead_lettered_at`・`_event_id`・`_ordering_key`、および `CROSS TENANT` での `TENANT KEY` オブジェクトでは `TENANT KEY` の列）である（[Stream を読む](streams.ja.md#stream-を読む)、[未決着イベントを読む](consumers.ja.md#未決着イベントを読む)、[Queue を読む](queues.ja.md#queue-を読む)）。
* トランザクションのテナント ID による絞り込みは、`range_columns` に含めない。その絞り込みは、常に働く（[競合の条件](transactions.ja.md#競合の条件)）。
* `path` は、同じテーブルを 2 回読む文で、どの行がどの読み取りかを示す。
* `optional`（`BOOL`）、`read_scope`（`STRING`）、`sort_branch`（`Nullable(STRING)`）、および `key_ordered`（`Nullable(BOOL)`）は、動的 SQL とページングの静的検査のために次の値を返す（実装する Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) に加える）。
  * `optional` は、その読み取りが `WHERE` の [`OPTIONAL (<条件>)`](#オプショナルな条件と代入optional) 項だけに由来し、実行時のパラメータ省略によって走査と競合範囲記録がスキップされうるとき `TRUE`、常時実行される読み取り（同じ索引が必須条件でも使われる場合を含む）では `FALSE` とする（`EXPLAIN` 自体はパラメータ省略の有無にかかわらずすべての `OPTIONAL` 項の行を常に出力する）。
  * `read_scope` は、その読み取りがキーのどこまでを覆いうるかを返す。条件が `range_columns` で範囲を狭めるなら `'RANGE'`、狭めないなら、行数によらずキー全体を覆いうるとき `'FULL'`、実行時の行数によってキー全体を覆うかどうかが変わるとき `'ADAPTIVE'`、文の残りが選んだ行のエントリだけを読むとき `'CANDIDATES'` とする。`'RANGE'` や `'FULL'` の読み取りでも、`AND` の早期終了、`OPTIONAL` 項の省略、`LIMIT` やページングの終了によって、実際に読む範囲は狭くなりうる。
  * `sort_branch` は、[`ORDER BY SWITCH`](#動的な並べ替えorder-by-switch) を持つ最上位 `SELECT` において、`WHEN` の記述順に各分岐につき必ず出力する最上位の並べ替え・走査行（その分岐固有の並べ替え索引を使う場合は、その分岐の `ORDER BY` の項目の順にその各索引の行、並べ替え索引を使わない場合はその分岐の最上位ベース走査行）にその分岐のラベル文字列を入れ、全分岐に共通の `WHERE` 絞り込み索引の行・`ORDER BY SWITCH` を持たない文・パス・サブクエリ・リンク検査の行では `NULL` とする。分岐の並べ替え索引が共通の `WHERE` でも範囲を狭める場合、その索引は、分岐の行に加えて、共通の `WHERE` 絞り込み行として `sort_branch = NULL`・`key_ordered = NULL` の行にも 1 回現れる。
  * `key_ordered` は、`EXPLAIN <SELECT>` を `page_size > 0`（[ページング](api.ja.md#ページング)）で実行したとき、最上位の読み取り（`ORDER BY SWITCH` では各 `sort_branch` の行）がキーの順に読める読み取り（1 ページ `64 MiB` で打ち切り可能）であれば `TRUE`、一致行をすべて読むヒープページングであれば `FALSE` とする。同じキーに 2 つの幅があるときは、`sort_branch` と `key_ordered` は短い方の行に付け、もう一方の行では `NULL` とする。`page_size = 0` のとき、`SELECT` 以外の文の `EXPLAIN`、共通 `WHERE` 絞り込み行、およびパス・サブクエリ・リンク検査の行では `NULL` とする。

* **`@<table><key>`・`LET`・`FOREIGN KEY` における `EXPLAIN` 計上と正規 `path`（Milestone 57）：**
  * **常時 1 行・1 段の計上：** [`@<table><key>(...)`](expressions.ja.md#候補キー参照関数tablekey) は [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key) の有無によらず常に対象キーの存在を読むため、`.id` のようなキー列のみの参照を含め常に文の入れ子を 1 段消費して `EXPLAIN` に 1 行（主キー参照は `'PRIMARY_KEY'`、`UNIQUE` 参照は `'UNIQUE'`）を出力する。関係横断の `WHERE` / `ORDER BY` が参照先の単一列索引を使うときは、その `'INDEX'` の行も同じ `path` で、上の規則の順に加える（旧 `LINK ... ENFORCED` のキー列ショートカットは `@<table><key>` には設けない）。`FOREIGN KEY` の書き込み・削除検査に伴う読み取り行は、上の強制リンク検査と同じく全走査・参照行の末尾に `path = NULL`（[`TX_CONFLICT`](api.ja.md#エラー) では `path` 省略）で出力する。子の行を書く `INSERT`・`UPDATE`・`DO UPDATE` の親存在検査の行は、`object_name` が親テーブル、`key_type` が参照先キーの `'PRIMARY_KEY'` または `'UNIQUE'`、`path` が `NULL` である（実行時に `row_id_map` を記録する場合も同じ）。
  * **集約と `path`・`optional` 決定の順序：**
    1. リテラルマスクや切り詰めを行う**前**の**型付き正規化式**によって、同一行状態スコープ内の読み取りを集約する（たとえば `@users<email>('alice@example.com')` と `@users<email>('bob@example.com')` は別々の 2 行になり、`UPDATE` / `DO UPDATE` / `CANCEL TASK` / `REDRIVE TASK` / `DISMISS TASK` の変更前句と `RETURNING` は別スコープのため統合しない）。
    2. 同一行状態スコープ内で値 `LET` 束縛とインライン呼び出しが同じ読み取りを指す場合は 1 行に集約し、`path` には先に宣言された **`<LET 変数名>`** を採用する。
    3. 集約されたすべての出現箇所が `WHERE` または `HAVING` の [`OPTIONAL`](#オプショナルな条件と代入optional) 項の内側にあるときのみ `EXPLAIN.optional = TRUE` とし、1 か所でも必須位置に現れる場合は `FALSE` とする。
  * **`EXPLAIN.path`（＝[`TX_CONFLICT.metadata.path`](api.ja.md#エラー)）の単一共通フォーマット：**
    * 値 `LET` 束縛に集約された読み取り：`<LET 変数名>`（例：`'manager'`）。使うのは、`Func` 展開後の右辺が 1 つの `@<table><key>(...)` とその射影（`non_null(...)` で包む形を含む）だけである束縛の、外側の読み取りに限る。それ以外の読み取り（引数の中の呼び出しや、`COALESCE` などの式の中の呼び出し）は、インライン読み取りと同じ形で書く。
    * インライン読み取り：`Func`・`|>` 展開後の正規の関数呼び出し形 1 本に統一する（パイプライン専用の別表記は持たない）。複合キーの `<<k1>, ...>` は対象の `PRIMARY KEY` または `UNIQUE` 制約の宣言順に並べ、引数の式も同じ順に入れ替える。引数の中の範囲名付きの列参照（`o.customer_id`）は範囲名を残し、値 `LET` 変数への参照は展開せず `<LET 変数名>` のまま書く。スキーマ名は対象テーブルが `public` スキーマなら省略して `@<table><...>`、`public` 以外なら `@<schema>.<table><...>` の単一正規形に固定し、空白とキーワードの大文字・小文字を正規化し、[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)（EL-1）に従ってすべての定数リテラルを `?` にマスク（名前付きパラメータ `$<名前>` はそのまま保持）したうえで、末尾の `'...'` を含めて **`512` バイト以内**の UTF-8 文字境界で切り詰める（`EXPLAIN.path` と `TX_CONFLICT.metadata.path` は単一の共通関数で生成し、エラー 1 件 `2 KiB` の上限を守る。例：`'@users<id>(o.created_by)'`、`'@users<id>(o.updated_by)'`、`'@customers<id>($id)'`、`'@products<catalog_id, sku>(o.catalog_id, c.sku)'`、`'@companies<id>(@customers<id>(o.customer_id).company_id)'`、`'@users<email>(?)'`）。

```sql
EXPLAIN SELECT e.name,
               e.manager.name AS manager_name,
               ARRAY(SELECT r.name FROM employees AS r WHERE r.manager_id = e.id) AS reports
        FROM employees AS e
        WHERE e.id = $id;
```

| `object_name` | `key_type` | `key_name` | `range_columns` | `path` | `read_scope` |
| --- | --- | --- | --- | --- | --- |
| `employees` | `INDEX` | `manager_id` | `[manager_id]` | `r` | `RANGE` |
| `employees` | `PRIMARY_KEY` | `NULL` | `[id]` | `e` | `RANGE` |
| `employees` | `PRIMARY_KEY` | `NULL` | `[id]` | `e.manager` | `RANGE` |

* 例のテーブルは、[リンク](tables.ja.md#リンク)にある。表は、結果の列の一部である。

## 文の結果

* 各文は、結果として件数（`matched_count` と `changed_count` の組、または `Control` RPC の `count`）を返し、行を返す文は行も返す。
* トランザクションの各ステップ（`SqlStep`）では、既存行やイベントに一致・選択した件数を `StepResult.matched_count`、永続状態が実際に変わった件数を `StepResult.changed_count` で返し、行を `rows` で返す。各軸を持たない文では、該当しない軸はワイヤ上 `0` になる（`matched_count` と `changed_count` のどちらを持つか、および行を持つかの文ごとの定義は [`defs/statements.txtpb`](../../defs/statements.txtpb) にある）。`Query` RPC は、行だけを返す。`StartJob` RPC は件数も行も持たず、`StartJobResponse.job_id`（`UUID` の標準形式文字列）と `replayed`（`bool`）を返す（[登録](jobs.ja.md#登録)）。`ControlJob` RPC は件数も行も持たず、操作完了時点のジョブ状態 `ControlJobResponse.state`（[`system.jobs`](system-views.ja.md#systemjobs) の `state` と同じ文字列）と、その呼び出しで実際に状態が遷移したかどうかを表す `changed`（`bool`）を返す（[状態と操作](jobs.ja.md#状態と操作)）。`Control` RPC は行を返さず、`ControlResponse.count`（[`DROP OUTBOX`](streams.ja.md#outbox-の一時停止と手動破棄) は破棄したイベント件数、それ以外の運用制御の文は `0`）と `changed`（`DROP OUTBOX` では `count >= 1` のとき `true`・`0` 件のとき `false`、それ以外の運用制御の文ではその呼び出しで実際に状態が変化したとき `true`・すでに目標の状態にあったとき `false`）を返す（実装する Milestone で [`proto/osmia/v1/database_service.proto`](../../proto/osmia/v1/database_service.proto) に反映する）。

* `INSERT` の `DO NOTHING` と `DO UPDATE` は[upsert](#upsert)に、`INSERT`（テーブルおよび [`dead_letters()`](consumers.ja.md#直接投入)）と [`EMIT`](streams.ja.md#emit) の `ON ROW ERROR SKIP` は[行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）](#行単位エラーの捕捉とスキップon-row-error-skip)にある。`DO NOTHING`・`DO UPDATE ... WHERE` 不一致・`EMIT` の `ON CONFLICT IGNORE`・および `ON ROW ERROR SKIP` によってスキップされた入力行やイベントは、`matched_count`、`changed_count`、`RETURNING` の `rows` のいずれにも含めない。
* **入力位置に対応する `RETURNING` の行番号（`StepResult.returned_row_indices`）：** 入力要素の `0..N-1` と 1 対 1 に対応する形（**Row-Indexed**。[行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）](#行単位エラーの捕捉とスキップon-row-error-skip)）の `INSERT`（テーブルおよび `dead_letters()`）または `EMIT` に `RETURNING` を付けた場合は、`ON ROW ERROR SKIP` の有無にかかわらず `StepResult.returned_row_indices`（`repeated uint32`）に `StepResult.rows` の各行が対応する元の入力位置（0 始まり、厳密単調増加、`len(rows) == len(returned_row_indices)`）を返す。これにより、`ON CONFLICT DO NOTHING`・`ON CONFLICT ... DO UPDATE WHERE ...`・`EMIT ... ON CONFLICT IGNORE`・`ON ROW ERROR SKIP` のいずれで途中の行がスキップされても、結果の各行に自動採番や `_event_id`・`_receipt` が元のどの入力要素に対応するかを入力データのダミー列なしに一意に復元できる。Row-Indexed でない `INSERT ... SELECT` / `EMIT ... FROM`（`VALUES` も `FROM` も持たない単発の `EMIT` を含む）、および `INSERT` / `EMIT` 以外のすべての文（`SELECT`、`UPDATE ... RETURNING`、`DELETE ... RETURNING`、`REDRIVE ... RETURNING` を含む）では、`returned_row_indices` は常に空とする。
* 結果の列のうち、`AS` がないものの列名は、列または [`FROM ... LET`](#行ローカル束縛from--let) 変数への参照、それら識別子を起点とする単純な `.` チェーン `a.b.c`（既定名 `c`）、および複数項目射影 `a.b.(...)`（既定名 `b`）ではその末尾の名前とし（[リンクをたどる](expressions.ja.md#リンクをたどる)）、それ以外の式（パイプライン `|>` 式、ならびに `@<table><key>(...).col` や `@<table><key>(...).(...)` を含む関数呼び出し直後の `.col` / `.(...)` を含む）では空の文字列とする（2 列以上のスカラーサブクエリおよび 2 列以上の `ARRAY(<query>)` の選択リストで既定列名が空になる式には `AS <別名>` が必須であり、欠落時は `INVALID_REQUEST` とする。[入れ子の結果](expressions.ja.md#入れ子の結果)）。任意の演算式の字面から名前を作ると、同じ意味の文でも書き方によって名前が変わるためである。また、`RETURNING` 句ではコミット時に確定する列（`_seq`、`_emitted_at`、`_visible_at`、`_caused_by`、`_dead_lettered_at`、および [`TASK`](tasks.ja.md#利用者の文) のコミット時確定節目列）またはそれに依存する式を [`@<table><key>(...)`](expressions.ja.md#候補キー参照関数tablekey) の引数に渡すことはできない（`INVALID_REQUEST`）。
* `INSERT` では、`ON CONFLICT ... DO UPDATE` を持たない形（`DO NOTHING` を含む）は `matched_count` を持たず、挿入された行数を `changed_count` で返す。`ON CONFLICT ... DO UPDATE` を持つ形は、衝突して `DO UPDATE`（およびその `WHERE`）に一致した既存行数を `matched_count` で、新しく挿入された行数と `DO UPDATE` で実際に値が変わった行数の合計を `changed_count` で返す（ページングなしの `RETURNING` の行数は、挿入された行数と `matched_count` の合計に等しい）。
* `UPDATE` および `INSERT ... ON CONFLICT DO UPDATE` では、現在のテーブルスキーマのすべての列（削除済みの列の残存バイトは除く）の正規化された格納表現（`JSON` は正規化後の数値表記を含めた文字列として比較する）が変わらなかった行（すべての `SET` 項目が [`OPTIONAL`](#オプショナルな条件と代入optional) で省略された場合を含む）も `matched_count` と `RETURNING` に含めるが、`changed_count` には含めない。`WHERE version = $version` のような条件で対象行が存在・一致したかどうかと、永続状態が実際に変わったかどうかを 1 回の実行で区別できるようにするためである。**例外として、[`TASK`](tasks.ja.md#利用者の文) に対する `INSERT ... ON CONFLICT DO UPDATE` は、定義列の値が同じであっても依頼の受付によって節目の列（`_gen` など）が必ず進むため、`DO UPDATE`（およびその `WHERE`）に一致した行を常に `changed_count` にも数える**（通常の `UPDATE <task>` は仕事の依頼ではないため、テーブルと同じく定義列の値が変わった行だけを `changed_count` に数える）。

### `assert`

* `assert`（`Assertion`）は、トランザクションの各ステップ（`SqlStep`）が返す `matched_count` と `changed_count`（`StepResult`）の一方または両方に付ける条件（`CountBound`）である。各軸の条件には比較演算子 `op`（`BOUND_OP_EQ`・`BOUND_OP_MIN`・`BOUND_OP_MAX`）と対象 `target` を指定する。
* `target` は次のいずれか 1 つとする。
  * `count`：固定の非負整数（`uint64`）。
  * `param`：同じステップのパラメータ `$<name>` の値。静的型は `INT64` または `UINT64`（`Nullable` を含み、ドメイン型などの名目型は除く）に限る。
  * `param_len`：同じステップのパラメータ `$<name>` の長さ。静的型は `Array` または `Map` に限り、`Array` では要素数、`Map` ではエントリ数を対象値とする。
* 条件を 1 つも持たない `assert`（`matched` と `changed` がともに未設定）、未指定または範囲外の `op`、未設定の `target` は、エラー（`INVALID_REQUEST`）とする。`param` または `param_len` の名前が識別子の規則に違反する場合は、エラー（`INVALID_VALUE`）とする。
* 文の構文解析とバインドが成功した後、行の走査や変更の前に、各条件を次の規則で検証し、違反すればトランザクション全体をアボートする（構文エラーや `OBJECT_NOT_FOUND` など文自体のバインドエラーがある場合は、そのエラーを返す）。
  * その文が持たない軸（[`defs/statements.txtpb`](../../defs/statements.txtpb) で定義されない軸。テーブルへの `INSERT` では `ON CONFLICT ... DO UPDATE` を持つ場合のみ `matched_count` を持ち、`INSERT INTO dead_letters()` は `matched_count` を持たない）に条件を付けた場合は、`INVALID_REQUEST` とする。
  * `param` または `param_len` がその文のパラメータに存在しない場合、またはリクエストで省略されている場合（省略された `OPTIONAL` や `ORDER BY SWITCH ... DEFAULT` のパラメータ）は、`INVALID_REQUEST` とする。リクエストが値を渡している `OPTIONAL` や `DEFAULT` 付きスイッチのパラメータは指定できる。
  * `param` または `param_len` の静的型が上記の要件を満たさない場合は、`TYPE_MISMATCH`（`sqlOffset` 付き）とする。
  * `param` または `param_len` の値が `NULL` の場合、または `param` の `INT64` 値が負の場合は、`INVALID_VALUE` とする。
  * `changed_count <= matched_count` が常に成り立つ文（`UPDATE`、`DELETE`、`CANCEL`、`REDRIVE FROM dead_letters()`、`DELETE FROM dead_letters()`。新規挿入で `matched_count = 0`、`changed_count = 1` となりうる `INSERT ... ON CONFLICT DO UPDATE` は除く）で、両軸の条件がともに設定され、必要な `changed_count` の最小値（`BOUND_OP_EQ` または `BOUND_OP_MIN`）が許容される `matched_count` の最大値（`BOUND_OP_EQ` または `BOUND_OP_MAX`）を上回る場合は、両方の対象が `count` なら `INVALID_REQUEST`、少なくとも一方が `param` または `param_len` なら `INVALID_VALUE` とする。
* `assert` は、そのステップの文を実行した時点の `matched_count` と `changed_count`（[`ON ROW ERROR SKIP`](#行単位エラーの捕捉とスキップon-row-error-skip) を付けた文では、エラーでスキップされた行を除いて実際に受理された件数）で、`matched`、`changed` の順に判定する。
* 条件を満たさなければ、トランザクション全体をアボートし（`ASSERTION_FAILED`）、エラーの `metadata` にはその文が持つ観測済みの `matchedCount` と `changedCount`（`0` を含み、持たない軸は省略）を返す。`ExecuteTx` では `stepIndex` も付ける。エラーメッセージには、パラメータから解決された目標値や不正なパラメータ名文字列を含めない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。
* `assert` は、一括トランザクション（`ExecuteTxRequest.steps`、`read_only` や `dry_run` やページングを含む）でも対話型トランザクション（`TransactionRequest.execute`）でも同じ規則で使える（`64 MiB` の走査量上限で打ち切られうるページの行数への注意は[ページング](api.ja.md#ページング)にある）。`ExecuteCatalogTx` は `assert` を受け付けない（`INVALID_REQUEST`）。

## `UPDATE` と `DELETE`

```sql
UPDATE <テーブル> [AS <別名>] SET [OPTIONAL] <列> = <式>, ... [WHERE <条件>]
  [ORDER BY <並べ替え項目>, ...] [LIMIT <式>] [RETURNING <項目>, ...];
DELETE FROM <テーブル> [AS <別名>] [WHERE <条件>]
  [ORDER BY <並べ替え項目>, ...] [LIMIT <式>] [RETURNING <項目>, ...];
```

```sql
-- 期限の切れた行を、古いものから 100 件だけ消す
DELETE FROM sessions WHERE expires_at < NOW() ORDER BY expires_at LIMIT 100;

-- 別名で、相関するサブクエリから対象の行の列を読む
UPDATE accounts AS a
SET balance = (SELECT sum(amount) FROM entries WHERE entries.account_id = a.id)
WHERE a.id = $id;
```

* `AS <別名>` を書いた文は、`WHERE`、`SET`、`ORDER BY`、`RETURNING` で、対象の行の列を `<別名>.<列>` で読む。テーブルの名前では読めない。同じテーブルを読むサブクエリの中から、外側の行の列を区別して読むためである。
* `ORDER BY` と `LIMIT` は、`WHERE` を満たす行から、文が書く行を選ぶ。文は、`ORDER BY` の順の先頭から `LIMIT` の数までの行を、書き換えるか消す。
  * `ORDER BY` の項目は、`SELECT` と同じく書く。式は、文が書く前の行の値を読む。集計関数と [`ORDER BY SWITCH`](#動的な並べ替えorder-by-switch) は書けない（`INVALID_REQUEST`）。
  * `ORDER BY` のキーが等しい行のうち、どれを選ぶかは決めない。`ORDER BY` のない `LIMIT` が選ぶ行も、決めない（[行の順序](#行の順序)）。
  * `LIMIT` の式は、`INT64` の定数かパラメータである。値の規則は、`SELECT` と同じである（[行の順序](#行の順序)）。`LIMIT 0` の文は、行を読まず、書かない。
  * 選ばなかった行については、`SET` などの式を評価しない（[評価の順](expressions.ja.md#評価の順)）。`matched_count` は選んだ行の数であり、`changed_count` はそのうち永続状態が実際に変わった行の数である（`DELETE` では `matched_count` と等しい）。
  * `RETURNING` の行は、`ORDER BY` の順に返す。
  * 理由：古い行から決まった数ずつ消す処理や、決まった順に決まった数の行だけを変える処理を、対象の主キーを先に読む文なしに、1 つの文で書けるようにするためである。`ORDER BY` を主キーか索引の順に読める文は、`LIMIT` の数の行を読んだところで走査をやめる。そのため、読んだ範囲も、その行までになる（[競合の条件](transactions.ja.md#競合の条件)）。
* `START JOB` を付けた `UPDATE` と `DELETE` には、`ORDER BY`、`LIMIT`、`RETURNING` を書けない（[書ける文](jobs.ja.md#書ける文)）。

## upsert

```sql
INSERT INTO counters (tenant_id, name, value) VALUES ($tenant_id, $name, 1)
ON CONFLICT (name) DO UPDATE SET value = counters.value + excluded.value
RETURNING value;
```

* 構文は `ON CONFLICT [ (<列>, ...) ] DO NOTHING` および `ON CONFLICT (<列>, ...) DO UPDATE SET ... [WHERE ...]` とする。挿入しようとした値は `excluded.<列>` で参照する。
* `ON CONFLICT (<列>, ...)` には、主キーまたはユニーク制約で宣言した列を書く。宣言にないテナントキーの列は加えない。たとえば `TENANT KEY (id)` と `PRIMARY KEY (id)` を宣言したテーブルでは、`ON CONFLICT (id)` と書く。
* 衝突を判定する列は、`DO NOTHING` のときだけ省略できる。省略すると、どのユニーク制約で衝突しても無視する。
* `DO UPDATE SET` の式で、既存の行の列とも `excluded` の列とも読める列名には、テーブル名か `excluded` を付ける。付けない場合は、エラー（`INVALID_REQUEST`）とする。どちらの行を読むかを取り違えないようにするためである。
* 挿入しようとした行は、衝突して `DO UPDATE` を実行する場合も、テーブルの行として正しくなければならない。`NULL` を許さない列をすべて与え、`CHECK` 制約を満たす。そうでなければ、文はエラーとなる。行が存在するかどうかで、文が失敗するかどうかが変わらないようにするためである。この行に[自動採番](tables.ja.md#自動採番)で与えた番号は、欠番になる。
* 1 つの `INSERT` 文の中で同じキーの行を複数回更新しようとした場合は、エラー（`INVALID_REQUEST`）とする（[`ON ROW ERROR SKIP`](#行単位エラーの捕捉とスキップon-row-error-skip) を指定した場合の扱いは次節にある）。
* 返す件数は、[文の結果](#文の結果)にある。

## 行単位エラーの捕捉とスキップ（`ON ROW ERROR SKIP`）

```sql
INSERT INTO <テーブル> (<列>, ...)
  { VALUES (<式>, ...), ... | <SELECT クエリ> }
  [ON CONFLICT ...]
  [ON ROW ERROR SKIP]
  [RETURNING <列>, ...];
```

```sql
-- 妥当な行だけを挿入・更新して確定し、違反した行の位置と理由を StepResult.row_errors で受け取る
INSERT INTO customers (id, email, age)
SELECT CAST(u.id AS UUID), u.email, u.age
FROM unnest($rows) AS u(id STRING, email STRING, age INT64)
ON CONFLICT (email) DO UPDATE SET age = excluded.age
ON ROW ERROR SKIP
RETURNING id;

-- 複数イベントの一括発行で、不正なイベントだけをスキップして残りを発行する
EMIT INTO billing.invoice_notices (invoice_id, send_delay)
VALUES (CAST(u.invoice_id AS UUID), u.send_delay)
VISIBLE AFTER u.send_delay
FROM unnest($notices) AS u(invoice_id STRING, send_delay INTERVAL)
ON ROW ERROR SKIP
RETURNING _event_id, _receipt;
```

通常、1 つの文の中で 1 行でも式の評価や制約に違反すると、その文とトランザクション全体が最初の 1 件のエラーで即座にアボートする。CSV・JSONL の一括取り込みやエッジからのバッチ同期で、1 回の実行で全入力行のエラーを集めたい場合や、妥当な行だけを確定して違反行を呼び出し側へ返したい場合は、文に `ON ROW ERROR SKIP` を明示する（[`INSERT INTO dead_letters()`](consumers.ja.md#直接投入) と [`EMIT`](streams.ja.md#emit) の構文はそれぞれの節にある）。

* **書ける文の形（Row-Indexed の条件）：**
  * `ON ROW ERROR SKIP` を書けるのは、データトランザクション（`ExecuteTx` および `Transaction`）で送る次の **Row-Indexed** な文だけである。入力の `0` 番目から `N - 1` 番目までの要素が静的に一意に定まる形に限定することで、`RowError.row_index` と `StepResult.returned_row_indices` が常にリクエストの入力位置を曖昧さなく指すようにする（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
    1. **`INSERT`（テーブルおよび `dead_letters()`）：** 入力が `1` 組以上の `VALUES (<式>, ...), ...` である形、または `WITH`・`DISTINCT`・`WHERE`・`GROUP BY`・`HAVING`・集計関数・集合演算（`UNION` / `UNION ALL`）・`ORDER BY`（[`ORDER BY SWITCH`](#動的な並べ替えorder-by-switch) を含む）・`LIMIT` のいずれも持たない単独 1 項目の `SELECT ... FROM unnest($<名前>) [AS ...] [LET ...]` である形。
    2. **`EMIT`（同期 `EMIT INTO` および非同期 `EMIT ASYNC INTO`）：** `FROM` を持たず `1` 組以上の `(<列>, ...) VALUES (<式>, ...), ...` を持つ形、または `VALUES` を省略もしくは `1` 組だけ持ち `WHERE` と `ORDER BY`（`ORDER BY SWITCH` を含む）を持たない単独 1 項目の `FROM unnest($<名前>) [AS ...]` を持つ形。
  * Row-Indexed の条件を満たさない `INSERT ... SELECT` や `EMIT ... FROM`（テーブルを読むクエリ、`WHERE` や `ORDER BY` 付きの `FROM unnest(...)`、`VALUES` も `FROM` も持たない単発の `EMIT` を含む）、およびバックグラウンドジョブの `START JOB [CROSS TENANT] INSERT ...` に `ON ROW ERROR SKIP` を書いた場合は、エラー（`INVALID_REQUEST`）とする（`INSERT` と `EMIT` 以外の文には文法上書けず、`SQL_SYNTAX` となる）。
* **リクエスト・パラメータの事前検査と捕捉対象の境界：**
  * リクエストメッセージの復号、および `params` マップ全体の静的型検査（`$<名前>` の型単一化、`unnest($<名前>)` に渡す `Array(Struct(...))` の要素や非 `Nullable` フィールドの型整合、`AS STRING` の[テナント型](types.ja.md#テナント型)パラメータの文字種・長さ検査など）は、文の実行を始める前に一括で行う（[実行規則](#実行規則)）。これらに違反した場合は、[どの入り口でも同じに見せる](errors-and-logs.ja.md#どの入り口でも同じに見せる)規則を保つため、`ON ROW ERROR SKIP` の有無にかかわらず文全体をそのエラーで失敗させる。未検証の外部入力を行単位で検証・スキップしたい場合は、`unnest($<名前>)` のフィールドを `STRING`・`JSON`・`Nullable(...)` で受け取り、SQL の `CAST` や列制約で検証する。
  * **捕捉してスキップするエラー（当該入力要素に固有の SQL 実行時エラー）：**
    * 式・`CAST`・関数の評価エラー（`INVALID_VALUE`、`VALUE_OUT_OF_RANGE`、`DIVISION_BY_ZERO`、および `limit = "computed_value"` の `SIZE_LIMIT_EXCEEDED`）
    * 行・イベントの値の構築、大きさ上限、および時刻指定範囲の違反（`INVALID_VALUE`［`AS STRING` テナント型への `CAST`、ヘッダ、`NAMED` の名前、`dead_letters()` システム列、`VISIBLE AT` / `VISIBLE AFTER` の範囲超過を含む］、`VALUE_OUT_OF_RANGE`、`TENANT_MISMATCH`、ならびに `limit` が `"row"` または `"event"` の `SIZE_LIMIT_EXCEEDED`）
    * 列・制約・外部キー制約（Milestone 57、[`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)）・強制リンク・予約名の違反（`NOT_NULL_VIOLATION`［[`non_null(<式>)`](expressions.ja.md#null-の剥がしnon_null) を含む］、`CHECK_VIOLATION`、`UNIQUE_VIOLATION`、`REFERENCE_VIOLATION`［`FOREIGN KEY` では `metadata.constraint`、旧 `LINK ... ENFORCED` では `metadata.link`］、`NAMED_EVENT_EXISTS`、および `DO UPDATE` が `FOREIGN KEY` またはリンクの指すユニーク制約の値の組を変える行の `DEPENDENTS_EXIST`［`FOREIGN KEY` では `objectType = "CONSTRAINT"`］）
  * **捕捉せず文・トランザクション全体を失敗させるエラー：**
    * 構文・バインド・権限・遮断・対象不在・パラメータのエラー（`SQL_SYNTAX`、`INVALID_REQUEST`、`TYPE_MISMATCH`、`OBJECT_NOT_FOUND`、`PERMISSION_DENIED`、`UNAUTHENTICATED`、`TENANT_FENCED`）
    * 文・トランザクション・容量・環境の制限や競合・内部異常（`TX_TOO_LARGE`、`SNAPSHOT_EXPIRED`、`limit` が `"statement_memory"`・`"request"`・`"response"`・`"shared_data_size"` の `SIZE_LIMIT_EXCEEDED`、`BUFFER_FULL`、`TENANT_QUOTA_EXCEEDED`、`DISK_FULL`、`TX_CONFLICT`、`QUERY_KILLED`、`CANCELLED`、`DEADLINE_EXCEEDED`、`LEADER_UNAVAILABLE`、`SERVER_BUSY`、`ASSERTION_FAILED`、`INTERNAL`）
* **行ごとの評価順序と無副作用性：**
  * **入力順の決定論的処理と無副作用性：** 入力位置 `0, 1, ..., N - 1` の昇順に処理する。行 `i` で捕捉対象のエラーが起きた場合、その行はテーブル・一意制約・単一列ビットマップ索引・内部の Row ID・Stream / Queue / Outbox のイベントバッファに一切副作用を残さず（ただし、失敗より前に評価された `DEFAULT`・選択リスト・`DO UPDATE` 内で消費した `AUTO_INCREMENT` の番号は[自動採番](tables.ja.md#自動採番)の規則どおり欠番となる）、`StepResult.row_errors` に `RowError`（`row_index = i`、`reason`、`message`、および `stepIndex` と `rowIndex` を除くその `reason` の `metadata`。[gRPC サービス定義](api.ja.md#grpc-サービス定義)）を 1 件追加して次の行 `i + 1` へ進む。1 つの行が複数の規則に違反する場合は最初に見つかった 1 件だけを記録し、`StepResult.row_errors` は `row_index` の厳密単調増加順（各入力位置につき高々 1 件）となる。スキップ判定のために読んだ主キー・ユニーク制約・強制リンク・予約イベント名のキーや範囲はトランザクションの読んだ範囲（[競合の条件](transactions.ja.md#競合の条件)）に残し、直列化可能性を守る。全行がスキップされた場合（該当する `matched_count` と `changed_count` が `0`、`rows` 空、`len(row_errors) == N`）も、文としては成功となる。
  * **`ON CONFLICT` および `NAMED ... ON CONFLICT` との組み合わせ：**
    * `ON CONFLICT [ (<列>, ...) ] DO NOTHING` および `EMIT ... NAMED ... ON CONFLICT IGNORE` で衝突により無視された行は正常なスキップであり、`matched_count`・`changed_count`・`rows`・`returned_row_indices`・`row_errors` のいずれにも含めない（ただしテーブルへの `INSERT` では、[upsert](#upsert)と同じく衝突判定より前に挿入候補行の式・`NOT NULL`・`CHECK` 制約を検証するため、それらに違反した行は `row_errors` に記録する）。
    * `ON CONFLICT (<列>, ...) DO UPDATE` では、同じ文の中で先行する受理行が挿入または更新した既存の主キー行に対して後続行が 2 回目の衝突を起こした場合（`DO UPDATE` の `WHERE` 条件を評価する前に判定する）、厳格モードの `INVALID_REQUEST` で文全体を止めず、その後続行を `ON CONFLICT` 対象制約の `UNIQUE_VIOLATION` として `row_errors` に記録してスキップする。`DO UPDATE` の `WHERE` 条件が `FALSE` または `UNKNOWN` となって更新しなかった衝突行は、既存行を更新していないため `matched_count`・`changed_count`・`rows`・`returned_row_indices`・`row_errors` のいずれにも含めず、さらに後の行がその既存行を 1 回更新することも妨げない。`DO UPDATE` 適用後の行が他の制約・強制リンクの検証に違反した場合は、更新前の行の状態を保ったまま当該入力行を `row_errors` に記録してスキップする。
  * **式評価のスナップショットと `FOREIGN KEY` / `LINK ... ENFORCED` の逐次検証：**
    * `VALUES` または `SELECT ... FROM unnest($<名前>)` の式がサブクエリ、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)、リンクパスのいずれも含まない場合は、入力行 `0..N-1` を 1 行ずつ評価・検証・適用する。サブクエリ、`@<table><key>`、またはリンクパスを含む場合は、同じ文の先行受理行によってサブクエリ等の読み取り結果が変わらないよう、① 文開始時点（同じトランザクションの先行ステップの書き込みを含む）の状態の上で全入力行 `0..N-1` の式を順に評価して式段階の `RowError` を記録し、② 通過した候補行（文の作業メモリに数える。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を入力位置の昇順で対象へ検証・適用して制約段階の `RowError` を記録し、両者を `row_index` の昇順で統合する。
    * `ON ROW ERROR SKIP` を付けたテーブルへの `INSERT` では、[`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)（および廃止前の `LINK ... ENFORCED`）の参照先存在検査を文末一括ではなく各候補行の適用時に即座に行う。参照先のキーの値の組が、スナップショット・同じトランザクションの先行ステップ・同じ文の先行受理行 `0..i-1`・または行 `i` 自身（自己参照）のいずれかに存在すれば通過し、存在しなければ行 `i` を `REFERENCE_VIOLATION` としてスキップする（そのため、厳格モードと異なり同じ文の後方行 `row 0 -> row 1` への前方参照は `row 0` が `REFERENCE_VIOLATION` となる。同一テーブル内の循環を一括投入する場合は、親行を先に並べるか `ON ROW ERROR SKIP` を付けない通常の `INSERT` を使う）。
* **部分確定と全件成功（All-or-Nothing）検証の使い分け：**
  * **部分確定（妥当な行だけをコミットし、失敗行を返す）：** `ExecuteTx`（`dry_run = false`）または対話型 `Transaction` で `ON ROW ERROR SKIP` 付きの文を実行してコミットする。
  * **全件成功時のみコミットし、1 行でも失敗があればロールバックして全行のエラーを返す：** 事前の検査だけを行う場合は `ExecuteTx(dry_run = true)` で `ON ROW ERROR SKIP` 付きの文を送る。検証から確定までを 1 つのトランザクションで完結させる場合は、対話型 `Transaction` の中で `ON ROW ERROR SKIP` 付きの文を実行し、`StepResult.row_errors` が空ならコミット・非空ならロールバックする（`ON CONFLICT DO NOTHING` 等を含まず受理された全行が `changed_count` に数えられ、受理件数が入力件数 $N$ と一致すべき文では、同じ `ON ROW ERROR SKIP` 付き SQL を `dry_run = true` で検証した後、`SqlStep.assert` に `changed`（`op = BOUND_OP_EQ`、`count = N`）を付けて `dry_run = false` で送ることもできる）。
