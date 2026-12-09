# テナント

テナントは、アプリのデータを分ける一番上の単位である。顧客、組織、ワークスペース、ユーザーなど、分けておきたい単位であれば何でもよい。

テナントキーは、テーブルの行とイベントをテナントに分ける仕組みである。同じテナント ID を持つデータとイベントは一つのテナントになり、読み書き、イベントの順序、公平な配信、容量の上限、一括削除は、テナントごとに働く。テナントの中でのイベントの処理の順序は、[順序キー](streams.ja.md#順序キー)で決める。

## 宣言

```sql
CREATE TABLE invoices (
  tenant_id STRING,
  id        INT64 AUTO_INCREMENT,
  amount    DECIMAL(12, 2),
  TENANT KEY (tenant_id),
  PRIMARY KEY (id)
);
```

* テーブルは `TENANT KEY` を一つまで持つ。`TENANT KEY` には、列を一つだけ指定する。
* `TENANT KEY` は、テーブルを作るときにだけ宣言できる。後から足すことも、外すことも、列を変えることもできない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。`SHARED` とは同じテーブルに宣言できない（`INVALID_REQUEST`）。
* 指定できる列の型は `STRING`、`UUID`、`INT64`、`UINT64`、およびそれらを基底とする[名目型](types.ja.md#名目型)とする。`Nullable` の列は指定できない。
* `TENANT KEY` を宣言したテーブルでは、主キーとユニーク制約はテナントごとに一意となる。
* Stream では宣言は不要である。各イベントが属性としてテナント ID を持つ。

## テナント ID

* テナント ID は、常に文字列として扱う。トランザクションに指定する値も、イベントが持つ値も文字列である。
* `UUID`、`INT64`、`UINT64` の列は、次の規則で文字列に変換して比較する。
  * `UUID` は、小文字でハイフン付きの標準形式に変換する。
  * `INT64` は、10進数の表記に変換する。
  * `UINT64` は、先頭に 0 を付けない 10進数の表記に変換する。
* テナント ID は文字列として比較するので、`UUID`、`INT64`、`UINT64` の列をテナントキーにした場合は、上の規則で変換した文字列を指定する。別の表記で指定した値（大文字の UUID や、`007` のように先頭に 0 を付けた整数など）は、どの行とも一致しない。公式 SDK は、各言語の UUID 型や整数型を上の規則で変換して送る。
* テナント ID が同じデータとイベントは、一つのテナントとして扱う。

## テナントなしのデータ

```sql
CREATE TYPE plan_id AS STRING;

CREATE TABLE plans (
  id        plan_id,
  name      STRING,
  max_tasks INT64,
  SHARED,
  PRIMARY KEY (id)
);
```

* テナント ID を持たない行とイベントを、まとめて「テナントなしのデータ」（data with no tenant）と呼ぶ。
* テナントなしのデータには、`TENANT KEY` を宣言していないテーブルの行と、テナント ID を持たないイベントが含まれる。
* これにより、すべての行とすべてのイベントは、どれか一つのテナントに属するか、テナントなしであるかの、どちらかになる。
* テナントなしのデータは、クラスタ内の単一のグローバル領域（Shard 0）に配置する（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。書き込みを水平にスケールさせたいテーブルには、`TENANT KEY` を宣言する。
* `TENANT KEY` を宣言していないテーブルは、テナント指定リクエストからのアクセス可否によって次の 2 つに分かれる。
  * **既定の非テナントテーブル（`SHARED` なし）：** テナント ID を指定していないトランザクションおよび `Query` からのみ読み書きできる。テナント ID を指定したトランザクションおよび `Query` からは読み書きともできない（`INVALID_REQUEST` とする）。`TENANT KEY` の書き忘れによって全テナントから読み書きできるテーブルが黙って作られる事故を防ぐためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * **共有マスタテーブル（`SHARED` を宣言した通常テーブル）：** 料金プラン、機能フラグ、国・通貨コードなど全テナント共通のマスタデータ向けに、`CREATE TABLE` で `SHARED` を明示した通常テーブルだけは、**テナント ID を指定した `Query` およびトランザクションからも `SELECT`（サブクエリを含む読み取り）ができる**。`SHARED` テーブルへの書き込み（`INSERT`、`UPDATE`、`DELETE`、`TRUNCATE TABLE`）は、従来どおりテナント ID を指定していないトランザクション（Shard 0）からのみ行え、テナント ID を指定したトランザクションからは行えない（`INVALID_REQUEST`）。`SHARED` はテーブル作成時にだけ宣言でき、後から変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。
* テナントなしのイベントは、テナント ID を指定したトランザクションからは見えない（[Stream を読む](streams.ja.md#stream-を読む)）。

テナントごとの上限（`max_size_per_tenant`、`max_inflight_per_tenant`）と `PURGE TENANT` は、テナント ID を持つデータとイベントにだけ適用する。テナントなしのデータには適用しない。イベントのテナント別のシステムビューと[`system.tenant_stats`](system-views.ja.md#systemtenant_stats)は、テナントなしの分も 1 つの行（`tenant IS NULL`）として返す。

### 大元のテナントテーブルの設計指針

マルチテナントのアプリで「テナント自身を管理するテーブル」や「全テナント共通のマスタ」を作る場合は、要件に応じて次の 3 つを使い分ける。

* **各テナントの処理から参照したい全テナント共通マスタ（料金プラン、ロール定義、システム定数など）：** `SHARED` を宣言した通常テーブル（Shard 0）に置く。テナント指定の `Query` やトランザクションからそのまま `SELECT`（スカラーサブクエリや `IN (SELECT ...)` を含む）で参照でき、更新はテナント未指定のトランザクションで行う。
* **テナント処理からは触らせない全社一意の台帳（`slug` の予約表、メールアドレスからテナント ID への逆引き表など）：** `TENANT KEY` も `SHARED` も宣言しない非テナントテーブル（Shard 0）に置く。テナント指定リクエストからは遮断され、ログイン前や管理処理のテナント未指定 `Query` / トランザクションからのみ扱う。
* **テナントの業務データと 1 トランザクションで原子的に更新・削除したい設定やプロフィール：** `TENANT KEY (id)` を宣言したテーブルにする。そのテナントの他のテーブルや Stream と同じ Data Shard に同居し、`PURGE TENANT` で一括削除される。

複数のテナントに所属するユーザーを扱う場合は、全社一意のアカウントとログイン時の所属テナント逆引き表を `SHARED` なしの非テナントテーブル（Shard 0）に置き、各テナント内のメンバー一覧・ロール・表示名を `TENANT KEY` を宣言したテーブル（Data Shard）に置く（`SHARED` テーブルは全行が全テナントから読めるため、テナント別の所属関係は置かない）。テナント内の業務テーブルからの [`LINK`](tables.ja.md#リンク) と `PURGE TENANT` は Data Shard 側で完結させ、招待や退会に伴う Shard 0 と Data Shard の間の反映は [Stream](../guarantees.ja.md#原子性分離性永続性) で非同期に連携する。

## トランザクションとテナント

トランザクションと `Query` には、テナント ID を一つ指定できる。値は開始時に決まり、途中で変更できない。

* テナント ID は、リクエストの `tenant` だけで決まる。認証情報からは、補わない。
* 認証情報と権限は、リクエストを通すか、断るかだけを決める。テーブルの行とイベントを対象にする文が成功したとき、その対象と結果は、認証情報によって変わらない。
* 1 つのトランザクションの**書き込み先**は、常に 1 つのシャードに閉じる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。2 相コミット（2PC）および分離レベルの例外を作らないため、異なるテナントにまたがる書き込みトランザクションと、テナント指定トランザクションからの Shard 0 への書き込みは禁止する。テナント指定トランザクションが `SHARED` テーブルを `SELECT` したときの読み取り一貫性と競合検証の規則は、[読み取りの一貫性](transactions.ja.md#読み取りの一貫性)と[競合の条件](transactions.ja.md#競合の条件)にある。

### テナント ID を指定できる認証情報

| 認証情報 | `tenant` に値を指定した | `tenant` を省いた |
| --- | --- | --- |
| JWT がテナント T に縛られている | T なら通る。別の値は断る | 断る |
| 縛られていない。`ANY TENANT` を持つ | 通る | テナント ID を指定していないトランザクションまたは `Query` になる |
| 縛られていない。`ANY TENANT` を持たない | 断る | テナント ID を指定していないトランザクションまたは `Query` になる |

* 断る場合は、`PERMISSION_DENIED` を返す。開始時に判定し、文は 1 つも実行しない。
* 断るかどうかは、そのテナントのデータがあるかどうかに、よらない。他のテナントがあるかどうかを、エラーから分からないようにするためである。
* JWT がテナントに縛られる条件と想定する使いどころは、[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)にある。
* JWT がテナントに縛られていても、`tenant` を省いたリクエストに、その値を補わない。補うと、同じリクエストの対象が、認証情報によって変わるためである。認証なしで動かす開発環境と、JWT を使う本番で、同じコードが別の行を対象にしてしまう（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

### 読み書きできる範囲

| データ | テナント ID を指定したトランザクション / `Query` | 指定していないトランザクション（書き込み含む） | 指定していない `Query`（読み取り専用） |
| --- | --- | --- | --- |
| `SHARED` を宣言した通常テーブルの行 | 読み取れる（Shard 0。対象の `SELECT` 権限が要る）。書き込めない（`INVALID_REQUEST`） | 読み書きできる（Shard 0） | 読み取れる（Shard 0） |
| `TENANT KEY` も `SHARED` も宣言していないテーブルの行 | 読み書きできない（`INVALID_REQUEST`） | 読み書きできる（Shard 0） | 読み取れる（Shard 0） |
| `TENANT KEY` を宣言したテーブルの行 | 指定した値の行だけを読み書きできる（担当 Data Shard） | 直接の読み書きはできない（`INVALID_REQUEST`）。全テナント横断の DML のジョブの登録（`IN BACKGROUND`）だけを `ExecuteTx` で受け付ける（`ANY TENANT` が要る。[テナントと権限](jobs.ja.md#テナントと権限)） | すべての行を読み取れる（`CROSS TENANT SELECT` が要る） |
| テナント ID を持つイベント | 指定した値のイベントだけを読み書きできる（担当 Data Shard） | 読み書きできない（`INVALID_REQUEST`） | すべてのイベントを読み取れる（`CROSS TENANT SELECT` が要る） |
| テナントなしのイベント | 読み書きできない（`INVALID_REQUEST`） | 読み書きできる（Shard 0） | 読み取れる（Shard 0） |

* 横断の権限とは、読み取り専用の `CROSS TENANT SELECT` である（[権限](security.ja.md#権限)）。複数テナントにまたがる書き込みトランザクションは、権限があっても実行できない（`INVALID_REQUEST`）。全テナントにまたがるデータの更新・削除・複写は、テナントごとの塊（単一テナント・単一シャードのトランザクション）に分けて実行する全テナント横断の DML のジョブとして登録する（[テナントと権限](jobs.ja.md#テナントと権限)）。
* 単一テナントのデータやイベントを対象とするすべての書き込み操作（`PURGE TENANT`、`PURGE SUBJECT`、`FENCE TENANT`、`UNFENCE TENANT`、`TRUNCATE TABLE`、`TRUNCATE STREAM`、`EMIT`、`CANCEL`、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK`、単一テナントの DML ジョブ）は、リクエストの `tenant` で対象テナントを指定して送る。これにより、入口ノードはリクエスト開始時に `tenant` だけで担当 Data Shard を一意に決められる（[クライアントからの接続](high-availability.ja.md#クライアントからの接続)）。
* 横断の権限が足りなければ、エラー（`PERMISSION_DENIED`）とする。対象を、黙って絞ることはしない。権限を後から与えたときに、動いている文の対象が、黙って広がるのを防ぐためである。
* `TENANT KEY` の列の値は、`UPDATE` で変更できない。変更しようとした場合はエラー（`INVALID_REQUEST`）とする。
* `PURGE TENANT` の対象となるデータはすべて 1 つの Data Shard に存在するため、シャードをまたぐ 2 相コミットなしで 1 シャード内のトランザクションとして確定する。

### テナント ID を指定したトランザクションの文

* **`INSERT`:** `TENANT KEY` の列を省略すると、トランザクションのテナント ID が自動で設定される。
* **`EMIT`:** イベントに、必ずトランザクションのテナント ID が付く。
* **`PURGE TENANT <式>` / `FENCE TENANT <式>` / `UNFENCE TENANT <式>`:** リクエストの `tenant` に指定したテナント ID と一致する値を指定する（異なる値を書いた場合は `TENANT_MISMATCH`）。誤って別テナントを操作する事故を防ぐため、文でも対象を明示する。
* **`CANCEL`:** 同じテナント ID の、まだ見えていないイベントだけを取り消せる。
* **`ACK` / `NAK` / `DEFER` / `TERM`:** 同じテナント ID のイベントだけを、決着できる。テナントに縛られた JWT では、決着できない（[トランザクションの外の RPC](#トランザクションの外の-rpc)）。
* 列に別の値を書いた場合、別のテナントのイベントやテナントなしのイベントの `receipt` を含めた場合は、エラー（`TENANT_MISMATCH`）とする。決着と `CANCEL` では、トランザクション全体をアボートする。
* `TENANT_MISMATCH` は、リクエストの中の値が、トランザクションのテナント ID と食い違う場合のエラーである。誰が送っても、通らない。

### テナント ID を指定していないトランザクションの文

テナント ID を指定しないトランザクションは Shard 0（非テナントテーブルおよびテナントなしイベント）だけを対象とする。全テナントの行やイベントを横断して読めるのは、読み取り専用の `Query` に限る。

| 文 | 送り方 | 対象 | `CROSS TENANT SELECT` 権限 |
| --- | --- | --- | --- |
| `FROM <stream>`、`dead_letters()`、`scheduled_events()`（`_tenant IS NULL` の条件なし） | `Query` | すべてのイベント（全シャード横断） | 対象にテナント ID を持つイベントが 1 件でもあれば要る。なければ要らない |
| 上の文に `_tenant IS NULL` の条件を書いたもの | `Query` | テナントなしのイベント（Shard 0） | 要らない |
| 上の文に特定の `_tenant` の値の条件を書いたもの | `Query` | そのテナントのイベント | 要る（イベントの有無によらない） |
| `FROM <stream>`、`dead_letters()`、`scheduled_events()`、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK`、`TRUNCATE STREAM`、`EMIT`、`TRIGGER SCHEDULE` | トランザクション（Shard 0） | テナントなしのイベントだけ（Shard 0） | 要らない |
| `PURGE TENANT`、`FENCE TENANT`、`UNFENCE TENANT` | テナント未指定トランザクション | 実行できない（`INVALID_REQUEST`）。リクエストの `tenant` を指定して送る | — |
| `ACK` / `NAK` / `DEFER` / `TERM` / `CANCEL` | テナント未指定トランザクション | テナントなしのイベントだけ。テナント ID を持つイベントの `receipt` はエラー（`TENANT_MISMATCH`） | 要らない |

* 「対象に、テナント ID を持つイベントがあるか」は、その `Query` が読む Stream、DLQ、または、まだ見えていないイベントの全体で判定する。判定に使う条件は、`_tenant` の条件だけである。Stream の定義列や `_seq` などの条件は、使わない。条件に一致するかどうかで判定すると、読めないイベントの中身や位置が、エラーの有無から分かるためである。
* テナントを使わないアプリは、横断の権限なしで、Shard 0 に対するすべての文を書ける。テナント ID を持つイベントが、ないためである。
* 複数テナントをまとめて `REDRIVE`・DLQ 削除・`SEEK`・`TRUNCATE` したい場合は、アプリまたは CLI（`osmia dlq redrive` / `osmia dlq delete` 等）が対象テナントごとに単一テナントのトランザクションを発行する。

### トランザクションの外の RPC

`Consume`、`Settle`、`Control` は、テナント ID を持たない。

| RPC | `ANY TENANT` を持つ | `ANY TENANT` を持たない | JWT がテナントに縛られている |
| --- | --- | --- | --- |
| `Consume` | その Consumer のイベントを、すべて受け取る | 未処理のイベントが、すべてテナントなしであれば、受け取る。テナント ID を持つイベントが 1 件でもあれば、断る | 断る |
| `Settle` | どのイベントも決着・取り消し・延長できる | テナントなしのイベントだけを決着・取り消し・延長できる。テナント ID を持つイベントの `receipt` があれば、断る | 断る |
| `Control` | テナント ID では判断しない | テナント ID では判断しない | 自分のジョブとクエリを操作できる。`ALTER CLUSTER`、`PAUSE CONSUMER`、`RESUME CONSUMER` は実行できない |

* 断る場合は、`PERMISSION_DENIED` を返す。
* `Consume` は、配信するイベントを、認証情報によって絞らない。受け取れないイベントがある間は、購読を断る。購読の途中でそうなった場合は、ストリームを切る。権限の付け忘れに、エラーで気づけるようにするためである。「未処理」の意味は、[イベントの状態](consumers.ja.md#イベントの状態)にある。
* `Settle` は、操作を適用する前に、すべての操作について権限を確かめる（[権限](security.ja.md#権限)）。1 つでも足りなければ、RPC の全体を断り、何も適用しない。その操作に有効でない `receipt` は、権限の判定に含めない。
* テナントに縛られた JWT では、購読できず、`Settle` も実行できない。トランザクションの中の `ACK`、`NAK`、`DEFER`、`TERM`、および Append-Only テーブルの `PURGE SUBJECT` も、エラー（`PERMISSION_DENIED`）とする（トランザクションの中の `CANCEL` は、自分のテナントのイベントに対して実行できる）。ワーカーは、アプリのプロセスだからである（[Stream と Consumer](objects.ja.md#stream-と-consumer)）。テナントに渡したトークンでは、自分のテナントのイベントを、`FROM <stream>` で読める。特定のテナントに専用の処理を割り当てるには、別の Stream と Consumer を使う（[配信と順序](consumers.ja.md#配信と順序)）。
* `Control` の文の権限は、文が名指しする対象で判断する（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。見えない対象を名指しした場合は、その対象がない場合と同じエラー（`OBJECT_NOT_FOUND`）とする。

### 対話型トランザクションでの指定

```sql
BEGIN [FOR TENANT '<テナント ID>'];
COMMIT;
ROLLBACK;
```

```sql
BEGIN FOR TENANT 'tenant_42';
  UPDATE invoices SET status = 'PAID' WHERE id = 7;
  EMIT INTO invoice_paid (invoice_id, amount) VALUES (7, $amount);
COMMIT;
```

* この 3 つは `osmia sql` への指示であり、SQL としてサーバーに送られることはない。`osmia sql` は、`BEGIN` で `Transaction` RPC を開始し、`COMMIT` または `ROLLBACK` でそれを終える（[API](api.ja.md)）。テナント ID は文字列リテラルで書く。
* サーバーに `BEGIN`、`COMMIT`、`ROLLBACK` を送った場合はエラー（`INVALID_REQUEST`）とし、一括トランザクションまたは対話型トランザクションの API を使うよう伝える。
* テナント ID は、トランザクションの開始時に一度だけ指定する。
* 接続ごとの変数としてテナント ID を持つ仕組みは設けない。

## リンクとテナント

[リンク](tables.ja.md#リンク)は、シャードの外へ出ない（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。そのため、テナントをまたがない。この節は、そのための規則である。

* `TENANT KEY` を宣言したテーブルの `LINK` は、`TENANT KEY` を宣言したテーブルだけを指せる。指す行は、同じテナントの行である。
* `TENANT KEY` を宣言していないテーブル（`SHARED` を宣言したテーブルを含む）の `LINK` は、`TENANT KEY` を宣言していないテーブルだけを指せる。どちらも Shard 0 にある。
* それ以外の定義（`TENANT KEY` テーブルと `SHARED` テーブルの間の `LINK` を含む）は、エラー（`INVALID_REQUEST`）とする。
  * 理由：`SHARED` テーブルの行を削除・主キー更新する Shard 0 のトランザクションから、全 Data Shard 上の全テナントの参照有無を検査するには、全シャード横断の読み取りまたは 2 相コミットが要る。`CREATE TABLE` / `ALTER TABLE` の時点でシャードまたぎの `LINK` を断ることで、書き込みを常に 1 シャードに閉じさせる。
  * テナントのテーブルから `SHARED` テーブルの行を参照するときは、`SHARED` テーブルの主キーと同じ[名目型](types.ja.md#名目型)の列を持たせ、`SELECT`（サブクエリを含む）で `SHARED` テーブルを引く（[テナントなしのデータ](#テナントなしのデータ)）。
* **書き込み：** `TENANT KEY` テーブルのリンク検査は、書く行と同じテナントの中で指す行を探す。他のテナントにだけある主キーの値は、エラー（`REFERENCE_VIOLATION`）とする。
* **たどる読み取り：** `TENANT KEY` を宣言したテーブルの行からリンクをたどると、常にその行と同じテナントの中で対象を読む（[リンクをたどる](expressions.ja.md#リンクをたどる)）。そのため、テナント ID を指定していない横断 `Query` でリンクをたどっても、テナントをまたいで別のテナントの行につながることはない。TN-1（[不変条件](architecture.ja.md#不変条件)）は、この構造で守られる。
* `PURGE TENANT` は、リンクを確かめない。リンクが `PURGE TENANT` を止めることはない。リンクは 1 つのテナントの中に閉じており、テナントの外の行がテナントの中の行を指すことはないためである。

## `TRUNCATE` と `PURGE`

```sql
TRUNCATE TABLE <テーブル>;
TRUNCATE STREAM <stream>;
PURGE TENANT <式>;
```

```sql
-- トランザクションが対象とするテーブルや Stream のデータを消す
TRUNCATE TABLE invoices;
TRUNCATE STREAM domain_events;

-- 指定したテナントに関するすべてを消す
PURGE TENANT 'tenant_42';
```

* `TRUNCATE TABLE` と `TRUNCATE STREAM` は、そのトランザクションが対象とする 1 シャード内のデータだけを消す（全テナントを一括で消す操作は持たない）。
  * テナント ID を指定したトランザクションでは、`TENANT KEY` を宣言したテーブルと Stream について、そのテナントのデータだけを消す。
  * テナント ID を指定していないトランザクションでは、`TENANT KEY` を宣言していない非テナントテーブルの行、および Stream のテナントなしのイベントだけを消す（`TENANT KEY` テーブルへの `TRUNCATE TABLE` は `INVALID_REQUEST` とする）。
* `TRUNCATE TABLE` は、採番のカウンタを戻さない。
* 他のテーブルのリンクが指すテーブルの `TRUNCATE TABLE` は、エラー（`DEPENDENTS_EXIST`）とする。`metadata` は、行の削除と同じく、指しているリンクを示す（[リンクの検査](tables.ja.md#リンクの検査)）。ただし、同じトランザクションが、指しているテーブルのそれぞれを先に `TRUNCATE TABLE` していれば、成功する。その `TRUNCATE TABLE` の範囲は、このテーブルの範囲を含み、その後に、そのテーブルへ行を書いていてはならない。
  * 例：テストのためにデータを空にする場合は、子のテーブルを先に、親のテーブルを後に `TRUNCATE TABLE` する。
* `TRUNCATE STREAM` は、まだ見えていないイベントと、その Stream の Consumer の DLQ にあるイベントも消す。
* `PURGE TENANT` は、そのテナントに関するすべてを消す。対象は次のとおりである。
  * `TENANT KEY` を宣言した全テーブルの行（Append-Only テーブルの未回収の `PURGE SUBJECT` Tombstone を含む）
  * 全 Stream のイベント。まだ見えていないイベントと、DLQ に移されたイベントを含む
  * テナントごとの採番のカウンタ（`AUTO_INCREMENT` と Append-Only テーブルの内部連番）
  * テナントごとの監視指標（[`system.tenant_stats`](system-views.ja.md#systemtenant_stats) のそのテナントの過去の区切りと進行中の集計を含む。`PURGE TENANT` をコミットしたトランザクション自身と、それより前のスナップショットで開始した操作も記録しない）と、Consumer の配信状態
  * そのテナントの冪等キー
  * そのテナント ID を指定して登録したジョブ（強制終了して、記録を消す）と、全テナント横断の DML のジョブがそのシャードに持つそのテナントの途中の進捗位置（横断ジョブ自体は止めない。[処理のしかた](jobs.ja.md#処理のしかた)）
* 削除したイベントは、Seek や Replay でも、再投入でも現れない。処理中のイベントおよびまだ見えていないイベントの `receipt` は無効になり、決着と `CANCEL` は拒否される（`RECEIPT_INVALID`）。
* `PURGE TENANT` は、そのテナントの Fence 状態（[`FENCE TENANT` と `UNFENCE TENANT`](#fence-tenant-と-unfence-tenant)）を消さない。
* `TRUNCATE` と `PURGE TENANT` は、読んだ範囲を持たず、コミットの時点のデータを消す（[競合の条件](transactions.ja.md#競合の条件)）。消す量は、トランザクションの書き込みの上限に数えない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* どちらも、他の操作と同じトランザクションで確定できる。
* `TRUNCATE TABLE` と `PURGE TENANT` は、消すキーの範囲を、そのコミットのエントリで消す。消し方と、それより前のスナップショットからの読み取りは、[スナップショットと範囲の削除](architecture.ja.md#スナップショットと範囲の削除)にある。
* `TRUNCATE` と `PURGE TENANT` が消したデータは、すぐには、ディスク、WAL、バックアップから消えない。消えるまでの上限は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)にある。

## `FENCE TENANT` と `UNFENCE TENANT`

```sql
FENCE TENANT <式> [REPLACE];
UNFENCE TENANT <式> [FORCE];
```

```sql
FENCE TENANT 'tenant_42' REPLACE;
UNFENCE TENANT 'tenant_42';
```

単一テナントの上書き復元（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import)）や保守の間、指定した 1 つのテナントに対する通常の読み書きと配信をその担当 Data Shard 上で一時的に遮断し、`fence_token` を持つ操作だけを通す（他のテナントと Shard 0 には一切影響しない）。

* `<式>` は対象のテナント ID を表す `STRING` の式であり、`NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。リクエストの `tenant` を省略した場合（`INVALID_REQUEST`）、または `<式>` の値がリクエストの `tenant` と一致しない場合（`TENANT_MISMATCH`）はエラーとする。
* 必要な権限は `PURGE TENANT` と `ANY TENANT` であり（[権限](security.ja.md#権限)）、コミットしたときは監査イベントを出力する（[監査](security.ja.md#監査)）。
* **`FENCE TENANT` の振る舞いと `fence_token`：**
  * 対象テナントがまだ Fence されていない場合、または `REPLACE` を付けた場合、またはリクエストの `fence_token` が現在の有効な値と一致する場合は、新しい秘密の `fence_token` を発行して担当 Data Shard にそのハッシュを記録し、`fence_token`（`STRING`）の 1 列を持つ 1 行を返す（[文の結果](sql.ja.md#文の結果)）。すでに Fence されているテナントに対して有効な `fence_token` も `REPLACE` も付けずに実行した場合は、エラー（`TENANT_FENCED`）とする。
  * `REPLACE` で新しい `fence_token` を発行すると、前の `fence_token` はコミットと同時に無効になる。`FENCE TENANT <式> REPLACE` と `PURGE TENANT <式>` を同じ一括トランザクションに並べることで、古い復元プロセスの `fence_token` の失効と途中データの消去を原子的に確定できる。
  * `CREATE TOKEN` と同じく、DB は `fence_token` のハッシュだけを永続化し、値そのものはディスク・WAL・バックアップ・システムビュー・エラー・ログに出さない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。冪等キーのために記録する応答にも `fence_token` の値を含めず、記録済みのキーで送り直した場合の `FENCE TENANT` の結果は行を持たない（値を受け取れなかった場合は `FENCE TENANT <式> REPLACE` で発行し直す）。
* **`UNFENCE TENANT` の振る舞い：**
  * 対象テナントの Fence 状態を解除する。Fence されていないテナントに対する実行は、エラー（`INVALID_STATE`）とする。
  * `FORCE` を付けない場合は、リクエストの `fence_token` が現在の有効な値と一致するときだけ成功し、省略または不一致の場合はエラー（`TENANT_FENCED`）とする。`FORCE` を付けた場合は、`fence_token` なしで解除できる（途中失敗した復元の手動解除に使う）。
* **Fence 中の遮断と影響範囲：**
  * **単一テナントの `Query` とトランザクション：** 対象テナントが Fence されている間、リクエストの `fence_token`（[設計方針](api.ja.md#設計方針)）が現在の有効な値と一致しないリクエストは、文を 1 つも実行せずに `TENANT_FENCED` で拒否する。ただし、先頭の文が `FENCE TENANT <式> REPLACE` または `UNFENCE TENANT <式> FORCE` であるトランザクションに限り、`fence_token` なしで開始を受け付ける（先頭の文の実行によって新しい `fence_token` への置き換えまたは解除が行われるため、同じトランザクションの後続の文もそのまま実行できる）。`FENCE TENANT` がコミットした時点で進行中だった当該テナントの対話型トランザクション（新しい `fence_token` と一致しないもの）も、次のステップまたはコミットで `TENANT_FENCED` によりアボートする。
  * **横断 `Query`：** `CROSS TENANT SELECT` の横断 `Query` が読む範囲に Fence 中のテナントが含まれる場合は、中途半端な行を返さず、対象を黙って絞ることもしないため、`TENANT_FENCED` で失敗する（`WHERE` のテナントキー列または `_tenant` の条件でそのテナントが読む範囲から除かれていれば成功する）。
  * **配信・決着・バックグラウンド処理：** Fence 中のテナントは、担当 Data Shard の Consumer 配信対象およびラウンドロビン公平配分から一時除外され（[配信と順序](consumers.ja.md#配信と順序)）、`Settle` RPC でそのテナントの有効な `receipt` に対する操作が送られた場合は該当要素の `SettleResult.error_reason` に `TENANT_FENCED` を返す。通常テーブルのバックグラウンド `TTL` は Fence 中のテナントをスキップして `UNFENCE TENANT` の後に再開し（[通常テーブルの行の TTL と列の TTL](tables.ja.md#通常テーブルの行の-ttl-と列の-ttl)）、未完了の DML のジョブが Fence 中のテナントの塊を実行しようとした場合は `TENANT_FENCED` で `FAILED` になって止まり、`UNFENCE TENANT` の後に `RESUME JOB` でその塊から再開できる（[状態と操作](jobs.ja.md#状態と操作)）。
  * **永続性と状態移動：** Fence 状態は担当 Data Shard の永続状態の一部であり、再起動、リーダーの交代、シャードの移動・分割、`PIN TENANT` / `UNPIN TENANT` の後も保たれる。現在 Fence 中のテナントは [`system.tenant_fences`](system-views.ja.md#systemtenant_fences) と `osmia_fenced_tenants`（[監視指標](operations.ja.md#監視指標)）で確認できる。

## テナントが関わる仕様

テナントの規則のうち、他の機能の仕様の一部として書いているものの索引である。

| 仕様 | 場所 |
| --- | --- |
| テナントが異なるトランザクションどうしの競合 | [競合の条件](transactions.ja.md#競合の条件) |
| DDL は、テナント ID を指定したトランザクションに書けない | [DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション) |
| DML のジョブとテナント | [テナントと権限](jobs.ja.md#テナントと権限) |
| 冪等キーはテナントごとに一意 | [冪等キー](transactions.ja.md#冪等キーidempotency_key) |
| 自動採番はテナントごとに 1 から | [自動採番](tables.ja.md#自動採番) |
| テナントごとの容量の上限（`max_size_per_tenant`） | [`CREATE STREAM`](streams.ja.md#create-stream) |
| テナントごとの公平な配信と `max_inflight_per_tenant` | [`CREATE CONSUMER`](consumers.ja.md#create-consumer)、[公平スケジューラ](architecture.ja.md#ルーティング公平スケジューラ領域回収gc) |
| テナントごとの `SEEK` | [`SEEK`](consumers.ja.md#seek) |
| テナントごとの DLQ の再投入 | [再投入](consumers.ja.md#再投入) |
| テナント ID に使える文字 | [名前の規則](limits.ja.md#名前の規則) |
| JWT によるテナント ID の固定 | [外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt) |
| テナントに対する権限 | [権限](security.ja.md#権限) |
| システムビューに見えるテナント | [システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲) |
| テナントごとの稼働量と負荷の統計 | [テナントの統計](system-views.ja.md#テナントの統計) |
| テナント ID をテーブルの後に置くキーの配置 | [キーの種類](architecture.ja.md#キーの種類) |
