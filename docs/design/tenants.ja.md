# テナント

テナントは、アプリのデータを物理的に分割・隔離する一番上の単位である。顧客、組織、ワークスペース、店舗、ギルドなど、分離して扱いたい単位ごとに[テナント型](types.ja.md#テナント型)（`CREATE TENANT TYPE`）を定義し、**テナント型とテナント ID の組** `(<名前空間>.<型名>, <テナント ID>)` で 1 つのテナントを識別する。

ID の空間はテナント型ごとに独立している（たとえば `(shop.shop_id, '1')` と `(account.customer_id, '1')` は別のテナントになる）。同じテナント型かつ同じテナント ID を持つテーブルの行と Stream・Queue のイベントは 1 つのテナントとして同じ Tenant Shard に同居し、単一シャードの ACID トランザクション、イベントの順序、公平な配信、容量の上限、遮断（Fence）、退会・解約時の一括削除（`PURGE TENANT`）は、すべてこの組ごとに働く。テナントの中でのイベントの処理の順序は、[順序キー](streams.ja.md#順序キー)で決める。異なるテナント（またはテナントなしのグローバル領域）の間は、2 相コミットを使わず [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) で疎結合につなぐ。

## 宣言

```sql
CREATE TENANT TYPE workspace_id AS UUID;
CREATE TYPE        invoice_id   AS UUID;

CREATE TABLE invoices (
  workspace_id workspace_id,
  id           invoice_id DEFAULT uuidv7(),
  number       INT64 AUTO_INCREMENT,
  amount       DECIMAL(12, 2),
  PRIMARY KEY (id)
) TENANT KEY (workspace_id);

CREATE STREAM invoice_paid (
  workspace_id workspace_id,
  invoice_id   invoice_id,
  amount       DECIMAL(12, 2)
) TENANT KEY (workspace_id);

CREATE QUEUE payment_retries (
  workspace_id workspace_id,
  invoice_id   invoice_id
) TENANT KEY (workspace_id);
```

* テーブル、Stream、および Queue は、いずれも閉じ括弧 `)` の直後の後置スコープ句として `TENANT KEY (<列>)` を 1 つまで持つ。`TENANT KEY` には、同じオブジェクトに定義された列を 1 つだけ指定する（`0` 列で `(...)` を省いた Stream や Queue には文法上書けない）。
* `TENANT KEY` は、オブジェクトを作るとき（`CREATE TABLE`、`CREATE STREAM`、`CREATE QUEUE`）にだけ宣言できる。後から足すことも、外すことも、列を変えることもできない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。テーブルでは同じ後置スコープ枠の `SHARED` と排他であり、両方書くことは文法上できない（`SQL_SYNTAX`）。
* **指定できる列の条件：** [`CREATE TENANT TYPE`](types.ja.md#テナント型) で定義した**テナント型**の、非 `Nullable` の通常列に限る。組み込み型（生の `STRING` や `UUID` など）、通常の `CREATE TYPE` で定義した名目型、`Nullable` の列、`DEFAULT`・`AUTO_INCREMENT`・生成列（`AS (...) STORED`）を持つ列は指定できない（`INVALID_REQUEST`）。
  * 理由：生の組み込み型や一般の ID 型を禁止してテナント型を必須にすることで、異なるテナント軸の ID が衝突する事故を構造的に防ぐ。また、`TENANT KEY` 列に `DEFAULT` を許さないことで、`EMIT ASYNC INTO` で宛先テナント列を書き忘れたときに誤った既定テナントへ配送される事故を防ぐ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* `TENANT KEY` の列は、`ALTER { TABLE | STREAM | QUEUE }` で削除（`DROP COLUMN`）も型変更（`SET DATA TYPE`）もできない（`INVALID_REQUEST`）。列名の変更（`RENAME COLUMN`）はできる（[変更できるもの](schema-changes.ja.md#変更できるもの)）。
* `TENANT KEY` を宣言したテーブルでは、主キーとユニーク制約はテナントごとに一意となる。
* `TENANT KEY` を宣言した Stream・Queue はテナント分割された Stream・Queue となり、各イベントはその `TENANT KEY` 列の値によって所属テナントが決まる（暗黙の `_tenant` システム列は持たない）。`TENANT KEY` を宣言しない Stream・Queue は Global Shard に配置されるグローバル Stream・グローバル Queue となる（[`CREATE STREAM`](streams.ja.md#create-stream)、[`CREATE QUEUE`](queues.ja.md#create-queue)）。

## テナント ID

* リクエストの `tenant`（Protobuf の [`TenantKey`](api.ja.md#grpc-サービス定義)）は、**テナント型名 `type`（`<名前空間>.<型名>`。`.` を含まない場合は既定の名前空間 `public.<型名>` として解決する）と文字列表現 `id` の組**で指定する。`type` だけを指定して `id` を空にしたリクエストは、エラー（`INVALID_REQUEST`）とする。
* `id` だけを指定して `type` を空にしたリクエストは、インスタンスのテナント型がちょうど 1 つのとき、そのテナント型を指定したものとして扱う。テナント型が 1 つもないとき、または 2 つ以上あるときは、エラー（`INVALID_REQUEST`）とする。テナント型は、Meta Shard がリクエストの受付より前にコミットしたカタログから決める。テナントのデータがあるかどうかは見ない。
  * 理由：テナント型を 1 つだけ持つ多くのアプリケーションは、テナント ID だけでテナントを指定できる。2 つ以上あるときに 1 つを選ぶ規則を持たないのは、テナント型を足しただけで、既存のリクエストが別のテナントを黙って指すことを防ぐためである。
  * 冪等キーの照合は、`TenantKey` を送られたとおりの文字列で比べる。`type` を省いたリクエストを `type` を付けて再送した場合や、UUID の大文字と小文字を変えて再送した場合は、同じテナントを指していても、中身の違う開始リクエストとして扱う（`IDEMPOTENCY_KEY_REUSED`。[冪等キー](transactions.ja.md#冪等キーidempotency_key)）。
* 指定された `type` が存在しない場合は `OBJECT_NOT_FOUND`、存在するが `CREATE TENANT TYPE` で定義されたテナント型でない（通常の `CREATE TYPE` または組み込み型である）場合は `INVALID_REQUEST` とする。
* `id` は、`type` の基底スカラー型に応じた**正規の文字列形式**（[文字列との変換](types.ja.md#文字列との変換)）だけで受け付け、正規形式でない文字列は静かに空振りさせずリクエスト開始時にエラー（`INVALID_VALUE`）で拒否する（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
  * `STRING`：[テナント ID に使える文字と長さ](limits.ja.md#名前の規則)（ASCII の英数字と `.`、`_`、`:`、`-` のみ、1〜128 バイト）を満たす文字列。
  * `UUID`：ハイフン付きの RFC 9562 標準形式（36 文字）。16 進数の大文字も受け付け、小文字にそろえたテナント ID とする（[`UUID`](types.ja.md#uuid)）。ハイフンのないものは `INVALID_VALUE` とする。
  * `INT64` / `UINT64`：その型の範囲に収まり、先頭に余分な `0` や `+` を付けない（`-0` も不可）10 進表記（例：`0`、`42`、`-7`）。`007` や `+42` や範囲外の数値文字列は `INVALID_VALUE` とする。
* 公式 SDK は、型付きの `TenantKey` から各言語の UUID 型や整数型を上の正規形式に変換して送る（[型の正規化と変換](sdk.ja.md#型の正規化と変換)）。
* テナント型と正規形式のテナント ID の両方が同じ行とイベントだけが、1 つのテナントに属する。

## テナントなしのデータ

```sql
CREATE TYPE plan_id AS STRING;

CREATE TABLE plans (
  id        plan_id,
  name      STRING,
  max_tasks INT64,
  PRIMARY KEY (id)
) SHARED;
```

* テナントを持たない行とイベントを、まとめて「テナントなしのデータ」（data with no tenant）と呼ぶ。
* テナントなしのデータには、`TENANT KEY` を宣言していないテーブル（`SHARED` を含む）の行と、`TENANT KEY` を宣言していないグローバル Stream・グローバル Queue のイベントが含まれる。これらはすべて単一の合意グループである **Global Shard**（`shard_id = 'global'`）で合意・永続化する（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。書き込みを水平にスケールさせたいテーブル・Stream・Queue には、`TENANT KEY` を宣言する。
* これにより、すべての行とすべてのイベントは、どれか 1 つのテナント `(type, id)` に属するか、テナントなしであるかの、どちらかになる。
* テナントなしのデータは、テナント指定リクエストからの可視性に応じて次の 2 つのスコープを持つ。
  * **既定の `GLOBAL` 非公開（`SHARED` なしのテーブル、グローバル Stream、グローバル Queue）：** テナントを指定していない通常の `Query` およびトランザクション（Global Shard）からのみ直接読み書きできる。いずれかのテナントを指定したトランザクションや `Query`、および [`CROSS TENANT`](#読み書きできる範囲) クエリからは直接の読み取り（`SELECT`）も書き込み（同期 `EMIT INTO` を含む）もできない（`INVALID_REQUEST` とする）。`TENANT KEY` の書き忘れによって全テナントから見えるグローバルデータが黙って作られる事故を防ぎ、かつ非公開データの書き込みや WAL がクラスタ全ノードへ複製されないようにするためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。テナント指定トランザクションとグローバル Stream・グローバル Queue の間のイベント連携は、[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) によって非同期に行う。
  * **共有マスタテーブル（後置 `SHARED` を宣言したテーブル）：** 料金プラン、機能フラグ、国・通貨コード、システム定数など全テナント共通の参照マスタ向けに、`CREATE TABLE ... (...) SHARED` を明示したテーブルだけは、Global Shard で合意された確定差分がクラスタ全ノードの軽量参照ミラー（`RefKV`）へ投影され、**いずれかのテナントを指定した `Query` とトランザクション、および `CROSS TENANT` クエリからも 2 相コミットなしにローカルで `SELECT`（既定の `LINK` によるパス参照やサブクエリを含む）ができる**（全テナントに共有する参照データの置き場をテーブルの `SHARED` 1 つに統一する。[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[スナップショットと範囲の削除](architecture.ja.md#shared-テーブルの参照投影refkv)）。`SHARED` テーブルへの書き込み（`INSERT`、`UPDATE`、`DELETE`、`TRUNCATE TABLE`、`SET AUTO_INCREMENT`）はテナントを指定していない Global Shard トランザクションからのみ行え、同じトランザクションの中で非公開 `GLOBAL` テーブルの読み書きやグローバル Stream・グローバル Queue への同期 `EMIT INTO`・決着と制限なく原子的に組み合わせられる（`SHARED` テーブルに対するバックグラウンド DML ジョブも `tenant` 未指定の `StartJob` で Global Shard に登録し、テナント指定リクエストからの書き込みやジョブ登録は `INVALID_REQUEST` とする）。全ノードへ等倍投影される `SHARED` テーブル群の合計論理サイズにはインスタンス上限（`1 GiB`。[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を設け、`SHARED` はテーブル作成時にだけ宣言でき後から変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。

テナントごとの上限（`max_bytes_per_tenant`、`max_delivering_per_tenant`）と `PURGE TENANT`・`FENCE TENANT` は、テナントを持つデータとイベントにだけ適用する。テナントなしのデータには適用しない。非テナントオブジェクトの全体集計は `system.*_stats` ビューで返し、デュアルパーティション状態ビュー（`system.auto_increments`、`system.jobs`）ならびにパーティション横断の運用ビュー（[`system.outbox`](system-views.ja.md#systemoutbox)、[`system.tenant_stats`](system-views.ja.md#systemtenant_stats)）ではテナントなしの分を `tenant_type IS NULL` かつ `tenant IS NULL` の行として返す。

### 大元のテナントテーブルの設計指針

単一のテナント軸を持つアプリで「テナント自身を管理するテーブル」や「全テナント共通のマスタ」を作る場合は、要件に応じて次の 3 つを使い分ける。

* **各テナントの処理から参照したい全テナント共通マスタ（料金プラン、ロール定義、機能フラグ、システム定数など）：** 後置 `SHARED` を宣言したテーブルに置く。テナント指定の `Query` やトランザクションから `LINK` のドット記法や `SELECT`（スカラーサブクエリや `IN (SELECT ...)` を含む）でそのまま参照でき、更新はテナント未指定の Global Shard トランザクション（非公開管理台帳の更新やグローバル Stream / Queue への同期 `EMIT` との同一トランザクションを含む）で行う。
* **テナント処理からは触らせない全社一意の台帳（`slug` の予約表、メールアドレスからテナント ID への逆引き表など）：** `TENANT KEY` も `SHARED` も宣言しない `GLOBAL` テーブルに置く。テナント指定リクエストからは遮断され、ログイン前や管理処理のテナント未指定 `Query` / トランザクションからのみ扱う。
* **テナントの業務データと 1 トランザクションで原子的に更新・削除したい設定やプロフィール：** `TENANT KEY (id)` を宣言したテーブルにする。そのテナントの他のテーブルや Stream・Queue と同じ Tenant Shard に同居し、`PURGE TENANT` で一括削除される。

顧客自身が独立した状態を持たず、複数ワークスペースへの所属だけを管理するアプリであれば、全社一意のログイン台帳を `SHARED` なしの `GLOBAL` テーブルに置き、各ワークスペース内のメンバー一覧・表示名を `TENANT KEY` テーブル（Tenant Shard）に置いて [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) で連携する形で足りる。一方、顧客自身もマイページ・ポイント・退会時の一括削除といった独立した状態を持つ場合は、次節のとおり複数のテナント型を定義する。

### 複数のテナント軸を持つアプリの設計パターン

予約アプリ（店舗と顧客）、EC モール（出店者と購入者）、オンラインゲーム（ギルドとプレイヤー）のように、それぞれ独立した状態とライフサイクルを持つ 2 種類以上のテナント軸があるアプリでは、軸ごとに `CREATE TENANT TYPE` を定義し、マイクロサービスと同じ境界でスキーマと Stream・Queue を設計する。

| 指針 | 内容 |
| --- | --- |
| `SCHEMA` = 1 つのサービス | その `SCHEMA` のテーブルを読み書きするのはそのサービスのロールだけに絞り、他サービスとは送信元シャードの Stream・Queue とワーカー（[シャードを跨ぐ仕事](tasks.ja.md#シャードを跨ぐ仕事)）だけでつなぐ。テナント型や ID の名目型はサービス間で共有する語彙として使う |
| `TENANT KEY` = 分割軸 | テーブル・Stream・Queue ごとに「1 トランザクションで整合を確かめたい単位」で決める。1 つのサービス（`SCHEMA`）が複数のテナント型のオブジェクトを持ってよい |
| 関係の行の持ち主 | 競合や枠の制約を持つ側が持つ（たとえば予約は店舗の枠制約にかかわるので店舗のテナント `TENANT KEY (shop)` が持つ） |
| 他軸の状態の写しと配布先一覧 | 版番号（`version`）付きのイベントで受け取り、新しい版だけを冪等に反映する（初回にイベントで作りうる写しは `ON CONFLICT ... DO UPDATE`、行の存在を関係の開始で決める写しは `UPDATE` と版条件で更新し、その写しでは削除済みテナントへ遅れて届いたイベントで行を作り直さない）。配布先一覧は送り元のテナント型で分割したテーブルに `last_seq` と `closed` を持って記録し、初回接続時に写しの現在値を送り返し、離脱時は同じ Queue と順序キーで通知して `closed = TRUE` を書き、`PURGE TENANT` の前に出し終える |

```sql
CREATE SCHEMA account;
CREATE SCHEMA shop;
CREATE TENANT TYPE account.customer_id AS UUID;
CREATE TENANT TYPE shop.shop_id        AS UUID;
CREATE TYPE        shop.reservation_id AS UUID;

-- account：顧客のサービス（顧客のテナント軸）
CREATE TABLE account.profiles (
  id      account.customer_id,
  name    STRING,
  phone   STRING,
  version INT64,
  PRIMARY KEY (id)
) TENANT KEY (id);
CREATE STREAM account.profile_changed (
  customer account.customer_id,
  name     STRING,
  phone    STRING,
  version  INT64
) TENANT KEY (customer);

-- shop：店舗のサービス（店舗のテナント軸）
CREATE TABLE shop.customers (
  shop     shop.shop_id,
  customer account.customer_id,
  name     Nullable(STRING),
  phone    Nullable(STRING),
  version  INT64 DEFAULT 0,
  memo     Nullable(STRING),
  PRIMARY KEY (customer)
) TENANT KEY (shop);
CREATE TABLE shop.reservations (
  shop      shop.shop_id,
  id        shop.reservation_id DEFAULT uuidv7(),
  customer  account.customer_id,
  starts_at TIMESTAMP,
  PRIMARY KEY (id),
  LINK card (customer) TO shop.customers ENFORCED,
  INDEX (customer)
) TENANT KEY (shop);
CREATE QUEUE shop.card_events (
  shop     shop.shop_id,
  customer account.customer_id,
  kind     STRING,
  CHECK (kind IN ('OPENED', 'CLOSED'))
) TENANT KEY (shop);

-- shop：店舗のサービス（顧客のテナント軸で分割した写しと配布先一覧）
CREATE TABLE shop.customer_directory (
  customer account.customer_id,
  name     STRING,
  phone    STRING,
  version  INT64,
  PRIMARY KEY (customer)
) TENANT KEY (customer);
CREATE TABLE shop.card_holders (
  customer account.customer_id,
  shop     shop.shop_id,
  last_seq UINT64,
  closed   BOOL DEFAULT FALSE,
  PRIMARY KEY (shop)
) TENANT KEY (customer);
CREATE QUEUE shop.card_refresh (
  customer account.customer_id,
  shop     shop.shop_id,
  name     STRING,
  phone    STRING,
  version  INT64
) TENANT KEY (customer);

CREATE CONSUMER shop.profile_listener ON account.profile_changed;
```

```sql
-- (1) 顧客がプロフィールを更新する（account、顧客のテナント）
UPDATE account.profiles SET name = $name, phone = $phone, version = $version WHERE id = $customer;
EMIT INTO account.profile_changed (name, phone, version) VALUES ($name, $phone, $version);

-- (2) 写しを更新し、closed = FALSE の店舗だけを顧客軸の Queue へ同期発行する（shop.profile_listener、顧客のテナント）
--     書き込み先がすべて顧客シャードに閉じるため、ACK と 1 トランザクションで確定する
INSERT INTO shop.customer_directory (name, phone, version)
  VALUES ($name, $phone, $version)
  ON CONFLICT (customer) DO UPDATE
  SET name = excluded.name, phone = excluded.phone, version = excluded.version
  WHERE customer_directory.version < excluded.version;
EMIT INTO shop.card_refresh (shop, name, phone, version)
  VALUES (h.shop, $name, $phone, $version)
  FROM shop.card_holders AS h
  WHERE h.closed = FALSE;
ACK ON shop.profile_listener $receipt;

-- (3) 店舗で初めての予約を受け、カード開設を店舗軸の Queue へ知らせる（shop、店舗のテナント）
INSERT INTO shop.customers (customer) VALUES ($customer) ON CONFLICT (customer) DO NOTHING;
INSERT INTO shop.reservations (customer, starts_at) VALUES ($customer, $starts_at);
EMIT INTO shop.card_events (customer, kind)
  VALUES ($customer, 'OPENED')
  ORDERING KEY CAST(CAST(CAST($customer AS account.customer_id) AS UUID) AS STRING);

-- (4) 開設通知を受ける（shop.card_events Queue、kind = 'OPENED' のとき。$seq は配信の _seq）
--     QUEUE の配信には stamp が付かないため、先に送信元（店舗）シャードへ Query を送って stamp を得る
SELECT customer FROM shop.customers WHERE customer = $customer;

--     次に顧客シャードへ after_stamp（上の Query の stamp）付きで書き、応答の stamp を控える
--     closed = FALSE のときだけ shop.card_refresh へ現在値を積む
INSERT INTO shop.card_holders (shop, last_seq, closed)
  VALUES ($shop, $seq, FALSE)
  ON CONFLICT (shop) DO UPDATE
  SET last_seq = excluded.last_seq, closed = excluded.closed
  WHERE card_holders.last_seq < excluded.last_seq;
EMIT INTO shop.card_refresh (shop, name, phone, version)
  VALUES ($shop, d.name, d.phone, d.version)
  FROM shop.customer_directory AS d
  WHERE EXISTS (SELECT 1 FROM shop.card_holders AS h WHERE h.shop = $shop AND h.closed = FALSE);

--     最後に送信元（店舗）シャードへ after_stamp（顧客シャード応答の stamp）付きで ACK する
ACK ON shop.card_events $receipt;

-- (5) 店舗の顧客カードを新しい版のときだけ更新する（shop.card_refresh Queue）
--     先に送信元（顧客）シャードへ Query を送って stamp を得る
SELECT customer FROM shop.customer_directory WHERE customer = $customer;

--     次に店舗シャードへ after_stamp（上の Query の stamp）付きで書き、応答の stamp を控える
UPDATE shop.customers
  SET name = $name, phone = $phone, version = $version
  WHERE customer = $customer AND version < $version;

--     最後に送信元（顧客）シャードへ after_stamp（店舗シャード応答の stamp）付きで ACK する
ACK ON shop.card_refresh $receipt;

-- (6) アプリ側で新しい予約の受付（(3)）を止め、実行中の (3) の完了を待ったうえで、全顧客へカード解約を店舗軸の Queue へ知らせる（shop、店舗のテナント）
EMIT INTO shop.card_events (customer, kind)
  VALUES (c.customer, 'CLOSED')
  ORDERING KEY CAST(CAST(c.customer AS UUID) AS STRING)
  FROM shop.customers AS c;

-- (7) (6) の確定後（分割した場合は全区間の確定後）に別トランザクションで、店舗の未完了イベントと DLQ が空になった時点で店舗を削除する（shop、店舗のテナント）
PURGE TENANT;

-- (8) 解約通知を受け、配布先一覧に closed = TRUE を記録する（shop.card_events Queue、kind = 'CLOSED' のとき。$seq は配信の _seq）
--     先に送信元（店舗）シャードへ Query を送って stamp を得る
SELECT customer FROM shop.customers WHERE customer = $customer;

--     次に顧客シャードへ after_stamp（上の Query の stamp）付きで書き、応答の stamp を控える
--     OPENED が DLQ にあって行が未作成の場合でも後の REDRIVE で復活させないよう、DELETE や通常の UPDATE ではなく ON CONFLICT ... DO UPDATE で closed = TRUE を書く
INSERT INTO shop.card_holders (shop, last_seq, closed)
  VALUES ($shop, $seq, TRUE)
  ON CONFLICT (shop) DO UPDATE
  SET last_seq = excluded.last_seq, closed = excluded.closed
  WHERE card_holders.last_seq < excluded.last_seq;

--     最後に送信元（店舗）シャードへ after_stamp（顧客シャード応答の stamp）付きで ACK する
ACK ON shop.card_events $receipt;
```

* (2) は書き込み先が顧客シャードだけに閉じるため、`EMIT INTO shop.card_refresh` と `ACK ON shop.profile_listener` を 1 トランザクションで確定する。一方、シャードを跨ぐ (4)・(5)・(8) では、`QUEUE` の配信に `stamp` が付かないため、ワーカーが先に送信元シャードへ `Query` を送って `stamp` を取得し、その `stamp` を `after_stamp` に付けて宛先シャードへ書き、宛先シャード応答の `stamp` を `after_stamp` に付けて送信元シャードで `ACK` を確定する（[`stamp` と `after_stamp`](transactions.ja.md#シャードを跨ぐ順序stamp-と-after_stamp)）。
* (3) の受付停止と実行中の (3) の完了待ちは、SQL の外でアプリが行う前提である（(3) と (6) はどちらも退店フラグを確認しない）。(6) から (7) の間に (3) が実行されると、後続の `CLOSED` がない `OPENED` が送られ、退店済みの店舗が `shop.card_holders` に `closed = FALSE` で残る（(5) により `shop.customers` に個人データは入らない）。
* 顧客数が多い店舗では、1 回の (6) がトランザクションの書き込みや Queue の容量の上限（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）を超えうる（超過時は `TX_TOO_LARGE`、`BUFFER_FULL`、または `TENANT_QUOTA_EXCEEDED`）。その場合は、主キーの `customer` の重複しない範囲条件（例：`WHERE c.customer >= $from AND c.customer < $to ORDER BY c.customer`、末尾の範囲は `< $to` を外す）で別トランザクションに分けて (6) を繰り返し、全区間の確定と配送完了を待って (7) を実行する。
* 開設通知と解約通知は同じ店舗軸の Queue（`shop.card_events`）と顧客ごとの順序キーで送り、その配信の `_seq` を `seq` として `shop.card_holders.last_seq` と比べる（[順序キーによる直列配信](consumers.ja.md#順序キーによる直列配信)）。(8) が `DELETE` や通常の `UPDATE` ではなく `ON CONFLICT (shop) DO UPDATE ... WHERE card_holders.last_seq < excluded.last_seq` で `closed = TRUE` を書くため、`OPENED` が DLQ にあって行がまだ作られていなくても `CLOSED` が `last_seq` と `closed = TRUE` を先に記録する。`REDRIVE` は `_seq` を保つので、後からその `OPENED` を `REDRIVE` しても `last_seq < excluded.last_seq` を満たさず 0 行更新になり（`closed = FALSE` も満たさないため `shop.card_refresh` も出ない）、退店済みの店舗が復活しない。また `shop.card_events` の DLQ は店舗のテナント側にあるため、未処理または DLQ の項目が残る間は手順 (7) の `PURGE TENANT` が `TENANT_NOT_DRAINED` で止まり、`REDRIVE` または `DELETE FROM dead_letters(shop.card_events)` で片付けるまで退店は完了しない。
* (7) では `FORCE` を付けない `PURGE TENANT` を使い、店舗の `shop.card_events` を含む未完了イベントと DLQ が空であることを確かめてから削除する（[`TRUNCATE` と `PURGE`](#truncate-と-purge)）。解約通知を送り切る前に `PURGE TENANT FORCE` を実行すると、未配送の通知が失われて `shop.card_holders` に退店済みの店舗が `closed = FALSE` のまま残り続ける。
* (7) の後も、(2) や (4) から発行された `shop.card_refresh` のイベントが遅れて届く場合がある。(5) は `INSERT` ではなく `UPDATE` なので 0 行に一致して `ACK` するだけで済み、削除済みの店舗の `shop.customers` に行が作り直されることはない（[`TRUNCATE` と `PURGE`](#truncate-と-purge)）。
* この例が扱うのは店舗の退店（`shop.customers` と `shop.card_holders`）である。(4) と (8) は顧客の存在を確認せずに `shop.card_holders` へ `INSERT` する（`OPENED` は最初のプロフィールイベントより先に届くことがあるため、`shop.customer_directory` の有無だけでは捨てられない）。そのため顧客自身のテナントを `PURGE TENANT` した後に `OPENED` または `CLOSED` が届くと、削除済みの顧客テナントの `shop.card_holders` に行が作られる（`CLOSED` の行は `closed = TRUE`）。(6) は `shop.customers` の全行について `CLOSED` を送るため、これは配送の遅れがなくても、顧客の退会からずっと後に起こりうる。顧客の退会も扱うアプリでは、顧客の退会時に (3)・(4)・(8) を含め顧客側への書き込みを止めるか、アプリ側で退会済みを判定して防ぐ（[`TRUNCATE` と `PURGE`](#truncate-と-purge)）。

## トランザクションとテナント

トランザクション、`Query`、`Watch`、およびリアルタイム期限延長の `Extend` には、テナント（[`TenantKey`](api.ja.md#grpc-サービス定義) の `type` と `id` の組）を 1 つ指定できる。値は開始時に決まり、途中で変更できない。

* テナントは、リクエストの `tenant` だけで決まる。認証情報からは、補わない。
* 認証情報と権限は、リクエストを通すか、断るかだけを決める。文が成功したとき、その対象と結果は、リクエストと DB の状態だけで決まり、認証情報によって変わらない（システムビューの読み取りを含む。対象を黙って絞ることはしない）。
* 1 つのトランザクションの**書き込み先**は、常に 1 つのシャード（単一テナントの Tenant Shard、または全非テナントデータを合意する単一の Global Shard）に閉じる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。2 相コミット（2PC）および分離レベルの例外を作らないため、異なるテナント（異なるテナント型または異なるテナント ID）にまたがる直接の書き込みトランザクションと、テナント指定トランザクションからの Global Shard への直接書き込みは禁止する。パーティションをまたぐ連携は、送信元シャードの Queue や [`TASK`](tasks.ja.md) に仕事を入れてワーカーが相手シャードへ書きに行って戻る形で行う（[シャードを跨ぐ仕事](tasks.ja.md#シャードを跨ぐ仕事)）。テナント指定トランザクションが `SHARED` テーブルを `SELECT` したときの読み取り一貫性と競合検証の規則は、[読み取りの一貫性](transactions.ja.md#読み取りの一貫性)と[競合の条件](transactions.ja.md#競合の条件)にある。

### テナント ID を指定できる認証情報

| 認証情報 | `tenant` に `(T, id)` を指定した `Query` / `Watch` / `Extend` | `tenant` に `(T, id)` を指定した `ExecuteTx` / `Transaction` | `tenant` を省いた |
| --- | --- | --- | --- |
| JWT がテナント `(T_jwt, id_jwt)` に縛られている | `T = T_jwt` かつ `id = id_jwt` なら通る。型または ID が異なれば断る | `T = T_jwt` かつ `id = id_jwt` なら通る（実行できる文はロールの権限だけで決まる）。型または ID が異なれば断る | 断る |
| 縛られていない。テナント型 `T` に対する `ANY TENANT` を持つ | 通る | 通る（`FENCE TENANT`・`UNFENCE TENANT` には `T` の `FENCE`、`PURGE TENANT` には `T` の `PURGE` が別途要る） | テナントを指定していないトランザクション、`Query`、`Watch`、または `Extend` になる |
| 縛られていない。`T` の `ANY TENANT` は持たないが、`T` の `FENCE` または `PURGE` を持つ | 断る | 通る（トランザクション内で実行できるのは保持する `FENCE` / `PURGE` に対応するテナント操作の文に限られ、テーブル・Stream・Queue・システムビューの操作は `PERMISSION_DENIED` で断る） | テナントを指定していないトランザクション、`Query`、`Watch`、または `Extend` になる |
| 縛られていない。`T` に対する `ANY TENANT`・`FENCE`・`PURGE` のいずれも持たない | 断る | 断る | テナントを指定していないトランザクション、`Query`、`Watch`、または `Extend` になる |

* `ANY TENANT`、`CROSS TENANT SELECT`、`FENCE`、`PURGE` の 4 つの権限は、インスタンス一括ではなく**テナント型ごと**に付与する（`GRANT ... ON TENANT TYPE <型名>`。[権限](security.ja.md#権限)）。このうち `ANY TENANT` と `CROSS TENANT SELECT` は複数パーティションへの到達・横断を開く権限（テナント非束縛の認証情報でのみ有効）であり、`FENCE` と `PURGE` は複数スキーマにまたがる単一テナントのライフサイクル操作権限として認証情報の到達スコープとの積集合（`Scope ∩ Role`）で働く（テナント非束縛なら任意の `(T, id)` に `ANY TENANT` なしで単独実行でき、`(T, id)` に縛られた JWT なら自身の `(T, id)` に対してのみ実行できる）。また顧客側のサービスに `account.customer_id` の `ANY TENANT` だけを与え、`shop.shop_id` のテナント指定を遮断することもできる。
* 断る場合は、`PERMISSION_DENIED` を返す。開始時に判定し、文は 1 つも実行しない。
* 断るかどうかは、そのテナントのデータがあるかどうかに、よらない。他のテナントがあるかどうかを、エラーから分からないようにするためである。
* リクエスト開始時にこの判定を通過した単一テナントの操作（`Query`・`Watch`・`ExecuteTx`・`Transaction`・`Extend`・単一テナントの `StartJob` / `ControlJob` / `Consume`）において実行できる文や対象は、認証情報に付与された**ロールの権限だけ**で決まる（JWT がテナントに縛られているかテナント非束縛トークンであるかによって単一テナント内の操作可否が変わることはない。[権限](security.ja.md#権限)）。
* JWT がテナントに縛られる条件と想定する使いどころは、[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)にある。
* JWT がテナントに縛られていても、`tenant` を省いたリクエストに、その値を補わない。補うと、同じリクエストの対象が、認証情報によって変わるためである。認証なしで動かす開発環境と、JWT を使う本番で、同じコードが別の行を対象にしてしまう（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

### 読み書きできる範囲

クエリとトランザクションは、`tenant` の指定有無と SQL 先頭の `CROSS TENANT` 明示によって、次の **3 つの実行モード**に厳密に分かれる（`Query` で `tenant` を渡し忘れたときに黙って全テナント横断スキャンになることはなく、通常 SQL は `INVALID_REQUEST` で止まる。[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。

```sql
[EXPLAIN] CROSS TENANT [EXCLUDING FENCED] <query>;
```

```sql
CROSS TENANT SELECT workspace_id, count(*) AS total_invoices
FROM billing.invoices
GROUP BY workspace_id;

-- 保守遮断中のテナントを除外して稼働中テナントだけを横断取得する
CROSS TENANT EXCLUDING FENCED SELECT id
FROM billing.workspaces
WHERE active = TRUE;
```

| データ | ① テナント操作：`tenant = (T, id)` 指定（通常 SQL） | ② グローバル操作：`tenant` 省略（通常 SQL） | ③ テナント横断読取：`tenant` 省略・`Query` RPC 専用・`[EXPLAIN] CROSS TENANT [EXCLUDING FENCED] <query>` |
| --- | --- | --- | --- |
| `SHARED` を宣言したテーブルの行 | 読み取れる（ローカル `RefKV`。対象の `SELECT` 権限が要る）。書き込めない（`INVALID_REQUEST`） | 読み書きできる（Global Shard） | 読み取れる（各シャードのローカル `RefKV`） |
| `TENANT KEY` も `SHARED` も宣言していない `GLOBAL` テーブルの行 | 読み書きできない（`INVALID_REQUEST`） | 読み書きできる（Global Shard。`SHARED` テーブルや `GLOBAL` Stream・Queue への書き込みと同一トランザクションで混在可） | 読み取れない（`INVALID_REQUEST`。全ワーカーを自ノードの Tenant Shard ＋ ローカル `RefKV` に閉じさせるため） |
| 同じテナント型 `T` を `TENANT KEY` に宣言したテーブルの行 | 指定した `id` の行だけを読み書きでき、`StartJob` でそのテナントの DML ジョブを登録できる（担当 Tenant Shard。DML ジョブには対象の `JOB` 権限も要る） | 読み書きできない（`Query` でも `StartJob` の `CROSS TENANT` 省略でも `INVALID_REQUEST`）。全テナント横断の DML ジョブの登録（`START JOB CROSS TENANT ...`）は専用の `StartJob` で受け付ける（`T` の `ANY TENANT` と対象の `JOB` 権限が要る。[テナントと権限](jobs.ja.md#テナントと権限)） | すべての行を読み取れる（`T` の `CROSS TENANT SELECT` が要る。`EXCLUDING FENCED` 指定時は遮断中テナントを除く） |
| 異なるテナント型 `T' != T` を `TENANT KEY` に宣言したテーブルの行 | 読み書きできない（`INVALID_REQUEST`） | 上と同じ（`Query` でも `INVALID_REQUEST`。横断 DML ジョブ登録のみ `StartJob` の `START JOB CROSS TENANT ...` で可） | すべての行を読み取れる（`T'` の `CROSS TENANT SELECT` が要る） |
| 同じテナント型 `T` を `TENANT KEY` に宣言した Stream・Queue（およびその Stream を購読する Consumer）のイベント | 指定した `id` のイベントだけを読み書き（同期 `EMIT INTO`・DLQ への直接投入・決着を含む。`unsettled_events()` は `Query` RPC および読み取り専用トランザクション専用）できる（担当 Tenant Shard）。`EMIT ASYNC INTO` は任意の宛先 `id` へ送れる（対象の `EMIT ASYNC` 権限が要り、宛先テナント型の `ANY TENANT` は不要） | 読み取り・同期 `EMIT INTO`・イベント操作はできない（`Query` でも `INVALID_REQUEST`）。`EMIT ASYNC INTO` による非同期発行だけはできる（対象の `EMIT ASYNC` 権限のみでよく、`T` の `ANY TENANT` は不要） | すべてのイベント（`unsettled_events`・`scheduled_events`・`dead_letters` を含む）を読み取れる（`T` の `CROSS TENANT SELECT` が要る） |
| 異なるテナント型 `T' != T` を `TENANT KEY` に宣言した Stream・Queue のイベント | 読み取り・同期 `EMIT INTO`・イベント操作はできない（`INVALID_REQUEST`）。`EMIT ASYNC INTO` による非同期発行だけはできる（対象の `EMIT ASYNC` 権限のみでよく、`T'` の `ANY TENANT` は不要） | 上と同じ（`EMIT ASYNC INTO` のみ対象の `EMIT ASYNC` 権限で可） | すべてのイベントを読み取れる（`T'` の `CROSS TENANT SELECT` が要る） |
| グローバル Stream・グローバル Queue（`TENANT KEY` なし）のイベント | 読み取り・同期 `EMIT INTO`・イベント操作はできない（`INVALID_REQUEST`）。`EMIT ASYNC INTO` による非同期発行だけはできる（対象の `EMIT ASYNC` 権限が要る） | 読み書きできる（Global Shard） | 読み取れない（`INVALID_REQUEST`） |
| `system.*`（カタログ定義ビュー・クラスタ全体稼働ビュー） | 参照できない（`INVALID_REQUEST`） | `Query` RPC でのみ全行を参照できる（対象の `SELECT` 権限が要る。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)） | 参照できない（`INVALID_REQUEST`） |
| `system.*`（テナント別ビュー：`table_tenants`・`stream_tenants`・`queue_tenants`・`consumer_tenants`） | `Query` RPC でのみ指定した `(T, id)` の行を参照できる（担当 Tenant Shard。対象の `SELECT` 権限が要る） | 参照できない（`INVALID_REQUEST`） | すべてのテナントの行を参照できる（`monitor` または `admin` ロールが要る） |
| `system.*`（テナント横断専用運用ビュー：`tenant_fences`・`tenant_stats`・`outbox`） | 参照できない（`INVALID_REQUEST`） | 参照できない（`INVALID_REQUEST`。暗黙の全シャード走査は行わず `CROSS TENANT` を要求する） | 全シャードを横断してすべての行を参照できる（`monitor` または `admin` ロールが要る） |
| `system.*`（デュアルパーティション状態ビュー：`auto_increments`・`jobs`） | 指定した `(T, id)` の行だけを参照できる（担当 Tenant Shard。対象の `SELECT` 権限が要り、`auto_increments` のみ読み取り専用トランザクション内も可） | 非テナント領域（`auto_increments` は Global Shard、`jobs` は Meta Shard と Global Shard）の `tenant IS NULL` の行だけを参照できる（Tenant Shard へのファンアウトは行わない。対象の `SELECT` 権限が要り、`auto_increments` のみ読み取り専用トランザクション内も可） | 非テナント領域と全 Tenant Shard を横断してすべての行を、`Query` RPC で参照できる（`monitor` または `admin` ロールが要る） |

* **`CROSS TENANT` クエリの成立条件とシステムビューの RPC 境界：**
  * `CROSS TENANT [EXCLUDING FENCED] <query>`（およびその `EXPLAIN`）は、`tenant` を省略した `Query` RPC でのみ実行でき、文の中に `TENANT KEY` を持つテーブル・[`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)・Stream・Queue・Consumer（`unsettled_events()`・`scheduled_events()`・`dead_letters()` を含む）または横断対応の `system.*` ビュー（テナント別ビュー［`event_tenants`・`task_tenants` を含む］・テナント横断専用運用ビュー・デュアルパーティション状態ビュー）を **1 つ以上**参照していなければならない（`EXCLUDING FENCED` はユーザーの `TENANT KEY` オブジェクトを参照し `system.*` ビューを参照しない横断クエリでのみ指定でき、`system.*` ビューを含むクエリに指定した場合は `INVALID_REQUEST` とする）。`ExecuteTx`・`Transaction`・`ExecuteCatalogTx`・`StartJob`・`ControlJob`・`Control` で送った場合、`tenant` を指定した `Query` で送った場合、上記の横断対象を 1 つも参照しない場合、非公開 `GLOBAL` オブジェクトまたはモード ② 専用の `system.*` ビュー（カタログ定義ビュー・クラスタ全体稼働ビュー）を混在させた場合、または `page_size > 0`（[ページング](api.ja.md#ページング)）を指定した場合は、すべてエラー（`INVALID_REQUEST`）とする。
  * `system.*` システムビューは競合範囲を持たないため、単一データシャードの KV MVCC スナップショット上に永続論理状態を持つ `system.auto_increments`（モード ① およびモード ②、`Query` と `read_only = true` の読み取り専用トランザクションで参照可）を除き、すべて読み取り専用の `Query` RPC 専用とする（書き込み可能な `ExecuteTx`・`Transaction` および `ExecuteCatalogTx` では `system.auto_increments` を含むすべての `system.*` ビューが `INVALID_REQUEST`）。また `Watch` RPC はモード ① およびモード ② のうち OCC の競合履歴を持つ対象だけを受け付け、`CROSS TENANT` クエリ（モード ③）・`unsettled_events()`・`system.*` ビューのすべてを `INVALID_REQUEST` で拒否する（[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)）。
* 横断の読み取り権限は、文が参照する `TENANT` オブジェクトが宣言するすべてのテナント型に対する `CROSS TENANT SELECT`（および各オブジェクトの `SELECT`）、ならびに横断対応の `system.*` ビューを参照する場合は `monitor` または `admin` ロールである（[権限](security.ja.md#権限)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。1 つでも足りなければエラー（`PERMISSION_DENIED`）とし、対象を黙って絞ることはしない。
* **横断 `Query` における相関サブクエリの規則：** `CROSS TENANT` クエリの中で `TENANT KEY` テーブルを読む相関サブクエリ（選択リストや `WHERE` のスカラーサブクエリ、`EXISTS`、`IN (SELECT ...)`、`ARRAY(SELECT ...)`）を書く場合、内側の対象の `TENANT KEY` 列が、そのサブクエリの `WHERE` 句の最上位の `AND` 項で外側の式（同じテナント型）と `=` で結ばれていなければならない（例：`WHERE inner_tbl.shop = outer_row.shop AND ...`）。満たさない相関サブクエリは、外側 1 行ごとに全シャード走査が走るのを構造的に防ぐためエラー（`INVALID_REQUEST`）とする。`tenant` を指定した `Query` では内側も同じ単一テナントに固定されるため不要であり、`SHARED` テーブルを読む相関サブクエリは各ノードのローカル `RefKV` 読み取りなのでこの制約を受けない。
* 単一テナントのデータやイベントを対象とするすべての直接読み書き・決着・期限延長・単一テナント購読・ジョブ操作（単一テナントの `SELECT` とページング、`PURGE TENANT`、`FENCE TENANT`、`UNFENCE TENANT`、`TRUNCATE TABLE`、`TRUNCATE STREAM`、`TRUNCATE QUEUE`、同期 `EMIT INTO`、`CANCEL`、決着、`Extend`、`SubscribeInit.tenant` を指定した単一テナントの `Consume`、`INSERT INTO dead_letters()`、`REDRIVE`、`DELETE FROM dead_letters()`、単一テナントの `StartJob` による DML ジョブ登録と `ControlJob` によるその状態操作）は、リクエストの `tenant` で対象テナントを指定して送る。これにより、入口ノードはリクエスト開始時に `tenant` だけで担当 Tenant Shard を一意に決められる（[クライアントからの接続](high-availability.ja.md#クライアントからの接続)）。
* `TENANT KEY` の列の値は、`UPDATE` および `INSERT ... ON CONFLICT DO UPDATE` で変更できない。`SET` の左辺に指定した場合は、実行時の値にかかわらずエラー（`INVALID_REQUEST`）とする（主キーの列も同じである。[主キー](tables.ja.md#主キー)）。
* `PURGE TENANT` の対象となるデータはすべて 1 つの Tenant Shard に存在するため、シャードをまたぐ 2 相コミットなしで 1 シャード内のトランザクションとして確定する。

### テナント ID を指定したトランザクションの文

トランザクションに `tenant = (T, id)` を指定したときの各文の規則は次のとおりとする。

* **`INSERT`（テナント型 `T` の `TENANT KEY` テーブル）：** `TENANT KEY` の列を省略すると、トランザクションの `id` が自動で設定される。明示した値が `id` と異なる場合は `TENANT_MISMATCH`（`NULL` は `NOT_NULL_VIOLATION`）とする。
* **同期 `EMIT INTO`、および `INSERT INTO dead_letters()`（テナント型 `T` の `TENANT KEY` Stream・Queue およびその Consumer）：** `TENANT KEY` の列を省略すると、トランザクションの `id` が自動で設定される。明示した値が `id` と異なる場合は `TENANT_MISMATCH`（`NULL` は `NOT_NULL_VIOLATION`）とする。
* **非同期 `EMIT ASYNC INTO`：** 対象が `TENANT KEY` Stream・Queue の場合は、同じテナント型 `T` であっても宛先の `TENANT KEY` 列を省略できず（省略は `INVALID_REQUEST`、`NULL` は `NOT_NULL_VIOLATION`）、任意の宛先テナント ID を指定できる（`TENANT_MISMATCH` にはならない。[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）。
* **`PURGE TENANT [FORCE]` / `FENCE TENANT [REPLACE <式> | FORCE]` / `UNFENCE TENANT [FORCE]`：** トランザクションの `tenant = (T, id)` が指すその単一テナント全体を対象とする（SQL 文中にテナント型やテナント ID は重ねて書かない）。`PURGE TENANT` にはテナント型 `T` の `PURGE` 権限、`FENCE TENANT` と `UNFENCE TENANT` にはテナント型 `T` の `FENCE` 権限を要する（非束縛認証情報では `ANY TENANT` は不要、`(T, id)` に縛られた JWT でもロールに該当権限があれば自身の `(T, id)` に対して実行できる。[権限](security.ja.md#権限)）。
* **`CANCEL`：** 同じテナント `(T, id)` の、まだ見えていないイベントだけを取り消せる（対象 Stream または Queue の `EMIT` 権限を要する）。
* **`ACK` / `NAK` / `DEFER` / `TERM`：** 同じテナント `(T, id)` のイベントだけを決着できる（対象 Consumer または Queue の `CONSUME` 権限を要する。[権限](security.ja.md#権限)）。
* 別のテナント（別のテナント型または別のテナント ID）のイベントやグローバル Stream・グローバル Queue のイベントの `receipt` を含めた場合は、エラー（`TENANT_MISMATCH`）とし、トランザクション全体をアボートする。
* `TENANT_MISMATCH` は、リクエストの中の値が、トランザクションの `tenant` と食い違う場合のエラーである。誰が送っても、通らない。

### テナント ID を指定していないトランザクションの文

テナントを指定しないデータトランザクション（`ExecuteTx` / `Transaction`）はすべて単一の **Global Shard** で実行され、`GLOBAL` テーブル、`SHARED` テーブル、グローバル [`EVENT`](events.ja.md)、グローバル [`TASK`](tasks.ja.md)、グローバル Stream、およびグローバル Queue を 1 つのトランザクションで原子的に読み書きできる（`EMIT ASYNC INTO` による他パーティションへの非同期発行も可。バックグラウンドの DML ジョブの登録は専用の `StartJob` で行う）。`TENANT KEY` を宣言したテーブル・`EVENT`・`TASK`・Stream・Queue を横断して読めるのは、読み取り専用の `Query` RPC で送る `CROSS TENANT <query>` に限る。

| 対象の Stream / Queue と文 | 送り方 | 対象 | `CROSS TENANT SELECT` 権限 |
| --- | --- | --- | --- |
| グローバル Stream / Queue / Consumer（`TENANT KEY` なし）の `FROM <stream>`、`scheduled_events()`、`dead_letters()`（`Query`・トランザクション・`Watch`）、ならびに `Query` および読み取り専用トランザクション専用の `unsettled_events()` | 通常の `Query` または Global Shard の読み取り専用トランザクション（前 3 つは書き込みトランザクション・`Watch` も可） | グローバル Stream / Queue / Consumer のイベント（Global Shard） | 要らない |
| グローバル Stream / Queue / Consumer の同期 `EMIT INTO`、`INSERT INTO dead_letters()`、`REDRIVE`、`DELETE FROM dead_letters()`、`TRUNCATE STREAM`、`TRUNCATE QUEUE`、`CANCEL`、決着 | 書き込みトランザクション（Global Shard） | グローバル Stream / Queue / Consumer のイベント（`TENANT KEY` オブジェクトの `receipt` は `TENANT_MISMATCH`） | 要らない |
| `TENANT KEY` Stream / Queue / Consumer（テナント型 `T`）の `FROM <stream>`、`unsettled_events()`、`scheduled_events()`、`dead_letters()` | `Query` RPC の `CROSS TENANT [EXCLUDING FENCED] <query>` | その対象の全テナントのイベント（`WHERE` の `TENANT KEY` 列条件で対象範囲を絞れる） | `T` に対する `CROSS TENANT SELECT` が常に要る（イベントの有無や `WHERE` 条件によらず静的に判定する） |
| `TENANT KEY` Stream / Queue / Consumer（テナント型 `T`）への通常 SQL 読み取り・同期 `EMIT INTO`・`INSERT INTO dead_letters()`・`REDRIVE`・`DELETE FROM dead_letters()`・`TRUNCATE` | テナント未指定の通常 `Query` またはトランザクション | 実行できない（`INVALID_REQUEST`）。単一テナントの `tenant` を指定して送る（非同期発行は `EMIT ASYNC INTO`、横断読取は `CROSS TENANT [EXCLUDING FENCED] <query>` を使う） | — |
| `PURGE TENANT`、`FENCE TENANT`、`UNFENCE TENANT` | テナント未指定トランザクション | 実行できない（`INVALID_REQUEST`）。リクエストの `tenant` を指定して送る | — |

* `TENANT KEY` の有無はスキーマ定義だけで静的に決まるため、イベントが 0 件かどうかに応じて権限エラーの有無が変わることはない。テナントを使わないアプリは、`GLOBAL` テーブル、グローバル Stream、およびグローバル Queue を使うことで、横断の権限なしに Global Shard に対するすべての文を書ける。
* 複数テナントをまとめて `REDRIVE`・DLQ 削除・`TRUNCATE` したい場合は、アプリまたは CLI（`osmia dlq redrive` / `osmia dlq delete` 等）が対象テナントごとに単一テナントのトランザクションを発行する。

### トランザクションの外の RPC

`ExecuteCatalogTx`、`ApplyMigration`、`Control` はリクエストに `tenant` フィールドを持たない（`StartJob`、`ControlJob`、および `Consume` の開始メッセージ `SubscribeInit` は任意の `tenant` を持ち、単一期限を延ばす `Extend` はリクエストに `tenant` と `oneof target { delivery, scheduled }` を持って `receipt` の有効性に依存せずカタログと `tenant` だけで静的に認可を判定する）。

| RPC | 対象の種別 | 縛られていない（必要なテナント型の `ANY TENANT` を持つ） | 縛られていない（必要なテナント型の `ANY TENANT` を持たない） | JWT がテナント `(T_jwt, id_jwt)` に縛られている |
| --- | --- | --- | --- | --- |
| `ExecuteCatalogTx`、`ApplyMigration` | DDL・認証と権限・マイグレーション | 各文の権限（マイグレーションは `admin`）で実行できる | 各文の権限（マイグレーションは `admin`）で実行できる | 断る（Meta Shard は単一テナントの外にあるため） |
| `StartJob` | DDL ジョブ・単一パーティションまたは全テナント横断の DML ジョブ | 各文の権限（DML ジョブでは枠占有対象の `JOB` 権限を含む）で登録できる | DDL ジョブ（`TENANT KEY` 付き対象を含む。対象名前空間の `ALTER` 権限で可）および非テナント対象の DML ジョブを登録できる。`TENANT KEY (T)` 対象の DML ジョブ（`tenant = (T, id)` 指定および `START JOB CROSS TENANT`）は断る | `tenant = (T_jwt, id_jwt)` の単一テナント DML ジョブだけを（対象の DML 権限と `JOB` 権限があれば）登録できる。別テナントまたは `tenant` 省略は断る |
| `ControlJob` | 登録済みジョブの状態操作（`PAUSE` / `RESUME` / `KILL JOB`） | `tenant` 指定で単一テナント DML ジョブ、`tenant` 省略で非テナントジョブ（DDL ジョブ・非テナント DML ジョブ・横断 DML ジョブ）を（DDL ジョブは対象名前空間の `ALTER`、DML ジョブは対象権限＋`JOB`、マイグレーション紐付きは `admin` があれば）操作できる | `tenant` 省略の DDL ジョブ（`TENANT KEY` 付き対象を含む。対象名前空間の `ALTER` または `admin`、マイグレーション紐付きは `admin`）および非テナント対象の DML ジョブを操作できる。`tenant = (T, id)` 指定と `TENANT KEY (T)` 横断 DML ジョブ（非 `admin`）は断る | `tenant = (T_jwt, id_jwt)` の単一テナント DML ジョブだけを（対象の DML 権限＋`JOB` 権限、または `admin` があれば）操作できる。別テナントまたは `tenant` 省略は断る |
| `Consume` | `TENANT KEY` Stream 上の Consumer、または `TENANT KEY` Queue（テナント型 `T`） | `SubscribeInit.tenant` 省略ですべてのテナントのイベントを、指定でその単一テナントのイベントを受け取る | 断る（未処理イベントの有無によらず静的に判定する） | `SubscribeInit.tenant = (T_jwt, id_jwt)` を指定したときだけ（`CONSUME` 権限があれば）その単一テナントのイベントを受け取る。`tenant` 省略または別テナントは断る |
| `Consume` | グローバル Stream 上の Consumer またはグローバル Queue | `SubscribeInit.tenant` 省略で受け取る（`tenant` 指定は `INVALID_REQUEST`） | `SubscribeInit.tenant` 省略で受け取る（`ANY TENANT` は不要） | 断る（Global Shard は単一テナントの外にあるため） |
| `Extend` | `delivery`（Consumer / Queue）または `scheduled`（Stream / Queue） | `TENANT KEY` 対象（テナント型 `T`）およびグローバル対象の期限を（対象権限があれば）延長できる | グローバル対象の期限だけを（対象権限があれば）延長できる。`TENANT KEY` 対象は断る | `tenant = (T_jwt, id_jwt)` の `TENANT KEY` 対象だけを（`delivery` は `CONSUME`、`scheduled` は `EMIT` 権限があれば）延長できる。別テナントまたはグローバル対象は断る |
| `Pull`、`Consume`（[`TASK`](tasks.ja.md#pullconsumerenew)、実装する各 Milestone 以降） | `TENANT KEY` `TASK`（テナント型 `T`）またはグローバル `TASK` | `TENANT KEY` `TASK` は `tenant` 省略ですべてのテナントの仕事を、指定でその単一テナントの仕事を受け取る。グローバル `TASK` は `tenant` 省略で受け取る（`tenant` 指定は `INVALID_REQUEST`） | グローバル `TASK` を `tenant` 省略で受け取る（`ANY TENANT` は不要）。`TENANT KEY` `TASK` は断る | `tenant = (T_jwt, id_jwt)` を指定した `TENANT KEY` `TASK` だけを（`CONSUME` 権限があれば）受け取る。`tenant` 省略・別テナント・グローバル `TASK` は断る |
| `Renew`（[`TASK`](tasks.ja.md#pullconsumerenew)、実装する Milestone 以降） | `TASK` の貸出（項目ごとに `task` と任意の `tenant`） | `TENANT KEY` `TASK`（テナント型 `T`）およびグローバル `TASK` の期限を（`CONSUME` 権限があれば）延長できる | グローバル `TASK` の期限だけを（`CONSUME` 権限があれば）延長できる。`TENANT KEY` `TASK` は断る | `tenant = (T_jwt, id_jwt)` の `TENANT KEY` `TASK` だけを（`CONSUME` 権限があれば）延長できる。別テナントまたはグローバル `TASK` は断る |
| `Control` | クエリ・`Watch`・クラスタ・Consumer・Queue・Outbox・Background | 各文の権限（対象の `PAUSE`、`DROP OUTBOX { FROM \| TO } TENANT` ではそのテナント型の `ANY TENANT` と `PURGE`、または `admin`）で実行できる | 各文の権限（対象の `PAUSE` または `admin`。非 `admin` の `DROP OUTBOX { FROM \| TO } TENANT` は断る）で実行できる | 断る |
| `Clone` | インスタンス全体の物理複製 | `admin` ロールがあれば実行できる | `admin` ロールがあれば実行できる | 断る（インスタンス全体のため） |

* 断る場合は、`PERMISSION_DENIED` を返す。
* `Consume` は、配信するイベントを認証情報によって黙って絞らない（`TN-3`）。どの範囲のイベントを購読するかは `SubscribeInit.tenant` の有無だけで決まる。`TENANT KEY` 付きの Consumer または Queue では、`SubscribeInit.tenant` を省略した場合は全テナントの共通購読となり（テナント非束縛かつテナント型 `T` に対する `ANY TENANT` と対象の `CONSUME` 権限が必須）、`SubscribeInit.tenant = (T, id)` を指定した場合は担当 Tenant Shard 1 つに直結してその単一テナントのイベントだけを配信する（非束縛の `T` に対する `ANY TENANT` または `(T, id)` に縛られた JWT と、対象の `CONSUME` 権限が必須。`FENCE TENANT` 中もストリームは切断せず一時的に配信対象から外し、`UNFENCE TENANT` 後に自動再開する）。購読の途中で必要な権限が取り消された場合はストリームを `PERMISSION_DENIED` で切る。
* `Extend` は、`receipt` の照合より前にカタログ上で対象の存在・パーティション軸の一致・対象権限（`delivery` は Consumer / Queue の `CONSUME`、`scheduled` は Stream / Queue の `EMIT`）・認証情報のスコープ（テナント非束縛では `TENANT KEY` 対象のテナント型に対する `ANY TENANT`、テナント束縛 JWT `(T_jwt, id_jwt)` ではリクエストの `tenant` が `(T_jwt, id_jwt)` に一致すること）を静的に確かめる（[配信と順序](consumers.ja.md#receipt)、[未可視イベントの `receipt` と `EXTEND`](streams.ja.md#未可視イベントの-receipt-と-extend)）。
* `ControlJob` は、権限を登録・実行した認証情報本人かどうか（所有者）ではなく現在のロールの権限だけで判断する。`tenant = (T, id)` 指定時は入口のスコープ検査（非束縛の `T` に対する `ANY TENANT`、または `(T, id)` に縛られた JWT）を確かめ、宛先スコープ内のジョブに対する操作権限を持たない場合はそのスコープの `system.jobs` の閲覧権限があれば `PERMISSION_DENIED`、なければ存在しない ID と同じ `OBJECT_NOT_FOUND` を返す（[状態と操作](jobs.ja.md#状態と操作)、[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。`Control` の文はいずれもインスタンス・シャード横断のためテナント非束縛の認証情報のみが実行でき（テナントに縛られた JWT はロールにかかわらず入口で `PERMISSION_DENIED`）、文ごとに対象オブジェクトの `PAUSE` 権限または `admin` ロールだけを直接確かめ、`KILL QUERY` および `KILL WATCH` を含む `admin` 専用の文では非 `admin` からの呼び出しを対象の有無によらず入口で `PERMISSION_DENIED` とする（[`system.queries` と `KILL QUERY`](system-views.ja.md#systemqueries-と-kill-query)、[`system.watches` と `KILL WATCH`](system-views.ja.md#systemwatches-と-kill-watch)）。

### 対話型トランザクションでの指定

```sql
BEGIN [CATALOG | [READ ONLY] [FOR TENANT [<型名>] '<テナント ID>']];
COMMIT;
ROLLBACK;
```

```sql
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  UPDATE invoices SET status = 'PAID' WHERE id = $invoice_id;
  EMIT INTO invoice_paid (invoice_id, amount) VALUES ($invoice_id, $amount);
COMMIT;
```

* この 3 つは `osmia sql` への指示であり、SQL としてサーバーに送られることはない。`osmia sql` は、`BEGIN` で Global Shard の `Transaction` RPC を、`BEGIN FOR TENANT <型名> '<テナント ID>'` で指定テナントの `Transaction` RPC を開始し（`READ ONLY` を付けた場合は `BeginTx.read_only = true` の[読み取り専用のトランザクション](transactions.ja.md#読み取り専用のトランザクション)として開始し）、`COMMIT` または `ROLLBACK` でそれを終える。また、`BEGIN CATALOG` は後続の即座に完了する DDL・認証と権限の文をクライアント側で溜め、`COMMIT` で 1 回の `ExecuteCatalogTx` として原子的に確定する（`ROLLBACK` は溜めた文を破棄し、`START JOB` は `BEGIN` / `BEGIN CATALOG` の外で単発の `StartJob` として送る。[API](api.ja.md)、[CLI](cli.ja.md#osmia-sql)）。`<型名>` はテナント型の名前（`<名前空間>.<型名>`、または `public` の `<型名>`）で書き、テナント ID は正規形式の文字列リテラルで書く。`<型名>` を省いた場合は、`type` を空にしたリクエストとして送る（[テナント ID](#テナント-id)）。
* サーバーに `BEGIN`、`COMMIT`、`ROLLBACK` を送った場合はエラー（`INVALID_REQUEST`）とし、`ExecuteTx`、`Transaction`、`ExecuteCatalogTx`、または `StartJob` の API を使うよう伝える。
* テナントは、トランザクションの開始時に一度だけ指定する。接続ごとの変数としてテナントを途中で切り替える仕組みは設けない。

## リンクとテナント

[リンク](tables.ja.md#リンク)は、「読み取り専用の単方向パス導出（既定の `LINK`）」を基底とし、同一合意シャード内のテーブルどうしにだけ「書き込み時・削除時の参照整合性強制（`LINK ... ENFORCED`）」を加算できる構造とすることで、2 相コミットや別シャードへの散布読み取りを一切起こさないまま全ストアと `SHARED` テーブルをまたぐ型付きパス参照を提供する。

| 参照元（子） → 参照先（親：テーブル） | 既定の非強制 `LINK` | `LINK ... ENFORCED` | 理由 |
| --- | --- | --- | --- |
| `TENANT(T)` → `TENANT(T)`（同一テナント型） | 可（Table・Stream・Queue） | 可（Table のみ） | 同一 Tenant Shard・同一テナント内に閉じる |
| `TENANT(T)` → `SHARED` | 可（Table・Stream・Queue） | 不可 | 親の削除検査に全 Tenant Shard 横断が要るため（読み取りはローカル `RefKV` で完結） |
| `SHARED` → `SHARED` | 可（Table） | 可（Table） | Global Shard で合意し、両方 `RefKV` に投影される |
| `GLOBAL` → `GLOBAL` | 可（Table・Stream・Queue） | 可（Table のみ） | 単一 Global Shard 内に閉じる |
| `GLOBAL` → `SHARED` | 可（Table・Stream・Queue） | 可（Table のみ） | どちらも単一 Global Shard で書き込み合意されるため 2PC なしで強制でき、`GLOBAL` 側の索引は `RefKV` に投影しなくてよい |
| `SHARED` → `GLOBAL` | 不可 | 不可 | `SHARED` 表はテナントおよび `RefKV` から読まれるが、`GLOBAL` 表は非公開かつ `RefKV` に存在しないため（可視性の逆転） |
| 異なるテナント型 `TENANT(T)` → `TENANT(T')`、`TENANT` ↔ `GLOBAL`、`SHARED` → `TENANT` | 不可 | 不可 | パーティションと可視性の境界をまたぐため（他軸参照は `EMIT ASYNC INTO` で連携した自分の軸の写しテーブルへ `LINK` を張る） |

* 上の表で不可とした定義（ならびに Stream・Queue 上の `LINK ... ENFORCED`）は、`CREATE` / `ALTER` の時点でエラー（`INVALID_REQUEST`）とする。
* **書き込み：** `TENANT KEY` テーブルの [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)（および廃止前の強制リンク）検査は、書く行と同じテナントの中で指す行を探す。他のテナントにだけあるキー値は、エラー（`REFERENCE_VIOLATION`）とする。
* **たどる読み取り：** `TENANT KEY` を宣言したオブジェクトの行・イベントから `TENANT(T)` テーブルへの [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（および廃止前のリンク）を呼ぶと、常にその行・イベントと同じテナント区画の中で対象を物理隔離して読む（`@<table><key>` に別テナントにのみ存在するキー値を渡した場合も `TENANT_MISMATCH` にはせず、不在として `NULL` を返す）。そのため、`CROSS TENANT` クエリで参照しても、テナントをまたいで別のテナントの行につながることはない。TN-1（[不変条件](architecture.ja.md#不変条件)）は、この構造で守られる。
* `PURGE TENANT` は、`FOREIGN KEY` およびリンクを確かめず、それらが `PURGE TENANT` を止めることはない。`TENANT` テーブルを対象とする `FOREIGN KEY` は 1 つのテナントの中に閉じており、テナントの外の行がテナントの中の行を指すことはないためである。
* **Milestone 57 / 58 における `@<table><key>`・`FOREIGN KEY`・`TASK` `CANCEL IF ABSENT` のスコープ対応：**
  * **候補キー参照 [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)（参照先は `TABLE` のみ）：** `TENANT(T) → TENANT(T)`（同一テナント型・同一テナント区画内隔離）、`TENANT(T) → SHARED`（ローカル `RefKV` 1 点引き）、`SHARED → SHARED`、`GLOBAL → GLOBAL`、および `GLOBAL → SHARED` のみ可とし（クエリ・DML では `EVENT`・`TASK`・`TABLE`・Stream・Queue の行から呼べる。`tenant = (T, id)` を指定した文は、起点の行の種類や `FROM` の有無によらず、`TENANT(T)` からの参照として扱う。`SHARED` テーブルの `SET ttl` からは `SHARED` テーブルのみ可）、それ以外の組み合わせ（異なるテナント型、`TENANT → GLOBAL`、`SHARED → GLOBAL`、`GLOBAL / SHARED → TENANT`）はバインド時に `INVALID_REQUEST` とする。
  * **[外部キー制約 `FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)（親子とも `TABLE` のみ）：** 同一合意シャード内に閉じる `TENANT(T) → TENANT(T)`、`SHARED → SHARED`、`GLOBAL → GLOBAL`、および `GLOBAL → SHARED` のみ可とし、それ以外は `INVALID_REQUEST` とする。
  * **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) の区画配置と `CANCEL IF ABSENT`：** `EVENT` と `TASK` は `TENANT KEY (<列>)` の有無によって各 Tenant Shard または Global Shard の単一区画に属し、`FOREIGN KEY` は持てない（`LINK` も持たない。旧 `LINK` は Milestone 58 で全体から撤去する）。`TASK` の [`CANCEL IF ABSENT (@[<schema>.]<table><<pk_cols>>(<列>, ...), ...)`](tasks.ja.md#親がないときcancel-if-absent) は親 `TABLE` の `PRIMARY KEY` のみを対象とし、`TENANT(T) → TENANT(T)`（同一テナント型）、`TENANT(T) → SHARED`、`GLOBAL → GLOBAL`、および `GLOBAL → SHARED` を許可し、それ以外を `INVALID_REQUEST` とする。異なるテナントや別シャードと連携するときは、仕事を自区画の `TASK` に置いてワーカーが相手区画へ冪等に書きに行く（[シャードを跨ぐ仕事](tasks.ja.md#シャードを跨ぐ仕事)）。

## `TRUNCATE` と `PURGE`

```sql
TRUNCATE TABLE <テーブル>;
TRUNCATE STREAM <stream>;
TRUNCATE QUEUE <queue>;
PURGE TENANT [FORCE];
```

```sql
-- トランザクションが対象とするテーブル・Stream・Queue のデータを消す
TRUNCATE TABLE invoices;
TRUNCATE STREAM invoice_paid;
TRUNCATE QUEUE payment_retries;

-- 未処理イベントと送信 Outbox が空であることを確かめて、リクエストの tenant が指すテナントを消す
PURGE TENANT;

-- 未完了のイベントや送信 Outbox ごと強制的にテナントを消す（24 時間以内の物理消去対象）
PURGE TENANT FORCE;
```

* `TRUNCATE TABLE`、`TRUNCATE STREAM`、`TRUNCATE QUEUE` は、そのトランザクションが対象とする 1 パーティション内のデータだけを消す（全テナントを一括で消す操作は持たない）。
  * テナント `(T, id)` を指定したトランザクションでは、同じテナント型 `T` を `TENANT KEY` に宣言したテーブル・Stream・Queue について、そのテナント `id` のデータだけを消す（異なるテナント型のオブジェクト、非テナントテーブル、グローバル Stream・Queue への実行は `INVALID_REQUEST`）。
  * テナントを指定していないトランザクション（Global Shard）では、`TENANT KEY` を宣言していない非テナントテーブル（`GLOBAL` および `SHARED`）の行、およびグローバル Stream・グローバル Queue のイベントだけを消す（`TENANT KEY` を宣言したオブジェクトへの実行は `INVALID_REQUEST`）。
* `TRUNCATE TABLE` は、採番のカウンタを戻さない。
* `TRUNCATE TABLE` と `PURGE TENANT [FORCE]` は、行を 1 つずつ読まずに範囲を一括で消す。そのため、解約したテナントの消去で、テーブルを列挙して先に `DELETE` する必要はない。
  * 外部ストレージの実体（S3 のオブジェクトなど）を持つアプリでは、グローバルな解約用 Queue のワーカーがテナントシャードで `PURGE TENANT;` を確定してその `stamp` を受け取り、続けて Global Shard で `after_stamp` 付きでグローバルな遅延削除 Queue への `EMIT INTO ... VISIBLE AFTER` と `ACK` を 1 トランザクションで確定し、`--backup-retention` 以上待ってから物理削除する。具体的な手順は[外部ストレージの実体を持つ行の扱い](tables.ja.md#外部ストレージの実体を持つ行の扱い)を参照する。
* 他のテーブルの[**外部キー制約（`FOREIGN KEY`）**](tables.ja.md#外部キー制約foreign-key)または**強制リンク**（`LINK ... ENFORCED`、Milestone 58 で廃止）が指すテーブルの `TRUNCATE TABLE` は、エラー（`DEPENDENTS_EXIST`）とする（[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) や既定の非強制 `LINK` は `TRUNCATE TABLE` を止めない）。`metadata` は、行の削除と同じく、`FOREIGN KEY` では `objectType = "CONSTRAINT"`・`objectName = "<子スキーマ>.<子テーブル>.<制約名>"`、旧強制リンクではその強制リンクを示す（[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)、[リンクの検査](tables.ja.md#リンクの検査)）。ただし、同じトランザクションが、`FOREIGN KEY`（および強制リンク）で指している子テーブルのそれぞれを先に `TRUNCATE TABLE` していれば、成功する。その `TRUNCATE TABLE` の範囲は、このテーブルの範囲を含み、その後に、その子テーブルへ行を書いていてはならない。
  * 例：テストのためにデータを空にする場合は、子のテーブルを先に、親のテーブルを後に `TRUNCATE TABLE` する。
* `TRUNCATE STREAM` はまだ見えていないイベントとその Stream の Consumer の DLQ にあるイベントも消し、`TRUNCATE QUEUE` は待機・処理中の可視イベント、まだ見えていないイベント、および DLQ イベントを一括で消して有効だった `receipt` を失効させる（他シャードや自シャードの送信 Outbox に残っている未配送の `EMIT ASYNC INTO` イベントまでは消さない）。
* **`PURGE TENANT [FORCE]` の対象・権限・ドレイン確認・消去範囲：**
  * 対象テナントはリクエストの `tenant = (T, id)` だけで決まる（`tenant` を省いたリクエスト・読み取り専用トランザクション・`EXPLAIN` 付きは `INVALID_REQUEST`）。実行には対象テナントへの到達スコープ（テナント非束縛、または `(T, id)` に縛られた JWT）と対象テナント型 `T` の `PURGE` 権限を要し（非束縛認証情報では `ANY TENANT` は不要。[権限](security.ja.md#権限)）、コミットの時点で権限が `REVOKE` されていればアボートする。
  * **`FORCE` を付けない場合（既定）：** `PURGE TENANT` を実行する時点の**トランザクション内状態**（同じトランザクションの前の文で行った `ACK`、`TERM`、`CANCEL`、`DELETE FROM dead_letters()` を反映し、かつ同じトランザクションの前の文で行った `EMIT`、`EMIT ASYNC INTO`、`INSERT INTO dead_letters()` も含めた状態）において、当該テナントに次の未完了イベントが 1 件も残っていないことを確かめる。
    1. いずれかの Consumer または Queue の未処理イベント（待機・配信中・再配信待ち・先送り待ち）：`pendingCategory = 'pending'`
    2. いずれかの Consumer または Queue の DLQ にあるイベント：`pendingCategory = 'dlq'`
    3. いずれかの Stream または Queue のまだ見えていない時刻指定イベント：`pendingCategory = 'scheduled'`
    4. 当該テナントが発行し、まだ宛先へ配送完了していない送信 Outbox（[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）のイベント：`pendingCategory = 'outbox'`
  * 上の `1` → `2` → `3` → `4` の固定順で検査し、1 件でも残っている場合は、退会通知や最終精算イベントを送り切る前に消してしまう事故を防ぐため、エラー（`TENANT_NOT_DRAINED`、`metadata` に最初に見つかった分類の `pendingCategory` とその件数 `pendingCount` を設定する。[エラー](api.ja.md#エラー)）でトランザクション全体をアボートする。
  * **`FORCE` を付けた場合：** 上の検査を行わず、残っている未処理イベント・DLQ・未可視イベント・送信 Outbox を含めて即座に消去する。`PURGE TENANT` および `PURGE TENANT FORCE` は当該テナントの冪等キー記録と受信側 Outbox 重複排除記録（`inbox_dedup` および現存する各時間バケットの `retired_dedup` 範囲）も範囲削除し、コミット時に監査イベント（`tenant_type`・`tenant` 付き）を出力するとともに、24 時間以内の完全な物理消去（`SE-8`。[消したデータが残る時間](operations.ja.md#消したデータが残る時間)）を守る（`TX-6` と `EV-11` の重複排除はいずれもそのテナントの `PURGE TENANT` までを有効範囲とする）。
  * `PURGE TENANT` が消去する対象は次のとおりである。
    * そのテナント型を `TENANT KEY` に宣言した全テーブルの該当テナントの行（[列指向ストレージ](columnar-storage.ja.md)の投影を含む）
    * そのテナント型を `TENANT KEY` に宣言した全 Stream・全 Queue の該当テナントのイベント（まだ見えていないイベント、Consumer・Queue の未決着イベント、DLQ イベントを含む）と、Consumer・Queue の配信状態
    * 当該テナントが発行元の未配送の送信 Outbox エントリ、および当該テナント宛ての受信側 Outbox 重複排除記録
    * テナントごとの採番のカウンタ（`AUTO_INCREMENT`）
    * テナントごとの監視指標（[`system.tenant_stats`](system-views.ja.md#systemtenant_stats) のそのテナントの過去の区切りと進行中の集計を含む。`PURGE TENANT` をコミットしたトランザクション自身と、それより前のスナップショットで開始した操作も記録しない）
    * そのテナントの冪等キー
    * そのテナントを指定して登録したジョブ（強制終了して、記録を消す）と、全テナント横断の DML のジョブがそのシャードに持つそのテナントの途中の進捗位置（横断ジョブ自体は止めない。[処理のしかた](jobs.ja.md#処理のしかた)）
* 削除したイベントは、Replay でも、再投入でも現れない。処理中のイベントおよびまだ見えていないイベントの `receipt` は無効になり、決着と `CANCEL` は拒否される（`RECEIPT_INVALID`）。なお、他シャード（または Global Shard）がコミットしていた `EMIT ASYNC INTO` のイベントが `PURGE TENANT` の後に到着した場合、DB はテナントの事前登録テーブルを必須とせず受信重複排除記録も消去済みであるため新しいイベントとして格納される。削除済みテナントへの遅延到着イベントを業務上無視したい場合は、受信ワーカー側でプロフィール行などの存在を確かめて `ACK` で捨てる。
* `PURGE TENANT` は、そのテナントの Fence 状態（[`FENCE TENANT` と `UNFENCE TENANT`](#fence-tenant-と-unfence-tenant)）を消さない。
* `TRUNCATE` と `PURGE TENANT` は、読んだ範囲を持たず、コミットの時点のデータを消す（[競合の条件](transactions.ja.md#競合の条件)）。消す量は、トランザクションの書き込みの上限に数えない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* どちらも、他の操作と同じトランザクションで確定できる。
* `TRUNCATE TABLE` と `PURGE TENANT` は、消すキーの範囲を、そのコミットのエントリで消す。消し方と、それより前のスナップショットからの読み取りは、[スナップショットと範囲の削除](architecture.ja.md#スナップショットと範囲の削除)にある。
* `TRUNCATE` と `PURGE TENANT` が消したデータは、すぐには、ディスク、WAL、バックアップから消えない。消えるまでの上限は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)にある。
* **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) に対する `TRUNCATE` および `PURGE TENANT`：**
  * `TRUNCATE EVENT <event>` は対象 1 区画のイベントを未写し分も含めてすべて消去する（購読側 `TASK` の写し位置は巻き戻さず、未写しで消えた件数を欠け記録に残す。[`ON EVENT` の写し方](tasks.ja.md#on-event-の写し方)）。
  * `TRUNCATE TASK <task> [FORCE]` は対象 1 区画のすべての行と控えを消去し、有効な `receipt` を失効させる（`ON EVENT` の写し位置と、定期の「最後に数えた予定の時刻」は維持する）。`FORCE` なしでは、終結していない行（`'PENDING'`・`'CANCELLING'`・`'FAILED'`・`'DEAD'`）が 1 行でもあれば `INVALID_STATE` で拒否する（[利用者の文](tasks.ja.md#利用者の文)）。
  * `FORCE` を付けない `PURGE TENANT` は、`TASK` と `EVENT` について **`'active'`（`'PENDING'`・`'CANCELLING'`・`'FAILED'`）→ `'dead'`（`'DEAD'`）→ `'unexpanded'`（`ON EVENT` の `TASK` がまだ写していないイベント）** の固定順で未完了件数を検査し、1 件でも残っていれば `TENANT_NOT_DRAINED`（`pendingCategory` と `pendingCount` 付き）でアボートする（旧配信と並存する移行期間中は、現存する旧分類の検査の後にこの順で検査する）。`PURGE TENANT [FORCE]` は当該テナントの `EVENT`、ならびに全 `TASK` の行・値の控え・`ON EVENT` の写し位置・定期発火の記録もすべて範囲削除するが、減らない遮断世代番号 **`fence_epoch` は `PURGE TENANT` の後も保持する**（[`FENCE TENANT` と `PURGE TENANT`](tasks.ja.md#fence-tenant-と-purge-tenant)）。

## `FENCE TENANT` と `UNFENCE TENANT`

```sql
FENCE TENANT [REPLACE <式> | FORCE];
UNFENCE TENANT [FORCE];
```

```sql
FENCE TENANT;
FENCE TENANT REPLACE $fence_id;
FENCE TENANT FORCE;
UNFENCE TENANT;
UNFENCE TENANT FORCE;
```

単一テナントの上書き復元（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import)）や保守の間、リクエストの `tenant` で指定した 1 つのテナントに対する通常の読み書きと配信をその担当 Tenant Shard 上で一時的に遮断し、`fence_token` を持つ操作だけを通す（他のテナントと Global Shard には影響しない）。

* 対象テナントはリクエストの `tenant = (T, id)` だけで決まる（`tenant` を省いたリクエスト・読み取り専用トランザクション・`EXPLAIN` 付きは `INVALID_REQUEST`）。
* 実行には対象テナントへの到達スコープ（テナント非束縛、または `(T, id)` に縛られた JWT）と対象テナント型 `T` の `FENCE` 権限を要し（非束縛認証情報では `ANY TENANT` は不要。[権限](security.ja.md#権限)）、コミットしたときは対象テナント（`tenant_type`・`tenant`）を含む監査イベントを出力する（[監査](security.ja.md#監査)、[監査](errors-and-logs.ja.md#監査)）。
* **`fence_token` の正規形式・公開識別子 `fence_id`・`FENCE TENANT` の振る舞い：**
  * `fence_token` の値は、接頭辞 `osmia_fence_` に 32 バイト（256 ビット）の暗号論的乱数のパディングなし RFC 4648 base64url 符号化（`[A-Za-z0-9_-]{43}`、末尾文字の未使用下位 2 ビットが `0` である正規形のみ）を続けた固定 55 バイトの ASCII 文字列とする（[`osmia auth keygen --fence`](cli.ja.md#osmia-auth)、[`osmia import --replace`](cli.ja.md#osmia-export-と-osmia-import)、または[公式 SDK](sdk.ja.md#接続認証機能レベル)がトランザクション開始前に手元で生成する。認証トークンや JWT とは接頭辞で区別される）。リクエスト（[gRPC サービス定義](api.ja.md#grpc-サービス定義)）に空でない `fence_token` を指定し、かつこの正規形式を満たさない場合は、エラー（`INVALID_VALUE`）とする。
  * `FENCE TENANT` を実行するトランザクション（`ExecuteTxRequest` または対話型 `BeginTx`）は、リクエストの `fence_token` に正規形式の値を必ず指定して送る（空の場合、または先頭以外のステップに `FENCE TENANT` を置いた場合は `INVALID_REQUEST`）。DB はトランザクションの中で `fence_token` を生成せず、文の結果の行も返さない（`FENCE TENANT` と `UNFENCE TENANT` はいずれも 0 行を返し、[冪等キー](transactions.ja.md#冪等キーidempotency_key)による再送でも同じ応答を返す）。
  * サーバーは新たに遮断を設定するとき、または異なる `fence_token` へ置き換えるときに、公開識別子 **`fence_id`（`UUID`、秘密ではない）** を新規採番して遮断状態に永続化する。現在の `fence_id` は [`system.tenant_fences`](system-views.ja.md#systemtenant_fences) の `fence_id` 列、および遮断中テナントへの不一致アクセスを拒否する `TENANT_FENCED` エラーの `metadata`（`fenceId`、`tenantType`、`tenant`。[エラー](api.ja.md#エラー)）で返されるため、`system.tenant_fences` の閲覧権限を持たない `FENCE` 単独ロールでも現在の `fence_id` を確認できる。
  * **3 つの取得・交代条件：**
    1. **`FENCE TENANT`（句なし）：** 対象テナントが現在未遮断である場合、またはすでにリクエストと同じ `fence_token` で遮断中である場合にのみ成功する（すでに同じ `fence_token` で遮断中の場合は `fence_id` を変えずにそのまま遮断状態を維持する）。別の `fence_token` で遮断中の場合はエラー（`TENANT_FENCED`、`metadata` に現在の `fenceId` 付き）とする。
    2. **`FENCE TENANT REPLACE <式>`（観測した遮断の条件付き引継ぎ）：** `<式>` は `UUID` の式（`NULL` は `INVALID_VALUE`）とし、対象テナントが現在遮断中であり、かつ現在の `fence_id` が `<式>` の値と一致するときだけ新しい `fence_token`（および新しい `fence_id`）へ置き換える。現在未遮断である場合（`fenceId` なしの `TENANT_FENCED`）またはすでに別の保守者が交代して `fence_id` が変わっている場合（新しい `fenceId` 付きの `TENANT_FENCED`）は拒否されるため、並行する別の復元・保守を誤って奪取しない。
    3. **`FENCE TENANT FORCE`（緊急強制奪取）：** 現在の遮断有無や `fence_id` にかかわらず無条件に新しい `fence_token` へ置き換える（`UNFENCE TENANT FORCE` と対称の緊急操作）。
  * 新しい `fence_token` で遮断を設定または置き換えると、前の `fence_token` はコミットと同時に無効になり、そのテナントで現在配信中（`'INFLIGHT'`）だったすべてのイベントは同じコミットで `receipt` を無効化して配信回数（`deliver_count`）を `1` 戻したうえで待機（`'PENDING'`）へ戻し（運用遮断によって `max_deliver` を消費して DLQ へ落ちることがないようにする）、前の `fence_token` に束縛されていた未完了の単一テナント DML ジョブがあれば束縛ダイジェストを消去して `RUNNING` のものを `PAUSED` に静止させる。また、単独 1 ステップの `FENCE TENANT [REPLACE <式> | FORCE]`（および `PURGE TENANT [FORCE]` を伴うトランザクション）は、暴走テナントの緊急遮断のため担当シャードの [`DISK_FULL`](operations.ja.md#ディスクの空きと書き込みの失敗) 中も受け付ける。呼び出し側が新しく生成した `fence_token` を添えて先頭の `FENCE TENANT`（既存遮断引継ぎ時は `FENCE TENANT REPLACE $fence_id`）と後続の `PURGE TENANT FORCE` を同じ一括トランザクションに並べることで、遮断取得（または旧遮断の条件付き失効）と途中データの消去を原子的に確定でき、通信断による自動やり直しでも手元の `fence_token` が失われない。
  * DB は `fence_token` の SHA-256 ダイジェストだけを永続化し、平文の値そのものはディスク・WAL・バックアップ・システムビュー・冪等キーの応答記録・エラー・ログに一切残さない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。
* **`UNFENCE TENANT` の振る舞い：**
  * 対象テナントの Fence 状態を解除する。トランザクションの最終ステップ（1 ステップ単独、または対話型 `Transaction` の最後の `TransactionRequest.execute` を含む）にだけ置くことができ、後ろに別のステップが続く場合はエラー（`INVALID_REQUEST`）とする。Fence されていないテナントに対する実行は、エラー（`INVALID_STATE`）とする。
  * `FORCE` を付けない場合は、リクエストの `fence_token` が現在の有効な値と一致するときだけ受け付け（省略または不一致はエラー `TENANT_FENCED`）、かつ現在の遮断トークンに束縛された未完了（`RUNNING`、`PAUSED`、または `FAILED`）の単一テナント DML ジョブが残っていないことを確かめる。該当する未完了の保守ジョブが残っている場合は、完了または `KILL JOB` の前に誤って遮断を解いて本番通信や配信と衝突させる事故を防ぐため、エラー（`JOB_IN_PROGRESS`、`jobId` にそのジョブ ID）でアボートする（遮断前に登録され `TENANT_FENCED` で止まっていた遮断トークン非束縛のジョブ、および `FENCE TENANT REPLACE / FORCE` で束縛が解除されて `PAUSED` になった旧遮断のジョブは解除を妨げず、解除後に `RESUME JOB` で再開できる）。
  * `FORCE` を付けた場合は、`fence_token` を省略して解除できる（途中失敗した復元や保守の手動解除に使う。空でない `fence_token` を指定した場合は下の厳格照合に従う）。このとき、遮断トークンに束縛されていた未完了の単一テナント DML ジョブがあれば、同じコミットで束縛ダイジェストを消去し、`RUNNING` のものは `PAUSED` に静止させてから遮断を解く。
* **非空 `fence_token` の常時厳格照合と Fence 中の影響範囲：**
  * **非遮断時を含む厳格照合：** 単一テナントの `Query`・`Watch`・`ExecuteTx`・`Transaction`・`StartJob`・`ControlJob`（`PAUSE JOB` / `KILL JOB` に空でない `fence_token` を指定した場合を含む）に空でない `fence_token` が指定されている場合、**先頭ステップが `FENCE TENANT` である書き込みトランザクション**（対話型 `Transaction` では `BeginTx.read_only = false` の最初のステップまたは空コミット時点）および**[冪等キー](transactions.ja.md#冪等キーidempotency_key)の同一 `fence_token` ダイジェスト再生（現在別トークンで遮断中でない場合）**を除き、対象テナントが**現在もその `fence_token` で遮断中でなければ（すでに `UNFENCE` されて未遮断になっている場合を含め）常に文や登録を一切実行せず `TENANT_FENCED` で拒否する**。これにより、ネットワークで遅延した古い保守リクエストや保守ジョブが遮断解除後の通常稼働へ混入する事故を構造的に防ぐ。すべての RPC で認可・遮断・冪等キーの検査順序は **`Scope ∩ Role`（権限）→ `Fence`（遮断状態）→ `Idempotency`（記録済みキー照合）** に統一する。
  * **遮断中の不一致リクエスト拒否：** 対象テナントが Fence されている間、リクエストの `fence_token` が現在の有効な値と一致しないリクエスト（空の場合、および遮断前に `fence_token` なしで記録された冪等キーの再送を含む）は、先頭ステップが正規形式の `fence_token` を添えた `FENCE TENANT { REPLACE <式> | FORCE }` である書き込みトランザクション、先頭（かつ最終）ステップが `fence_token` 空の `UNFENCE TENANT FORCE` である書き込みトランザクション、ならびに空の `fence_token` で進行を止める `ControlJob` の `PAUSE JOB`・`KILL JOB` および `Control` の `DROP OUTBOX` を除き、すべて `TENANT_FENCED`（`metadata` に `tenantType`・`tenant`・`fenceId` 付き）で拒否する。`FENCE TENANT` がコミット・適用された時点で進行中だった当該テナントの対話型トランザクション（新しい `fence_token` と一致しないもの）は次のステップまたはコミットで `TENANT_FENCED` によりアボートし、待機中だった当該テナントの `Watch` ストリーム（新しい `fence_token` と一致しないもの）はただちに `TENANT_FENCED` で切断する（[`Watch` とウォーターマーク](api.ja.md#watch-とウォーターマーク)）。
  * **横断 `Query`：** ユーザーの `TENANT KEY` オブジェクト（テーブル・Stream・Queue・Consumer およびそれらの `unsettled_events()`・`scheduled_events()`・`dead_letters()`）を読む既定の `CROSS TENANT <query>` は、読む範囲に Fence 中のテナントが含まれる場合、中途半端な行を返さず対象を黙って絞ることもしないため、`TENANT_FENCED`（`metadata` に該当する `tenantType`・`tenant`・`fenceId` 付き）で失敗する（`WHERE` の `TENANT KEY` 列の等価・範囲条件でそのテナントが読む範囲から除かれていれば成功する）。保守中のテナントを明示的にスキップして稼働中の全テナントを走査したい場合（[定期実行の指針](streams.ja.md#create-stream)など）は、`CROSS TENANT EXCLUDING FENCED <query>` を使う（各シャードのスナップショット時点で Fence 中のテナントを、相関サブクエリ内を含め走査から除外する）。また、`system.*` システムビューだけを読む `CROSS TENANT <query>` は、Fence 中のテナントの遮断状態や滞留状況を運用者・[`osmia ui`](cli.ja.md#osmia-ui)・[`osmia import --dry-run`](cli.ja.md#osmia-import) から観測できるよう、Fence 中のテナントが存在しても `TENANT_FENCED` にはならずそのまま全行を返す。
  * **配信・決着・Outbox・バックグラウンド処理：** Fence 中のテナントは、担当 Tenant Shard の Consumer・Queue 配信対象およびラウンドロビン公平配分から一時除外され（単一テナント指定の `Consume` ストリームも切断せずに配信を一時保留し、`UNFENCE TENANT` で再開する。[配信と順序](consumers.ja.md#配信と順序)）、`Extend` RPC でそのテナントを指定したリクエストは `TENANT_FENCED` で拒否する。Fence 中のテナントが発行元の未配送 Outbox イベント（[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）は `UNFENCE TENANT` まで送信を保留し、他シャード（または自シャード）から Fence 中のテナント宛てに届いた Outbox 配送は宛先シャードが `TENANT_FENCED` で一時拒否して送信側 Outbox に留め、`UNFENCE TENANT` の後に自動再試行して配送する（宛先 Consumer・Queue の `max_deliver` は消費しない）。テーブルのバックグラウンド `TTL` は Fence 中のテナントをスキップして `UNFENCE TENANT` の後に再開する（[行の TTL](tables.ja.md#行の-ttl)）。Fence 中のテナントを `tenant` に指定した単一テナントの `StartJob` および `ControlJob` の `RESUME JOB` は、リクエストの `fence_token` が現在の有効な値と一致するときだけ受け付けてその SHA-256 ダイジェストをジョブ記録に束縛する（[登録](jobs.ja.md#登録)、[状態と操作](jobs.ja.md#状態と操作)）。各 DML ジョブの塊はコミット時点で対象テナントの Fence 状態を確かめ、遮断前に登録された単一テナントジョブ・全テナント横断 DML ジョブ・および交代で無効化された古い遮断トークンのジョブが Fence 中のテナントの塊を実行しようとした場合は、行を書き換えずに `TENANT_FENCED` で `FAILED` になって止まり、`UNFENCE TENANT` の後（単一テナントジョブでは現在の有効な `fence_token` を添えた遮断中の `RESUME JOB` でも可）にその塊から再開できる。
  * **永続性と状態移動：** Fence 状態は担当 Tenant Shard の永続状態の一部であり、再起動、リーダーの交代、シャードの移動・分割、`PIN TENANT` / `UNPIN TENANT` の後も保たれる。現在 Fence 中のテナントは [`system.tenant_fences`](system-views.ja.md#systemtenant_fences) と `osmia_fenced_tenants`（[監視指標](operations.ja.md#監視指標)）で確認できる。
* **[`TASK`](tasks.ja.md) に対する遮断（`fence_epoch` と元の期限までの待機）：** テナントごとに、`system.tenant_fences` とは独立した単調増加番号 `fence_epoch`（`UNFENCE TENANT` や `PURGE TENANT` の後も残る小さな記録）を持つ。新しい遮断が確定するたびに `fence_epoch` を `1` 増やすだけで（同一 `fence_token` の再送では増えない）、貸出件数によらず $O(1)$ で古い `TASK` の `receipt`（決着・`guards`・`Renew`）をすべて無効にし、貸出中だった `TASK` の行は**元の期限が過ぎるまで次の貸出（本処理・補償とも）を始めない期限待ち**（貸出中と同一扱い、`DISMISS TASK` は `INVALID_STATE`、期限到来時に配信・補償回数を 1 回だけ `1` 戻す）とする。遮断中は通常の配信・`ON EVENT` 写し・定期発火も止まり、有効な `fence_token` を付けた保守の `Pull` / `Consume` のみが仕事を受け取れる（[`FENCE TENANT` と `PURGE TENANT`](tasks.ja.md#fence-tenant-と-purge-tenant)）。

## テナントが関わる仕様

テナントの規則のうち、他の機能の仕様の一部として書いているものの索引である。

| 仕様 | 場所 |
| --- | --- |
| テナント型の定義（`CREATE TENANT TYPE`）と値域 | [テナント型](types.ja.md#テナント型) |
| パーティションをまたぐ非同期イベント発行（`EMIT ASYNC INTO`） | [パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) |
| テナントが異なるトランザクションどうしの競合 | [競合の条件](transactions.ja.md#競合の条件) |
| DDL は、テナントを指定したトランザクションに書けない | [DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション) |
| DML のジョブとテナント | [テナントと権限](jobs.ja.md#テナントと権限) |
| 冪等キーはテナントごとに一意 | [冪等キー](transactions.ja.md#冪等キーidempotency_key) |
| 自動採番はテナントごとに 1 から | [自動採番](tables.ja.md#自動採番) |
| テナントごとの容量の上限（`max_bytes_per_tenant`） | [`CREATE STREAM`](streams.ja.md#create-stream)、[`CREATE QUEUE`](queues.ja.md#create-queue) |
| テナントごとの公平な配信と `max_delivering_per_tenant` | [`CREATE CONSUMER`](consumers.ja.md#create-consumer)、[`CREATE QUEUE`](queues.ja.md#create-queue)、[公平スケジューラ](architecture.ja.md#ルーティング公平スケジューラ領域回収gc) |
| テナントごとの DLQ の再投入 | [再投入](consumers.ja.md#再投入) |
| テナント ID に使える文字 | [名前の規則](limits.ja.md#名前の規則) |
| JWT によるテナント型とテナント ID の固定 | [外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt) |
| テナント型に対する権限（`ON TENANT TYPE`） | [権限](security.ja.md#権限) |
| システムビューに見えるテナント | [システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲) |
| テナントごとの稼働量と負荷の統計 | [テナントの統計](system-views.ja.md#テナントの統計) |
| `(tenant_type_id, bucket_id, tenant_id)` のキー配置 | [キーの種類](architecture.ja.md#キーの種類) |
