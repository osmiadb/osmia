# テナント

テナントは、アプリのデータを物理的に分割・隔離する一番上の単位である。顧客、組織、ワークスペース、店舗、ギルドなど、分離して扱いたい単位ごとに[テナント型](types.ja.md#テナント型)（`CREATE TENANT TYPE`）を定義し、**テナント型とテナント ID の組** `(<名前空間>.<型名>, <テナント ID>)` で 1 つのテナントを識別する。

ID の空間はテナント型ごとに独立している（たとえば `(shop.shop_id, '1')` と `(account.customer_id, '1')` は別のテナントになる）。同じテナント型かつ同じテナント ID を持つテーブルの行と Stream のイベントは 1 つのテナントとして同じ Data Shard に同居し、単一シャードの ACID トランザクション、イベントの順序、公平な配信、容量の上限、遮断（Fence）、退会・解約時の一括削除（`PURGE TENANT`）は、すべてこの組ごとに働く。テナントの中でのイベントの処理の順序は、[順序キー](streams.ja.md#順序キー)で決める。異なるテナント（またはテナントなしのグローバル領域）の間は、2 相コミットを使わず [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) で疎結合につなぐ。

## 宣言

```sql
CREATE TENANT TYPE workspace_id AS UUID;
CREATE TYPE        invoice_id   AS UUID;

CREATE TABLE invoices (
  workspace_id workspace_id,
  id           invoice_id DEFAULT uuidv7(),
  number       INT64 AUTO_INCREMENT,
  amount       DECIMAL(12, 2),
  TENANT KEY (workspace_id),
  PRIMARY KEY (id)
);

CREATE STREAM invoice_paid (
  workspace_id workspace_id,
  invoice_id   invoice_id,
  amount       DECIMAL(12, 2),
  TENANT KEY (workspace_id)
);
```

* 通常テーブル、Append-Only テーブル、および Stream は、いずれも同じ構文 `TENANT KEY (<列>)` を 1 つまで持つ。`TENANT KEY` には、同じオブジェクトに定義された列を 1 つだけ指定する。
* `TENANT KEY` は、オブジェクトを作るとき（`CREATE TABLE`、`CREATE APPEND ONLY TABLE`、`CREATE STREAM`）にだけ宣言できる。後から足すことも、外すことも、列を変えることもできない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。通常テーブルでは `SHARED` と同時に宣言できない（`INVALID_REQUEST`）。Append-Only テーブルでは `TIME KEY`・`DEDUP KEY`・`SUBJECT KEY` の列と兼ねられない（[宣言と制約の規則](tables.ja.md#宣言と制約の規則)）。
* **指定できる列の条件：** [`CREATE TENANT TYPE`](types.ja.md#テナント型) で定義した**テナント型**の、非 `Nullable` の通常列に限る。組み込み型（生の `STRING` や `UUID` など）、通常の `CREATE TYPE` で定義した名目型、`Nullable` の列、`DEFAULT`・`AUTO_INCREMENT`・生成列（`AS (...) STORED`）・列の `TTL` を持つ列は指定できない（`INVALID_REQUEST`）。
  * 理由：生の組み込み型や一般の ID 型を禁止してテナント型を必須にすることで、異なるテナント軸の ID が衝突する事故を構造的に防ぐ。また、`TENANT KEY` 列に `DEFAULT` を許さないことで、`EMIT ASYNC INTO` で宛先テナント列を書き忘れたときに誤った既定テナントへ配送される事故を防ぐ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* `TENANT KEY` の列は、`ALTER { TABLE | STREAM }` で削除（`DROP COLUMN`）も型変更（`SET DATA TYPE`）もできない（`INVALID_REQUEST`）。列名の変更（`RENAME COLUMN`）はできる（[変更できるもの](schema-changes.ja.md#変更できるもの)）。
* `TENANT KEY` を宣言した通常テーブルでは、主キーとユニーク制約はテナントごとに一意となる。
* `TENANT KEY` を宣言した Stream はテナント分割された Stream となり、各イベントはその `TENANT KEY` 列の値によって所属テナントが決まる（暗黙の `_tenant` システム列は持たない）。`TENANT KEY` を宣言しない Stream は Shard 0 に配置されるグローバル Stream となる（[`CREATE STREAM`](streams.ja.md#create-stream)）。

## テナント ID

* リクエストの `tenant`（Protobuf の [`TenantKey`](api.ja.md#grpc-サービス定義)）は、常に**テナント型名 `type`（`<名前空間>.<型名>`。`.` を含まない場合は既定の名前空間 `public.<型名>` として解決する）と文字列表現 `id` の組**で指定する。`type` と `id` の片方だけを指定してもう片方を空にしたリクエストは、エラー（`INVALID_REQUEST`）とする。
* 指定された `type` が存在しない場合は `OBJECT_NOT_FOUND`、存在するが `CREATE TENANT TYPE` で定義されたテナント型でない（通常の `CREATE TYPE` または組み込み型である）場合は `INVALID_REQUEST` とする。
* `id` は、`type` の基底スカラー型に応じた**正規の文字列形式**（[文字列との変換](types.ja.md#文字列との変換)）だけで受け付け、正規形式でない文字列は静かに空振りさせずリクエスト開始時にエラー（`INVALID_VALUE`）で拒否する（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
  * `STRING`：[テナント ID に使える文字と長さ](limits.ja.md#名前の規則)（ASCII の英数字と `.`、`_`、`:`、`-` のみ、1〜128 バイト）を満たす文字列。
  * `UUID`：小文字でハイフン付きの RFC 9562 標準形式（36 文字）。大文字を含むものやハイフンのないものは `INVALID_VALUE` とする。
  * `INT64` / `UINT64`：その型の範囲に収まり、先頭に余分な `0` や `+` を付けない（`-0` も不可）10 進表記（例：`0`、`42`、`-7`）。`007` や `+42` や範囲外の数値文字列は `INVALID_VALUE` とする。
* 公式 SDK は、型付きの `TenantKey` から各言語の UUID 型や整数型を上の正規形式に変換して送る（[クライアントの初期化とテナント指定](sdk.ja.md#型の正規化と変換)）。
* テナント型と正規形式のテナント ID の両方が同じ行とイベントだけが、1 つのテナントに属する。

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

* テナントを持たない行とイベントを、まとめて「テナントなしのデータ」（data with no tenant）と呼ぶ。
* テナントなしのデータには、`TENANT KEY` を宣言していないテーブル（`SHARED` を含む）の行と、`TENANT KEY` を宣言していないグローバル Stream のイベントが含まれる。
* これにより、すべての行とすべてのイベントは、どれか 1 つのテナント `(type, id)` に属するか、テナントなしであるかの、どちらかになる。
* テナントなしのデータは、その性質（全シャードから参照される共有マスタか、非公開の単一パーティション状態か）に応じて物理シャードを明確に分離する（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。書き込みを水平にスケールさせたいテーブルと Stream には、`TENANT KEY` を宣言する。
  * **既定の Shard 0 非公開（`SHARED` なしの通常テーブル、非テナント Append-Only テーブル、グローバル Stream）：** 通常レプリカ数の **Shard 0** に配置され、テナントを指定していないトランザクションおよび `Query` からのみ直接読み書きできる。いずれかのテナントを指定したトランザクションおよび `Query` からは直接の読み取り（`SELECT`）も書き込み（同期 `EMIT INTO` を含む）もできない（`INVALID_REQUEST` とする）。どのストアでも、`TENANT KEY` の書き忘れによって全テナントから見えるグローバルデータが黙って作られる事故を防ぎ、かつ非公開データの書き込みがクラスタ全ノードへ複製されないようにするためである（[既定値を有用かつ安全にする](../principles.ja.md#既定値を有用かつ安全にする)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。テナント指定トランザクション（および Shared Shard の書き込みトランザクション）とグローバル Stream の間のイベント連携は、[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) によって非同期に行う。
  * **共有マスタテーブル（`SHARED` を宣言した通常テーブル）：** 料金プラン、機能フラグ、国・通貨コードなど全テナント共通の参照マスタ向けに、`CREATE TABLE` で `SHARED` を明示した通常テーブルだけは全ノード複製の専用 **Shared Shard** に配置され、**いずれかのテナントを指定した `Query` およびトランザクション（ならびに Shard 0 の `Query` とトランザクション）からも `SELECT`（既定の `LINK` によるパス参照やサブクエリを含む）ができる**（全テナントに共有する参照データの置き場を通常テーブルの `SHARED` 1 つに統一する。[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。`SHARED` テーブルへの書き込み（`INSERT`、`UPDATE`、`DELETE`、`TRUNCATE TABLE`、単一シャード `IN BACKGROUND` DML、`SET AUTO_INCREMENT`）は、テナントを指定していない Shared Shard トランザクションからのみ行え、テナントを指定したトランザクションからは行えず、同じトランザクションの中で非 `SHARED` の Shard 0 テーブルへの書き込みやグローバル Stream への同期 `EMIT INTO` とも混ぜられない（`INVALID_REQUEST`。2 相コミットなしに単一シャード確定を保つため）。`SHARED` はテーブル作成時にだけ宣言でき、後から変更できない（[主キーと `TENANT KEY`](schema-changes.ja.md#主キーと-tenant-key)）。

テナントごとの上限（`max_size_per_tenant`、`max_inflight_per_tenant`）と `PURGE TENANT`・`FENCE TENANT` は、テナントを持つデータとイベントにだけ適用する。テナントなしのデータには適用しない。イベントのテナント別のシステムビューと [`system.tenant_stats`](system-views.ja.md#systemtenant_stats) は、テナントなしの分も 1 つの行（`tenant_type IS NULL` かつ `tenant IS NULL`）として返す。

### 大元のテナントテーブルの設計指針

単一のテナント軸を持つアプリで「テナント自身を管理するテーブル」や「全テナント共通のマスタ」を作る場合は、要件に応じて次の 3 つを使い分ける。

* **各テナントの処理から参照したい全テナント共通マスタ（料金プラン、ロール定義、システム定数など）：** `SHARED` を宣言した通常テーブル（Shared Shard）に置く。テナント指定の `Query` やトランザクションから `LINK` のドット記法や `SELECT`（スカラーサブクエリや `IN (SELECT ...)` を含む）でそのまま参照でき、更新はテナント未指定の Shared Shard トランザクションで行う。
* **テナント処理からは触らせない全社一意の台帳（`slug` の予約表、メールアドレスからテナント ID への逆引き表など）：** `TENANT KEY` も `SHARED` も宣言しない非テナントテーブル（Shard 0）に置く。テナント指定リクエストからは遮断され、ログイン前や管理処理のテナント未指定 `Query` / トランザクションからのみ扱う。
* **テナントの業務データと 1 トランザクションで原子的に更新・削除したい設定やプロフィール：** `TENANT KEY (id)` を宣言したテーブルにする。そのテナントの他のテーブルや Stream と同じ Data Shard に同居し、`PURGE TENANT` で一括削除される。

顧客自身が独立した状態を持たず、複数ワークスペースへの所属だけを管理するアプリであれば、全社一意のログイン台帳を `SHARED` なしの非テナントテーブル（Shard 0）に置き、各ワークスペース内のメンバー一覧・表示名を `TENANT KEY` テーブル（Data Shard）に置いて [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) で連携する形で足りる。一方、顧客自身もマイページ・ポイント・退会時の一括削除といった独立した状態を持つ場合は、次節のとおり複数のテナント型を定義する。

### 複数のテナント軸を持つアプリの設計パターン

予約アプリ（店舗と顧客）、EC モール（出店者と購入者）、オンラインゲーム（ギルドとプレイヤー）のように、それぞれ独立した状態とライフサイクルを持つ 2 種類以上のテナント軸があるアプリでは、軸ごとに `CREATE TENANT TYPE` を定義し、マイクロサービスと同じ境界でスキーマと Stream を設計する。

| 指針 | 内容 |
| --- | --- |
| `SCHEMA` = 1 つのサービス | その `SCHEMA` のテーブルを読み書きするのはそのサービスのロールだけに絞り、他サービスとは Stream と `EMIT ASYNC INTO` だけでつなぐ。テナント型や ID の名目型はサービス間で共有する語彙として使う |
| `TENANT KEY` = 分割軸 | テーブル・Stream ごとに「1 トランザクションで整合を確かめたい単位」で決める。1 つのサービス（`SCHEMA`）が複数のテナント型のテーブルや Stream を持ってよい |
| 関係の行の持ち主 | 競合や枠の制約を持つ側が持つ（たとえば予約は店舗の枠制約にかかわるので店舗のテナント `TENANT KEY (shop)` が持つ） |
| 他軸の状態の写しと配布先一覧 | 版番号（`version`）付きのイベントで受け取り、`version < excluded.version` で新しい版だけを冪等に反映する。配布先一覧は送り元のテナント型で分割したテーブルに持ち、初回接続時に写しの現在値を送り返す |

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
  TENANT KEY (id),
  PRIMARY KEY (id)
);
CREATE STREAM account.profile_changed (
  customer account.customer_id,
  name     STRING,
  phone    STRING,
  version  INT64,
  TENANT KEY (customer)
);

-- shop：店舗のサービス（店舗のテナント軸）
CREATE TABLE shop.customers (
  shop     shop.shop_id,
  customer account.customer_id,
  name     Nullable(STRING),
  phone    Nullable(STRING),
  version  INT64 DEFAULT 0,
  memo     Nullable(STRING),
  TENANT KEY (shop),
  PRIMARY KEY (customer)
);
CREATE TABLE shop.reservations (
  shop      shop.shop_id,
  id        shop.reservation_id DEFAULT uuidv7(),
  customer  account.customer_id,
  starts_at TIMESTAMP,
  TENANT KEY (shop),
  PRIMARY KEY (id),
  LINK card (customer) TO shop.customers ENFORCED
);
CREATE STREAM shop.card_refresh (
  shop     shop.shop_id,
  customer account.customer_id,
  name     STRING,
  phone    STRING,
  version  INT64,
  TENANT KEY (shop)
);

-- shop：店舗のサービス（顧客のテナント軸で分割した写しと配布先一覧）
CREATE TABLE shop.customer_directory (
  customer account.customer_id,
  name     STRING,
  phone    STRING,
  version  INT64,
  TENANT KEY (customer),
  PRIMARY KEY (customer)
);
CREATE TABLE shop.card_holders (
  customer account.customer_id,
  shop     shop.shop_id,
  TENANT KEY (customer),
  PRIMARY KEY (shop)
);
CREATE STREAM shop.card_opened (
  customer account.customer_id,
  shop     shop.shop_id,
  TENANT KEY (customer)
);

CREATE CONSUMER shop.profile_listener ON account.profile_changed;
CREATE CONSUMER shop.card_opener      ON shop.card_opened;
CREATE CONSUMER shop.card_updater     ON shop.card_refresh;
```

```sql
-- (1) 顧客がプロフィールを更新する（account、顧客のテナント）
UPDATE account.profiles SET name = $name, phone = $phone, version = $version WHERE id = $customer;
EMIT INTO account.profile_changed (name, phone, version) VALUES ($name, $phone, $version);

-- (2) 写しを更新し、カードを持つ全店舗へ非同期に配る（shop.profile_listener、顧客のテナント）
INSERT INTO shop.customer_directory (name, phone, version)
  VALUES ($name, $phone, $version)
  ON CONFLICT (customer) DO UPDATE
  SET name = excluded.name, phone = excluded.phone, version = excluded.version
  WHERE customer_directory.version < excluded.version;
EMIT ASYNC INTO shop.card_refresh (shop, customer, name, phone, version)
  VALUES (h.shop, h.customer, $name, $phone, $version)
  FROM shop.card_holders AS h;
ACK ON shop.profile_listener $receipt;

-- (3) 店舗で初めての予約を受け、カード開設を顧客軸へ知らせる（shop、店舗のテナント）
INSERT INTO shop.customers (customer) VALUES ($customer) ON CONFLICT (customer) DO NOTHING;
INSERT INTO shop.reservations (customer, starts_at) VALUES ($customer, $starts_at);
EMIT ASYNC INTO shop.card_opened (customer, shop) VALUES ($customer, $shop);

-- (4) 配布先一覧に加え、写しの現在値を店舗へ送り返す（shop.card_opener、顧客のテナント）
INSERT INTO shop.card_holders (shop) VALUES ($shop) ON CONFLICT (shop) DO NOTHING;
EMIT ASYNC INTO shop.card_refresh (shop, customer, name, phone, version)
  VALUES ($shop, d.customer, d.name, d.phone, d.version)
  FROM shop.customer_directory AS d;
ACK ON shop.card_opener $receipt;

-- (5) 店舗の顧客カードを新しい版のときだけ更新する（shop.card_updater、店舗のテナント）
INSERT INTO shop.customers (customer, name, phone, version)
  VALUES ($customer, $name, $phone, $version)
  ON CONFLICT (customer) DO UPDATE
  SET name = excluded.name, phone = excluded.phone, version = excluded.version
  WHERE customers.version < excluded.version;
ACK ON shop.card_updater $receipt;
```

## トランザクションとテナント

トランザクションと `Query` には、テナント（[`TenantKey`](api.ja.md#grpc-サービス定義) の `type` と `id` の組）を 1 つ指定できる。値は開始時に決まり、途中で変更できない。

* テナントは、リクエストの `tenant` だけで決まる。認証情報からは、補わない。
* 認証情報と権限は、リクエストを通すか、断るかだけを決める。テーブルの行とイベントを対象にする文が成功したとき、その対象と結果は、認証情報によって変わらない。
* 1 つのトランザクションの**書き込み先**は、常に 1 つのシャードに閉じる（[シャードとテナント配置](high-availability.ja.md#シャードとテナント配置)）。2 相コミット（2PC）および分離レベルの例外を作らないため、異なるテナント（異なるテナント型または異なるテナント ID）にまたがる直接の書き込みトランザクションと、テナント指定トランザクションからの Shard 0 への直接書き込みは禁止する。パーティションをまたぐ連携は、送信元シャードの Outbox に原子的に記録してコミット後に配送する [`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) で行う。テナント指定トランザクションが `SHARED` テーブルを `SELECT` したときの読み取り一貫性と競合検証の規則は、[読み取りの一貫性](transactions.ja.md#読み取りの一貫性)と[競合の条件](transactions.ja.md#競合の条件)にある。

### テナント ID を指定できる認証情報

| 認証情報 | `tenant` に `(T, id)` を指定した | `tenant` を省いた |
| --- | --- | --- |
| JWT がテナント `(T_jwt, id_jwt)` に縛られている | `T = T_jwt` かつ `id = id_jwt` なら通る。型または ID が異なれば断る | 断る |
| 縛られていない。テナント型 `T` に対する `ANY TENANT` を持つ | 通る | テナントを指定していないトランザクションまたは `Query` になる |
| 縛られていない。テナント型 `T` に対する `ANY TENANT` を持たない | 断る | テナントを指定していないトランザクションまたは `Query` になる |

* `ANY TENANT`、`CROSS TENANT SELECT`、`PURGE TENANT` の 3 つの権限は、インスタンス一括ではなく**テナント型ごと**に付与する（`GRANT ... ON TENANT TYPE <型名>`。[権限](security.ja.md#権限)）。これにより、顧客側のサービスに `account.customer_id` の `ANY TENANT` だけを与え、`shop.shop_id` のテナント指定を遮断できる。
* 断る場合は、`PERMISSION_DENIED` を返す。開始時に判定し、文は 1 つも実行しない。
* 断るかどうかは、そのテナントのデータがあるかどうかに、よらない。他のテナントがあるかどうかを、エラーから分からないようにするためである。
* JWT がテナントに縛られる条件と想定する使いどころは、[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)にある。
* JWT がテナントに縛られていても、`tenant` を省いたリクエストに、その値を補わない。補うと、同じリクエストの対象が、認証情報によって変わるためである。認証なしで動かす開発環境と、JWT を使う本番で、同じコードが別の行を対象にしてしまう（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

### 読み書きできる範囲

| データ | テナント `(T, id)` を指定したトランザクション / `Query` | 指定していないトランザクション（書き込み含む） | 指定していない `Query`（読み取り専用） |
| --- | --- | --- | --- |
| `SHARED` を宣言した通常テーブルの行 | 読み取れる（Shared Shard。対象の `SELECT` 権限が要る）。書き込めない（`INVALID_REQUEST`） | 読み書きできる（書き込みは Shared Shard、Shard 0 トランザクションからは読み取りのみ可） | 読み取れる（Shared Shard） |
| `TENANT KEY` も `SHARED` も宣言していないテーブルの行 | 読み書きできない（`INVALID_REQUEST`） | 読み書きできる（Shard 0。`SHARED` テーブルへの書き込みとは混ぜられない） | 読み取れる（Shard 0） |
| 同じテナント型 `T` を `TENANT KEY` に宣言したテーブルの行 | 指定した `id` の行だけを読み書きできる（担当 Data Shard） | データトランザクション（`ExecuteTx` / `Transaction`）からは読み書きできない（`INVALID_REQUEST`）。全テナント横断の DML ジョブの登録（`IN BACKGROUND`）は専用の `ExecuteCatalogTx` で受け付ける（`T` の `ANY TENANT` が要る。[テナントと権限](jobs.ja.md#テナントと権限)） | すべての行を読み取れる（`T` の `CROSS TENANT SELECT` が要る） |
| 異なるテナント型 `T' != T` を `TENANT KEY` に宣言したテーブルの行 | 読み書きできない（`INVALID_REQUEST`） | 上と同じ（`T'` の `ANY TENANT` で横断 DML ジョブの登録のみ可） | すべての行を読み取れる（`T'` の `CROSS TENANT SELECT` が要る） |
| 同じテナント型 `T` を `TENANT KEY` に宣言した Stream のイベント | 指定した `id` のイベントだけを読み書き（同期 `EMIT INTO` を含む）できる（担当 Data Shard）。`EMIT ASYNC INTO` は任意の宛先 `id` へ送れる（Stream の `EMIT` 権限が要り、テナント縛り JWT は不可） | 読み取り・同期 `EMIT INTO`・Stream 操作はできない（`INVALID_REQUEST`）。`EMIT ASYNC INTO` による非同期発行だけはできる（Stream の `EMIT` 権限のみでよく、`T` の `ANY TENANT` は不要） | すべてのイベントを読み取れる（`T` の `CROSS TENANT SELECT` が要る） |
| 異なるテナント型 `T' != T` を `TENANT KEY` に宣言した Stream のイベント | 読み取り・同期 `EMIT INTO`・Stream 操作はできない（`INVALID_REQUEST`）。`EMIT ASYNC INTO` による非同期発行だけはできる（Stream の `EMIT` 権限のみでよく、`T'` の `ANY TENANT` は不要。テナント縛り JWT は不可） | 上と同じ（`EMIT ASYNC INTO` のみ Stream の `EMIT` 権限で可） | すべてのイベントを読み取れる（`T'` の `CROSS TENANT SELECT` が要る） |
| グローバル Stream（`TENANT KEY` なし）のイベント | 読み取り・同期 `EMIT INTO`・Stream 操作はできない（`INVALID_REQUEST`）。`EMIT ASYNC INTO` による非同期発行だけはできる（Stream の `EMIT` 権限が要り、テナント縛り JWT は不可） | 読み書きできる（Shard 0） | 読み取れる（Shard 0） |

* 横断の読み取り権限は、対象のテーブルまたは Stream が宣言する各テナント型に対する `CROSS TENANT SELECT` である（[権限](security.ja.md#権限)）。1 つの横断 `Query` が複数のテナント型のテーブルや Stream を読む場合は、それらすべてのテナント型に対する `CROSS TENANT SELECT` を静的に検査し、1 つでも足りなければエラー（`PERMISSION_DENIED`）とする。対象を黙って絞ることはしない。
* **横断 `Query` における相関サブクエリの規則：** `tenant` を指定していない横断 `Query` の中で `TENANT KEY` テーブルを読む相関サブクエリ（選択リストや `WHERE` のスカラーサブクエリ、`EXISTS`、`IN (SELECT ...)`、`ARRAY(SELECT ...)`）を書く場合、内側のテーブルの `TENANT KEY` 列が、そのサブクエリの `WHERE` 句の最上位の `AND` 項で外側の式（同じテナント型）と `=` で結ばれていなければならない（例：`WHERE inner_tbl.shop = outer_row.shop AND ...`）。満たさない相関サブクエリは、外側 1 行ごとに全シャード走査が走るのを構造的に防ぐためエラー（`INVALID_REQUEST`）とする。`tenant` を指定した `Query` では内側も同じ単一テナントに固定されるため不要であり、`SHARED` テーブルや非テナントテーブルを読む相関サブクエリは Shared Shard または Shard 0 の単一シャード読み取りなのでこの制約を受けない。
* 単一テナントのデータやイベントを対象とするすべての直接書き込み操作（`PURGE TENANT`、`PURGE SUBJECT`、`FENCE TENANT`、`UNFENCE TENANT`、`TRUNCATE TABLE`、`TRUNCATE STREAM`、同期 `EMIT INTO`、`CANCEL`、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK`、単一テナントの DML ジョブ）は、リクエストの `tenant` で対象テナントを指定して送る。これにより、入口ノードはリクエスト開始時に `tenant` だけで担当 Data Shard を一意に決められる（[クライアントからの接続](high-availability.ja.md#クライアントからの接続)）。
* `TENANT KEY` の列の値は、`UPDATE` で変更できない。変更しようとした場合はエラー（`INVALID_REQUEST`）とする。
* `PURGE TENANT` の対象となるデータはすべて 1 つの Data Shard に存在するため、シャードをまたぐ 2 相コミットなしで 1 シャード内のトランザクションとして確定する。

### テナント ID を指定したトランザクションの文

トランザクションに `tenant = (T, id)` を指定したときの各文の規則は次のとおりとする。

* **`INSERT`（テナント型 `T` の `TENANT KEY` テーブル）：** `TENANT KEY` の列を省略すると、トランザクションの `id` が自動で設定される。明示した値が `id` と異なる場合は `TENANT_MISMATCH`（`NULL` は `NOT_NULL_VIOLATION`）とする。
* **同期 `EMIT INTO`（テナント型 `T` の `TENANT KEY` Stream）：** `TENANT KEY` の列を省略すると、トランザクションの `id` が自動で設定される。明示した値が `id` と異なる場合は `TENANT_MISMATCH`（`NULL` は `NOT_NULL_VIOLATION`）とする。
* **非同期 `EMIT ASYNC INTO`：** 対象が `TENANT KEY` Stream の場合は、同じテナント型 `T` であっても宛先の `TENANT KEY` 列を省略できず（省略は `INVALID_REQUEST`、`NULL` は `NOT_NULL_VIOLATION`）、任意の宛先テナント ID を指定できる（`TENANT_MISMATCH` にはならない。[パーティションをまたぐ非同期発行（`EMIT ASYNC INTO`）](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）。
* **`PURGE TENANT <型名> <式> [FORCE]` / `FENCE TENANT <型名> <式> [REPLACE]` / `UNFENCE TENANT <型名> <式> [FORCE]`：** `<型名>` に `T` と同じテナント型を、`<式>` に `id` と一致する値を指定する（存在しない型は `OBJECT_NOT_FOUND`、テナント型でない型は `INVALID_REQUEST`、`T` と異なるテナント型は `TYPE_MISMATCH`、`<式>` が `NULL` は `INVALID_VALUE`、`id` と異なる値は `TENANT_MISMATCH`）。誤って別テナントを操作する事故を防ぐため、文でもテナント型と対象 ID を明示する。
* **`CANCEL`：** 同じテナント `(T, id)` の、まだ見えていないイベントだけを取り消せる。
* **`ACK` / `NAK` / `DEFER` / `TERM`：** 同じテナント `(T, id)` のイベントだけを、決着できる。テナントに縛られた JWT では、決着できない（[トランザクションの外の RPC](#トランザクションの外の-rpc)）。
* 別のテナント（別のテナント型または別のテナント ID）のイベントやグローバル Stream のイベントの `receipt` を含めた場合は、エラー（`TENANT_MISMATCH`）とし、トランザクション全体をアボートする。
* `TENANT_MISMATCH` は、リクエストの中の値が、トランザクションの `tenant` と食い違う場合のエラーである。誰が送っても、通らない。

### テナント ID を指定していないトランザクションの文

テナントを指定しないデータトランザクション（`ExecuteTx` / `Transaction`）は Shared Shard（`SHARED` 通常テーブル）または Shard 0（非テナントテーブルおよびグローバル Stream）のいずれか 1 つだけを対象とする（`EMIT ASYNC INTO` による他パーティションへの非同期発行を除く。全テナント横断 DML ジョブの登録は専用の `ExecuteCatalogTx` で行う）。`TENANT KEY` を宣言したテーブルや Stream を横断して読めるのは、読み取り専用の `Query` に限る。

| 対象の Stream と文 | 送り方 | 対象 | `CROSS TENANT SELECT` 権限 |
| --- | --- | --- | --- |
| グローバル Stream（`TENANT KEY` なし）の `FROM <stream>`、`dead_letters()`、`scheduled_events()`、`completed_events()` | `Query` またはトランザクション（Shard 0） | グローバル Stream のイベント（Shard 0） | 要らない |
| グローバル Stream の同期 `EMIT INTO`、`REDRIVE`、`DELETE FROM dead_letters()`、`SEEK`、`TRUNCATE STREAM`、`TRIGGER SCHEDULE`、`CANCEL`、決着 | トランザクション（Shard 0） | グローバル Stream のイベント（`TENANT KEY` Stream の `receipt` は `TENANT_MISMATCH`） | 要らない |
| `TENANT KEY` Stream（テナント型 `T`）の `FROM <stream>`、`dead_letters()`、`scheduled_events()`、`completed_events()` | `Query` | その Stream の全テナントのイベント（`WHERE` の `TENANT KEY` 列条件で対象範囲を絞れる） | `T` に対する `CROSS TENANT SELECT` が常に要る（イベントの有無や `WHERE` 条件によらず静的に判定する） |
| `TENANT KEY` Stream（テナント型 `T`）への読み取り・同期 `EMIT INTO`・`REDRIVE`・`DELETE FROM dead_letters()`・`SEEK`・`TRUNCATE STREAM` | テナント未指定トランザクション | 実行できない（`INVALID_REQUEST`）。単一テナントの `tenant` を指定して送る（非同期発行は `EMIT ASYNC INTO` を使う） | — |
| `PURGE TENANT`、`FENCE TENANT`、`UNFENCE TENANT` | テナント未指定トランザクション | 実行できない（`INVALID_REQUEST`）。リクエストの `tenant` を指定して送る | — |

* `TENANT KEY` の有無はスキーマ定義だけで静的に決まるため、イベントが 0 件かどうかに応じて権限エラーの有無が変わることはない。テナントを使わないアプリは、非テナントテーブルとグローバル Stream を使うことで、横断の権限なしに Shard 0 に対するすべての文を書ける。
* 複数テナントをまとめて `REDRIVE`・DLQ 削除・`SEEK`・`TRUNCATE` したい場合は、アプリまたは CLI（`osmia dlq redrive` / `osmia dlq delete` 等）が対象テナントごとに単一テナントのトランザクションを発行する。

### トランザクションの外の RPC

`Consume`、`Settle`、`Control` は、リクエストに `tenant` フィールドを持たない。

| RPC | 対象の種別 | 必要なテナント型の `ANY TENANT` を持つ | 必要なテナント型の `ANY TENANT` を持たない | JWT がテナントに縛られている |
| --- | --- | --- | --- | --- |
| `Consume` | `TENANT KEY` Stream（テナント型 `T`）上の Consumer | その Consumer のすべてのテナントのイベントを受け取る | 断る（未処理イベントの有無によらず静的に判定する） | 断る |
| `Consume` | グローバル Stream（`TENANT KEY` なし）上の Consumer | 受け取る | 受け取る（`ANY TENANT` は不要） | 断る |
| `Settle` | 各操作の `receipt` | `TENANT KEY` Stream（テナント型 `T`）の `receipt` を決着・取り消し・延長できる | グローバル Stream の `receipt` だけを決着・取り消し・延長できる。権限のないテナント型の `receipt` が 1 つでもあれば全体を断る | 断る |
| `Control` | ジョブ・クエリ・クラスタ・Consumer・Schedule・Outbox | テナント ID では判断しない | テナント ID では判断しない | 自分の単一テナントジョブとクエリだけを操作できる。`ALTER CLUSTER`、`PAUSE / RESUME`、`DROP OUTBOX` は実行できない |

* 断る場合は、`PERMISSION_DENIED` を返す。
* `Consume` は、配信するイベントを認証情報によって絞らない。`TENANT KEY` Stream の Consumer では購読開始時に購読先 Stream のテナント型 `T` に対する `ANY TENANT` を確かめ、購読の途中で権限が取り消された場合はストリームを `PERMISSION_DENIED` で切る。
* `Settle` は、操作を適用する前に、すべての有効な `receipt` について必要な Stream / Consumer 権限と（`TENANT KEY` Stream の場合はそのテナント型の）`ANY TENANT` 権限を確かめる（[権限](security.ja.md#権限)）。1 つでも足りなければ、RPC の全体を断り、何も適用しない。その操作に有効でない `receipt` は、権限の判定に含めない。
* テナントに縛られた JWT では、購読できず、`Settle` も `EMIT ASYNC INTO` も実行できない。トランザクションの中の `ACK`、`NAK`、`DEFER`、`TERM`、および Append-Only テーブルの `PURGE SUBJECT` も、エラー（`PERMISSION_DENIED`）とする（トランザクションの中の `CANCEL` は、自分のテナントの未可視イベントに対して実行できる）。ワーカーは、アプリのプロセスだからである（[Stream と Consumer](objects.ja.md#stream-と-consumer)）。テナントに渡したトークンでは、自分のテナントのイベントを、`FROM <stream>` で読める。
* `Control` の文の権限は、文が名指しする対象で判断する（[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）。見えない対象を名指しした場合は、その対象がない場合と同じエラー（`OBJECT_NOT_FOUND`）とする。

### 対話型トランザクションでの指定

```sql
BEGIN [CATALOG | SHARED | FOR TENANT <型名> '<テナント ID>'];
COMMIT;
ROLLBACK;
```

```sql
BEGIN FOR TENANT workspace_id '019512ef-0000-7000-8000-000000000001';
  UPDATE invoices SET status = 'PAID' WHERE id = $invoice_id;
  EMIT INTO invoice_paid (invoice_id, amount) VALUES ($invoice_id, $amount);
COMMIT;
```

* この 3 つは `osmia sql` への指示であり、SQL としてサーバーに送られることはない。`osmia sql` は、`BEGIN [FOR TENANT ...]` で Shard 0 または指定テナントの `Transaction` RPC を、`BEGIN SHARED` で Shared Shard 書き込み用の `Transaction` RPC（`BeginTx.shared_write = true`）を開始し、`COMMIT` または `ROLLBACK` でそれを終える。また、`BEGIN CATALOG` は後続の DDL・認証と権限・全テナント横断 `IN BACKGROUND` DML ジョブ登録の文をクライアント側で溜め、`COMMIT` で 1 回の `ExecuteCatalogTx` として原子的に確定する（`ROLLBACK` は溜めた文を破棄する。[API](api.ja.md)、[CLI](cli.ja.md#osmia-sql)）。`<型名>` はテナント型の名前（`<名前空間>.<型名>`、または `public` の `<型名>`）で書き、テナント ID は正規形式の文字列リテラルで書く。
* サーバーに `BEGIN`、`COMMIT`、`ROLLBACK` を送った場合はエラー（`INVALID_REQUEST`）とし、`ExecuteTx`、`Transaction`、または `ExecuteCatalogTx` の API を使うよう伝える。
* テナントは、トランザクションの開始時に一度だけ指定する。
* 接続ごとの変数としてテナントを持つ仕組みは設けない。

## リンクとテナント

[リンク](tables.ja.md#リンク)は、「読み取り専用の単方向パス導出（既定の `LINK`）」を基底とし、同一書き込みパーティション内の通常テーブルどうしにだけ「書き込み時・削除時の参照整合性強制（`LINK ... ENFORCED`）」を加算できる構造とすることで、2 相コミットや別シャードへの散布読み取りを一切起こさないまま 3 Store と `SHARED` テーブルをまたぐ型付きパス参照を提供する。

* **既定のリンク（`ENFORCED` を付けない `LINK`、通常テーブル・Append-Only テーブル・Stream 共通）：** 親の削除をブロックせず、読み取り時にローカルで参照可能な通常テーブルへ単方向にたどる。対象にできるのは次の 2 つに限る。
  * **同じパーティションの通常テーブル：** `TENANT KEY`（テナント型 `T`）を持つ通常テーブル・Append-Only テーブル・Stream から同じテナント型 `T` の通常テーブルへの参照、`SHARED` 通常テーブルから `SHARED` 通常テーブルへの参照、または Shard 0 の非 `SHARED` オブジェクトから Shard 0 の非 `SHARED` 通常テーブルへの参照。
  * **`SHARED` を宣言した通常テーブル：** 任意の通常テーブル・Append-Only テーブル・Stream から `SHARED` 通常テーブルへの参照（各ノードのローカル Shared Shard スナップショットと `CommitHistory` で 2PC なしに一貫して読める）。
* **強制リンク（`LINK ... ENFORCED`、通常テーブルのみ）：** 親の削除・主キー更新時に子の参照有無を同一書き込みシャード内で検査するため、**同じ書き込みパーティションの通常テーブルどうし**に限る。
  * `TENANT KEY` を宣言した通常テーブルの `LINK ... ENFORCED` は、**同じテナント型**を `TENANT KEY` に宣言した通常テーブルだけを指せる（同じテナント ID の行を指す）。
  * `SHARED` を宣言した通常テーブルの `LINK ... ENFORCED` は、**`SHARED` を宣言した通常テーブル**だけを指せる（どちらも Shared Shard にある。`SHARED` テーブルから非 `SHARED` テーブルへのリンクは `ENFORCED` の有無を問わず不可）。
  * `TENANT KEY` も `SHARED` も宣言していない通常テーブルの `LINK ... ENFORCED` は、`TENANT KEY` も `SHARED` も宣言していない通常テーブルだけを指せる（どちらも Shard 0 にある）。
* それ以外の定義（異なるテナント型の間のリンク、`SHARED` テーブルから非 `SHARED` テーブルへのリンク、Append-Only テーブルや Stream 上の `LINK ... ENFORCED`、およびパーティションをまたぐ `LINK ... ENFORCED`）は、`CREATE` / `ALTER` の時点でエラー（`INVALID_REQUEST`）とする。異なるテナント型のエンティティを参照するときは、[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into) で連携した自分の軸の写しテーブルへ `LINK` を張る（[複数のテナント軸を持つアプリの設計パターン](#複数のテナント軸を持つアプリの設計パターン)）。
* **書き込み：** `TENANT KEY` テーブルのリンク検査は、書く行と同じテナントの中で指す行を探す。他のテナントにだけある主キーの値は、エラー（`REFERENCE_VIOLATION`）とする。
* **たどる読み取り：** `TENANT KEY` を宣言したテーブルの行からリンクをたどると、常にその行と同じテナントの中で対象を読む（[リンクをたどる](expressions.ja.md#リンクをたどる)）。そのため、テナントを指定していない横断 `Query` でリンクをたどっても、テナントをまたいで別のテナントの行につながることはない。TN-1（[不変条件](architecture.ja.md#不変条件)）は、この構造で守られる。
* `PURGE TENANT` は、リンクを確かめない。リンクが `PURGE TENANT` を止めることはない。リンクは 1 つのテナントの中に閉じており、テナントの外の行がテナントの中の行を指すことはないためである。

## `TRUNCATE` と `PURGE`

```sql
TRUNCATE TABLE <テーブル>;
TRUNCATE STREAM <stream>;
PURGE TENANT <型名> <式> [FORCE];
```

```sql
-- トランザクションが対象とするテーブルや Stream のデータを消す
TRUNCATE TABLE invoices;
TRUNCATE STREAM invoice_paid;

-- 未処理イベントと送信 Outbox が空であることを確かめてテナントを消す
PURGE TENANT account.customer_id $customer_id;

-- 未完了のイベントや送信 Outbox ごと強制的にテナントを消す
PURGE TENANT account.customer_id $customer_id FORCE;
```

* `TRUNCATE TABLE` と `TRUNCATE STREAM` は、そのトランザクションが対象とする 1 パーティション内のデータだけを消す（全テナントを一括で消す操作は持たない）。
  * テナント `(T, id)` を指定したトランザクションでは、同じテナント型 `T` を `TENANT KEY` に宣言したテーブルと Stream について、そのテナント `id` のデータだけを消す（異なるテナント型のオブジェクト、非テナントテーブル、グローバル Stream への実行は `INVALID_REQUEST`）。
  * テナントを指定していないトランザクションでは、`TENANT KEY` を宣言していない非テナントテーブル（`SHARED` を含む）の行、およびグローバル Stream（`TENANT KEY` なし）のイベントだけを消す（`TENANT KEY` を宣言したテーブルや Stream への実行は `INVALID_REQUEST`）。
* `TRUNCATE TABLE` は、採番のカウンタを戻さない。
* 他のテーブルの**強制リンク**（`LINK ... ENFORCED`）が指すテーブルの `TRUNCATE TABLE` は、エラー（`DEPENDENTS_EXIST`）とする（`ENFORCED` を付けない既定の `LINK` は `TRUNCATE TABLE` を止めない）。`metadata` は、行の削除と同じく、指している強制リンクを示す（[リンクの検査](tables.ja.md#リンクの検査)）。ただし、同じトランザクションが、強制リンクで指しているテーブルのそれぞれを先に `TRUNCATE TABLE` していれば、成功する。その `TRUNCATE TABLE` の範囲は、このテーブルの範囲を含み、その後に、そのテーブルへ行を書いていてはならない。
  * 例：テストのためにデータを空にする場合は、子のテーブルを先に、親のテーブルを後に `TRUNCATE TABLE` する。
* `TRUNCATE STREAM` は、まだ見えていないイベント、その Stream の Consumer の DLQ にあるイベント、および完了イベントの記録（`completed_events()`）も消す（他シャードや自シャードの送信 Outbox に残っている未配送の `EMIT ASYNC INTO` イベントまでは消さない）。
* **`PURGE TENANT <型名> <式> [FORCE]` のドレイン確認と消去範囲：**
  * `<型名>` にはリクエストの `tenant.type` と同じテナント型を、`<式>` には `tenant.id` と一致するそのテナント型の値を指定し、対象テナント型の `PURGE TENANT` と `ANY TENANT` の両方の権限を要する（[権限](security.ja.md#権限)）。
  * **`FORCE` を付けない場合（既定）：** `PURGE TENANT` を実行する時点の**トランザクション内状態**（同じトランザクションの前の文で行った `ACK`、`TERM`、`CANCEL`、`DELETE FROM dead_letters()` を反映し、かつ同じトランザクションの前の文で行った `EMIT` や `EMIT ASYNC INTO` も含めた状態）において、当該テナントに次の未完了イベントが 1 件も残っていないことを確かめる。
    1. いずれかの Consumer の未処理イベント（待機・配信中・再配信待ち・先送り待ち）：`pendingCategory = 'consumer'`
    2. いずれかの Consumer の DLQ にあるイベント：`pendingCategory = 'dlq'`
    3. いずれかの Stream のまだ見えていない時刻指定イベント：`pendingCategory = 'scheduled'`
    4. 当該テナントが発行し、まだ宛先へ配送完了していない送信 Outbox（[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）のイベント：`pendingCategory = 'outbox'`
  * 上のいずれかが 1 件でも残っている場合は、退会通知や最終精算イベントを送り切る前に消してしまう事故を防ぐため、エラー（`TENANT_NOT_DRAINED`、`metadata` に最初に見つかった分類の `pendingCategory` とその件数 `pendingCount` を設定する。[エラー](api.ja.md#エラー)）でトランザクション全体をアボートする。
  * **`FORCE` を付けた場合：** 上の検査を行わず、残っている未処理イベント・DLQ・未可視イベント・送信 Outbox を含めて即座に消去する。
  * `PURGE TENANT` が消去する対象は次のとおりである。
    * そのテナント型を `TENANT KEY` に宣言した全テーブルの該当テナントの行（Append-Only テーブルの未回収の `PURGE SUBJECT` Tombstone を含む）
    * そのテナント型を `TENANT KEY` に宣言した全 Stream の該当テナントのイベント（まだ見えていないイベントと、DLQ に移されたイベントを含む）と、Consumer の配信状態
    * 当該テナントが発行元の未配送の送信 Outbox エントリ、および当該テナント宛ての受信側 Outbox 重複排除記録
    * テナントごとの採番のカウンタ（`AUTO_INCREMENT` と Append-Only テーブルの内部連番）
    * テナントごとの監視指標（[`system.tenant_stats`](system-views.ja.md#systemtenant_stats) のそのテナントの過去の区切りと進行中の集計を含む。`PURGE TENANT` をコミットしたトランザクション自身と、それより前のスナップショットで開始した操作も記録しない）
    * そのテナントの冪等キー
    * そのテナントを指定して登録したジョブ（強制終了して、記録を消す）と、全テナント横断の DML のジョブがそのシャードに持つそのテナントの途中の進捗位置（横断ジョブ自体は止めない。[処理のしかた](jobs.ja.md#処理のしかた)）
* 削除したイベントは、Seek や Replay でも、再投入でも現れない。処理中のイベントおよびまだ見えていないイベントの `receipt` は無効になり、決着と `CANCEL` は拒否される（`RECEIPT_INVALID`）。なお、他シャード（または Shard 0）がすでにコミットしていた `EMIT ASYNC INTO` のイベントが `PURGE TENANT` の後に到着した場合、DB はテナントの事前登録テーブルを必須としないため新しいイベントとして格納される。削除済みテナントへの遅延到着イベントを業務上無視したい場合は、受信ワーカー側でプロフィール行などの存在を確かめて `ACK` で捨てる。
* `PURGE TENANT` は、そのテナントの Fence 状態（[`FENCE TENANT` と `UNFENCE TENANT`](#fence-tenant-と-unfence-tenant)）を消さない。
* `TRUNCATE` と `PURGE TENANT` は、読んだ範囲を持たず、コミットの時点のデータを消す（[競合の条件](transactions.ja.md#競合の条件)）。消す量は、トランザクションの書き込みの上限に数えない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* どちらも、他の操作と同じトランザクションで確定できる。
* `TRUNCATE TABLE` と `PURGE TENANT` は、消すキーの範囲を、そのコミットのエントリで消す。消し方と、それより前のスナップショットからの読み取りは、[スナップショットと範囲の削除](architecture.ja.md#スナップショットと範囲の削除)にある。
* `TRUNCATE` と `PURGE TENANT` が消したデータは、すぐには、ディスク、WAL、バックアップから消えない。消えるまでの上限は、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)にある。

## `FENCE TENANT` と `UNFENCE TENANT`

```sql
FENCE TENANT <型名> <式> [REPLACE];
UNFENCE TENANT <型名> <式> [FORCE];
```

```sql
FENCE TENANT workspace_id $workspace_id REPLACE;
UNFENCE TENANT workspace_id $workspace_id;
```

単一テナントの上書き復元（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import)）や保守の間、指定した 1 つのテナントに対する通常の読み書きと配信をその担当 Data Shard 上で一時的に遮断し、`fence_token` を持つ操作だけを通す（他のテナントと Shard 0 には一切影響しない）。

* `<型名>` は対象の[テナント型](types.ja.md#テナント型)、`<式>` はそのテナント型の式であり、`NULL` が渡った場合はエラー（`INVALID_VALUE`）とする。リクエストの `tenant` を省略した場合（`INVALID_REQUEST`）、`<型名>` が `tenant.type` と異なる場合（`TYPE_MISMATCH`）、または `<式>` の値が `tenant.id` と一致しない場合（`TENANT_MISMATCH`）はエラーとする。
* 必要な権限は対象テナント型の `PURGE TENANT` と `ANY TENANT` であり（[権限](security.ja.md#権限)）、コミットしたときは監査イベントを出力する（[監査](security.ja.md#監査)）。
* **`FENCE TENANT` の振る舞いと `fence_token`：**
  * 対象テナントがまだ Fence されていない場合、または `REPLACE` を付けた場合、またはリクエストの `fence_token` が現在の有効な値と一致する場合は、新しい秘密の `fence_token` を発行して担当 Data Shard にそのハッシュを記録し、`fence_token`（`STRING`）の 1 列を持つ 1 行を返す（[文の結果](sql.ja.md#文の結果)）。すでに Fence されているテナントに対して有効な `fence_token` も `REPLACE` も付けずに実行した場合は、エラー（`TENANT_FENCED`）とする。
  * `REPLACE` で新しい `fence_token` を発行すると、前の `fence_token` はコミットと同時に無効になる。`FENCE TENANT <型名> <式> REPLACE` と `PURGE TENANT <型名> <式> FORCE` を同じ一括トランザクションに並べることで、古い復元プロセスの `fence_token` の失効と途中データの消去を原子的に確定できる。
  * `CREATE TOKEN` と同じく、DB は `fence_token` のハッシュだけを永続化し、値そのものはディスク・WAL・バックアップ・システムビュー・エラー・ログに出さない（[エラーとログに書かないもの](errors-and-logs.ja.md#エラーとログに書かないもの)）。冪等キーのために記録する応答にも `fence_token` の値を含めず、記録済みのキーで送り直した場合の `FENCE TENANT` の結果は行を持たない（値を受け取れなかった場合は `FENCE TENANT <型名> <式> REPLACE` で発行し直す）。
* **`UNFENCE TENANT` の振る舞い：**
  * 対象テナントの Fence 状態を解除する。Fence されていないテナントに対する実行は、エラー（`INVALID_STATE`）とする。
  * `FORCE` を付けない場合は、リクエストの `fence_token` が現在の有効な値と一致するときだけ成功し、省略または不一致の場合はエラー（`TENANT_FENCED`）とする。`FORCE` を付けた場合は、`fence_token` なしで解除できる（途中失敗した復元の手動解除に使う）。
* **Fence 中の遮断と影響範囲：**
  * **単一テナントの `Query` とトランザクション：** 対象テナントが Fence されている間、リクエストの `fence_token`（[設計方針](api.ja.md#設計方針)）が現在の有効な値と一致しないリクエストは、文を 1 つも実行せずに `TENANT_FENCED` で拒否する。ただし、先頭の文が `FENCE TENANT <型名> <式> REPLACE` または `UNFENCE TENANT <型名> <式> FORCE` であるトランザクションに限り、`fence_token` なしで開始を受け付ける（先頭の文の実行によって新しい `fence_token` への置き換えまたは解除が行われるため、同じトランザクションの後続の文もそのまま実行できる）。`FENCE TENANT` がコミットした時点で進行中だった当該テナントの対話型トランザクション（新しい `fence_token` と一致しないもの）も、次のステップまたはコミットで `TENANT_FENCED` によりアボートする。
  * **横断 `Query`：** `CROSS TENANT SELECT` の横断 `Query` が読む範囲に Fence 中のテナントが含まれる場合は、中途半端な行を返さず、対象を黙って絞ることもしないため、`TENANT_FENCED` で失敗する（`WHERE` の `TENANT KEY` 列の条件でそのテナントが読む範囲から除かれていれば成功する）。
  * **配信・決着・Outbox・バックグラウンド処理：** Fence 中のテナントは、担当 Data Shard の Consumer 配信対象およびラウンドロビン公平配分から一時除外され（[配信と順序](consumers.ja.md#配信と順序)）、`Settle` RPC でそのテナントの有効な `receipt` に対する操作が送られた場合は該当要素の `SettleResult.error_reason` に `TENANT_FENCED` を返す。Fence 中のテナントが発行元の未配送 Outbox イベント（[`EMIT ASYNC INTO`](streams.ja.md#パーティションをまたぐ非同期発行emit-async-into)）は `UNFENCE TENANT` まで送信を保留し、他シャード（または自シャード）から Fence 中のテナント宛てに届いた Outbox 配送は宛先シャードが `TENANT_FENCED` で一時拒否して送信側 Outbox に留め、`UNFENCE TENANT` の後に自動再試行して配送する（宛先 Consumer の `max_deliver` は消費しない）。通常テーブルのバックグラウンド `TTL` は Fence 中のテナントをスキップして `UNFENCE TENANT` の後に再開し（[通常テーブルの行の TTL と列の TTL](tables.ja.md#通常テーブルの行の-ttl-と列の-ttl)）、未完了の DML のジョブが Fence 中のテナントの塊を実行しようとした場合は `TENANT_FENCED` で `FAILED` になって止まり、`UNFENCE TENANT` の後に `RESUME JOB` でその塊から再開できる（[状態と操作](jobs.ja.md#状態と操作)）。
  * **永続性と状態移動：** Fence 状態は担当 Data Shard の永続状態の一部であり、再起動、リーダーの交代、シャードの移動・分割、`PIN TENANT` / `UNPIN TENANT` の後も保たれる。現在 Fence 中のテナントは [`system.tenant_fences`](system-views.ja.md#systemtenant_fences) と `osmia_fenced_tenants`（[監視指標](operations.ja.md#監視指標)）で確認できる。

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
| テナントごとの容量の上限（`max_size_per_tenant`） | [`CREATE STREAM`](streams.ja.md#create-stream) |
| テナントごとの公平な配信と `max_inflight_per_tenant` | [`CREATE CONSUMER`](consumers.ja.md#create-consumer)、[公平スケジューラ](architecture.ja.md#ルーティング公平スケジューラ領域回収gc) |
| テナントごとの `SEEK` | [`SEEK`](consumers.ja.md#seek) |
| テナントごとの DLQ の再投入 | [再投入](consumers.ja.md#再投入) |
| テナント ID に使える文字 | [名前の規則](limits.ja.md#名前の規則) |
| JWT によるテナント型とテナント ID の固定 | [外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt) |
| テナント型に対する権限（`ON TENANT TYPE`） | [権限](security.ja.md#権限) |
| システムビューに見えるテナント | [システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲) |
| テナントごとの稼働量と負荷の統計 | [テナントの統計](system-views.ja.md#テナントの統計) |
| `(tenant_type_id, bucket_id, tenant_id)` のキー配置 | [キーの種類](architecture.ja.md#キーの種類) |
