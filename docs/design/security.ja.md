# 認証と権限

## 既定の状態

* 既定では、認証なしで起動し、`localhost` でだけ待ち受ける。この状態では、すべての接続が `admin` として扱われる。
* 認証は、次のどちらかの場合に、有効になる。
  * `--listen` が、`localhost` 以外である。何も指定しなくても、有効になる。無効にはできない。
  * `--auth` を指定した。`localhost` で待ち受ける場合にも、有効になる。
* `localhost` とは、ループバックアドレス（`127.0.0.0/8` と `::1`）である。
* `localhost` 以外で待ち受ける場合、TLS の設定（`--tls-cert` と `--tls-key`）がなければ、`--insecure` を明示しない限り起動しない。サービスメッシュや暗号化されたプライベートネットワークで保護している場合は、`--insecure` を指定して起動する。
* `--tls-cert` と `--tls-key` は組で指定する（`localhost` で待ち受ける場合も、指定すれば TLS で待ち受ける）。片方だけを指定した場合、または `--insecure`（`true`）と `--tls-cert`・`--tls-key`・`--raft-ca` のいずれかを同時に指定した場合は、起動しない（終了コード `3`）。

## 認証の方式

### DB が発行するトークン

```sql
CREATE TOKEN [IF NOT EXISTS] <トークン> FOR ROLE <ロール> [EXPIRES AT <式>];
DROP TOKEN [IF EXISTS] <トークン>;
```

```sql
CREATE TOKEN app_key FOR ROLE app_server;
CREATE TOKEN ci_key  FOR ROLE app_server EXPIRES AT '2027-03-31T00:00:00+09:00';
DROP TOKEN app_key;
```

* `EXPIRES AT` には、有効期限を `TIMESTAMP` の式で書く。
* 認証トークンの送信形式は[API](api.ja.md#設計方針)にある。
* `CREATE TOKEN` は、トークンの値を、`token` の列を持つ 1 行で返す（[文の結果](sql.ja.md#文の結果)）。値を返すのは、このときだけである。DB にはハッシュだけを保存する。
* `IF NOT EXISTS` を付けて、同じ名前のトークンがすでにあった場合は、行を返さない。
* トークンは、`CREATE TOKEN` を含むトランザクションがコミットした後に使える。アボートした場合は、返した値のトークンは作られない。
* 冪等キーのために記録する応答には、トークンの値を含めない。記録済みのキーで送り直した場合は、`CREATE TOKEN` の結果は、行を持たない。値を受け取れなかった場合は、`DROP TOKEN` で消して、作り直す。
* トークンはロールに直接結び付ける。ユーザーという別のオブジェクトは設けない。
* `DROP TOKEN` で、すぐに無効にできる。そのトークンで張られている接続は、すぐに切る。
* トークンの一覧は、`system.tokens` で見られる（[`system.tokens`](system-views.ja.md#systemtokens)）。トークンの値は二度と表示しない。
* トークンを入れ替える専用の機能は持たない。新しいトークンを作り、アプリを切り替えてから、古いトークンを `DROP` する。最後に使われた日時を見れば、古いトークンを消してよいかを判断できる。

### 外部の認証基盤が発行する JWT

```sql
CREATE TOKEN ISSUER [IF NOT EXISTS] <発行元> (<項目> = <値>, ...);
ALTER TOKEN ISSUER <発行元> SET (<項目> = <値>, ...);
DROP TOKEN ISSUER [IF EXISTS] <発行元>;
```

```sql
CREATE TOKEN ISSUER company_auth (
  issuer       = 'https://auth.example.com',
  jwks_url     = 'https://auth.example.com/.well-known/jwks.json',
  audience     = 'osmia',
  role_claim   = 'role',
  tenant_type  = 'billing.workspace_id',
  tenant_claim = 'tenant_id'
);
```

* `issuer` は必須であり、JWT の `iss` クレームと完全一致する文字列とする。`issuer` の値はインスタンスの中で一意でなければならない。
* DB は JWT の `iss` から対応する発行元を特定し、その `jwks_url` の公開鍵で署名を検証する。あわせて `exp`、`nbf`、`aud` を検証する。検証に通らない JWT は受け付けず、認証のエラー（`UNAUTHENTICATED`）とする。
* 受け付ける署名アルゴリズムは、`RS256`、`RS384`、`RS512`、`PS256`、`PS384`、`PS512`、`ES256`、`ES384`、`ES512` とする。設定項目にはしない。
* 共通鍵のアルゴリズム（`HS256` など）と `none` は、受け付けない。
* JWT のヘッダの `alg` が、検証に使う鍵の種類と合わない場合は、受け付けない。鍵（JWK）に `alg` がある場合は、JWT の `alg` と同じでなければならない。
* RSA の鍵は、2048 ビット以上でなければならない。
* `exp` は必須とする。`exp` のない JWT は、受け付けない。`nbf` は任意である。
* `sub` は必須とする。`sub` のない JWT は、受け付けない。`sub` は、認証情報を見分けるために使う（[認証情報の見分け方](#認証情報の見分け方)）。
* `exp` と `nbf` は、リーダーの時刻と比べる。
* `exp` には、許容幅を設けない。`exp` の時刻になった JWT は、受け付けない。
* `nbf` には、60 秒の許容幅を設ける。`nbf` の 60 秒前から、受け付ける。発行元の時計が進んでいると、発行した直後の JWT が使えなくなるためである。許容幅は、設定項目にしない。
* `audience` は必須とする。JWT の `aud` に、`audience` と完全に一致する値がなければ、受け付けない。`aud` は、文字列でも、文字列の配列でもよい。`aud` のない JWT は、受け付けない。
* 公開鍵（JWKS）は、10 分ごとに取り直す。この間隔は、発行元が外した鍵を、DB が受け付け続ける最長の時間になる。
* 知らない鍵 ID（`kid`）が来たときにも取り直す。ただし、同じ発行元については、前の取得から 10 秒たつまで、取り直さない。知らない `kid` を送り続けられても、発行元への問い合わせが増えないようにするためである。
* 取り直しに失敗している間は、手元にある鍵で検証を続ける。
* 取り直す間隔は、設定項目にしない。
* `jwks_url` のスキームは、`https` でなければならない。ホストがループバックアドレス（`127.0.0.0/8`、`::1`）か `localhost` の場合に限り、`http` も受け付ける。それ以外の URL は、`CREATE TOKEN ISSUER` と `ALTER TOKEN ISSUER` でエラー（`INVALID_VALUE`）とする。TLS のない経路では、途中の誰かが鍵を差し替え、発行元が署名していないトークンを DB に受け付けさせられるためである。ループバックの経路は、ホストの外を通らない。
* `https` の取得では、発行元のサーバー証明書を、OS が信頼する CA で検証する。検証に通らない取得は、失敗とする。
* 1 回の取得は、接続から応答の本文を読み終えるまでで、10 秒で打ち切る。打ち切った取得は、失敗とする。止まった取得が、鍵を待つ処理を止め続けないようにするためである。
* 応答の本文は、1 MiB まで読む。それより大きい応答は、残りを読まずに、失敗とする。どんな大きさの応答も、メモリに入れないためである。
* リダイレクトには、従わない。`2xx` 以外の応答は、リダイレクト（`3xx`）を含めて、失敗とする。運用者が指定していないホストから、鍵を取らないためである。
* 本文が JWKS として読めない場合も、失敗とする。失敗した取得は、手元の鍵を変えない。
* 取得は、発行元を作ったときと、サーバーが起動したときに始め、その後は上の間隔で続ける。
* 高可用性構成では、各ノードが、自分で取得する。リーダーだけが取得すると、新しいリーダーが鍵を持たずに始まり、最初の取得までのすべての JWT が失敗するためである。`jwks_fetch_failing` と `jwks_fetch_recovered` の行は、各ノードが、自分の取得について出す。
* ロールは、トークンの中の指定した項目から決める。項目の値が配列の場合は、複数のロールの権限を合わせたものになる。
* `role_claim` の項目の値は、文字列か、文字列の配列とする。項目がない場合、空の配列の場合、それ以外の型の場合は、認証のエラー（`UNAUTHENTICATED`）とする。
* 値にあるロールの名前のうち、DB にないものは無視する。DB にあるロールが 1 つもない場合は、認証のエラー（`UNAUTHENTICATED`）とする。
* ロールを作成または削除すると、次の文から反映する。
* テナントをトークンの中の項目から決めた場合、そのトークンは解決された**テナント型とテナント ID の組 `(type, id)`** に縛られ、その組のトランザクションと `Query` しか実行できない。ロールが `ANY TENANT` などの権限を持っていても、トークンの値に縛られる。
* テナント型の決め方は、発行元の `tenant_type`（固定のテナント型名 `'<名前空間>.<型名>'`、`.` を含まない場合は `public.<型名>`）または `tenant_type_claim`（JWT 内のクレーム名）のどちらか一方で指定する。
  * `tenant_claim` が非 `NULL`（既定値 `'tenant_id'`）のときは、`tenant_type` と `tenant_type_claim` のちょうど一方を指定しなければならない。両方指定した場合、どちらも指定しない場合、または `tenant_claim = NULL`（テナントに縛らない発行元）なのにどちらかを指定した場合は、エラー（`INVALID_REQUEST`）とする。
  * `tenant_type` に存在しない型を指定した場合は `OBJECT_NOT_FOUND`、[テナント型](types.ja.md#テナント型)でない通常の `CREATE TYPE` や組み込み型を指定した場合は `INVALID_REQUEST` とする。発行元が `tenant_type` で参照しているテナント型は、`DROP TYPE` できない（`DEPENDENTS_EXIST`）。
* テナントに縛られた JWT は、そのテナント全体に対するテーブル・Stream 単位の権限を与える（1 ユーザー 1 テナントのアプリでのクライアント接続、またはアプリのサーバーが処理中のテナント以外に誤って触れないようにする権限の絞り込みに使う）。1 つのテナントの中に権限の異なる複数の利用者がいるアプリでは、行単位の認可や業務ルール（[データベース内での業務ロジックの実行](../non-goals.ja.md#データベース内での業務ロジックの実行)）をアプリのサーバーが仲介して担う（[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
* JWT に `tenant_claim` の項目がある場合、`tenant_type_claim` を使う発行元ではその項目の値が実在するテナント型名の文字列でなければ認証のエラー（`UNAUTHENTICATED`）とする。そのうえで、`tenant_claim` の項目の値が文字列でなかったり、そのテナント型の正規文字列形式（[テナント ID](tenants.ja.md#テナント-id)）を満たさなかったりする場合は、認証のエラー（`UNAUTHENTICATED`）とする。
* `tenant_claim = NULL` の発行元、または JWT の中に `tenant_claim` の項目がないトークンは、テナントに縛られず、ロールの権限だけで判断する。
* 項目の名前の既定値は、`role_claim = 'role'`、`tenant_claim = 'tenant_id'`、`tenant_type = NULL`、`tenant_type_claim = NULL` とする。
* `ALTER TOKEN ISSUER` で変更できるのは、`jwks_url`、`audience`、`role_claim`、`tenant_claim`、`tenant_type`、`tenant_type_claim` とする（`tenant_type` と `tenant_type_claim` を切り替える場合は、外す側に `NULL` を指定する）。`issuer` は変更できない。発行元を替える場合は、作り直す。
* 設定を変更すると、その発行元の JWT で張られている接続を、すぐに切る。クライアントは、新しい設定の下で認証し直す。
* 発行元は `DROP TOKEN ISSUER` で削除できる。削除した発行元の JWT で張られている接続は、すぐに切る。一覧は [`system.token_issuers`](system-views.ja.md#systemtoken_issuers) で見られる。

### 認証情報の見分け方

* DB が発行したトークンでは、同じトークンを、同じ認証情報とする。
* JWT では、発行元と `sub` が同じ JWT を、同じ認証情報とする。JWT の値が違っても、同じ認証情報である。
* 認証なしで動かしている場合は、すべての接続を、1 つの同じ認証情報とする。
* システムビューと監査イベントでは、認証情報を、`token_name`、`token_issuer_name`、`subject` で表す（[`system.queries`](system-views.ja.md#systemqueries-と-kill-query)）。

### 認証の失敗

* 認証の失敗は、原因ごとに `osmia_auth_failures_total` で数える（[監視指標](operations.ja.md#監視指標)）。クライアントへのエラーにも、ログにも、原因を書かないため（[監査](errors-and-logs.ja.md#監査)）、運用者が原因を知る手段は、この指標だけである。
* 原因は、[`defs/authfailures.txtpb`](../../defs/authfailures.txtpb) のどれかである。サーバーは、一覧の上から順に確かめ、最初に当てはまった原因で 1 回だけ数える。一覧にない原因では、数えない。

* `cause` のほかに、ラベルを持たない。発行元の名前、`kid`、`sub` のような、クライアントが決める値をラベルにすると、クライアントが系列の数を際限なく増やせるためである。
* 発行元の公開鍵を一度も取得できていない間に、その発行元の JWT が来た場合は、`UNAUTHENTICATED` ではなく、`ISSUER_KEYS_UNAVAILABLE`（`UNAVAILABLE`）を返す（[エラー](api.ja.md#エラー)）。新しいトークンを取り直しても解決せず、鍵を取得できれば同じトークンが通るためである。公式 SDK は、やり直す。
* 一度でも取得できた発行元では、取り直しに失敗していても、手元の鍵で検証する。その場合の失敗は、他の原因で数える。

### 最初の管理者

* 認証が有効な状態で起動したとき、`admin` のロールを持つトークンが 1 つもなければ、サーバーが、最初の `admin` のトークンを登録する。トークンの名前は、`admin` である。
* トークンの名前 `admin` は、最初の管理者のトークンのために予約する。`CREATE TOKEN admin` は、エラー（`INVALID_REQUEST`）とする。`DROP TOKEN admin` は、実行できる。別のロールのトークンが同じ名前を使っていて、最初のトークンを登録できなくなるのを防ぐためである。
* `--admin-token` を指定した場合は、その値を登録する。ファイルは、書かない。
* 指定していない場合は、値を自動で生成し、`<データディレクトリ>/admin-token` に、所有者だけが読めるファイルとして保存する。起動時のログには、ファイルの場所だけを表示する。`--in-memory` で起動した場合も、このファイルは書く。
* `admin` のロールを持つトークンがすでにある場合は、`--admin-token` の値を使わない。エラーにもしない。再起動のたびに、同じ設定が渡るためである。
* `--admin-token` の値に使える文字は、RFC 6750 の `b64token` の文字である。英数字、`-`、`.`、`_`、`~`、`+`、`/` と、末尾に続く `=` である。トークンは `Authorization: Bearer` のヘッダで送るので、Bearer トークンの標準に従う。
* `--admin-token` の値の長さは、1〜512 バイトとする。
* `--admin-token` の値が、文字と長さの規則に合わない場合は、起動しない。
* 高可用性構成では、すべてのノードに、同じ値を渡す。どのノードが最初のリーダーになっても、同じトークンが登録されるようにするためである。
* **原則の例外（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）：** 最初のトークンの受け取り方を、2 つ持つ。ファイルは、コンテナの外や、他のノードから読めない。ファイルだけでは、Docker Compose や Kubernetes の構成を、宣言だけで組めないためである。
* `admin` のトークンを紛失した場合は、サーバーを停止した状態で `osmia create-admin-token --data-dir <ディレクトリ>` を実行する。
* `osmia create-admin-token` は、名前が `admin` のトークンを、`admin` のロールで作り直す。古い値は、使えなくなる。名前が `admin` のトークンがなければ、新しく作る。

## 権限

```sql
CREATE ROLE [IF NOT EXISTS] <ロール>;
DROP ROLE [IF EXISTS] <ロール>;

GRANT <権限>, ... ON { SCHEMA | TENANT TYPE | TABLE | STREAM | CONSUMER | SCHEDULE } <名前> TO <ロール>;
GRANT <権限>, ... TO <ロール>;
GRANT <ロール> TO <ロール>;
```

```sql
CREATE ROLE billing_module;
CREATE ROLE app_server;
GRANT billing_module TO app_server;   -- ロールの入れ子

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE billing.invoices TO billing_module;
GRANT CREATE, ALTER, DROP ON SCHEMA billing TO billing_module;

GRANT EMIT ON STREAM billing.invoice_paid TO billing_module;
GRANT CONSUME ON STREAM billing.invoice_paid TO shipping_module;
GRANT CONSUME, SEEK ON CONSUMER shipping.billing_listener TO shipping_worker;
GRANT SELECT, REDRIVE ON CONSUMER shipping.billing_listener TO shipping_oncall;

GRANT CREATE SCHEMA TO billing_admin;
GRANT ANY TENANT ON TENANT TYPE billing.workspace_id TO app_server;
GRANT CROSS TENANT SELECT ON TENANT TYPE billing.workspace_id TO analyst;
GRANT ANY TENANT, PURGE TENANT ON TENANT TYPE billing.workspace_id TO tenant_ops;

REVOKE SEEK ON CONSUMER shipping.billing_listener FROM shipping_worker;
```

* `REVOKE` は、`GRANT` と同じ形で、`TO` の代わりに `FROM` と書く。
* `ON` のない `GRANT <権限>` には、インスタンスに対する権限（`CREATE SCHEMA`）を書く。テナントに対する権限（`ANY TENANT`、`CROSS TENANT SELECT`、`PURGE TENANT`）は、`ON TENANT TYPE <型名>` で[テナント型](types.ja.md#テナント型)ごとに付与する（存在しない型は `OBJECT_NOT_FOUND`、通常の `CREATE TYPE` や組み込み型は `INVALID_REQUEST`）。
* オブジェクトの所有者という概念は持たない。作った人かどうかに関係なく、権限だけで判断する。
* 新しく作ったロールは、何の権限も持たない。全員に自動で与えられる既定の権限は持たない。
* 与えた権限は [`system.grants`](system-views.ja.md#systemgrants) で、ロールの入れ子は [`system.roles`](system-views.ja.md#systemroles) で見られる。

| 対象 | 権限 |
| --- | --- |
| インスタンス | `CREATE SCHEMA`（名前空間を作る） |
| 名前空間 | `CREATE`（その中に名目型、テナント型、テーブル、Stream、Consumer、Schedule を作る）、`ALTER`（その中のオブジェクトを変更する。リンクの追加と削除、索引の作成、作り直し、削除と、ユニーク制約の作り直しを含む）、`DROP`（その中のオブジェクトを削除する）、`ALL`（その中の全オブジェクトへの全権限。ただし `ON TENANT TYPE` の権限は含まない） |
| テナント型（`TENANT TYPE`） | `ANY TENANT`、`CROSS TENANT SELECT`、`PURGE TENANT`（下表） |
| テーブル | `SELECT`、`INSERT`（`SET AUTO_INCREMENT` を含む）、`UPDATE`、`DELETE`、`TRUNCATE`、`PURGE`（`SUBJECT KEY` を宣言した Append-Only テーブルでの `PURGE SUBJECT`。`TENANT KEY` テーブルではそのテナント型の `ANY TENANT` も要り、テナントに縛られた JWT からは実行不可） |
| Stream | `EMIT`（同期 `EMIT INTO`、非同期 `EMIT ASYNC INTO`、まだ見えていないイベントの `CANCEL` および `EXTEND`、ならびにグローバル Stream への Schedule の作成。`EMIT ASYNC INTO` では宛先 Stream の `EMIT` 権限があれば宛先テナント型の `ANY TENANT` は要らないが、テナントに縛られた JWT からは実行不可）、`CONSUME`（その Stream に Consumer を作れる。名前空間の `CREATE` も必要）、`SELECT`（`FROM <stream>`、`scheduled_events()`、およびその Stream を購読する Consumer の `completed_events()` で読む）、`TRUNCATE` |
| Consumer | `CONSUME`（購読し、配信されたイベントの `ACK` / `NAK` / `DEFER` / `TERM` / `EXTEND` を行う。トランザクションの中での決着もこの権限で判断し、`TENANT KEY` Stream 上の Consumer ではそのテナント型の `ANY TENANT` も必要）、`SEEK`、`SELECT`（`dead_letters()` で DLQ を読む）、`REDRIVE`（`REDRIVE` で DLQ のイベントを再投入する。`WHERE` で戻す対象を選ぶために DLQ を読むことも、この権限で判断する）、`DELETE`（`DELETE FROM dead_letters()` で DLQ のイベントを消す。`WHERE` で消す対象を選ぶために DLQ を読むことも、この権限で判断する。構造化 `DeadLetterMutation` による DLQ への直接投入には `REDRIVE` と `DELETE` の両方を要する）、`PAUSE`（`PAUSE CONSUMER` と `RESUME CONSUMER` で、配信を止め、再開する） |
| Schedule | `TRIGGER`（`TRIGGER SCHEDULE` で手動発火する）、`PAUSE`（`PAUSE SCHEDULE` と `RESUME SCHEDULE` で自動発火を止め、再開する） |

| テナント型（`ON TENANT TYPE <型名>`）に対する権限 | 意味 |
| --- | --- |
| `ANY TENANT` | そのテナント型の任意のテナント ID を指定してトランザクションや `Query` を実行できる。テナントを指定せずに、そのテナント型を `TENANT KEY` に持つテーブルへの全テナント横断 DML ジョブを登録できる。そのテナント型を `TENANT KEY` に持つ Stream 上の Consumer の購読・決着を行える（テナントに縛られた JWT からは不可） |
| `CROSS TENANT SELECT` | テナントを指定せずに、読み取り専用の `Query` でそのテナント型を `TENANT KEY` に持つテーブルと Stream（DLQ・未可視イベント・完了記録 `completed_events()` を含む）を横断して読める |
| `PURGE TENANT` | そのテナント型のテナントに対して `PURGE TENANT`（`FORCE` を含む）、`FENCE TENANT`、`UNFENCE TENANT` を実行できる（同じテナント型の `ANY TENANT` も必要） |

* テナント型に対する権限がどの場面で要るかは、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。テナントを指定したリクエスト（テナントに縛られた JWT を含む）から `SHARED` を宣言した共有テーブルを読むときは、そのテーブルの `SELECT` 権限が要り、`CROSS TENANT SELECT` は要らない（[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）。

### リンクと権限

* パス（[リンクをたどる](expressions.ja.md#リンクをたどる)）は、それが読むすべてのテーブル（起点のテーブルまたは Stream を含む）の `SELECT` が要る。足りない場合は、エラー（`PERMISSION_DENIED`）とし、`message` にパスを書く。
* 強制リンクの検査（[リンクの検査](tables.ja.md#リンクの検査)）には、相手のテーブルの権限は要らない。検査はリンクの一部であり、ユニーク制約の検査が、その制約の一部であるのと同じである。
* リンク（既定の `LINK` および `LINK ... ENFORCED`）を作るには、リンク元オブジェクト（テーブルまたは Stream）を作るか変える権限に加えて、対象の通常テーブルの名前空間の `ALTER` が要る。リンクは対象のテーブルの `DROP TABLE` と主キー列の非互換な型変更（`LINK ... ENFORCED` では行の `DELETE` と `TRUNCATE TABLE` も）を止めるので、他の利用者が対象にできることを狭めるためである。同じ名前空間の中では、オブジェクトを変える文が、すでにこの権限を要る。

### ロールの入れ子

* `GRANT <ロール> TO <ロール>` で、ロールに別のロールの権限を含められる。権限は合わせたものになる。
* 循環する入れ子はエラー（`INVALID_REQUEST`）とする。
* 入れ子の段の数には上限がある（[上限](limits.ja.md#大きさと時間の上限)）。
* `SET ROLE` のような、ロールの切り替えは持たない。1つの認証情報が持つ権限は、常に同じである。

### 認証情報の管理

* ロール、トークン、トークンの発行元の作成・変更・削除、`GRANT`、`REVOKE` を実行できるのは、`admin` のロールを持つ認証情報だけとする。権限を管理できる人は自分に任意の権限を与えられるので、別の権限に分けても安全にならないためである。
* `DROP ROLE` で削除しようとしたロールに、紐づくトークンや他のロールへの `GRANT` が残っている場合はエラー（`DEPENDENTS_EXIST`）とする。先にトークンの削除や `REVOKE` を行う。

### 権限の変更・失効が効くタイミング

| 変更・失効 | 効くタイミング |
| --- | --- |
| `REVOKE` | 次の文から効く。実行中のトランザクションは、コミットのときにもう一度確かめ、権限がなくなっていればアボートする（`PERMISSION_DENIED`） |
| Consumer の `CONSUME` の `REVOKE` | その Consumer を購読している `Consume` ストリームを切る |
| `DROP TOKEN` / `DROP TOKEN ISSUER` / `ALTER TOKEN ISSUER` | 該当するトークンで張られている接続を、すぐに切る |
| トークンの有効期限切れ（`EXPIRES AT` / JWT の `exp`） | 期限を迎えた時点で既存のストリーム（`Transaction`・`Consume`）を `UNAUTHENTICATED` で切断し、次の操作も拒否する |

* 文による変更（`REVOKE`、`DROP TOKEN` など）は、その文を含む `ExecuteCatalogTx` がコミットしたときに起きる。

## 組み込みのロール

| ロール | 持つ権限 |
| --- | --- |
| `admin` | すべての権限 |
| `read_all` | 全テーブル・全 Stream・全 Consumer DLQ の `SELECT`、および全テナント型に対する `CROSS TENANT SELECT` |
| `monitor` | 全システムビューの読み取りと `/metrics` の取得 |

* 組み込みのロールは、削除も、権限の変更もできない。
* `admin` のロールを持つ認証情報が一つもなくなる操作は、エラー（`INVALID_STATE`）とする。

## システムビューの閲覧範囲

`system` 名前空間の各ビュー（[システムビュー](system-views.ja.md)）の閲覧権限と見える行の範囲は [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb)（`access_rules` と各ビューの `access`）にある。

* テナント別のビュー（`access` が `tenant` のビュー）は、リクエストに `tenant` を指定した場合はそのテナント型とテナント ID に一致する行だけを返し、`tenant` を省略した `Query` では `CROSS TENANT SELECT` を持つテナント型の行とテナントなしの行（`tenant IS NULL`）を返す（[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）。
* 同じ認証情報かどうかは、[認証情報の見分け方](#認証情報の見分け方)で見分ける。
* テナントに縛られた JWT が読めるのは、テナント別のビューと、`system.jobs` と `system.queries` の自分の行だけである。それ以外のビューを読もうとした場合は、エラー（`PERMISSION_DENIED`）とする。テナントに渡したトークンで、他のテナントの存在や規模が分からないようにするためである。全体集計のビューには、全テナントを合わせた量が現れる。

## 監査

* ロール、トークン、権限の変更と、DDL と、マイグレーションの記録の更新（[記録](migrations.ja.md#記録)）と、`FENCE TENANT`・`UNFENCE TENANT` と、運用制御の文（[文の送り方](sql.ja.md#文の送り方)）は、実行した認証情報と一緒に、サーバーのログへ監査イベントとして出力する（[監査](errors-and-logs.ja.md#監査)）。
* それ以上の監査の機能（監査ログの専用のテーブルなど）は持たない。
