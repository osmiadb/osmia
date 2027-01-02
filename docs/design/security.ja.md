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

### 静的トークン

```sql
CREATE TOKEN [IF NOT EXISTS] <トークン> SET <項目> = <値>, ...;
ALTER TOKEN <トークン> SET <項目> = <値>, ...;
DROP TOKEN [IF EXISTS] <トークン>;
```

```sql
CREATE TOKEN app_key SET
  role   = 'app_server',
  sha256 = '4f9a2b8c1d0e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d0e9f8a7b6c5d4e3f2a';

CREATE TOKEN ci_key SET
  role       = 'app_server',
  sha256     = '8e7d6c5b4a3f2e1d0c9b8a7f6e5d4c3b2a1f0e9d8c7b6a5f4e3d2c1b0a9f8e7d',
  expires_at = '2027-03-31T00:00:00+09:00';

ALTER TOKEN ci_key SET expires_at = '2027-06-30T00:00:00+09:00';
DROP TOKEN app_key;
```

| `SET` 設定項目 | 既定値 | 内容 |
| --- | --- | --- |
| `role` | 必須 | 結び付けるロールの名前（[名前の規則](limits.ja.md#名前の規則)に違反する場合は `INVALID_VALUE`、存在しないロールは `OBJECT_NOT_FOUND`） |
| `sha256` | 必須 | トークンの平文値の ASCII バイト列の SHA-256 ダイジェスト（小文字の 16 進数 64 桁。形式違反は `INVALID_VALUE`、他のトークンがすでに使っている値は `INVALID_REQUEST`） |
| `expires_at` | `NULL` | 有効期限の時刻（`TIMESTAMP` のリテラルと同じ書式。`NULL` は無期限） |

* **正規トークン形式とクライアント生成・検証子登録：**
  * 静的トークンの平文値は、接頭辞 `osmia_tok_` に 32 バイト（256 ビット）の暗号論的乱数のパディングなし RFC 4648 base64url 符号化（`[A-Za-z0-9_-]{43}`、末尾文字の未使用下位 2 ビットが `0` である正規形のみ）を続けた固定 53 バイトの ASCII 文字列とする。RFC 6750 の `b64token`（[API](api.ja.md#設計方針)）を満たし、かつ `.` を含まないため 3 パート JWT と字句だけで一意に見分けられる。
  * DB はトランザクションの中でトークンの平文値を生成せず、受け取らず、応答の行としても返さない（`CREATE TOKEN`・`ALTER TOKEN`・`DROP TOKEN` はいずれも 0 行を返し、[冪等キー](transactions.ja.md#冪等キーidempotency_key)による再送でも同じ応答を返す。実装する Milestone で [`defs/statements.txtpb`](../../defs/statements.txtpb) に反映する）。呼び出し側が [`osmia auth keygen`](cli.ja.md#osmia-auth)、[公式 SDK](sdk.ja.md#接続認証機能レベル)、または外部のシークレット管理基盤で平文値を生成・保持し、DB にはその SHA-256 検証子（`sha256`）だけを登録する。
* **一意性とライフサイクル：**
  * トークンはロールに直接結び付ける。ユーザーという別のオブジェクトは設けない。
  * 1 つのリクエストの `Authorization: Bearer <token>` からトークンを一意に特定するため、異なるトークンに同じ `sha256` を登録・変更する操作はエラー（`INVALID_REQUEST`）とする（同じ `ExecuteCatalogTx` 内で旧トークンを先に `DROP TOKEN` してから新トークンに同じ `sha256` を登録する改名は実行できる）。
  * トークンは `CREATE TOKEN` を含む `ExecuteCatalogTx` がコミットした後に使える。`ALTER TOKEN`（3 項目のうち 1 項目以上を指定）および `DROP TOKEN` がコミットすると、そのトークン名で張られている既存の接続をすぐに切る。
  * トークンの一覧（`sha256` と最終使用日時 `last_used_at` を含む）は [`system.tokens`](system-views.ja.md#systemtokens) で見られる。平文値は DB 内に存在せず表示されない。`last_used_at` は各ノードが `<データディレクトリ>/token-usage` に最大 1 分に 1 回保存し、`catalog_version` は上げない（`--in-memory` ではメモリ上にだけ保持する）。
  * 無停止でトークンを入れ替えるときは、同じ名前を `ALTER TOKEN` で上書きせず（上書きすると古い値を使う既存の接続がただちに切れる）、新しい名前のトークンを追加してアプリを切り替え、`system.tokens.last_used_at` で古いトークンが使われなくなったことを確かめてから `DROP TOKEN` する。環境ごとの宣言的な管理は [`auth.toml` と `osmia auth`](cli.ja.md#osmia-auth) で行う。

### 外部の認証基盤が発行する JWT

```sql
CREATE TOKEN ISSUER [IF NOT EXISTS] <発行元> FOR <issuer文字列リテラル> SET <項目> = <値>, ...;
ALTER TOKEN ISSUER <発行元> SET <項目> = <値>, ...;
DROP TOKEN ISSUER [IF EXISTS] <発行元>;
```

* **`TOKEN issuer` と `TOKEN ISSUER set` の区別：** `TOKEN` の直後が引用符なしの `issuer`（ASCII の大文字・小文字を区別しない）のときは、次のトークン以降で静的トークンとトークン発行元を見分ける。`issuer` の直後が文末または `;` の場合、または `issuer` の直後が引用符なしの `SET`、識別子、`=` の順（5 トークン先読み）である場合は静的トークン文（名前が `issuer` の `TOKEN`）として読み、それ以外は `TOKEN ISSUER` 文として読む。

```sql
-- テナントに縛られたユーザー向け JWT 発行元（roles を上限として role_claim との積集合を付与）
CREATE TOKEN ISSUER customer_portal_auth FOR 'https://auth.example.com' SET
  jwks_url     = 'https://auth.example.com/.well-known/jwks.json',
  audience     = 'osmia-portal',
  roles        = ARRAY['portal_member', 'portal_viewer'],
  role_claim   = 'osmia_roles',
  tenant_type  = 'billing.workspace_id',
  tenant_claim = 'workspace_id';

-- 単一のワークロード（CI や BFF サービスアカウント）に固定した M2M OIDC 発行元
CREATE TOKEN ISSUER billing_bff_workload FOR 'https://accounts.google.com' SET
  jwks_url = 'https://www.googleapis.com/oauth2/v3/certs',
  audience = 'osmia-prod',
  subject  = '114422335566778899000',
  roles    = ARRAY['billing_service'];
```

| 発行元クレーム句（作成時のみ） | 内容 |
| --- | --- |
| `FOR <issuer文字列リテラル>` | JWT の `iss` クレームとバイト単位で完全一致する空でない文字列リテラル（空文字列は `INVALID_VALUE`）。作成後に変更できない |

| `SET` 設定項目 | 既定値 | 内容 |
| --- | --- | --- |
| `jwks_url` | 必須 | 公開鍵セット（JWKS）の URL。`https`（ホストがループバック `127.0.0.0/8`・`::1` または `localhost` のときのみ `http` も可。それ以外は `INVALID_VALUE`） |
| `audience` | 必須 | JWT の `aud` クレーム（文字列または文字列配列）に含まれるべき空でない文字列 |
| `roles` | 必須 | この発行元が許可するロールの上限集合（`ARRAY['...', ...]` 形式の 1 要素以上・重複なしのロール名配列。空配列・重複・空文字列は `INVALID_VALUE`、存在しないロールは `OBJECT_NOT_FOUND`） |
| `subject` | `NULL` | 非 `NULL` のときは JWT の `sub` がこの空でない妥当な UTF-8 文字列と完全一致するトークンだけを受け付ける（上限は[上限](limits.ja.md#大きさと時間の上限)） |
| `role_claim` | `NULL` | `NULL` のときは検証済み JWT に `roles` の全ロールを付与する。非 `NULL` のときは JWT ペイロード最上位のそのリテラルキーの値（文字列または 1 要素以上の文字列配列）と `roles` の**積集合**を付与する |
| `tenant_type` | `NULL` | JWT を縛る固定の[テナント型](types.ja.md#テナント型)名（`<名前空間>.<型名>`、`.` なしは `public.<型名>`。存在しない型は `OBJECT_NOT_FOUND`、非テナント型は `INVALID_REQUEST`）。`tenant_claim` と対称必須 |
| `tenant_claim` | `NULL` | テナント ID を取り出す JWT ペイロード最上位のリテラルキー名（空文字不可）。`tenant_type` と対称必須（両方 `NULL` か両方非 `NULL` のどちらかのみとし、片方だけの指定は `INVALID_REQUEST`） |

* **複数の `TOKEN ISSUER` と一意解決の排他規則（`(issuer, audience)` 曖昧性の排除）：**
  * 同じ外部 IdP（同じ `issuer` URL）を複数のサービスアカウント（`subject` 固定の M2M OIDC）や用途別 `audience` で安全に共有できるよう、`issuer` 単体の一意制約は課さない。また 1 インスタンスあたりの `TOKEN ISSUER` 数には上限がある（[上限](limits.ja.md#大きさと時間の上限)）。
  * 代わりに、単一の `aud` 値を持つ任意の JWT `(iss, aud, sub)` に対して照合すべき `TOKEN ISSUER` が常に高々 1 個に定まるよう、同じ `(issuer, audience)` の組を持つ複数の `TOKEN ISSUER` は、① `subject IS NULL` の発行元が **1 個だけ**あるか、② **すべて `subject IS NOT NULL`** で互いに異なる `subject` を持つかのどちらかだけを許す。同じ `(issuer, audience)` に `subject IS NULL` と `subject IS NOT NULL` を混在させる操作、または同じ `(issuer, audience, subject)` を重複させる操作は、`CREATE`・`ALTER` の時点でエラー（`INVALID_REQUEST`）とする。配列の `aud` を持つ JWT が複数の `TOKEN ISSUER` に同時に一致した場合は、認証の 8 段階目（`audience_ambiguous`）で拒否する。
* **環境別認証マニフェスト（`auth.toml`）と宣言的同期：**
  * 静的トークン（`TOKEN`、初期管理者用の予約名 `admin` を除く）と外部 JWT 発行元（`TOKEN ISSUER`）は環境ごとに検証子や URL・`audience`・`subject` が異なるため、`schema.sql` と共有の `migrations/*.sql` には書かず（[スキーマの宣言](migrations.ja.md#スキーマの宣言)）、環境変数を型付きで参照できる専用マニフェスト `auth.toml` で宣言して [`osmia auth check` と `osmia auth sync`](cli.ja.md#osmia-auth) によって静的なスキーマ整合検査と追加・変更・削除の単一 `ExecuteCatalogTx` 収束を行う。環境ごとに汎用 SQL スクリプトを流す仕組みは設けない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)、[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* **署名・時刻・JWKS 取得：**
  * 受け付ける署名アルゴリズムは、`RS256`、`RS384`、`RS512`、`PS256`、`PS384`、`PS512`、`ES256`、`ES384`、`ES512` とする（設定項目にはしない。共通鍵の `HS256` などと `none` は受け付けない）。JWT ヘッダの `alg` が鍵の種類や JWK の `alg` と合わない場合、または RSA 鍵が 2048 ビット未満または 8192 ビットを超える場合は受け付けない（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
  * `iss`、`aud`、`sub`、`exp` はすべて必須とする（`nbf` は任意）。時刻は OS の時計（[時刻](transactions.ja.md#時刻)）と比べ、`exp` には許容幅を設けず（`exp` の時刻以降は拒否）、`nbf` には固定で 60 秒の許容幅を設ける（`nbf` の 60 秒前から受け付ける）。
  * JWKS のキャッシュ、10 分ごとの定期再取得、知らない `kid` 受信時の再取得（同じ `TOKEN ISSUER` につき前回取得から 10 秒のクールダウン付き）、および [`system.token_issuer_stats`](system-views.ja.md#systemtoken_issuer_stats) がノードごとに返す取得状態（`jwks_fetch_failing`・`jwks_fetched_at`）は、`issuer` 文字列ではなく **`TOKEN ISSUER` オブジェクトごと**に独立して持つ。
  * `https` の取得では OS が信頼する CA でサーバー証明書を検証し、1 回の取得は 10 秒・応答本文 1 MiB で打ち切り、リダイレクト（`3xx`）を含む `2xx` 以外、鍵数の[上限](limits.ja.md#大きさと時間の上限)を超える JWKS、および不正な JWKS は失敗とする（失敗時は手元の鍵キャッシュを変えない）。取得は発行元の作成時と各ノードの起動時に始め、高可用性構成では各ノードが自分で取得する。
* **ロール上限（`roles`）とテナント束縛（厳格検査・フォールバック禁止）：**
  * `roles` はその発行元が与えうる DB ロールの明示的な上限（allowlist）である。外部 IdP 側で想定外のロール名（`'admin'` など）がクレームに混入しても、`roles` に含まれない権限へ昇格することは構造的に起きない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。`TOKEN ISSUER` の `roles` が参照しているロールは `DROP ROLE` できない（`DEPENDENTS_EXIST`）。
  * `role_claim IS NULL` のときは `roles` の全ロールの権限を合わせたものを付与する。`role_claim IS NOT NULL` のときは、JWT ペイロード最上位オブジェクトのそのリテラルキー（ドットやスラッシュを含んでいても入れ子パスとしては解釈しない）の値を取り出し、文字列または 1 要素以上の文字列配列でなければ `UNAUTHENTICATED`（`claim_invalid`）とし、その値と `roles` の**積集合**（かつ現時点でカタログに存在するロール）が 1 つ以上あればその和集合を付与し、空であれば `UNAUTHENTICATED`（`role_unknown`）とする。
  * `tenant_type` と `tenant_claim` が非 `NULL` の発行元では、JWT ペイロード最上位のリテラルキー `tenant_claim` の値が文字列であり、かつ `tenant_type` の正規文字列形式（[テナント ID](tenants.ja.md#テナント-id)）を満たすことを必須とし、解決された**テナント型とテナント ID の組 `(tenant_type, id)`** にそのトークンを縛る。**クレームが欠落している場合や型・形式が合わない場合は必ず `UNAUTHENTICATED`（`claim_invalid`）で拒否し、テナント非束縛へフォールバックすることはしない。** 発行元が `tenant_type` で参照しているテナント型は `DROP TYPE` できない（`DEPENDENTS_EXIST`）。
  * `tenant_type` と `tenant_claim` がともに `NULL` の発行元だけが、テナントに縛られないトークンを発行できる。
  * `tenant_type` と `tenant_claim` は認証情報の**パーティションのスコープ**だけをその単一テナント `(tenant_type, id)` に絞り、その単一テナントのデータ操作の中で何を許すかは付与された**ロールの権限**だけで直交して決まる（[権限](#権限)）。1 ユーザー 1 テナントのクライアント（ブラウザやモバイル）に直接渡す JWT には読み取りや同期 `EMIT` などの最小ロールを与え、テナント単位で影響範囲（Blast Radius）を隔離したい BFF やエッジワーカー用の JWT には `EMIT ASYNC`・`CONSUME`・`PURGE` などの必要なロールを与える使い分けを、同じ仕組みの上で行える。1 つのテナントの中に権限の異なる複数の利用者がいるアプリでは、行単位の認可や業務ルール（[データベース内での業務ロジックの実行](../non-goals.ja.md#データベース内での業務ロジックの実行)）をアプリのサーバーが仲介して担う（[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)）。
* **変更と削除：**
  * `FOR <issuer文字列リテラル>` を `SET` 句の外へ分離しているため、`SET` の 7 項目はすべて `ALTER TOKEN ISSUER <発行元> SET <項目> = <値>, ...` でオンライン変更できる（省略可能な項目を未設定に戻すときは `NULL` を指定する）。設定を変更すると、その発行元名で張られている既存の接続をすぐに切る（`jwks_url` が変わっていなければ各ノードの JWKS 鍵キャッシュはそのまま引き継ぐ）。`FOR` の `issuer` 文字列自体を変える場合は、同じ `ExecuteCatalogTx` 内で `DROP TOKEN ISSUER` と `CREATE TOKEN ISSUER` を並べて置き換える。
  * 発行元は `DROP TOKEN ISSUER` で削除でき、削除した発行元名で張られている接続はすぐに切る。一覧は [`system.token_issuers`](system-views.ja.md#systemtoken_issuers) で見られる。

### 認証情報の見分け方

* 静的トークンでは、同じトークンを、同じ認証情報とする。
* JWT では、一致した **`TOKEN ISSUER` の名前（`token_issuer_name`）と `sub` の組**が同じ JWT を、同じ認証情報とする。JWT の文字列値が更新されても同じ認証情報であり、同じ IdP `iss` でも別の `TOKEN ISSUER` に一致した接続は別の認証情報として扱う。
* 認証なしで動かしている場合は、すべての接続を、1 つの同じ認証情報とする。
* システムビューと監査イベントでは、認証情報を、`token_name`、`token_issuer_name`、`subject` で表す（[`system.queries`](system-views.ja.md#systemqueries-と-kill-query)）。

### 認証の失敗

* 認証の失敗は、原因ごとに `osmia_auth_failures_total` で数える（[監視指標](operations.ja.md#監視指標)）。クライアントへのエラーにも、ログにも、原因を書かないため（[監査](errors-and-logs.ja.md#監査)）、運用者が原因を知る手段は、この指標だけである。
* 原因は、次の 15 段階の順（実装する Milestone で [`defs/authfailures.txtpb`](../../defs/authfailures.txtpb) に反映する）で上から順に確かめ、最初に当てはまった原因で 1 回だけ数える。
  1. `token_missing`：`Authorization: Bearer <token>` ヘッダがない、または空である。
  2. `token_malformed`：Bearer 形式でない、または[静的トークン](#静的トークン)の正規形式（`osmia_tok_<43文字>`）でも 3 パート JWT 形式でもない。
  3. `token_unknown`：静的トークンの正規形式だが、その SHA-256 ダイジェストに一致するトークンが存在しない。
  4. `token_expired`：静的トークンの `expires_at` を過ぎている。
  5. `issuer_unknown`：JWT ペイロードの `iss` が文字列として存在しないか、その `issuer` を持つ `TOKEN ISSUER` が 1 つもない。
  6. `audience_mismatch`：`iss` が一致する `TOKEN ISSUER` の中に、JWT の `aud` と一致する `audience` を持つものが 1 つもない。
  7. `subject_mismatch`：`(iss, aud)` が一致する `TOKEN ISSUER` はあるが、JWT に文字列の `sub` がないか、どの `subject` 条件とも一致しない。
  8. `audience_ambiguous`：配列の `aud` が複数の `TOKEN ISSUER` に同時に一致した。
  9. `issuer_keys_unavailable`：一致した `TOKEN ISSUER` の公開鍵をまだ一度も取得できていない（クライアントには `UNAUTHENTICATED` ではなく `UNAVAILABLE` の `ISSUER_KEYS_UNAVAILABLE` を返し、公式 SDK に再試行させる）。
  10. `key_unknown`：ヘッダの `alg` が許可外、または JWKS に一致する `kid` / 鍵種別・許容鍵長（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）がない。
  11. `signature_invalid`：JWS 署名の検証に失敗した。
  12. `claim_invalid`：必須クレーム `exp`・`sub`（および任意の `nbf`）の型不正、`role_claim` 指定時のクレーム欠落・型不正・空配列、または `tenant_claim` 指定時のクレーム欠落・非文字列・`tenant_type` 正規形式違反。
  13. `jwt_expired`：`exp` の時刻に達している。
  14. `jwt_not_yet_valid`：`nbf - 60 秒` より前の時刻である。
  15. `role_unknown`：解決されたロール集合（`role_claim` があるときは `roles` との積集合）が空である。
* `cause` のほかに、ラベルを持たない。発行元の名前、`kid`、`sub` のような値をラベルにすると、クライアントが系列の数を増やせるためである。
* 一度でも公開鍵を取得できた `TOKEN ISSUER` では、定期再取得に失敗していても手元の鍵で検証を続け、その場合の失敗は上の他の原因で数える。

### 最初の管理者

* 認証が有効な状態で起動したとき、テナントに縛られずに `admin` のロール（ロールの入れ子による継承を含む）を持ちうる認証手段（有効期限切れでない静的トークン、または `tenant_type IS NULL` で `roles` に `admin` を継承するロールを含む `TOKEN ISSUER`）が 1 つもなければ、サーバーが、最初の `admin` のトークンを登録する。トークンの名前は、`admin` である（テナントに縛られた `TOKEN ISSUER` は Meta Shard のカタログ操作を実行できないため、ここでは数えない）。
* トークンの名前 `admin` は、最初の管理者のトークンのために予約する。`CREATE TOKEN admin` および `ALTER TOKEN admin` はエラー（`INVALID_REQUEST`）とし、[`osmia auth sync`](cli.ja.md#osmia-auth) も名前が `admin` のトークンを変更・削除しない。`DROP TOKEN admin` は実行できる。別のロールのトークンが同じ名前を使っていて最初のトークンを登録できなくなるのを防ぎ、かつ起動設定で管理する初期管理者トークンと `auth.toml` の宣言対象が衝突しないようにするためである。
* `--admin-token` を指定した場合は、その SHA-256 ダイジェストを登録する。ファイルは、書かない。
* 指定していない場合は、[静的トークン](#静的トークン)の正規形式（`osmia_tok_<43文字>`）の値を自動で生成してその SHA-256 ダイジェストを登録し、平文値を `<データディレクトリ>/admin-token` に所有者だけが読み書きできるファイル（権限 `0600`）として保存する。起動時のログには、ファイルの場所だけを表示する。`--in-memory` で起動した場合も、このファイルは書く。
* テナントに縛られずに `admin` のロールを持ちうる有効な認証手段がすでにある場合は、`--admin-token` の値を使わない。エラーにもしない。再起動のたびに、同じ設定が渡るためである。
* `--admin-token` の値も、[静的トークン](#静的トークン)の正規形式（`osmia_tok_<43文字>`）に従う（[`osmia auth keygen`](cli.ja.md#osmia-auth) で生成できる）。正規形式に合わない場合は、終了コード `3` で起動しない（低エントロピーな文字列の設定や JWT との形式衝突を起動時に構造で防ぐ）。
* 高可用性構成では、すべてのノードに、同じ値を渡す。どのノードが最初のリーダーになっても、同じトークンが登録されるようにするためである。
* **原則の例外（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）：** 最初の管理者トークンの受け渡し方を、起動設定（`--admin-token`）と自動生成ファイルの 2 つ持つ。サーバーが RPC を受け付ける前の鶏と卵を解くための初期ブートストラップであり、ローカル開発ではフラグなしで即座に始められ、コンテナや高可用性構成ではファイルを取り出さずに宣言だけで組めるようにするためである。稼働後のその他のトークンと発行元の宣言的管理は [`auth.toml`](cli.ja.md#osmia-auth) に一本化する。
* `admin` のトークンを紛失した場合は、サーバーを停止した状態で `osmia create-admin-token --data-dir <ディレクトリ>` を実行する。
* `osmia create-admin-token` は、正規形式（`osmia_tok_<43文字>`）の新しい値を生成し、カタログ上の名前が `admin` のトークンを `admin` のロールとその SHA-256 ダイジェストで作り直したうえで（なければ新しく作り、古い値は使えなくなる）、平文値を `<データディレクトリ>/admin-token` に所有者のみ読み書き可能（権限 `0600`）なファイルとして保存する。

## 権限

```sql
CREATE ROLE [IF NOT EXISTS] <ロール>;
DROP ROLE [IF EXISTS] <ロール>;

GRANT <権限>, ... ON { SCHEMA | TENANT TYPE | TABLE | STREAM | QUEUE | CONSUMER | SCHEDULE } <名前> TO <ロール>;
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
GRANT SUBSCRIBE ON STREAM billing.invoice_paid TO shipping_module;
GRANT CONSUME ON CONSUMER shipping.billing_listener TO shipping_worker;
GRANT SELECT, REDRIVE ON CONSUMER shipping.billing_listener TO shipping_oncall;
GRANT EMIT, CONSUME ON QUEUE billing.payment_retries TO billing_module;
GRANT EMIT ASYNC ON QUEUE audit.security_events TO billing_module;
GRANT CONSUME ON SCHEDULE billing.daily_report TO billing_worker;

GRANT CREATE SCHEMA TO billing_admin;
GRANT ANY TENANT ON TENANT TYPE billing.workspace_id TO app_server;
GRANT CROSS TENANT SELECT ON TENANT TYPE billing.workspace_id TO analyst;
GRANT FENCE, PURGE ON TENANT TYPE billing.workspace_id TO tenant_ops;

REVOKE CONSUME ON CONSUMER shipping.billing_listener FROM shipping_worker;
```

* `REVOKE` は、`GRANT` と同じ形で、`TO` の代わりに `FROM` と書く。
* `ON` のない `GRANT <権限>` には、インスタンスに対する権限（`CREATE SCHEMA`）を書く。テナント型に対する権限（`ANY TENANT`、`CROSS TENANT SELECT`、`FENCE`、`PURGE`）は、`ON TENANT TYPE <型名>` で[テナント型](types.ja.md#テナント型)ごとに付与する（存在しない型は `OBJECT_NOT_FOUND`、通常の `CREATE TYPE` や組み込み型は `INVALID_REQUEST`）。
* オブジェクトの所有者という概念は持たない。作った人かどうかに関係なく、権限だけで判断する。
* 新しく作ったロールは、`system.*` システムビューに対する読み取りを含めて、何の権限も持たない。全員に自動で与えられる既定の権限は持たない。
* `system` 名前空間の各システムビューに対する読み取り権限は、テーブルと同じ形の `GRANT SELECT ON TABLE system.<ビュー名> TO <ロール>`（取り消しは `REVOKE SELECT ON TABLE system.<ビュー名> FROM <ロール>`）で個別に付与できる（存在しないビュー名は `OBJECT_NOT_FOUND`、`system` 名前空間またはシステムビューに対する `SELECT` 以外の権限の `GRANT` / `REVOKE` は `INVALID_REQUEST`）。
* 与えた権限（`system.<ビュー名>` への `SELECT` を含む）は [`system.grants`](system-views.ja.md#systemgrants) で、ロールの入れ子は [`system.roles`](system-views.ja.md#systemroles) で見られる。
* 名前空間、テナント型、テーブル、Stream、Queue、Consumer、または Schedule を `DROP` すると、そのオブジェクトに付与されていた権限は同じトランザクションの中で自動で削除される。
* **認証情報のスコープとロール権限の直交性：**
  * 認証済みの各接続は、① **パーティションのスコープ**（テナント非束縛：[静的トークン](#静的トークン)、`tenant_type IS NULL` の `TOKEN ISSUER`、および認証なし起動時の接続。または単一テナント `(T_0, id_0)` 束縛：`tenant_type` と `tenant_claim` を持つ `TOKEN ISSUER` の JWT）と、② **ロールの権限**（付与されたロールの継承閉包および組み込みロール）の独立した 2 軸を持つ。
  * 実行できる操作は常に**スコープとロール権限の積集合（`Scope ∩ Role`）**で決まる。スコープは外側のパーティション到達境界（テナント `(T_0, id_0)` に縛られた JWT は、たとえ `admin` や `monitor` ロールを持っていても `(T_0, id_0)` の外にある別テナント・Global Shard の直接操作・Meta Shard の `ExecuteCatalogTx` / `ApplyMigration`・非テナントまたは横断の `StartJob` / `ControlJob`・`tenant` 省略の共通 `Consume`・インスタンス／シャード横断の `Control`・`Clone`・`/metrics`・非テナントおよび横断のシステムビューには一切触れられない）だけを定め、その単一テナント `(T_0, id_0)` 内に完全に閉じる操作（モード ① の `Query`［`system.jobs` を含む］・`Watch`・`ExecuteTx`・`Transaction`［`FENCE TENANT` / `UNFENCE TENANT` / `PURGE TENANT` を含む］・`Extend`・単一テナント `StartJob` / `ControlJob`・`SubscribeInit.tenant = (T_0, id_0)` 指定の単一テナント `Consume`）の中でどの文・対象を実行できるかはロールの権限だけで決まる（JWT であること自体を理由に特定の単一テナント操作を一律拒否する例外規則は持たない。[設計原則](../principles.ja.md#設計原則)）。

| 対象 | 権限 |
| --- | --- |
| インスタンス | `CREATE SCHEMA`（名前空間を作る） |
| 名前空間 | `CREATE`（その中に名目型、テナント型、テーブル、Stream、Queue、Consumer、Schedule を作る）、`ALTER`（その中のオブジェクトを変更する。外部キー制約を含む制約の追加と削除、リンクの追加と削除、索引の作成、作り直し、削除と、ユニーク制約の作り直しを含む）、`DROP`（その中のオブジェクトを削除する）、`ALL`（その中の全オブジェクトへの全権限。`EMIT ASYNC` と `JOB` を含み、`ON TENANT TYPE` の権限は含まない） |
| テナント型（`TENANT TYPE`） | `ANY TENANT`、`CROSS TENANT SELECT`、`FENCE`、`PURGE`（下表） |
| テーブル | `SELECT`、`INSERT`（`SET AUTO_INCREMENT` を含む）、`UPDATE`、`DELETE`、`TRUNCATE`、`JOB`（そのテーブルの DML ジョブ枠を使うバックグラウンド DML ジョブ `START JOB` — `UPDATE` / `DELETE` の対象、および `INSERT ... SELECT` の入れる先と `FROM` 先頭の読む元の両方 — の登録・実行・非 `admin` による `ControlJob` に通常の DML 権限とあわせて要る） |
| Stream | `EMIT`（同一パーティションへの同期 `EMIT INTO`、およびまだ見えていないイベントの `CANCEL` と `EXTEND`）、`EMIT ASYNC`（パーティションをまたぐ非同期 `EMIT ASYNC INTO`。宛先 Stream が `TENANT KEY` 付きであっても宛先テナント型の `ANY TENANT` は要らない）、`SUBSCRIBE`（その Stream に `CREATE CONSUMER` で Consumer を作れる。Consumer を置く名前空間の `CREATE` も必要）、`SELECT`（`FROM <stream>` および `scheduled_events(<stream>)` で読む）、`TRUNCATE` |
| Queue | `EMIT`（同一パーティションへの同期 `EMIT INTO`、およびまだ見えていないイベントの `CANCEL` と `EXTEND`）、`EMIT ASYNC`（非同期 `EMIT ASYNC INTO`。規則は Stream と同じ）、`CONSUME`（`Consume` で購読し、配信されたイベントの `ACK` / `NAK` / `DEFER` / `TERM` / `EXTEND` を行う。トランザクション内の決着もこの権限で判断する）、`SELECT`（`unsettled_events(<queue>)`、`scheduled_events(<queue>)`、`dead_letters(<queue>)` で読む）、`INSERT`（`INSERT INTO dead_letters(<queue>)` で DLQ へイベントを直接格納する）、`REDRIVE`（`REDRIVE FROM dead_letters(<queue>)` で再投入する。`WHERE` と `RETURNING` の DLQ 読み取りもこの権限で判断する）、`DELETE`（`DELETE FROM dead_letters(<queue>)` で DLQ イベントを消す）、`TRUNCATE`（`TRUNCATE QUEUE`）、`PAUSE`（`PAUSE QUEUE` と `RESUME QUEUE`） |
| Consumer | `CONSUME`（`Consume` で購読し、配信されたイベントの `ACK` / `NAK` / `DEFER` / `TERM` / `EXTEND` を行う。トランザクション内の決着もこの権限で判断する）、`SELECT`（`unsettled_events(<consumer>)`、`dead_letters(<consumer>)` で未決着イベント・DLQ を読む）、`INSERT`（`INSERT INTO dead_letters(<consumer>)` で DLQ へイベントを直接格納する）、`REDRIVE`（`REDRIVE FROM dead_letters(<consumer>)` で再投入する。`WHERE` と `RETURNING` の DLQ 読み取りもこの権限で判断する）、`DELETE`（`DELETE FROM dead_letters(<consumer>)` で DLQ のイベントを消す）、`PAUSE`（`PAUSE CONSUMER` と `RESUME CONSUMER` で、配信を止め、再開する） |
| Schedule | `CONSUME`（`Consume` で購読し、配信されたティックの `ACK` / `NAK` / `DEFER` / `TERM` / `EXTEND` を行う。トランザクション内の決着もこの権限で判断する）、`SELECT`（`unsettled_events(<schedule>)`、`dead_letters(<schedule>)` で読む）、`REDRIVE`（`REDRIVE FROM dead_letters(<schedule>)` で再投入する。`WHERE` と `RETURNING` の DLQ 読み取りもこの権限で判断する）、`DELETE`（`DELETE FROM dead_letters(<schedule>)` で DLQ のティックを消す）、`TRIGGER`（`TRIGGER SCHEDULE` で手動発火する）、`PAUSE`（`PAUSE SCHEDULE` と `RESUME SCHEDULE` で自動発火を止め、再開する） |
| [`EVENT`](events.ja.md#変更削除権限観測) | `EMIT`（`EMIT INTO <event>`。`<クエリ>` 付きでは読む元の `SELECT` も要る）、`SELECT`（`FROM <event>` の `Query`・トランザクション内読み取り・`Watch`）、`TRUNCATE`（`TRUNCATE EVENT`）、`SUBSCRIBE`（その `EVENT` を `ON EVENT` に指定する `CREATE TASK` に、作成先名前空間の `CREATE` とあわせて要る）。付与は `GRANT <権限>, ... ON EVENT <event> TO <ロール>` で行う |
| [`TASK`](tasks.ja.md#利用者の文) | `SELECT`（`FROM <task>` の読み取り・`Watch`）、`INSERT`（`INSERT INTO <task>`。`ON CONFLICT DO UPDATE` では `UPDATE` も要る）、`UPDATE`（定義列の `UPDATE <task>`）、`DELETE`（終結済み行の `DELETE FROM <task>`）、`CANCEL`（`CANCEL TASK`）、`REDRIVE`（`REDRIVE TASK`）、`DISMISS`（`DISMISS TASK`）、`CONSUME`（`Pull`・`Consume`・`Renew`・`guards`・および `TASK` の決着 `ACK` / `NAK` / `DEFER` / `TERM`）、`TRUNCATE`（`TRUNCATE TASK [FORCE]`）、`PAUSE`（`PAUSE TASK` と `RESUME TASK`）、`JOB`（`TASK` を対象とするバックグラウンド DML ジョブ `START JOB` に各文の権限とあわせて要る）。なお `CREATE TASK` に要る権限（作成先名前空間の `CREATE`、`ON EVENT` での上流 `EVENT` の `SUBSCRIBE`、`ON TABLE <table> SCHEDULE` での親テーブルの `SELECT`、[`CANCEL IF ABSENT`](tasks.ja.md#親がないときcancel-if-absent) を指定する場合の参照先親テーブルすべての `SELECT`）は[利用者の文](tasks.ja.md#利用者の文)にある。付与は `GRANT <権限>, ... ON TASK <task> TO <ロール>` で行う |

| テナント型（`ON TENANT TYPE <型名>`）に対する権限 | 意味 |
| --- | --- |
| `ANY TENANT` | テナントに縛られていない認証情報が、そのテナント型の任意のテナント ID を `tenant` に指定してテーブル・Stream・Queue・システムビュー（ならびに実装する各 Milestone 以降の [`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)）に対するトランザクション、`Query`、`Watch`、`Extend`、単一テナントの `StartJob`・`ControlJob`・`Consume`、ならびに `TASK` の `Pull`・`Renew` を実行できる。`StartJob` の `START JOB CROSS TENANT ...` でそのテナント型を `TENANT KEY` に持つテーブル（および実装する Milestone 以降の `TASK`）への全テナント横断 DML ジョブを登録し、`ControlJob` でそれを操作できる。`tenant` を省略した共通 `Consume`（および実装する Milestone 以降の `TASK` の `Pull` / `Consume`）でそのテナント型を `TENANT KEY` に持つ Stream 上の Consumer、`TENANT KEY` Queue、および `TENANT KEY` `TASK` を全テナント横断購読・取得できる（単一テナント `(T_0, id_0)` に縛られた JWT は、自身の `(T_0, id_0)` に閉じる単一テナント操作では `ANY TENANT` を要さず、それ以外のテナントや非テナント・横断操作には `ANY TENANT` の有無にかかわらず到達できない） |
| `CROSS TENANT SELECT` | テナントに縛られていない認証情報が、テナントを指定せずに、読み取り専用の `Query` RPC の `CROSS TENANT [EXCLUDING FENCED] <query>` でそのテナント型を `TENANT KEY` に持つテーブル・Stream・Queue・Consumer（`unsettled_events()`・`scheduled_events()`・`dead_letters()` を含む）および実装する各 Milestone 以降の `EVENT`・`TASK` を横断して読める |
| `FENCE` | 対象テナントへの到達スコープ（テナント非束縛、または `(T_0, id_0)` に縛られた JWT）の範囲内で、対象テナントを指定したトランザクションによりそのテナント型のテナントに対して `FENCE TENANT`（`REPLACE` / `FORCE` を含む）および `UNFENCE TENANT`（`FORCE` を含む）を実行できる（非束縛認証情報でも同じテナント型の `ANY TENANT` は要らない） |
| `PURGE` | 対象テナントへの到達スコープ（テナント非束縛、または `(T_0, id_0)` に縛られた JWT）の範囲内で、対象テナントを指定したトランザクションによりそのテナント型のテナントに対して `PURGE TENANT`（`FORCE` を含む）を実行できる（非束縛認証情報でも同じテナント型の `ANY TENANT` は要らない。またテナント非束縛認証情報が同じテナント型の `ANY TENANT` と `PURGE` の両方を持つ場合は、`Control` の `DROP OUTBOX { FROM \| TO } TENANT <型名> <式>` も実行できる） |

* `ON TENANT TYPE <型名>` のうち、`ANY TENANT` と `CROSS TENANT SELECT` は複数パーティションへの到達・横断を開く権限であるためテナント非束縛の認証情報でのみ有効となり、`FENCE` と `PURGE` は複数スキーマにまたがる単一テナントのライフサイクル操作権限として認証情報のスコープとの積集合（`Scope ∩ Role`）で働く（エンドユーザー向け `TOKEN ISSUER` の `roles` には `FENCE`・`PURGE`・`JOB` を含めないことで遮断しつつ、テナント単位に隔離したバックエンド／保守ワーカー用 JWT には最小権限で付与できる）。テナント型に対する権限がどの場面で要るかは、[トランザクションとテナント](tenants.ja.md#トランザクションとテナント)にある。テナントを指定したリクエスト（テナントに縛られた JWT を含む）から `SHARED` を宣言した共有テーブルを読むときは、そのテーブルの `SELECT` 権限が要り、`CROSS TENANT SELECT` は要らない（[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）。
* `UPDATE`、`DELETE`、`INSERT ... ON CONFLICT DO UPDATE`、および [`TASK`](tasks.ja.md#利用者の文) の `CANCEL TASK`・`REDRIVE TASK`・`DISMISS TASK` では、`WHERE`、`SET` の右辺式、`ORDER BY`、`RETURNING`、相関副問い合わせの外側参照、ならびに [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) の引数や `LINK` の起点列に対象オブジェクトの列への参照が1つでもあれば、対象オブジェクトの `SELECT` 権限が要る。定数や `EXCLUDED.*` だけを参照する `SET` や `RETURNING` には、対象テーブルの `SELECT` 権限は要らない。

### リンクと権限

* パス（[リンクをたどる](expressions.ja.md#リンクをたどる)）は、それが読むすべてのオブジェクト（起点のテーブル・Stream・Queue・Consumer・DLQ と、たどる先のすべてのテーブル）の読み取り権限（`SELECT`、`REDRIVE`・`DELETE` の中では起点 DLQ の該当権限とたどり先テーブルの `SELECT`）が要る。足りない場合は、エラー（`PERMISSION_DENIED`）とし、`message` にパスを書く。
* 強制リンクの検査（[リンクの検査](tables.ja.md#リンクの検査)）には、相手のテーブルの権限は要らない。検査はリンクの一部であり、ユニーク制約の検査が、その制約の一部であるのと同じである。
* リンク（既定の `LINK` および `LINK ... ENFORCED`）を作るには、リンク元オブジェクト（テーブル・Stream・Queue）を作るか変える権限に加えて、対象のテーブルの名前空間の `ALTER` が要る。リンクは対象のテーブルの `DROP TABLE`、リンクが指すキーの列の非互換な型変更、およびリンクが指すユニーク制約の `DROP CONSTRAINT`（`LINK ... ENFORCED` では行の `DELETE`、リンクが指すユニーク制約の値を変える更新、および `TRUNCATE TABLE` も）を止めるので、他の利用者が対象にできることを狭めるためである。同じ名前空間の中では、オブジェクトを変える文が、すでにこの権限を要る。
* 行の `TTL` を宣言・変更するには、テーブルを作るか変える権限に加えて、期限の式がたどるすべてのテーブルの `SELECT` が要る。期限の式は、たどる先の値で行を消すため、読めない値で行の寿命を決めさせないためである。宣言の後に行を書くユーザーには、たどる先の権限を求めない（[行の TTL](tables.ja.md#行の-ttl)）。
* **`@<table><key>`・`FOREIGN KEY`・`TASK` の `CANCEL IF ABSENT` の権限（Milestone 57 / 53、Milestone 58 で `LINK` を廃止）：**
  * 候補キー参照関数 [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) を含む文は、式が参照するすべての対象テーブルについて `SELECT` 権限を要する（[`SET ttl`](tables.ja.md#宣言の規則) および [`TASK` の `CANCEL IF ABSENT`](tasks.ja.md#親がないときcancel-if-absent) では `CREATE` / `ALTER` を実行するユーザーにのみ参照先テーブルの `SELECT` 権限を求め、その後の行書き込みユーザーやワーカーには求めない）。
  * [外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)の作成（`CREATE TABLE`・`ADD FOREIGN KEY`）および削除（`DROP CONSTRAINT`）には、子テーブルの作成・変更権限に加えて、参照先親テーブルの名前空間に対する `ALTER` 権限を要する（親テーブルの `DROP TABLE`・`TRUNCATE TABLE`・行の `DELETE`・参照先 `UNIQUE` 列の更新・`SET ttl` 設定を制約するためである）。通常の DML 実行時の `FOREIGN KEY` 整合性検査には相手側テーブルの権限を要しない。

### ロールの入れ子

* `GRANT <ロール> TO <ロール>` で、ロールに別のロールの権限を含められる。権限は合わせたものになる。
* 循環する入れ子はエラー（`INVALID_REQUEST`）とする。
* 入れ子の段の数には上限がある（[上限](limits.ja.md#大きさと時間の上限)）。
* `SET ROLE` のような、ロールの切り替えは持たない。1つの認証情報が持つ権限は、常に同じである。

### 認証情報の管理

* ロール、トークン、トークン発行元の作成・変更・削除、`GRANT`、`REVOKE` を実行できるのは、`admin` のロールを持つ認証情報だけとする。権限を管理できる人は自分に任意の権限を与えられるので、別の権限に分けても安全にならないためである。
* `DROP ROLE` で削除しようとしたロールに、紐づくトークン、いずれかのトークン発行元の `roles` からの参照、または他のロールへの `GRANT` が残っている場合はエラー（`DEPENDENTS_EXIST`）とする。先にトークンや発行元の削除・変更、または `REVOKE` を行う。

### 権限の変更・失効が効くタイミング

| 変更・失効 | 効くタイミング |
| --- | --- |
| `REVOKE` | 次の文から効く（[冪等キー](transactions.ja.md#冪等キーidempotency_key)による記録済み応答の再送でも、元の操作が要した権限が失われていれば `PERMISSION_DENIED` で断る）。実行中のトランザクションは、コミットのときにもう一度確かめ、権限がなくなっていればアボートする（`PERMISSION_DENIED`） |
| Consumer、Queue、Schedule、または（実装する Milestone 以降の）[`TASK`](tasks.ja.md) の `CONSUME`（および `TENANT KEY` 付き対象の `ANY TENANT`）の `REVOKE` | 該当する認証情報で購読している `Consume` ストリームを `PERMISSION_DENIED` で切る |
| `Watch` が参照するオブジェクトの `SELECT`（およびテナント非束縛認証情報での対象テナント型の `ANY TENANT`）の `REVOKE` | 該当する認証情報で待機している `Watch` ストリームを `PERMISSION_DENIED` で切る |
| `DROP TOKEN` / `ALTER TOKEN` / `DROP TOKEN ISSUER` / `ALTER TOKEN ISSUER` | 該当するトークンまたは発行元名で張られている接続（待機中の `Watch` ストリームを含む）を、すぐに切る |
| トークンの有効期限切れ（`expires_at` / JWT の `exp`） | 期限を迎えた時点で既存のストリーム（`Transaction`・`Consume`・`Watch`）を `UNAUTHENTICATED` で切断し、次の操作も拒否する |

* 文による変更（`REVOKE`、`DROP TOKEN` など）は、その文を含む `ExecuteCatalogTx` がコミットした版 $V$ から効く。`x-osmia-min-catalog-version: V` 以上を伴う後続リクエストはどのレプリカでも版 $V$ 以上のカタログを適用してから判定するため遅延なく効き、それ以外の既存ストリーム（`Watch`・`Consume`・`Transaction`）および別接続では Meta Shard から各ノードへ即時配信されるカタログ差分がそのノードに適用された時点でただちに効く（Meta Shard とのカタログ同期疎通を選挙タイムアウトを超えて失ったノードは、待機中の `Watch`・`Consume` ストリームおよび新規 RPC を `LEADER_UNAVAILABLE` で遮断する）。

## 組み込みのロール

| ロール | 持つ権限 |
| --- | --- |
| `admin` | すべての権限 |
| `read_all` | 全ユーザーテーブル・全 Stream・全 Queue・全 Consumer・全 Schedule（ならびに実装する各 Milestone 以降の全 [`EVENT`](events.ja.md)・全 [`TASK`](tasks.ja.md)）の `SELECT`、全テナント型に対する `CROSS TENANT SELECT`、およびスキーマカタログ定義ビュー（[システムビューの閲覧範囲](#システムビューの閲覧範囲)）の `SELECT` |
| `monitor` | 全 `system.*` システムビューの `SELECT`、`system.*` に対する `CROSS TENANT` 横断読み取り、および `/metrics` の取得（ユーザーオブジェクトの読み書き権限や `ANY TENANT` は持たない） |

* 組み込みのロールは、削除も、権限の変更もできない。
* テナントに縛られずに `admin` のロール（ロールの入れ子による継承を含む）を持つ有効な認証手段（有効期限切れでない静的トークン、または `tenant_type IS NULL` で `roles` に `admin` を継承するロールを含む `TOKEN ISSUER`）が 1 つもなくなる操作は、エラー（`INVALID_STATE`）とする。

## システムビューの閲覧範囲

`system` 名前空間の各ビュー（[システムビュー](system-views.ja.md)）の読み取りにも不変条件 `TN-3`（[不変条件](architecture.ja.md#不変条件)）を例外なく適用する。システムビューごとの固定の `access` 区分や「登録・実行した認証情報本人の行だけを返す」といった所有者フィルタ、および「権限を持つテナント型やテーブルの行だけに黙って絞る」振る舞いは一切持たない（認証と権限を作る Milestone で [`defs/systemviews.txtpb`](../../defs/systemviews.txtpb) から `accesses` と `access` を除く）。文が返す対象の範囲はリクエストの実行モード（[読み書きできる範囲](tenants.ja.md#読み書きできる範囲)）と DB の状態だけで静的に決まり、権限はリクエストを通すか `PERMISSION_DENIED` で断るかだけを決める。

| ビュー区分 | 含まれる `system.*` ビュー | 有効な実行モードと必要な権限 |
| --- | --- | --- |
| **1A. スキーマカタログ定義ビュー（12 ビュー）** | `schemas`、`migrations`、`types`、`tables`、`columns`、`indexes`、`links`、`constraints`、`streams`、`queues`、`consumers`、`schedules` | モード ②（`tenant` 省略・通常 `Query`）のみ有効。テナント非束縛の認証情報であり、かつ対象ビューの `SELECT` 権限（明示 `GRANT SELECT ON TABLE system.<ビュー名>`、`read_all`、`monitor`、または `admin`）を持つこと |
| **1B. 認証カタログ定義ビュー（4 ビュー）** | `roles`、`grants`、`tokens`、`token_issuers` | モード ②（`tenant` 省略・通常 `Query`）のみ有効。テナント非束縛の認証情報であり、かつ対象ビューの `SELECT` 権限（明示 `GRANT`、`monitor`、または `admin`。`read_all` には含めない）を持つこと |
| **2. クラスタ・全体稼働ビュー（14 ビュー）** | `server`、`settings`、`cluster`、`shards`、`node_metrics`、`statement_stats`、`table_stats`、`stream_stats`、`queue_stats`、`consumer_stats`、`schedule_stats`、`token_issuer_stats`、`queries`、`watches` | モード ②（`tenant` 省略・通常 `Query`）のみ有効。テナント非束縛の認証情報であり、かつ対象ビューの `SELECT` 権限（明示 `GRANT`、`monitor`、または `admin`）を持つこと |
| **3A. テナント別パーティションビュー（4 ビュー）** | `table_tenants`、`stream_tenants`、`queue_tenants`、`consumer_tenants` | **モード ①（`tenant = (T, id)` 指定・通常 `Query`）：** 入口のテナント検査（非束縛の `T` に対する `ANY TENANT`、または `(T, id)` に縛られた JWT）を通過し、かつ対象ビューの `SELECT` 権限（明示 `GRANT`、`monitor`、または `admin`）を持つこと。<br>**モード ③（`tenant` 省略・`CROSS TENANT` `Query`）：** テナント非束縛であり、かつ `monitor` または `admin` ロールを持つこと（モード ② は `INVALID_REQUEST`） |
| **3B. テナント横断専用運用ビュー（3 ビュー）** | `tenant_fences`、`tenant_stats`、`outbox` | モード ③（`tenant` 省略・`CROSS TENANT` `Query`）のみ有効（モード ①・② は `INVALID_REQUEST`）。テナント非束縛であり、かつ `monitor` または `admin` ロールを持つこと |
| **4. デュアルパーティション状態ビュー（2 ビュー）** | `auto_increments`、`jobs` | **モード ①（`tenant = (T, id)` 指定）：** 入口のテナント検査（非束縛の `T` に対する `ANY TENANT`、または `(T, id)` に縛られた JWT）を通過し、かつ対象ビューの `SELECT` 権限（明示 `GRANT`、`monitor`、または `admin`）を持つこと（そのテナントの単一シャード行のみを返す）。<br>**モード ②（`tenant` 省略・通常 SQL）：** テナント非束縛であり、対象ビューの `SELECT` 権限を持つこと（非テナント領域の `tenant IS NULL` の行のみを返し、テーブル別の暗黙絞り込みや Tenant Shard 走査は行わない）。<br>**モード ③（`tenant` 省略・`CROSS TENANT` `Query`）：** テナント非束縛であり、`monitor` または `admin` ロールを持つこと（非テナント領域と全 Tenant Shard を合わせた全行を返す） |

* **多軸スキーマ拡張に対する横断権限の単調性：** `system.*` のテナント関連ビューはインスタンス内のすべてのテナント型の行を含むため、モード ③（`CROSS TENANT`）での参照は個別の `ON TENANT TYPE` 権限の積ではなくインスタンス全体の観測ロールである `monitor`（または `admin`）で判定する。これにより、別サービスの名前空間に新しい `CREATE TENANT TYPE` が追加されても既存のロールや [`osmia query check`](cli.ja.md#osmia-query-check) の権限証明が壊れることはなく、特定のテナント軸のデータやイベントだけを横断参照するサービスロールは型付きのユーザーテーブル・Stream・Queue・`dead_letters()` 等に対する `CROSS TENANT` クエリを使う。
* **テナントに縛られた JWT の二重ロック：** テナントに縛られた JWT はリクエストの `tenant` を省略できず（入口で `PERMISSION_DENIED`）、`tenant = (T, id)` を指定した状態では区分 1A・1B・2・3B の全ビューおよび `CROSS TENANT` が誰であっても `INVALID_REQUEST` で拒否される。したがって、万一テナントに縛られた JWT のロールに `monitor` や非テナントビューの `SELECT` を誤って付与しても、他のテナントの存在・全体のデータ規模・クラスタ構成・認証情報が漏れる経路は構造上生じない（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

* **[`EVENT`](events.ja.md) と [`TASK`](tasks.ja.md) のシステムビュー区分（実装する各 Milestone で反映する）：** `system.events` と `system.tasks` は **1A. スキーマカタログ定義ビュー**（`read_all` の対象を含む）に、`system.event_stats` と `system.task_stats` は **2. クラスタ・全体稼働ビュー**に、`system.event_tenants` と `system.task_tenants` は **3A. テナント別パーティションビュー**にそれぞれ属する。

## 監査

* ロール、トークン、トークン発行元、権限の変更と、DDL（`StartJob` で登録する `START JOB ALTER TABLE` を含む）と、全テナント横断の DML ジョブ登録（`START JOB CROSS TENANT`）と、マイグレーションの記録の更新（[記録](migrations.ja.md#記録)）と、`PURGE TENANT`（`FORCE` を含む）・`FENCE TENANT`・`UNFENCE TENANT` と、ジョブ制御および運用制御の文（[文の送り方](sql.ja.md#文の送り方)）は、実行した認証情報と一緒に、サーバーのログへ監査イベントとして出力する（[監査](errors-and-logs.ja.md#監査)）。
* それ以上の監査の機能（監査ログの専用のテーブルなど）は持たない。
