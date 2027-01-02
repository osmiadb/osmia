# マイグレーション

この文書は、スキーマとデータの変更を、書き、確かめ、DB に適用する方法を定める。スキーマの宣言、マイグレーションのファイル、`osmia migrate` の各コマンド、`osmia schema inspect` を扱う。DDL の振る舞いは[スキーマの変更](schema-changes.ja.md)に、ジョブは[ジョブ](jobs.ja.md)に、CLI の共通オプションは[CLI](cli.ja.md)にある。

## 全体の形

```
schema.sql                            スキーマの宣言。利用者が書く
migrations/
  20261130093000_add_due_date.sql     マイグレーションのファイル
  20261130093001_add_due_date_2.sql
  versions                            版の一覧
```

* **スキーマの宣言**は、今の定義の全体を書いたものである。利用者が、手で直す。
* **マイグレーションのファイル**は、DB をどう変えるかを書いたものである。定義の変更は、`osmia migrate diff` が、宣言との差から書く。データの変更は、利用者が手で書く。
* DB に適用するのは、マイグレーションのファイルだけである。宣言を DB に適用するコマンドは、持たない。
* 次のことを、常に保つ。`osmia migrate validate` が、これを確かめる。
  * すべてのマイグレーションのファイルを、空の DB に版の順に適用した結果の定義は、宣言と同じである。

1 回の変更は、次の順で進める。

1. 宣言を直す。
2. `osmia migrate diff <名前>` を実行する。マイグレーションのファイルができる。
3. データの変更が要る場合は、`osmia migrate new <名前>` でファイルを作り、手で書く。
4. `osmia migrate validate` を実行する。CI でも実行する。
5. 宣言、マイグレーションのファイル、版の一覧を、一緒にコミットする。
6. それぞれの環境で、`osmia migrate up` を実行する。

| コマンド | サーバーへの接続 | すること |
| --- | --- | --- |
| [`osmia migrate diff <名前>`](#osmia-migrate-diff) | しない | 宣言との差から、マイグレーションのファイルを書く |
| [`osmia migrate new <名前>`](#手で書くファイル) | しない | 手で書くための、空のファイルを作る |
| [`osmia migrate rebase <版>...`](#osmia-migrate-rebase) | しない | ファイルの版を付け直し、最後に移す |
| [`osmia migrate validate`](#osmia-migrate-validate) | しない | ファイルが空の DB に適用でき、結果が宣言と同じであることを確かめる |
| [`osmia migrate up`](#osmia-migrate-up) | する | 未適用のファイルを適用する |
| [`osmia migrate status`](#osmia-migrate-status) | する | 版の状態と、定義のずれを表示する |
| [`osmia schema inspect`](#osmia-schema-inspect) | する | DB の定義を、宣言の形で出力する |

* サーバーに接続しないコマンドは、同じバイナリの中のエンジンを、メモリだけで動かす。データディレクトリは、使わない。
  * その動作は、`--in-memory` で起動したサーバー（[開発とテスト](operations.ja.md#開発とテスト)）に、同じファイルを `osmia migrate up` で適用した場合と、同じである。
  * 判断は、そのバイナリの版の規則による。DB に適用できるかどうかを最後に決めるのは、適用する先のサーバーである。
* マイグレーションのファイルを置くディレクトリは、`--dir` で指定する。既定値は、`./migrations` である。
* 宣言の場所は、`--to` で指定する。既定値は、`./schema.sql` である。

定義を書く場所が、宣言とマイグレーションのファイルの 2 つになる。これは、[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)から外れる。理由は、次のとおりである。

* マイグレーションのファイルだけでは、今の定義が、どのファイルにも書かれていない。
* 宣言だけでは、データの変更と、定義の差から決まらない変更（名前の変更など）を、表せない。
* 2 つの役目は、違う。宣言は、定義が何であるかを示す。マイグレーションのファイルは、DB をどう変えるかを示す。
* 2 つが食い違った状態は、`validate` が通さない。DB に届く道は、`up` の 1 つだけである。

## スキーマの宣言

```sql
-- schema.sql
CREATE SCHEMA billing;

CREATE TABLE billing.invoices (
  id       UUID DEFAULT uuidv7(),
  total    DECIMAL(12, 2),
  due_date Nullable(DATE),
  ...
  PRIMARY KEY (id),
  INDEX (due_date)
);

CREATE ROLE billing_module;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE billing.invoices TO billing_module;
```

* 宣言は、1 つのファイルか、`.sql` のファイルを置いたディレクトリである。
* 宣言に書ける文は、`CREATE SCHEMA`、`CREATE TYPE`、`CREATE TENANT TYPE`、`CREATE TABLE`、`CREATE STREAM`、`CREATE QUEUE`、`CREATE CONSUMER`、`CREATE SCHEDULE`、`CREATE ROLE`、`GRANT` である。
* 次のものを書いた場合は、エラーとする。
  * 上記以外の文。`ALTER`、`DROP`、DML、トークンの文、トークン発行元の文を含む
  * `IF NOT EXISTS`、`START JOB`、パラメータ（`$<名前>`）
* 文の順に、意味はない。道具は、名前空間、ロール、名目型、テーブル、Stream、Queue、Consumer、Schedule、権限の順に読む（テーブルどうしが [`FOREIGN KEY`](tables.ja.md#外部キー制約foreign-key)・[`SET ttl`](tables.ja.md#宣言の規則) の `@<table><key>`・または廃止前の `LINK` で相互・循環参照する場合も、宣言内の `CREATE TABLE` の順によらず解釈する）。ディレクトリの中の、ファイルの分け方と名前にも、意味はない。
* コメントは書ける。コメントは、意味を持たない。
* トークン（`CREATE TOKEN` / `ALTER TOKEN` / `DROP TOKEN`）とトークン発行元（`CREATE TOKEN ISSUER` / `ALTER TOKEN ISSUER` / `DROP TOKEN ISSUER`）は、宣言にも共有のマイグレーションファイルにも書けない（[マイグレーションのファイル](#マイグレーションのファイル)）。トークンの検証子（`sha256`）と有効期限、およびトークン発行元の URL や `audience`・`subject` は環境（開発・ステージング・本番・複製環境）ごとに異なるためである。ロール・権限・オブジェクト設定の正本は全環境共通の `schema.sql` に一本化し、静的トークン（初期管理者の予約名 `admin` を除く）とトークン発行元は専用マニフェスト `auth.toml` で管理して CI の [`osmia auth check`](cli.ja.md#osmia-auth) で `schema.sql` との整合を検査し、各環境で [`osmia auth sync`](cli.ja.md#osmia-auth) によって同期する。
* Consumer の初期位置 `START AT` 句は、宣言に書ける。`diff` は、`CREATE CONSUMER` を書くときにだけその句を使う。作成の後は比べない。`START AT` は作成のときにだけ働くためである（[`CREATE CONSUMER`](consumers.ja.md#create-consumer)）。
* **計画中の [`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md)・[`SCHEDULE`](types.ja.md#schedule) 値型の扱い（[ロードマップ](../roadmap.ja.md#milestone-37マイグレーション)）：** 宣言（`schema.sql`）、定義の比較、`osmia migrate diff`（`--rename` / `--drop` と `START JOB ALTER TASK` の分割出力を含む）、および `osmia schema inspect` は、`CREATE EVENT`、`CREATE TASK`（作成時専用の `ON EVENT ... START AT` は作成文の出力にのみ使い作成後の比較と `schema inspect` 出力からは除く）、それらの `GRANT`、および `SCHEDULE` 型の列・`SET schedule = ...`（正規形文字列に基づく意味比較）を同じ規則で扱う。

### 定義の比べ方

`diff`、`validate`、`up --baseline`、`status` は、2 つの定義を、次の規則で比べる。

* オブジェクトは、名前で対応させる。
* 式と設定値は、DB が解釈した後の形で比べる。空白、大文字と小文字、かっこのような、書き方だけの違いは、差にならない。
* 宣言で名前を書かなかった制約は、種類と定義で対応させる。
* 次のものは、比べない。
  * 列の並び。並びを変える文が、ないためである
  * Consumer の `START AT`
  * 行とイベント
  * トークン、トークン発行元

## マイグレーションのファイル

* ファイルの名前は、`<版>_<名前>.sql` とする。`<版>` は、数字だけで書き、数として比べる。`<名前>` には、小文字の英字、数字、`_` を使える。
* 道具が付ける版は、UTC の時刻を `YYYYMMDDhhmmss` の形で書いたものである。その値が、すでにある最も大きい版以下になる場合は、最も大きい版に 1 を足した値を使う。
* 同じ版のファイルが 2 つある場合は、エラーとする。
* 即座に完了する DDL・認証・権限のファイルおよび非テナントデータ DML のファイルは、1 つのファイルを 1 つのトランザクションで適用する（すべての文が適用されるか、何も適用されないかのどちらかになる）。`START JOB` のファイルは、1 つのファイルを 1 回のジョブ起動（`StartJob`）と完了待機として適用する。
* ファイルには、① 即座に完了する DDL と認証・権限の文、② 非テナントデータに対する DML（Global Shard で 1 トランザクションとして実行）、または ③ バックグラウンドのジョブ起動文（`START JOB ALTER TABLE <テーブル> <操作>`、非テナント対象に対する `START JOB { UPDATE | DELETE | INSERT INTO ... SELECT ... }`、または `TENANT KEY` を宣言した対象に対する `START JOB CROSS TENANT { UPDATE | DELETE | INSERT INTO ... SELECT ... }`。[ジョブ](jobs.ja.md)）のどれか 1 種類を書ける（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)。いずれも Meta Shard リーダー宛ての `ApplyMigration` RPC で送る）。異なる種類の文は 1 つのファイルに混ぜられない（別のファイルに分けて順に適用する）。文は、`;` で区切る。
* `START JOB` で始まる文は、その 1 文だけのファイルにする。ジョブの成功と失敗を、ファイルの単位で扱うためである。
* 次のものは、書けない。
  * `BEGIN`、`COMMIT`、`ROLLBACK`
  * 運用制御の文
  * トークンの文（`CREATE TOKEN`、`ALTER TOKEN`、`DROP TOKEN`）およびトークン発行元の文（`CREATE TOKEN ISSUER`、`ALTER TOKEN ISSUER`、`DROP TOKEN ISSUER`）。環境固有の認証設定を全環境共通のマイグレーション履歴に混入させないためである（[静的トークン](security.ja.md#静的トークン)、[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)）
  * パラメータ（`$<名前>`）
* この規則（版番号の単調性、既記録版の `checksum` 一致、空でない未導入 DB への `--baseline` なし適用の拒否を含む）は、CLI が事前に確かめるだけでなく、公開 RPC である `ApplyMigration` を受け取るサーバー側でもすべて検証する。`validate` と `up` は、何かを適用する前に、すべての未適用のファイルについて確かめる。
  * CLI が見るのは、文の区切り、文の先頭の語（`START JOB` を含む）、パラメータの有無である。文法の全体は、適用する先が確かめる。
* リクエストには、テナントを指定しない（単一テナント対象のジョブや単一テナント DML はマイグレーションファイルには書かない）。`START JOB CROSS TENANT` を含むファイルを適用するには、対象のテーブルの権限に加えて、そのテナント型に対する `ANY TENANT` 権限が要る。
* トランザクションの上限は、他のトランザクションと同じである（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。

### 版の一覧

```
20261101090000_init.sql
20261130093000_add_due_date.sql
20261130093001_add_due_date_2.sql
```

* 版の一覧は、ディレクトリの中の `versions` というファイルである。1 行に 1 つ、ファイルの名前を、版の順に書く。
* `diff`、`new`、`rebase` が、このファイルを書く。
* 2 つのブランチが、それぞれファイルを足すと、どちらも一覧の最後に行を足す。そのため、マージのときに、バージョン管理の道具が衝突を知らせる。
  * 衝突を解くときは、両方の行を残す。その後で、自分のファイルに `rebase` を実行する（[`osmia migrate rebase`](#osmia-migrate-rebase)）。
* 一覧とディレクトリのファイルが違う場合と、一覧の順に版が大きくなっていない場合は、`validate` と `up` がエラーとする。
* 一覧は、ファイルの中身のハッシュを持たない。適用済みのファイルの書き換えは、`up` が記録の `checksum` で見つける（[`osmia migrate up`](#osmia-migrate-up)）。

## `osmia migrate diff`

```sh
osmia migrate diff <名前> [--rename <古い名前>=<新しい名前>]... [--drop <名前>]...
```

```sh
osmia migrate diff add_due_date
osmia migrate diff rename_total --rename invoices.total=amount
osmia migrate diff drop_legacy_code --drop invoices.legacy_code
```

`diff` は、マイグレーションのファイルが作る定義と、宣言を比べ、差を埋めるファイルを書く。次の順で動く。

1. 版の一覧と、ファイルの規則を確かめる。
2. 空の DB に、すべてのマイグレーションのファイルを、版の順に適用する。ジョブは、完了まで待つ。
3. 別の空の DB に、宣言を読み込む。
4. 2 つの定義を比べ、[差分の規則](#差分の規則)に従って、文を作る。
5. 作ったファイルを 2 の DB に適用し、定義が宣言と同じになることを確かめる。
6. ファイルを書き、版の一覧に足す。

* 差がない場合は、何も書かない。その旨を表示して、終了コード `0` で終わる。
* 文にできない差が 1 つでもある場合は、何も書かない。理由と、利用者がすることを、すべての差について表示して、終了コード `1` で終わる。
* 確認の問いかけは、しない。

### 差分の規則

「ディレクトリの側」は、マイグレーションのファイルが作る定義を指す。

| 差 | `diff` がすること |
| --- | --- |
| 宣言にだけある、名前空間、名目型、テーブル、Stream、Queue、Consumer、Schedule、ロール、権限 | 作る文を書く |
| 宣言にだけある列 | `ADD COLUMN` を書く。既存のテーブルでジョブになる種類の列は `START JOB ALTER TABLE ... ADD COLUMN ...` を書き、既存の Stream・Queue に即時追加できない列（`uuidv7()` / `uuidv4()` の既定値や生成列、または非 `Nullable` で定数・`NOW()` の既定値を持たない列）は止まる |
| 既定値の違い。`NULL` を許すようにする変更。名目型と基底スカラー型の間の変更（`STRING` から `STRING` 基底のテナント型への変更は既存のテーブルでは `START JOB ALTER TABLE ...` を書き、Stream・Queue では止まる）。`DECIMAL` の桁を広げる変更。生成列を普通の列にする変更。テーブルの行の `TTL` の違い | 変える文を書く |
| `NULL` を許さないようにする変更 | 既存のテーブルでは `START JOB ALTER TABLE ...` を書く。Stream・Queue では変える文がないため止まる |
| 宣言にだけある、索引、[外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)、旧リンク（`LINK`、Milestone 58 で廃止）、ユニーク制約、`CHECK` 制約 | 既定の非強制リンク（`ENFORCED` なしの `LINK`）は即座に終わる `ALTER { TABLE \| STREAM \| QUEUE } ... ADD LINK ...` を書く。既存のテーブルへの索引と既存列を参照する `CHECK` 制約、および既存テーブルへの外部キー制約 `FOREIGN KEY`（および廃止前の強制リンク `LINK ... ENFORCED`）・ユニーク制約は `START JOB ALTER TABLE ... ADD ...` を書く（既存のテーブルで同じ `diff` で追加する列だけを参照してその追加時の既定値で満たされる `CHECK` 制約、および既存の Stream・Queue でその条件を満たす `CHECK` 制約は即座に終わる `ALTER ... ADD CHECK` を書き、既存の Stream・Queue で既存列を参照する `CHECK` 制約は止まる。既存のテーブルに構成列の索引と `FOREIGN KEY`（または `LINK ... ENFORCED`）の両方を足す場合は、明示的索引の前提条件を満たすため `START JOB ALTER TABLE ... ADD INDEX (<列>)` のファイルを `START JOB ALTER TABLE ... ADD [CONSTRAINT <名前>] FOREIGN KEY ...` のファイルより先に出す） |
| Table、Stream、Queue、Consumer、Schedule の `SET` 設定項目の違い | `ALTER ... SET` を書く。`120s` と `2m`、`1.5GiB` と `1536MiB` のように意味的に等価な値は差とみなさない。宣言から外した項目には、`= DEFAULT` ではなく解決済みの既定値リテラルを書く |
| ディレクトリの側にだけある、索引、リンク（`LINK`）、制約、権限、ロール、名目型、空の名前空間 | 消す文を書く（索引は `ALTER TABLE ... DROP INDEX (<列>)`、リンクは `ALTER { TABLE \| STREAM \| QUEUE } ... DROP LINK <リンク名>`、制約は `ALTER { TABLE \| STREAM \| QUEUE } ... DROP CONSTRAINT <制約名>`。`FOREIGN KEY`（または強制リンク）とその構成列の索引を一緒に消すときに `DEPENDENTS_EXIST` にならないよう、`DROP CONSTRAINT`（旧リンクでは `DROP LINK`）を `DROP INDEX` より先に並べる） |
| 名目型の基底型またはテナント型かどうか（`CREATE TYPE` と `CREATE TENANT TYPE`）の違い | 古い型を消す文と、新しい定義で作る文を書く（使っている列や権限が残っていれば、検証の段階で止まる） |
| ディレクトリの側にだけある、テーブル、列、Stream、Queue、Consumer、Schedule | 利用者の指定を求める（[名前の変更と削除](#名前の変更と削除)） |
| 変える文がない属性の違い | 利用者の指定を求める。`--drop` で指定された場合は、消す文と、作り直す文を書く |
| 名前が同じで、定義が違うリンク（`LINK`、`ENFORCED` の有無の違いを含む）または制約 | 止まる。宣言で、新しい名前を付ける |
| `NULL` を許さず、既定値も、生成の式も、`AUTO_INCREMENT` も持たない列の追加 | 止まる。足す文が、ないためである |

* どの操作がすぐ終わり、どの操作がジョブになるかは、[変更できるもの](schema-changes.ja.md#変更できるもの)にある。
* 変える文がない属性とは、主キー、`TENANT KEY`、`SHARED`、オブジェクトの種別（`STREAM` と `QUEUE` の違いなど）、上の表にない型の変更、生成列の式、`AUTO_INCREMENT`、Consumer が購読する Stream である。
* 名前が同じで定義が違うリンクや制約を、消して作り直す文は、書かない。作るジョブが終わるまで、リンクや制約がない状態になるためである。ジョブが失敗すると、ないまま残る。
  * 新しい名前を付けると、`diff` は、新しいものを作る文を先に、古いものを消す文を最後に書く。
* 同じ `diff` で作るテーブルの索引と `FOREIGN KEY`（および廃止前のリンク）は、`CREATE TABLE` の中に直接書く（新しいテーブルどうしが互いに `FOREIGN KEY` または `LINK` で指し合う場合は、循環を切る側の制約を同じファイルの `ALTER TABLE ... ADD [CONSTRAINT <名前>] FOREIGN KEY ...`［旧リンクでは `ADD LINK`］で書く）。
* `TTL` の式が参照するテーブル・ユニーク制約・列・フィールド（または旧リンク）を消す・型変更する・改名する場合は、`DEPENDENTS_EXIST` にならないよう、`SET ttl = NULL`（または新しい式への変更）を先に並べ、改名後に新しい名前の式で `SET ttl = ...` を設定する（[参照されている列](schema-changes.ja.md#参照されている列)）。
* `CASCADE` は、書かない。

### 名前の変更と削除

テーブル、列、Stream、Queue、Consumer、Schedule は、消すとデータを戻せないか、定期処理が止まる（[削除](schema-changes.ja.md#削除)）。定義の差からは、名前を変えたのか、消して足したのかを、見分けられない。そのため、`diff` は推測しない。利用者が、指定する。

| 指定 | 意味 |
| --- | --- |
| `--rename <古い名前>=<新しい名前>` | 名前を変えた。`diff` は、名前を変える文を書く。テーブル、Stream、Queue、およびテーブル・Stream・Queue の列に使える |
| `--drop <名前>` | 消す。`diff` は、消す文を書く。テーブル、Stream、Queue、テーブル・Stream・Queue の列、Consumer、Schedule に使える |

* どちらの指定もない場合、`diff` は止まる。止まるときは、そのまま実行できる形で、足りない指定を表示する。
* 名前は、テーブル、Stream、Queue、Consumer、Schedule では `[<名前空間>.]<名前>` と書く。列では `[<名前空間>.]<オブジェクト>.<列>` と書く。
  * 2 通りに読める場合は、エラーとする。名前空間から書く。
  * `<新しい名前>` には、名前空間も親オブジェクト名も付けない。
* 宣言にもある名前を `--drop` で指定すると、作り直しになる。`diff` は、古いものを消す文と、宣言のとおりに作る文を書く。変える文がない属性は、この方法で変える。
  * 作り直すと、そのオブジェクトのデータは消える。Consumer では、配信の位置と DLQ が消える。
* 差に使われなかった指定は、エラーとする。
* 索引、リンク、制約、権限、ロール、名目型は、指定がなくても、消す文を書く。データを持たず、後から作り直せるためである。

```sh
$ osmia migrate diff rename_total
error: invoices.total is in the migrations but not in the schema.
  renamed:  osmia migrate diff rename_total --rename invoices.total=amount
  dropped:  osmia migrate diff rename_total --drop invoices.total
```

* 上の表示は、例である。文面は、約束しない。

### ファイルの分け方

1 回の `diff` が、複数のファイルを書くことがある。

* 最初のファイルに、すぐ終わる文をまとめる。
* ジョブになる文は、1 つの文を 1 つのファイルにする（複数のジョブファイルが出る場合は、① 列の追加・型の変更ジョブ → ② 索引・ユニーク制約・`CHECK` 制約の追加ジョブ → ③ 外部キー制約 `ADD [CONSTRAINT <名前>] FOREIGN KEY ...`（および廃止前の `ADD LINK ... ENFORCED`）の追加ジョブ の依存順に並べる）。
* 最後のファイルに、消す文をまとめる。ジョブが失敗した場合に、消す操作がまだ動いていないようにするためである。
  * ただし、作り直しのために消す文は、作る文の直前に書く。
* ジョブになる文がない場合は、すべての文を 1 つのファイルに書く。
* ファイルの名前は、1 つ目が `<版>_<名前>.sql`、2 つ目からが `<版>_<名前>_2.sql`、`<版>_<名前>_3.sql` である。版は、1 つずつ大きくする。

### 段階に分ける変更

途中でアプリの切り替えを待つ変更は、途中の定義を 1 つずつ宣言し、そのたびに `diff` を実行する。次の例は、[列の値を変換する](schema-changes.ja.md#列の値を変換する)の手順を、2 回の変更に分けたものである。

```sql
-- リリース 1 の宣言：新しい列を、生成列として足す
balance_sen INT64 AS (balance * 100) STORED,

-- リリース 2 の宣言：普通の列にする。古い列 balance の行は、消す
balance_sen INT64,
```

```sh
osmia migrate diff add_balance_sen                         # リリース 1
osmia migrate diff drop_balance --drop accounts.balance    # リリース 2
```

* リリース 1 のファイルは、ジョブを登録する。ジョブが成功した後で、アプリを切り替える。
* リリース 2 のファイルは、`DROP EXPRESSION` と `DROP COLUMN` を、1 つのトランザクションで適用する。

### 注意の表示

`diff` は、書いた文について、次の注意を表示する。`status` と `up --dry-run` は、未適用のファイルについて、同じ注意を表示する。

| 注意 | 対象の文 |
| --- | --- |
| `data_loss`（データが消える） | `DROP TABLE`、`DROP COLUMN`、`DROP STREAM`、`DROP QUEUE`、`DROP CONSUMER`、`DROP SCHEDULE`、`TRUNCATE`、`DELETE`、`PURGE TENANT`、テーブルの行の `TTL` の新規設定または変更、Stream・Queue・Schedule・DLQ の保持期間や容量上限を短くする変更（無期限 `NULL` から上限ありへの変更を含む） |
| `data_dependent`（既存の行によって失敗する） | [外部キー制約（`FOREIGN KEY`）](tables.ja.md#外部キー制約foreign-key)・強制リンク（`LINK ... ENFORCED`）・ユニーク制約・`CHECK` 制約の追加、`NULL` を許さないようにする変更、`STRING` から `STRING` 基底のテナント型への変更、DML のジョブ |
| `incompatible`（古い版のアプリの文が失敗する） | `DROP`、`RENAME`、外部キー制約を含む制約と旧リンクの追加、`REVOKE`、`DROP EXPRESSION` |

* 注意は、表示するだけである。コマンドの成功と失敗を、変えない。
* 注意を消すための書き方は、持たない。

## 手で書くファイル

```sh
osmia migrate new fill_customer_name
```

* `new` は、空のファイルを作り、版の一覧に足す。版は、道具が付ける。
* 手で書くのは、定義の差から作れないデータの変更（Global Shard 上の初期マスタ投入 DML や、非テナント対象の `START JOB ...` および `TENANT KEY` を宣言したテーブルの全テナント横断 `START JOB CROSS TENANT ...` による `UPDATE`・`DELETE`・`INSERT INTO ... SELECT ...` など。[ジョブ](jobs.ja.md)）である。
* `diff` が書いたファイルを、適用の前に手で直してもよい。
* 手で書いた文が定義を変える場合は、宣言も手で直す。`validate` が、2 つが同じであることを確かめる。

## `osmia migrate rebase`

```sh
osmia migrate rebase 20261130093000
```

* `rebase` は、指定した版のファイルに、新しい版を付け直す。版の一覧では、最後に移す。
* 他の人のファイルが先にマージされた場合に、自分のファイルを後ろに回すために使う。
* `rebase` は、サーバーに接続しない。そのファイルが適用済みかどうかは、確かめない。
  * 共有の環境に適用したファイルには、使わない。使うと、その環境では、同じファイルが未適用として現れる。

## `osmia migrate validate`

`validate` は、次のことを、順に確かめる。

1. 版の一覧とディレクトリのファイルが、同じである。一覧の順に、版が大きくなっている。
2. すべてのファイルが、ファイルの規則を満たす（[マイグレーションのファイル](#マイグレーションのファイル)）。
3. すべてのファイルが、空の DB に、版の順に適用できる。ジョブは、完了まで待つ。
4. その結果の定義が、宣言と同じである。

* 確かめられなかった場合は、理由を表示して、終了コード `1` で終わる。4 では、宣言にだけあるものと、ディレクトリの側にだけあるものを、分けて表示する。
* `validate` は、`START JOB` のファイルより後のファイルも確かめる。空の DB では、ジョブがすぐに終わるためである。
* 次のことは、確かめない。

| 確かめないこと | 確かめる手段 |
| --- | --- |
| 既存の行による失敗（制約の違反、トランザクションの上限） | 適用のときのジョブ。失敗しても、定義は変更前のままである。事前に確かめる場合は、復元した DB（[バックアップと復元](operations.ja.md#バックアップと復元)）または写した DB（[`osmia export` と `osmia import`](cli.ja.md#osmia-export-と-osmia-import)）に `up` を実行する |
| 適用する先の DB の定義、権限、ジョブの枠 | [`up --dry-run`](#osmia-migrate-up) |
| 適用する先のサーバーの版が、その文を受け付けること | `up`。受け付けない文を含むファイルは、何も適用されない |

## 記録

適用した版は、利用者の名前空間のテーブルではなく、**Meta Shard のカタログ内のマイグレーション台帳**に記録し、読み取り専用のシステムビュー [`system.migrations`](system-views.ja.md#systemmigrations) として公開する（記録の置き場所を切り替える `--schema` オプションは持たない。[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。

| 列 | 型 | 内容 |
| --- | --- | --- |
| `version` | `UINT64` | 版。一意のキー |
| `name` | `STRING` | ファイルの名前の、`<名前>` の部分 |
| `checksum` | `STRING` | ファイルの中身の SHA-256。小文字の 16 進数で書く |
| `state` | `STRING` | 版の状態（下表の `'APPLYING'`、`'APPLIED'`、`'RUNNING'`、`'PAUSED'`、`'FAILED'`、`'KILLED'`） |
| `attempt` | `UINT64` | 現在の試行番号（初回の記録・予約時は `1`。失敗した DDL のジョブを登録し直すときに `1` 増やす） |
| `applied_at` | `TIMESTAMP` | 記録または確定したトランザクションの時刻 |
| `job_id` | `Nullable(UUID)` | `START JOB` のファイルの場合は、登録したジョブの ID |

* マイグレーションの適用・ベースライン記録・連続事前検証は、データプレーン（`ExecuteTx`）、カタログトランザクション（`ExecuteCatalogTx`）、および通常のジョブ登録（`StartJob`）から完全に分離した Meta Shard リーダー宛ての単一 RPC **`ApplyMigration`**（gRPC / HTTP/JSON 両対応。[gRPC サービス定義](api.ja.md#grpc-サービス定義)）で行う（マイグレーション専用の双方向ストリーム RPC は持たない）。テナント非束縛の `admin` ロールを要し、通常の DML や `DROP TABLE` では書き換えも削除もできない。
* **Meta Shard 単方向オーケストレーションと単調試行フェンス（2 相コミット・逆依存なし）：**
  * **① 即座に完了する Meta Shard のファイル（即時 DDL および認証・権限の文）：** ファイルの文とマイグレーション台帳への記録（`attempt = 1`、`job_id = NULL`、`state = 'APPLIED'`）を、**同じ Meta Shard の 1 回の Raft コミットで原子的に確定**する（[DDL とトランザクション](schema-changes.ja.md#ddl-とトランザクション)）。`baseline = true` 指定時も同様に、SQL を実行せず渡された版列の `'APPLIED'` 記録を 1 回の Meta Shard コミットで確定する。
  * **② `START JOB` ファイル（`START JOB ALTER TABLE`、`START JOB CROSS TENANT`、およびマイグレーションとして適用する非テナント対象の `START JOB { UPDATE | DELETE | INSERT }`）：** すべてのマイグレーションジョブは Meta Shard が唯一の親ジョブ記録（Meta Shard の未完了ジョブ上限 `64` 件に計上）と台帳記録（初回は `attempt = 1`、失敗した DDL ジョブの再登録時は直前の `attempt + 1`、`job_id` は登録したジョブ ID、`state = 'RUNNING'`）を **1 回の Meta Shard コミットで原子的に確定**し（非テナント DML ジョブでも横断 DML ジョブと同じく対象テーブル定義に枠予約 ID を設定し、既存の `table_job_lease(table_id, 'global')` があれば遅延確認のうえ排他するため、通常の `StartJob` との二重実行や `system.jobs` の行重複は起きない）、Meta Shard リーダーが単方向コーディネータとして対象データシャード（非テナント DML ジョブでは Global Shard の `job_progress(job_id)` をチャンク行更新と同一コミットで更新、横断 DML ジョブでは各 Tenant Shard の `job_progress` を更新）のチャンクを駆動する。ジョブ状態が遷移（一時停止・再開・失敗・強制終了・完了）したときは、Meta Shard が最終チャンク確定時刻以上の HLC で親ジョブ記録と台帳状態（`'SUCCEEDED'` は `'APPLIED'`、変更前スキーマへ完全にロールバックされる **DDL ジョブの `'KILLED'`** は台帳予約を削除して未適用の `PENDING` へ復帰）を同じ Raft エントリ内で更新する。マイグレーションが登録した未完了ジョブに対する `ControlJob` および対象オブジェクトの `DROP ... CASCADE` は `admin` ロールを必須とし、[`osmia restore`](operations.ja.md#バックアップと復元) や [`osmia clone`](cli.ja.md#osmia-clone) で未完了の DDL・DML ジョブが `'PAUSED'` になるときは `system.migrations.state` も同じく `'PAUSED'` に揃える。さらに、**DML ジョブが `KILL JOB` で `'KILLED'` になった後**、運用者が手順どおりその版の `.sql` ファイルを `migrations/`（`versions`）から削除してそれより大きい新しい版 `V_new > V_killed` を含む `osmia migrate up` を適用するときは、`ApplyMigration` がその放棄された `'KILLED'` 行を台帳から自動退役（削除）させ、追加の修復コマンドなしに台帳を `'APPLIED'` の健康な状態へ復帰させる（古い版のコンテナが `V_killed` より前のファイル群だけで `up` を実行しても誤って消去されることはない）。
  * **③ Global Shard のデータ DML ファイル：** Meta Shard（台帳）と Global Shard（データ）の 2 つの Raft グループにまたがるため、SQL 本体を Meta カタログに保存せず次の単方向プロトコルで適用する。
    1. Meta リーダーは（まず未決着の `'APPLYING'` が残っていないことを確かめたうえで）台帳予約 `{version, name, checksum, state = 'APPLYING', attempt = 1, migration_seq = S}`（`migration_seq` は Meta が単調採番する `UINT64`）のみを時刻 $T_{M1}$・カタログ版 $V_{\text{res}}$ でコミットし、自リーダーメモリ上に `S` の実行中リースを保持する。
    2. Meta リーダーは内部 RPC で `(version, S, V_res, steps)` を Global リーダーへ送る。Global Shard の KV Store は単調フェンス `migration_fence`（`max_closed_migration_seq`）と版別の適用記録 `applied_migration(version) -> (migration_seq, applied_at)` を保持し、すでに `applied_migration(version)` に `S` が記録済みなら再実行せず適用済み時刻を返し、`S <= max_closed_migration_seq` なら古い試行として永久に拒否する。`S > max_closed_migration_seq` なら `steps` を実行し、成功時はデータ変更・`max_closed = S`・`applied_migration(version) = (S, T_G)` を同じ Global Raft エントリ（$T_G \ge T_{M1}$）で確定し、決定論的失敗時（制約違反等）はデータを書き込まずに `max_closed = S` の封鎖エントリのみを Global Raft（`DISK_FULL` 免除、$T_G \ge T_{M1}$）で確定してエラー（`stepIndex`・`reason`・`message`）を返す。
    3. Meta リーダーは自シャードの HLC を $T_G$ 以上に進めた時刻 $T_{M2}$（$T_{M1} \le T_G \le T_{M2}$、`DISK_FULL` 免除）で、成功なら `'APPLIED'` への更新、失敗なら `'APPLYING'` 予約の削除（`PENDING` 復帰）をコミットしてクライアントへ返す。途中で Meta リーダーが交代して実行中リースのない `'APPLYING'(version, S)` が残っていた場合は、新 Meta リーダー（`background_paused = FALSE` のとき）または次の `up` が、ファイル不在スキップや後続版の処理を始めるよりも前に必ず Global へ `AbortIfUncommitted(version, S)` を送り、`applied_migration(version)` に `S` が確定済みなら `'APPLIED'` へ進め、未適用なら Global で `max_closed = S` を封鎖確定させてから `'APPLYING'` を削除する。これにより、後続版の先行適用による履歴上書き・並行 `up` による実行中試行の誤封鎖・`DISK_FULL` での台帳固着・PITR の台帳ずれ（`OP-2`）・静止中（`OP-4`）の勝手な書き込みをすべて排除する。

版の状態は、次のとおりである。

| 状態 | 条件 |
| --- | --- |
| `PENDING`（未適用） | `system.migrations` に行がない |
| `APPLYING`（適用中） | Global Shard のデータ DML ファイルの予約記録があり、完了または失敗封鎖の台帳確定前である |
| `APPLIED`（適用済み） | 確定済みの記録があり、`job_id` がないか、そのジョブが成功した |
| `RUNNING`（実行中） | 確定済みの記録があり、そのジョブが動いている |
| `PAUSED`（一時停止） | 確定済みの記録があり、そのジョブが一時停止している |
| `FAILED`（失敗） | 確定済みの記録があり、そのジョブが失敗した |
| `KILLED`（強制終了） | 確定済みの記録があり、そのジョブが強制終了された |

## `osmia migrate up`

```sh
osmia migrate up --dry-run
osmia migrate up
```

`system.migrations` を読み、未適用のファイルを、版の順に、1 つずつ `ApplyMigration` RPC で適用する。

1. 即座に完了する Meta Shard のファイルは、1 回の `ApplyMigration` で文の適用と `'APPLIED'` 記録を原子的に確定する。
2. `START JOB` のファイル（`START JOB ALTER TABLE`・`START JOB CROSS TENANT`・および非テナント DML の `START JOB`）は、1 回の `ApplyMigration` で Meta Shard の親ジョブ登録と `'RUNNING'` 台帳記録を原子的に確定し、進み具合を表示しながら完了を待つ。
3. Global Shard のデータ DML ファイルは、1 回の `ApplyMigration` で Meta 予約（`migration_seq`）→ Global 単調フェンス下の実行 → Meta `'APPLIED'` 確定（失敗時は Global 封鎖のうえ未適用へ復帰）までを完結させる。

`system.migrations` に行がある版は、状態によって、次のように扱う。

| 状態 | `up` がすること |
| --- | --- |
| `APPLIED` | 何もしない |
| `APPLYING` | Meta リーダーで実行中リースがない場合は Global Shard の `applied_migration` と `migration_fence`（`AbortIfUncommitted(version, S)`）を照合して確定済みなら `'APPLIED'` へ進め、未適用なら `S` を封鎖して予約を消したうえで今回のファイルを最初から適用する（実行中なら完了を待つ） |
| `RUNNING` | 進み具合を表示しながら、完了を待つ |
| `PAUSED` | 再開しない。一時停止していることを表示して、終わる |
| `FAILED`（DDL のジョブ） | `ApplyMigration` で `attempt` を `1` 増やした新しい DDL ジョブの登録と台帳更新を原子的に確定し、完了を待つ |
| `FAILED`（DML のジョブ） | `RESUME JOB` で、同じジョブを、止まった位置から続ける。登録し直さない |
| `KILLED` | ファイルがまだある間は何もしないでその版で止まる。その版のファイルを `versions` から消してそれより大きい新しい版を含む `up` を実行すると、放棄された `'KILLED'` 行は台帳から自動で退役（削除）されて後続の適用へ進む |

* `up` は、`APPLIED` でない版より後の版には、進まない。
* `up` は、宣言を読まない。

適用を始める前に、次のことを確かめる。

* 版の一覧とディレクトリのファイルが、同じである。すべての未適用のファイルが、ファイルの規則を満たす。
* 行がある版のファイルの中身が、記録した `checksum` と同じである。違う場合は、エラーとする。行がある版のファイルは、書き換えない。
* 未適用のファイルの版が、記録済みの最も大きい版より大きい。小さい場合は、エラーとする。その場合は、`rebase` で版を付け直す。
  * 順を入れ替えて適用する指定は、持たない。順を変えて適用した結果は、`validate` が確かめた定義と、同じとは限らないためである。
* 行がある版のファイルが、ディレクトリになくても、エラーにしない。未決着の `'APPLYING'` を先に回復・封鎖したうえで、ファイルがない既記録版は飛ばす（強制終了した DML ジョブのファイルを消してより新しい版へ進む場合は、上のとおりその `'KILLED'` 行を自動退役させる）。古い版のアプリと一緒に動かす場合と、強制終了した版をやめる場合が、あるためである。
* `system.migrations` が空であり、かつ組み込み以外の名前空間、名目型、テーブル、Stream、Queue、Consumer、Schedule、ロール、`GRANT` のどれかがある DB には、適用しない。エラーとする。その場合は、`--baseline` を使う（[既存の DB に導入する](#既存の-db-に導入する)）。

途中で何か起きたときは、次のとおりである。

| 起きたこと | 結果 | 運用者がすること |
| --- | --- | --- |
| 文が失敗した | そのファイルは、何も適用されない（Global Shard データ DML ファイルの `'APPLYING'` 予約も Global 側の `migration_seq` 封鎖確定後に消去され、失敗した DDL ジョブ再登録の失敗では直前の `'FAILED'` 記録が保たれる）。ファイルの名前、文の番号、`reason`、`message` を表示して止まる | ファイルを直して、もう一度 `up` |
| コミットの前に、道具が止まった、または接続が切れた | Meta Shard の単一コミットファイルは何も適用されない。Global Shard データ DML ファイルで `'APPLYING'` が残った場合は Meta リーダー（または次の `up`）が `migration_fence` で照合・封鎖して完結させる | もう一度 `up` |
| コミットの結果が分からない | 次の実行が、`system.migrations` と Global の `migration_fence` で判断して重複なく完結させる | もう一度 `up` |
| ジョブの途中で、道具が止まった | ジョブは続く。次の実行が、記録した `job_id` で待ちを続ける | もう一度 `up` |
| DDL のジョブが失敗した | 定義は、変更前のままである。ジョブのエラーを表示して止まる | データを直して、もう一度 `up` |
| DML のジョブが失敗した | 確定した塊は、そのまま残る。ジョブのエラー（`failed_tenant` がある場合は `failed_tenant_type` とそのテナント ID も含む）を表示して止まる | 原因（該当テナントのデータなど）を直して、もう一度 `up`。同じジョブが続く |
| ジョブを一時停止した | `up` は、待たずに終わる | `RESUME JOB` の後で、もう一度 `up` |
| ジョブを強制終了した | DDL ジョブは定義が変更前のまま未適用へ戻る。DML ジョブは確定した塊が残り、その版で止まる | DDL ジョブは原因を直してもう一度 `up`。DML ジョブはその版のファイルを消し、変更や補完がまだ必要なら新しい版として足してもう一度 `up`（新しい版へ進むときに `'KILLED'` 行は自動退役する） |
| 2 つの `up` が、同時に動いた | Meta Shard のマイグレーション台帳への書き込みが競合し、片方だけが適用する。もう片方は、`system.migrations` を読み直して続ける | — |

* 文が失敗した場合、ジョブが失敗した場合、一時停止または強制終了した版で止まった場合の終了コードは、`1` である。
* `--dry-run` を付けると、未適用のファイル列を単一の `ApplyMigration` RPC（`dry_run = true`、gRPC / HTTP/JSON 両対応）で送り、接続先サーバーの Meta Shard 上の現在のカタログスナップショットと 1 層のインメモリ `CatalogOverlay` の上で全未適用ファイルを連続検証し、何も適用しない。
  * 即時完了する Meta Shard ファイル（`CREATE TABLE ... (...) SHARED` や即時 `ADD COLUMN` などの DDL・権限変更）、Global Shard の初期マスタ投入・データ更新 DML ファイル、および `START JOB` ファイル（`START JOB ALTER TABLE`、`START JOB CROSS TENANT`、および非テナント対象の `START JOB` DML）が混在する一連の未適用ファイルすべてについて、同じ `CatalogOverlay` を引き継ぎながら構文・名前解決・型・権限・文の形の規則・ジョブ枠の空きを最後まで途中打ち切りなしに連続検証する（`START JOB ALTER TABLE` は検証後に完了後のスキーマ定義へ `CatalogOverlay` を進めて後続ファイルを検証する。Global Shard を含むデータシャード上の実データの一意性・制約違反は実行時またはバックグラウンドジョブで検証し、`--dry-run` ではストレージの仮想書き込み層を持たない）。どの版まで確かめたかを、表示する。
  * `APPLIED` でない版（削除済みファイルで今回の適用により自動退役する `'KILLED'` 版を除く）がある場合は、何も確かめない。その旨を表示する。
  * ジョブは登録されないので、バックグラウンドジョブによる既存の行の検証（一意性など）は行われない。
  * 未適用のファイルの注意（[注意の表示](#注意の表示)）を、表示する。
* 確認の問いかけは、しない。

### 既存の DB に導入する

```sh
osmia schema inspect > schema.sql
osmia migrate diff baseline
osmia migrate up --baseline 20261130120000
```

すでにオブジェクトがある DB に、後から導入する場合は、上の順で進める。

1. `osmia schema inspect` で、DB の定義を宣言として書き出す。
2. ディレクトリが空の状態で `diff` を実行する。すべてを作るファイルが、1 つできる。
3. `up --baseline <版>` を実行する。

* `--baseline <版>` は、`<版>` 以下のファイルを、実行せずに、適用済みとして Meta Shard のマイグレーション台帳（`system.migrations`）に記録する。`system.migrations` が空の DB にだけ使える。
* 記録する前に、DB の定義が、`<版>` 以下のファイルを空の DB に適用した結果と同じであることを確かめる（[定義の比べ方](#定義の比べ方)）。違う場合は、違いを表示して、何も記録しない。
* `<版>` より大きい版のファイルは、続けて、通常どおり適用する。
* 新しく作る環境では、`--baseline` を付けない。同じファイルが、すべてを作る。

## `osmia migrate status`

版ごとに、状態を表示する。`--format json` では、版ごとに 1 行を出す。

| 項目 | 内容 |
| --- | --- |
| `version` | 版 |
| `name` | 名前 |
| `state` | 状態 |
| `applied_at` | 適用した時刻。未適用なら `null` |
| `job_id` | ジョブの ID。なければ `null` |
| `error` | 失敗したジョブのエラー。なければ `null` |
| `failed_tenant_type` | 失敗した DML のジョブの `failed_tenant_type`。なければ `null` |
| `failed_tenant` | 失敗した DML のジョブの `failed_tenant`。なければ `null` |
| `notices` | 未適用のファイルの注意（[注意の表示](#注意の表示)）の配列。なければ空 |

版の後に、定義のずれを表示する。ずれとは、DB の定義と、状態が `APPLIED` の版のファイルを空の DB に適用した結果との、違いである（[定義の比べ方](#定義の比べ方)）。`--format json` では、違いごとに 1 行を、版の行の後に出す。

| 項目 | 内容 |
| --- | --- |
| `object` | オブジェクトの種類と名前。例：`table public.invoices`、`column public.invoices.due_date` |
| `drift` | `missing`（DB にない）、`unexpected`（DB にだけある）、`changed`（定義が違う） |

* `up` は、ずれを理由に、適用を断らない。ずれを直すためのファイルも、`up` で適用するためである。ずれた定義に当たるファイルは、失敗して、何も適用されない。
* 行がある版のファイルが、ディレクトリにない場合は、ずれを表示しない。その旨を表示する。その版が作った定義を、再現できないためである。
* CLI の版がサーバーの版より古い場合は、ずれを表示しない。その旨を表示する。CLI が知らない定義を、比べられないためである。

## `osmia schema inspect`

```sh
osmia schema inspect > schema.sql
```

* DB の定義を、宣言の形の SQL で、標準出力に書く（[スキーマの宣言](#スキーマの宣言)）。既定値と等しい設定項目は省略し、期間は正規形（`0s`、`1d2h30s` など）、バイト容量は整数で表せる最大の 2 進単位（`B`、`KiB`、`MiB`、`GiB`、`TiB`）で出力する。
* 出力は、宣言としてそのまま使える。
* 次のものは、出力しない。
  * トークン、トークン発行元
  * 組み込みのロール、`system` の名前空間（[`system.migrations`](system-views.ja.md#systemmigrations) を含む）
  * 行とイベント
  * Consumer の `START AT`。作成時の一回限りの初期位置であり、システムビューが持たないためである
* 出力する順は、道具が宣言を読む順である。同じ種類の中では、名前の順とする。
* 必要な権限は、スキーマカタログ定義ビューならびに `system.roles` と `system.grants` を読む権限（`monitor`、`admin`、または `read_all` に `system.roles`・`system.grants` の `SELECT` を加えたロール。[システムビューの閲覧範囲](security.ja.md#システムビューの閲覧範囲)）である。

## 戻す操作を持たない

* 適用したマイグレーションを戻す操作（down）は、持たない。
* 失敗したファイルは、何も適用しない。そのため、失敗を戻す必要はない。
* 適用した変更を取り消す場合は、宣言を元に戻して、`diff` を実行する。取り消すためのファイルが、新しい版としてできる。
* 消したデータは、マイグレーションでは戻せない。バックアップから復元する（[バックアップと復元](operations.ja.md#バックアップと復元)）。
