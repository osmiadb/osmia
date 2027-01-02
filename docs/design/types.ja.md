# 型

この文書は、テーブルの列、SQL の式、Stream・Queue・[`EVENT`](events.ja.md)・[`TASK`](tasks.ja.md) の列のすべてに共通する型システムを定める。Protobuf と HTTP/JSON での表現は[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)に、桁数や入れ子の深さなどの上限は[型の上限](limits.ja.md#型の上限)にある。

## 型の一覧と能力

型の一覧と能力は [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) にある。

* 幅の違う整数型（`INT32` など）は持たない。
* 列挙型（`Enum`）は持たない。値の集合を閉じるには、`CHECK (col IN (...))` 制約を書く。同じことを書く方法を 2 つにしないためである（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* 形の決まった値の組は `Struct` で、キーと値の対応は `Map` で、形の決まらない文書は `JSON` で表す。
* `STRING`、`BYTES`、`JSON` に型レベルの長さ指定（`VARCHAR(n)` など）は持たない（[型の上限](limits.ja.md#型の上限)）。

## `NULL`

* `Nullable` でないすべての型 `T`（`Array(T)`、`Map(K, V)`、`Struct(...)`、`JSON`、および[名目型](#名目型)を含む）は、`Nullable(T)` で包んで値がないこと（`NULL`）を表せる（実装する Milestone で [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) に反映する）。
* `Nullable(Nullable(T))`、`Array(Nullable(T))`、`Map(K, Nullable(V))` は作れない。これらの型を書いた文は、エラー（`SQL_SYNTAX`）とする。DB が持たない型であり、文法にないためである（[エラー](api.ja.md#エラー)）。
* **保存スキーマにおける非 `Nullable` コレクション不変条件：** テーブル、Stream、Queue、[`EVENT`](events.ja.md)、および `TASK` の列の型、ならびに列の型の内部に現れるすべての `Struct` のフィールドの型には、`Nullable(Array(T))` と `Nullable(Map(K, V))` を使えない（宣言または変更した文はエラー `INVALID_REQUEST` とする）。実在する行・イベント・`Struct` の上で要素が 0 個であることは、常に空の配列 `ARRAY[]` または空の `Map` `MAP[]` の 1 通りだけで表し、`NULL` と空コレクションの二重状態を保存データに持ち込まないためである（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)、[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。これに対し、式の評価結果・パラメータ・`CAST` では、親の `Struct` や[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)・[`LINK`](tables.ja.md#リンク)の参照先の行・スカラーサブクエリの行・`Map` のキー自体が存在しないことと、存在したうえで要素が 0 個であることを混同しないよう、`Nullable(Array(T))` と `Nullable(Map(K, V))` をそのまま扱う（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* 列は既定で `NULL` を許さない。`NULL` を許す列は、`Nullable(STRING)` のように型を包んで宣言する。`NULL` を許さない列に `NULL` を入れようとした場合は、エラー（`NOT_NULL_VIOLATION`）とする。

`NULL` が関わる操作は、次の規則に従う。

| 操作 | `NULL` の扱い |
| --- | --- |
| 比較演算（`=`、`!=`、`<`、`<=`、`>`、`>=`） | 片方でも `NULL` なら `UNKNOWN`（SQL の 3 値論理）。`NULL = NULL` は `UNKNOWN` |
| 算術演算（`+`、`-`、`*`、`/`、`%`、単項 `-`）、`\|\|`、`[NOT] LIKE`、`[NOT] BETWEEN` | 被演算子のどれかが `NULL` なら `NULL` を返す |
| `[NOT] IN`（値の並び） | `=` の 3 値論理に従う。どれかの要素との `=` が `TRUE` なら `TRUE` を返す。そうでなく、`UNKNOWN` になる比較が 1 つでもあれば `UNKNOWN` を返す。それ以外は `FALSE` を返す。`NOT IN` は、その否定である |
| `doc->'k'`、`doc->>'k'` | `doc` が `NULL` なら `NULL` を返す |
| 配列の添字 `arr[i]`、`Map` の参照 `m[k]` | `arr`・`m` または添字・キーが `NULL` の場合は、それぞれの節にある（[配列の添字](expressions.ja.md#配列の添字)、[`Map` の参照](expressions.ja.md#map-の参照)） |
| スカラー関数 | [スカラー関数](expressions.ja.md#スカラー関数)にある |
| `IS [NOT] NULL`、`IS [NOT] DISTINCT FROM` | 常に `TRUE` または `FALSE` を返す。`NULL IS NOT DISTINCT FROM NULL` は `TRUE`。`IS [NOT] DISTINCT FROM` は、`Struct` のフィールドと、`Array` と `Map` の中の `NULL` どうしも、同じ値とみなす。`IS [NOT] NULL` は、値の全体が `NULL` かを見る。`Struct` のフィールドの中は見ない |
| 論理演算（`AND`、`OR`、`NOT`） | SQL 標準の 3 値論理（`FALSE AND UNKNOWN` は `FALSE`、`TRUE OR UNKNOWN` は `TRUE`） |
| `WHERE`、`HAVING` | `TRUE` の行だけを通す（`FALSE` と `UNKNOWN` は除く） |
| `CHECK` 制約 | `FALSE` のときだけ違反とする（`TRUE` と `UNKNOWN` は通す） |
| `ORDER BY` | 既定では `ASC` で末尾（`NULLS LAST`）、`DESC` で先頭（`NULLS FIRST`）。`NULLS FIRST` / `NULLS LAST` で明示できる |
| `GROUP BY`、`DISTINCT` | すべての `NULL` を同じグループ・同じ値としてまとめる。`Struct` のフィールドと、`Array` と `Map` の中の `NULL` も同じである |
| `UNIQUE` 制約、`ON CONFLICT` | 複数の `NULL` は互いに異なるとみなし、重複として扱わない |
| 集計関数 | `count(*)` 以外は `NULL` を無視する（[集計関数](expressions.ja.md#集計関数)） |

## リテラルと型変換

### 暗黙の型変換の禁止

* 値どうしの暗黙の型変換は行わない。異なる型の列や式どうし（例：`INT64` と `UINT64`、`INT64` と `DECIMAL`）をそのまま比較・演算・代入するとエラー（`TYPE_MISMATCH`）とする。

### 定数リテラルの型

* 数値リテラルは、小数点も指数部もなければ既定で `INT64`、小数点があれば既定で `DECIMAL`、指数部（`e` / `E`）があれば既定で `FLOAT64` とする。
* 数値リテラルを `DECIMAL` として扱う場合、その小数点以下の桁数は、書かれた桁数とする。相手の列の桁数には合わせない。`2` は 0 桁、`1.50` は 2 桁である。
* ただし、文脈から期待される型が定まっている場合（列への代入、型付きの列や式との比較・演算、関数の引数など）に限り、定数リテラルがその型で正確に表せるなら、その型として扱う。
  * 例：`UINT64` の列への `42`、`DECIMAL(12, 2)` の列への `0` や `100`、`FLOAT64` の列への `1.5` はそのまま書ける。
  * 正確に表せない場合（`UINT64` に `-1`、`DECIMAL(12, 2)` に `1.234`、`INT64` に `1.5`）はエラー（`VALUE_OUT_OF_RANGE`）とする。黙って丸めたり切り捨てたりしない。
  * ただし、期待される型が `FLOAT64` の場合は、数値リテラルを、IEEE 754 の最寄りの値にする。範囲を超える場合だけ、エラー（`VALUE_OUT_OF_RANGE`）とする。たとえば、`FLOAT64` の列に `0.1` と書ける。
    * 理由：`0.1` のような多くの 10 進数は、`FLOAT64` で正確には表せない。`FLOAT64` は、もともと最寄りの値を持つ型である。正確さを求めると、`FLOAT64` の列にふつうの小数を書けなくなる。
  * 比較の相手が `DECIMAL(p, s)` の場合は、数値リテラルを、それ自身の桁数を持つ `DECIMAL` として比べる。相手の `p` と `s` に収まる必要はない。たとえば、`DECIMAL(5, 2)` の列 `price` に対して `price < 1000` と書け、`price = 1.234` は `FALSE` になる。
    * 理由：`p` と `s` は、列に格納できる値を限るためのものである。比較は値を格納しないので、限る理由がない。
  * 算術演算（`+`、`-`、`*`、`/`）の相手が `DECIMAL(p, s)` の場合も、数値リテラルを、それ自身の桁数を持つ `DECIMAL` として扱う。相手の `p` と `s` に収まる必要はない。たとえば、`DECIMAL(12, 2)` の列 `price` に対して `price * 1.08` と書ける。
    * 理由：`DECIMAL` の算術の結果の型は、両方の小数点以下の桁数から決まる（[10 進数](#10-進数decimal)）。演算も値を格納しないので、リテラルを相手の `p` と `s` に収める理由がない。
* 文字列リテラル `'...'` は、既定で `STRING` とする。
* ただし、文字列リテラルが次の位置にあり、そこで期待される型が `UUID`、`TIMESTAMP`、`DATE`、`JSON` のいずれかである場合は、その型のリテラルとして扱う。型付きリテラル（`UUID '...'`、`TIMESTAMP '...'`、`DATE '...'`、`JSON '...'`）を書いた場合と同じである。`INTERVAL` は対象とせず、`INTERVAL` が期待される位置に文字列リテラルを書いた場合はエラー（`TYPE_MISMATCH`）とする（単位付き期間リテラルか、`CAST($s AS INTERVAL)` を書く）。
  * 列への代入（`INSERT`、`UPDATE`、`DEFAULT`）
  * その型の列や式との比較（比較演算子、`BETWEEN`、`IN`）と、`CASE`、`COALESCE`、`NULLIF` で型をそろえる相手
  * 型が 1 つに決まっている句と、関数の引数
  * 例：`id` が `UUID` の列であれば、`WHERE id = '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'` と書ける。
  * 書式がその型に合わない場合はエラー（`INVALID_VALUE`）とする。`STRING` として扱い直すことはしない。
* 算術演算の相手になる文字列リテラルは、型を補わない。`NOW() + 30m` のように、期間リテラルで書く。演算では、リテラルの型が相手の型と同じとは限らないためである。
* 2 進容量リテラル（`B`、`KiB`、`MiB`、`GiB`、`TiB`。大文字と小文字を区別し、小数部を持てる）は、整数のバイト数を表す定数リテラルである。計算結果が整数バイトでない場合はエラー（`INVALID_VALUE`）とする。式の中では通常の整数リテラルと同じ規則で型が決まる。DDL のバイト容量設定（`byte_size`）では容量リテラルの記述が必須であり、整数や文字列リテラルを渡すとエラー（`TYPE_MISMATCH`）とする。逆に整数の件数設定に容量リテラルを渡してもエラー（`TYPE_MISMATCH`）とする。
* `BYTES` は、この規則の対象としない。文字列をバイト列としてどう読むかが、一つに決まらないためである。バイト列のリテラルは `X'...'` で書き、`STRING` から変換する場合は `CAST` を書く。
* これらの規則は、SQL に書いた定数リテラルにだけ働く。列、式、パラメータの値は、他の型へ変換しない（[暗黙の型変換の禁止](#暗黙の型変換の禁止)）。

### 明示的な型変換（`CAST`）

`CAST(<式> AS <型>)` で明示的に型を変換する。`NULL` を `CAST` した結果は、変換先の型が `Array(T)` や `Map(K, V)` である場合を含め、常に `NULL` とする。結果の型は、`<型>` が `Nullable` である場合、`<式>` が `NULL` になりうる場合、または下表により `JSON` の `null` が `NULL` に変換されうる場合に、`Nullable`（すでに `Nullable` ならそのまま、そうでなければ `Nullable(<型>)`）とする。同じ型への `CAST` は、値をそのまま返す。それ以外で下表および[名目型](#名目型)にない組み合わせはエラー（`TYPE_MISMATCH`）とする。名目型が関わる `CAST` の規則は、[名目型](#名目型)にある。

| 変換元 | 変換先 | 規則・エラー条件 |
| --- | --- | --- |
| `INT64` / `UINT64` | `INT64` / `UINT64` | 範囲外はエラー（`VALUE_OUT_OF_RANGE`） |
| `INT64` / `UINT64` | `DECIMAL(p, s)` | 収まらなければエラー（`VALUE_OUT_OF_RANGE`） |
| `INT64` / `UINT64` / `DECIMAL` | `FLOAT64` | IEEE 754 の最寄りの値に変換する |
| `DECIMAL` | `DECIMAL(p, s)` | 整数部が収まらない、または小数点以下の桁数が `s` を超える場合はエラー（`VALUE_OUT_OF_RANGE`）。丸める場合は `round()` などを明示的に呼ぶ |
| `DECIMAL` | `INT64` / `UINT64` | 小数部が 0 でない場合と、範囲外の場合はエラー（`VALUE_OUT_OF_RANGE`） |
| `FLOAT64` | `INT64` / `UINT64` | 0 に近い方へ切り捨てる。範囲外はエラー（`VALUE_OUT_OF_RANGE`） |
| `FLOAT64` | `DECIMAL(p, s)` | 収まらない場合と、小数点以下の桁数が `s` を超える場合はエラー（`VALUE_OUT_OF_RANGE`） |
| `BOOL`・数値・`UUID`・`TIMESTAMP`・`DATE`・`INTERVAL`・`SCHEDULE` | `STRING` | [文字列との変換](#文字列との変換)の形に変換する |
| `STRING` | `BOOL`・数値・`UUID`・`TIMESTAMP`・`DATE`・`INTERVAL`・`SCHEDULE` | [文字列との変換](#文字列との変換)の形として解釈する。形式不正は `INVALID_VALUE`、範囲外は `VALUE_OUT_OF_RANGE`（`SCHEDULE` の範囲外・未知のタイムゾーンは `INVALID_VALUE`） |
| `STRING` | `BYTES` | UTF-8 バイト列としてそのまま変換する |
| `BYTES` | `STRING` | 正しい UTF-8 であれば変換する。不正なバイト列はエラー（`INVALID_VALUE`） |
| `STRING` / `BYTES` | `JSON` | 正しい JSON 文書（`BYTES` は UTF-8）であれば変換する。不正ならエラー（`INVALID_VALUE`） |
| `JSON` | `STRING` / `BYTES` | [`JSON`](#json) に定めた形の文字列（またはその UTF-8 バイト列）に変換する。JSON 文字列の値自体を取り出すには `json_value` / `->>` を使う |
| `JSON` | `BOOL`・数値・`UUID`・`TIMESTAMP`・`DATE`・`INTERVAL`・`SCHEDULE`・`Array(T)`・`Struct(...)`・`Map(STRING, V)` | 下記の規則で変換する。JSON の `null` は `NULL` にする。そのため、結果の型は `Nullable` である。ただし、`Nullable` でない `Struct(...)` への変換は JSON オブジェクトだけを受け付け、`null` はエラー（`INVALID_VALUE`）とする。その結果の型は `Nullable` でない `Struct(...)` である。`Nullable(Struct(...))` への変換では、`null` を `NULL` にする |
| `Struct(...)`、`Map(STRING, V)` | `JSON` | JSON オブジェクトにする。値を JSON にする対応は、`json_object` と同じである（[JSON](expressions.ja.md#json)） |
| `Array(T)` | `JSON` | JSON 配列にする。要素を JSON にする対応は、`json_array` と同じである（[JSON](expressions.ja.md#json)） |

* `TIMESTAMP` と `DATE` の間を直接変換する `CAST` は持たない。瞬間と暦の日付の対応はタイムゾーンを指定して初めて 1 つに決まるためであり、明示的に [`to_date` と `to_timestamp`](expressions.ja.md#時刻)を使う（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）。
* `Struct` と `Map` を `STRING` に直接変換する `CAST` は持たない。`JSON` を経て変換する。文字列の形を 2 つ持たないためである（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* ある `Struct` の型から、別の `Struct` の型への `CAST` は持たない。フィールドを名前で対応させるか、位置で対応させるかが、1 つに決まらないためである。値を別の形にするには、`STRUCT(...)` で組み立てる。
* `STRING` 以外のキーを持つ `Map` と、`JSON` の間の変換は持たない。

`JSON` から `STRING` と `BYTES` 以外の型への変換では、JSON の値を、次の表のとおりに変換する。`Array` の要素と、`Struct` のフィールドと、`Map` の値も、同じ表で変換する。

| 型 | 受け付ける値 | 変換 |
| --- | --- | --- |
| `BOOL` | `true`、`false` | そのまま |
| `INT64`、`UINT64`、`DECIMAL(p, s)` | 数値 | 数値の表す値が `T` で正確に表せれば、その値にする。表せなければエラー（`VALUE_OUT_OF_RANGE`） |
| `FLOAT64` | 数値 | IEEE 754 の最寄りの値にする。範囲外はエラー（`VALUE_OUT_OF_RANGE`） |
| `STRING` | 文字列 | 文字列の中身 |
| `UUID`、`TIMESTAMP`、`DATE`、`INTERVAL`、`SCHEDULE` | 文字列 | 文字列の中身を、[文字列との変換](#文字列との変換)の「文字列から読むとき」の規則で読む |
| `BYTES` | 文字列 | Base64 として読む（RFC 4648 の標準の文字と、`=` の詰め物） |
| `Array(T)` | 配列 | 要素を、1 つずつ `T` に変換する。空の配列は、空の配列になる |
| `Struct(...)` | オブジェクト | キーとフィールドを、名前で対応させる。オブジェクトにないフィールドは、`Nullable` なら `NULL` にし、そうでなければエラー（`INVALID_VALUE`）とする。どのフィールドにも当たらないキーは、エラー（`INVALID_VALUE`）とする |
| `Map(STRING, V)` | オブジェクト | キーと値の組を、1 つずつ `Map` のキーと値にする |
| `Nullable(T)` | `null`、または `T` が受け付ける値 | `null` は `NULL` にする。それ以外は `T` として変換する |

* 値の種類が表と違う場合は、エラー（`INVALID_VALUE`）とする。数値を `STRING` にすることも、文字列を数値にすることもしない。`Nullable` でない型に `null` を変換する場合も、同じである。ただし、`CAST` する値の全体が `null` の場合の規則は、`CAST` の表にある。
* たとえば、`CAST(doc->'qty' AS INT64)` は、`qty` が数値なら `INT64` の値を、`null` かキーがなければ `NULL` を返す。`"3"` のような文字列は、エラー（`INVALID_VALUE`）とする。
* `1.0` と `1e2` は、`INT64` に変換できる。`1.5` は変換できない。
* この対応は、`json_object` と `json_array` が SQL の値を JSON にするときの対応（[JSON](expressions.ja.md#json)）の逆である。

### 文字列との変換

`CAST` で文字列にするときの形と、文字列から読むときに受け付ける形は、型ごとに次のとおりとする。

| 型 | 文字列にするとき | 文字列から読むとき |
| --- | --- | --- |
| `BOOL` | `true` または `false` | `true` または `false`。大文字と小文字を区別しない |
| `INT64`、`UINT64` | 10 進数。先頭に 0 を付けない。負の数には `-` を付ける | 10 進数。先頭に `+` か `-` を付けられる |
| `DECIMAL(p, s)` | 小数点以下をちょうど `s` 桁書く。`s` が 0 なら小数点を書かない。整数部は 1 桁以上書く。指数表記は使わない | 10 進数。小数点と、先頭の `+` か `-` を付けられる。指数表記は受け付けない |
| `FLOAT64` | 元の値に戻せる、最も短い 10 進数 | 10 進数または指数表記 |
| `UUID` | 小文字の標準形式（[`UUID`](#uuid)） | 標準形式だけを受け付ける。16 進数の大文字と小文字のどちらも読み、小文字にそろえる |
| `TIMESTAMP` | UTC の RFC 3339 の形（`YYYY-MM-DDTHH:MM:SS.ffffffZ`）。小数点以下は常に 6 桁書き、オフセットは `Z` と書く | RFC 3339 の形。オフセット（`Z` か `±hh:mm`）を必須とする。小数点以下は 9 桁まで書ける |
| `DATE` | `YYYY-MM-DD` | `YYYY-MM-DD` だけを受け付ける |
| `INTERVAL` | `d`、`h`、`m`、`s`、`ms`、`us` の項を空白なしで並べた正規形（[`INTERVAL`](#interval)） | 単位の降順（`d`、`h`、`m`、`s`、`ms`、`us`）に `<数字>[.<数字>]<単位>` を空白なしで並べた形（[`INTERVAL`](#interval)） |
| `SCHEDULE` | `CRON_TZ=<tz> <5欄のcron式>` または `@every <INTERVALの正規形>`（停止中は先頭に `PAUSED ` を付ける。[`SCHEDULE`](#schedule)） | 左の正規形のみを受け付ける（形式不正・範囲外・未知のタイムゾーンは `INVALID_VALUE`） |

* 文字列から読むとき、前後の空白と桁区切りは受け付けない。数値の先頭の 0 は受け付ける（`007` は 7 になる）。
* `FLOAT64` を文字列にする規則は、ECMAScript が数値を文字列にする規則と同じである。JSON の正規化を定める RFC 8785 が使う方式である。たとえば `150.0` は `150` に、`1e21` は `1e+21` になる。
* Protobuf の `decimal_value` も、`DECIMAL` と同じ形で読み書きする（[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)）。
* `TIMESTAMP` を読むとき、日付と時刻の間の `T` は、空白 1 つでもよい。`T` と `Z` は大文字で書く。オフセットのない文字列はエラー（`INVALID_VALUE`）とする。表記揺れやオフセット省略を含む日時文字列をタイムゾーン指定で解釈するには [`parse_timestamp`](expressions.ja.md#時刻)を使う。
* `TIMESTAMP` の小数点以下の 7 桁目以降は切り捨てる。秒が `60` の時刻（うるう秒）は受け付けない。
* `TIMESTAMP` と `DATE` の年は 4 桁で書く。`0001` のように、足りない桁は 0 で埋める。
* `TIMESTAMP` の例：`2026-01-15T00:00:00.000000Z`。
* HTTP/JSON の補助口が返す `TIMESTAMP` は、Protobuf の標準の JSON 変換で決まる。小数点以下の桁数が、この表と違うことがある（[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)）。

## 各型の詳細仕様

### 整数と浮動小数点（`INT64`、`UINT64`、`FLOAT64`）

* 整数の演算が範囲を超えた場合（`UINT64` で負になる場合を含む）は、エラー（`VALUE_OUT_OF_RANGE`）とする。
* 0 で割った場合は、エラー（`DIVISION_BY_ZERO`）とする。
* 整数どうしの `/` は、整数のまま 0 に近い方へ切り捨てる（`5 / 2 = 2`、`-5 / 2 = -2`）。小数の結果が必要な場合は、`CAST` で `DECIMAL` に変換する。
* `FLOAT64` には、`NaN` と `±Infinity` を保存できない。演算結果や入力がこれらになった場合はエラー（`VALUE_OUT_OF_RANGE`）とする。
* `-0.0` は `0.0` に正規化して保存する。
  * **原則の例外（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）：** IEEE 754 では `-0.0` と `0.0` が比較上等しいため、索引キーや一意性の判定で表現が食い違うのを防ぐ。

### 10 進数（`DECIMAL`）

* `DECIMAL(p, s)` は、全体の最大桁数 `p` と小数点以下の桁数 `s`（`0 <= s <= p`）を持つ。列定義でも `CAST` でも `p` と `s` は省略できない。`p` の上限は[型の上限](limits.ja.md#型の上限)にある。
* 列の小数点以下の桁数を超える値を入れた場合は、エラー（`VALUE_OUT_OF_RANGE`）とする。黙って丸めない。丸める場合は [`round()`](expressions.ja.md#数値) などを明示的に書く。
* 桁数は、型ではなく値で判定する。小数点以下の末尾の 0 は数えない。たとえば、値が `150.000` であれば `DECIMAL(12, 2)` の列に入る。`111.0111` は入らない。
* 四則演算の結果の型は [`defs/operators.txtpb`](../../defs/operators.txtpb)（`decimal`）にある。38 桁を超えた場合はエラー（`VALUE_OUT_OF_RANGE`）とする。

* 0 で割った場合は、エラー（`DIVISION_BY_ZERO`）とする。
* 四捨五入は、ちょうど半分のとき、0 から遠い方へ丸める。`2.5` は `3` に、`-2.5` は `-3` になる。除算、`avg`、`round()` に共通である。
* **原則の例外（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）：** 除算 `/` で収まらない桁を丸めるのは、`1 / 3` のような無限小数を式の中で計算できるようにするためである。結果を列に格納するときは丸めず、小数点以下の桁数が合わなければエラー（`VALUE_OUT_OF_RANGE`）とする。

### 文字列とバイト列（`STRING`、`BYTES`）

* `STRING` は、入力時に UTF-8 として正しいことを検証する。
* 文字列リテラル内のシングルクォートは `''` でエスケープする。バックスラッシュ（`\`）は特別な意味を持たず、そのまま文字として扱う。
* `STRING` の比較、並べ替え、索引、一意性の判定はすべて、バイト列としてそのまま行う。UTF-8 では、これは Unicode のコードポイントの順と一致する。言語ごとの照合順序（collation）は持たない。
* `BYTES` のリテラルは、SQL 標準の 16 進リテラル `X'deadbeef'` とする（大文字・小文字の 16 進数字を許し、桁数は偶数でなければならない）。比較は先頭バイトからの符号なしバイト辞書順とする。
* 文字列とバイト列の関数は、[文字列とバイト列](expressions.ja.md#文字列とバイト列)にある。

### `UUID`

* RFC 9562 の 128 ビット識別子である。比較は 128 ビット符号なしバイト順とし、UUIDv7 の生成時刻順と一致する。
* SQL リテラルは `UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'` とする。
* 文字列で表すときは、RFC 9562 の標準形式（ハイフンで区切った 8-4-4-4-12 桁の 16 進数、36 文字）とする。出力は、常に小文字の標準形式とする。
* 入力は、標準形式であれば 16 進数の大文字と小文字のどちらも受け付け、小文字の標準形式にそろえる。大文字と小文字を混ぜた文字列も同じである。
* 標準形式でない文字列（ハイフンのないもの、`{}` や `urn:uuid:` を付けたもの、前後に空白のあるもの）はエラー（`INVALID_VALUE`）とし、標準形式で指定するよう伝える。
* この規則は、Protobuf、HTTP/JSON、`UUID '...'` リテラル、`CAST(... AS UUID)`、および `UUID` を基底とするテナント型のテナント ID（[テナント ID](tenants.ja.md#テナント-id)）のすべてに適用する。
  * **理由：** 大文字で UUID を書く言語や外部システムから受け取った値を、利用者が変換せずにそのまま渡せるようにするためである。入力の時点で小文字にそろえるため、UUID の文字列表現は DB のどこでも一つになり、文字列として比較する[テナント ID](tenants.ja.md#テナント-id)と表記が食い違って静かに不一致になることはない。

### 時刻・日付・期間（`TIMESTAMP`、`DATE`、`INTERVAL`）

#### `TIMESTAMP`

* タイムゾーンを持たない「瞬間」を表す（実装する Milestone で [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) から `TIMESTAMP('<tz>')` の形を除く）。`TIMESTAMP('Asia/Tokyo')` のように型にタイムゾーン引数を付ける構文は持たず、書いた文はエラー（`SQL_SYNTAX`）とする。サーバーの OS のタイムゾーン設定も、挙動に一切影響しない。
* 値域は `0001-01-01T00:00:00Z`〜`9999-12-31T23:59:59.999999Z`、精度はマイクロ秒とする。
* Protobuf や文字列からマイクロ秒より細かい値を受け取った場合は、マイクロ秒に切り捨てる。
  * **原則の例外（[明示的であり、驚かせない](../principles.ja.md#明示的であり驚かせない)）：** 多くの言語の標準時刻型がナノ秒精度を持つため、エラーにすると普通に時刻を渡すだけで失敗してしまうためである。
* リテラルは `TIMESTAMP '2026-01-15T09:00:00+09:00'` や `TIMESTAMP '2026-01-15T00:00:00Z'` のように書く。書式は[文字列との変換](#文字列との変換)にあり、オフセット（`Z` または `±hh:mm`）を必須とする。
* 暦の日付（`DATE`）との変換、タイムゾーンを指定した日時文字列の解釈、および暦の単位での切り捨て・要素の取り出しは、タイムゾーンを引数に取る関数で行う（[時刻](expressions.ja.md#時刻)）。

#### `DATE`

* グレゴリオ暦の上の日付を表す。値域は `0001-01-01`〜`9999-12-31` とする。
* リテラルは `DATE '2026-01-15'` のように書く（[文字列との変換](#文字列との変換)）。存在しない日付（例：`DATE '2026-02-30'`）はエラー（`INVALID_VALUE`）とする。

#### `INTERVAL`

* 長さが一定な期間を表す。`1 day` は常に 24 時間として扱う。長さが一定でない「月」と「年」は持たない。
* 精度はマイクロ秒とし、負の期間も表せる。値域は `-315,576,000,000` 秒から `315,576,000,000` 秒まで（約 1 万年）とする。両端を含む。
  * 理由：Protobuf の `google.protobuf.Duration` が表せる範囲と同じにして、gRPC と HTTP/JSON の補助口の両方で、すべての値を送れるようにするためである（[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)）。`TIMESTAMP` の値域の両端の差も、この範囲に収まる。
* リテラルは `30m`、`-1d`、`1d2h30s`、`1.5s`、`-1h30m`、`0s` のように、引用符なしの単位付きリテラルで書く。型付きリテラル `INTERVAL '...'` は構文エラー（`SQL_SYNTAX`）とする。
* 書式は、単位の降順（`d`、`h`、`m`、`s`、`ms`、`us`）に `<数字>[.<数字>]<単位>` の項を 1 つ以上、空白を挟まずに並べたものである。負の期間は、先頭の単項 `-` がリテラル全体に掛かる（例：`-1h30m`）。
  * 小数部は最後の項にだけ書ける。単位の順序違反、大文字の単位、重複した単位、末尾以外の小数部は構文エラー（`SQL_SYNTAX`）とする。
  * マイクロ秒より細かい端数が出る場合は、エラー（`INVALID_VALUE`）とする。
  * 値域（`±315,576,000,000` 秒）の外の値は、エラー（`VALUE_OUT_OF_RANGE`）とする。
* 文字列や JSON にするときは、次の正規形にする。
  * `d`、`h`、`m`、`s`、`ms`、`us` の順に、0 でない項だけを空白なしで書く。
  * 長さが 0 の期間は `0s` と書く。負の期間は先頭に `-` を 1 つだけ付ける。
  * 例：26 時間 30 秒は `1d2h30s`、1.5 秒は `1s500ms`、マイナス 90 分は `-1h30m` になる。
* `GROUP BY time_bucket(...) FILL ... STEP <期間>` の `STEP` には `INTERVAL` リテラルを書く（文字列は `TYPE_MISMATCH`）。一方、`date_trunc` の `FILL ... STEP` は暦の単位文字列（例：`'1 month'`）のままとする。

#### 日時と期間の演算

演算と結果の型・規則は [`defs/operators.txtpb`](../../defs/operators.txtpb)（`time`）にある。

### `SCHEDULE`

`SCHEDULE` は、「繰り返しの規則」と「動かすか止めるか」を 1 つに持つ不変のスカラー値である（実装する Milestone で [`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) に加える）。テーブルの列（または `CREATE TASK ... ON SCHEDULE SET schedule = ...`）に置くことで定期発火の規則を表す。

| 書き方 | 意味 | `STRING` に変換した正規形 |
| --- | --- | --- |
| `cron('0 9 * * 1', 'Asia/Tokyo')` | 暦の時刻。タイムゾーンは必須 | `CRON_TZ=Asia/Tokyo 0 9 * * 1` |
| `every(90s)` | 一定の間隔 | `@every 1m30s` |
| `schedule_pause(<SCHEDULE>)` | 規則を保ったまま止める | 先頭に `PAUSED ` を付ける（すでに停止中ならそのまま） |
| `schedule_resume(<SCHEDULE>)` | 停止を解いて動かす | 先頭の `PAUSED ` を外す（すでに稼働中ならそのまま） |
| `NULL`（`Nullable(SCHEDULE)`） | 規則がない（発火しない） | — |

```sql
CREATE TABLE billing.report_settings (
  workspace_id billing.workspace_id,
  report_id    UUID DEFAULT uuidv7(),
  sched        Nullable(SCHEDULE),
  PRIMARY KEY (report_id)
) TENANT KEY (workspace_id);
```

* `cron`、`every`、`schedule_pause`、`schedule_resume` の引数には、定数、パラメータ（`$<名前>`）、列参照、任意の式を書ける。
* `cron` の 5 つの欄、夏時間、および日と曜日を同時に絞れない規則は、[cron 式](#cron-式)に従う。
* 最小の間隔は `cron` と `every` のどちらも `1 分`（`1m`）であり、`every` の最大の間隔は `365 日`（`365d`）とする。範囲の外の間隔、書けない cron 式、知らないタイムゾーン名は、エラー（`INVALID_VALUE`）とする。
* `every` の間隔の正規形は、[`INTERVAL`](#interval) と同じく大きい単位から空白なしで並べる（`every(60s)` と `every(1m)` はどちらも `@every 1m` になる）。`CAST`、`JSON`、Protobuf `Value`、および公式 SDK は、すべてこの正規形の文字列で往復する。
* **使える演算と関数：**
  * 使える演算は `=`、`!=`、`IS [NOT] DISTINCT FROM`、`IS [NOT] NULL`、`CAST`（`STRING` および `JSON` との相互変換）、ならびに純粋関数 `cron`・`every`・`schedule_pause`・`schedule_resume`・`schedule_is_paused`・`schedule_kind`・`schedule_next` だけである（[スカラー関数](expressions.ja.md#schedule)）。
  * `schedule_is_paused(s)`（`SCHEDULE` → `BOOL`）は停止中かどうかを、`schedule_kind(s)`（`SCHEDULE` → `STRING`）は `'CRON'` または `'EVERY'` を返す。
  * `schedule_next(s, <時刻>)`（`SCHEDULE, TIMESTAMP` → `Nullable(TIMESTAMP)`）は、稼働中の `'CRON'` 値について `<時刻>` より後の最初の予定時刻を返し、停止中の値または `'EVERY'` 値では `NULL` を返す（`'EVERY'` の発火格子は `TASK` の内部 ID・テナント・親行の主キーとの組で決まり、`SCHEDULE` 値単独では定まらないためである）。いずれの関数も引数が `NULL` なら `NULL` を返す。
  * 2 つの `SCHEDULE` 値が等しい（`=`）とは、正規形の文字列が一致することをいう。たとえば `*/30` と `0,30` は等しくない。
  * 大小の比較（`<`、`<=`、`>`、`>=`、`[NOT] BETWEEN`）、`ORDER BY`、単一列索引（`INDEX`）、主キー、`UNIQUE` 制約、`TASK` の `ORDERING KEY` と `DELIVERING KEY`、および `CREATE TYPE` の基底型には使えない（`INVALID_REQUEST`）。

#### cron 式

| 欄 | 範囲 |
| --- | --- |
| 分 | 0〜59 |
| 時 | 0〜23 |
| 日 | 1〜31 |
| 月 | 1〜12 |
| 曜日 | 0〜6（0 が日曜） |

* 5 つの欄を、この順に、空白で区切って書く。
* 欄には、`*`、数、範囲（`a-b`）、リスト（`a,b`）、間隔（`*/n`、`a-b/n`）を書ける。
* 日と曜日の両方を絞った式は、書けない。片方を `*` にする。同じ式が、実装によって違う日を表すためである。
* 秒と年の欄、月と曜日の名前、`@daily` などの別名、`?`、`L`、`W`、`#`、曜日の `7` は、持たない。
* 予定の時刻が 1 つもない式（2 月 30 日など）は、書けない。
* タイムゾーンは、IANA Time Zone Database の名前で書く。規則は、バイナリに含めたものを使う（[組み込みのデータ](operations.ja.md#組み込みのデータ)）。
* 書けない式と、知らないタイムゾーンの名前は、エラー（`INVALID_VALUE`）とする。

##### 夏時間

* 予定の時刻は、指定したタイムゾーンの現地の時刻で決める。
* 現地の時刻が存在しない場合は、時計が進んだ直後の瞬間を、予定の時刻とする。
* 現地の時刻が 2 回ある場合は、1 回目だけを、予定の時刻とする。
* 同じ瞬間に重なった予定の時刻は、1 つとして数える。
* そのため、毎日 1 回の式は、どの日もちょうど 1 回になる。1 時間以下の間隔の式は、時計が戻る日に 1 時間あく。そうした式は、UTC で書く。

### `JSON`

* リテラルは `JSON '{"a":1}'` のように書く。
* 正しい JSON であることを検証する。同じオブジェクトの中でキーが重複している場合と、文字列に対にならないサロゲートがある場合は、エラー（`INVALID_VALUE`）とする。
* 文字列にするときは、次の形にする。この形は、保存した値だけで決まる。
  * 空白を入れない。
  * オブジェクトのキーは、UTF-8 のバイト順に並べる。
  * 数値は、書かれたままの形で出す。浮動小数点に変換して精度を落とさない。
  * 文字列は、`"` と `\` と制御文字だけをエスケープする。制御文字は `\b`、`\t`、`\n`、`\f`、`\r` か、`\u001f` のように小文字の 16 進数で書く。それ以外の文字は、そのまま書く。
  * 例：`{ "b": 1.10, "a": "\u0041" }` は `{"a":"A","b":1.10}` になる。
* `CAST` で文字列にした結果と、Protobuf の `json_value` は、この形になる。
* 入れ子の深さの上限は、[型の上限](limits.ja.md#型の上限)にある。
* `=` はキーの順序を無視して中身が同じかを比べる。`1` と `1.0` のように数学的に等しい数値は等しいとみなす。そのため、`=` で等しい 2 つの値が、文字列にすると異なることがある。大小の比較はできない。
* 主キー、ユニーク制約、索引には使えない。JSON の中の値に索引を張る場合は、[生成列](tables.ja.md#生成列)に取り出して索引を張る。
* 操作のための演算子と関数は、[JSON](expressions.ja.md#json)にある。

### 配列（`Array(T)`）

* 要素の型 `T` には、`Array`、`JSON`、`Nullable` 以外の型を使える。`Struct` と `Map` も使える（`Array(Struct(...))` で明細の行を表せる）。配列の配列および `NULL` 要素（`Array(Nullable(T))`）は作れない。
* テーブル・Stream・Queue の列（および列内の `Struct` のフィールド）には `Nullable(Array(T))` を使えず、要素が 0 個であることは空の配列で表す。式の評価やパラメータで配列そのものが不在になりうる場合は `Nullable(Array(T))` となる（[`NULL`](#null)）。
* リテラルは `ARRAY['a', 'b']` のように書く。空の配列は、列への代入など型が定まる文脈では `ARRAY[]` と書け、それ以外では `CAST(ARRAY[] AS Array(STRING))` のように型を明示する。
* 比較は `=` だけができる（長さと各位置の要素がすべて等しいとき `TRUE`）。要素に `NULL` のフィールドがある場合の規則は、[`Struct`](#struct) にある。大小の比較、主キー、ユニーク制約には使えない。
* 索引は multi-valued index として機能する（[索引](tables.ja.md#索引)）。要素の型が `Struct` か `Map` の配列には、索引を張れない。
* 要素の参照と操作のための関数は、[配列](expressions.ja.md#配列)にある。

### `Struct`

* `Struct(<名前> T, ...)` は、名前の付いたフィールドを、書いた順に持つ。フィールドは 1 つ以上である。例：`Struct(id INT64, name Nullable(STRING))`。
* フィールドの型には、すべての型を使える。`Nullable(T)`、`Array(T)`、`Map(K, V)`、`Struct(...)`、`JSON` も使える。ただし、テーブル・Stream・Queue の列の型の中に現れる `Struct` のフィールドには、`Nullable(Array(T))` と `Nullable(Map(K, V))` は使えない（[`NULL`](#null)）。
* フィールドの名前に使える文字と長さは、[名前の規則](limits.ja.md#名前の規則)にある。1 つの `Struct` の中で、同じ名前を 2 回使った場合は、エラー（`INVALID_REQUEST`）とする。
* フィールドの数と入れ子の深さの上限は、[型の上限](limits.ja.md#型の上限)にある。`@<table><key>` の行値をこの上限で検査する境界は、[候補キー参照関数](expressions.ja.md#候補キー参照関数tablekey)にある。
* 2 つの `Struct` の型は、フィールドの名前、順、型がすべて同じときだけ、同じ型である。違う型の `Struct` への代入は、エラー（`TYPE_MISMATCH`）とする。
* ただし、比較は、フィールドの名前と順が同じで、同じ位置のフィールドどうしを比べられれば、できる。フィールドの型の `Nullable` と、`DECIMAL` の引数の違いは問わない。`Array` の要素と `Map` のキーと値も、同じである。たとえば、`STRUCT(CAST(NULL AS INT64) AS a) = STRUCT(1 AS a)` は比べられる。
  * 理由：`Nullable(INT64)` と `INT64`、`DECIMAL(10, 2)` と `DECIMAL(5, 2)` は、`Struct` の外では比べられる。比べられるかどうかの規則を、`Struct` の中と外で同じにするためである。
* `Nullable` でないフィールドに `NULL` を持つ `Struct` を作ろうとした場合は、エラー（`INVALID_VALUE`）とする。
* `Nullable(Struct(...))` の `NULL`（値の全体がない）と、フィールドが `NULL` の `Struct` は、別の値である。`IS [NOT] NULL` の規則は、[`NULL`](#null) にある。
* 主キー、ユニーク制約、索引には使えない。フィールドに索引を張る場合は、[生成列](tables.ja.md#生成列)に取り出して索引を張る。
* フィールドの参照は、[フィールドの参照](expressions.ja.md#フィールドの参照)にある。

**リテラル。** `STRUCT(<式> AS <名前>, ...)` と書く。

* 例：`STRUCT(1 AS id, 'x' AS name)` の型は、`Struct(id INT64, name STRING)` である。
* 列への代入など、型が定まる文脈では、`STRUCT(1, 'x')` のように、名前を省いて位置で書ける。各フィールドの式は、そのフィールドの型を期待される型とする（[定数リテラルの型](#定数リテラルの型)）。
* 名前を書くフィールドと、省くフィールドを、1 つのリテラルに混ぜることはできない。型が定まらない文脈で名前を省いた場合は、エラー（`TYPE_MISMATCH`）とする。

**等しさ。** `=` は、同じ型の `Struct` どうしを、フィールドの順に比べる。比較演算の 3 値論理に従う（[`NULL`](#null)）。

* どれかのフィールドが `FALSE` なら、`FALSE` とする。
* `FALSE` のフィールドがなく、`UNKNOWN` のフィールドがあれば、`UNKNOWN` とする。
* すべてのフィールドが `TRUE` なら、`TRUE` とする。
* 要素に `Struct` を持つ `Array` と `Map` の `=` も、要素の結果を同じ規則で組み合わせる。長さ、またはキーの集合が違う場合は、`FALSE` とする。
* 理由：比べ方の規則を 1 つにするためである。式で組み立てた値と、保存した値を、別の規則で比べることはしない（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。

### `Map`

* `Map(K, V)` は、キーから値への対応である。1 つのキーは、多くても 1 つの値を持つ。
* キーの型 `K` は、`<` で比べられるスカラー型である。`BOOL`、`INT64`、`UINT64`、`DECIMAL(p, s)`、`FLOAT64`、`STRING`、`BYTES`、`UUID`、`TIMESTAMP`、`DATE`、`INTERVAL`、およびそれらを基底とする[名目型](#名目型)を使える。キーは `NULL` にならない。
* 値の型 `V` には、`Nullable` 以外のすべての型を使える。キーがないことと、値が `NULL` であることを、2 つの「ない」にしないためである。
* キーまたは値の型がこの規則に合わない `Map` は作れない。その型を書いた文は、エラー（`SQL_SYNTAX`）とする（[`NULL`](#null) と同じ理由である）。
* テーブル・Stream・Queue の列（および列内の `Struct` のフィールド）には `Nullable(Map(K, V))` を使えず、要素が 0 個であることは空の `Map` で表す。式の評価やパラメータで `Map` そのものが不在になりうる場合は `Nullable(Map(K, V))` となる（[`NULL`](#null)）。
* 同じキーを 2 回持つ `Map` と、キーか値に `NULL` を持つ `Map` を作ろうとした場合は、エラー（`INVALID_VALUE`）とする。重なったキーのどちらかを、黙って残すことはしない。
* `Map` は、要素をキーの昇順に並べて持つ。並びは、キーの型の `<` で決める。書いた順と、送った順は、残らない。
* 主キー、ユニーク制約、索引には使えない。
* キーで値を引く方法は、[`Map` の参照](expressions.ja.md#map-の参照)にある。

**リテラル。** `MAP[<キー> => <値>, ...]` と書く。

* 例：`MAP['color' => 'red', 'size' => 'L']` の型は、`Map(STRING, STRING)` である。
* 空の `Map` は、列への代入など型が定まる文脈では `MAP[]` と書け、それ以外では `CAST(MAP[] AS Map(STRING, INT64))` のように型を明示する。
* すべてのキーの型と、すべての値の型は、それぞれ一致しなければならない。型が定まる文脈では、キーの式は `K` を、値の式は `V` を、期待される型とする（[定数リテラルの型](#定数リテラルの型)）。

**等しさ。** 2 つの `Map` は、キーの集合が同じで、同じキーの値がすべて等しいとき、等しい。並びはキーで決まるので、書いた順に関係しない。

### 名目型

```sql
CREATE [TENANT] TYPE [IF NOT EXISTS] <型名> AS <基底スカラー型>;
DROP TYPE [IF EXISTS] <型名>;
```

```sql
CREATE TENANT TYPE workspace_id AS UUID;
CREATE TYPE        project_id   AS UUID;
CREATE TYPE        task_id      AS UUID;
CREATE TYPE        plan_id      AS STRING;
```

* `CREATE TYPE` は、基底スカラー型と同じ値域・順序・物理表現を持ちながら、型検査の上では他の型と区別される**名目型**（nominal type）を名前空間の中に定義する。
* テーブルの主キー、[`LINK`](tables.ja.md#リンク)の構成列、`TENANT KEY`、[Stream](streams.ja.md#create-stream)・[Queue](queues.ja.md#create-queue) の列、`Array(T)`・`Struct`・`Map(K, V)` の要素、`SHARED` 共有テーブルのキー、DB 外の外部 ID まで、同じ対象を表す ID やドメイン値をすべて同じ 1 つの名目型で統一できる。
* **基底に指定できる型：** `<` で順序を比較できるスカラー 11 型（`BOOL`、`INT64`、`UINT64`、`DECIMAL(p, s)`、`FLOAT64`、`STRING`、`BYTES`、`UUID`、`TIMESTAMP`、`DATE`、`INTERVAL`）に限る。
  * 別の名目型を基底にする入れ子の定義（`CREATE TYPE b AS a`）、および `JSON`・`Nullable`・`Array`・`Struct`・`Map` を基底にする定義はできない（`INVALID_REQUEST`）。
  * 型自体に `CHECK` 制約を持たせる構文（ドメイン制約）は持たない。値の範囲や書式の制約はテーブルまたは Stream の `CHECK` 制約に書く（[やり方はひとつだけ](../principles.ja.md#やり方はひとつだけ)）。
* **型の能力：** 名目型は、基底スカラー型の能力をそのまま引き継ぐ。
  * 等値比較（`=`、`!=`、`[NOT] IN`、`IS [NOT] DISTINCT FROM`）、順序比較（`<`、`<=`、`>`、`>=`、`[NOT] BETWEEN`、`ORDER BY`、`min`、`max`）、`GROUP BY`、`DISTINCT` に使える。
  * 主キー、`UNIQUE` 制約、単一列索引（`INDEX`）、テーブル・Stream・Queue の列、`Nullable(T)`、`Array(T)`（multi-valued index を含む）、`Struct` のフィールド、`Map(K, V)` のキーと値に使える。
  * `CREATE TENANT TYPE` で定義した**テナント型**だけが `TENANT KEY` に使える（[テナント型](#テナント型)、[宣言](tenants.ja.md#宣言)）。通常の `CREATE TYPE` で定義した名目型と組み込み型は `TENANT KEY` に使えない。
  * 基底型が `INT64` または `UINT64` の名目型は `AUTO_INCREMENT` に使える（[自動採番](tables.ja.md#自動採番)）。
  * **組み込みスカラー関数の引数：** 基底スカラー型 `B` を受け取る組み込みスカラー関数の引数（`to_date`、`to_timestamp`、`parse_timestamp`、`date_trunc`、`date_part`、`add_months`、`time_bucket`、`lower`、`upper`、`trim`、`substring`、`char_length`、`byte_length`）には、`B` を基底とする名目型 `M`（テナント型を含む）の式を `CAST` なしでそのまま渡せる。関数の名前が行う操作を明示しているため、`CAST` を書かせても意図は明確にならないからである。
    * 暦の上で丸める関数とずらす関数は、入力の名目型 `M` を保つ：`date_trunc(unit, <TIMESTAMP 基底の M>, tz)`、`date_trunc(unit, <DATE 基底の M>)`、`add_months(<DATE 基底の M>, months)`、`time_bucket(width, <TIMESTAMP 基底の M> [, origin])` は `M` を返す。`time_bucket` の `origin` には `M` または `TIMESTAMP` の式を書け、別の名目型の式は `TYPE_MISMATCH` とする。
    * 型を変える関数と要素を取り出す関数（`to_date`、`to_timestamp`、`parse_timestamp`、`date_part`、`lower`、`upper`、`trim`、`substring`、`char_length`、`byte_length`）は、基底型の結果（`DATE`、`TIMESTAMP`、`INT64`、`STRING`）を返す。`lower` などが `M` を返さないのは、`STRING` 基底のテナント型の文字種と長さの制約を、結果の値が満たすとは限らないためである。
  * **日時の加減算：** `TIMESTAMP` または `DATE` を基底とする名目型 `M` と、`INTERVAL`（または `INTERVAL` を基底とする名目型）の加減算（`<M> + <INTERVAL>`、`<M> - <INTERVAL>`）は、`M` を返す。同じ名目型どうしの差 `<M> - <M>` は、基底型どうしの差と同じ型（`TIMESTAMP` 基底では `INTERVAL`、`DATE` 基底では `INT64`）を返す。異なる名目型どうしの差と、名目型と基底型の列や式の差は、`TYPE_MISMATCH` とする。
  * **その他の演算：** 上記以外の算術演算・文字列結合・パターン一致（`+`、`-`、`*`、`/`、`%`、単項の `-`、`||`、`LIKE`）、数値の関数（`abs`、`round`、`round_half_even`）、および数値の集計関数（`sum`、`avg`、`percentile`、`approx_percentile`）には、名目型を直接渡せない（`TYPE_MISMATCH`）。演算が必要な場合は `CAST(<式> AS <基底スカラー型>)` で明示的に剥がす。
* **型の区別と代入・比較の規則：**
  * 異なる名目型どうし（例：`project_id` と `task_id`、または `plan_id` と `project_id`）は別の型であり、比較・代入はエラー（`TYPE_MISMATCH`）とする（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
  * 名目型 `M` の列や式と、その基底スカラー型 `B` の列や式も別の型であり、そのままの比較・代入はエラー（`TYPE_MISMATCH`）とする。
  * 一方、文脈から期待される型が名目型 `M`（基底型 `B`）に定まっている位置（列への代入、`M` の列や式との比較・`IN`・`BETWEEN`、`CASE` / `COALESCE` / `NULLIF`、`Array(M)` 等）では、次の値を変換なしでそのまま `M` として受け付ける。
    * `B` として有効な定数リテラル（[定数リテラルの型](#定数リテラルの型)の数値・文字列・期間・容量リテラル規則、および `UUID '...'`・`TIMESTAMP '...'`・`DATE '...'`・`JSON '...'` の型付きリテラル）。
    * 名前付きパラメータ `$<名前>`（[パラメータと型推論](expressions.ja.md#パラメータと型推論)）。
    * `B` が `UUID` のときの `uuidv7()` と `uuidv4()`、`B` が `TIMESTAMP` のときの `NOW()`（`DEFAULT`、`INSERT`、`UPDATE`、`EMIT`、比較式のすべてを含む）。
* **明示的な `CAST` とオンライン型変更：**
  * 名目型 `M`（基底スカラー型 `B`）に対して直接許可する `CAST` は、`CAST(<式> AS B)`、`CAST(<B の式> AS M)`、同じ名目型への `CAST(<M の式> AS M)`、および `JSON` との相互 `CAST`（`Array`・`Struct`・`Map` の要素やフィールドに名目型を含む場合を含む。基底スカラー型 `B` の JSON 変換規則に従う）に限る。
  * 異なる名目型どうしの直接変換 `CAST(<M1 の式> AS M2)`（`M1 != M2`）、および `B` でも `JSON` でもない他の組み込み型 `T` との直接変換（`CAST(<M の式> AS T)`、`CAST(<T の式> AS M)`）は、**`B` や `T` が `STRING` であっても許可せず、エラー（`TYPE_MISMATCH`）とする**（[明示的な型変換（`CAST`）](#明示的な型変換cast)の `STRING` 変換表の例外）。別の型へ変換する場合は、`CAST(CAST(x AS B) AS STRING)` や `CAST(CAST(x AS B) AS M2)`（基底型が異なる名目型間では `CAST(CAST(CAST(x AS B1) AS B2) AS M2)`）のように基底型を経由して意図を明示する。
  * 既存の列（`TENANT KEY` の列を除く）の型を名目型 `M` とその基底スカラー型 `B` の間で切り替える `ALTER { TABLE | STREAM | QUEUE } ... ALTER COLUMN ... SET DATA TYPE` は、物理表現が同一であるため行・索引・列投影・`.seg`・DLQ の書き換えなしで即座に完了する。ただし、`STRING`（または `Nullable(STRING)`）の列を `STRING` 基底のテナント型（またはその `Nullable`）へ変える変更は文字種と長さの制約が加わるため、既存のテーブルでは `START JOB ALTER TABLE ...` によるバックグラウンドの既存行検証を要し、Stream・Queue では新規作成した空の対象に対する同じ DDL トランザクション内に限る（[変更できるもの](schema-changes.ja.md#変更できるもの)）。
* **表現と削除：**
  * Protobuf と HTTP/JSON の `Value` は、基底スカラー型のフィールドをそのまま使う。結果セットおよび `Consume` の `Column.type`（[型の Protobuf 表現](api.ja.md#型の-protobuf-表現)）と `system.columns.data_type`（テーブル・Stream・Queue 共通）は、`<名前空間>.<型名>`（例：`public.task_id`、`Nullable(public.user_id)`、`Array(public.tag_id)`）の形で名目型名を返す。これにより、クライアントや静的コード生成器は既定の名前空間に依存せず各言語の Newtype / Branded Type へ 1 対 1 に対応付けられる。
  * テーブル、Stream、または Queue の列（`Nullable`・`Array`・`Struct`・`Map` の内部を含む）、トークンの発行元（`tenant_type`。[外部の認証基盤が発行する JWT](security.ja.md#外部の認証基盤が発行する-jwt)）、またはテナントのピン留め（`PIN TENANT`。[メンバー変更とリーダー移譲](high-availability.ja.md#メンバー変更とリーダー移譲)）で使用されている名目型の `DROP TYPE` は、エラー（`DEPENDENTS_EXIST`）とする（[削除](schema-changes.ja.md#削除)）。テナント型に付与されていた権限（`GRANT ... ON TENANT TYPE`。[権限](security.ja.md#権限)）は、`DROP TYPE` と同時に自動で削除される。

#### テナント型

* `CREATE TENANT TYPE` は、テーブル、Stream、および Queue のパーティション分割軸（[`TENANT KEY`](tenants.ja.md#宣言)）に指定できる名目型（**テナント型**）を定義する。店舗（`shop.shop_id`）と顧客（`account.customer_id`）のように、1 つのインスタンスの中で複数の独立したテナント軸を型安全に共存させられる。
* **基底に指定できる型：** `STRING`、`UUID`、`INT64`、`UINT64` の 4 型に限る。それ以外の型を指定した場合はエラー（`INVALID_REQUEST`）とする。
* **不変性と上限：** 名目型がテナント型であるかどうか（[`system.types.is_tenant`](system-views.ja.md#systemtypes)）は作成時に決まり、後から通常の `TYPE` と `TENANT TYPE` の間で変更する操作は持たない。1 インスタンスあたりに定義できるテナント型の数には上限がある（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **`STRING` を基底とするテナント型の値域：** 基底型が `STRING` のテナント型は、その型のすべての値（テーブル・Stream・Queue の列、`Nullable`・`Array`・`Struct`・`Map` の要素、定数リテラル、パラメータ、`CAST`、`JSON` からの変換、およびリクエストの `tenant.id`）について、[テナント ID に使える文字と長さ](limits.ja.md#名前の規則)（ASCII の英数字と `.`、`_`、`:`、`-` のみ、1〜128 バイト）を満たすことを強制し、違反する値はエラー（`INVALID_VALUE`）とする。これにより、別テーブルやイベントの列に保存したテナント型の値を `EMIT ASYNC INTO` やリクエストの `tenant` にそのまま渡したときに文字種エラーになる不整合を構造的に防ぐ（[誤用できない構造にする](../principles.ja.md#誤用できない構造にする)）。
* テナント型も名目型の 1 種であり、`TENANT KEY` だけでなく通常列、主キー、`FOREIGN KEY`（[制約](tables.ja.md#制約)）、[`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey)、[`LINK`](tables.ja.md#リンク)、索引、`Nullable`、`Array`、`Struct`、`Map`、`SHARED` テーブルの列など、通常の `CREATE TYPE` と同じすべての位置に使える。
* **コンパイル時インライン式専用型 `Func`（Milestone 57）：** [`@<table><key>`](expressions.ja.md#候補キー参照関数tablekey) およびラムダ `{(<param>, ...) -> <expr>}` が持つ [`Func((T1, ..., Tm) -> R)`](expressions.ja.md#func-型とパイプラインとラムダ)（`m >= 1`）は、式のバインド・インライン展開中にのみ存在する内部的な式専用型であり、[`defs/sqltypes.txtpb`](../../defs/sqltypes.txtpb) の保存・ワイヤ型には含めない。SQL の `<型>` 構文にキーワードを持たず（列型・パラメータ型・`CAST` に書くと `SQL_SYNTAX`）、列・コレクション要素・結果セット・Protobuf `Value` に格納または出力することはできない。
