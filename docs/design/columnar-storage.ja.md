# 列指向ストレージ（Columnar Store）

この文書は、Append-Only テーブル（[Append-Only テーブル](tables.ja.md#append-only-テーブル)）のデータを保持する Columnar Store を定める。各 Data Shard の State Machine が、KV Store と Stream Store に並ぶ 3 つ目の投影先としてこれを使う（[責務と、その境界](architecture.ja.md#責務とその境界)）。

節ごとに、規範か参考かを示す。

| 節 | 位置づけ |
| --- | --- |
| [前提](#前提) | 規範 |
| [パーティションとファイル構造](#パーティションとファイル構造) | 参考 |
| [列圧縮と ZoneMap](#列圧縮と-zonemap) | 参考 |
| [書き込み・スナップショット・併合](#書き込みスナップショット併合) | 規範 |
| [TTL 削除と範囲の削除](#ttl-削除と範囲の削除) | 規範 |
| [チェックサムと失敗の扱い](#チェックサムと失敗の扱い) | 規範 |
| [OLTP キャッシュとの隔離](#oltp-キャッシュとの隔離) | 規範 |
| [上限と監視指標](#上限と監視指標) | 規範 |

## 前提

位置づけ：規範

* 永続性は Journal（シャードの Raft ログ＋ノード共有 CommitLog）が担う。Columnar Store は独自の WAL を持たない。
* 書き込むのは、そのシャードの State Machine の 1 つの goroutine だけである。読み取りは、複数の goroutine（およびフォロワー／Read-only Learner の `Query`）が同時に行う。
* シャードの永続状態の唯一の根は、KV Store のマニフェストである（[責務と、その境界](architecture.ja.md#責務とその境界)）。Columnar Store の有効なパートファイル一覧（`columnar_part`）、フラッシュ済み位置（`columnar_flushed_lsn`）、および論理削除（`columnar_tombstone`）は KV Store の状態として持ち、KV Store フラッシュの前に新規 `.cpart` を `fsync` する。Journal へ通知するチェックポイント位置は `checkpoint_lsn = min(kv_flushed_lsn, columnar_flushed_lsn)` とし、KV Store が単独で自動フラッシュしても未フラッシュの Active MemPart に対応する WAL が削除されないようにする。
* すべてのファイル入出力は `VFS` を通る。ファイルをメモリに写像（`mmap`）しない。
* 同じ入力列と時刻から生成される `.cpart` ファイルのバイト列と SHA-256 ファイル名は決定論的に一致する（[不変条件](architecture.ja.md#不変条件)の CL-3）。

## パーティションとファイル構造

位置づけ：参考

* **時間パーティション：** `TIME INDEX` の値を UTC の暦日（1 日単位）で自動分割する。利用者にパーティション管理をさせない。
* **パートファイル（`.cpart`）：** 1 つの `.cpart` は「1 シャード × 1 テーブル × 1 時間パーティション」に属する不変ファイルであり、中身全体の SHA-256 ハッシュをファイル名にする。
* **物理ソート順：** `.cpart` の内部の行は、`(tenant_id, time_index, _seq)` の昇順で整列させる（`TENANT KEY` のないテーブルは `(time_index, _seq)` の昇順。`_seq` の採番は [書き込み・スナップショット・併合](#書き込みスナップショット併合) にある）。
* **ファイル構成：**
  1. **ヘッダ：** フォーマット版、テーブル ID、パーティション日、スキーマ列 ID 一覧、総行数、Row Group 目次オフセット。
  2. **Row Group（8,192 行単位）：** 列ごとに連続した圧縮チャンク（`ColumnChunk`）を格納する。各列チャンクは独立した CRC32C チェックサムを持つ。
  3. **Row Group メタデータ（ZoneMap と等価スキップフィルタ）：** 各 Row Group について `tenant_id` の `[min, max]`、`time_index` の `[min, max]`、全比較可能列の `[min, max, null_count]`、各列チャンクのファイル内オフセット・圧縮後サイズ、および `INDEX (<列>)` が宣言された列の等価スキップフィルタ（固定パラメータの **Binary Fuse Filter**。ハッシュ関数・シード試行順・ビット幅はフォーマット版で固定し CL-3 を維持する）を保持する。
  4. **フッタ：** メタデータオフセットと全体チェックサム。

## 列圧縮と ZoneMap

位置づけ：参考

列指向の圧縮率とベクトル化スキャンの速さを両立するため、型グループごとに決定論的なエンコーディングと zstd（固定レベル）を適用する。

| 型グループ | エンコーディング |
| --- | --- |
| `TIMESTAMP` | Delta エンコーディング（`time_index` は昇順）＋ zstd |
| `INT64`、`UINT64`、`DATE`、`INTERVAL` | Delta または固定長配列 ＋ zstd |
| `FLOAT64` | **ALP**（Adaptive Lossless Floating-Point Compression：決定論的な 10 進スケール整数化＋Frame-of-Reference＋ビットパック＋例外配列。`NaN`・`±Inf`・`-0.0`・非正規化数を含めビット単位で完全可逆） |
| `DECIMAL(p, s)`、`UUID`、`BOOL` | 固定長配列（`BOOL` はビットパック）＋ zstd |
| `STRING` | Row Group 内辞書圧縮（ユニーク率 50% 未満のとき辞書 ID 配列、それ以外は長さ＋連結バイト列）＋ zstd |
| `JSON`、`BYTES`、`Array`、`Struct`、`Map` | 決定論的シリアライズ ＋ zstd |
| `Nullable` 列 | 有効性ビットマップ（Validity Bitmap）を別チャンクで保持 |

* **プルーニング：** `Query` が `tenant_id`、`time_index`、または比較可能列に対する条件を持つ場合、まずパーティション日と `.cpart` の時間範囲で不要なファイルを除外し、次に Row Group の ZoneMap および索引付き列の等価スキップフィルタ（`=`、`IN`）で一致しない Row Group をスキップし、最後に SQL が参照する列の `ColumnChunk` だけを読み込む。
* **`TIME INDEX` の走査と早期打ち切り：** `ORDER BY <time_index> DESC LIMIT N` のように件数を絞る読み取りや、`ORDER BY <time_index>` の[ページング](api.ja.md#ページング)では、時間パーティションと `.cpart` の Row Group を正順または逆順に `(time_index, _seq)` で走査し、必要な件数（または 1 ページの走査上限）に達した時点で残りのパートを読まずに終了する。
* **列バッチ実行：** Append-Only テーブルの単体スキャンおよび `WHERE`・`GROUP BY`・集計関数は、行ごとの `Value` 構造体に展開せず、Row Group から復号した型付き列バッチ（例：2,048 行単位）のままフィルタとハッシュ集計を行う。

## 書き込み・スナップショット・併合

位置づけ：規範

* **内部連番（`_seq`）と Active MemPart：** シャードのリーダー（Adjudicator、段階 2）は、追記を確定するときに `(table_id, tenant_id)` ごと（`TENANT KEY` のないテーブルは `table_id` ごと）に 1 から 1 ずつ増える内部連番 `_seq`（`UINT64`）を割り当て、各行の `_seq` と更新後のカウンタ値（KV Store の `columnar_seq` キー）を確定エントリに入れる（[責務と、その境界](architecture.ja.md#責務とその境界)）。カウンタはチェックポイント・再起動・シャード分割・`PIN TENANT` / `UNPIN TENANT` をまたいで保たれる。State Machine が `append_rows` エントリを受け取ると、メモリ上の `(table_id, partition_day)` 別バッファ（Active MemPart）へ `_seq` 付きで追記する。`_seq` は SQL の列としては公開せず、[ページング](api.ja.md#ページング)で同一 `time_index` の行の全順序を定める一意なキーとして使う（[外から説明でき、内部を漏らさない](../principles.ja.md#外から説明でき内部を漏らさない)）。
* **フラッシュ：** シャード内で MemPart に適用したデータ量がシャード単位の決定論的な閾値に達するか、シャードのチェックポイントが起きると、MemPart を凍結し `(tenant_id, time_index, _seq)` 順に並べて `.cpart` へ書き出して `fsync` する。
  * フラッシュ境界はシャードの適用履歴だけで決まる決定論的条件に限る（CL-3）。ノード全体で共有する Columnar MemPart 合計メモリ上限（64 MiB）はフラッシュ境界には使わず、上限到達時の書き込み待機（バックプレッシャ）にのみ使う（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **スナップショット（CL-2）：** ある `LSN` のスナップショットは、その時点で有効な `.cpart` の集合と、MemPart の適用済み位置を保持する。`.cpart` は不変なので、スナップショット保持中にバックグラウンド併合や書き直しが走っても読み取り結果は変わらない。
* **バックグラウンド併合（Merge Step）：** 同一 `(table_id, partition_day)` に小さな `.cpart` が溜まった場合、KV Store のストレージエンジンと同じ決定論的ステップ＋ペース制御（`background_speed`）で目標サイズ（64 MiB）の `.cpart` へマージソートする。
  * 1 テナントのデータが十分大きい場合はテナント境界で `.cpart` を分割し、大口テナントの `PURGE TENANT` を書き直しなしで完結させる。
* **索引の追加と削除：** 既存の Append-Only テーブルにオンラインで `ALTER TABLE ... ADD INDEX (<列>) IN BACKGROUND` が追加された場合、以後にフラッシュ・併合する `.cpart` には等価スキップフィルタを書き込み、既存の `.cpart` にはバックグラウンドジョブでスキップフィルタを付与して差し替える。`ALTER TABLE ... DROP INDEX (<列>)`（または `DROP COLUMN`）時は即座にスキップフィルタの参照を止め、不要なフィルタ領域は以後の併合・書き直しで回収する。
* **起動時の整合：** 起動時は KV Store のマニフェストが指さない `.cpart` を孤児ファイルとして削除し、指している `.cpart` が存在しない場合はデータの破損としてプロセスを止める。

## TTL 削除と範囲の削除

位置づけ：規範

* **TTL による期限切れ削除：** `TTL` を宣言したテーブルで、時間パーティション全体の最大 `time_index` が期限を過ぎた（`max_ts + ttl_duration < leader_time`）場合、シャードのリーダーが確定エントリ（`expire_columnar_parts`）を Journal へ渡す。State Machine がそれを適用して該当 `.cpart` を有効一覧から外し、参照するスナップショットがなくなった時点で $O(1)$ にファイルを削除する。
  * 理由：TTL 削除をリーダーの確定エントリにすることで、シャード内の全レプリカと復元後の状態で削除時点が完全に一致する（OP-2、OP-3）。
* **`TRUNCATE` / `PURGE TENANT` / `DROP TABLE` / `DROP COLUMN`：**
  * コミット時点で対象テーブルまたは `(table_id, tenant_id)` の Tombstone（コミット `LSN` 付き）を KV Store（`columnar_tombstone`）に記録し、それ以前の `LSN` の行を以後のスナップショットから即座に除外する（TN-2）。`TTL` 期限切れと `TRUNCATE TABLE` は `columnar_seq` カウンタを戻さない。`PURGE TENANT` は対象テナントの `columnar_seq` キーも削除し、`DROP TABLE` は `ABSENT` 到達時にそのテーブルの `columnar_seq` と `columnar_tombstone` の範囲も削除する（[領域の回収](schema-changes.ja.md#領域の回収)）。
  * 対象データしか含まない `.cpart`（`DROP TABLE`、`TRUNCATE TABLE`、単一テナント専用 `.cpart` に対する `PURGE TENANT`）は、参照スナップショットが閉じしだい書き直しなしで削除する。
  * 残るデータと混在する `.cpart`（複数テナントを含む `.cpart` に対する `PURGE TENANT` や `DROP COLUMN`）は、バックグラウンドの Rewrite Step で消したデータを除いた新しい `.cpart` を生成して差し替える。対象の古い `.cpart` がすべて削除または差し替えられた時点で、不要になった `columnar_tombstone` も削除する。
  * どちらの場合も、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)（データディレクトリ 24 時間）以内に元のバイト列をディスクから完全に消去する（CL-4）。

## チェックサムと失敗の扱い

位置づけ：規範

* すべての `.cpart` のヘッダ、フッタ、各 `ColumnChunk` は CRC32C チェックサムを持つ。読み取り時に不一致または切り詰めを検知した場合は、誤った結果を返さず `data_corrupted` としてプロセスを止める（[プロセスを止める場合](errors-and-logs.ja.md#プロセスを止める場合)）。
* `.cpart` の書き込みまたは `fsync` が失敗した（または 60 秒以内に返らない）場合は、再試行せずにプロセスを止める（[ディスクの空きと書き込みの失敗](operations.ja.md#ディスクの空きと書き込みの失敗)）。

## OLTP キャッシュとの隔離

位置づけ：規範

* Columnar Store の読み取りバッファと列チャンクキャッシュは、KV Store のブロックキャッシュとは独立した有界領域に分離する。
* 大きな `.cpart` のスキャンが OLTP テーブルのホットブロックを追い出して応答時間を悪化させない構造を保つ。

## 上限と監視指標

位置づけ：規範

* 上限は [大きさと時間の上限](limits.ja.md#大きさと時間の上限) に定める（1 行 1 MiB、MemPart 合計 64 MiB、1 パーティションの未併合パート数 32/64、1 回の `INSERT` で同時に開く時間パーティション数 64）。
* 監視指標は [監視指標](operations.ja.md#監視指標) の Columnar Store 向け指標（`osmia_columnar_*`）で公開し、テーブルごとの行数・サイズ・`TTL` は [`system.tables`](system-views.ja.md#systemtables) で確認できる。内部の `.cpart` ファイル名はシステムビューに公開しない（[外から説明でき、内部を漏らさない](../principles.ja.md#外から説明でき内部を漏らさない)）。
