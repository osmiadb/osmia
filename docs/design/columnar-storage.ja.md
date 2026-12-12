# 列指向ストレージ（Columnar Store）

この文書は、Trail（[`CREATE TRAIL`](trails.ja.md#create-trail)）のデータを保持する Columnar Store を定める。各データシャード（Global Shard および各 Tenant Shard）の State Machine が、KV Store と Stream Store に並ぶ 3 つ目の投影先としてこれを使う（[責務と、その境界](architecture.ja.md#責務とその境界)）。

節ごとに、規範か参考かを示す。

| 節 | 位置づけ |
| --- | --- |
| [前提](#前提) | 規範 |
| [パーティションとファイル構造](#パーティションとファイル構造) | 参考 |
| [列圧縮と ZoneMap](#列圧縮と-zonemap) | 参考 |
| [書き込み・スナップショット・併合](#書き込みスナップショット併合) | 規範 |
| [保持期限と範囲の削除](#保持期限と範囲の削除) | 規範 |
| [チェックサムと失敗の扱い](#チェックサムと失敗の扱い) | 規範 |
| [OLTP キャッシュとの隔離](#oltp-キャッシュとの隔離) | 規範 |
| [上限と監視指標](#上限と監視指標) | 規範 |

## 前提

位置づけ：規範

* 永続性は Journal（シャードの Raft ログ＋ノード共有 CommitLog）が担う。Columnar Store は独自の WAL を持たない。
* 書き込むのは、そのシャードの State Machine の 1 つの goroutine だけである。読み取りは、複数の goroutine（およびフォロワー／Read-only Learner の `Query`）が同時に行う。
* シャードの永続状態の唯一の根は、KV Store のマニフェストである（[責務と、その境界](architecture.ja.md#責務とその境界)）。Columnar Store の有効なパートファイル一覧（`columnar_part`）および論理削除（`columnar_tombstone`）は KV Store の状態として持ち、KV Store のマニフェストを更新するすべてのフラッシュの前に、非空の Active MemPart（最大でも `< 4 MiB`）を同じ `LSN` で `.cpart` に書き出して `fsync` する。これにより、どのチェックポイントも全 Store 共通の単一 `LSN`（`checkpoint_lsn = kv_flushed_lsn`）の写しになる。
* すべてのファイル入出力は `VFS` を通る。ファイルをメモリに写像（`mmap`）しない。
* 同じ入力列と時刻から生成される `.cpart` ファイルのバイト列と SHA-256 ファイル名は決定論的に一致する（[不変条件](architecture.ja.md#不変条件)の CL-3）。

## パーティションとファイル構造

位置づけ：参考

* **時間パーティションと多日統合：** 書き込みバッファ（Active MemPart）と初回フラッシュは `TIME KEY` の UTC 暦日（1 日単位）で自動分割し、過去の完了済み日次パートはバックグラウンド併合で連続する複数日の `[min_day, max_day]` を持つ不変パートへ階層的に統合する。利用者にパーティション管理をさせない。
* **パートファイル（`.cpart`）：** 1 つの `.cpart` は「1 シャード × 1 Trail × 連続日区間 `[min_day, max_day]`」に属する不変ファイルであり、中身全体の SHA-256 ハッシュをファイル名にする。
* **物理ソート順：** `.cpart` の内部の行は、`(tenant_id, time_key, _seq)` の昇順で整列させる（`TENANT KEY` のない非テナント Trail は `(time_key, _seq)` の昇順。`_seq` と行ごとの確定位置 `_lsn` は [書き込み・スナップショット・併合](#書き込みスナップショット併合) にある）。
* **ファイル構成：**
  1. **ヘッダ：** フォーマット版、オブジェクト ID（`trail_id`）、日区間 `[min_day, max_day]`、スキーマ列 ID 一覧、総行数、Row Group 目次オフセット、パート索引オフセット。
  2. **Row Group（8,192 行単位）：** ユーザー列および内部列（`_seq`、`_lsn`）ごとに連続した圧縮チャンク（`ColumnChunk`）を格納する。各列チャンクは独立した CRC32C チェックサムを持つ。
  3. **Row Group メタデータ（ZoneMap）：** 各 Row Group について `tenant_id` の `[min, max]`、`time_key` の `[min, max]`、`_lsn` の `[lsn_min, lsn_max]`、全比較可能列の `[min, max, null_count]`（可変長列の `min`・`max` はそれぞれ最大 64 バイトの保守的境界に切り詰める）、および各列チャンクのファイル内オフセット・圧縮後サイズを保持する。
  4. **パート索引（転置ビットマップ索引・事象日 Dedup 索引・被験者フィルタ）：**
     * `INDEX (<列>)` が宣言された各列について、パート内のソート済みユニーク値辞書と、各値（および `Array(T)` の各要素値）が出現する**パート内行オフセット（`0 .. total_rows - 1`）**の圧縮 **Roaring Bitmap**（単発出現値はオフセット配列へ自動退避）および `NULL` ビットマップを保持する。このパート内行オフセットは単一 `.cpart` 内の位置番号であり、併合や書き直しのたびに `0` から振り直される（テーブルの KV ビットマップ索引が使う永続 `row_id` や、同一 `time_key` の順序を決める永続連番 `_seq` とは別である）。
     * `DEDUP KEY` が宣言された Trail では、`(tenant_id, utc_day(time_key), dedup_cols...)` の固定パラメータ **Binary Fuse Filter** とパート内辞書索引を保持する。
     * `SUBJECT KEY` が宣言された Trail では、パート内に含まれる `(tenant_id, subject_val)` の固定パラメータ **Binary Fuse Filter** を保持する（ハッシュ関数・シード試行順・ビット幅はすべてフォーマット版で固定し CL-3 を維持する）。
  5. **フッタ：** メタデータオフセットと全体チェックサム。

## 列圧縮と ZoneMap

位置づけ：参考

列指向の圧縮率とベクトル化スキャンの速さを両立するため、型グループごとに決定論的なエンコーディングと zstd（固定レベル）を適用する。

| 型グループ | エンコーディング |
| --- | --- |
| `TIMESTAMP` | Delta エンコーディング（`time_key` は昇順）＋ zstd |
| `INT64`、`UINT64`、`DATE`、`INTERVAL` | Delta または固定長配列 ＋ zstd |
| `FLOAT64` | **ALP**（Adaptive Lossless Floating-Point Compression：決定論的な 10 進スケール整数化＋Frame-of-Reference＋ビットパック＋例外配列。`NaN`・`±Inf`・`-0.0`・非正規化数を含めビット単位で完全可逆） |
| `DECIMAL(p, s)`、`UUID`、`BOOL` | 固定長配列（`BOOL` はビットパック）＋ zstd |
| `STRING` | Row Group 内辞書圧縮（ユニーク率 50% 未満のとき辞書 ID 配列、それ以外は長さ＋連結バイト列）＋ zstd |
| `JSON`、`BYTES`、`Array`、`Struct`、`Map` | 決定論的シリアライズ ＋ zstd |
| `Nullable` 列 | 有効性ビットマップ（Validity Bitmap）を別チャンクで保持 |

* **プルーニングと遅延実体化（Late Materialization）：** `Query` が `tenant_id`、`time_key`、または列条件を持つ場合、まず `.cpart` の `[min_ts, max_ts]`（およびそのパートの `PartInfo.expired_before_ts`）で不要なファイルを除外し、次にパート内転置 Roaring Bitmap 索引の集合演算（`AND`・`OR`・`NOT`）と Row Group の ZoneMap で生存行ビットマップを確定させ、生存行が 1 行以上存在する Row Group についてのみ SQL が参照する列の `ColumnChunk` だけを読み込んで該当オフセットを抽出する。
* **`TIME KEY` の走査と早期打ち切り：** `ORDER BY <time_key> DESC LIMIT N` のように件数を絞る読み取りや、`ORDER BY <time_key>` の[ページング](api.ja.md#ページング)では、時間パーティションと `.cpart` の Row Group を正順または逆順に `(time_key, _seq)` で走査し、必要な件数（または 1 ページの走査上限）に達した時点で残りのパートを読まずに終了する。
* **列バッチ実行：** Trail の単体スキャンおよび `WHERE`・`GROUP BY`・集計関数は、行ごとの `Value` 構造体に展開せず、Row Group から復号した型付き列バッチ（例：2,048 行単位）のままフィルタとハッシュ集計を行う。

## 書き込み・スナップショット・併合

位置づけ：規範

* **内部連番（`_seq`）・行単位確定位置（`_lsn`）・事象日重複排除と Active MemPart：**
  * シャードのリーダー（Adjudicator、段階 2）は、追記を確定するときに `(trail_id, tenant_id)` ごと（`TENANT KEY` のない非テナント Trail は `trail_id` ごと）に 1 から 1 ずつ増えるコミット順の内部連番 `_seq`（`UINT64`）を割り当て、各行の `_seq` と更新後のカウンタ値（KV Store の `columnar_seq` キー）を確定エントリに入れる（[責務と、その境界](architecture.ja.md#責務とその境界)）。カウンタはチェックポイント・再起動・シャード分割・`PIN TENANT` / `UNPIN TENANT` をまたいで保たれる。
  * State Machine が `append_rows` エントリを受け取ると、メモリ上の `(trail_id, partition_day)` 別バッファ（Active MemPart）へ `_seq` およびその確定エントリの単調論理 `LSN`（`UNPIN TENANT` 等の合流時は $\max(\text{dest\_lsn}, \text{source\_cut\_lsn}) + 1$ へ引き上げた単調 `UINT64` 値）である **`_lsn`（`UINT64`）** 付きで追記する。すべての `.cpart` は各行の `_lsn` を保持し、KV Store 上のパート一覧（`columnar_part`）の各エントリ（`PartInfo`）は `[min_ts, max_ts]`、`[lsn_min, lsn_max]`、そのパート固有の論理期限下限 `expired_before_ts`、および適用済み Tombstone の上限位置 `horizon_lsn` を保持する。`_seq` と `_lsn` は SQL の列としては公開せず、`_seq` は主キーを持たない Trail において Stream の `_seq` と同様に同一 `time_key` のコミット順全順序と[ページング](api.ja.md#ページング)の一意タイブレークキーとして、`_lsn` は Tombstone（`TRUNCATE TRAIL`・`PURGE TENANT`・`PURGE SUBJECT`）との前後判定に使う（[外から説明でき、内部を漏らさない](../principles.ja.md#外から説明でき内部を漏らさない)）。なお、同一トランザクション内で `INSERT` の後に `PURGE SUBJECT`、さらに後続の `INSERT` を実行した場合は、トランザクションの書き込みバッファ段階で先行する該当被験者の未コミット行（およびその重複排除効果）を除去してからエントリを作る。
  * `DEDUP KEY` を宣言した Trail への追記では、対象 `utc_day(time_key)` の Active MemPart のハッシュ索引と、その UTC 日に重なる有効 `.cpart` の事象日 Dedup 索引（Tombstone または各パートの `expired_before_ts` で消去済みの行は除く）だけを照合して重複を判定し、KV Store には重複排除用のキーを書かない。
* **フラッシュ：** シャード内で MemPart に適用したデータ量がシャード単位の決定論的な閾値（`4 MiB`）に達するか、KV Store のフラッシュ（チェックポイントを含む）が起きると、非空の MemPart を凍結し `(tenant_id, time_key, _seq)` 順に並べて同じ `LSN` で `.cpart` へ書き出して `fsync` する。
  * フラッシュ境界はシャードの適用履歴だけで決まる決定論的条件に限る（CL-3）。ノード全体で共有する Columnar MemPart 合計メモリ上限はフラッシュ境界には使わず、上限到達時の書き込み待機（バックプレッシャ）にのみ使う（[大きさと時間の上限](limits.ja.md#大きさと時間の上限)）。
* **スナップショット（CL-2）：** ある `LSN` のスナップショットは、その時点で有効な `.cpart` の集合（各パートの `expired_before_ts` を含む）、有効な Tombstone の集合、および MemPart の適用済み位置を保持する。`.cpart` は不変なので、スナップショット保持中にバックグラウンド併合や書き直しが走っても読み取り結果は変わらない。
* **バックグラウンド併合（Merge Step と多日階層統合）：** 同一 `(trail_id, partition_day)` に小さな `.cpart` が溜まった場合、および過去の完了済み UTC 日の小さな `.cpart` が連続して並んでいる場合、KV Store のストレージエンジンと同じ決定論的ステップ＋ペース制御（`background_speed`）で `(tenant_id, time_key, _seq)` 順を保ったまま目標サイズ（64 MiB）の `.cpart` へマージソートする。
  * 多日併合した 1 つの `.cpart` が抱える時間幅 `(max_ts - min_ts)` は、`max_age` を設定した Trail（`max_age IS NOT NULL`）では `min(7 days, max(1 day, max_age / 8))`、`max_age` が `NULL`（無期限）の Trail では `30 days` を上限とする（長期保存時のオープンファイル数を抑えつつ、保持期限境界でのトリミング書き直し量を 1 パート以下に抑えるため）。
  * 1 テナントのデータが十分大きい場合（`16 MiB` 以上）はテナント境界で `.cpart` を分割し、大口テナントの `PURGE TENANT` を書き直しなしで完結させる。
* **索引の追加と削除：** 既存の Trail にオンラインで `START JOB ALTER TRAIL ... ADD INDEX (<列>)` が追加された場合、以後にフラッシュ・併合する `.cpart` にはパート内転置 Roaring Bitmap 索引を書き込み、既存の `.cpart` にはバックグラウンドジョブで転置ビットマップ索引を付与して差し替える。`ALTER TRAIL ... DROP INDEX (<列>)`（または `DROP COLUMN`）時は即座に索引の参照を止め、不要な索引領域は以後の併合・書き直しで回収する。
* **起動時の整合：** 起動時は KV Store のマニフェストが指さない `.cpart` を孤児ファイルとして削除し、指している `.cpart` が存在しない場合はデータの破損としてプロセスを止める。

## 保持期限と範囲の削除

位置づけ：規範

* **`max_age` による保持期限切れ削除と多日境界トリミング：**
  * `max_age` を設定した Trail（`max_age IS NOT NULL`）では、各 UTC 暦日 $D$ は**その日の終端 $D_{\text{end}}$（`23:59:59.999999Z`）が保持期間を過ぎた時点**（`D_end + max_age < leader_time`）で期限切れとなる。`.cpart` 全体の最大 `time_key` が属する UTC 暦日の終端が保持期間を過ぎた場合、シャードのリーダーが確定エントリ（`expire_columnar_parts`）を Journal へ渡し、State Machine が該当 `.cpart` を有効一覧から外して参照スナップショットがなくなった時点で $O(1)$ にファイルを削除する。
  * 多日併合済みの `.cpart` で先頭側の UTC 暦日の終端が保持期間を過ぎ、末尾側の UTC 暦日がまだ保持期間内にある場合、リーダーの確定エントリで**その `.cpart` 自身の `PartInfo.expired_before_ts`**（期限切れとなった最後の UTC 暦日の次の瞬間 `00:00:00Z`）を更新して以後のスナップショットから即座に除外し（Trail 全体のスカラーではないため、その後に `SET (max_age = NULL)` へ変更して過去日の行をバックフィルしても新規パートの行が隠されることはない）、バックグラウンドの Rewrite Step が 24 時間以内に期限切れ先頭日を除いた新しい `.cpart` を生成して差し替える。
  * 理由：保持期限による削除と論理期限下限の更新をリーダーの確定エントリにすることで、シャード内の全レプリカと復元後の状態で削除時点が完全に一致する（OP-2、OP-3）。
* **`TRUNCATE TRAIL` / `PURGE TENANT` / `DROP TRAIL`：**
  * コミット時点で対象 Trail または `(trail_id, tenant_id)` の Tombstone（コミット `LSN` 付き）を KV Store（`columnar_tombstone`）に記録し、`_lsn < commit_lsn` の行を以後のスナップショットから即座に除外する（TN-2）。`max_age` 期限切れと `TRUNCATE TRAIL` は `columnar_seq` カウンタを戻さない。`PURGE TENANT` は対象テナントの `columnar_seq` キーおよび未回収の `columnar_subject_tombstone` 範囲も削除し、`DROP TRAIL` は `ABSENT` 到達時にその Trail の `columnar_seq`、`columnar_tombstone`、および `columnar_subject_tombstone` の範囲も削除する（`DROP COLUMN` は削除した列チャンクを読み取りから即座に無視し、以後の併合・書き直しで回収する。[領域の回収](schema-changes.ja.md#領域の回収)）。
  * 対象データしか含まない `.cpart`（`DROP TRAIL`、`TRUNCATE TRAIL`、単一テナント専用 `.cpart` に対する `PURGE TENANT`）は、参照スナップショットが閉じしだい書き直しなしで削除する。
  * 残るデータと混在する `.cpart`（複数テナントを含む `.cpart` に対する `PURGE TENANT`）は、バックグラウンドの Rewrite Step で消したデータを除いた新しい `.cpart` を生成して差し替える。対象の古い `.cpart` がすべて削除または差し替えられた時点で、不要になった `columnar_tombstone` を範囲削除する。
* **`PURGE SUBJECT`（時間窓バッチ Rewrite とエポック範囲削除）：**
  * `PURGE SUBJECT` がコミットされると、KV Store のエポックプレフィックス付きキー `columnar_subject_tombstone`（`(<epoch_hour>, <trail_id>, <bucket_id>, <tenant_id>, <subject_val>, <commit_lsn>)`。`<epoch_hour>` はリーダー確定時刻の 1 時間切り捨て値、非テナント Trail では `<bucket_id>` と `<tenant_id>` なし）に記録する。
  * スナップショット時点で対象 `(trail_id, tenant_id)` に未回収の Subject Tombstone がある場合、`lsn_min < max_tomb_lsn` かつパートの被験者 Binary Fuse Filter に一致しうる `.cpart`（および MemPart）の走査では、クエリが `SUBJECT KEY` 列を明示参照していなくても内部で `SUBJECT KEY` 列と `_lsn` 列を復号し、`_lsn < commit_lsn` の該当行を除外する。
  * **Coalesced Batch Rewrite：** 連続する `PURGE SUBJECT` ごとに全 `.cpart` を毎回書き直す増幅を防ぐため、Rewrite Step は作成から `6 時間` が経過した `<epoch_hour>`（またはシャードの未回収 Subject Tombstone が上限の半分に達した時点）を単位として、被験者 Binary Fuse Filter に一致する未適用 `.cpart` だけを対象にその時点までの全 Tombstone を **1 パスでまとめて適用** し、`horizon_lsn` を進めた新しい `.cpart` に差し替える（`DISK_FULL` の間は拡大併合である Merge Step や索引追加 Rewrite は一時停止するが、`PURGE TENANT`・`PURGE SUBJECT`・多日先頭日 `max_age` トリミングの物理消去期限を守る Rewrite Step は予約作業領域を使って継続し、経過 20 時間で緊急優先度に昇格させる）。
  * ある `<epoch_hour>` 内の最大 `commit_lsn` より小さい `horizon_lsn` を持つ対象 `.cpart` がシャード内からなくなった時点で、単一キー削除ではなく **`columnar_subject_tombstone` の `<epoch_hour>` プレフィックス全体を `<epoch_hour>` の起点時刻を引き継いだ KV Store の範囲削除（`DeleteRange`）で一括消去** する。これにより、`.cpart` だけでなく KV Store の下位レベルにも被験者識別子のバイト列が 24 時間を超えて残らないことを保証する（SE-8、CL-4）。
* いずれの削除・消去（`DROP COLUMN` を除く）でも、[消したデータが残る時間](operations.ja.md#消したデータが残る時間)（データディレクトリ 24 時間）以内に元のバイト列をディスクから完全に消去する（CL-4）。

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

* 上限は [大きさと時間の上限](limits.ja.md#大きさと時間の上限) に定める（1 行 1 MiB、ノードの MemPart 合計メモリ、1 パーティションの未併合パート数 32/64、1 回の `INSERT` で同時に開く時間パーティション数 64）。
* 監視指標は [監視指標](operations.ja.md#監視指標) の Trail 論理指標（`osmia_trail_rows`、`osmia_trail_size_bytes`）およびノード別の Columnar Store 物理指標（ラベルなしのノード全体 `.cpart` 合計サイズ `osmia_columnar_size_bytes` を含む `osmia_columnar_*`）で公開し、Trail ごとの `max_age` 定義は [`system.trails`](system-views.ja.md#systemtrails) で、行数とサイズは [`system.trail_stats`](system-views.ja.md#systemtrail_stats)（テナント別は [`system.trail_tenants`](system-views.ja.md#systemtrail_tenants)）で確認できる。内部の `.cpart` ファイル名はシステムビューに公開しない（[外から説明でき、内部を漏らさない](../principles.ja.md#外から説明でき内部を漏らさない)）。
