# コントリビュート

[English](CONTRIBUTING.md) | 日本語

このファイルは、GitHub Milestone と issue の規則を定める。仕様とコードの規則は、[AGENTS.md](AGENTS.md) にある。

このファイルでは、「Milestone」は[ロードマップ](docs/roadmap.ja.md)の Milestone を指す。「GitHub Milestone」は、GitHub の機能を指す。

## 手元での build と検査

この節は、[README.ja.md](README.ja.md#コントリビュート) のコード貢献の方針を変えない。

前提条件は次のとおりである。

* [`go.mod`](go.mod) の `toolchain` 行に一致するバージョンの Go。
* 固定されたリンターの導入とリポジトリのタスク実行に使う [`mise`](https://mise.jdx.dev/)。
* `-race` 付きでテストを実行するときに使う C コンパイラ。

```sh
git clone https://github.com/osmiadb/osmia.git
cd osmia
mise trust
mise install
go build ./cmd/osmia
mise run gate
mise run test -- -tags osmiatest ./internal/cli
```

適合テストを実行するには、`mise run test -- -tags osmiatest -count=1 -timeout 20m ./test/conformance` を実行する。pull request で実行する検査の全体は、[`.github/workflows/ci.yml`](.github/workflows/ci.yml) を参照する。

## GitHub Milestone

### 役割

* GitHub Milestone は、issue と pull request を分けるためだけに使う。
* それぞれの Milestone の範囲、順番、完了の条件は、ロードマップが定める。GitHub Milestone には、これらを書かない。
* Milestone が完了したかは、ロードマップの完了の条件と `main` の CI が決める。GitHub Milestone の進捗のバーは、これを決めない。

### 作り方

* Milestone 1 つにつき、GitHub Milestone を 1 つ作る。
* GitHub Milestone は、その Milestone を始めるときに作る。密接につながる連続した Milestone 群のロードマップの範囲と仕様がすでに固まっており、1 つの設計で Milestone をまたぐ手戻りを防げるときは、それらの GitHub Milestone をまとめて作ってもよい。ロードマップの範囲や仕様が固まっていない後の Milestone の GitHub Milestone は、作らない。
* 名前は `Milestone <n>: <name>` とする。`<name>` は、ロードマップの名前の英訳である。
* 説明には、ロードマップのその Milestone の節へのリンクだけを置く。
* 期日は付けない。

### 閉じ方

* GitHub Milestone は、その Milestone の完了の条件がすべて成り立ち、`main` の CI が通った後に閉じる。
* 開いた issue があるあいだは、閉じない。開いた issue は、それぞれ片付けるか、後に回す issue にする。
* 閉じた GitHub Milestone は、開き直さない。閉じた Milestone の完了の条件が通らなくなったら、後退の issue を作る。

## Issue

issue には、7 つの種類がある。種類ごとに、ラベルが 1 つある。

| 種類 | 使い道 | GitHub Milestone | ラベル |
| --- | --- | --- | --- |
| タスクの issue | Milestone で計画した作業 | その Milestone | `task` |
| 仕様の issue | 仕様の矛盾、または抜け | 今の Milestone | `spec` |
| バグの issue | 仕様と食い違うコード | 今の Milestone | `bug` |
| 後退の issue | 前の Milestone の完了の条件が通らなくなった | その条件の Milestone | `regression` |
| 提案の issue | 仕様、コード、規則、ツールの変更の提案 | なし | `proposal` |
| 後に回す issue | まだ計画していない後の Milestone の範囲の作業 | なし | `deferred` |
| 議論の issue | 設計についての質問やフィードバック | なし | `discussion` |

仕様の issue、バグの issue、後退の issue を、問題の issue と呼ぶ。問題の issue は、作業中に見つけた問題である。

### すべての issue

* それぞれの issue は、誰でも確かめられる 1 つの事実で閉じる。その事実を、issue に 1 文で書く。この文を、閉じる条件とする。議論の issue だけは例外である。
* 仕様の文を書き写さない。リンクを貼る。
* 1 つの事実は、1 つの issue だけで追う。2 つの issue が同じ事実を追っていたら、片方を閉じて、もう片方へリンクする。
* それぞれの issue に、その種類のラベルを付ける。
* タスクの issue と問題の issue には、GitHub Milestone を 1 つ付ける。提案の issue、後に回す issue、議論の issue には、GitHub Milestone を付けない。

### 判断のラベル

仕様の issue、バグの issue、提案の issue は、仕様、コード、規則、ツールを変える前にメンテナーの判断を必要とする。その判断の状態は、2 つのラベルで表す。

| ラベル | 意味 |
| --- | --- |
| `needs-decision` | その issue はメンテナーの判断を待っている。 |
| `accepted` | メンテナーはその issue への着手を認めた。 |

* 新しい仕様の issue、バグの issue、提案の issue には、`needs-decision` のラベルを付ける。
* 作成の前にメンテナーと合意しているときは、`needs-decision` の代わりに `accepted` のラベルを付け、合意した方針を issue に書く。
* メンテナーが issue を認めたら、`needs-decision` のラベルを外し、`accepted` のラベルを付ける。合意した方針があるときは、issue に書く。
* メンテナーがまだ計画していない後の Milestone の範囲として認めたときは、代わりに後に回す issue にする。`needs-decision` を外し、`accepted` は付けない。
* メンテナーが issue を却下したときは、閉じる。
* 仕様の issue、バグの issue、提案の issue は、`accepted` のラベルが付いていなければ作業を始めない。`needs-decision` も `accepted` も付いていないときは、判断待ちとして扱う。
* `accepted` の付いた issue は、作業をして pull request を出してよいことをメンテナーが認めた状態を表す。pull request は、マージの前にレビューを受ける。

### タスクの issue

* タスクの issue の単位は、Milestone の「作るもの」を入り口から永続化と検証まで貫く 1 つの切り出し、または後の切り出しが土台にする型と定義ファイルの共通部分 1 つである。
* 大きな節は、水平の層ではなく、機能の範囲で分ける。
* 1 個から数個の pull request で閉じられる大きさにする。
* issue には、仕様へのリンクを貼り、自明でない場合は実装の方針と検証の方針を書き、閉じる条件を書く。
* 閉じる条件は、機能が動くことだけでなく、守る約束、境目と並行の場面、それらを確かめるテストで書く。
* タスクを閉じるとき、コードがどう動くかの恒久的な説明は、仕様ではなくパッケージの説明に残す。
* タスクの issue は、GitHub Milestone がある Milestone についてだけ作る。それぞれのタスクの issue に、その Milestone の GitHub Milestone を付ける。

### 問題の issue

作業中に見つけた問題は、1 つにつき 1 つの問題の issue にする。ラベルと GitHub Milestone は、[種類の表](#issue)が定める。

* 矛盾、抜け、食い違いは、issue で報告するだけにする。コードや仕様を変える前に、[判断のラベル](#判断のラベル)の規則に従う。
* どの矛盾、抜け、食い違いを報告するかは、[AGENTS.md](AGENTS.md) の仕様の規則にある。それ以外は、issue にしない。
* 後退は、今の Milestone の他の作業より先に直す。前の Milestone の完了の条件は、通り続けなければならない。
* CI のジョブが失敗し、変更を加えずにやり直したいときは、先に、失敗した実行へのリンクを付けてバグの issue を作る。変更なしで失敗してから通るジョブは、コードかテストの欠陥を表す。
* 失敗したテストや失敗したジョブを、CI が自分でやり直すようにしない。

### 提案の issue

提案の issue は、今の仕様やコードの問題でも Milestone で計画した作業でもない、具体的な変更に使う。たとえば、機能の追加、設計の変更、リポジトリの規則の変更、CI やツールの変更である。

* [判断のラベル](#判断のラベル)の規則に従う。
* 提案の issue には、GitHub Milestone を付けない。
* 後の Milestone の範囲ではない提案をメンテナーが認めたときは、`accepted` のラベルを付けた提案の issue のまま残し、変更を行う pull request で閉じる。

### 後に回す issue

* まだ計画していない後の Milestone の範囲の作業を見つけたら、後に回す issue を作る。`deferred` のラベルを付ける。GitHub Milestone は付けない。
* issue には、その作業の前提を書く。前提とは、先に作らなければならない仕様の節へのリンクである。
* issue には、Milestone の番号を書かない。番号は変わりうるが、前提は変わらない。
* 前提を挙げられないときは、代わりに、仕様の抜けとして仕様の issue を作る。

### 議論の issue

* 具体的な提案になっていない質問やフィードバックは、誰でも議論の issue として作れる。
* 議論の issue には、閉じる条件を書かなくてよい。
* メンテナーは、議論の issue を、別の種類の issue にするか、閉じる。

### Milestone を始めるとき

* Milestone を始めるとき、または密接につながる連続した Milestone 群をまとめて計画するときは、開いている後に回す issue をすべて見直す。
* 後に回す issue の前提がいずれかの対象の Milestone の範囲に入っていたら、その issue をその Milestone に取り込む。`deferred` のラベルを外す。新しい種類のラベルと、その GitHub Milestone を付ける。新しい種類が `spec` か `bug` のときは、`accepted` のラベルも付ける。
* 後に回す issue の前提が複数の Milestone にまたがるときは、そのうち最後に始める Milestone に取り込む。先に始める Milestone は、そのまま残す。
* それ以外の後に回す issue は、そのまま残す。
* GitHub Milestone のない、開いている `accepted` の提案・仕様・バグの issue を、すべて見直す。対象の Milestone のいずれかに取り込むか、まだ計画していない後の Milestone の作業なら後に回す issue に変えるか、閉じる条件をすでに満たしているなら閉じる。
* [Milestone 46](docs/roadmap.ja.md#milestone-46全体の検証) の GitHub Milestone を閉じる前に、後に回す issue をすべて閉じるか、取り込む。その後は、開いた後に回す issue は 1 つもない。

### issue にしないもの

* Milestone そのもの。GitHub Milestone で足りる。
* 仕様が定めていない挙動と、約束を述べていない文書の文。扱いは、[AGENTS.md](AGENTS.md) の仕様の規則にある。
* 1 つの pull request で始まって終わる作業。pull request の説明で足りる。
