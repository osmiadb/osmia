#!/usr/bin/env python3
"""Generate README SVG diagrams (light and dark variants) under docs/assets/.

Run from the repository root:
    python3 docs/assets/generate.py
"""
from pathlib import Path
import html

OUT = Path(__file__).resolve().parent

FONT_SANS = "'Ubuntu Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Hiragino Sans', 'Noto Sans JP', sans-serif"
FONT_MONO = "'Ubuntu Sans Mono', ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"

# Unified flat surface palette shared between stack and layers diagrams.
THEMES = {
    "light": {
        "canvas": "#ffffff",
        "canvas_border": "#e2e8f0",
        "panel_muted": "#f5f7fa",
        "panel_muted_border": "#e2e8f0",
        "card": "#ffffff",
        "card_border": "#d6dfec",
        "card_muted": "#ffffff",
        "card_muted_border": "#dce3ee",
        "shadow": "rgba(15, 23, 42, 0.04)",
        "ink": "#0f172a",
        "ink_soft": "#334155",
        "muted": "#64748b",
        "muted_light": "#8292a8",
        "line": "#94a3b8",
        "badge_bg": "#ffffff",
        "badge_border": "#cbd5e1",
        "brand": "#2440ab",
        "brand_soft": "#eef3ff",
        "brand_border": "#b9cbff",
        "brand_text": "#1d3591",
        "brand_tile_bg": "#ffffff",
        "brand_tile_border": "#d4e0ff",
        "brand_pill_bg": "#dce6ff",
        "read": "#0f827c",
        "read_soft": "#ebf9f7",
        "read_border": "#96ddd6",
        "read_text": "#0c6b66",
        "storage_bg": "#ffffff",
        "storage_border": "#b9cbff",
        "sub_bg": "#f6f9fe",
        "sub_border": "#dce6f5",
        "env_bg": "#f5f7fa",
        "env_border": "#cbd5e1",
    },
    "dark": {
        "canvas": "#0d1117",
        "canvas_border": "#232e42",
        "panel_muted": "#121824",
        "panel_muted_border": "#1f293b",
        "card": "#161e2e",
        "card_border": "#2a3852",
        "card_muted": "#161e2e",
        "card_muted_border": "#263248",
        "shadow": "rgba(0, 0, 0, 0.28)",
        "ink": "#f1f5f9",
        "ink_soft": "#cbd5e1",
        "muted": "#94a3b8",
        "muted_light": "#7587a1",
        "line": "#64748b",
        "badge_bg": "#161e2e",
        "badge_border": "#2e3d57",
        "brand": "#6c8cff",
        "brand_soft": "#15203d",
        "brand_border": "#334d94",
        "brand_text": "#a8bfff",
        "brand_tile_bg": "#0f172b",
        "brand_tile_border": "#283c73",
        "brand_pill_bg": "#1f305c",
        "read": "#4cd4c7",
        "read_soft": "#102830",
        "read_border": "#236168",
        "read_text": "#8beae0",
        "storage_bg": "#161f33",
        "storage_border": "#354e8a",
        "sub_bg": "#111827",
        "sub_border": "#26344d",
        "env_bg": "#121824",
        "env_border": "#273347",
    },
}

WING_DEFS = {
    "light": '''    <clipPath id="wing-c">
      <path d="M9 43 C12 22, 30 10, 54 11 C51 27, 36 37, 9 43 Z"/>
      <path d="M16 48 C29 45, 41 39.5, 50 32.5 C48 46.5, 35 55, 16 48 Z"/>
    </clipPath>
    <linearGradient id="wing-b" x1="8" y1="30" x2="55" y2="20" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#3d58dc"/>
      <stop offset="55%" stop-color="#4394e6"/>
      <stop offset="100%" stop-color="#65d1c7"/>
    </linearGradient>
    <radialGradient id="wing-r" cx="34" cy="54" r="28" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#e06e92" stop-opacity="0.82"/>
      <stop offset="60%" stop-color="#e06e92" stop-opacity="0.14"/>
      <stop offset="100%" stop-color="#e06e92" stop-opacity="0"/>
    </radialGradient>''',
    "dark": '''    <clipPath id="wing-c">
      <path d="M9 43 C12 22, 30 10, 54 11 C51 27, 36 37, 9 43 Z"/>
      <path d="M16 48 C29 45, 41 39.5, 50 32.5 C48 46.5, 35 55, 16 48 Z"/>
    </clipPath>
    <linearGradient id="wing-b" x1="8" y1="30" x2="55" y2="20" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#607dff"/>
      <stop offset="55%" stop-color="#68b8f8"/>
      <stop offset="100%" stop-color="#91f0e4"/>
    </linearGradient>
    <radialGradient id="wing-r" cx="34" cy="54" r="28" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#f58ab0" stop-opacity="0.78"/>
      <stop offset="60%" stop-color="#f58ab0" stop-opacity="0.12"/>
      <stop offset="100%" stop-color="#f58ab0" stop-opacity="0"/>
    </radialGradient>''',
}

STACK_TEXT = {
    "en": {
        "before_tag": "Typical backend stack",
        "before_sub": "5+ services & glue",
        "after_tag": "With OsmiaDB",
        "after_sub": "Single binary",
        "app": "App & Workers",
        "sdk": "osmiadb SDK",
        "oltp": "OLTP DB",
        "oltp_s": "+ Outbox",
        "cdc": "CDC / Relay",
        "mq": "Queue + DLQ",
        "cron": "Scheduler",
        "cron_s": "cron & timers",
        "an": "Analytics DB",
        "an_s": "logs & dashboards",
        "sync": "sync",
        "tx": "1 atomic transaction",
        "proto": "gRPC / HTTP+JSON",
        "bin_badge": "single binary",
        "f1_t": "Tables & Indexes",
        "f1_s": "TENANT KEY · LINK · TTL",
        "f2_t": "Streams & DLQ",
        "f2_s": "EMIT · ACK · retries",
        "f3_t": "Timers & Schedules",
        "f3_s": "VISIBLE AFTER · cron",
        "f4_t": "Columnar History",
        "f4_s": "Append-Only · dashboards",
    },
    "ja": {
        "before_tag": "一般的なバックエンド構成",
        "before_sub": "複数の基盤と連携コード",
        "after_tag": "OsmiaDB の構成",
        "after_sub": "単一バイナリで完結",
        "app": "アプリ & ワーカー",
        "sdk": "公式 SDK (osmiadb)",
        "oltp": "OLTP DB",
        "oltp_s": "+ Outbox",
        "cdc": "CDC / リレー",
        "mq": "キュー + DLQ",
        "cron": "スケジューラ",
        "cron_s": "cron・タイマー",
        "an": "分析用 DB",
        "an_s": "履歴・集計",
        "sync": "同期",
        "tx": "1 つの原子的トランザクション",
        "proto": "gRPC / HTTP+JSON",
        "bin_badge": "単一バイナリ",
        "f1_t": "テーブル & 索引",
        "f1_s": "TENANT KEY · LINK · TTL",
        "f2_t": "Stream & DLQ",
        "f2_s": "EMIT · ACK · リトライ",
        "f3_t": "タイマー & Schedule",
        "f3_s": "VISIBLE AFTER · cron",
        "f4_t": "列指向の履歴",
        "f4_s": "Append-Only · 集計",
    },
}

LAYERS_TEXT = {
    "en": {
        "title": "Architecture & Data Flow",
        "leg_w": "Write path",
        "leg_r": "Snapshot read",
        "client": "Client",
        "client_s": "gRPC / HTTP+JSON",
        "lbl_w": "Write",
        "lbl_r": "Read",
        "l1_t": "API / Router",
        "l1_s": "Auth · Transparent shard routing",
        "l2_t": "Query Processor",
        "l2_s": "Stateless SQL parsing, planning & Snapshot reads",
        "e_cr": "commit request",
        "l3_t": "Adjudicator",
        "l3_s": "Conflict check · Commit order · Timestamps & IDs",
        "e_ce": "committed entries",
        "l4_t": "Journal",
        "l4_s": "Durable WAL / Raft replication in LSN order",
        "e_ap": "apply in LSN order",
        "snap_t": "Snapshot Read",
        "snap_s1": "Bypasses Adjudicator",
        "snap_s2": "& Journal",
        "l5_t": "Storage",
        "l5_s": "Deterministic State Machine",
        "s1_t": "KV Store",
        "s1_s": "Tables · Indexes",
        "s2_t": "Columnar Store",
        "s2_s": "Append-Only",
        "s3_t": "Stream Store",
        "s3_s": "Events · Delivery",
        "env_t": "Environment",
        "env_s": "Disk · Clock · Network · Object Storage · Randomness",
        "env_note": "One-way ↓",
    },
    "ja": {
        "title": "レイヤー構成とデータの流れ",
        "leg_w": "書き込み",
        "leg_r": "Snapshot 読み出し",
        "client": "Client",
        "client_s": "gRPC / HTTP+JSON",
        "lbl_w": "書き込み",
        "lbl_r": "読み出し",
        "l1_t": "API / Router",
        "l1_s": "認証・担当シャードへの透過転送",
        "l2_t": "Query Processor",
        "l2_s": "SQL の解析・実行（ステートレス）",
        "e_cr": "commit request",
        "l3_t": "Adjudicator",
        "l3_s": "競合判定・コミット順・時刻と ID を確定",
        "e_ce": "確定エントリ",
        "l4_t": "Journal",
        "l4_s": "LSN 順に永続化・複製（WAL / Raft）",
        "e_ap": "LSN 順に適用",
        "snap_t": "Snapshot 読み出し",
        "snap_s1": "Adjudicator・Journal",
        "snap_s2": "を通らない",
        "l5_t": "Storage",
        "l5_s": "決定論的 State Machine",
        "s1_t": "KV Store",
        "s1_s": "テーブル・索引",
        "s2_t": "Columnar Store",
        "s2_s": "Append-Only",
        "s3_t": "Stream Store",
        "s3_s": "イベント・配信",
        "env_t": "Environment",
        "env_s": "ディスク・時計・ネットワーク・オブジェクトストレージ・乱数",
        "env_note": "一方向依存 ↓",
    },
}

VERIFICATION_TEXT = {
    "en": {
        "title": "Verification Pipeline & Oracles",
        "leg_c": "Guards & fault injection",
        "leg_s": "Oracles & scheduled runs",
        "s1_t": "1. Single-Source Codegen & Compile-Time Guards",
        "s1_r": "defs/ · proto/ · tools/*",
        "g1_t": "defgen",
        "g1_s": "1 source: API, SQL & errors",
        "g2_t": "detcheck · testcheck",
        "g2_s": "Deterministic State Machine",
        "g3_t": "msgcheck · depcheck",
        "g3_s": "No data leaks · Pure Go",
        "g4_t": "archcheck · doccheck",
        "g4_s": "Layer rules & doc SQL parse",
        "s2_t": "2. Multi-Axis Load",
        "s2_s": "Same promises across every axis",
        "m1": "gRPC  ×  HTTP/JSON",
        "m2": "--in-memory  ×  On-disk",
        "m3": "Batch × Interactive · Shrunk limits",
        "s3_t": "3. Deterministic Fault Harness",
        "s3_s": "Seed-scheduled Environment faults",
        "f1": "SIGKILL & every write / fsync stop",
        "f2": "Disk I/O errors & byte corruption",
        "f3": "OS clock jumps & disconnects",
        "s4_t": "4. Independent Oracles",
        "s4_s": "Every run must match all three",
        "o1": "Serial execution oracle",
        "o2": "Empty vs checkpoint WAL replay",
        "o3": "Index, tenant & log invariants",
        "b1_t": "5. Deliberate Defect Injection (defect_test)",
        "b1_s": "Plants State Machine bugs to prove the oracles fail",
        "b2_t": "6. Scheduled Stress & Fuzzing (stress · fuzz)",
        "b2_s": "Fresh race seeds 4×/day · Daily fuzzing · Auto-files bug issues",
    },
    "ja": {
        "title": "多層検証パイプラインと照合オラクル",
        "leg_c": "構造検査・障害注入",
        "leg_s": "独立オラクル・定期実行",
        "s1_t": "1. 単一正本コード生成とビルド時の構造検査",
        "s1_r": "defs/ · proto/ · tools/*",
        "g1_t": "defgen",
        "g1_s": "API・SQL・エラーの単一正本",
        "g2_t": "detcheck · testcheck",
        "g2_s": "State Machine とテストの決定論",
        "g3_t": "msgcheck · depcheck",
        "g3_s": "データ漏洩遮断・純 Go 制限",
        "g4_t": "archcheck · doccheck",
        "g4_s": "層境界と文書内 SQL を検査",
        "s2_t": "2. 多軸マトリクス負荷",
        "s2_s": "全組み合わせで同一結果を検証",
        "m1": "gRPC  ×  HTTP/JSON",
        "m2": "--in-memory  ×  ディスク",
        "m3": "一括 × 対話型 · 内部閾値の極小化",
        "s3_t": "3. 決定論的ハーネスと障害注入",
        "s3_s": "種 (seed) で再現する環境障害を注入",
        "f1": "SIGKILL・全 write / fsync 境界停止",
        "f2": "ディスク I/O 障害・確定バイト破損",
        "f3": "OS 時計の進み/戻り・通信途中切断",
        "s4_t": "4. 独立オラクルによる照合",
        "s4_s": "復旧後に 3 つすべての照合を通過",
        "o1": "直列実行オラクルとの結果一致",
        "o2": "空再生とチェックポイント再生一致",
        "o3": "索引・テナント隔離・出力不変条件",
        "b1_t": "5. 故意の欠陥注入によるオラクル検証 (defect_test)",
        "b1_s": "State Machine に欠陥を仕込み、オラクルが見抜くことを検証",
        "b2_t": "6. 定期ストレステストと並列ファジング (stress · fuzz)",
        "b2_s": "1 日 4 回の新 seed 実行と日次ファジングで失敗時に自動起票",
    },
}


def e(s: str) -> str:
    return html.escape(s, quote=True)


def gen_stack_svg(lang: str, theme: str) -> str:
    c = THEMES[theme]
    t = STACK_TEXT[lang]
    w, h = 920, 412
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{e(t['before_tag'])} vs {e(t['after_tag'])}">
  <defs>
{WING_DEFS[theme]}
    <filter id="soft-shadow" x="-6%" y="-6%" width="112%" height="118%">
      <feDropShadow dx="0" dy="1.5" stdDeviation="2.5" flood-color="{c['shadow']}"/>
    </filter>
    <marker id="arr-muted" viewBox="0 0 10 10" refX="7.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 2.2 2 L 7.5 5 L 2.2 8" fill="none" stroke="{c['line']}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>
    </marker>
    <marker id="arr-brand" viewBox="0 0 10 10" refX="7.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 2.2 2 L 7.5 5 L 2.2 8" fill="none" stroke="{c['brand']}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>
    </marker>
  </defs>
  <style>
    text {{ font-family: {FONT_SANS}; }}
    .mono {{ font-family: {FONT_MONO}; }}
  </style>

  <!-- Outer Canvas -->
  <rect x="0.75" y="0.75" width="{w - 1.5}" height="{h - 1.5}" rx="16" fill="{c['canvas']}" stroke="{c['canvas_border']}" stroke-width="1.2"/>

  <!-- Typical backend stack -->
  <rect x="24" y="24" width="408" height="364" rx="12" fill="{c['panel_muted']}" stroke="{c['panel_muted_border']}" stroke-width="1"/>
  <text x="44" y="50" fill="{c['muted']}" font-size="12.5" font-weight="700">{e(t['before_tag'])}</text>
  <text x="412" y="50" text-anchor="end" fill="{c['muted_light']}" font-size="11">{e(t['before_sub'])}</text>

  <rect x="136" y="68" width="184" height="50" rx="10" fill="{c['card_muted']}" stroke="{c['card_muted_border']}" stroke-width="1"/>
  <text x="228" y="98" text-anchor="middle" fill="{c['ink_soft']}" font-size="13" font-weight="600">{e(t['app'])}</text>

  <path d="M 174 118 L 174 139 Q 174 145 168 145 L 106 145 Q 100 145 100 151 L 100 164" fill="none" stroke="{c['line']}" stroke-width="1.25" marker-end="url(#arr-muted)"/>
  <path d="M 356 168 L 356 151 Q 356 145 350 145 L 288 145 Q 282 145 282 139 L 282 122" fill="none" stroke="{c['line']}" stroke-width="1.25" marker-end="url(#arr-muted)"/>

  <rect x="42" y="168" width="116" height="54" rx="9" fill="{c['card_muted']}" stroke="{c['card_muted_border']}" stroke-width="1"/>
  <text x="100" y="191" text-anchor="middle" fill="{c['ink_soft']}" font-size="12" font-weight="600">{e(t['oltp'])}</text>
  <text x="100" y="208" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['oltp_s'])}</text>

  <line x1="158" y1="195" x2="176" y2="195" stroke="{c['line']}" stroke-width="1.2" marker-end="url(#arr-muted)"/>

  <rect x="180" y="168" width="96" height="54" rx="9" fill="{c['card_muted']}" stroke="{c['card_muted_border']}" stroke-width="1"/>
  <text x="228" y="199" text-anchor="middle" fill="{c['ink_soft']}" font-size="11.5" font-weight="600">{e(t['cdc'])}</text>

  <line x1="276" y1="195" x2="294" y2="195" stroke="{c['line']}" stroke-width="1.2" marker-end="url(#arr-muted)"/>

  <rect x="298" y="168" width="116" height="54" rx="9" fill="{c['card_muted']}" stroke="{c['card_muted_border']}" stroke-width="1"/>
  <text x="356" y="199" text-anchor="middle" fill="{c['ink_soft']}" font-size="11.8" font-weight="600">{e(t['mq'])}</text>

  <line x1="100" y1="222" x2="100" y2="294" stroke="{c['line']}" stroke-width="1.2" stroke-dasharray="3.5 3.5" marker-end="url(#arr-muted)"/>
  <text x="112" y="263" fill="{c['muted']}" font-size="10.2" font-style="italic">{e(t['sync'])}</text>

  <line x1="356" y1="298" x2="356" y2="226" stroke="{c['line']}" stroke-width="1.2" stroke-dasharray="3.5 3.5" marker-end="url(#arr-muted)"/>

  <rect x="42" y="298" width="166" height="58" rx="9" fill="{c['card_muted']}" stroke="{c['card_muted_border']}" stroke-width="1"/>
  <text x="125" y="323" text-anchor="middle" fill="{c['ink_soft']}" font-size="12" font-weight="600">{e(t['an'])}</text>
  <text x="125" y="341" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['an_s'])}</text>

  <rect x="248" y="298" width="166" height="58" rx="9" fill="{c['card_muted']}" stroke="{c['card_muted_border']}" stroke-width="1"/>
  <text x="331" y="323" text-anchor="middle" fill="{c['ink_soft']}" font-size="12" font-weight="600">{e(t['cron'])}</text>
  <text x="331" y="341" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['cron_s'])}</text>

  <!-- Transition arrow -->
  <circle cx="460" cy="206" r="16" fill="{c['badge_bg']}" stroke="{c['badge_border']}" stroke-width="1"/>
  <line x1="453" y1="206" x2="466" y2="206" stroke="{c['brand']}" stroke-width="1.8" marker-end="url(#arr-brand)"/>

  <!-- With OsmiaDB -->
  <text x="492" y="50" fill="{c['brand_text']}" font-size="12.5" font-weight="700">{e(t['after_tag'])}</text>
  <text x="892" y="50" text-anchor="end" fill="{c['muted']}" font-size="11">{e(t['after_sub'])}</text>

  <rect x="572" y="68" width="240" height="54" rx="11" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1.1" filter="url(#soft-shadow)"/>
  <text x="692" y="92" text-anchor="middle" fill="{c['ink']}" font-size="13.5" font-weight="700">{e(t['app'])}</text>
  <text x="692" y="110" text-anchor="middle" fill="{c['muted']}" font-size="10.8">{e(t['sdk'])}</text>

  <line x1="692" y1="128" x2="692" y2="180" stroke="{c['brand']}" stroke-width="2" marker-start="url(#arr-brand)" marker-end="url(#arr-brand)"/>
  <text x="708" y="150" fill="{c['brand_text']}" font-size="11.5" font-weight="700">{e(t['tx'])}</text>
  <text x="708" y="167" fill="{c['muted']}" font-size="10.2" class="mono">{e(t['proto'])}</text>

  <!-- OsmiaDB single binary card -->
  <rect x="488" y="186" width="408" height="198" rx="14" fill="{c['brand_soft']}" stroke="{c['brand_border']}" stroke-width="1.3" filter="url(#soft-shadow)"/>

  <g transform="translate(508 201) scale(0.48)" clip-path="url(#wing-c)">
    <rect x="8" y="10" width="47" height="45" fill="url(#wing-b)"/>
    <rect x="8" y="10" width="47" height="45" fill="url(#wing-r)"/>
  </g>
  <text x="542" y="222" fill="{c['brand_text']}" font-size="15" font-weight="700" class="mono">osmia</text>
  <rect x="782" y="204" width="94" height="22" rx="11" fill="{c['brand_pill_bg']}"/>
  <text x="829" y="219" text-anchor="middle" fill="{c['brand_text']}" font-size="10.5" font-weight="600">{e(t['bin_badge'])}</text>

  <rect x="506" y="242" width="180" height="58" rx="9" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="596" y="267" text-anchor="middle" fill="{c['ink']}" font-size="12.5" font-weight="700">{e(t['f1_t'])}</text>
  <text x="596" y="285" text-anchor="middle" fill="{c['muted']}" font-size="10" class="mono">{e(t['f1_s'])}</text>

  <rect x="698" y="242" width="180" height="58" rx="9" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="788" y="267" text-anchor="middle" fill="{c['ink']}" font-size="12.5" font-weight="700">{e(t['f2_t'])}</text>
  <text x="788" y="285" text-anchor="middle" fill="{c['muted']}" font-size="10" class="mono">{e(t['f2_s'])}</text>

  <rect x="506" y="310" width="180" height="58" rx="9" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="596" y="335" text-anchor="middle" fill="{c['ink']}" font-size="12.5" font-weight="700">{e(t['f3_t'])}</text>
  <text x="596" y="353" text-anchor="middle" fill="{c['muted']}" font-size="10" class="mono">{e(t['f3_s'])}</text>

  <rect x="698" y="310" width="180" height="58" rx="9" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="788" y="335" text-anchor="middle" fill="{c['ink']}" font-size="12.5" font-weight="700">{e(t['f4_t'])}</text>
  <text x="788" y="353" text-anchor="middle" fill="{c['muted']}" font-size="10">{e(t['f4_s'])}</text>
</svg>
'''


def gen_layers_svg(lang: str, theme: str) -> str:
    c = THEMES[theme]
    t = LAYERS_TEXT[lang]
    w, h = 920, 560
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{e(t['title'])}">
  <defs>
    <filter id="soft-shadow" x="-4%" y="-6%" width="108%" height="118%">
      <feDropShadow dx="0" dy="1.5" stdDeviation="2.5" flood-color="{c['shadow']}"/>
    </filter>
    <marker id="arr-write" viewBox="0 0 10 10" refX="7.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 2.2 2 L 7.5 5 L 2.2 8" fill="none" stroke="{c['brand']}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>
    </marker>
    <marker id="arr-read" viewBox="0 0 10 10" refX="7.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 2.2 2 L 7.5 5 L 2.2 8" fill="none" stroke="{c['read']}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>
    </marker>
  </defs>
  <style>
    text {{ font-family: {FONT_SANS}; }}
    .mono {{ font-family: {FONT_MONO}; }}
  </style>

  <!-- Outer Canvas -->
  <rect x="0.75" y="0.75" width="{w - 1.5}" height="{h - 1.5}" rx="16" fill="{c['canvas']}" stroke="{c['canvas_border']}" stroke-width="1.2"/>

  <!-- Header & Legend -->
  <text x="36" y="40" fill="{c['ink']}" font-size="14" font-weight="700">{e(t['title'])}</text>
  <circle cx="654" cy="36" r="4" fill="{c['brand']}"/>
  <text x="666" y="40" fill="{c['brand_text']}" font-size="11.5" font-weight="600">{e(t['leg_w'])}</text>
  <circle cx="754" cy="36" r="4" fill="{c['read']}"/>
  <text x="766" y="40" fill="{c['read_text']}" font-size="11.5" font-weight="600">{e(t['leg_r'])}</text>

  <!-- Client -->
  <rect x="336" y="56" width="248" height="36" rx="18" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1.1" filter="url(#soft-shadow)"/>
  <text x="460" y="79" text-anchor="middle" fill="{c['ink']}" font-size="12.5" font-weight="700">{e(t['client'])} <tspan fill="{c['muted']}" font-weight="500" class="mono">· {e(t['client_s'])}</tspan></text>

  <!-- Client -> API / Router -->
  <line x1="398" y1="92" x2="398" y2="118" stroke="{c['brand']}" stroke-width="2" marker-end="url(#arr-write)"/>
  <text x="386" y="109" text-anchor="end" fill="{c['brand_text']}" font-size="11" font-weight="700">{e(t['lbl_w'])}</text>
  <line x1="522" y1="92" x2="522" y2="118" stroke="{c['read']}" stroke-width="2" marker-end="url(#arr-read)"/>
  <text x="534" y="109" text-anchor="start" fill="{c['read_text']}" font-size="11" font-weight="700">{e(t['lbl_r'])}</text>

  <!-- API / Router -->
  <rect x="36" y="122" width="848" height="48" rx="10" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1.1" filter="url(#soft-shadow)"/>
  <text x="60" y="151" fill="{c['ink']}" font-size="13.5" font-weight="700">{e(t['l1_t'])}</text>
  <text x="236" y="151" fill="{c['muted']}" font-size="12">{e(t['l1_s'])}</text>

  <!-- API -> Query Processor -->
  <line x1="398" y1="170" x2="398" y2="192" stroke="{c['brand']}" stroke-width="2" marker-end="url(#arr-write)"/>
  <line x1="522" y1="170" x2="522" y2="192" stroke="{c['read']}" stroke-width="2" marker-end="url(#arr-read)"/>

  <!-- Query Processor -->
  <rect x="36" y="196" width="848" height="48" rx="10" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1.1" filter="url(#soft-shadow)"/>
  <text x="60" y="225" fill="{c['ink']}" font-size="13.5" font-weight="700">{e(t['l2_t'])}</text>
  <text x="236" y="225" fill="{c['muted']}" font-size="12">{e(t['l2_s'])}</text>

  <!-- Query Processor -> Adjudicator -->
  <line x1="316" y1="244" x2="316" y2="274" stroke="{c['brand']}" stroke-width="2" marker-end="url(#arr-write)"/>
  <text x="330" y="263" fill="{c['brand_text']}" font-size="11" font-weight="600" class="mono">{e(t['e_cr'])}</text>

  <!-- Adjudicator -->
  <rect x="36" y="278" width="564" height="50" rx="10" fill="{c['brand_soft']}" stroke="{c['brand_border']}" stroke-width="1.2"/>
  <text x="60" y="308" fill="{c['brand_text']}" font-size="13.5" font-weight="700">{e(t['l3_t'])}</text>
  <text x="200" y="308" fill="{c['ink_soft']}" font-size="11.8">{e(t['l3_s'])}</text>

  <!-- Adjudicator -> Journal -->
  <line x1="316" y1="328" x2="316" y2="356" stroke="{c['brand']}" stroke-width="2" marker-end="url(#arr-write)"/>
  <text x="330" y="346" fill="{c['brand_text']}" font-size="11" font-weight="600">{e(t['e_ce'])}</text>

  <!-- Journal -->
  <rect x="36" y="360" width="564" height="50" rx="10" fill="{c['brand_soft']}" stroke="{c['brand_border']}" stroke-width="1.2"/>
  <text x="60" y="390" fill="{c['brand_text']}" font-size="13.5" font-weight="700">{e(t['l4_t'])}</text>
  <text x="200" y="390" fill="{c['ink_soft']}" font-size="11.8">{e(t['l4_s'])}</text>

  <!-- Journal -> Storage -->
  <line x1="316" y1="410" x2="316" y2="438" stroke="{c['brand']}" stroke-width="2" marker-end="url(#arr-write)"/>
  <text x="330" y="428" fill="{c['brand_text']}" font-size="11" font-weight="600">{e(t['e_ap'])}</text>

  <!-- Snapshot Read Bypass -->
  <line x1="654" y1="250" x2="654" y2="436" stroke="{c['read']}" stroke-width="2.2" marker-start="url(#arr-read)" marker-end="url(#arr-read)"/>
  <rect x="678" y="308" width="194" height="72" rx="10" fill="{c['read_soft']}" stroke="{c['read_border']}" stroke-width="1.2"/>
  <text x="775" y="332" text-anchor="middle" fill="{c['read_text']}" font-size="12.2" font-weight="700">{e(t['snap_t'])}</text>
  <text x="775" y="351" text-anchor="middle" fill="{c['ink_soft']}" font-size="10.8">{e(t['snap_s1'])}</text>
  <text x="775" y="367" text-anchor="middle" fill="{c['ink_soft']}" font-size="10.8">{e(t['snap_s2'])}</text>

  <!-- Storage -->
  <rect x="36" y="442" width="848" height="62" rx="11" fill="{c['storage_bg']}" stroke="{c['storage_border']}" stroke-width="1.3" filter="url(#soft-shadow)"/>
  <text x="58" y="469" fill="{c['ink']}" font-size="13.5" font-weight="700">{e(t['l5_t'])}</text>
  <text x="58" y="489" fill="{c['muted']}" font-size="10.8">{e(t['l5_s'])}</text>

  <rect x="348" y="452" width="166" height="42" rx="8" fill="{c['sub_bg']}" stroke="{c['sub_border']}" stroke-width="1"/>
  <text x="431" y="470" text-anchor="middle" fill="{c['ink']}" font-size="11.8" font-weight="700">{e(t['s1_t'])}</text>
  <text x="431" y="485" text-anchor="middle" fill="{c['muted']}" font-size="10">{e(t['s1_s'])}</text>

  <rect x="526" y="452" width="168" height="42" rx="8" fill="{c['sub_bg']}" stroke="{c['sub_border']}" stroke-width="1"/>
  <text x="610" y="470" text-anchor="middle" fill="{c['ink']}" font-size="11.8" font-weight="700">{e(t['s2_t'])}</text>
  <text x="610" y="485" text-anchor="middle" fill="{c['muted']}" font-size="10">{e(t['s2_s'])}</text>

  <rect x="706" y="452" width="164" height="42" rx="8" fill="{c['sub_bg']}" stroke="{c['sub_border']}" stroke-width="1"/>
  <text x="788" y="470" text-anchor="middle" fill="{c['ink']}" font-size="11.8" font-weight="700">{e(t['s3_t'])}</text>
  <text x="788" y="485" text-anchor="middle" fill="{c['muted']}" font-size="10">{e(t['s3_s'])}</text>

  <!-- Environment -->
  <rect x="36" y="514" width="848" height="30" rx="8" fill="{c['env_bg']}" stroke="{c['env_border']}" stroke-width="1" stroke-dasharray="3.5 3.5"/>
  <text x="56" y="533" fill="{c['ink_soft']}" font-size="11.2" font-weight="700">{e(t['env_t'])}</text>
  <text x="150" y="533" fill="{c['muted']}" font-size="10.8">{e(t['env_s'])}</text>
  <text x="866" y="533" text-anchor="end" fill="{c['muted_light']}" font-size="10.5" font-weight="600">{e(t['env_note'])}</text>
</svg>
'''


def gen_verification_svg(lang: str, theme: str) -> str:
    c = THEMES[theme]
    t = VERIFICATION_TEXT[lang]
    w, h = 920, 468
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{e(t['title'])}">
  <defs>
    <filter id="soft-shadow" x="-4%" y="-6%" width="108%" height="118%">
      <feDropShadow dx="0" dy="1.5" stdDeviation="2.5" flood-color="{c['shadow']}"/>
    </filter>
    <marker id="arr-brand" viewBox="0 0 10 10" refX="7.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 2.2 2 L 7.5 5 L 2.2 8" fill="none" stroke="{c['brand']}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>
    </marker>
    <marker id="arr-read" viewBox="0 0 10 10" refX="7.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 2.2 2 L 7.5 5 L 2.2 8" fill="none" stroke="{c['read']}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>
    </marker>
  </defs>
  <style>
    text {{ font-family: {FONT_SANS}; }}
    .mono {{ font-family: {FONT_MONO}; }}
  </style>

  <!-- Outer Canvas -->
  <rect x="0.75" y="0.75" width="{w - 1.5}" height="{h - 1.5}" rx="16" fill="{c['canvas']}" stroke="{c['canvas_border']}" stroke-width="1.2"/>

  <!-- Header & Legend -->
  <text x="36" y="40" fill="{c['ink']}" font-size="14" font-weight="700">{e(t['title'])}</text>
  <circle cx="566" cy="36" r="4" fill="{c['brand']}"/>
  <text x="578" y="40" fill="{c['brand_text']}" font-size="11.5" font-weight="600">{e(t['leg_c'])}</text>
  <circle cx="734" cy="36" r="4" fill="{c['read']}"/>
  <text x="746" y="40" fill="{c['read_text']}" font-size="11.5" font-weight="600">{e(t['leg_s'])}</text>

  <!-- Stage 1: Single-Source Codegen & Compile-Time Guards -->
  <rect x="36" y="58" width="848" height="110" rx="12" fill="{c['panel_muted']}" stroke="{c['panel_muted_border']}" stroke-width="1"/>
  <text x="54" y="80" fill="{c['ink']}" font-size="12.2" font-weight="700">{e(t['s1_t'])}</text>
  <text x="866" y="80" text-anchor="end" fill="{c['muted']}" font-size="10.8" class="mono">{e(t['s1_r'])}</text>

  <rect x="54" y="92" width="194" height="62" rx="9" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1"/>
  <text x="151" y="118" text-anchor="middle" fill="{c['brand_text']}" font-size="11.5" font-weight="700" class="mono">{e(t['g1_t'])}</text>
  <text x="151" y="138" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['g1_s'])}</text>

  <rect x="260" y="92" width="194" height="62" rx="9" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1"/>
  <text x="357" y="118" text-anchor="middle" fill="{c['brand_text']}" font-size="11.5" font-weight="700" class="mono">{e(t['g2_t'])}</text>
  <text x="357" y="138" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['g2_s'])}</text>

  <rect x="466" y="92" width="194" height="62" rx="9" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1"/>
  <text x="563" y="118" text-anchor="middle" fill="{c['brand_text']}" font-size="11.5" font-weight="700" class="mono">{e(t['g3_t'])}</text>
  <text x="563" y="138" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['g3_s'])}</text>

  <rect x="672" y="92" width="194" height="62" rx="9" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1"/>
  <text x="769" y="118" text-anchor="middle" fill="{c['brand_text']}" font-size="11.5" font-weight="700" class="mono">{e(t['g4_t'])}</text>
  <text x="769" y="138" text-anchor="middle" fill="{c['muted']}" font-size="10.2">{e(t['g4_s'])}</text>

  <!-- Stage 1 -> Stage 2 arrow -->
  <line x1="158" y1="168" x2="158" y2="192" stroke="{c['brand']}" stroke-width="1.8" marker-end="url(#arr-brand)"/>

  <!-- Stage 2: Multi-Axis Load -->
  <rect x="36" y="196" width="244" height="176" rx="12" fill="{c['card']}" stroke="{c['card_border']}" stroke-width="1.1" filter="url(#soft-shadow)"/>
  <text x="54" y="220" fill="{c['ink']}" font-size="12.2" font-weight="700">{e(t['s2_t'])}</text>
  <text x="54" y="237" fill="{c['muted']}" font-size="10.2">{e(t['s2_s'])}</text>

  <rect x="52" y="248" width="212" height="32" rx="7" fill="{c['sub_bg']}" stroke="{c['sub_border']}" stroke-width="1"/>
  <text x="158" y="268" text-anchor="middle" fill="{c['ink_soft']}" font-size="10.6" font-weight="600" class="mono">{e(t['m1'])}</text>

  <rect x="52" y="286" width="212" height="32" rx="7" fill="{c['sub_bg']}" stroke="{c['sub_border']}" stroke-width="1"/>
  <text x="158" y="306" text-anchor="middle" fill="{c['ink_soft']}" font-size="10.6" font-weight="600">{e(t['m2'])}</text>

  <rect x="52" y="324" width="212" height="32" rx="7" fill="{c['sub_bg']}" stroke="{c['sub_border']}" stroke-width="1"/>
  <text x="158" y="344" text-anchor="middle" fill="{c['ink_soft']}" font-size="10.2" font-weight="600">{e(t['m3'])}</text>

  <!-- Stage 2 -> Stage 3 arrow -->
  <line x1="280" y1="284" x2="304" y2="284" stroke="{c['brand']}" stroke-width="2" marker-end="url(#arr-brand)"/>

  <!-- Stage 3: Deterministic Fault Harness -->
  <rect x="308" y="196" width="276" height="176" rx="12" fill="{c['brand_soft']}" stroke="{c['brand_border']}" stroke-width="1.3" filter="url(#soft-shadow)"/>
  <text x="326" y="220" fill="{c['brand_text']}" font-size="12.2" font-weight="700">{e(t['s3_t'])}</text>
  <text x="326" y="237" fill="{c['ink_soft']}" font-size="10.2">{e(t['s3_s'])}</text>

  <rect x="324" y="248" width="244" height="32" rx="7" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="446" y="268" text-anchor="middle" fill="{c['ink']}" font-size="10.6" font-weight="600">{e(t['f1'])}</text>

  <rect x="324" y="286" width="244" height="32" rx="7" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="446" y="306" text-anchor="middle" fill="{c['ink']}" font-size="10.6" font-weight="600">{e(t['f2'])}</text>

  <rect x="324" y="324" width="244" height="32" rx="7" fill="{c['brand_tile_bg']}" stroke="{c['brand_tile_border']}" stroke-width="1"/>
  <text x="446" y="344" text-anchor="middle" fill="{c['ink']}" font-size="10.6" font-weight="600">{e(t['f3'])}</text>

  <!-- Stage 3 -> Stage 4 arrow -->
  <line x1="584" y1="284" x2="608" y2="284" stroke="{c['read']}" stroke-width="2" marker-end="url(#arr-read)"/>

  <!-- Stage 4: Independent Oracles -->
  <rect x="612" y="196" width="272" height="176" rx="12" fill="{c['read_soft']}" stroke="{c['read_border']}" stroke-width="1.3" filter="url(#soft-shadow)"/>
  <text x="630" y="220" fill="{c['read_text']}" font-size="12.2" font-weight="700">{e(t['s4_t'])}</text>
  <text x="630" y="237" fill="{c['ink_soft']}" font-size="10.2">{e(t['s4_s'])}</text>

  <rect x="628" y="248" width="240" height="32" rx="7" fill="{c['card']}" stroke="{c['read_border']}" stroke-width="1"/>
  <text x="748" y="268" text-anchor="middle" fill="{c['ink']}" font-size="10.6" font-weight="600">{e(t['o1'])}</text>

  <rect x="628" y="286" width="240" height="32" rx="7" fill="{c['card']}" stroke="{c['read_border']}" stroke-width="1"/>
  <text x="748" y="306" text-anchor="middle" fill="{c['ink']}" font-size="10.6" font-weight="600">{e(t['o2'])}</text>

  <rect x="628" y="324" width="240" height="32" rx="7" fill="{c['card']}" stroke="{c['read_border']}" stroke-width="1"/>
  <text x="748" y="344" text-anchor="middle" fill="{c['ink']}" font-size="10.6" font-weight="600">{e(t['o3'])}</text>

  <!-- Bottom Meta-Verification & Continuous Search -->
  <rect x="36" y="388" width="416" height="54" rx="10" fill="{c['card']}" stroke="{c['brand_border']}" stroke-width="1.1" stroke-dasharray="4 3"/>
  <text x="54" y="410" fill="{c['brand_text']}" font-size="11.3" font-weight="700">{e(t['b1_t'])}</text>
  <text x="54" y="429" fill="{c['muted']}" font-size="10.2">{e(t['b1_s'])}</text>

  <rect x="468" y="388" width="416" height="54" rx="10" fill="{c['read_soft']}" stroke="{c['read_border']}" stroke-width="1.1"/>
  <text x="486" y="410" fill="{c['read_text']}" font-size="11.3" font-weight="700">{e(t['b2_t'])}</text>
  <text x="486" y="429" fill="{c['ink_soft']}" font-size="10.2">{e(t['b2_s'])}</text>
</svg>
'''


def main() -> None:
    for lang in ("en", "ja"):
        for theme, suffix in (("light", ""), ("dark", "-dark")):
            (OUT / f"stack-{lang}{suffix}.svg").write_text(
                gen_stack_svg(lang, theme), encoding="utf-8"
            )
            (OUT / f"layers-{lang}{suffix}.svg").write_text(
                gen_layers_svg(lang, theme), encoding="utf-8"
            )
            (OUT / f"verification-{lang}{suffix}.svg").write_text(
                gen_verification_svg(lang, theme), encoding="utf-8"
            )


if __name__ == "__main__":
    main()
