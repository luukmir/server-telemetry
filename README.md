# Server Telemetry (`server-telemetry`)

**Python 標準ライブラリのみ（外部依存ゼロ）** で動作する、Linux サーバ向けの超軽量リアルタイム監視ダッシュボード（Node Telemetry）です。

`/proc`・`/sys` ファイルシステムを直接読み取ってシステムメトリクスを収集し、**Server-Sent Events (SSE)** 経由で単一 HTML ダッシュボードへ低遅延にストリーミング配信します。

---

## 主な特徴・設計上の工夫

- **外部依存ゼロ・ゼロサブプロセス収集（`SystemCollector`）**
  - `psutil` 等の外部パッケージや `top` / `free` / `df` などのサブプロセス起動を一切使わず、`/proc/stat`・`/proc/meminfo`・`/proc/uptime`・`/proc/loadavg`・`/proc/net/dev`・`/proc/<pid>/stat`・`os.statvfs("/")`・`/sys/class/{thermal,hwmon,power_supply}` を直接読み取ります。
  - 温度センサは起動時に `thermal_zone*`（`x86_pkg_temp`, `cpu_thermal`, `soc_thermal` 等）および `hwmon*`（Intel `coretemp` / AMD `k10temp`・`zenpower` 等）を優先度付きで自動検出します。
  - ネットワークスループット計測時は、ループバック（`lo`）や仮想インタフェース（`docker*`, `br-*`, `veth*`, `tailscale*`）を除外し、トラフィックの二重カウントを防止しています。
- **オンデマンド共有収集＆SSE ファンアウト（`TelemetryHub`）**
  - 複数クライアントが同時接続しても収集スレッドは常に 1 本のみで稼働し、事前エンコード済みの SSE フレーム（`/stream`）を全クライアントへブロードキャストします。
  - 接続クライアントが 0 の間はメトリクス収集を休止し、アイドル時の CPU 負荷を最小化します。
  - 直近 30 サンプルのリングバッファ（`deque`）を保持しているため、ブラウザを開いた直後から CPU / Network のスパークライン履歴を即座に描画します。
- **非ブロッキング Docker 監視（`DockerCollector`）**
  - `docker ps` / `docker stats` は専用バックグラウンドスレッド（10 秒間隔・失敗時は最大 60 秒まで指数バックオフ）で非同期収集するため、2 秒間隔の SSE 配信をブロックしません。稼働コンテナが無い場合は重い `docker stats` をスキップします。
- **最適化された静的アセット配信（`StaticAssetCache`）**
  - `index.html` や favicon をメモリキャッシュし、`mtime` による自動更新検知・SHA-256 ETag（`304 Not Modified`）・gzip 圧縮に対応しています。
- **モバイル対応シングルページ UI**
  - 外部 CDN や JS フレームワーク不使用の単一 HTML（`index.html`）で、CPU・温度・メモリ・ディスク・バッテリー（残量／劣化度）・ネットワーク I/O・Docker コンテナ一覧・上位 10 プロセス（CPU / MEM）を表示します。

---

## アーキテクチャ

```mermaid
flowchart LR
    PROC["Linux /proc & /sys"] --> SYS["SystemCollector<br/>(ゼロサブプロセス)"]
    DOCKCLI["docker ps / stats"] --> DOCK["DockerCollector<br/>(非同期・10s周期)"]
    SYS --> HUB["TelemetryHub<br/>(共有1スレッド・履歴30件)"]
    DOCK --> HUB
    HUB -->|"GET /stream (SSE)"| UI["ブラウザ (index.html)<br/>スパークライン・コンテナ・プロセス表示"]
    CACHE["StaticAssetCache<br/>(ETag / gzip / mtime)"] -->|"GET /"| UI
```

---

## ファイル構成

```text
server-telemetry/
├── monitor.py      # HTTP/SSE サーバ・メトリクス収集・キャッシュ実装
├── index.html      # 監視ダッシュボード UI (HTML/CSS/JS 単一ファイル)
├── favicon.svg     # ベクターファビコン
└── favicon.ico     # フォールバックファビコン
```

---

## 動作環境

- Linux（`/proc`, `/sys` が利用可能な環境）
- Python 3.8 以上（追加パッケージ不要）
- Docker コンテナ監視を利用する場合は `docker` コマンドの実行権限（未導入環境でも自動でスキップして動作します）

---

## 起動方法

```bash
python3 monitor.py
```

デフォルトでは `http://0.0.0.0:8099` で待ち受けます（`SIGTERM` によるグレースフルシャットダウンにも対応しているため、そのまま `systemd` サービスとして常駐可能です）。

### CLI オプション / 環境変数

| CLI オプション | 環境変数 | デフォルト | 説明 |
| :--- | :--- | :--- | :--- |
| `--host` | `MONITOR_HOST` | `0.0.0.0` | バインドアドレス |
| `--port` | `MONITOR_PORT` | `8099` | 待ち受けポート番号 |
| `--interval` | `MONITOR_INTERVAL` | `2.0` | メトリクス収集・SSE 配信間隔（秒、最小 `0.5`） |

```bash
# 例: ポート 9000・1 秒間隔で起動
python3 monitor.py --host 127.0.0.1 --port 9000 --interval 1.0
```

---

## ライセンス

[MIT License](LICENSE)
