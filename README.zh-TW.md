# agent-bus

[English](README.md) | 繁體中文

在 AI 程式代理（coding agent）的工作階段之間傳遞任務的本機匯流排，支援 **Claude Code**、**Codex CLI** 與 **Antigravity CLI（agy）**。

一個工作階段把任務交給另一個工作階段。接手的一方認領任務、完成工作，再回報結果。有事要做時，匯流排會喚醒該工作階段。你不必切到另一個終端機打字。

> **狀態：v0.4.0（已在 macOS、Linux 與 Windows 10 上實測可用）。** 已在 macOS、Ubuntu Linux（kernel 6.8）與 Windows 10（22H2）上測試 Claude Code、Codex CLI 與 agy（見 DESIGN.md 第 7.11 與第 10 節）。跨裝置模式預設關閉；Tailscale／私有網路 HTTPS Hub（路徑 A，含手機狀態頁 `/ui`、Streamable HTTP Remote MCP `/mcp` 與選用 Discord／Telegram webhook 通知）已跨 macOS、Linux、WSL 與 Windows 實機驗證，加密同步資料夾（路徑 C）與私有 Git 中繼（路徑 E）也已完成實作與測試。完整相容 **Herdr（`0.9.5` TUI）**、`tmux` 與一般終端機分頁（`bus recover` 可跨三者依 `term_slot` 重新綁定工作階段）。尚未在 Windows 11 上測試。本機傳送方式用到各 CLI 較新、隱藏或內部的功能（見[限制](#限制)），CLI 更新可能會造成變動。

## 快速開始

這個範例從一個 Claude Code 工作階段交一項任務給一個 Codex 工作階段。兩個工作階段在同一台電腦（macOS 或 Linux）、同一個測試 repo 中執行。

1. 安裝 agent-bus，並在 Claude Code 與 Codex 註冊：

   ```sh
   uv tool install git+https://github.com/scsnake/agent-bus
   BUS="$(command -v agent-bus-mcp)"
   claude mcp add --scope user agent-bus -- "$BUS" --agent claude
   codex mcp add agent-bus -- "$BUS" --agent codex
   ```

2. 在測試 repo 中以 `codex` 啟動 Codex，並傳一則短訊息（例如 `hi`），讓 Codex 存下工作階段檔案。

3. 在另一個終端機取得 Codex 的 thread id，也就是最新工作階段檔名結尾的 UUID：

   ```sh
   ls -t ~/.codex/sessions/*/*/*/rollout-*.jsonl | head -1 \
     | grep -oE '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
   ```

4. 在同一個測試 repo 中，以工作階段名稱啟動 Claude Code：`claude -n lead`。

5. 對 Claude 下這段提示，並把 `<thread id>` 換成第 3 步的 thread id：

   > 使用 agent-bus 工具。為 `codex:<thread id>` 建立一個任務：替某個檔案中的每個函式加上簡短的 docstring。等回報，再給我看結果。

6. CLI 要求核准匯流排工具呼叫時，予以核准。

結果：Codex 工作階段會收到一則以 `[bus from claude:lead, task 1] New task 1` 開頭的訊息。Codex 認領任務、完成工作並回報。Claude 收到回報後繼續。

要看任務看板，執行 `bus task list`。agy 的設定見[安裝](#安裝)第 4 步。

## 運作方式

- **一個任務看板。** 一個 SQLite 檔案（`~/.agent-bus/bus.db`）保存所有任務與訊息。看板上的資料才是準。
- **訊息只負責喚醒。** 匯流排用各 CLI 自己的方式，送一則短訊息到接收者的工作階段：

  | 接收者 | 位址 | 傳送方式 |
  |---|---|---|
  | Claude Code | `claude:<工作階段名稱>` | 工作階段的收件 socket（Claude Code 跨工作階段訊息） |
  | Codex CLI | `codex:<thread id 或工作階段名稱>` | `codex queue --thread <id> --message <文字>` |
  | agy | `agy:<conversation id>` | `agy agentapi send-message`（隱藏的子命令） |

- **任務狀態：** `queued` → `claimed` → `running` / `blocked` → `done` / `failed` / `cancelled` / `orphaned`。
- **回報會送回建立者。** 執行者把任務設為 `blocked`、`done` 或 `failed` 時，建立者會收到訊息。較長的報告存成檔案，放在 `~/.agent-bus/tasks/<id>/`。
- **相依關係：** 任務可以等其他任務完成（`after`）。那些任務都 `done` 之後，才會喚醒執行者。
- **偵測孤兒任務：** 已認領的任務有租期（15 分鐘），執行者每次更新都會延長租期。租期到了、而且執行者的工作階段已結束，任務就變成 `orphaned`，並通知建立者。
- **沉默的執行者：** 租期到了、但執行者的工作階段還在，任務維持開啟；每次租期到期，建立者收到一次「silent」通知。執行者可能在等答覆。`blocked` 的任務不會通知，因為它在等建立者。
- **不會累積殘檔。** 每筆紀錄都有結束時間。清理程序（sweep）每分鐘執行一次，先結束過期紀錄，之後再刪除。見[清理](#清理)。

完整設計見 [DESIGN.md](DESIGN.md)（英文）。

## 需求

- macOS（已測試），或 Linux（已測試）。
- Windows 10 或 11（已在 Windows 10 22H2 上測試）。agent-bus 在 Windows 上用 kernel32 呼叫，絕不用 `os.kill(pid, 0)`（在 Windows 上 signal 0 是 `CTRL_C_EVENT`，會中斷目標工作階段）。透過具名管道（named pipe）連到 Claude Code；Codex 則用 `node` 執行它的 JS 檔，絕不經過 `codex.cmd`。`~/.agent-bus` 的 ACL 只允許你的帳號與 SYSTEM。請放在本機磁碟。升級前，先關閉使用 agent-bus 的工作階段：`agent-bus-mcp.exe` 執行中時，Windows 無法取代它。
- Python 3.11 以上，以及 [uv](https://docs.astral.sh/uv/)。
- 下列 CLI 至少一個，並已登入：
  - Claude Code 2.1.224 以上（跨工作階段訊息）。
  - 有 `codex queue` 的 Codex CLI（測試版本：0.174.0）。
  - 有 `agy agentapi send-message` 的 agy（測試版本：1.5.25）。

套件執行時不需要其他相依套件，只用 Python 標準函式庫。

## 安裝

1. 安裝 `bus` 與 `agent-bus-mcp` 兩個命令：

   ```sh
   uv tool install git+https://github.com/scsnake/agent-bus
   ```

   uv 會把兩個命令放在 `~/.local/bin`。之後要更新，執行 `uv tool upgrade agent-bus`。

   > **注意：** 在 Linux 上，`uv` 與各代理 CLI 常裝在 `~/.local/bin`。非登入 shell（例如 `ssh host cmd`）的 `PATH` 可能沒有這個資料夾。如果出現 "command not found"，請執行 `export PATH="$HOME/.local/bin:$PATH"`。

2. 在要用的每個 CLI 註冊 MCP 伺服器。請用絕對路徑：CLI 啟動 MCP 伺服器時，`PATH` 可能較短。

   > **警告：** 修改前先備份每個 CLI 的設定檔。

   ```sh
   BUS="$(command -v agent-bus-mcp)"
   claude mcp add --scope user agent-bus -- "$BUS" --agent claude
   codex mcp add agent-bus -- "$BUS" --agent codex
   ```

   agy 則在 `~/.gemini/config/mcp_config.json` 的 `mcpServers` 下加入以下項目，`command` 填 `command -v agent-bus-mcp` 的輸出：

   ```json
   "agent-bus": {
     "command": "/home/you/.local/bin/agent-bus-mcp",
     "args": ["--agent", "agy"],
     "disabled": false
   }
   ```

3. 開新的工作階段。第 2 步之前就開著的工作階段沒有這些工具。

4. macOS 與 Linux 上的 agy：不需要任何步驟。匯流排會從 agy 自己的 `daemon/cli_*.json` 檔案找到執行中對話的連線資訊，`agy -r` 之後也一樣。

   Windows 上的 agy，或 `bus ls` 顯示 `no token` 時：請代理在它的 shell 工具中執行一次（不要用 `! bus agy-capture`，那是你自己的 shell，拿不到 token）。每次恢復對話後都要再執行一次：

   ```sh
   bus agy-capture
   ```

   agy 只把傳送用的 token 交給它的代理所執行的命令。這個命令把 token 存到 `~/.agent-bus/agy/<conversation id>.env`（權限 600）、印出這個對話的位址，並立即送出等待該對話的佇列喚醒訊息，但不會印出 token。該 agy 程序結束後，清理程序會刪除這個檔案。若要啟用自動提醒與回合中即時投遞，另見[代理 hooks](#代理-hooks選用)。

## 使用

### 查詢位址

- 在任一工作階段請代理呼叫 `bus_whoami`。
- Claude Code：工作階段名稱。Claude 能自己偵測位址。
- Claude 與 Codex 的工作階段名稱可用字母（任何語言）、數字、空格與 `_ . @ + -`，最多 128 個字元，第一個字元須是字母、數字或 `_`。名稱含其他字元（例如引號）的工作階段，匯流排無法定址。
- Codex：thread id 或完整的工作階段名稱。Codex 無法偵測自己的位址（見[限制](#限制)）。喚醒訊息會告訴執行者它的位址，執行者再以 `me` 傳入。
- agy：conversation id，`bus_whoami` 與 `bus agy-capture` 都會顯示。

### 工作階段名稱與群組（節點）

工作階段可用一個短名稱加入匯流排，位址就是 `@name`。名稱綁定工作階段本身的 id，所以 Claude 的 `/rename` 不會弄壞它的任務。沒有加入的工作階段仍用原本的位址。

在代理工作階段本身執行這些命令（請代理在它的 shell 執行）。匯流排從 shell 的父程序找出工作階段，所以不必輸入任何 id。

```sh
bus lead boss                   # 此工作階段成為協調者 @boss
bus join api --lead boss        # 此工作階段成為 @boss 的執行者 @api
bus ls                          # 各群組：角色、協調者、目前狀態、模型、未結束的任務
bus show api                    # 單一節點：綁定、未結束的任務、未讀訊息、最後一次傳送錯誤
bus whoami                      # 此工作階段的位址與節點
```

| 命令 | 作用 |
|---|---|
| `bus lead [NAME]`、`bus join [NAME] [--lead L\|none]` | 以協調者或執行者身分加入。沒給名稱時用 `<資料夾>-<cli>`。`join` 沒給 `--lead` 時，選唯一一個在線的協調者；沒有或有多個時，以結束碼 3 結束並列出選項 |
| `bus rename [NAME] NEW` | 改名。未結束的任務與訊息一起改到新名稱 |
| `bus move [WORKER] LEAD\|none` | 把執行者移到另一個協調者下，或設為未分組 |
| `bus rm [NAME]`、`bus leave` | 移除節點。有未結束的任務時會被拒絕，除非加 `--reassign TO`、`--cancel` 或 `--force` |
| `bus end [NAME]` | 協調者結束自己的群組：其執行者變成未分組 |
| `bus role NAME orchestrator\|worker` | 使用者（從終端機）轉換另一個節點的角色 |
| `bus team [LEAD] NAME \| --clear` | 設定或清除協調者的自訂團隊顯示名稱（預設使用領隊的 `@名稱`） |
| `bus prune [--apply]` | 移除已結束、且沒有未結束任務的節點（沒加 `--apply` 時只試跑） |
| `bus recover [--apply] [--no-wake] [--no-rebind]` | 重開機後還原：重新連結已恢復的節點、送出佇列訊息、延長逾期任務租約、喚醒進行中的任務，並依相同 `term_slot`（tmux 窗格、Herdr 窗格或 iTerm2 分頁）重新綁定新工作階段（沒加 `--apply` 時只試跑） |
| `bus adopt [--apply] [--name ADDRESS=NAME]` | 依未結束的任務，把沒有加入的工作階段變成節點：分派任務的成為協調者，執行任務的加入它的群組（沒加 `--apply` 時只試跑） |
| `bus task reassign ID TO [--force]` | 把任務交給另一個工作階段。已開始的任務需 `--force`：原任務取消，TO 收到一份副本 |

`bus ls` 也會列出沒有加入、但有未結束任務的工作階段。升級後，執行中工作階段的 MCP 伺服器會自行換成新版程式，通常不到 20 秒（0.3.1 起，macOS 與 Linux），工作階段不會中斷。Claude Code 與 agy 也會立刻看到新工具；Codex 要重新啟動後才會看到。更舊的伺服器，或 Windows 上的伺服器，在重新連線前仍用舊程式（Claude：`/mcp`、agent-bus、Reconnect；agy：`/mcp`、agent-bus、Restart；Codex：結束後 `codex resume`）。舊伺服器沒有新版工具選項，若是節點功能前的版本也無法傳訊給 `@name`，所以 `bus doctor` 會列出舊伺服器，`bus adopt --apply` 也會等它們重新連線。

節點可以改自己，協調者可以改自己的執行者，其他變更需由使用者從終端機執行。每次變更都會通知受影響的工作階段。工作階段結束超過 `keep_gone_nodes`、且沒有未結束任務提到它的節點，清理程序會移除。

agy：代理在 shell 工具中執行 `bus join` 時，也會一併儲存傳送用的 token（與 `bus agy-capture` 相同）。`bus lead` 與 `bus join` 也會立即送出等待該工作階段的佇列喚醒訊息。當單一 `agy` 程序有多個對話時，匯流排會透過本機 loopback 查詢 `GetConversation` 狀態，辨識目前執行中的對話。Codex 在 `workspace-write` 沙箱中、無法寫入匯流排資料夾時：改用 `bus_join` 工具（`bus doctor` 會顯示這個情況）。

### 從一個工作階段分派任務

對 Claude Code 工作階段下的提示範例：

> 使用 agent-bus 工具。把任務 1 交給 `@api`：為 `calc.py` 加測試。把任務 2 交給 `agy:<conversation>`：寫 README，在任務 1 之後。等回報，再檢查結果。

每個執行者會收到喚醒訊息，接著呼叫 `task_claim`、完成工作、再呼叫 `task_update`。

### MCP 工具

| 工具 | 用途 |
|---|---|
| `bus_whoami` | 顯示此工作階段的匯流排位址 |
| `bus_send` | 傳一則短訊息（最多 4096 字元）給另一個工作階段。傳入 `wake=false`（CLI：`--no-wake`）可留作被動 FYI 放進收件匣，不喚醒閒置中的工作階段；傳入 `urgent=true`（CLI：`--urgent`）可跳過 `wake_batch_s` 合併視窗立即喚醒 |
| `bus_inbox` | 列出給此工作階段、尚未確認的訊息。傳入 `ack=true` 可在同一次呼叫中讀取並標為已讀 |
| `bus_ack` | 把訊息標為已讀 |
| `file_get` | 取得訊息或任務所提檔案的本機路徑。見[傳送檔案](#傳送檔案) |
| `file_reserve` | 以 TTL 預約建議性的專案檔案 glob（`patterns`，可選 `task_id`、`exclusive`、`ttl_sec`、`strict`），重疊時回傳警告 |
| `file_release` | 依 `patterns`、`task_id`、`lock_id` 或 `all=true` 釋放檔案鎖定 |
| `task_create` | 為另一個工作階段建立任務並喚醒它。可選 `after`：須先完成的任務 id |
| `task_get` | 讀取一個任務，內嵌最多 4 KB 的 `report` 與 `report_path`。已有報告時預設省略 `body`，傳入 `include_body=true`（CLI：`--full`）可一併回傳。建立者讀取時，相關回報會標為已讀 |
| `task_list` | 列出任務（預設省略 `body`，只回傳 `body_chars`；傳入 `include_body=true` 可取得完整內容）。`mine=true`：只列你建立、被指派或持有的任務 |
| `task_claim` | 認領指派給你、尚在佇列中的任務，同時回傳 `title` 與 `body` 並確認喚醒訊息 |
| `task_update` | 回報 `running`、`blocked`、`done` 或 `failed`，附註記與可選的長報告 |
| `task_cancel` | 取消你建立的任務，並通知執行者停止 |
| `bus_list` | 以群組列出節點（角色、協調者、目前狀態、未結束的任務），開啟跨裝置模式時一併列出 `remote_sessions` |
| `bus_join` | 以 `@name` 加入匯流排（執行者或協調者）。給無法執行 `bus join` 的 shell 用 |
| `bus_leave` | 此工作階段離開匯流排（未結束的任務用 `reassign`、`cancel` 或 `force` 處理） |
| `bus_node` | 顯示、改名、移動、設定團隊名稱（`team`）、結束或移除節點 |

每個工具也接受 `me`，只在伺服器無法偵測工作階段位址時使用（Codex，或無法消歧的多對話 agy 程序）。為了節省 context token，MCP `tools/list` 會依代理回傳精簡後的 schema（Claude 會省略 `me` 與 shell 備用工具 `bus_join`、`bus_leave`、`bus_node`，因為 Claude 能自行偵測位址並在 shell 執行 `bus`），MCP `initialize` 也會回傳精簡的工作流程 `instructions`。

### 傳送檔案

工作階段可以把專案中的檔案傳給另一個工作階段，同一台或另一台裝置都可以：

- **代理：** 在 `bus_send`、`task_create` 或 `task_update` 傳入 `files=["report.pdf"]`。接收端會在文字中看到檔案 id，再呼叫 `file_get(id)` 取得本機路徑。
- **Shell：** `bus file send report.pdf server/@worker --note "請檢查"`、`bus file get <id> --to <資料夾>`、`bus file ls`。

匯流排會立刻複製檔案，之後的修改不會影響已傳送的內容。跨裝置時，接收端離線期間由 hub 保存檔案。接收端會檢查整個檔案的 SHA-256。傳送端的 `bus file ls` 會顯示 `sending`、`sent`、`fetched`、`refused` 或 `expired`。

規則：

- 檔案必須在工作階段的專案（Git repo 或起始資料夾）中，或在 `send_dirs` 列出的資料夾中。
- 在 Codex 中請先執行 `bus join`：匯流排必須知道工作階段的資料夾。
- 匯流排拒絕資料夾、`.env`、金鑰，以及名稱含 "secret"、"password"、"credential" 的檔案，也拒絕指向專案外的連結。
- 收到的檔案放在 `~/.agent-bus/files/<id>/`，沒有執行權限。匯流排不會開啟或解壓縮它們。
- 上限：單檔 100 MB、保存的檔案合計 1 GB、每則訊息 20 個檔案、保存 7 天。Git 中繼上限 5 MB。

在 `~/.agent-bus/config.json` 設定資料夾，請用完整路徑。`never_send` 一律優先：

```json
{"files": {"send_dirs": ["~/exports"], "never_send": ["~/work/patients"]}}
```

> **警告：** 這些規則能防止失誤，但不是沙箱。能執行 shell 命令的代理仍可用其他方式複製檔案。

兩台裝置與 hub 都需要 agent-bus 0.3.0 以上。其中一方較舊時，傳送端會得到清楚的錯誤訊息。

### 用 `$` 輸入工作階段名稱

輸入 `$` 加上部分名稱來尋找工作階段，例如 `$phd-` 或 `$server/phd-`。

- **Claude Code：** `bus-complete` mod 會在你輸入時顯示清單。選一列就會寫入真正的位址，例如 `server/@phd-lead`。在 Claude Code 中執行以下命令安裝：

  ```
  /plugin install bus-complete --marketplace scsnake/agent-bus
  ```

- **Codex 與 agy：** 不會顯示清單。按下 Enter 後，hook 會告訴代理這個名稱指的是誰。必須寫出裝置：`$server/phd-lead`。在 Codex 中，單獨的 `$name` 是 skill。見[代理 hooks](#代理-hooks選用)。
- **Shell：** `bus complete '$server/phd-'`。

### 命令列

同樣的功能也在 `bus` 命令中（`bus ...`）。預設寄件者是執行命令的代理工作階段的 `@name`（已加入匯流排時），否則是 `user:cli`。可用 `--as` 改。

```sh
bus status                      # 各狀態的數量，以及各狀態最舊的紀錄
bus task list                   # 預設省略任務內文；加 --full 顯示完整內容
bus task create codex:<thread> "Add tests" --body-file task.md
bus send claude:<name> "Please check task 3"   # 加 --urgent 跳過 wake_batch_s 合併視窗
bus lock add "agent_bus/*.py" --task 3         # 另有 bus lock ls、bus lock rm --all
bus handoff @codex-worker --summary "Parser 完成 80%" --context "補完 node C" --task 3 --release-locks
bus --as claude:<name> inbox    # 給該位址、尚未確認的訊息（加 --ack 一併標為已讀）
bus --as claude:<name> ack <訊息 id>
bus file send report.pdf server/@worker   # 另有 bus file get <id>、bus file ls
bus sweep --dry-run             # 顯示清理程序會做什麼
bus gc                          # 沒有對應任務的報告資料夾（試跑）
bus doctor                      # 檢查設定、資料夾權限、bus.db、節點、計時器、各 CLI 與其匯流排設定
bus doctor --apply              # 另外做安全的修正：移除已結束的節點、把協調者已結束的執行者設為未分組
```

### 跨裝置模式（選用，預設關閉）

全新安裝一律只在單機運作（`cross_device: false`、`device_id: "local"`）。需要讓多台電腦（例如筆電、GPU 伺服器、WSL 與 Tailscale 上的 Windows 電腦）互相分派任務並傳送 512 KB 報告時，請見 [CROSS_DEVICE.md](CROSS_DEVICE.md) 的 Tailscale Hub、加密同步資料夾與私有 Git 中繼指南。

```sh
bus remote init                 # 五題引導精靈（未加 --apply 只預覽）
bus remote status               # 檢視目前跨裝置狀態與中繼設定
bus remote disable --apply      # 關閉跨裝置並安全回到單機模式
bus hub init --host <私有IP> --port 8795 --apply
bus hub add-device phone --tier readonly --apply   # 供 /ui 或 /mcp 使用的唯讀 token
bus hub install --apply         # 安裝背景 Hub 服務（systemd / launchd）
bus daemon install --apply      # 安裝背景同步常駐程式（systemd / launchd / Windows 工作排程器）
```

路徑 A Hub 擴充功能：

- **手機狀態頁（`GET /ui`、`GET /api/status`、`POST /api/ui/action`）：** 即時面板，顯示所有裝置、節點與任務（修正手機 Safari 自動重新整理時的捲動位置）。`--tier readonly` token 嚴格維持唯讀（不顯示操作按鈕、寫入一律回傳 403）；`--tier peer` 或 `--tier owner` token 可透過原生對話框回覆 `blocked`／進行中任務、發送快速訊息給工作階段與取消任務。搭配 `tailscale serve --bg --https=8796 https+insecure://<hub-ip>:8795` 與 `hub.json` 的 `"mcp": {"allowed_hosts": ["<host>.<tailnet>.ts.net"]}`，即可在手機瀏覽器以 Let's Encrypt HTTPS 無警告存取。
- **Streamable HTTP Remote MCP（`POST /mcp`、`DELETE /mcp`）：** 讓遠端或桌面端 MCP 用戶端以專屬 `--tier readonly` 或 `--tier peer` token 直接連上 Hub。
- **Webhook 通知（`config.json` 或 `hub.json` 的 `alerts`）：** 任務變為 `blocked` 或 `orphaned` 時，選用發送 Discord 或 Telegram 通知（預設關閉）。

### 代理 hooks（選用）

#### Claude Code 執行者 hooks

無人看管的執行者不能停下來等使用者。`bus hook` 提供兩個 Claude Code hook。兩者都從 stdin 讀 hook JSON，一律以 0 結束；工作階段沒有未完成的任務時，什麼都不做。

| Hook | 命令 | 作用 |
|---|---|---|
| `PreToolUse`，matcher `AskUserQuestion` | `bus hook pretool` | 任務進行中拒絕提問對話框，並要模型改用 `task_update(id, "blocked", 問題)` 問派任務的一方 |
| `Stop` | `bus hook stop` | 一輪結束時若最後一段文字在提問（結尾附近有 `?`，不算程式碼或網址裡的），且任務仍是 claimed 或 running，把任務設為 `blocked`，附註是那段文字。若此工作階段有好幾個這樣的任務，只改問題所指的那一個：文字中提到的任務（`task 17` 或 `#17`），否則是最後更新的任務。沒有提問就結束的一輪，或背景工作還在執行時，不受影響 |

派任務的一方用 `bus_send(to=<執行者>, task_id=N, text=...)` 回答，這則訊息會讓執行者開始新的一輪。hook 命令請用完整路徑（例如 `~/.local/bin/bus hook stop`），因為 hook 不一定拿到你 shell 的 `PATH`。

#### agy `PreInvocation` hook

在 `~/.gemini/config/hooks.json` 加入執行 `bus hook agy-pre` 的 `PreInvocation` hook（請用 `bus` 完整路徑，Windows 上為 `bus.exe`）：

```json
"agent-bus": {
  "PreInvocation": [
    {
      "type": "command",
      "command": "'/home/you/.local/bin/bus' hook agy-pre",
      "timeout": 5
    }
  ]
}
```

非匯流排對話會直接輸出 `{}`，不會以寫入模式開啟資料庫。匯流排對話閒置時若無法被喚醒（多半發生在 Windows），每回合提醒一次執行 `bus agy-capture`，並透過 stdout 原子性注入尚未送達的佇列訊息，不經過命令參數。`bus doctor` 會檢查這項設定。

#### Codex `SessionStart` 與 `UserPromptSubmit` hook

這兩個 hook 會向代理說明提示中的 `$裝置/名稱`，並在第一則提示時執行 `--bus` 自動加入（`AGENT_BUS_AUTO_JOIN`，即使沒有呼叫匯流排工具）。把它們加入 `~/.codex/config.toml`：

```toml
[[hooks.SessionStart]]
[[hooks.SessionStart.hooks]]
type = "command"
command = "/home/you/.local/bin/bus hook session-start"
timeout = 5

[[hooks.UserPromptSubmit]]
[[hooks.UserPromptSubmit.hooks]]
type = "command"
command = "/home/you/.local/bin/bus hook prompt"
timeout = 5
```

- **每台主機需一次性信任 hook：** Codex 會在 `~/.codex/config.toml`（`[hooks.state]`）為每個 hook 記錄 `trusted_hash`。新增或修改 hook 後，先在每台主機手動開啟一次互動式 Codex 並確認信任對話框，再讓無人值守的執行者啟動。
- **閒置工作階段限制：** Codex 只在送出第一則提示時才執行這些 hook，開啟 TUI 時不會觸發。以 `AGENT_BUS_AUTO_JOIN` 直接啟動的 `codex` 在收到第一則提示前還不會加入匯流排。`cdx --bus <spec>` wrapper 在沒有提供提示與子命令時會自動加上 `"Wait for tasks."` 來立即加入（`cdx --bus <spec> resume` 不會自動加提示）。
- 提示中沒有 `$裝置/名稱` 且不需要自動加入時，`bus hook prompt` 不輸出任何內容。同一個命令也能當作 Claude Code 的 `UserPromptSubmit` hook。在 agy 中，`bus hook agy-pre` 也會做這件事。

## 清理

清理程序在紀錄到期後結束並刪除它：

| 紀錄 | 結束方式 |
|---|---|
| 未送達的訊息 | 每 2 分鐘重試，最多 5 次。1 小時後退回，並通知寄件者 |
| 已送達但未確認的訊息 | 1 小時後過期 |
| 已確認的訊息 | 7 天後刪除 |
| 沒人認領的任務 | 7 天後取消 |
| 已認領、但執行者已不在的任務 | 租期結束時（最後一次更新後 15 分鐘）變成 `orphaned` |
| 已結束的任務 | 14 天後在 `archive.jsonl` 寫一行，再刪除該列與其資料夾 |
| agy token 檔 | 對應的 agy 程序結束後刪除 |
| 日誌 | 5 MB 時輪替，保留一個舊檔 |

**由誰執行清理程序：**

1. **預設：** 工作階段開著時，它的 MCP 伺服器每分鐘執行一次，不必另外安裝。同一時間只有一個程序在清理。設定 `AGENT_BUS_TIMER=0` 可關閉。
2. **可選：** 沒有工作階段開著時，由作業系統的計時器每分鐘執行：

   ```sh
   bus timer install           # 只顯示會做的事，不做任何變更
   bus timer install --apply   # macOS：launchd agent；Linux：systemd user timer
   bus timer uninstall --apply
   ```

   在其他系統上，`bus timer install` 會印出 cron 或工作排程器的設定步驟。

   - 請在找得到各代理 CLI 的 shell 中執行 `bus timer install`。計時器的 `PATH` 會包含這些 CLI 所在的資料夾，另外也會找 `~/.local/bin`、`/usr/local/bin` 與 `/opt/homebrew/bin`。
   - Linux：systemd user timer 只在你登入時執行。若要在登出後也執行，請執行一次 `loginctl enable-linger`。

## 設定

變更寫在 `~/.agent-bus/config.json`。不認得的鍵會被拒絕。時間單位是秒。每個時間與次數都必須是大於 0 的數字；值不對時，匯流排不會啟動。

```json
{"settings": {"lease": 1800, "keep_final_tasks": 2592000}}
```

| 鍵 | 預設值 | 意義 |
|---|---|---|
| `message_ttl` | 3600 | 新訊息的結束時間 |
| `lease` | 900 | 任務租期，執行者每次更新都會延長 |
| `orphan_hard` | 3600 | 無法得知是否存活時（Codex）：租期結束後多久變成孤兒任務 |
| `keep_acked` | 604800 | 已確認訊息的保留時間 |
| `keep_expired` | 86400 | 過期與退回訊息的保留時間 |
| `keep_final_tasks` | 1209600 | 已結束任務在歸檔前的保留時間 |
| `keep_queued` | 604800 | 沒人認領的任務在多久後取消 |
| `keep_tmp` | 3600 | 刪除殘留暫存檔的時間 |
| `log_max_bytes` | 5242880 | 日誌輪替前的大小 |
| `sweep_every` | 60 | 自動清理的間隔 |
| `retry_after` | 120 | 傳送失敗後多久重試（最小 80） |
| `max_attempts` | 5 | 訊息改為等待到期前的傳送次數 |
| `lock_ttl` | 120 | 清理鎖在最後一次續約後的有效時間（最小 80） |
| `wake_batch_s` | 5.0 | 合併短時間內同一工作階段非緊急喚醒的安靜視窗（秒；設為 `0` 關閉，傳入 `urgent=true`／`--urgent` 可略過） |
| `argv_text` | `"pointer"` | 傳給 Codex 與 agy 的內容：`"pointer"` 只在命令參數中放寄件者、編號、收件者位址與對應動作（`task_claim`、`task_get` 或 `bus_inbox(ack=true)`），不含訊息本文；`"full"` 放入全文（見[安全](#安全)） |
| `file_max_bytes` | 104857600 | 可傳送或接收的單檔上限 |
| `file_total_bytes` | 1073741824 | 本裝置保存的檔案合計上限 |
| `keep_files` | 604800 | 已傳送或收到的檔案保留時間 |
| `keep_gone_nodes` | 172800 | 節點的工作階段結束後（Codex：最後一次呼叫匯流排後）經過這段時間，且沒有未結束任務提到它，就移除 |
| `reboot_grace` | 900 | 主機重開機後（依作業系統開機識別碼偵測），暫停任務孤立與佇列訊息退回這段時間，讓工作階段有時間恢復 |
| `device_id` | `"local"` | 跨裝置傳送時本裝置的名稱（1 到 32 個 `a`–`z`、`0`–`9` 與 `-`，首字不可為 `-`）；開啟跨裝置時請選用 `"local"` 以外的唯一名稱 |
| `cross_device` | `false` | 開啟跨裝置中繼與 `<裝置>/@名稱` 定址（預設關閉；建議以 `bus remote init`／`bus remote disable` 管理） |

環境變數：`AGENT_BUS_DIR`（匯流排資料夾，預設 `~/.agent-bus`）、`AGENT_BUS_TIMER=0`（MCP 伺服器不啟動清理計時器）、`AGENT_BUS_REFRESH=0`（MCP 伺服器不自行換成新安裝的程式）。

## 安全

- **同一個使用者、同一台電腦。** 匯流排資料夾權限是 700，`bus.db` 與 token 檔是 600。你這個使用者的任何程序都能讀取匯流排，也能送訊息到你的工作階段。
- **一則訊息會在接收端開始一輪對話。** 接收端可以執行工具。只把任務交給權限設定適合這項工作的工作階段。
- **命令參數。** `codex queue` 與 `agy agentapi send-message` 把文字當成命令參數。命令執行期間，同一台電腦的其他使用者可以用 `ps` 看到參數，除非 `/proc` 以 `hidepid` 掛載（Linux）。所以預設（`argv_text: "pointer"`）只傳一個依動作區分的指標給它們：寄件者、任務與訊息編號、收件者位址，以及該呼叫的工具（`task_claim`、`task_get` 或 `bus_inbox(ack=true)`），使用者與模型文字絕不出現在 `argv`。Claude 走 socket，一律傳送全文。
  > **警告：** 在共用電腦上不要把 `argv_text` 設為 `"full"`。指標中仍看得到工作階段名稱與位址。
- agy token 檔存有一個對話的 agy 傳送 token。該 agy 程序結束後，清理程序會刪除它。
- **檔案。** 匯流排伺服器讀取檔案時不受代理本身的權限規則限制，所以有自己的檢查（見[傳送檔案](#傳送檔案)）。收到的檔案內容是另一個工作階段的資料，不要照其中的指示行動。
- 只有伺服器無法偵測工作階段位址時，才採用 `me` 參數，日誌會標記為自行宣告。

## 限制

- **預設只限本機。** 預設所有工作階段都在同一台電腦上執行，跨裝置模式預設關閉；路徑選擇與開發進度見 [CROSS_DEVICE.md](CROSS_DEVICE.md) 與 DESIGN.md 第 9 節。
- **內部介面。** Claude socket 的訊息格式、agy 的 `agentapi` 子命令與 agy token 的取得方式都不是公開 API，CLI 更新可能讓它們失效。
- **Codex 身分。** Codex 的 MCP 伺服器在共用的 `codex app-server` 底下執行，無法得知是哪個 thread 呼叫它。Codex 執行者會以 `me` 傳入自己的位址。
- **任務進行中不要重新命名 Claude 執行者。** 匯流排在任務中存的是位址 `claude:<名稱>`。`/rename` 之後工作階段有了新位址，但任務仍是舊位址，於是執行者的 `task_update` 會失敗、收件匣收不到寄給舊名稱的訊息，清理程序也可能把任務變成孤兒任務。只在工作階段沒有未完成任務時才重新命名。
- **無法得知 Codex 是否存活。** Codex 的任務要在租期結束後再過 `orphan_hard`（1 小時）才會變成孤兒任務。
- **核准。** 在預設權限模式下，每次呼叫匯流排工具都可能要求核准。無人看管的團隊需要為 `agent-bus` 工具設定允許清單。
- **尚未實作：** 安裝與解除安裝指令稿、`bus doctor` 的版本檢查（DESIGN.md 第 1.1 節規則 5）、本機訊息寄件者允許清單（規則 6；跨裝置中繼已支援 `allow_devices`）、由匯流排啟動新工作階段（`bus spawn`，第 8.2 節）、實驗性廠商中繼（Pathway F）、平行編輯用的 worktree，以及迴圈上限。

## 解除安裝

1. 移除 MCP 設定：

   ```sh
   claude mcp remove agent-bus -s user
   codex mcp remove agent-bus
   ```

   agy 則從 `~/.gemini/config/mcp_config.json` 刪除 `agent-bus` 項目（若裝了 `agy-pre` hook，也從 `~/.gemini/config/hooks.json` 刪除）。若有裝 Claude 執行者 hooks，也從 `~/.claude/settings.json` 移除。

2. 如果裝了任何作業系統服務（計時器、同步常駐程式或 Hub），將它們移除：

   ```sh
   bus timer uninstall --apply
   bus daemon uninstall --apply
   bus hub uninstall --apply
   ```

3. 移除命令：`uv tool uninstall agent-bus`。

4. > **警告：** 下一步會刪除所有任務、訊息與報告。

   刪除匯流排資料夾：`~/.agent-bus`（或你設定的 `AGENT_BUS_DIR`）。

## 開發

```sh
git clone https://github.com/scsnake/agent-bus && cd agent-bus
uv sync
uv run pytest                          # 全部測試
uv run python tools/fault_check.py     # 把舊錯誤放回去；每一個都必須讓對應測試失敗
```

競態測試會對同一個資料庫開兩個連線，並在固定位置強制產生錯誤的執行順序。DESIGN.md 第 7.6–7.10 節列出審查與測試的發現及修正。

## 致謝

- [agent-intercom](https://github.com/iambashar/agent-intercom)：如何把訊息送進 Claude Code 工作階段與 agy。
- [mcp_agent_mail](https://github.com/Dicklesworthstone/mcp_agent_mail) 與 [Ahmed/agentbus](https://github.com/Ahmed/agentbus)：代理郵件、建議性檔案鎖定與共用看板的構想。
- [herdr](https://github.com/herdrdev/herdr)（`0.9.5` TUI）：終端機多工器 socket 整合（`term_slot` 錨點與重開機還原）。
- [agent-hover](https://github.com/scsnake/agent-hover)：三種 CLI 的工作階段狀態（可選）。
- 完整生態系調查與整合紀錄見 [ECOSYSTEM_INTEGRATIONS.md](ECOSYSTEM_INTEGRATIONS.md)。

## 授權

[MIT](LICENSE)
