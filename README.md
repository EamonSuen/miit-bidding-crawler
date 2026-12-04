# miit-tenders

面向工信部通信工程建设项目招标投标管理信息平台（`https://txzbgl.miit.gov.cn`）的公告采集与结构化清洗工具，支持全量**中标信息**（中标候选人公示 / 中标结果公示 / 中标业绩公示）与**招标信息**（招标公告 / 资格预审公告 / 招标终止公告），输出无损原始数据及含完整公告正文（`full_text`）的结构化数据集。

> 提示：列表翻页时的滑块验证需在弹出的浏览器窗口中手动完成，请保持单窗口翻页；随时按 `Ctrl+C` 可中断并自动保留断点。

## 数据下载与引用

- **GitHub Release** [`data-2026-12-03`](https://github.com/EamonSuen/miit-tenders/releases/tag/data-2026-12-03)。公开附件为 [`miit-telecom-procurement-raw-2026-12-03.tar.zst`](https://github.com/EamonSuen/miit-tenders/releases/download/data-2026-12-03/miit-telecom-procurement-raw-2026-12-03.tar.zst)（约 769 MB）。
- **Zenodo** 已公开发布[数据集 1.0.0](https://doi.org/10.5281/zenodo.24788563)，附件为 [`miit-telecom-procurement-raw.tar.gz`](https://zenodo.org/records/24788563/files/miit-telecom-procurement-raw.tar.gz?download=1)（约 2.44 GB）。

引用此数据快照时可使用以下引文。

> Sun, Y. (2026). *China MIIT Telecommunications Procurement Notices* (Version 1.0.0) [Data set]. Zenodo. [10.5281/zenodo.24788563](https://doi.org/10.5281/zenodo.24788563)

归档中的公告发布日期为 **2011-11-05 至 2026-12-02**，其中 47 份详情的发布日期为空或无法解析。原始文件采集于 **2026-12-01 至 2026-12-03**（UTC+8）。两个压缩包包含相同的原始 JSON、JSONL 和目录结构。

| 压缩包内目录 | 文件内容 |
| --- | --- |
| `details/` | 373,013 份公告详情 JSON，按六个栏目和 UUID 前缀分目录存放 |
| `lists/` | 6 份列表响应 JSONL，每个栏目一份 |
| `dictionaries/` | 3 份接口字典快照 JSON |

下载 GitHub 的 `.tar.zst` 文件后，安装 `zstd` 并执行以下命令。

```bash
mkdir miit-raw-snapshot && zstd -dc miit-telecom-procurement-raw-2026-12-03.tar.zst | tar -xf - -C miit-raw-snapshot
```

GitHub 附件 SHA-256 为 `86580e2299a29bad4653ec9047a4e7f817a69a90388fdff771259dc78219fcd9`。

下载 Zenodo 的 `.tar.gz` 文件后，执行以下命令。

```bash
mkdir miit-raw-snapshot && tar -xzf miit-telecom-procurement-raw.tar.gz -C miit-raw-snapshot
```

Zenodo 附件 MD5 为 `c229a9656c10bfbb0784bf56ccfaf780`。

---

## 一、环境准备

克隆仓库并进入项目目录：

```bash
git clone https://github.com/EamonSuen/miit-tenders.git
cd miit-tenders
```

项目支持 Python 3.11 及以上版本。以下命令使用 `uv` 创建 Python 3.12 环境：

```bash
uv venv --python 3.12
uv pip install --python .venv/bin/python -e ".[dev]"
```

> 默认复用本机已安装的 Google Chrome（`--channel chrome`）。如需使用 Playwright 内置 Chromium，先运行 `.venv/bin/playwright install chromium`，并在命令中追加 `--channel chromium`。

---

## 二、采集流程（双终端并行）

采集拆分为**两个同时进行的步骤**：终端 1 负责翻页采集列表索引与 UUID，终端 2 持续监听 SQLite 新入库记录并同步拉取完整公告正文（两个进程使用独立的 Chrome 配置目录，互不干扰）。

### 步骤 1（终端 1）：采集列表索引

根据要抓取的内容选择对应命令（`--max-pages 0` 表示自动从断点续采至末页）：

```bash
# ===== 一、中标信息 =====
# 顺序采集中标全部 3 类（中标候选人公示 -> 中标结果公示 -> 中标业绩公示）
.venv/bin/miit-tenders assist --target award --list-only --page-size 1000 --max-pages 0

# 1) 中标候选人公示
.venv/bin/miit-tenders assist --target candidate_publicity --list-only --max-pages 0

# 2) 中标结果公示
.venv/bin/miit-tenders assist --target result_publicity --list-only --max-pages 0

# 3) 中标业绩公示
.venv/bin/miit-tenders assist --target performance_publicity --list-only --max-pages 0

# ===== 二、招标信息 =====
# 顺序采集招标全部 3 类（招标公告 -> 资格预审公告 -> 招标终止公告）
.venv/bin/miit-tenders assist --target bid --list-only --max-pages 0

# 4) 招标公告
.venv/bin/miit-tenders assist --target bid_bulletin --list-only --max-pages 0

# 5) 资格预审公告
.venv/bin/miit-tenders assist --target prequalification --list-only --max-pages 0

# 6) 招标终止公告
.venv/bin/miit-tenders assist --target termination --list-only --max-pages 0

# ===== 三、全量（中标 + 招标全部 6 类） =====
.venv/bin/miit-tenders assist --target all --list-only --max-pages 0
```

#### 调整每页条数（`--page-size`，上限 `1000`）

站点默认每页返回 `15` 条，可通过 `--page-size N`（兼容旧别名 `--list-limit N`）自定义每页条数，支持 `1`～`1000`（设为 `0` 或省略则保持站点默认 `15` 条）：

```bash
# 示例：每页采集 1000 条（中标候选人公示）
.venv/bin/miit-tenders assist --target candidate_publicity --list-only --page-size 1000 --max-pages 0

# 也可设为其他数值，例如 100 / 300 / 500
.venv/bin/miit-tenders assist --target bid_bulletin --list-only --page-size 500 --max-pages 0
```

- **断点续采**：切换页大小时，程序按已覆盖的记录范围换算续采起点。遇到服务端响应体超限时，程序缩小页大小并分段重试，仍超限的最小分片会记录为跳过。
- **服务端为准**：若服务端实际返回的 `pageSize` 小于请求值，程序会自动同步为服务端返回的值继续运行。

#### 按发布日期分段采集

```bash
.venv/bin/miit-tenders assist --target candidate_publicity --list-only \
  --start-date 2026-01-01 --end-date 2026-12-31 --max-pages 0
```

### 步骤 2（终端 2，与步骤 1 同时运行）：同步拉取公告全文

在另一个终端中启动 `details --follow`，边翻页边补齐公告正文。基准设置为串行、请求间隔 `0.8`～`1.2` 秒，运行中会按服务端响应调整节奏。仅需补采当前队列时，可省略 `--follow` 并保留 `--limit 0`。

```bash
# 持续监听并拉取全部新增公告全文（推荐，可配合终端 1 任意栏目）
.venv/bin/miit-tenders details --target all --limit 0 --follow

# 按大类监听拉取
.venv/bin/miit-tenders details --target award --limit 0 --follow                   # 全部中标信息
.venv/bin/miit-tenders details --target bid --limit 0 --follow                     # 全部招标信息

# 按单个子栏目监听拉取
.venv/bin/miit-tenders details --target candidate_publicity --limit 0 --follow     # 中标候选人公示
.venv/bin/miit-tenders details --target result_publicity --limit 0 --follow        # 中标结果公示
.venv/bin/miit-tenders details --target performance_publicity --limit 0 --follow   # 中标业绩公示
.venv/bin/miit-tenders details --target bid_bulletin --limit 0 --follow            # 招标公告
.venv/bin/miit-tenders details --target prequalification --limit 0 --follow        # 资格预审公告
.venv/bin/miit-tenders details --target termination --limit 0 --follow             # 招标终止公告
```

#### 多 IP 并行全文补采（可选，`--links`）

出口链接文件支持 VLESS（`vless://`）和 Shadowsocks（`ss://`），每行一条，`#` 开头为注释。

```bash
# links.txt 可放在项目根目录，文件已被 .gitignore 忽略
.venv/bin/miit-tenders details --target all --limit 0 --follow --links links.txt

# 也可以省略 --links：自动读取 ./links.txt 或 ./config/links.txt
.venv/bin/miit-tenders details --target all --limit 0 --follow
```

- 自动用 `tools/xray/xray` 起一个多端口出口网关（首次缺失会自动下载），每条链路对应独立的 SOCKS5 端口（默认 `21000` 起，HTTP 端口为 `+1000`）；启动后逐条探测出口 IP，只把可用链路投入采集。
- 每条可用链路拉起一个 `details` 工作进程，各自使用独立浏览器配置目录与出口 IP；`--workers N` 可只启用其中 N 条。
- **下载前**：多个工作进程通过 SQLite 原子领取任务并持有租约。程序按 `(category, subtype, uuid)` 识别公告，发现该栏目已有对应文件时直接更新状态。
- **下载后**：落盘与标记一次完成；接口未返回正文、服务端 5MB 超限等记录写入**持久跳过**标记，后续运行与其他进程都不会重复下载（`--retry-skipped` 可重置）。
- **异常恢复**：Ctrl+C 或进程崩溃会释放/过期租约，任务自动回到队列；`--reconcile` 可做一次全量对账，修复「库标记已采但文件缺失」与「文件已存在但库未标记」。
- `--keep-gateway` 在补采结束后保留网关，供其他程序继续复用；不加时网关随本次补采一起启动/停止，链接集合变化会自动按新链接重启。

#### 补采队列与恢复

- 工作进程按发布时间从新到旧分批领取任务。多进程模式的领取租约为 300 秒，进程异常退出后，未完成任务可在租约到期后重新领取。
- 临时失败的任务按退避时间重试。持续失败或服务端明确拒绝返回的记录会标记跳过，可用 `--retry-skipped` 重新尝试。
- 独立直连补采可用 `--direct`。并行补采可用 `--with-direct` 加入本机直连节点。只剩单个工作节点时默认自动调整并发与节奏，可用 `--no-solo-boost` 关闭。

网关也可单独启动，给任意程序做 IP 分流：

```bash
.venv/bin/miit-tenders egress up --links links.txt   # 启动（每条链路一组端口）
.venv/bin/miit-tenders egress status --probe         # 查看各链路出口 IP
.venv/bin/miit-tenders egress down                   # 停止

curl --proxy socks5h://127.0.0.1:21000 https://ipinfo.io/ip
export ALL_PROXY=socks5h://127.0.0.1:21001          # 或改用 HTTP 代理 127.0.0.1:21101
```

> 网关配置（内含链接密钥）写在 `data/state/egress/`，运行日志在 `logs/egress.log`，均已被 `.gitignore` 忽略；链接文件路径也可用 `MIIT_EGRESS_LINKS` 环境变量指定。

---

## 三、数据清洗与进度查看

### 结构化清洗与导出（`clean`）

```bash
# 清洗全部已采集公告并导出 SQLite / CSV / Parquet / Excel
.venv/bin/miit-tenders clean

# 仅清洗中标信息 / 仅清洗招标信息
.venv/bin/miit-tenders clean --category award
.venv/bin/miit-tenders clean --category bid

# 仅清洗指定子栏目（示例）
.venv/bin/miit-tenders clean --subtype candidate_publicity

# 数据量较大时跳过 Excel 生成以提速
.venv/bin/miit-tenders clean --no-xlsx
```

每次清洗都向同一个 `data/processed/` 写入结果。按栏目清洗会重写本次生成的同名文件，如需保留全量结果，请先另存。遇到历史详情归错栏目时，全量清洗会根据原始响应的公告类型校正归类。

### 查看采集进度（`status`）

```bash
.venv/bin/miit-tenders status
```

---

## 四、完整 CLI 参数速查

### 全局参数（放在子命令之前）

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--root PATH` | 自动定位 | 项目根目录路径（默认向上查找 `pyproject.toml` 所在目录） |
| `-v` / `--verbose` | 关闭 | 输出 `DEBUG` 级详细运行日志到 `logs/miit_tenders.log` |

### 步骤 1：`assist` 参数

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--target TARGET` | `award` | 采集目标：`all` / `award` / `bid` / 单个或多个逗号分隔子栏目：`candidate_publicity`、`result_publicity`、`performance_publicity`、`bid_bulletin`、`prequalification`、`termination` |
| `--list-only` | 关闭 | 仅采集列表索引与 UUID，不逐条点击详情（配合步骤 2 `details --follow` 使用） |
| `--page-size N`（别名 `--list-limit N`） | `0` | 自定义每页条数；`0` 为站点默认 `15`，最大 `1000`（上限由 `src/miit_tenders/collector/pagination.py` 的 `MAX_PAGE_SIZE` 控制，实际值以服务端返回为准） |
| `--max-pages N` | `20` | 每个子栏目本次最多采集页数；设为 `0` 表示采至末页 |
| `--start-page N` | `1` | 手动指定起始页码（传入 `> 1` 时按补采模式运行，仅重试当前页） |
| `--no-resume` | 关闭 | 忽略 SQLite 历史断点，强制从 `--start-page` 重新开始 |
| `--start-date YYYY-MM-DD` | 空 | 按发布开始日期筛选（需与 `--end-date` 同时传入） |
| `--end-date YYYY-MM-DD` | 空 | 按发布结束日期筛选（需与 `--start-date` 同时传入） |
| `--all-validity` | 关闭 | 显式勾选页面“全部”有效期并点击查询 |
| `--channel NAME` | `chrome` | 浏览器通道：`chrome`（复用系统 Chrome）或 `chromium`（Playwright 内置） |
| `--profile-name NAME` | `default` | 浏览器持久化配置目录名（保存在 `data/browser_profile/`） |
| `--window-pos X,Y` | 空 | 浏览器窗口初始屏幕坐标，如 `20,40` |
| `--window-size W,H` | `960,820` | 浏览器窗口初始宽高 |

### 步骤 2：`details` 参数

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--target TARGET` | `award` | 拉取目标：`all` / `award` / `bid` / 单个或多个逗号分隔子栏目名 |
| `--limit N` | `200` | 本次最多拉取条数；设为 `0` 表示补齐全部待采记录 |
| `--follow` | 关闭 | 持续监听模式：队列为空时不退出，定时轮询 SQLite 新入库记录（与步骤 1 并行） |
| `--poll-interval S` | `5.0` | `--follow` 模式下轮询新记录的间隔秒数 |
| `--concurrency N` | `1` | 每批并发拉取条数（默认 `1` 串行，上限 `4`） |
| `--delay-min S` | `0.8` | 每次请求后的最小间隔秒数（下限 `0.4`） |
| `--delay-max S` | `1.2` | 每次请求后的最大间隔秒数 |
| `--channel NAME` | `chrome` | 浏览器通道（`chrome` / `chromium`） |
| `--profile-name NAME` | `details-worker` | 独立浏览器配置目录名（与步骤 1 隔离，避免目录锁冲突） |
| `--proxy URL` | 空 | 单进程出口代理，如 `socks5://127.0.0.1:21000` |
| `--links PATH` | 自动发现链接文件 | VLESS 或 Shadowsocks 链接文件，启动出口网关供多个进程使用 |
| `--link URI` | 空 | 直接给出一条 VLESS 或 Shadowsocks 链接，可重复传入 |
| `--workers N` | `0` | 并行工作进程数，`0` 表示等于可用链路数 |
| `--base-port N` | `21000` | 出口网关 SOCKS5 起始端口（HTTP 端口为 `+1000`） |
| `--keep-gateway` | 关闭 | 并行补采结束后保留出口网关 |
| `--retry-skipped` | 关闭 | 重置历史上被永久跳过的公告并重新尝试 |
| `--reconcile` | 关闭 | 补采前做一次 raw 文件与状态库的双向对账 |
| `--direct` | 关闭 | 强制本机直连，忽略链接配置 |
| `--with-direct` | 关闭 | 在并行补采中加入本机直连节点 |
| `--headless` / `--headed` | 并行时默认无头 | 控制补采浏览器是否显示窗口 |
| `--solo-boost` / `--no-solo-boost` | 开启 | 控制单节点时的自动并发与节奏调整 |

### 清洗导出：`clean` 参数

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--category {award,bid}` | 全部 | 仅清洗指定大类（省略则清洗全部已采集数据） |
| `--subtype NAME` | 全部 | 仅清洗指定子栏目 |
| `--include-list-only` | 关闭 | 将仅采集列表、尚未拉取正文的记录也写入公告主表 |
| `--no-xlsx` | 关闭 | 跳过 Excel（`.xlsx`）汇总簿导出，大数据集时可提速 |
| `--no-parquet` | 关闭 | 跳过 Parquet 文件导出 |

### 出口网关：`egress` 参数

| 子命令 | 说明 |
| :--- | :--- |
| `egress up --links PATH` / `--link URI` | 启动网关：每条链路一个 SOCKS5 端口（`--base-port` 起）与一个 HTTP 端口（`+1000`），并探测出口 IP |
| `egress status [--probe]` | 查看运行状态与各链路出口 IP；`--probe` 重新探测 |
| `egress down` | 停止网关 |

> 默认采集节奏和导出作者配置也可在 `config/categories.yaml` 中统一修改。

---

## 五、目录结构与输出说明

```text
.
├── config/categories.yaml     # 栏目、接口与默认节奏配置
├── data/
│   ├── raw/                   # 列表 JSONL、详情 JSON（含 HTML）和字典快照
│   ├── state/crawl_state.db   # SQLite 去重、全文状态与断点库
│   ├── processed/             # clean 导出的结构化数据集
│   └── browser_profile/       # Playwright 持久化 Chrome 配置目录
├── logs/miit_tenders.log      # 运行日志
├── src/miit_tenders/          # 核心源码
└── tests/                     # 单元测试（.venv/bin/pytest -v）
```

### `data/processed/` 导出文件

- `structured_announcements.db`：SQLite 四张规范化表（`announcements`、`award_candidates`、`related_announcements`、`attachments`）
- `announcements_all.csv` / `announcements_award.csv` / `announcements_bid.csv` / `award_candidates.csv` / `related_announcements.csv` / `attachments.csv`（UTF-8-SIG）
- `announcements_all.parquet` / `award_candidates.parquet`（适合 pandas / DuckDB / R / Stata 分析）
- `structured_announcements.xlsx`（多工作表汇总簿）

### 核心字段

- **公告主表（`announcements`）**以 `category`、`subtype`、`uuid` 组合标识公告。字段包括 `subtype_label`、`bid_id`、`bid_package_id`、`title`、`publish_date`、`sign_date`、`project_name`、`project_code`、`operator_group`（中国移动、中国联通、中国电信、中国铁塔、中国广电、其他），以及基于 GB/T 2260（1981～2025）解析的 `province`、`city`、`county`、`adcode` 和 `region_level`。公告内容还包括招标人、代理机构、行政监督部门、公示期、第一中标候选人及报价、招标方式、预算金额、开标时间和 `full_text`（完整公告纯文本）。
- **中标候选人明细表（`award_candidates`）**可用 `subtype` 和 `announcement_uuid` 关联公告主表中的中标信息。字段包括标段、名次、候选人名称、不含税及含税报价（折算元）、税率、折扣率、中标份额、工期和项目经理。

### 开发验证

```bash
.venv/bin/pytest -q
uv build --wheel
```

---

## 六、开源协议与致谢

- 项目代码采用 [MIT License](LICENSE)。公告数据的使用和再分发许可须根据公告来源与内容另行确定。
- 行政区划映射数据源自开源项目 [yescallop/areacodes](https://github.com/yescallop/areacodes)（[CC0-1.0](https://creativecommons.org/publicdomain/zero/1.0/)）。
