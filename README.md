# 工信部通信工程建设项目招标投标管理信息平台采集与清洗工具

面向 `https://txzbgl.miit.gov.cn/#/gateway/list` 的**人机协同采集 + 无损原始落盘 + 结构化清洗**项目。完整支持**中标信息**（中标候选人公示 / 中标结果公示 / 中标业绩公示）与**招标信息**（招标公告 / 资格预审公告 / 招标终止公告），输出包含**完整公告全文（`full_text`）**与精细拆解字段的结构化数据。

> **合规与运行说明**：目标站点在进入栏目及列表翻页时会触发滑块拼图人机验证（`请拖动滑块完成拼图`）。本项目**不包含任何验证码识别、模拟拖动或绕过逻辑**，所有滑块验证均由用户在弹出的可见 Chrome 浏览器中手动完成。**实测站点不支持同 IP 多窗口并行验证，请始终使用单窗口运行**（推荐下方的「两步解耦工作流」，既无需干等详情，又零并发冲突）。唯一的请求层可选项是分页参数 `--list-limit`（见下文「减少翻页次数」），它只改变每页条数、不参与验证码处理，默认关闭。

---

## 一、环境准备

克隆仓库并进入项目目录：

```bash
git clone https://github.com/EamonSuen/miit-bidding-crawler.git
cd miit-bidding-crawler
```

使用 `uv` 创建 Python 3.12 虚拟环境并安装依赖：

```bash
uv venv --python 3.12
uv pip install --python .venv/bin/python -e ".[dev]"
```

> 默认复用本机已安装的 Google Chrome（`--channel chrome`）。如需使用 Playwright 内置 Chromium，可运行 `.venv/bin/playwright install chromium` 并在命令中追加 `--channel chromium`。

---

## 二、推荐运行流程（两步解耦：最省时间、最稳定）

由于列表翻页需要手动滑块（已优化为事件驱动，**每页仅需约 2.5～4 秒**，松手即翻下一页），而详情接口（`bidPublicityInfo` / `bidBulletinInfo`）实测**不触发滑块**且可直接返回 100% 完整正文，最推荐拆成两步运行——既可以**先后顺序跑（最稳）**，也可以开两个终端**同时边划列表边拉全文（`--follow` 流水线）**：

### 第 1 步：单窗口快速翻列表（`--list-only`，不干等详情）

只开 **1 个** Chrome 窗口，您只负责划滑块，脚本在列表 JSON 落地瞬间自动翻下一页。按 `Ctrl+C` 可随时中断，SQLite 会自动记住断点页码，下次自动续采：

```bash
# 1) 优先采集【中标候选人公示】列表（自动从断点页继续；--max-pages 0 表示不限页数，也可改成 50 / 100 分批采）
.venv/bin/miit-crawler assist --target candidate_publicity --list-only --max-pages 50

# 2) 采集【中标结果公示】列表
.venv/bin/miit-crawler assist --target result_publicity --list-only --max-pages 50

# 3) 采集【中标业绩公示】列表
.venv/bin/miit-crawler assist --target performance_publicity --list-only --max-pages 50

# 4) 采集【招标公告】列表（或用 --target bid 顺序采招标公告 -> 资格预审 -> 招标终止）
.venv/bin/miit-crawler assist --target bid_bulletin --list-only --max-pages 50
```

> 按时间范围分段采集示例（例如只采 2026 年）：
> ```bash
> .venv/bin/miit-crawler assist \
>   --target candidate_publicity --list-only \
>   --start-date 2026-01-01 --end-date 2026-12-31 --max-pages 0
> ```

### 第 2 步：无人值守补采全部全文（`details`）

**方式 A（最稳，零并发）**：等第 1 步划完并退出后，单独运行 `details` 拉齐所有已收集 UUID 的完整公告正文（默认严格串行 `--concurrency 1` + 平滑间隔 `0.7～1.1s`，避免触发网关瞬时并发限流，上方滚完整标题、底部固定进度条；`--limit 0` 表示补齐全部待采记录）：

```bash
# 优先补齐全部【中标信息】详情全文
.venv/bin/miit-crawler details --target award --limit 0

# 再补齐全部【招标信息】详情全文
.venv/bin/miit-crawler details --target bid --limit 0

# 或一次性补齐全部中标 + 招标待采详情（如网关较敏感可放宽 --delay-min 1.2 --delay-max 1.8）
.venv/bin/miit-crawler details --target all --limit 0
```

**方式 B（流水线并行：边划列表边拉全文）**：由于只有第 1 步触发滑块验证、第 2 步使用独立 Chrome 配置目录（`details-worker`）且仅发温和串行 `GET` 详情请求，可在两个终端里**同时运行**：

```bash
# 终端 1：专心划滑块收集 UUID 清单
.venv/bin/miit-crawler assist --target candidate_publicity --list-only --max-pages 0

# 终端 2：持续监听 SQLite 新入库 UUID，边翻页边拉取全文（上方打印完整标题 + 底部固定进度条）
.venv/bin/miit-crawler details --target all --limit 0 --follow
```

### 第 3 步：一键结构化清洗并导出多格式数据集（`clean`）

```bash
# 清洗全部已采集公告并导出 SQLite / CSV / Parquet / Excel
.venv/bin/miit-crawler clean

# 仅清洗中标信息
.venv/bin/miit-crawler clean --category award

# 仅清洗招标信息
.venv/bin/miit-crawler clean --category bid

# 数据量很大（如超过数万条）时跳过 Excel 生成以提速
.venv/bin/miit-crawler clean --no-xlsx
```

### 第 4 步：随时查看采集进度看板（`status`）

```bash
.venv/bin/miit-crawler status
```

### 减少翻页次数（`--list-limit`）

站点的列表接口由前端把请求体里的 `limit` 固定为 `15`，页面本身没有「每页条数」选择器。工具支持在请求发出前把这个分页参数改写为更大的值，用更少的请求覆盖同样的数据量，从而减少需要人工滑块的次数：

```bash
# 先小范围验证服务端是否接受：只翻 1 页，确认页数与条数正常
.venv/bin/miit-crawler assist --target candidate_publicity --list-only \
  --list-limit 50 --max-pages 1
```

- 上限为 `1000`，实际能取多大由服务端决定：若服务端返回的 `pageSize` 更小，工具会打印提示并**按服务端的值继续**，不会退回默认 15 条，也不会反复重试。
- 列表响应里每条都带公告全文（`contentClob`），单页条数越大单次响应越大，建议 `100 → 200 → 300` 逐级试探，以服务端稳定接受为准。
- 断点按**已覆盖记录数**换算：例如 15 条/页采到第 590 页后改用 100 条/页，会从第 89 页续采，而不是第 591 页，避免页边界错位造成漏采。
- 该选项**只调整分页参数，不触及滑块验证**：每个列表请求仍会照常弹出验证码并等待人工完成。
- 风险自担：这属于改写前端固定的请求参数，站点若将其视为异常访问，可能影响后续采集。建议先用 `--max-pages 1` 试探；不要为追求更少验证去拆分或绕过服务端的任何限制。

---

## 三、其他可用采集模式

### 模式 A：单窗口「边翻页边点详情」（`assist` 默认模式）
适合少量抽样（例如 5～20 页），每过一次滑块自动点击本页 15 条详情及关联公告后再翻下一页：

```bash
# 采集中标候选人公示 10 页（含全文与关联公告）
.venv/bin/miit-crawler assist --target candidate_publicity --max-pages 10

# 顺序采集中标三子类各 20 页
.venv/bin/miit-crawler assist --target award --max-pages 20

# 顺序采集招标三子类各 20 页
.venv/bin/miit-crawler assist --target bid --max-pages 20
```

### 模式 B：纯人工浏览被动记录模式（`watch`）
如果您希望完全由自己控制浏览器里的筛选、翻页和点击，脚本仅在后台被动监听并将所有看过的列表与全文详情无损落盘：

```bash
.venv/bin/miit-crawler watch
```

### 快捷脚本（`scripts/`）

```bash
bash scripts/01_collect_awards.sh      # 采集中标信息（可追加 CLI 参数，如 --list-only --max-pages 50）
bash scripts/02_collect_bids.sh        # 采集招标信息
bash scripts/03_fetch_details.sh       # 补采未拉取的中标详情全文
bash scripts/04_clean_and_export.sh    # 清洗并导出结构化数据
```

---

## 四、常用 CLI 参数速查

| 参数 | 说明 |
| :--- | :--- |
| `--target` | `award`（中标三子类）/ `bid`（招标三子类）/ `all` / 单个或逗号分隔子类型：`candidate_publicity`、`result_publicity`、`performance_publicity`、`bid_bulletin`、`prequalification`、`termination` |
| `--list-only` | `assist` 专用：仅记录列表索引与 UUID，不逐条点击详情（配合 `details` 使用） |
| `--max-pages N` | 每个子栏目本次最多采集页数；设为 `0` 表示不限页数直到末页 |
| `--start-page N` | 手动指定起始页码（默认从 `1` 或 SQLite 断点页的下一页续采） |
| `--no-resume` | 忽略 SQLite 历史断点，强制从 `--start-page` 重新开始 |
| `--start-date` / `--end-date` | 按发布日期过滤，格式 `YYYY-MM-DD` |
| `--all-validity` | 显式勾选“全部”有效期并点击查询（默认关闭，避免站点已返回全量时多弹一次验证码） |
| `--list-limit N` | `assist` 专用：改写列表请求的单页条数（`0`=站点默认 `15`，上限 `1000`），服务端限制更小时按实际值继续；不绕过滑块验证 |
| `--limit N` | `details` 专用：本次最多补采条数；设为 `0` 表示补齐全部待采记录 |
| `--follow` | `details` 专用：持续监听 SQLite 新入库 UUID，适合与第一步 `--list-only` 同时并行运行 |
| `--poll-interval S` | `details --follow` 轮询间隔秒数（默认 `5.0`） |
| `--concurrency N` | `details` 专用：每批拉取详情条数（默认 `1` 严格串行防限流，上限 `4`） |
| `--delay-min` / `--delay-max` | `details` 专用：每次拉取后的礼貌停顿区间秒数（默认 `0.7` ~ `1.1`，下限 `0.4`） |

---

## 五、输出目录与结构化字段说明

### 目录结构
```text
.
├── config/categories.yaml               # 栏目、已知接口与礼貌速率配置
├── data/
│   ├── raw/                             # 原始数据只增不改（支持反复调整规则重新 clean）
│   │   ├── lists/<category>/<subtype>/  # 列表页原始 JSONL
│   │   ├── details/<category>/<subtype>/<shard>/<uuid>.json  # 完整原始 JSON + HTML
│   │   └── dictionaries/                # 监管单位/项目类型/招标人分类字典
│   ├── state/crawl_state.db             # SQLite 去重、详情状态与断点续传库
│   ├── processed/                       # clean 命令导出的结构化结果
│   └── browser_profile/                 # Playwright 持久化 Chrome 目录
├── logs/miit_crawler.log                # 详细运行日志
├── scripts/                             # 快捷运行脚本
├── src/miit_crawler/                    # 核心源码（storage / collector / cleaning / cli）
└── tests/                               # 单元测试
```

### `data/processed/` 导出文件
- `structured_announcements.db`：SQLite 四张规范化表（`announcements`、`award_candidates`、`related_announcements`、`attachments`）
- `announcements_all.csv` / `announcements_award.csv` / `announcements_bid.csv` / `award_candidates.csv` / `related_announcements.csv` / `attachments.csv`（UTF-8-SIG，Excel 直接打开无乱码）
- `announcements_all.parquet` / `award_candidates.parquet`（适合 pandas / DuckDB / R / Stata 实证分析）
- `structured_announcements.xlsx`（多工作表汇总簿）

### 核心字段
- **公告主表 (`announcements`)**：
  - 基础标识：`uuid`、`category`（`award`/`bid`）、`subtype`、`subtype_label`、`bid_id`、`bid_package_id`、`title`、`publish_date`、`sign_date`、`project_name`、`project_code`、`operator_group`（中国移动/中国联通/中国电信/中国铁塔/中国广电/其他）
  - **高精度 GB/T 2260 行政区划（内置 [yescallop/areacodes](https://github.com/yescallop/areacodes) 1981～2025 历史与现行全量代码表）**：`province`、`province_code`、`city`、`city_code`、`county`、`county_code`、`adcode`（最精细层级的现行 6 位国标码，自动将撤县设区等历史区划映射至现行代码）、`region_level`（`县级` / `地级` / `省级` / `集团/全国` / `未知`）、`region_match_source`
  - 主体与中标/招标核心字段：`tenderee`（招标人）、`agency`（招标代理机构）、`supervisor`（行政监督部门）、`publicity_start_date` / `publicity_end_date`、`candidate_count`、`first_candidate_name`、`first_candidate_amount_excl_tax_yuan`、`first_candidate_amount_incl_tax_yuan`、`objection_contact` / `objection_phone` / `objection_email`、`bid_method`、`budget_amount_yuan`、`doc_acquire_start` / `doc_acquire_end`、`bid_deadline`、`bid_opening_time`、**`full_text`（完整公告纯文本）**、`parse_warnings`。
- **中标候选人/中标人明细表 (`award_candidates`)**：通过 `announcement_uuid` 与主表一对多关联，融合官方 `otherInfos` 与正文解析，包含 `lot_name`（标段/标包号）、`rank`（名次）、`candidate_name`、`bid_amount_excl_tax_yuan`（不含税报价，统一折算元）、`tax_rate`、`tax_amount_yuan`、`bid_amount_incl_tax_yuan`（含税报价，元）、`discount_rate`、`share_ratio`（中标份额）、`contract_amount_yuan`、`quality`、`delivery_period`、`evaluation_status`、`project_manager`、`qualification`。

---

## 六、实测避坑与常见问题（FAQ）

1. **为什么不要同时开多个“翻页/滑块”窗口并行采集？**
   - 实测同一 IP 同时运行 2～3 个都会触发 `slideCaptcha` 的列表窗口时，服务端会出现验证状态冲突导致无法过滑块。如果希望并发提速，请使用「**1 个前台 `--list-only` 窗口 + 1 个后台 `details --follow` 进程**」的流水线方式（仅 1 个窗口触碰滑块，且两者共用 WAL 模式 SQLite + 独立 Chrome 目录）。
2. **为什么第二步 `details` 不需要点进页面，且为什么不能跳过第一步？**
   - 点进详情页本质上是前端带着 `uuid` 请求 `bidPublicityInfo` / `bidBulletinInfo` JSON 接口获取全文 HTML；因此拿齐 `uuid` 后可直接同源 `fetch` 拉全文，且顺带避开底部关联接口的 5MB 后端报错。
   - 但每条公告的 `uuid` 是 32 位十六进制随机字符串（非自增数字），无法推算或遍历，必须通过第一步翻列表页获取。
3. **页面弹出 `StreamConstraintsException: String length (...) exceeds the maximum length (5000000)` 怎么办？**
   - 这是目标网站自身 Java/Jackson 后端的 5MB 字符串限制 Bug（个别公告正文内嵌超过 5MB 的 base64 图片所致）。在 `details` 模式下脚本会自动识别并跳过该条异常记录继续后续抓取；若浏览器前台因此卡住验证弹窗，按 `Ctrl+C` 终止并重新运行命令即可从断点继续。
4. **如何运行单元测试验证代码完整性？**
   ```bash
   .venv/bin/pytest -v
   ```

---

## 七、开源协议与致谢

- 本项目基于 [MIT License](LICENSE) 开源，仅供学习交流与合规数据整理使用。请严格遵守目标站点的访问频率限制与相关法律法规。
- 行政区划解析引擎内置的 1981～2025 年 GB/T 2260 县级以上行政区划及历史沿革映射数据源自开源项目 [yescallop/areacodes](https://github.com/yescallop/areacodes)（[CC0-1.0](https://creativecommons.org/publicdomain/zero/1.0/)）。
