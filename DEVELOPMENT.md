# DyAutoDownload 开发文档

本文以仓库提交 `603e731` 的代码为基线。运行说明、接口和数据结构描述当前实现。第 7 节记录待修问题，第 8 节列出后续改动及验收标准。

## 1. 项目用途

DyAutoDownload 是一个本地运行的抖音作品归档工具。它把选博主、提取作品、并行下载和管理本地收藏串在一起。主要工作流如下。

| 工作流 | 操作 | 当前行为 |
| --- | --- | --- |
| 归档指定博主 | 输入抖音号、短 ID 或 `secUid` | 访问博主主页，下载支持的视频和图集 |
| 从喜欢列表发现博主 | 选一段喜欢作品，或提取前 N 个符合条件的作者 | 按 `secUid` 对作者去重，再进入作者主页归档。范围的序号对应喜欢**作品** |
| 更新现有收藏 | 首页一键增量，或在博主列表单独下载 | 按发布时间和记录过的作品 ID 过滤，优先写入原博主目录 |
| 管理历史记录 | 查看总量、博主明细、同名博主和待确认列表 | 同名是人工排查线索。删除博主会删除其数据库记录及关联作品记录，本地媒体文件仍保留 |
| 接入旧归档 | CLI 的 `scan` | 按目录名导入博主和文件数量。目录匹配与作品明细有已知问题，见第 7 节 |

## 2. 运行与开发环境

### 2.1 路径和依赖

数据目录按系统选择，也可通过 `DYAUTODOWNLOAD_DATA_DIR` 指定。数据库目录只用于 SQLite 和遗留缓存。下载媒体根目录由设置页单独配置。旧版 macOS 若在启动目录或项目目录旁已有旧数据库，会优先复用。

| 配置 | 当前默认值 | 用途 |
| --- | --- | --- |
| `DYAUTODOWNLOAD_DATA_DIR` | 未设置 | 可选环境变量，用于指定 SQLite 数据目录。Windows 默认沿用 `K:\DY autoDownload`，macOS 使用 `~/Library/Application Support/DyAutoDownload`，Linux 使用 `$XDG_DATA_HOME/DyAutoDownload` |
| 下载媒体目录 | 设置页配置 | 新下载保存位置。Windows 默认 `K:\DY autoDownload`，macOS 默认 `~/Movies/DyAutoDownload`，Linux 默认 `~/Videos/DyAutoDownload` |
| `DB_PATH` | `<数据目录>/dy_manager.db` | SQLite 主数据库 |
| `DATA_FILE` | `<数据目录>/dy_data.txt` | 旧版临时提取结果路径 |
| `CHROME_PATH` | `C:\Program Files\Google\Chrome\Application\chrome.exe` | 自动启动 Chrome 时使用的可执行文件 |
| `CHROME_DEBUG_USER_DATA` | `C:\temp\douyin-debug` | 调试 Chrome 的独立配置目录，保存登录态 |

仓库目前没有依赖清单。两个入口合计依赖 `requests`、`playwright` 和 `Flask`。在 Windows PowerShell 中切换到仓库根目录后，可以按下面的方式准备环境。Web 和 CLI 入口会在初始化 SQLite 前创建数据目录。

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install requests playwright Flask
.\.venv\Scripts\python.exe dy_web.py
```

打开 <http://127.0.0.1:5001>。浏览器在启动提取任务时才会连接或打开。默认使用 CDP 端口 `9222`，已连接的 Chrome 可以复用抖音登录态。首次使用或登录失效时在调试 Chrome 中手动登录，遇到验证码也由操作者处理。自动启动 Chrome 的分支使用 Windows 进程参数，连接失败时也可能调用 PowerShell 处理旧进程。

### 2.2 CLI 入口

下面的 `python` 指安装了依赖的解释器。用某个已确认的博主 ID 替换示例中的 `YOUR_AUTHOR_ID`。

```text
python dy_pipeline.py auto --help
python dy_pipeline.py auto --ids YOUR_AUTHOR_ID
python dy_pipeline.py auto --ids-file ids.txt
python dy_pipeline.py auto --from-likes --like-range 6-20
python dy_pipeline.py auto --ids YOUR_AUTHOR_ID --extract-only
python dy_pipeline.py auto --download-only
python dy_pipeline.py download --data dy_data.txt
```

- `--ids-file` 每行一个 ID，空行和以 `#` 开头的行会跳过。下载默认使用 4 个线程，可通过 `--workers` 调整。
- `--extract-only` 将提取结果留在配置的缓存文件。随后可用 `auto --download-only` 读取同一份缓存。`download --data` 则读取指定路径，示例中的相对路径按当前工作目录解析。读取器的兼容性问题见第 7 节。
- CLI 的喜欢列表入口支持范围模式。`前 N 个新博主`、循环次数以及配置中的最近下载天数由网页入口传给流水线。
- `--cdp-port 0` 使用 Playwright 启动 Chromium 并创建新浏览器上下文。首次使用这一分支可执行 `python -m playwright install chromium`。该上下文需要单独登录。
- `python dy_pipeline.py scan --dir "K:\DY autoDownload"` 会直接写入当前配置的数据库。调试扫描逻辑时，用归档目录样本和数据库副本核对写入结果。

## 3. 代码与数据流

```mermaid
flowchart LR
    CLI["CLI"]
    Web["Flask 管理页面"]
    Auto["run_auto"]
    Extract["Playwright 提取"]
    Cache["dy_data.txt"]
    Download["run_download"]
    Files["博主目录与媒体文件"]
    DB["SQLite"]
    CLI --> Auto
    Web --> Auto
    Auto --> Extract
    Extract --> Cache
    Extract --> Download
    Cache -->|"仅下载模式"| Download
    Extract -->|"登记博主与待确认状态"| DB
    Download --> Files
    Download -->|"作品与统计"| DB
    DB --> Web
```

| 代码区域 | 主要入口 | 职责 |
| --- | --- | --- |
| [数据库及旧目录导入](dy_pipeline.py#L46-L328) | `init_db`、`record_author`、`record_works_from_download`、`scan_and_import` | 建表和补列，维护博主、作品、配置与本地文件统计 |
| [浏览器与登录](dy_pipeline.py#L331-L643) | `connect_chrome_cdp`、`ensure_logged_in`、`resolve_user_id` | 建立浏览器连接，等待登录，解析博主 ID |
| [博主主页提取](dy_pipeline.py#L646-L997) | `extract_works_from_page`、`extract_user_info_from_page`、`scroll_and_collect` | 从页面读取资料和作品，滚动加载并应用时间门槛 |
| [喜欢列表和批量提取](dy_pipeline.py#L1000-L1402) | `extract_liked_authors`、`extract_liked_new_authors`、`run_extract` | 选择候选博主，登记资料，提取并暂存每个博主的作品 |
| [下载与恢复入口](dy_pipeline.py#L1405-L1754) | `build_download_tasks`、`parallel_download`、`run_download`、`load_user_data_from_file` | 将作品展开成文件任务，下载和记录结果，读取暂存数据 |
| [任务编排与 CLI](dy_pipeline.py#L1757-L1939) | `run_auto`、`main` | 管理浏览器、批次、下载阶段及命令行分支 |
| [网页任务与路由](dy_web.py#L148-L375) | `run_auto_background`、`api_incremental`、`api_extract` | 发起后台任务、更新全局状态、查询或修改 SQLite 数据 |

### 3.1 作者选择与提取

1. `run_auto` 初始化提取缓存，连接 Chrome，创建新标签页并确认登录。
2. 输入以 `MS4wLj` 开头时，`resolve_user_id` 直接把它当作 `secUid`。其他输入会进入抖音用户搜索，取首个符合页面链接规则的结果。目前没有核对搜索返回的账号是否与输入完全一致。
3. 喜欢列表的范围模式先取作品片段，再按作者 `secUid` 去重。前 N 模式边滚动边过滤近期下载过的博主，每轮从喜欢列表顶部重新开始。`新博主` 在这里指符合近期过滤条件，其中也可能包含以前归档过的博主。
4. `run_extract` 优先从 React Fiber 的 `userInfo` 取博主资料，必要时从 DOM 补昵称和抖音号。博主主键优先使用 `uniqueId`，其次是 `shortId` 和原始输入。已存的 `sec_uid` 与数据库主键各有用途。
5. 作品优先从 `defaultDataList` 提取，备选来源是作品卡片的 `awemeInfo`。分页取决于 `defaultHasMoreFlag`、滚动轮数和连续无新增的次数。增量采集遇到时间门槛会停止，DOM 识别出的置顶作品可以越过采集门槛，后续下载过滤仍会再次比较发布时间。
6. ID 模式和喜欢范围模式先提取一批，关闭浏览器连接后统一下载。前 N 模式在浏览器连接期间逐轮提取、下载。

### 3.2 下载任务

- 批次里的每个博主包含 `original_id`、`sec_uid`、`nickname`、`unique_id`、`short_id` 和 `works` 等字段。作品由 `awemeId`、`awemeType`、`createTime`、描述和媒体地址组成。
- 下载任务按实际媒体字段判断。存在 `video.playAddr` 就生成视频任务，存在图片地址就按图片逐张生成任务。`awemeType` 仍保存为原始类型信息，不再单独决定作品是否可下载。缺少视频或图片地址的作品才会生成零个任务并进入待处理队列。
- 新建博主目录通常采用「昵称 抖音号」。视频文件名以 `video_<作品ID>` 开头，图片以 `img_<作品ID>` 开头并带序号。目录和命名规则关系到现有归档的复用。
- 并行下载会跳过同路径下的非空文件。下载函数最多尝试 3 次，支持 HTTP Range 的追加分支，最终按当前批次的文件存在性写入作品记录。

## 4. 持久化与兼容性

| 存储 | 主键或格式 | 维护时关注的含义 |
| --- | --- | --- |
| `authors` | `author_id` | 昵称、`sec_uid`、目录、作品数、统计、待确认标记都在这一行。`last_checked` 当前主要由成功下载触发更新，扫描导入时也可能由目录时间初始化 |
| `works` | `aweme_id` | 一条抖音作品对应一行，含 `author_id`、类型、发布时间、下载时间及一个文件路径。图集虽有多个文件，路径字段只保留最后被写入的那一个 |
| `system_config` | `key` | 配置值按文本存储。`skip_downloaded_days` 默认 3，`works_confirm_threshold` 默认 500 |
| `dy_data.txt` | `USER_DATA = [...]` | 旧版兼容缓存。普通 Web、CLI `auto` 和 `auto --download-only` 使用 SQLite 任务缓存，不依赖此文件。只有显式执行 `download --data` 时才读取它 |
| 媒体目录 | 作者目录、文件名中的作品 ID | 归档事实以文件为基础。`photo_count` 和 `video_count` 统计直接位于作者目录里的媒体文件 |

`downloaded_count` 在下载入库后按 `works` 行数更新，扫描导入时按图片与视频文件数计算。一条图集对应一条作品、多个资源，首页总作品数与博主列表资源数使用不同的口径。

旧库初始化会尝试补齐 `need_confirm`、`photo_count`、`video_count` 三列。迁移前先用已有库的副本验证，或在进程关闭时备份 SQLite 文件。核对迁移前后的作者数、作品数、原目录映射和待确认记录。将来调整作者主键或目录结构时，需要同时处理旧 ID、作品关联与已移动的归档路径。

## 5. Web 接口与任务状态

页面、样式和 JavaScript 都在 [dy_web.py](dy_web.py#L378-L880) 内。首页和提取页轮询 `/api/status`，提取页还会展示日志。

| 接口 | 输入与用途 |
| --- | --- |
| `POST /api/incremental` | 可选 `ids` 数组和 `workers`。省略或传空数组时对库中全部博主发起任务 |
| `POST /api/extract` | `mode: "ids"` 时，`ids` 是以空白或逗号分隔的**字符串**。 `mode: "likes"` 时使用 `start`、`end` 或大于 0 的 `top_count`，可带 `workers`、`loop_count` |
| `GET /api/status` | 返回 `running`、`message`、`start_time`、`author_count`、`log`。状态存放在 Flask 进程内存 |
| `POST /api/settings` | 设置 `skip_downloaded_days` 或 `works_confirm_threshold`。当前处理器一次仅处理其中一项 |
| `POST /api/pending/<author_id>/download` | 清除待确认标记并发起提取下载，优先使用库中已有的 `sec_uid` |
| `POST /api/pending/<author_id>/ignore` | 清除待确认标记。后续发现同一博主并再次超阈值时，仍会重新标记 |
| `DELETE /api/authors/<author_id>` | 删除数据库中的博主和关联作品 |

启动接口的 `ok: true` 表示已提交后台线程。最终状态由线程写入，网页轮询获取。当前后台任务通过替换进程的 `sys.stdout` 捕获日志，且任务占用标记在线程启动后才写入。两个并发请求存在同时通过检查的窗口，可能竞争同一份缓存与任务状态。CLI 和 Web 也共享默认数据路径。

## 6. 日常排查

| 现象 | 从哪里开始看 |
| --- | --- |
| 启动时 SQLite 打不开，或打开了陌生的空库 | 核对 `DYAUTODOWNLOAD_DATA_DIR`、该目录权限和启动所用解释器。旧版 macOS 数据库若不在项目目录或启动目录旁，可将环境变量设为旧数据库所在目录 |
| 一直等待登录，或提示找不到作品 | 查看调试 Chrome 的登录与验证码状态，核对当前标签页。若页面上已有作品卡片，再检查 Fiber 字段、选择器和 `hasMore` 的取值 |
| 页面有作品但任务数为零 | 核对提取日志、作品类型和媒体地址，再看 `last_checked`、作品发布时间与 `works` 中已有的 ID |
| 列表显示有资源，详情没有对应作品 | 核对博主目录与 `works`。历史扫描可能只有文件数；图集资源数和作品数也天然不同 |
| 部分失败后再次执行显示全成功 | 对照本轮失败的作品 ID、目录实际文件和 SQLite 记录。下一轮可能已按时间或作品 ID 跳过该作品 |
| 点击待确认下载后又重新出现 | 记录作者 ID 和当前阈值，核对后台日志。当前确认接口和提取阈值没有传递本次授权 |

涉及历史归档时，先用临时目录或库的副本验证。可以用真实 SQLite 和模拟的页面数据、HTTP 响应测试大部分错误路径。抖音页面可用性、Windows Chrome 启动、登录复用、验证码和实际媒体下载需要在实际使用环境中检查。

## 7. 已知问题

下表的「已复现」指临时 SQLite 库与模拟外部依赖的验证。「源码检查」指从当前实现判断的路径。

| 问题 | 证据 | 影响 |
| --- | --- | --- |
| 同一博主的一条作品成功就推进 `last_checked` | 已复现 · [写入时间](dy_pipeline.py#L185-L221) · [下载过滤](dy_pipeline.py#L1686-L1704) | 另一条失败的作品在重跑时可能永远过不了时间门槛 |
| 图集只下载了一部分就被认为已归档 | 已复现 · [作品入库](dy_pipeline.py#L185-L205) | 一张图成功即可写入作品 ID，下次按作品去重会跳过整组图 |
| 待确认的「下载」再次触发作品数阈值 | 已复现 · [确认路由](dy_web.py#L351-L369) · [提取阈值](dy_pipeline.py#L1354-L1377) | 超阈值博主无法通过这条人工确认路径开始提取 |
| 空结果或失败批次被报告为完成 | 已复现 · [编排](dy_pipeline.py#L1773-L1845) | ID 解析失败仍可能返回成功，前 N 模式忽略每轮的下载失败结果 |
| 下载失败后的恢复依赖易丢失的缓存 | 已复现缓存往返错误，清理行为经源码检查 · [缓存读写](dy_pipeline.py#L1530-L1562) · [读取](dy_pipeline.py#L1736-L1754) | 含撇号与 JSON 布尔值的数据可能读不回，正常返回的失败批次也会被清空。读取器还有 `eval` 回退，会执行输入表达式 |
| 扫描分类目录可能误入库并删除旧记录 | 已复现 · [扫描逻辑](dy_pipeline.py#L224-L283) | 含空格的分类目录可能成为假博主，空昵称的真实博主及其作品记录可能被删 |
| 提取和下载缺少可核对的完成条件 | 源码检查 · [滚动停止](dy_pipeline.py#L923-L997) · [文件下载](dy_pipeline.py#L1405-L1479) | 主页滚动有上限，提取错误可能与空列表混在一起。HTTP 416 和非空目标文件不足以证明资源完整 |
| 任务并发、输入校验及模板转义存在缺口 | 源码检查 · [API 与后台线程](dy_web.py#L148-L313) · [博主列表模板](dy_web.py#L498-L538) | 并发启动可能竞争，非法数值可能导致接口错误，带引号的昵称等数据可能破坏页面和按钮 |

## 8. 后续迭代与验收

优先解决归档正确性，再调整任务体验和代码组织。每一步都可以在现有 Flask、Playwright、SQLite 的基础上做出可独立验收的改动。

### 第一阶段 · 补齐数据与重试语义

1. 拆分作者检查进度与作品下载结果。推进提取进度前，要么确认这一批完整落盘，要么已经持久化未完成作品并确保其重试不受时间门槛影响。图集按作品 ID 和资源序号区分每张图，全部预期文件齐全后才完成入库。
2. 下载写入临时文件，校验响应和预期字节范围后再替换目标文件。过期媒体地址按作品重新提取并继续缺失项，让重试可以跨浏览器会话。
3. 整理缓存读写。先兼容读取已有 `USER_DATA = [...]`，处理确需支持的旧字面量格式时使用安全解析，保留失败批次及出错原因。
4. 提供旧库核对流程。利用文件名中的作品 ID 和现有作品路径查找缺失文件与孤立记录。旧图集的预期张数可能需要重新提取才能确认。已被时间门槛跳过、库里完全没有记录的作品，需要补扫指定博主或时间范围才能发现。

**验收**用两个视频和一个多图图集模拟部分成功。进程重启后能继续失败的视频和缺失的图片，已经完成的文件不会重复写入。旧作者目录和文件名保持可用。

### 第二阶段 · 让操作和状态对得上

1. 把待确认下载的授权明确传到提取阶段，限定本次任务和对应博主。区分忽略、确认、下载失败与完成，在页面上呈现操作结果。
2. 为每个作者记录提取失败、无新增、待确认、下载失败和下载完成。任务汇总沿用这些结果，支持定位失败作者。前 N 多轮任务需要明确哪些作者已经在本次任务中处理，避免每轮重复入选。
3. 在启动线程前原子地登记任务占用，统一几个 Web 启动入口。将日志绑定到任务，并给日志缓存设置大小上限。后端校验请求类型、数字范围和参数之间的关系。

**验收**覆盖超阈值确认、单作者解析失败、多轮部分失败和两个请求同时启动。一键增量、列表单独下载、按 ID 提取、喜欢范围和前 N 模式都验证一遍。

### 第三阶段 · 改善维护与迁移

1. 提供可配置的数据目录、Chrome 路径和浏览器配置目录，记录验证过的依赖版本。保持现有 Windows 路径可用，再验证 macOS 启动行为。
2. 把页面提取逻辑集中到可替换的模块。用保存的样本验证正常页面、没有新作品、分页失败和站点字段变化。ID 解析优先复用已保存并校验过的 `sec_uid`，搜索时校对返回身份。
3. 改造旧归档扫描，增加预览模式和基于文件的目录识别，统一作品数与资源数的定义。验证移动过的作者目录可以重新关联。
4. 将网页 HTML 迁到自动转义模板，用适当的方式传递客户端事件参数。覆盖带引号和特殊字符的昵称、文件名与搜索词。

**验收**在新建数据库和旧库副本上分别跑通。用同一批归档样本重复运行扫描，核对作者数、作品数、文件数与目录映射。最后在实际使用的 Windows 环境里检查 Chrome 登录复用和少量真实下载。
