# DBFlux 审计系统

DBFlux 将所有重要操作记录到存储在 SQLite 中的统一审计追踪里。其覆盖范围包括查询执行、连接生命周期、Hook 执行、脚本运行、MCP 治理决策与配置变更。

## 存储位置

所有审计事件都存放在统一的数据库中：

```
~/.local/share/dbflux/dbflux.db
```

数据表：`aud_audit_events`

同一个数据库还存放其他全部运行时状态（配置文件、历史记录、会话）。表结构由 `dbflux_storage/src/migrations/` 中的迁移系统管理。

## 事件结构

每条审计事件都是一个 `EventRecord`（`dbflux_core/src/observability/types.rs`），包含以下字段：

| 字段 | 类型 | 说明 |
|-------|------|-------------|
| `id` | `i64` | 插入时自动分配 |
| `ts_ms` | `i64` | Unix 时间戳，单位为毫秒 |
| `level` | `EventSeverity` | `trace`、`debug`、`info`、`warn`、`error`、`fatal` |
| `category` | `EventCategory` | 事件所属领域（见下文） |
| `action` | `String` | 具体的操作标识符（如 `query_execute`） |
| `outcome` | `EventOutcome` | `success`、`failure`、`cancelled`、`pending` |
| `actor_type` | `EventActorType` | 事件的触发者类型 |
| `actor_id` | `Option<String>` | 执行者的标识（MCP 客户端 ID、Hook 名称等） |
| `source_id` | `EventSourceId` | 事件的产生位置 |
| `connection_id` | `Option<String>` | 连接配置文件 ID |
| `database_name` | `Option<String>` | 目标数据库名称 |
| `driver_id` | `Option<String>` | 驱动 ID（如 `postgres`、`mongodb`） |
| `object_type` | `Option<String>` | 受影响对象的类型（如 `table`、`collection`） |
| `object_id` | `Option<String>` | 具体对象的 ID 或名称 |
| `summary` | `String` | 供人工阅读的事件摘要 |
| `details_json` | `Option<String>` | 以 JSON 对象形式附加的结构化上下文 |
| `error_code` | `Option<String>` | 失败时的错误码 |
| `error_message` | `Option<String>` | 失败时的错误信息 |
| `duration_ms` | `Option<i64>` | 执行耗时，单位为毫秒 |
| `session_id` | `Option<String>` | 会话关联 ID |
| `correlation_id` | `Option<String>` | 跨组件关联 ID |

### `details_json` 中的环境

关于连接或查询的事件会在 `details_json` 中记录连接所属的环境：`environment`（`development`、`staging`、`production` 或 `custom:<id>`）和 `environment_name`。当环境安全规则或连接自身的规则改变了结果时，事件还会包含 `environment_rule`（例如 `read_only`）和 `environment_decision`（`warn`、`confirm_typed`、`require_approval` 或 `refuse`）。没有环境且没有适用规则的连接不会添加任何内容。参见[环境与安全规则](ENVIRONMENTS.md#audit)。

### 事件类别

| 类别 | 字符串 | 记录内容 |
|----------|--------|-----------------|
| `Query` | `query` | SQL 执行、MongoDB 查询、扫描操作 |
| `Connection` | `connection` | 连接、断开、重连的生命周期 |
| `Hook` | `hook` | `PreConnect`、`PostConnect`、`PreDisconnect`、`PostDisconnect` |
| `Script` | `script` | Lua、Python、Bash 脚本执行 |
| `Mcp` | `mcp` | AI 客户端的工具调用与策略判定 |
| `Governance` | `governance` | 策略求值结果 |
| `Config` | `config` | 配置文件变更、设置修改 |
| `System` | `system` | 应用启动、panic、迁移 |
| `ObjectStorage` | `object_storage` | 对象存储的增删改与变更事件（上传、下载、删除、预签名、重命名、创建桶 / 文件夹、回写编辑） |
| `SecretStore` | `secret_store` | 密钥值读取（`secret_value_retrieved`、`secret_value_retrieve_failed`）；值本身从不被记录 |

### 执行者类型

| 类型 | 字符串 | 含义 |
|------|--------|---------|
| `User` | `user` | 操作 DBFlux 界面的用户 |
| `System` | `system` | 后台系统操作 |
| `App` | `app` | 应用自主执行的操作 |
| `McpClient` | `mcp_client` | 通过 MCP 协议接入的 AI 智能体 |
| `Hook` | `hook` | 生命周期 Hook 脚本 |
| `Script` | `script` | 用户编写的脚本 |

### 各分类的必填字段

校验由 `AuditService::validate_event()` 在写入前执行：

| 类别 | 除 `action` + `summary` 外必填的字段 |
|----------|--------------------------------------|
| `Query` | `connection_id`、`driver_id`、`duration_ms`（执行类事件） |
| `Connection` | `connection_id` |
| `Hook` | `object_type`、`object_id`、`connection_id` |
| `Script` | `object_type`、`object_id` |
| `Mcp` | `actor_id`、`object_id`（工具名称） |
| `Config` | `object_type`、`object_id` |
| `ObjectStorage` | `connection_id`、`object_type`、`object_id` |
| `SecretStore` | `connection_id`、`object_type`（存储库 id）、`object_id`（密钥名称） |
| `Governance`、`System` | 无附加字段 |

### MCP 执行目标

下列工具的 `mcp_tool_execute`、`mcp_tool_execute_failed`、`script_execute` 和 `script_execute_failed` 事件会在 `details_json` 中与 `content_count` 一起记录调用作用于什么对象。失败的执行同样包含这些字段。

| 工具 | `details_json` 字段 |
|------|---------------------|
| `execute_script` | `path`（相对于脚本根目录）和 `content_sha256`（实际运行的脚本内容的 SHA-256） |
| `run_root_section_action` | `section_id`、`item_id` 和 `action_id` |

`content_sha256` 是原样的 64 位小写十六进制摘要。下文的脱敏只对该键下的这个值做精确豁免，因此它保持可读；其他任何较长的十六进制串仍会被脱敏。同一哈希也是人工为 `execute_script` 批准的内容的一部分：批准后改写脚本，下一次调用就会成为新的待处理执行。

## 隐私与脱敏

默认情况下，`AuditService` 按以下设置运行：

- **`redact_sensitive = true`**：`details_json` 与 `error_message` 中的敏感值（密码、令牌、连接字符串）在写入前会被替换为 `[REDACTED]`。
- **`capture_query_text = false`**：完整查询文本一律不存储。取而代之的是存储一个 SHA256 指纹加上原始长度，格式为 `[FINGERPRINT:<16-char-hex>]`，并附带 `query_length`。这样可以避免查询中的敏感数据泄漏到审计日志里。
- **`max_detail_bytes = 65536`**：超过 64 KiB 的载荷会被拒绝，以防存储膨胀。

这些设置可在运行时通过 `AuditService::set_*()` 方法修改。MCP 服务器会通过治理设置暴露其中的一部分。

## 审计查看器

审计查看器是查看 DBFlux 所记录全部内容的唯一入口：查询、连接、Hook、脚本、配置变更，以及 AI / MCP 治理决策。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/audit/viewer-dark.webp">
  <img src="../images/audit/viewer-light.webp" alt="审计查看器在筛选栏下方列出连接、查询、配置与启动事件">
</picture>

### 打开方式

- 键盘：**Ctrl+Shift+A**（macOS 上为 **Cmd+Shift+A**）。
- 命令面板：**打开审计查看器**。

审计标签页只有一个；再次打开会聚焦到已有的那个。

### 界面内容

列表上方的时间线为时间范围的每个区段绘制一根柱，错误叠加在其他事件之上。在柱上拖动即可把时间范围缩放到这些柱，自定义范围选择器随后会显示缩放后的窗口。

每行显示时间、**级别**标签（ERROR / WARN / INFO）、**类别**、摘要、执行者、时长与**结果**。展开某一行可看到其详情（时间、操作、执行者、连接、来源、关联 ID，以及代理调用的工具、分类与决定）、错误与结构化详情。展开的行提供**按关联 ID 筛选**、**将行复制为 JSON**，对于等待审批的代理调用还提供**打开审批**，用于打开 MCP 审批视图。

各类别一览：

| 类别 | 覆盖范围 |
|----------|--------|
| **查询** | 查询执行与扫描。 |
| **连接** | 连接 / 断开 / 重连。 |
| **Hook** | 连接 Hook 的运行。 |
| **脚本** | Lua / Python / Bash 脚本的运行。 |
| **MCP** | AI 客户端的工具调用。 |
| **治理** | 策略决策。 |
| **配置** | 配置文件与设置的变更。 |
| **系统** | 启动、迁移与内部日志事件。 |
| **对象存储** | 创建与删除存储桶，以及对象的上传、下载、重命名、删除、新建文件夹、预签名 URL 和保存的编辑。 |

### 筛选

工具栏提供自由文本的**搜索**、**时间范围**预设（与仪表盘相同，另加自定义）、**时间戳模式**（本地 / UTC），以及**级别**（错误 / 警告 / 信息）、**类别**与**结果**（成功 / 失败 / 已取消）的多选筛选器。**清除**可将它们重置，**表格 / 图表**用于在事件列表与按类别、结果或级别分组的事件图表之间切换。使用键盘时，激活时间预设会切换到下一个。

某一行的上下文菜单列出**将行复制为 CSV**、**复制摘要**、**将行复制为 JSON**，事件带有关联 ID 时还有**按关联筛选**，等待审批的代理调用还有**打开审批**。右键点击某一行，或在选中的行上按 `m`（或 `Shift+F10`）即可打开。

使用键盘时，`Ctrl+E`（macOS 上为 `Cmd+E`）打开导出菜单，`Alt+L` / `Alt+H` 在表格与图表之间切换。查看器的其他按键见[键盘快捷键](KEYBOARD.md#审计查看器)。

### 从错误跳转到对应审计行

当你的某项操作失败时，DBFlux 会弹出一个带**在审计中查看**操作的 Toast 提示。点击它会打开审计查看器，并筛选出该条事件（依据是 Toast 提示与审计行之间共享的关联 ID）。该错误还会保留在标题栏铃铛下的通知中心里，其所在行提供同样的**在审计中查看**操作。状态栏上的**错误徽标**则会打开已预先筛选为近期面向用户失败的查看器。

### 导出

**导出**按钮会把当前可见的事件以 **CSV** 或 **JSON** 写出，采用扩展结构（包含全部字段，含结构化详情）。保存对话框会询问写入位置，并建议一个带时间戳的文件名（`audit_export_20260923-140507.csv`），因此第二次导出不会覆盖第一次的文件。取消对话框则不写入任何内容。当原生文件选择器不可用时，文件会像其他导出一样写入 `~/.local/share/dbflux/exports/`。成功后会弹出 Toast 提示，说明写入了多少条事件以及存放位置。

### 保留

配置后，旧事件可按保留计划清理（参见[设置 → 审计](SETTINGS.md#审计)）。除此之外，审计日志会随使用不断增长；它与其他所有数据一同存放在同一个 `dbflux.db` 中（参见[数据与隐私](PRIVACY.md#审计与隐私)）。

## 查看审计事件

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/audit/event-details-dark.webp">
  <img src="../images/audit/event-details-light.webp" alt="展开的审计事件，显示其操作、执行者、连接、决定以及查询指纹">
</picture>

### 在 DBFlux 界面中

上文介绍的[审计查看器](#审计查看器)支持：

- 按执行者、工具 / 操作、日期范围、判定结果、类别筛选
- 将筛选结果导出为 CSV 或 JSON

当驱动通过通用的核心抽象（`CollectionPresentation`、`CollectionChildInfo`、`EventStreamTarget`）声明外部事件流时，同一个 `AuditDocument` 界面骨架也会被复用于展示这些事件流。界面不得针对具体驱动做特例处理来打开或渲染这些流。

### 直接通过 SQLite 查询

该数据库就是一个标准的 SQLite 文件，可直接查询：

```bash
sqlite3 ~/.local/share/dbflux/dbflux.db
```

常用查询：

```sql
-- 最近 24 小时的全部事件
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, level, category, action, outcome, actor_id, summary
FROM aud_audit_events
WHERE ts_ms > (unixepoch('now') - 86400) * 1000
ORDER BY ts_ms DESC;

-- 仅 MCP 工具调用
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, actor_id, object_id as tool, outcome, summary
FROM aud_audit_events
WHERE category = 'mcp'
ORDER BY ts_ms DESC;

-- 全部失败的操作
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, category, action, actor_id, error_message
FROM aud_audit_events
WHERE outcome = 'failure'
ORDER BY ts_ms DESC
LIMIT 50;

-- 按连接查询事件
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, action, driver_id, duration_ms, summary
FROM aud_audit_events
WHERE category = 'query' AND connection_id = 'your-connection-id'
ORDER BY ts_ms DESC;

-- 按类别与结果分组统计
SELECT category, outcome, count(*) as count
FROM aud_audit_events
GROUP BY category, outcome
ORDER BY category, outcome;
```

### 通过 MCP 工具（AI 客户端）

MCP 工具面提供三个审计工具（归类为 `read` 执行类别）：

```
query_audit_logs    — 按执行者、工具、日期范围、判定结果筛选事件
get_audit_entry     — 按 ID 检索单条事件
export_audit_logs   — 将筛选结果导出为 CSV 或 JSON
```

### 通过 Rust API

```rust
use dbflux_audit::{AuditService, AuditQueryFilter, AuditExportFormat};

let service = AuditService::new_sqlite_default()?;

// Query recent events
let filter = AuditQueryFilter {
    category: Some("mcp".to_string()),
    start_epoch_ms: Some(start_ms),
    limit: Some(100),
    ..Default::default()
};
let events = service.query(&filter)?;

// Export to CSV
let csv = service.export(&filter, AuditExportFormat::Csv)?;

// Export extended (all fields including details_json)
let json = service.export_extended(&filter, AuditExportFormat::Json)?;
```

## 生成审计事件

### 来自服务层

使用 `EventSink` trait。所有发出审计事件的组件都接受一个 `Arc<dyn EventSink>`：

```rust
use dbflux_core::observability::{
    EventOrigin, EventRecord, EventSink,
    types::{EventCategory, EventSeverity, EventOutcome},
    actions,
};

// Build the event
let event = EventRecord::new(
    now_epoch_ms(),
    EventSeverity::Info,
    EventCategory::Query,
    EventOutcome::Success,
)
.with_typed_action(actions::QUERY_EXECUTE)
.with_summary("SELECT executed on users table")
.with_actor_id("my-actor-id")
.with_origin(EventOrigin::local())
.with_connection_context("my-profile-id", "mydb", "postgres")
.with_object_ref("table", "users")
.with_duration_ms(42);

// Emit through the sink (injected via constructor or DI)
event_sink.record(event)?;
```

### 规范的操作常量

操作字符串定义在 `dbflux_core/src/observability/actions.rs` 中。请使用常量，不要直接写字符串：

| 常量 | 字符串 | 类别 |
|----------|--------|----------|
| `QUERY_EXECUTE` | `query_execute` | 查询 |
| `QUERY_EXECUTE_FAILED` | `query_execute_failed` | 查询 |
| `KEY_BULK_DELETE` | `key_bulk_delete` | 查询 |
| `KEY_BULK_DELETE_FAILED` | `key_bulk_delete_failed` | 查询 |
| `CONNECTION_CONNECT` | `connection_connect` | 连接 |
| `CONNECTION_DISCONNECT` | `connection_disconnect` | 连接 |
| `HOOK_EXECUTE` | `hook_execute` | Hook |
| `HOOK_EXECUTE_FAILED` | `hook_execute_failed` | Hook |
| `SCRIPT_EXECUTE` | `script_execute` | 脚本 |
| `SCRIPT_EXECUTE_FAILED` | `script_execute_failed` | 脚本 |
| `MCP_AUTHORIZE` | `mcp_authorize` | MCP |
| `MCP_APPROVE_EXECUTION` | `mcp_approve_execution` | MCP |
| `MCP_REJECT_EXECUTION` | `mcp_reject_execution` | MCP |
| `MCP_TOOL_EXECUTE` | `mcp_tool_execute` | MCP |
| `MCP_TOOL_EXECUTE_FAILED` | `mcp_tool_execute_failed` | MCP |
| `SCHEMA_VIZ_OPEN` | `schema_viz_open` | 配置 |
| `SCHEMA_VIZ_CANCEL` | `schema_viz_cancel` | 配置 |
| `SCHEMA_VIZ_ERROR` | `schema_viz_error` | 配置 |
| `SCHEMA_VIZ_LAYOUT_CHANGE` | `schema_viz_layout_change` | 配置 |
| `SCHEMA_VIZ_EXPORT_DBML` | `schema_viz_export_dbml` | 配置 |
| `SCHEMA_VIZ_EXPORT_SQL` | `schema_viz_export_sql` | 配置 |
| `SYSTEM_PANIC` | `system_panic` | 系统 |

### 必填字段清单

在调用 `record()` 之前，请确认：

1. 已设置 `action` 且非空（使用 `actions` 中的常量）
2. 已设置 `summary` 且非空（供人工阅读，一句话）
3. 已填入类别特有字段（见上表）
4. 若提供 `details_json`，其必须是合法的 JSON 对象——不能是数组或基本类型
5. `details_json` 小于 64 KiB

### 失败事件

对于失败事件，将结果设为 `EventOutcome::Failure`，并填入 `error_code` 与 `error_message`：

```rust
let event = EventRecord::new(ts_ms, EventSeverity::Error, EventCategory::Query, EventOutcome::Failure)
    .with_typed_action(actions::QUERY_EXECUTE_FAILED)
    .with_summary("Query failed: syntax error")
    .with_connection("profile-id", Some("mydb"), Some("postgres"))
    .with_error("42601", "syntax error at or near \"SELEC\"");
```

`error_message` 若包含敏感模式会被脱敏。请使用 `error_code` 承载稳定的、供程序读取的错误标识。

## 保留与清理

事件可按保留策略清理：

```rust
// Delete events older than 90 days, in batches of 500
let stats = service.purge_old_events(90, 500)?;
println!("Deleted {} events in {} batches", stats.deleted_count, stats.batches);
```

清理操作分批进行，以避免长时间写入事务。它不会自动运行——请将其加入定时后台任务或运维手册。

清理只会删除哈希链中最旧的行，并在同一事务中记录清理锚点，因此验证仍可通过，并从清理边界开始；参见[防篡改](#防篡改哈希链)。

## 防篡改（哈希链）

审计日志是一条哈希链：删除、修改、重排或插入 `aud_audit_events` 中的行都可以被发现。每一行带有三个链列：

| 列 | 含义 |
|----|------|
| `chain_seq` | 链中的位置，从 1 开始，没有空缺，唯一。 |
| `prev_hash` | `chain_seq - 1` 那一行的 `row_hash`（小写 hex）。第一行指向创世锚点：64 个 0。 |
| `row_hash` | 下述规范编码的 SHA-256（小写 hex）。 |

### 规范编码

`row_hash = SHA-256(编码)`，编码是固定的字节串，而不是 JSON，因此不涉及键顺序或文本规范化。所有整数均为大端序。

```
u64 length | "dbflux.audit.chain.v2"          域标签
32 bytes   | prev_hash （hex 的原始字节）
i64        | chain_seq
u32        | 26 后面列的数量
每一列按以下顺序：id, actor_id, tool_id, decision, reason,
classification, duration_ms, created_at, created_at_epoch_ms, level, category,
action, outcome, actor_type, source_id, summary, connection_id, database_name,
driver_id, object_type, object_id, details_json, error_code, error_message,
session_id, correlation_id:
  0x00                          NULL
  0x01 | i64                    INTEGER
  0x02 | f64 bits               REAL
  0x03 | u64 length | bytes     TEXT (UTF-8)
  0x04 | u64 length | bytes     BLOB
```

哈希覆盖 SQLite 实际存储的值及其存储类别，因此把整数改成数字相同的文本也算一次修改。它包含 `id` 和 `chain_seq`，所以重新编号或交换行同样算修改。更改列清单或编码需要新的域标签。

### 哪些内容被纳入链

- **新行。** 每次追加（`AuditService::record`、panic 钩子、每个 `EventSink` 调用方）都在一个 `BEGIN IMMEDIATE` 事务中读取链头、插入该行并写入其链列。无论同一进程还是多个进程，两个写入方都无法使链分叉：后者等待前者。`chain_seq` 上的唯一索引是最后一道防线。
- **链出现之前的行。** 迁移 057 添加链列，并记录哪些行早于链列；这些行随后按 `id` 顺序从创世锚点开始，以每批 5,000 行为单位建链，每批使用各自的短写事务（见“升级大型日志”）。它们的哈希只能证明自建链以来未被改动，无法证明此前发生过什么。仅由独立审计存储打开过的数据库（未运行迁移）以同样方式建链。只有添加链列时已存在的行才会被建链。之后出现的没有链列的行（例如升级后由旧版 DBFlux 写入的行）不会再被建链，即使再次运行迁移 057 也一样：验证会将其报告为被插入。
- **脱敏和限制不变。** 哈希基于已存储的内容计算：脱敏之后，使用查询指纹而非文本，且 `details_json` 上限为 64 KiB。

### 升级大型日志

迁移 057 只添加链列和 `aud_audit_chain_backfill` 中的一条记账行，不计算任何哈希。当时已存在的行随后按 `id` 顺序、以每批 5,000 行建链。每批是各自独立的短写事务，批与批之间暂停 100 毫秒，因此其他进程的写入方可以在批与批之间获得锁，而不是在 5 秒忙等超时后失败。一批在一次测量中约需 0.15 秒；这只是一个样本，不是上限，而在建链未完成时到达的审计写入要等待所有剩余批次（见下文）。对 1,000,000 行，建链约需 45 秒，测得的最长锁等待为 0.5 秒，出现在架构步骤。

建链可以续做。中途停止的建链会在下次启动时完成，任何进程的下一次审计写入也会完成它：先为剩余的行建链，再保存自己的事件，因此事件只有在建链成功之后才会被保存。如果某一批因锁竞争以外的错误失败，追加会返回该错误且不保存任何内容，不重试的调用方就没有记录下该事件。建链未完成期间（从链列出现的那一刻起），`verify_chain` 返回 `ChainVerifyError::BackfillInProgress`，而不是把尚未建链的行报告为被插入；请在完成后重新验证。清理或清空也会在删除任何内容之前先完成未完成的建链，因此被删除的行已建链，锚点落在已建链的行上。打开已应用全部迁移的数据库不需要写锁，除非建链仍未完成：此时打开操作会分批完成它。审计追加、清理或清空在数据库被锁定时会重试到写入期限，然后失败：默认 6 秒，可通过 `AuditRepository::with_write_deadline` 按仓库设置。连接的 5 秒 busy 超时会缩短为剩余时间，因此写入要么在期限内提交，要么不提交；用更长的自有时限来限制写入的调用方，不会在放弃之后看到该行被提交。守护进程（`dbflux-server` 的操作员通道和 MCP 守护进程）允许一次写入 6 秒，并只给存储层 4 秒，所以它们报告为未完成并撤销的复制、批准或解锁，之后不会再得到审计行。需要等待的写入会在开始等待时记录一条警告，说明它在等什么，并在放弃时再记录一条。

### 保留策略与锚点

`purge_old_events` 只删除链最旧的*前缀*：遇到第一条比截止时间新的行即停止，即使更靠后的行时间戳更早。这些已过期的行不会被忽略：`PurgeStats::held_back` 会统计它们（若清理提交后统计失败则为 `None`），链式行会在排在其前面的行过期后被删除。之后的清理只可能选中链式行：旧版本写入的、没有链列的已过期行会被统计，但永远不会被选中，请用 `clear` 删除（见“降级与恢复”）。清理绝不会在保留期结束前删除任何行。

同一事务内，它把最后删除的行（`anchor_seq`、`anchor_hash`）记录到单行表 `aud_audit_chain_anchor`，并**追加一条链式事件**：`category` 为 `system`，操作为 `system_audit_purge`，其 `details_json` 给出该锚点（`anchor_seq`、`anchor_hash`）和删除的行数 `deleted`。清空日志以同样方式追加 `system_audit_clear`，并把锚点移到链头，之后的追加会接续这条链。未删除任何行的清理不追加事件；分批清理每批追加一条事件，因此更大的 `batch_size` 会写入更少的事件。删除任何内容之前，清理会检查它将删除的最后一行，该行将成为锚点：其哈希必须格式正确且与其各列一致，下一行必须从它接续。否则清理以验证错误中止，行和锚点保持原样，因此 `verify_chain` 仍会报告该损坏。

验证从存储的锚点开始，并要求它有依据：必须等于最近一条链式清理或清空事件所指明的锚点；没有此类事件时必须是创世锚点。未经此类事件、直接写入而被移动的锚点会被报告为 `anchor_unbacked`；格式错误、指明的锚点并不早于自身、或指明的锚点比更早事件指明的更旧的事件，则是 `anchor_event_invalid`。`verify_chain` 以 `anchor_event_seq` 返回提供依据的事件序号。因此移动锚点需要一次追加，而追加会改变链头。

### 验证

```rust
use dbflux_audit::{AuditService, ChainVerifyError};

let head = service.chain_head()?;            // 保存在数据库之外

match service.verify_chain(Some(&head)) {
    Ok(verified) => println!(
        "rows {:?}..={:?} verified from anchor {}",
        verified.first_seq, verified.last_seq, verified.anchor.seq
    ),
    Err(ChainVerifyError::Broken(broken)) => {
        eprintln!("broken at seq {}: {:?}: {}", broken.seq, broken.kind, broken.detail)
    }
    Err(ChainVerifyError::BackfillInProgress) => println!("建链进行中；完成后请重新验证"),
    Err(ChainVerifyError::Storage(error)) => return Err(error.into()),
}
```

`verify_chain` 在一个读事务中读取整条链。 它在独立的连接（WAL 快照）上运行，因此追加不必等待耗时的检查。成功时返回其覆盖的范围：起点 `anchor`（创世锚点或清理边界：`anchor.seq` 及之前的行已被清理，不在覆盖范围内）、`first_seq`、`last_seq`、`verified_rows`、`head`、链头是否与调用方提供的链头比对过（`head_confirmed`），以及从未启用过链的日志的 `unchained_rows`。失败时返回第一个断裂的序号及原因：

| 类型 | 含义 |
|------|------|
| `edited` | 已存储的某一列、`prev_hash` 或 `row_hash` 与哈希不再一致，或某行没有把序号存为整数。 |
| `missing` | 缺少某个序号：有行被删除（开头、中间，或未记录的清理边界）。 |
| `reordered` | 序号顺序与 `id` 顺序不一致：行被交换或重新编号。 |
| `inserted` | 没有链列的行，或重复了某个序号的行。报告的 `seq` 是该行按 `id` 所处的位置。 |
| `link_broken` | 该行自身一致，但接在另一个前驱之后：相邻行被改写。 |
| `truncated` | 链在调用方提供的链头之前结束：尾部被删除。 |
| `head_mismatch` | 所提供链头序号处的行哈希不同。 |
| `anchor_invalid` | 记录的锚点没有存为整数序号和 SHA-256 的 hex 摘要。 |
| `anchor_unbacked` | 存储的锚点不是最近一条清理或清空事件所指明的锚点：它在没有记录的清理的情况下被移动。 |
| `anchor_event_invalid` | 清理或清空事件格式错误、指明的锚点并不早于自身，或指明的锚点比更早事件指明的更旧。 |
| `head_purged` | 所提供的链头早于锚点，因此无法核对。这不是篡改。 |

分类是尽力而为的；可靠的是第一个断裂的序号。运行此验证的 `dbflux-server` 命令是后续工作：在它出现之前，请在代码中调用 `AuditService::verify_chain`。

### 降级与恢复

早于哈希链的 DBFlux 版本写入的行没有链列，其保留清理也按时间戳删除行。旧版本写入日志后，验证会报告 `inserted`（没有链列的行）或 `missing`（序号空缺），并提示旧版本可能写入过该日志。不要对已启用链的日志运行旧版本。若要有意恢复：

1. 保留证据：`AuditService::export_extended`（JSON）包含每一行的链列，`verify_chain` 会指出第一个断裂的序号。该序号是验证发现第一个失败的位置，并不证明它之前的每一行都通过了每项检查：验证先检查各行，再检查锚点和传入的链头。该序号之前的行可以凭导出文件重新验证，但 `tool_id` 和 `decision` 为空、而 `action` 或 `outcome` 不为空的遗留行除外：导出会把它们显示为映射值，因此无法凭导出文件重新计算其 `row_hash`。在此步骤之前，请停止所有写入审计事件的进程（桌面应用、`dbflux-server`、MCP 和代理进程），让它们待处理的写入完成，并保持停止直到第 2 步完成：在备份与 `clear` 之间写入的事件既不在备份中，也不在新日志中。在下一步之前，请在数据库上运行 `verify_chain` 并复制 SQLite 文件。
2. 按第 1 步重新验证并备份数据库后，用 `AuditRepository::clear` 重新锚定。清理只删除链式行，因此可以越过链式行的损坏重新锚定，但永远不会删除旧版本写入的、没有链列的行；对这类行，`clear` 是唯一办法。它会删除这些行，并追加一条指明新锚点的链式 `system_audit_clear` 事件，因此重新锚定本身也被记录，链从原来的链头继续。未导出的行将丢失。如果 `clear` 因无法读取链头行的哈希而失败，它会回滚且不改变任何内容。请把原文件保留作证据，并在副本上操作：在副本中用 SQL 删除哈希无法读取的行及其之后的所有行，然后对副本运行 `clear`。这样新锚点指明的是损坏之前的那一行，而不是旧链头。这要求副本在删除之后仍保留一条链式行。如果一条也不剩（仅存的行是支撑已移动锚点的清理或清空事件），`clear` 没有可删除的内容，也不会写入事件，验证仍报告 `anchor_unbacked`：不要使用这一备选办法。请把原文件保留作证据，并在数据库的另一份副本上开始新日志：在该副本中用 `DELETE FROM aud_audit_events; DELETE FROM aud_audit_chain_anchor;` 删除审计行和锚点，链便从创世锚点重新开始。

如果代价太大，则把日志从第一个断裂的序号起视为未验证，并凭导出文件重新验证；上述遗留行则需在数据库中验证。

### 链头哈希与链做不到的事

哈希链能发现无法重新计算链的人所做的篡改。**它无法阻止能够写入数据库文件的攻击者：他们可以重写第一处改动之后的每一行和每个哈希，链依然会通过验证。** 外部链头可以缩小这一缺口：

- **外部链头能证明什么。** 把之前记录并保存在数据库之外的链头（`chain_seq`、`row_hash`）作为 `expected_head` 传入，只在它自己的序号处进行比较，可证明：链在该序号处持有该哈希，或在保留的行上，或在清理、清空之后作为锚点本身（原来的行不必仍然存在）；并且从锚点到它的各行都未被修改且顺序正确。已记录链头之后的行只相互比对：链头不会认证其后追加的任何内容。锚点由已记录的清理或清空事件提供依据，如上所述。尾部被删而变短的链是 `truncated`，但仅限于已记录链头及其之前的行：在其之后追加又被删除的行不会被发现。
- **它不能证明什么。** 锚点之前的行仍然存在：清理和清空本来就会删除它们。能重新计算哈希的写入方可以删除旧行，追加一条指明新锚点的伪造 `system_audit_purge` 事件，链仍会通过验证。这种删除并非无声无息：它是新序号上的链式事件，结果中的 `anchor` 和 `anchor_event_seq` 会显示出来。请把 `anchor` 与链头一起记录，并把并非由你执行清理而移动的锚点视为警报。
- **被截断的尾部本身可以通过验证。** 没有 `expected_head` 时，删除最新的行会留下一条更短但内部一致的链。
- **外部锚点是缓解手段。** 定期（每次清理之后、每天，或会话结束时）把链头哈希导出到数据库写入方无法改写的地方：工单、带保留策略的对象存储、签名日志、仅追加的远程存储。已记录的链头只能固定过去，对其后追加的行没有作用。

用 `AuditService::chain_head()` 或 SQL 读取链头：

```sql
SELECT chain_seq, row_hash FROM aud_audit_events WHERE chain_seq IS NOT NULL
  ORDER BY chain_seq DESC LIMIT 1;
-- 日志为空或已全部清理：
SELECT anchor_seq, anchor_hash FROM aud_audit_chain_anchor WHERE id = 1;
-- 在从未有过链式行的日志上，两条查询都没有结果：此时链头是创世检查点，
-- 即 chain_seq 0 和 64 个零（chain_head() 会返回它）。
```

扩展导出（`AuditService::export_extended`，JSON 和 CSV）为每一行包含 `chain_seq`、`prev_hash` 和 `row_hash`，因此 `chain_seq` 最大的导出行只有在导出完整时才是链头：没有过滤、没有数量限制、没有分页，因为其中任何一项都可能漏掉最新的行（也不是时间戳最新的行：行可以带任意 `created_at_epoch_ms`）。可靠的来源是 `AuditService::chain_head()`，它不取决于导出的方式。基础导出不包含。导出会把为空的遗留 `tool_id` 或 `decision` 显示为其映射值；这样的行只能在数据库中重新计算哈希。导出按从旧到新排列。链列中存放了与链写入的存储类别不同的值的行仍会被导出，这些字段为空并设置 `chain_metadata_malformed`（CSV 中为一列；JSON 中仅在为真时出现的键），因此即使存在 `verify_chain` 报告的损坏，证据导出仍可使用。普通查询不读取链列。

验证也无法证明清理只删除了应删除的行：锚点取的是最后被删除行的已存储哈希。

## 从 tracing 到审计的桥接

tracing 桥接会捕获所有 DBFlux crate 中由 `log::*!` 与 `tracing::*!` 宏发出的结构化事件，并写入同一张 `aud_audit_events` 表，无需改动调用点。

### 事件流转

```mermaid
flowchart TD
    LOG["log::warn!(...)"] --> BRIDGE["LogTracer（tracing-log）"]
    BRIDGE --> EVENT["tracing 事件"]
    TRACING["tracing::info!(...)"] --> EVENT
    EVENT --> LAYER["AuditLayer::on_event"]
    LAYER -->|级别门控 + 递归防护| CHANNEL["有界 mpsc::sync_channel（512）"]
    CHANNEL --> DRAIN["排空线程"]
    DRAIN -->|AuditService::record| TABLE[("aud_audit_events（SQLite）")]
```

### 桥接允许的类别

经桥接捕获的所有事件，其类别一律设为 `System`。这是 V1 阶段的取舍：自由格式的日志事件不携带其他类别所要求的结构化字段（`connection_id`、`object_type`、`object_id`），若路由到 `Connection` 或 `Config`，会导致 `validate_event` 将其拒绝。`dbflux_core/src/observability/tracing_bridge/category.rs` 中的 `PREFIX_CATEGORY_MAP` 会把模块前缀映射到预期类别，仅供文档说明之用；运行时解析出的类别一律强制归为 `System`。

### 捕获阈值

只有级别不低于所配置的 `log_capture_min_level` 的事件才会写入审计存储。`TRACE` 与 `DEBUG` 是硬性过滤项——无论阈值如何配置，都不会写入。

阈值以 `u8` 序号形式存放在 `Arc<AtomicU8>` 中，更新时无需重新初始化订阅者。映射关系如下：

| 严重级别 | 序号 |
|----------|---------|
| Trace    | 0       |
| Debug    | 1       |
| Info     | 2       |
| Warn     | 3       |
| Error    | 4       |

默认阈值为 `Info`（序号 2）。

### 设置阈值

在 DBFlux 界面中：**设置 → 审计 → 日志捕获 → 最低日志级别** 下拉框。选择级别并保存后，该值会持久化到 `cfg_audit_settings.log_capture_min_level`（该列由迁移 014 添加），并以原子方式应用于桥接——无需重启。

直接在 SQLite 中设置：

```sql
UPDATE cfg_audit_settings SET log_capture_min_level = 'warn';
```

有效取值：`trace`、`debug`、`info`、`warn`、`error`。

### 丢弃计数器

当有界通道已满（默认 512 条事件，可通过 `BridgeConfig::queue_capacity` 配置）时，桥接会丢弃新到的事件而不是阻塞，并递增一个 `Arc<AtomicU64>` 丢弃计数器。这样可以避免审计路径给应用代码带来背压。当前丢弃数可通过 `BridgeHandle::drop_count()` 获取，并经 `AuditService::dropped_log_event_count()` 暴露用于可观测性，但在 V1 阶段不会持久化，也不会在界面中展示。

### 启动窗口期

从进程启动到 Sink 安装完成之间存在一个短暂的窗口：此期间事件会被捕获到排空通道中，但尚未刷入 SQLite——Sink 是在 `AppState` 构造完成且首次读取审计设置之后才安装的。该窗口内处于在途状态的事件会保留在有界通道中，待 Sink 安装后再投递。若通道在启动窗口期内被填满，事件会被丢弃并计入计数。

### 递归防护

`dbflux_core::observability::tracing_bridge` 自身发出的事件被排除在桥接之外，以防止桥接自身的诊断信息回流形成反馈循环。该限制由 `AuditLayer::on_event` 中检查的 `BRIDGE_INTERNAL_TARGET` 常量强制执行。

### 目标白名单

只有 `target` 以 `dbflux` 开头的事件才会镜像到审计存储。`gpui`、`blade_graphics`、`naga`、`wgpu`、`hyper`、`tokio` 等上游依赖会大量输出 `INFO` 级别的跟踪信息（渲染循环的纹理与缓冲区生命周期、surface 呈现模式、HTTP 请求生命周期等），若不加以过滤，这些运维噪音会淹没审计日志，而对事后排查毫无价值。

这些事件仍会经过 fmt 层，并按 `RUST_LOG` 的设置在 stderr（或日志文件）中保持可见。该门控位于 `layer.rs` 的 `passes_target_gate` 中，在构造记录之前执行。

若要审计来自非 `dbflux` 来源的事件，请将该次输出包装到 dbflux 模块中，并以 dbflux 目标重新发出——桥接有意不放行上游目标。

### 具名跟踪字段

桥接会识别跟踪事件上的以下具名字段，并将其映射到 `EventRecord` 的对应字段：

| 跟踪字段 | `EventRecord` 字段 |
|---------------|---------------------|
| `message` | `summary` |
| `category` | `category`（强制归为 `System`） |

`actor_type`、`actor_id`、`connection_id`、`database_name`、`driver_id`、`action`、`outcome` 与 `details_json` 这些字段同样会被识别，并映射到 `EventRecord` 中的同名字段。

未识别的字段会以 JSON 对象的形式累积到 `details_json` 中。若消息超过 512 个字符，会用 `…` 截断，完整消息存放在 `details_json["message"]` 里。

桥接还会把 `correlation_id` 直接映射到 `EventRecord.correlation_id`（而不是放进 `details_json`），从而实现面向用户的错误 Toast 提示与其对应审计记录之间的跨组件关联。

### 面向用户的错误事件

面向用户的错误（存储失败、驱动错误、网络问题、配置持久化失败）通过 `dbflux_ui_base::user_error` 的 `report_error` / `report_error_async` 上报。每次调用都会发出一个流经桥接的跟踪事件，同时推送一条 Toast 提示。

跟踪事件的结构：

| 跟踪字段 | 取值 |
|---------------|-------|
| `target` | `dbflux_ui::user_error` |
| `action` | `user_error` |
| `outcome` | `failure` |
| `kind` | `ErrorKind` 的字符串形式（`storage`、`network`、`auth`、`hook`、`driver`、`user`、`config`） |
| `correlation_id` | UUID v7，用于将 Toast 提示与审计记录关联起来 |
| `message` | Toast 提示中显示的可读摘要 |
| `cause` | Toast 提示代码块中显示的底层错误文本。错误没有原因时省略；存储在 `details_json` 中 |
| `suggested_action` | Toast 提示正文中显示的后续建议。未设置时省略；存储在 `details_json` 中 |

`correlation_id` 字段由 `AuditFieldVisitor` 提取到 `EventRecord.correlation_id` 中。注意：该访问器把 `record_str`（Display 标记符 `%val`）与 `record_debug`（Debug 标记符 `?val`）都交由同一个 `record_string_by_name` 分发器处理，因此将来新增的类型化槽位无论调用方使用哪种标记符都能被识别。

从界面回到审计文档有两条路径：

- **每条 Toast 提示上的「在审计中查看」操作** — 发出 `OpenAuditRequested(Some(correlation_id))`。工作区会打开（或聚焦）审计文档，并应用匹配的关联筛选，使用户看到的正是与该 Toast 提示绑定的那一条事件。`report_error` 还会把该错误记录到本次会话的通知中心（`AppStateEntity::notifications`），其所在行通过同一事件提供相同的操作。
- **点击状态栏错误徽标** — 发出 `OpenAuditRequested(None)`。工作区会打开审计文档，并应用默认的用户错误筛选（在最近时间窗口内 `target = dbflux_ui::user_error`），便于用户浏览近期所有面向用户的失败。

两个事件都经由 `AppStateEntity::request_open_audit` 流转，因此工作区只需订阅一次。

从 `EventSeverity` 到日志级别的映射：

- `EventSeverity::Info` 与 `EventSeverity::Warn` — 以 `WARN` 级别发出；会做节流（5 令牌桶，每 2 秒补充 1 个，按级别分别计算）
- `EventSeverity::Error` 与 `EventSeverity::Fatal` — 以 `ERROR` 级别发出；不节流

### 启用桥接

桥接通过在编译 `dbflux_core` 时启用 `tracing-bridge` 特性来开启（`dbflux`、`dbflux_mcp_server` 默认开启）。在进程启动时调用一次 `init_tracing(BridgeConfig { .. })`：

```rust
use dbflux_core::observability::tracing_bridge::{init_tracing, BridgeConfig, FmtWriter};

let handle = init_tracing(BridgeConfig {
    include_audit_layer: true,
    fmt_writer: FmtWriter::Stderr,
    env_filter_default: "info",
    ..BridgeConfig::default()
})?;

// Later, after AuditService is ready:
handle.install_sink(Arc::new(audit_service));
```

`dbflux_driver_host` 使用 `include_audit_layer: false`，因为驱动宿主进程是临时性的，且无法访问审计用的 SQLite 数据库。

### 关键文件

| 文件 | 职责 |
|------|------|
| `crates/dbflux_core/src/observability/tracing_bridge/mod.rs` | `init_tracing`、`BridgeHandle`、`BridgeConfig`、`LevelCode` |
| `crates/dbflux_core/src/observability/tracing_bridge/layer.rs` | `AuditLayer`、`AuditFieldVisitor`、级别门控 |
| `crates/dbflux_core/src/observability/tracing_bridge/category.rs` | `PREFIX_CATEGORY_MAP`、`resolve_category`、`BRIDGE_INTERNAL_TARGET` |
| `crates/dbflux_storage/src/migrations/mod_014_audit_settings_log_capture_min_level.rs` | 为 `cfg_audit_settings` 添加 `log_capture_min_level` 列 |

## 外部审计事件上报（RPC 驱动与认证提供程序）

外部 RPC 驱动（协议 v1.2+）与认证提供程序（协议 v1.3+）可将审计事件作为中间响应帧回传给宿主应用。宿主应用在写入 `aud_audit_events` 之前会执行严格的净化处理。

### 宿主主导的策略

宿主应用掌握全部身份、关联与限流字段。外部服务永远无法伪造自身身份，也无法声明其无权使用的审计类别。

| 字段 | 来源 |
|-------|--------|
| `actor_type` | 始终为 `ExternalDriver` 或 `ExternalAuthProvider` |
| `source_id` | 始终为 `ExternalDriver` / `ExternalAuthProvider` 加上已注册的 `socket_id` |
| `actor_id` | 始终为 `rpc:<socket_id>` |
| `connection_id` | 由宿主应用依据会话上下文提供（可能为 `None`） |
| `database_name` | 由宿主应用依据会话上下文提供（可能为 `None`） |
| `driver_id` | 始终为 `rpc:<socket_id>` |
| `correlation_id` | 由宿主应用生成；驱动为每个会话一个，认证提供程序为每个请求一个 |
| `ts_ms` | 由服务提供，但若与宿主挂钟时间的偏差超过 5 分钟则会被钳制 |

`correlation_id` 在结构上就保证了由宿主应用生成，因为 `AuditEventEmitDto`（IPC 载荷类型）根本没有 `correlation_id` 字段。外部服务无法提供该值——这个字段在设计时（ADR-3）就被有意从 DTO 中省略，而不是先接收再校验丢弃。因此，「驱动 DTO 携带伪造的 correlation_id、宿主在运行时覆盖它」这种情形在类型层面就不可能发生；存入的值始终由宿主的关联 ID 分配逻辑产生。

### 类别白名单

驱动可上报 `Connection`、`Query` 与 `System` 事件。认证提供程序只能上报 `Connection` 事件。任何携带未授权类别的帧都会被静默丢弃。

### 限流

每个外部服务（按 `socket_id` 计）通过令牌桶限制为每 60 秒 100 个事件。超出配额的帧会被丢弃，并计入 `AuditService::external_audit_dropped_count()`。

### 启用开关

- **驱动**：驱动必须在其 hello 响应中包含 `DriverCapability::AuditEmit`（协议 v1.2+）。未声明该能力的驱动所发送的帧会被静默丢弃。
- **认证提供程序**：提供程序必须在其 hello 响应中设置 `audit_emit_opt_in: true`（协议 v1.3+）。未选择启用的提供程序所发送的帧会被静默丢弃。

### 每个上报帧的必填字段

发出的 `AuditEventEmitDto` 必须带有非空的 `action` 与 `summary`。未通过此检查的帧会被静默丢弃。

### 传输机制

上报的帧以 `done=false` 的中间帧形式，夹在正常的响应序列中到达。传输层（`dbflux_driver_ipc` 中的 `RpcClient`、`dbflux_ipc` 中的 `RpcAuthProvider::dispatch_request_loop`）会在它们到达调用方之前将其拦截。调用方只会看到最终帧。

### 关键文件

| 文件 | 职责 |
|------|------|
| `crates/dbflux_ipc/src/audit.rs` | `AuditEventEmitDto`、`ExternalAuditEmitter` trait、`ExternalAuditSource` |
| `crates/dbflux_app/src/rpc_services/external_audit.rs` | `ExternalAuditSink`、令牌桶限流器、净化流水线 |
| `crates/dbflux_driver_ipc/src/transport.rs` | `RpcClient::send_raw` 拦截驱动的上报帧 |
| `crates/dbflux_ipc/src/auth_provider_client.rs` | `dispatch_request_loop` 拦截认证提供程序的上报帧 |

## 架构

```
[服务层]
  |  通过 EventSink trait 发出 EventRecord
  v
AuditService              (dbflux_audit/src/lib.rs)
  |  校验 → 生成查询文本指纹 → 脱敏敏感值 → 强制大小限制
  v
SqliteAuditStore          (dbflux_audit/src/store/sqlite.rs)
  |  委托给 AuditRepository
  v
AuditRepository           (dbflux_storage/src/repositories/audit.rs)
  |  插入 aud_audit_events
  v
~/.local/share/dbflux/dbflux.db
```

关键文件：

| 文件 | 职责 |
|------|------|
| `crates/dbflux_core/src/observability/types.rs` | `EventRecord` 及全部枚举类型 |
| `crates/dbflux_core/src/observability/actions.rs` | 规范的操作字符串常量 |
| `crates/dbflux_audit/src/lib.rs` | `AuditService` — 校验、预处理、记录 |
| `crates/dbflux_audit/src/query.rs` | `AuditQueryFilter` |
| `crates/dbflux_audit/src/export.rs` | CSV / JSON 导出（基础版与扩展版） |
| `crates/dbflux_audit/src/redaction.rs` | 敏感值脱敏逻辑 |
| `crates/dbflux_audit/src/purge.rs` | 基于保留策略的事件清理 |
| `crates/dbflux_audit/src/store/sqlite.rs` | SQLite 存储适配器 |
| `crates/dbflux_storage/src/repositories/audit.rs` | `AuditRepository` + `AuditEventDto` |
| `crates/dbflux_storage/src/repositories/audit_chain/` | 哈希链：规范编码、封存、清理锚点、验证 |
| `crates/dbflux_storage/src/migrations/mod_057_aud_audit_hash_chain.rs` | 链列、锚点表、为现有行建链 |
