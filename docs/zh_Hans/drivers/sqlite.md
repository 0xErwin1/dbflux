# SQLite

嵌入式、基于文件的数据库。

## 速览

- **类别** —— 关系型
- **查询语言** —— SQL
- **URI 方案** —— `sqlite`

## 功能

- 嵌入式 SQLite 关系型驱动程序，使用基于文件的数据库路径。
- 原生控制台（`NATIVE_CONSOLE`）：表会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 一次运行一行 SQL 语句，并使用编辑器的校验、危险查询确认、审计记录和查询历史。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此控制台命令会带上编辑器的行数上限。
- 支持 SQL 执行、Schema 发现、视图、索引、外键、CHECK 约束与唯一约束。
- 通过 SQLite 的中断句柄支持查询取消，并由一个进度处理器在语句运行期间检查取消请求，因此在第一条语句开始之前到达的取消仍会结束查询。
- 包含面向 CRUD、索引、重建索引（reindex）、创建表与删除表的 SQL/代码生成。
- 通过 schema diff 创建的新表会在 `CREATE TABLE` 内声明其外键（`CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE`），因为 SQLite 之后无法再添加外键；表按被引用者优先的顺序创建，新表之间的循环会被拒绝。普通的“Generate SQL → CREATE TABLE”文本不变，也不包含外键。
- 多语句脚本（若干以 `;` 分隔的语句）会被切分并逐条执行，每条都走预编译路径，每个语句返回一个结果集。（`rusqlite::prepare` 只会解析字符串中的第一条语句，因此脚本必须先切分。）
- 对每条产生行的单条语句（`SELECT`、`PRAGMA`、`EXPLAIN`、`WITH ... SELECT`、`VALUES` 以及带 `RETURNING` 的 DML）强制执行请求的行数上限：迭代过程中只保留请求的行，迭代会一直抽干到结束，因此变更（mutation）的效果总是完整落盘，迟到的逐行错误仍然会传播，并且只有确实省略了行时结果才报告截断。
- 带行数上限的多语句批次会逐条执行，整个请求共享同一个行数预算。批次使用 SQLite 自身的词法分析器切分，因此反斜杠不是转义符，字面量、注释和触发器主体中的分号不会切分语句；末尾的注释或分号不会产生额外的语句。每条产生行的语句只在预算尚有剩余时保留行，预算耗尽之后的语句仍会执行，并且批次与不带上限的批次完全一样，在第一个失败处停止。
- 在任何预编译或执行之前拒绝无法安全设定边界的请求：指向实例指标（metrics）或检查器（inspectors）的带行数上限请求，以及请求的语句超时。
- 数据传输引擎：原生的多行 `INSERT` 批量装载（`BULK_INSERT`）、依据源表列生成的驱动程序原生 `CREATE TABLE` DDL，以及用于外键安全迁移的按连接参照完整性开关（`PRAGMA foreign_keys`）。
- 在 SQLite 提供位置时，报告其拒绝语句的位置：语法错误会带有出错标记的字节偏移量（`rusqlite::Error::SqlInputError`），当语句是脚本中的多条语句之一时，会按该语句的起始位置平移，编辑器会标出该标记。 只有发送的文本仍与编辑器中的文本一致时，编辑器才会标出该标记：错误返回前有编辑，或发送前文本发生变化，则不会有标记。 没有出错标记的错误（例如不完整的 `SELECT * FROM`）没有位置，也不会标记。
- 结构化查询计划（`Connection::query_plan`）：对恰好一条语句运行 `EXPLAIN QUERY PLAN`，因此该语句不会被执行，并根据 `id`/`parent` 行构建计划树（操作、关系、索引、访问条件）。SQLite 不报告成本或行数预估。包含多条语句的查询或空查询会在发送任何内容之前被拒绝。
- 通过 schema diff 重命名列：原生 `ALTER TABLE ... RENAME COLUMN ... TO ...`（`CodeGenerator::generate_rename_column`），无需重建表，归类为 `Admin`。在一次选择中，重命名或新增列可以与托管的修改或删除组合：先执行修改或删除（被重命名的列使用其旧名称指定），然后在一个原生事务中执行重命名和新增。这样的请求不是表级原子的，预览也会如此标明：如果新增或重命名失败，之前已应用的表变更仍然保留。新增和重命名会在规划阶段校验（已存在的名称、没有默认值的 NOT NULL、非常量默认值），因此无法成功的请求会在执行任何操作之前整体被拒绝。

## 限制

- 导入的连接如果路径位于网络共享上（`\\host\share`，或指向其他主机的 `file:` URI），只有在导入预览中获得你的允许才会保留该路径。
- 仅支持本地文件；没有网络传输、SSH 隧道，也没有 TLS/SSL 模式。
- 请求的行数上限是保留上限，不是引擎侧的限额：语句仍会在内嵌引擎中完整执行，超出上限的所有行都会被观察后丢弃，并且不施加任何字节、内存或时间预算 —— sorter 与 `RETURNING` 的内存分配不受上限约束。带行数上限的变更会完成其全部效果。
- 切分带行数上限的批次不会预编译任何内容，但会在每个 `;` 处用 SQLite 的词法分析器检查语句文本，对于字面量、注释或触发器主体中含有大量分号的语句，其开销与语句长度呈二次方关系。不带上限的批次保留原有的切分执行行为。
- 不带行数上限时，`WITH ... SELECT`、`VALUES` 以及带 `RETURNING` 的 DML 保留原有行为：语句已经执行之后才报告不支持的执行错误。
- 指向驱动程序实例指标或检查器的带行数上限请求会在连接锁或任何 dispatch 之前被拒绝 —— 尽管驱动程序未声明实例目录，公开的请求类型仍可能携带这些上下文 —— 而不带上限的请求保持现有行为。
- 请求的语句超时（`QueryRequest::statement_timeout`）不受支持，会在执行前被拒绝。不带上限的普通查询仍可通过现有的中断路径取消。
- 无法通过 schema diff 添加、删除或修改主键、外键、唯一约束和检查约束：SQLite 没有针对它们的 `ALTER TABLE` 形式，需要重建表。每一个此类变更都会被拒绝，并给出提及 SQLite 的原因；托管的表变更从不包含它们。
- 仅支持 SQL 的驱动程序；不提供文档型或键值 API。
- SQLite 的 Schema 模型没有服务端的多 schema 命名空间与之对应。
- 没有 `TRUNCATE TABLE` 语句；数据传输引擎的 Truncate 装载选项对 SQLite 目标不可用（未设置 `DriverCapabilities::TRUNCATE_TABLE`）。
- 架构发现只列出索引中有名称的列：表达式列（例如 `CREATE INDEX ... ON t (lower(name), id)` 中的 `lower(name)`）不会出现在索引的列列表中。
- 只读强制：DBFlux 作为读取无人值守执行的请求（MCP `execute_script` 中分类为 `Read` 或 `Metadata` 的脚本、编辑器自动刷新）在 `PRAGMA query_only` 下运行，该设置在每条语句前都会检查，结束后恢复；在已打开的事务中会被拒绝。SQLite 会拒绝对数据库的写入，但不会阻止已加载扩展或应用定义函数的副作用；真正的边界仍是文件权限。
- 不支持分析查询计划（实际行数与耗时）；SQLite 没有 `EXPLAIN ANALYZE`，因此计划视图只提供预估计划。

## DDL 能力

### 事务性 DDL

SQLite 支持**事务性 DDL** —— 手动 DDL 操作可以包在事务中并回滚：

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone TEXT NULL;
-- 验证这项改动
ROLLBACK;  -- 出现问题时可以安全回滚
```

托管表更改有所不同：其规划器要求使用自动提交连接，因为驱动程序负责每张表的事务。

### 托管 ALTER TABLE

对于纯 `DROP COLUMN` 请求，当链接的 SQLite 版本支持时，DBFlux 会优先使用 SQLite 原生的 `DROP COLUMN` 路径。原生删除保留 SQLite 自身的接受规则，不受重建语法限制。DBFlux 仍会预检已知依赖项，SQLite 也会在执行时再次验证请求。当保留下来的 CHECK 使用了被删除的列时，删除会在准备阶段被拒绝并指出该 CHECK（“SQLite native DROP found known dependency: CHECK constraint on main.{table}.{owner} uses selected column {column}”，表级约束则为“table CHECK constraint {clause} on main.{table}”）。重建语法无法解析的表会跳过该检查，列自身的 CHECK 也不会阻止删除该列。

对于选定的类型、可空性或默认值变更，以及当链接的 SQLite 版本没有原生 `DROP COLUMN` 时的纯删除，DBFlux 会保守地重建 `main` schema 中的一张表。重建请求也可以将这些列变更与删除操作组合。

重建会复制保留的行，不进行强制类型转换、数据转换或回填。它会精确保留已验证的行标识和存储值；变更后的默认值仅适用于未来插入。因此，当现有行不兼容时，将列改为必填可能失败。已经违反 CHECK 的行（在 `PRAGMA ignore_check_constraints` 下写入时可能出现）会使复制失败；重建会回滚并返回“SQLite rebuild cannot copy existing rows: they violate CHECK constraint {name or expression}”，提示为“Fix or remove the rows that violate the CHECK constraint, then retry”。

准备过程是只读的。通用 UI 和 MCP 中展示的预览是不可变、说明性的生命周期描述，不是可执行的应用 SQL。驱动程序负责私有替换表、复制和精确比较、源表替换、已验证显式索引的恢复以及最终验证。

每次重建仅对一张表具有原子性。发生故障时，驱动程序会验证回滚和连接设置的恢复。清理失败会保持可见；仅在事务状态不确定或无法恢复连接设置时，连接才会被隔离，直到重新连接。不存在跨表原子性。

#### 重建范围

重建路径仅接受能够证明在 `main` schema 中安全的表形态。它会原样保留列级和表级 CHECK 约束以及带括号的 DEFAULT 表达式；当保留下来的 CHECK 使用了被删除或更改的列，或用表名限定列时，会拒绝该更改。它也会原样保留生成列（`GENERATED ALWAYS AS (expr)` 或 `AS (expr)`，`STORED` 或 `VIRTUAL`），并且因为 SQLite 会重新计算，生成列不参与行复制；保留下来的 `STORED` 值会与源行比较，会改变其中任何一个值的重建将失败并回滚。生成列可以被删除但不能被更改，保留下来的生成列所使用的列也不能被删除或更改。例如，它会拒绝虚拟表的隐藏列、`AUTOINCREMENT`、`STRICT`、`WITHOUT ROWID`、视图或触发器、表达式或部分索引、附加 schema，以及调用方拥有的活动事务。默认值可以保留、移除或设置为单个字面量（数字、字符串、blob、`NULL`、`TRUE`、`FALSE` 或 `CURRENT_*`）；设置为表达式会在执行任何操作之前被拒绝（“SQLite rebuild cannot reconstruct main.{table}: a DEFAULT change must be a single literal value (number, string, blob, NULL, TRUE, FALSE, CURRENT_TIME, CURRENT_DATE or CURRENT_TIMESTAMP), not an expression: {value}”）。这些限制仅适用于重建：适用的原生纯删除不会仅因超出重建语法而被拒绝。

### 索引操作

**CREATE INDEX**：
- 在此期间锁住数据库（阻塞写入）
- 没有并发选项（与 PostgreSQL 不同）

**DROP INDEX**：
- 快（仅涉及元数据）

**REINDEX**：
- 重建索引（锁住数据库）

### 约束

**添加约束**：
- SQLite 在 `INSERT`/`UPDATE` 时校验约束
- 无法为已有的表添加约束（需要重建表）

**外键**：
- 默认关闭（必须用 `PRAGMA foreign_keys = ON` 启用）
- 无法添加到已有的表（需要重建表）

### 已知限制

- 托管表更改规划器会变更选定的类型、可空性、默认值和删除操作；它不会向现有表添加约束。
- 重建会严格限制为上文所述已验证的表形态。
- 不能并发创建索引（会锁住数据库）。
- 动态类型（列类型只是建议性的）。

### 最佳实践

1. **对手动 DDL 使用事务** —— 托管表更改要求自动提交。
2. **提前规划 Schema** —— 事后修改很困难。
3. **检查托管 ALTER 预览** —— 它仅供说明；应通过 DBFlux 应用，而不是执行其中的语句。
4. **单独规划不支持的表形态** —— 重建路径会拒绝视图、触发器和其他未经验证的形态。
5. **先在副本上测试** —— 尤其是在托管重建之前。
6. **启用外键** —— 修改 Schema 之前先执行 `PRAGMA foreign_keys = ON`。
7. **使用 VACUUM** —— 在 `DROP TABLE` 或重建表之后回收磁盘空间。
