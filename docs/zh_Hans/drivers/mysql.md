# MySQL 与 MariaDB

广受欢迎的开源关系型数据库。

## 速览

- **类别** —— 关系型
- **查询语言** —— SQL
- **默认端口** —— 3306
- **URI 方案** —— `mysql`

## 功能

- 在同一个 crate 中提供 MySQL 与 MariaDB 的关系型驱动程序实现。
- 原生控制台（`NATIVE_CONSOLE`）：表会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 一次运行一行 SQL 语句，并使用编辑器的校验、危险查询确认、审计记录和查询历史。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此控制台命令会带上编辑器的行数上限。
- 支持 SQL 执行、Schema 发现、索引、外键、CHECK 约束与唯一约束。
- 以 MySQL 存储的精确小数展示 `DECIMAL` 取值。
- 支持身份认证、SSH 隧道，以及 URI/手动两种连接模式。
- TLS 支持五种原生 SSL 模式（`DISABLED`、`PREFERRED`、`REQUIRED`、`VERIFY_CA`、`VERIFY_IDENTITY`）：`VERIFY_CA` 会校验证书链但跳过主机名校验，`VERIFY_IDENTITY` 则两者都校验。自定义根 CA 会在校验模式下取代系统信任库；客户端证书 + 私钥可启用双向 TLS。使用 `rustls`/`aws-lc-rs` 后端。
- SSL 模式在读取配置文件时只规范化一次：去掉首尾空白并转为大写，因此手工编辑的 `preferred`、`verify_ca` 或 `Verify_Identity` 会被读作规范模式。这改变了手工编辑的非规范写法在桌面端的行为。以前只识别完全大写的写法，其他写法都会落入未知模式分支，该分支使用 TLS 连接、接受无效证书且从不回退到明文。现在小写的 `preferred` 在服务器不提供 TLS 时会回退到明文，而以前它会失败而不是不使用 TLS 连接；小写的 `disabled` 不使用 TLS 连接，而以前会使用 TLS；小写的 `verify_ca` 和 `verify_identity` 会校验证书链（`verify_identity` 还校验主机名），而以前会接受无效证书；小写的 `required` 不变。保留规范化是因为它对校验模式而言是更安全的解读，而 Connection Manager 写入的是大写写法，所以只有手工编辑的配置文件受影响。
- 严格出站 TLS（C1'，默认的严格出口模式无头服务器；宽松模式下配置按其设置连接）：连接设置中带有 `egress_tls = "true"` 的配置文件只能以 `VERIFY_IDENTITY` 连接；其他所有模式 —— 包括接受无效证书的模式（`PREFERRED`、`REQUIRED`、未知值）、`DISABLED` 和 `VERIFY_CA` —— 都会在任何连接尝试之前被拒绝，错误信息会指明模式和主机，表单路径和隧道路径均如此。通过基于监听器的 SSH 隧道（桌面端的隧道）时，即使是 `VERIFY_IDENTITY` 也会被拒绝，并返回指明数据库主机的类型化错误，因为客户端校验的会是隧道的回环监听器而不是数据库主机（见“限制”）；在那里只有堡垒机回环例外可以连接。在提供的流之上（下一条），`VERIFY_IDENTITY` 会被接受，因为它校验的是真实主机。URI 配置文件被直接拒绝，因为在此驱动程序中 mysql URI 无法携带 TLS 设置。唯一的例外是堡垒机回环：设置了 `egress_tunnel_loopback = "true"` 且数据库目标是堡垒机自身回环（`127.0.0.1`、`::1` 或 `localhost`）的 SSH 隧道配置文件会沿用其配置的模式，因为 SSH 通道之后不再有未加密的网络跳。这些标志是布尔值：`true` 或 `false`（不区分大小写），任何其他值都会拒绝连接，错误信息会指明键和值（以前手工编辑成其他写法的配置文件会悄悄保持非严格模式，现在在桌面端同样会被拒绝）。`ssh_host_key_pin = "SHA256:<指纹>"` 可选地固定堡垒机的主机密钥：SSH 隧道只连接出示完全相同密钥的堡垒机（带有匹配指纹的未知主机会作为显式决定被记录，其他任何密钥都会被拒绝），格式错误的指纹会拒绝连接并指明键名，未设置时由已记录的主机密钥决定，与桌面端一致。这些键以 `STRICT_EGRESS_TLS_SETTING`、`TUNNEL_LOOPBACK_EXCEPTION_SETTING` 和 `SSH_HOST_KEY_PIN_SETTING` 重新导出；桌面连接表单从不设置它们，因此不带这些键的配置文件保持桌面默认值。
- 提供流传输（`DriverCapabilities::PROVIDED_STREAM`、`DbDriver::connect_with_transport`）：驱动持有的每个会话（目录会话、查询会话，以及发送 `KILL QUERY` 的会话）都会向连接的 `StreamDialer` 请求一个连到真实主机和端口的流，因此无头守护进程无需任何本地监听器即可通过代理或 SSH 隧道访问数据库。会话选项仍然指明真实主机，所以 `VERIFY_IDENTITY` 针对数据库而不是中间一跳校验证书，严格出站也因此在这里接受它。`PREFERRED` 仍然只在 TLS 协商本身失败时才回退到明文。无头守护进程会从 MySQL 和 MariaDB 配置文件中移除 `egress_tunnel_loopback`，因此堡垒机回环例外在那里永远不会生效。MySQL 与 MariaDB 共用这一支持。
- 连接时间限制：默认情况下，30 秒内未建立 TCP 连接，或会话准备期间任意一次读取 30 秒无应答时，连接失败（读取限制仅适用于 Unix，连接成功后即解除，长查询不会被中断）。这些限制不包括 DNS、打开 SSH 隧道以及提供的流的拨号。对于驱动自行建立的连接，TCP keepalive（空闲 60 秒；在 Linux 和 macOS 上还设置 15 秒间隔和 4 次探测）会断开之后消失的服务器；它无法探测 SSH 隧道或代理之后的情况，提供的流也不启用它。URI 可以自行设置 TCP 连接超时和 keepalive。
- 通过专用的取消路径（`KILL QUERY` 流程）支持查询取消。
- 包含面向 CRUD、索引、外键与表 DDL 操作的 SQL/代码生成。
- 例程发现：从 `information_schema.ROUTINES` 列出存储过程与用户自定义函数，包含参数类型与返回类型提示（仅函数）。
- 例程定义：通过 `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE` 获取完整的 `CREATE FUNCTION` 或 `CREATE PROCEDURE` 主体（只读；在查看器中定义不可编辑，也不可执行）。
- 多语句脚本（若干以 `;` 分隔的语句）会被切分并逐条执行，每条都走预编译路径，每个语句返回一个结果集。服务端拒绝预编译的语句（例如 MySQL 上的 `START TRANSACTION` 或 `BEGIN`）会改走文本协议执行。显式行数限制在脚本及服务端结果集之间总共最多保留 N 行；即使 N 为零，也会标记实际被省略的行。后续写入操作仍会执行完成，错误会继续传递。
- 数据传输引擎：原生的多行 `INSERT` 批量装载（`BULK_INSERT`）、依据源表列生成的驱动程序原生 `CREATE TABLE` DDL、`TRUNCATE TABLE` 支持，以及用于外键安全迁移的参照完整性开关（`SET FOREIGN_KEY_CHECKS`）。MySQL 与 MariaDB 共享这套能力。
- 声明的表：当表编辑器提供完整的创建元数据（自增列、主键顺序、无阻碍项）时，由于该表尚不存在，`CREATE TABLE` 将依据声明的列生成（`AUTO_INCREMENT`，类型与默认值校验并指明列名），而不是使用 `SHOW CREATE TABLE`。没有元数据时，“Generate SQL”、架构比较和传输仍然通过 `SHOW CREATE TABLE` 复制实际定义。
- 行插入和更新接受单元格中的 SQL 表达式（`NOW()`、`UUID()`、`DEFAULT`），按原样写入，而不是作为带引号的字面量。
- 以 `dbflux/<version>` 发送 `program_name` 连接属性，可在 `performance_schema.session_connect_attrs` 中看到。
- 写入权限探测：连接后，会检查 `@@read_only`/`@@super_read_only` 以及 `SHOW GRANTS` 中当前用户，以识别只读副本，或缺少 `INSERT`/`UPDATE`/`DELETE` 授权的角色；当服务器本来就会拒绝写入时，会把解析出的变更策略收紧为只读（无副作用；MariaDB 没有 `@@super_read_only`，此时回退为只检查 `@@read_only`）。
- 通过 schema diff 重命名列：`ALTER TABLE ... RENAME COLUMN ... TO ...`（`CodeGenerator::generate_rename_column`），归类为 `Admin`。需要 MySQL 8.0+ 或 MariaDB 10.5.2+。
- 通过 schema diff 变更约束：添加或删除主键、唯一约束和检查约束（`CodeGenerator::generate_add_primary_key`、`generate_drop_primary_key`、`generate_add_unique`、`generate_drop_unique`、`generate_add_check`、`generate_drop_check`），并与外键的添加和删除并列。被修改的外键或约束会以先 drop 再 add 的方式应用。`DROP PRIMARY KEY` 不带名称；唯一约束使用 `DROP INDEX` 删除。检查约束在添加时需要 MySQL 8.0.16+，删除时（`DROP CONSTRAINT`）需要 8.0.19+，或使用 MariaDB 10.2.1+；更旧的服务器会返回其自身的错误。唯一约束的底层索引只会作为约束上报一次。

### 实例指标

从 `SHOW GLOBAL STATUS` 精选的一组实时服务器指标：

- `mysql.threads_connected` —— 当前打开的连接数
- `mysql.threads_running` —— 当前正在执行的查询数
- `mysql.queries_per_sec` —— 每秒查询数（累计计数器）
- `mysql.innodb_buffer_pool_hit_ratio` —— InnoDB 缓冲池读取效率
- `mysql.innodb_rows_read` —— 从 InnoDB 存储引擎读取的行数
- `mysql.innodb_rows_inserted` —— 插入 InnoDB 的行数
- `mysql.innodb_rows_updated` —— InnoDB 中更新的行数
- `mysql.innodb_rows_deleted` —— InnoDB 中删除的行数
- `mysql.slow_queries` —— 慢查询的累计条数
- `mysql.table_locks_waited` —— 表级锁争用计数器
- `mysql.bytes_sent` —— 已发送的网络字节数

每个指标以单行 `(timestamp_ms, value)` 返回，用于实时绘图。

### 实例检查器

以表格形式呈现运行中服务器状态的快照：

- `mysql.processlist` —— 来自 `information_schema.PROCESSLIST` 的活动会话（用户、主机、数据库、命令、时间、状态、信息）
- 结构化查询计划（`Connection::query_plan`）：对恰好一条语句运行 `EXPLAIN FORMAT=JSON`，除非请求分析计划，否则不使用 `ANALYZE`，因此该语句不会被执行，并把 MySQL 8 与 MariaDB 的计划树（表、访问类型、键、检查或预估的行数、成本、其他属性）映射到与驱动程序无关的计划模型。包含多条语句的查询或空查询会在发送任何内容之前被拒绝。
- 分析计划（`QueryPlanRequest::analyzed`、`supports_explain_analyze`）：MariaDB 运行 `ANALYZE FORMAT=JSON`，返回同样的 JSON，并带有 `r_rows`、`r_loops`、`r_*_time_ms` 实测值与优化器耗时（MariaDB 报告的是所有循环的总时间，计划按每次循环保存）。MySQL 8.0.18+ 运行 `EXPLAIN ANALYZE`，它只以 TREE 文本报告实测值，因此驱动会解析树的各行（`cost`、`rows`、`actual time=startup..total rows=N loops=L`、`never executed`），并把该文本保留为原始计划；MySQL 不报告规划耗时。只接受共享分类器标记为 `Read` 或 `Metadata` 的语句，写入语句会在发送任何内容之前被拒绝，语句在 `START TRANSACTION READ ONLY` 中运行并被回滚，因此即便分类器漏掉了某个写入（例如会插入数据的存储函数），服务器也会拒绝它，但写入 `TEMPORARY` 表除外，只读事务仍然允许这种写入（事务之后会被回滚，但回滚无法撤销对非事务型临时表（例如 MyISAM 表）的写入）。

## 限制

- 通过基于监听器的 SSH 隧道（桌面端的隧道，会把回环地址交给客户端）的严格出站 TLS 会被拒绝，而不是被削弱：MySQL 客户端从它拨打的地址推导 TLS 服务器名称，且 `mysql` crate 的 `SslOpts` 不提供服务器名称覆盖，因此在那里 `VERIFY_IDENTITY` 校验的会是隧道的回环监听器（`127.0.0.1`），而不是配置文件的数据库主机名。除非适用堡垒机回环例外，严格出站会在打开隧道之前以指明主机的类型化错误拒绝这一组合。这里没有服务器名称缝接；提供流传输通过让客户端连接到通往真实主机的流来避免这一需求，无头守护进程使用的正是这条路径（见“功能”）。早期构建接受监听器组合并校验回环监听器。
- 在提供的流之上，URI 连接配置文件会被拒绝（在此驱动程序中 mysql URI 无法携带 TLS 设置；请把配置文件复制为主机、端口和 ssl 模式字段），仍然指明 SSH 隧道的配置文件也会被拒绝：调用方须先把这一跳从配置文件中去掉。HTTPS 代理以及要求 NTLM 或 Negotiate 认证的代理会被代理拨号器拒绝，因为驱动收到的流只是一个普通的已连接套接字。
- 严格出站 TLS 仍然作用于经代理重定向的配置文件，但主机名身份会丢失：`redirect_to_tunnel`
 （dbflux_core）在保留配置文件连接设置的同时，将其主机和端口覆盖为重定向目标，因此严格门禁仍会运行并拒绝
 较弱的模式 —— 但 `VERIFY_IDENTITY` 随后校验的是重定向所拨打的地址（`127.0.0.1`），而不是配置文件原来的
 数据库主机名，因此服务器证书必须覆盖该地址。严格出站 TLS 对直连、SSH 隧道和重定向连接一视同仁；只有
 原主机名的身份校验在重定向中丢失。
- 携带表达式单元格的插入，或由服务器生成 `AUTO_INCREMENT` id 的插入，会成功但不返回已存储的行：驱动无法确定写入的是哪一行，因此在重新加载之前，网格不会显示服务器端的值。
- 显式语句超时和有界实例指标/检查器请求会在执行前被拒绝；无界请求保持兼容。保留行数上限不限制字节数、服务端工作量、引擎内存分配或运行时间。未验证托管 MariaDB。
- 仅支持 SQL 的驱动程序；不提供文档型或键值 API。
- MariaDB 没有 `information_schema.VIEW_TABLE_USAGE`，因此删除表确认会在视图定义中搜索 `` `database`.`table` `` 名称来查找依赖视图；只通过另一个视图读取该表的视图不会被列出。
- 早于 8.0.16 的 MySQL 不保存 `CHECK` 约束，因此表详情中不会列出。早于 10.2.22（10.3 系列早于 10.3.10）的 MariaDB 会保存这些约束，但没有 `information_schema.CHECK_CONSTRAINTS`，因此表详情会列出检查约束，但不含其条件表达式。
- 由于没有十进制列类型，`DECIMAL` 列会被报告为 `ColumnKind::Float`：图表等使用列类型的功能会把它们当作浮点数处理，但值本身保持精确。

- 实例指标每次调用只返回一个数据点（`SHOW GLOBAL STATUS` 的当前快照），而非历史时序。累计计数器（例如 `mysql.bytes_sent`）单调递增 —— 应将其理解为两次采样之间的增量，而不是绝对速率。

- `performance_schema` 的可用性探测只在构建目录时执行一次。当 `performance_schema` 缺失时，依赖于它的指标会从 `list_metrics()` 中省略。基于 `SHOW GLOBAL STATUS` 的静态指标集始终可用。

- 多语句脚本按顺序逐条执行，而不是作为一个服务端的原子批次；语句切分基于文本，可能会把内嵌 `;` 的存储程序主体（例如 `CREATE PROCEDURE ... BEGIN ... END`）切错。
- 取消取决于发出 `KILL QUERY` 时的服务器权限与连接状态。
- 代码生成只覆盖受支持的 MySQL/MariaDB 结构；不受支持的生成器 ID 会返回 `NotSupported`。
- 例程列表仅涵盖 FUNCTION 与 PROCEDURE 类型。MySQL 的聚合函数（通过 `CREATE AGGREGATE FUNCTION` UDF 插件注册）与窗口函数不会出现在 `information_schema.ROUTINES` 中，因此也不会被列出。
- `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE` 需要 `SHOW_ROUTINE` 权限（MySQL 8.0+）或该例程的所有权；权限不足时，定义列会返回 `NULL`，查看器会显示一条提示，而不是源码。
- 只读强制：DBFlux 作为读取无人值守执行的请求（MCP `execute_script` 中分类为 `Read` 或 `Metadata` 的脚本、编辑器自动刷新）在 `START TRANSACTION READ ONLY` 中运行并回滚。请求只能包含不带可执行注释（`/*! */`、`/*M! */`）且不含 `INTO` 一词的 `SELECT`、`WITH`、`SHOW`、`DESCRIBE`、`EXPLAIN`、`TABLE` 和 `VALUES` 语句；除非服务器证明没有打开的事务且会话不可能持有 `LOCK TABLES` 锁，否则会被拒绝。MySQL 会拒绝该会话中的数据修改，但 `TEMPORARY` 表除外，只读事务仍可修改它们；它也不会阻止具有外部效果的函数，例如 `GET_LOCK` 或用户定义函数；真正的边界仍是最小权限的数据库凭据。
- 分析计划会真正运行该语句，并且需要 MySQL 8.0.18 或更高版本（MySQL 5.7 会返回语法错误）。只读事务拦不住 `GET_LOCK` 或 `TEMPORARY` 表之类的副作用。MariaDB 的 `ANALYZE FORMAT=JSON` 在只读请求中被接受；`ANALYZE TABLE` 不被接受。

## DDL 能力

### 非事务性 DDL

**重要**：MySQL 的 DDL 操作**不是事务性的** —— 它们无法回滚：

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- DDL 会立即提交，ROLLBACK 不起作用！
ROLLBACK;  -- 为时已晚，列已经加上了
```

**例外**：`RENAME TABLE` 是原子的（可在事务中安全使用）。

### ALTER TABLE 的行为

**表重写**：
- 大多数 `ALTER TABLE` 操作会重写整张表（在此期间锁表）
- 使用 `ALGORITHM=INPLACE` 与 `LOCK=NONE` 进行在线 DDL（MySQL 5.6+）：
  ```sql
  ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL, ALGORITHM=INPLACE, LOCK=NONE;
  ```

**添加列**：
- 在**表末尾**添加列：快（仅涉及元数据）
- 在**表中间**添加列：表重写（锁表）
- 用 `AFTER column_name` 控制位置

**带默认值添加列**：
- 表重写（锁表）
- 默认值会写入所有已存在的行

**修改列类型**：
- 始终需要表重写（锁表）
- 数据转换在重写过程中完成

**删除列**：
- 表重写（锁表）
- 数据会立即删除

**重命名列**：
- 表重写（锁表）
- 可能破坏视图、触发器与应用代码

### 索引操作

**CREATE INDEX**：
- 对写操作锁表（允许读）
- 使用 `ALGORITHM=INPLACE, LOCK=NONE` 进行在线创建索引：
  ```sql
  CREATE INDEX idx_users_email ON users(email) ALGORITHM=INPLACE, LOCK=NONE;
  ```

**DROP INDEX**：
- 对写操作锁表（允许读）
- 使用 `ALGORITHM=INPLACE, LOCK=NONE` 进行在线删除索引

### 约束

**外键**：
- 添加外键会扫描两张表（两张表都锁）
- 尽可能使用 `ALGORITHM=INPLACE, LOCK=NONE`

**UNIQUE 约束**：
- 需要创建索引（锁表）

**CHECK 约束**（MySQL 8.0.16+）：
- 仅涉及元数据（快）
- 只在 INSERT/UPDATE 时校验

### 在线 DDL（MySQL 5.6+）

**ALGORITHM 选项**：
- `INPLACE` —— 就地修改表（不复制数据）
- `COPY` —— 创建新表并复制数据行（旧版 MySQL 的默认方式）
- `INSTANT` —— 仅涉及元数据（MySQL 8.0+，适用的操作有限）

**LOCK 选项**：
- `NONE` —— 允许并发读写
- `SHARED` —— 允许读，阻塞写
- `EXCLUSIVE` —— 阻塞读与写

**示例**：
```sql
ALTER TABLE users 
  ADD COLUMN phone VARCHAR(20) NULL,
  ALGORITHM=INPLACE,
  LOCK=NONE;
```

### 已知限制

- DDL 非事务性（无法回滚）
- 大多数 `ALTER TABLE` 操作会重写整张表（锁表）
- 在表中间添加列需要重写整张表
- 在线 DDL 的支持程度因 MySQL 版本而异
- 对大型表做零停机 DDL，请使用 `pt-online-schema-change`（Percona Toolkit）

### 最佳实践

1. **先在副本上测试** —— DDL 无法回滚
2. **使用在线 DDL** —— 在受支持的情况下加上 `ALGORITHM=INPLACE, LOCK=NONE`
3. **安排维护窗口** —— 在低峰时段执行 DDL
4. **关注表的大小** —— 大表重写耗时更长
5. **使用 pt-online-schema-change** —— 用于生产环境表的零停机 DDL
