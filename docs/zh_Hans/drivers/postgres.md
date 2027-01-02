# PostgreSQL

功能强大的开源关系型数据库。

## 速览

- **类别** —— 关系型
- **查询语言** —— SQL
- **默认端口** —— 5432
- **URI 方案** —— `postgresql`

## 功能

- 连接时间限制：连接（TCP、TLS 和登录）超过 30 秒或 URI 的 `connect_timeout`（`0` 表示不限制）乘以主机地址数量的时间即失败。所有地址共用这段时间，因此接受 TCP 后不再应答的服务器可能将其耗尽。登录后的 `search_path` 查询有自己的限制。打开 SSH 隧道和提供的流的拨号不包括在内。对于直接连接，除非 URI 设置了自己的值，否则之后 TCP keepalive 会在约 2 分钟内发现消失的服务器；通过 SSH 隧道或外部提供的流时无法做到这一点。
- 支持 Amazon RDS IAM 认证，由 AWS SDK 为每个新连接生成令牌。
- PostgreSQL 关系型驱动程序，支持 SQL 查询执行与 Schema 发现。
- 原生控制台（`NATIVE_CONSOLE`）：表会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 一次运行一行 SQL 语句，并使用编辑器的校验、危险查询确认、审计记录和查询历史。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此控制台命令会带上编辑器的行数上限。
- 支持 schema、表、视图、索引、外键、CHECK 约束、唯一约束与自定义类型。
- 在 Schema 树中呈现存储例程（函数、存储过程、聚合函数、窗口函数），并提供只读的定义查看器。
- 支持身份认证、SSL、SSH 隧道，以及 URI/手动两种连接模式。与 libpq 一致，`verify-ca` 只校验证书链，`verify-full` 还会校验主机名。通过 SSH 隧道时，TLS 校验的是配置文件中的数据库主机名，而不是套接字所连接的回环监听器：连接字符串携带 libpq 的 `hostaddr` 拆分（与 RDS IAM 路径使用的机制相同），因此 `host` 继续提供 TLS 服务器名称和证书身份，而 TCP 连接到 `127.0.0.1:<隧道端口>`。
- Supabase 身份（`supabase`，在启用 `supabase` 特性时与 `postgres` 一同注册，默认启用）：同一套实现，拥有自己的元数据、表单和驱动标识（`builtin:supabase`），用于 Supabase 项目。表单默认用户和数据库为 `postgres`、端口为 `5432`，并以 `sslmode=verify-full` 连接：会校验证书链和主机名，而不是采用 libpq 的 `prefer`（它接受回退到明文）。Supabase 使用自己的 CA 签发证书，因此请从项目的 Database Settings 下载根证书，并在根证书字段中选择它，或在 URI 中用 `sslrootcert` 指定；缺少根证书时连接会失败。未声明 `sslmode` 的连接 URI 同样以 `verify-full` 连接；已声明的值则保持不变。受支持的两种方式都为每个客户端连接保留一个服务器连接，因此预编译语句、通过 `search_path` 选择 schema 以及其他所有会话功能均可使用：直连（`db.<project-ref>.supabase.co:5432`）和 Supavisor 会话池（`aws-<index>-<region>.pooler.supabase.com:5432`，用户 `postgres.<project-ref>`）。索引因项目而异，请从项目的 Connect 对话框中复制主机名。
- 严格出站 TLS（C1'，默认的严格出口模式无头服务器；宽松模式下配置按其设置连接）：连接设置中带有 `egress_tls = "true"` 的配置文件只能以 `sslmode=verify-full` 连接；其他所有模式都会在任何连接尝试之前被拒绝，错误信息会指明模式和主机，表单路径、隧道路径和 URI 路径均如此。这些标志是布尔值：`true` 或 `false`（不区分大小写），任何其他值都会拒绝连接，错误信息会指明键和值（以前手工编辑成其他写法的配置文件会悄悄保持非严格模式，现在在桌面端同样会被拒绝）。门禁依据 PostgreSQL 客户端实际将要运行的内容做决定：构建出最终连接字符串后，用客户端自己的解析器解析它，除非客户端读出的 TLS 模式与门禁所放行的一致，否则拒绝连接。密码中的 `?` 或 `@`，或 URI 字段中的关键字字符串，会让自行拆分文本的门禁读到 `verify-full`，而客户端实际运行 `sslmode=disable`；因此在严格出站下，URI 字段只接受 `postgres://` 和 `postgresql://` URI，其中的 libpq 关键字字符串会被拒绝。唯一的例外是堡垒机回环：设置了 `egress_tunnel_loopback = "true"` 且数据库目标是堡垒机自身回环（`127.0.0.1`、`::1` 或 `localhost`）的 SSH 隧道配置文件会沿用其配置的 sslmode，因为 SSH 通道之后不再有未加密的网络跳。`ssh_host_key_pin = "SHA256:<指纹>"` 可选地固定堡垒机的主机密钥：SSH 隧道只连接出示完全相同密钥的堡垒机（带有匹配指纹的未知主机会作为显式决定被记录，其他任何密钥都会被拒绝），格式错误的指纹会拒绝连接并指明键名，未设置时由已记录的主机密钥决定，与桌面端一致。这些键以 `STRICT_EGRESS_TLS_SETTING`、`TUNNEL_LOOPBACK_EXCEPTION_SETTING` 和 `SSH_HOST_KEY_PIN_SETTING` 重新导出；桌面连接表单从不设置它们，因此不带这些键的配置文件保持桌面默认值。
- 提供流传输（`DriverCapabilities::PROVIDED_STREAM`、`DbDriver::connect_with_transport`）：无头守护进程无需任何本地监听器即可通过代理或 SSH 隧道访问数据库。驱动向连接的 `StreamDialer` 请求一个连到真实主机和端口的流，并在其上运行 PostgreSQL 协议（包括 TLS），因此服务器证书会针对数据库自身的主机名校验（`verify-full`），中间一跳只负责转发字节；取消请求会通过同一跳打开自己的流。它接受表单字段，或恰好指明一个 TCP 主机的 URI，严格出站的适用方式与直连相同。无头守护进程会从 PostgreSQL 配置文件中移除 `egress_tunnel_loopback`，因此堡垒机回环例外在那里永远不会生效。
- TLS 证书文件：Connection Manager 中的根证书、客户端证书和客户端密钥字段，或 libpq URI 参数 `sslrootcert`、`sslcert` 和 `sslkey`（例如 `postgresql://user@host/db?sslmode=verify-full&sslrootcert=/path/ca.pem`）。在 `verify-ca` 和 `verify-full` 下，根证书会加入受信任的根；其他模式不校验证书链，会忽略它。除 `disable` 外，所有模式都会出示客户端证书和密钥以进行双向 TLS。文件为 PEM 格式，客户端密钥必须是 PKCS#8。文件不存在、不可读或无效，或只有客户端证书而没有对应密钥（或相反）时，连接会在任何连接尝试之前失败，错误信息会指明该文件。`sslmode=disable` 时这些文件会被忽略。
- 通过 PostgreSQL 的取消令牌支持查询取消。取消针对的是请求时正在执行的查询；如果取消在该查询结束后才到达驱动，则不会发送。PostgreSQL 异步应用取消请求，因此在语句结束的瞬间发送的请求仍可能作用于下一条语句。
- 结构化查询计划（`Connection::query_plan`）：对恰好一条语句运行 `EXPLAIN (FORMAT JSON)`，除非请求分析计划，否则不使用 `ANALYZE`，因此该语句不会被执行，并把计划树（操作、关系、索引、预估成本与行数、其他属性）映射到与驱动程序无关的计划模型。包含多条语句的查询或空查询会在发送任何内容之前被拒绝。
- 分析计划（`QueryPlanRequest::analyzed`、`supports_explain_analyze`）：运行 `EXPLAIN (ANALYZE, FORMAT JSON)`，并映射 `Actual Startup Time`、`Actual Total Time`、`Actual Rows`、`Actual Loops`、`Planning Time` 与 `Execution Time`；`Rows Removed by Filter` 等引擎细节保留在节点的详情中。只接受共享分类器标记为 `Read` 或 `Metadata` 的语句，写入语句会在发送任何内容之前被拒绝，语句在 `BEGIN READ ONLY` 中运行并被回滚，因此即便分类器漏掉了某个写入（例如会插入数据的 volatile 函数），服务器也会拒绝它，但写入 `TEMPORARY` 表除外，只读事务仍然允许这种写入（事务之后会被回滚）。
- 包含 PostgreSQL 专属的 SQL/代码生成，面向 CRUD、索引、重建索引（reindex）、外键与类型操作。
- 编辑器上下文栏中选中的模式用于解析未限定的名称：在每次携带该模式的查询之前，它会被放在会话 `search_path` 的最前面，位于会话原有路径之前，与 MySQL 的 `USE` 类似。它会保留在共享会话上，因此同一连接上未选择模式的请求会按最近一次选中的模式解析，但在被回滚的事务中做出的选择会随该事务一起撤销。会话原有路径在打开连接时读取。如果无法选择该模式（例如在已中止的事务中），多语句脚本会直接失败而不执行，而 `ROLLBACK` 这样的单条语句仍会执行。脚本自身执行的 `SET search_path` 会一直生效，直到下一次携带所选模式的查询。
- 多语句脚本（若干以 `;` 分隔的语句）通过简单查询协议作为一个批次执行，每个语句返回一个结果集。
- 查询引发的服务器通知和警告（例如单独的 `COMMIT` 产生的 `WARNING: there is no transaction in progress`，或 `RAISE NOTICE`）会随其结果一并返回；批次会把它们全部附加到主结果上，失败的查询会丢弃它们。每个查询保留前 100 条通知，并附加一条说明其余数量的通知。
- 数据传输引擎：原生的多行 `INSERT` 批量装载（`BULK_INSERT`）、依据源表列生成的驱动程序原生 `CREATE TABLE` DDL、`TRUNCATE TABLE` 支持，以及用于外键安全迁移的参照完整性开关（`SET session_replication_role`）。
- 以文本形式展示 `pgvector` 的 `vector`、`halfvec` 与 `sparsevec` 取值，包括经验证的一维数组。
- 在含有 `pgvector` `vector` 列的表上，按 L2 距离、余弦距离或内积查找与所选行最接近的行。查询将距离命名为 `nearest_distance`（`dbflux_core::NEAREST_DISTANCE_COLUMN`）；表格在所选行下方将其显示为第一列，并显示内积本身而非 pgvector 的负内积。`halfvec` 与 `sparsevec` 列不提供该搜索。
- 含有 `json` 或 `jsonb` 列的表在表格旁提供文档视图：每一行作为文档打开，其中的 JSON 值会展开。该树为只读；编辑通过表格进行。
- TimescaleDB 超表按时间序列读取：其详情带有一个注明时间维度的 `Hypertable` 存储提示，表格打开时会在行旁显示基于该列的图表。在未安装 TimescaleDB 的服务器上不受影响。
- 以 PostgreSQL 的规范文本形式展示全文检索的 `tsvector` 与 `tsquery` 取值，包括一维数组。
- 以 PostgreSQL 存储的精确小数展示 `numeric` 取值，包括一维 `numeric[]` 数组。
- 以 PostgreSQL 自身的文本展示 `infinity` 与 `-infinity` 日期和时间戳，包括其一维数组。
- 把客户端身份以 `application_name=dbflux/<version>` 上报给服务器，除非连接串本身已设置 `application_name` —— 此时保留用户提供的值。
- 连接后探测写入权限：副本或只读事务模式无论授权如何都判定为只读；否则由已认证角色在可见基表上的 `INSERT`/`UPDATE`/`DELETE` 权限决定；空数据库或探测失败属于无结论，配置自身的变更策略保持不变。
- 表视图（`TableViewFeatures`）：表的“列”视图显示来自 `pg_stats` 的规划器统计信息（空值比例、去重值估算、作为范围的直方图边界、最常见值及其占比），以及表的访问方法、分区表的分区键、统计信息的最后更新时间（最近一次 `ANALYZE` 或 autoanalyze，或 "never"）、估算行数和 `pg_table_size`。读取这些信息不会读取表中的行。“数据”视图增加列选择器，查询中只列出所选的列，在可编辑的表上会保留主键。参见[列与分区](../TABLE_VIEWS.md)。
- 通过 schema diff 重命名列：`ALTER TABLE ... RENAME COLUMN ... TO ...`（`CodeGenerator::generate_rename_column`），归类为 `Admin`。
- 通过 schema diff 变更约束：添加或删除主键、唯一约束和检查约束（`CodeGenerator::generate_add_primary_key`、`generate_drop_primary_key`、`generate_add_unique`、`generate_drop_unique`、`generate_add_check`、`generate_drop_check`），并与外键的添加和删除并列。被修改的外键或约束会以先 drop 再 add 的方式应用。删除主键使用内省得到的主索引名称；没有该名称时，变更会被拒绝并给出原因。检查表达式在进入语句之前会经过校验，唯一约束的底层索引只会作为约束上报一次。

### 实例指标

基于 PostgreSQL 系统视图精选的一组实时服务器指标：

- `pg.tps` —— 每秒事务数（来自 `pg_stat_database`）
- `pg.cache_hit_ratio` —— 缓冲区缓存命中率（来自 `pg_statio_user_tables`）
- `pg.active_connections` —— 处于 `'active'` 状态的连接数
- `pg.idle_connections` —— 处于 `'idle'` 状态的连接数
- `pg.blocks_read` —— 从磁盘读取的块数（来自 `pg_statio_user_tables`）
- `pg.stat_statements.mean_exec_ms` —— 每条查询的平均执行时间（需要 `pg_stat_statements` 扩展）

每个指标以单行 `(timestamp_ms, value)` 返回，用于实时绘图。

### 实例检查器

以表格形式呈现运行中服务器状态的快照：

- `pg.activity` —— 来自 `pg_stat_activity` 的当前会话（查询文本、状态、等待事件、持续时间）
- `pg.locks` —— 来自 `pg_locks` 并与 `pg_class` 连接后的活动锁

- 行数限制以流式方式读取结果，在整个请求范围内最多保留请求的行数，并针对每个结果集报告是否省略了行；返回行的单条语句在达到上限时停止读取（见“限制”），其他请求均会运行至完成。
- 带行数限制的多语句批次通过同一条带类型的流式路径逐条执行语句，整个请求共享一个行数预算。预算耗尽之后的语句仍会执行，结果集保持与无限制执行相同的顺序（第一个是主结果），批次在第一个失败处停止。
- 带行数限制的批次保持同一脚本在无限制下作为单个简单查询运行时的事务边界。位于用户事务之外的语句在驱动程序开启并提交的事务中运行，失败时回滚，因此失败不会留下其中任何语句的效果。脚本中的 `BEGIN` 会把之前的语句纳入其事务，`COMMIT` 或 `ROLLBACK` 会结束该事务，这与 PostgreSQL 的隐式事务块一致。在已打开的会话事务中，这些语句会加入该事务，失败时该事务保持中止状态。
- 请求的语句超时会在执行前被拒绝。
- 报告服务器拒绝语句的位置：语法错误或未知名称会带有出错标记的位置（`ErrorPosition::Original`，从 1 开始的字符索引，驱动程序会将其转换为所发送 SQL 中的字节偏移量，在脚本和限制行数的批处理中同样如此），编辑器会标出该标记。服务器生成的查询内部的位置（例如 PL/pgSQL 函数体，`ErrorPosition::Internal`）会被忽略。 只有发送的文本仍与编辑器中的文本一致时，编辑器才会标出该标记：错误返回前有编辑，或发送前文本发生变化，则不会有标记。

## 限制

- 不支持 Supabase 事务模式。端口为 `6543`（事务池的端口，语句会在任意空闲的服务器连接上执行，预编译语句和会话状态会失效）的 `supabase` 配置会在任何连接尝试之前被拒绝，无论是在表单中还是在所有连接路径（表单、URI 和提供的流）上，并返回一条说明直连和会话两种替代方式的错误。通用的 `postgres` 配置可以像使用其他任何端口一样使用 `6543` 端口。URI 字段也接受 libpq 关键字字符串（`host=... dbname=...`），但该语法无法请求 `verify-full`：未声明 `sslmode` 的关键字字符串会在任何连接尝试之前被拒绝，而不会在未校验的情况下连接；已声明的值则保持不变。无法可靠读取端口或 TLS 模式的 URI（例如密码中包含未编码的 `?`）同样会被拒绝。Supabase 表单不提供 RDS IAM，也不提供 SSH 隧道，请求 RDS IAM（`dbfluxAuth=rds-iam`）的配置会被拒绝。无头服务器和 `dbflux-driver-host` 使用 PostgreSQL 的出站规则处理该身份，并且守护进程在两种出站模式下都会拒绝事务模式配置。
- 请求 RDS IAM（复选框，或 URI 中的 `dbfluxAuth=rds-iam`）的导入连接，只有在导入预览中获得你的允许才会保留该设置。未获允许时，带有该选项的 URI 会整体丢弃。
- 严格出站 TLS 仍然作用于经代理重定向的配置文件，但主机名身份会丢失：`redirect_to_tunnel`
 （dbflux_core）在保留配置文件连接设置的同时，将其主机和端口覆盖为重定向目标，因此严格门禁仍会运行并拒绝
 较弱的 sslmode —— 但 `verify-full` 随后校验的是重定向所拨打的地址 `127.0.0.1`，而不是配置文件原来的
 数据库主机名，因此服务器证书必须覆盖该地址。严格出站 TLS 对直连、SSH 隧道和重定向连接一视同仁；只有
 原主机名的身份校验在重定向中丢失。RDS IAM 配置文件是例外：其重定向只记录运行时隧道端口（驱动程序自行
 生成密码，因此 `redirect_to_tunnel` 不改动配置文件的主机），IAM 连接校验的是配置文件的数据库主机名 ——
 回环只是拨打地址（`hostaddr`），因此那里不会丢失任何身份。

- 在提供的流之上，指明多个主机或 unix 套接字的连接 URI 会被拒绝（流只通向一个目标），RDS IAM 会被拒绝，仍然指明 SSH 隧道的配置文件也会被拒绝：调用方须先把这一跳从配置文件中去掉。HTTPS 代理以及要求 NTLM 或 Negotiate 认证的代理会被代理拨号器拒绝，因为驱动收到的流只是一个普通的已连接套接字。

- RDS IAM 需要支持 AWS 的构建以及验证主机名的 TLS，仅支持直连或通过 AWS SSM 隧道连接。IAM 连接不发送客户端证书或密钥，不支持双向 TLS，且 IAM URI 不接受 `sslcert` 和 `sslkey`。
- 带行数限制且返回行的单条语句会在达到上限时停止读取：它在驱动自行开启并提交的事务中运行，通过 portal 多获取一行，因此服务器在此停止生成行，且只有确实还有剩余行时结果才会被标记为已截断。语句在后续行中才会产生的错误不会被报告。带 `RETURNING` 的变更操作仍会完成所有效果。`CALL`、已打开事务中的语句以及带行数限制的批次只限制保留的数据，不限制服务器工作量、网络流量或执行时间。为检测已打开的事务，驱动会先运行 `SELECT transaction_timestamp() = statement_timestamp()`，该查询不会产生错误。
- 实例指标和检查器不支持行数限制，请求会在分派前被拒绝。无限制批次保留原有行为。
- 带行数限制的批次会在执行任何语句之前拒绝 `PREPARE TRANSACTION`，以及位于显式事务之外的语句之后的 `SAVEPOINT`、`RELEASE`、`ROLLBACK TO` 或带链的 `COMMIT`/`ROLLBACK`。PostgreSQL 会在其隐式事务块中拒绝这些语句，而驱动程序开启的事务会接受它们。
- 无法在事务块中运行的语句，例如 `VACUUM` 或 `CREATE INDEX CONCURRENTLY`，在带行数限制的批次中会以 PostgreSQL 自身的错误失败，与无限制批次相同。
- 带行数限制的批次使用 SQL 编辑器的语句拆分器拆分，该拆分器不识别 SQL 标准的 `BEGIN ATOMIC` 函数体。包含此类函数体的批次会以语法错误失败并回滚，而不会执行；在单独的请求中执行同一函数则正常运行。

- 无限制批量（多语句）结果的列不携带类型元数据；取值以文本返回，并且对它们禁用图表自动检测。若需要完整带类型的列，请单独运行一条语句。

- `pg.stat_statements.mean_exec_ms` 只在安装并加载了 `pg_stat_statements` 扩展时可用。驱动程序会在构建目录时探测其是否存在；不存在时该指标会从 `list_metrics()` 中省略。

- 实例指标每次调用只返回一个数据点（当前快照），而非历史时序。界面会按配置的刷新间隔轮询，以构建实时图表。

- 仅支持 SQL 的驱动程序；不提供文档型或键值 API。
- 单条语句中驱动程序无法解码的非 `NULL` 取值（例如没有解码器的类型的取值，或超出可表示范围的日期）会显示为不受支持的类型，并在结果中标记；真正的 `NULL` 仍显示为 `NULL`。若要读取服务器自身的文本，请将该列转换为 `text`。实例检查器会在日志中记录此类单元格的列与类型。
- `money` 取值显示为不受支持的类型：传输格式携带的是整数金额，其小数位数取决于服务器的 `lc_monetary` 设置，而客户端无法获知该设置。若要读取，请将该列转换为 `numeric` 或 `text`。
- 聚合函数与窗口函数的例程定义是由目录元数据合成的，因为 `pg_get_functiondef` 不支持它们。
- 不支持例程的编辑与执行；例程查看器是只读的。
- 取消是尽力而为的，取决于取消当时的服务器/会话状态。
- 取消针对的是整个请求，而不是单条语句：在带行数限制的多语句执行中，在某条语句期间请求的取消可能会停止同一次执行中的后续语句。
- 代码生成只针对受支持的 PostgreSQL 结构；不受支持的生成器 ID 会返回 `NotSupported`。
- 只读强制：DBFlux 作为读取无人值守执行的请求（MCP `execute_script` 中分类为 `Read` 或 `Metadata` 的脚本、编辑器自动刷新）在 `BEGIN READ ONLY` 中运行并回滚，在已打开的事务中会被拒绝。PostgreSQL 会拒绝该会话中的数据修改，但 `TEMPORARY` 表除外，只读事务仍可修改它们；它也不会阻止具有外部效果的函数，例如 `dblink_exec`、`COPY ... TO PROGRAM`、`lo_export`、`pg_terminate_backend` 或 advisory lock；真正的边界仍是最小权限的数据库凭据。为了检测是否存在打开的事务，驱动会先执行一次 `SAVEPOINT` 探测，在事务之外它会以 SQLSTATE `25P01`（没有活动事务）失败，因此每个在事务之外运行的只读请求（包括编辑器自动刷新的每一次触发）都会让服务器记录一条 `ERROR` 日志。
- “列”视图显示的是规划器估算，新鲜程度取决于最近一次 `ANALYZE`。规划器没有统计信息的列，其所有信息都显示为未知。它没有按列的大小或编解码器，也没有分区视图、读取量估算或行分析。
- 分析计划会真正运行该语句：一条 `SELECT` 花多少成本就是多少成本，只读事务拦不住的副作用（`TEMPORARY` 表、`dblink_exec`、`pg_terminate_backend`、advisory lock）仍然会发生。与其他只读请求一样，分析计划在已打开的事务内会被拒绝。

## DDL 能力

### 事务性 DDL

PostgreSQL 支持**事务性 DDL** —— 所有 DDL 操作（除 `CREATE INDEX CONCURRENTLY` 外）都可以包在事务中并回滚：

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- 验证这项改动
ROLLBACK;  -- 出现问题时可以安全回滚
```

**例外**：`CREATE INDEX CONCURRENTLY` 与 `DROP INDEX CONCURRENTLY` 不能在事务内运行。

### ALTER TABLE 的行为

**带默认值添加列（PostgreSQL 11+）**：
- 快（仅涉及元数据的操作）
- 无需重写表
- 不会为读/写锁表

**不带默认值添加列**：
- 快（不重写）
- 已存在的行在该列上取 `NULL`

**修改列类型**：
- 可能需要重写表（锁表）
- 可用 `USING` 子句做自定义转换：`ALTER COLUMN age TYPE integer USING age::integer`

**删除列**：
- 快（把列标记为已删除，不重写）
- 数据不会立即回收（需要时使用 `VACUUM FULL`）

**重命名列**：
- 快（仅涉及元数据）
- 可能破坏视图、触发器与应用代码

### 索引操作

**CREATE INDEX**：
- 对写操作锁表（允许读）
- 使用 `CONCURRENTLY` 实现零停机创建索引：
  ```sql
  CREATE INDEX CONCURRENTLY idx_users_email ON users(email);
  ```

**DROP INDEX**：
- 对写操作锁表（允许读）
- 使用 `CONCURRENTLY` 实现零停机删除索引：
  ```sql
  DROP INDEX CONCURRENTLY idx_users_email;
  ```

**REINDEX**：
- 对读与写都锁表
- 使用 `CONCURRENTLY`（PostgreSQL 12+）实现零停机重建索引

### 约束

**添加约束**：
- `CHECK` 与 `UNIQUE` 约束会扫描表（在大表上可能耗时）
- 用 `NOT VALID` 推迟校验：
  ```sql
  ALTER TABLE users ADD CONSTRAINT age_check CHECK (age >= 0) NOT VALID;
  -- 之后在不锁表的情况下校验：
  ALTER TABLE users VALIDATE CONSTRAINT age_check;
  ```

**外键**：
- 添加外键会扫描两张表
- 用 `NOT VALID` + `VALIDATE CONSTRAINT` 实现零停机创建外键

### 自定义类型

**CREATE TYPE（枚举）**：
- 快（仅涉及元数据）
- 用 `ALTER TYPE ... ADD VALUE` 增加枚举值：
  ```sql
  ALTER TYPE status_enum ADD VALUE 'archived';
  ```
  **注意**：该操作在事务内无法回滚（会立即提交）

**DROP TYPE**：
- 若该类型正被表使用则会失败
- 必须先删除依赖它的列

### 已知限制

- `CREATE INDEX CONCURRENTLY` 会短暂获取排他锁（在高流量表上可能阻塞）
- `ALTER TYPE ADD VALUE` 无法回滚
- 删除列不会立即回收磁盘空间（需要 `VACUUM FULL`）
