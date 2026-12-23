# ClickHouse

基于 HTTP 的列式分析型数据库。

## 速览

- **类别** —— 关系型
- **查询语言** —— SQL
- **默认端口** —— 8123
- **URI 方案** —— `http`

## 连接

该驱动程序使用 ClickHouse 的 HTTP 接口而非原生协议，因此端点是 URL，而不是主机/端口对。

| 字段 | 默认值 | 说明 |
|---|---|---|
| HTTP URL | `http://localhost:8123` | `https://` 端点经由 rustls 提供服务 |
| 数据库 | `default` | 限定 Schema 发现与未加限定的查询的作用范围 |
| 请求超时 | `30` 秒 | 必须大于零 |
| 用户 | `default` | |
| 密码 | —— | 保存在操作系统密钥环中，并以 HTTP Basic 认证方式发送 |

## 功能

- 基于 rustls 的阻塞式 HTTP(S) 传输，使用 HTTP Basic 认证。
- 原生控制台（`NATIVE_CONSOLE`）：表会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 一次运行一行 SQL，并使用编辑器的校验、危险查询确认、审计记录和查询历史。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此控制台命令会带上编辑器的行数上限。
- 带行数上限的查询以流式方式读取结果，并在超过上限一行处停止读取，因此大结果会以截断形式返回，而不是因响应字节上限而失败。请求会设置 `cancel_http_readonly_queries_on_client_close`，因此客户端关闭连接后，服务器会停止只读查询。
- 支持任意单语句 SQL，响应被强制为 `JSONCompact`，因此列名与类型会随数据行一同返回。
- 每次响应都会把行宽与声明的列数进行核对，因此格式异常的响应会以明确的错误失败，而不会让取值在列之间错位。
- 从 `system.databases`、`system.tables` 与 `system.columns` 中发现 Schema：数据库、表、视图、列、引擎、排序键与分区键、磁盘占用大小，以及压缩方式。
- Schema 按数据库延迟加载，因此拥有大量数据库的服务器不会在连接时为所有数据库付出代价。
- SQL 不经改写直接通过 HTTP 发送。现有的 `offset` 请求值作为 HTTP URL 参数发送；此处不保证服务器如何处理该参数。
- 只读的可视化 SELECT 生成，遵循 ClickHouse 的标识符与字面量引用规则。
- 可从查询结果制作图表，并支持 CSV 与 JSON 导出。
- 每个 HTTP 请求都会以 `dbflux/<version>` 作为 `User-Agent` 头，可在服务器端的请求日志中看到。
- 危险查询检测使用共享的 `SqlLanguageService`（没有 ClickHouse 专属覆盖）：`ALTER TABLE ... DELETE WHERE ...` 与 `ALTER TABLE ... UPDATE ... WHERE ...` 已经会被识别为 `Alter`（任何以 `ALTER` 开头的语句都会被标记，无论其子命令是什么），`TRUNCATE`/`DROP` 也照常被识别。`KILL QUERY`/`KILL MUTATION` 与 `OPTIMIZE TABLE ... FINAL` 不会被标记 —— 它们既不删除行，也不改变表结构 —— 这与其他关系型驱动程序处理同类非破坏性管理语句的方式一致。
- 写入权限探测：连接后，会检查服务器设置 `readonly` 以及 `system.grants` 中当前用户及其活动会话角色，以识别只读会话，或缺少 `INSERT`/`ALTER UPDATE`/`ALTER DELETE` 授权的用户；当服务器本来就会拒绝写入时，会把解析出的变更策略收紧为只读（无副作用；只能通过角色之角色间接获得的授权不会被解析，策略保持原样）。
- 实例指标与检查器（`INSTANCE_METRICS`/`INSTANCE_INSPECTOR`）：从 `system.metrics`、`system.events` 与 `system.asynchronous_metrics` 精选的一组度量与计数器（活动查询、已跟踪内存、TCP/HTTP 连接数、已选取/已插入行数、操作系统可用内存），外加一个基于 `system.processes` 的运行中查询检查器，带「终止查询」行操作。该终止操作由构建目录时执行一次的 `KILL QUERY` 权限探测把关；除非探测成功，否则该操作保持隐藏 —— 因此无论探测因何失败，界面里都只是少了这个破坏性控件，而不会提供一个该会话执行不了的操作。
- 表视图（`TableViewFeatures`）：表的“列”视图从 `system.columns`、`system.tables` 与 `system.parts` 读取每列的编解码器、磁盘占用与未压缩大小、压缩比、在排序键中的位置以及分区键，并读取表的引擎、各类键、TTL、活动 part、行数与大小。“分区”视图从 `system.parts` 列出每个分区的活动 part、行数、大小与键范围，最新的在前。“数据”视图增加列选择器（查询中只列出所选的列），以及基于 `EXPLAIN ESTIMATE` 的读取量估算。含子查询或在 `IN` 后接表名的过滤条件不做估算，因为规划它就会读取该子查询或表。**分析前 1 000 000 行**按需计算空值数量、近似去重计数（`uniq`）与取值范围，并记录到审计日志。参见[列与分区](../TABLE_VIEWS.md)。
- 共享 HTTP 客户端：所有路径上的请求都经过 `dbflux_egress_http` 的阻塞式客户端。在桌面端它同时支持 `http://` 和 `https://`（验证 TLS，内置 Web PKI 根证书），并遵循 `HTTP_PROXY`、`HTTPS_PROXY`、`ALL_PROXY` 和 `NO_PROXY` 环境变量，以及 macOS 和 Windows 上的系统代理设置（HTTP、SOCKS5 和 `https://` 代理）；从不跟随重定向，并解码 gzip。
- 守护进程模式（`dbflux-server`）：驱动声明 `PROVIDED_STREAM`，因此代理（该驱动在服务器上不能使用 SSH 隧道）会向它提供一条通往真实服务器主机的流，不会打开本地监听器。默认的严格出口模式服务器只接受按该主机名验证通过的 TLS。参见 `docs/HEADLESS_SERVER.md` § HTTP drivers。

### 类型处理

取值会被递归解码，因此 `Map(String, Array(Nullable(Decimal256)))` 会以完整结构到达，而不是一段原始文本：

- 包装类型 —— `Nullable`、`LowCardinality`
- 容器类型 —— `Array`、`Tuple`、`Map`、`Nested`
- 数值 —— 最大到 `UInt256` 的整数、`Decimal256`、`BFloat16`、`Bool`
- 时间 —— `Date32`、`DateTime64`
- 其他 —— `Enum16`、`Nothing`

## 限制

- 不支持 SSH 隧道。
- 不支持事务、预编译语句与查询取消。显式指定的语句超时以及实例指标或检查器查询上的行数上限会在派发前被拒绝。服务器在行数上限截断点之后报告的错误不会被看到，因为读取在截断点停止：结果显示为已截断。已配置的默认 HTTP 传输超时仍然生效，但不能保证服务器上的工作或数据变更停止。无限制的查询可能在内存中分配完整结果（受 HTTP 响应体上限约束）。该驱动程序也不声明支持锁超时。
- 不支持结构化的 `INSERT`、`UPDATE`、`DELETE`、DDL 或数据传输。写入类 SQL 只有在编辑器中明确输入时才会执行，因此数据网格是只读的，该驱动程序也不能作为传输目标。
- 每个请求只允许一条 SQL 语句；多语句脚本不会被批量执行。
- HTTP 响应体上限为 128 MiB。该上限适用于不带行数上限的查询；对带行数上限的查询，仅当保留的行本身超过该上限时才适用。
- 具名的 ClickHouse 时区不会在客户端解释。带偏移量的 ISO 时间戳会被准确处理；不带偏移量的时间戳则按 UTC 处理。
- 只读强制：DBFlux 作为读取无人值守执行的请求（MCP `execute_script` 中分类为 `Read` 或 `Metadata` 的脚本、编辑器自动刷新）会带上按请求生效的设置 `readonly = 2` 发送，因此 ClickHouse 会拒绝写入、DDL 以及修改 `readonly` 的尝试。该设置不限制读取能访问的范围；真正的边界仍是最小权限的数据库凭据。
- 读取量估算是上限：`LIMIT` 可能让读取更早停止。其字节数按读取所触及的 granule 比例缩放每个被读取列的磁盘大小，因此只是近似值。
- **分析前 1 000 000 行**读取的是服务器最先返回的行，而不是随机样本。在 MergeTree 表上，这些行按排序键排列，因此排序键前导列的范围可能比整张表窄。
- 在处于严格出口模式（`egress_tls = "true"`）的无头服务器上只接受 `https://` URL，没有回环地址或无密码的例外，也不会读取代理环境变量；在宽松模式下适用桌面端规则，但链路本地地址会被拒绝。桌面端会读取代理环境变量以及 macOS 和 Windows 的系统代理设置，支持 HTTP、SOCKS5 和 `https://` 代理（`https://` 代理需要 Unix 主机，在其他平台上会被拒绝，且绝不会以明文连接），并且从不跟随重定向。
