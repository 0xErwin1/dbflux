# Amazon Redshift

AWS 托管的数据仓库，与 PostgreSQL 线协议兼容。只读。

## 速览

- **类别** —— 关系型
- **查询语言** —— SQL
- **默认端口** —— 5439
- **URI 方案** —— `redshift`

面向 DBFlux 的 Amazon Redshift 驱动程序（只读 v1），直接基于 [`postgres`](https://crates.io/crates/postgres) 线协议客户端构建，而不是基于 `dbflux_driver_postgres`。

## 功能

- 连接时间限制：连接（TCP、TLS 和登录）超过 30 秒或 URI 的 `connect_timeout`（`0` 表示不限制）乘以主机地址数量的时间即失败。所有地址共用这段时间，因此接受 TCP 后不再应答的服务器可能将其耗尽。打开 SSH 隧道和提供的流的拨号不包括在内。对于直接连接，除非 URI 设置了自己的值，否则之后 TCP keepalive 会在约 2 分钟内发现消失的服务器；通过 SSH 隧道或外部提供的流时无法做到这一点。
- 关系型驱动程序（`DatabaseCategory::Relational`、`QueryLanguage::Sql`），针对 Redshift 集群或 Redshift Serverless 端点使用 PostgreSQL 线协议通信。
- 原生控制台（`NATIVE_CONSOLE`）：表会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 一次运行一行 SQL，并使用编辑器的校验、危险查询确认、审计记录和查询历史。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此控制台命令会带上编辑器的行数上限。
- 连接表单包含主机、端口（默认 `5439`）、数据库、用户、密码、SSL/`sslmode`（`disable`/`allow`/`prefer`/`require`/`verify-ca`/`verify-full`）、连接 URI 模式（`redshift://...`，内部被规范化为 `postgresql://...`），以及 SSH 隧道。与 libpq 一致，`verify-ca` 只校验证书链，`verify-full` 还会校验主机名。
- 自定义 TLS 信任与双向 TLS：在 `verify-ca`/`verify-full` 模式下，会把固定的私有根 CA 文件（PEM）叠加到系统根证书之上加入信任库，其中包括 AWS `redshift-ca-bundle.crt` 这类证书包中的每一张证书（不校验证书链的模式会忽略它）；客户端证书 + 私钥（PEM/PKCS#8）可启用双向 TLS。证书材料按连接从表单中配置的路径加载；校验强度绝不会被削弱（`verify-ca`/`verify-full` 仍会拒绝不受信的证书）。证书/私钥文件缺失、不可读或格式错误会呈现为清晰的连接错误，而不是静默回退到系统信任库；私钥内容从不被记录到日志。
- 基于 `information_schema` 的 Schema 探查，覆盖数据库、schema、表、视图与列，并用 `ColumnKind` 分类（时间戳/整数/浮点/文本），与标准 PostgreSQL 的 OID 对应。
- Redshift 专属的扩展类型（`SUPER`、`VARBYTE`、`GEOMETRY`、`GEOGRAPHY`、`HLLSKETCH`）归类为 `ColumnKind::Text` 并按文本渲染；其他任何无法识别的 OID 都会回退为防御性的 UTF-8 文本解码，而不是直接崩溃。
- 表详情通过通用的 `TableInfo.storage_hints` 接缝呈现 Redshift 特有的存储元数据（读取自 `SVV_TABLE_INFO` 与 `PG_TABLE_DEF`）：分布键（`KEY`/`EVEN`/`ALL`/`AUTO`，并在适用时给出键列）与排序键（复合或交错，并给出其有序的列）。已声明的主键、外键与唯一约束仍通过标准的核心元数据结构呈现，但每一项都标注为建议性/非强制 —— Redshift 接受但从不强制执行这些约束，也不会据此虚构出索引列表。
- 查询执行（`SELECT`/浏览）通过标准的 `Connection::execute` 路径返回带类型的列；查询取消通过线协议客户端的取消令牌支持。取消针对的是请求时正在执行的语句；如果取消在该语句结束后才到达驱动，则不会发送。服务器异步应用取消请求，因此在语句结束的瞬间发送的请求仍可能作用于下一条语句。
- `RedshiftErrorFormatter` 把常见的连接与查询失败（超时、连接被拒、认证失败、集群不可达、带 `SQLSTATE` 的查询错误）映射为清晰的、由驱动程序格式化的消息，而不是原始的调试输出。
- 每次连接都上报 `application_name` 为 `dbflux/<version>`，除非连接 URI 自己设置了 `application_name` 查询参数。
- 表视图（`TableViewFeatures`）：表的“列”视图从 `pg_attribute` 读取每列的编码（`format_encoding`）、在排序键中的位置（复合或交错）以及分布键，并从 `svv_table_info` 读取表的分布方式、行数、大小（按 1 MB 块计）和未排序比例。“数据”视图增加列选择器，查询中只列出所选的列。参见[列与分区](../TABLE_VIEWS.md)。
- 报告服务器拒绝语句的位置：语法错误或未知名称会带有出错标记的位置（`ErrorPosition::Original`，从 1 开始的字符索引，驱动程序会将其转换为所发送 SQL 中的字节偏移量），编辑器会标出该标记。服务器生成的查询内部的位置（`ErrorPosition::Internal`）会被忽略。 只有发送的文本仍与编辑器中的文本一致时，编辑器才会标出该标记：错误返回前有编辑，或发送前文本发生变化，则不会有标记。
- 无头守护进程，严格出口（C1'）：连接设置带有 `egress_tls = "true"` 的配置（默认的严格出口模式下，守护进程会为其提供服务的每个 Redshift 配置设置它；宽松模式下配置按其设置连接）只会以 `verify-full` 连接。其他任何模式都会在拨号之前被拒绝，并在消息中指明该模式：`disable`、`allow`、`prefer`、`require`、`verify-ca`、拼写错误的模式和未设置的模式（二者都按 `prefer` 读取），表单和 `redshift://`/`postgresql://` URI 都一样（没有 `sslmode` 的 URI 是 `prefer`）。仍然接受自定义根 CA，设置值既不是 `true` 也不是 `false` 时会拒绝连接。Redshift 没有堡垒机回环例外。
- 无头守护进程，提供的流（C6）：驱动声明 `PROVIDED_STREAM` 并实现 `DbDriver::connect_with_transport`。通过代理或 SSH 隧道时，守护进程交给它一个已连接的流，驱动在其上运行协议，证书按真实的集群主机名验证（TLS ClientHello 将其作为服务器名称携带），不会在本地端口上监听。查询取消通过同一个 dialer 打开自己的流，会话使用了 TLS 时同样走 TLS。`ssh_host_key_pin`（`SHA256:<base64>`）为驱动自己打开的隧道固定堡垒机的主机密钥。

## 限制

- 语句超时会在只读校验或查询准备之前被拒绝。请求行数上限会像 PostgreSQL 驱动一样流式读取行，并只保留预算内的行，但结果仍会读到末尾；这并不限制服务器工作量。提前拒绝的回归测试使用一次性 PostgreSQL 16 验证线协议兼容路径，并不验证 Redshift 集群行为。

- 只读：`DriverMetadata.capabilities` 不含 `INSERT`、`UPDATE`、`DELETE`、`RETURNING`、`BULK_INSERT`、`TRUNCATE_TABLE`，以及所有 DDL/事务性 DDL 标志。该驱动程序没有内联的网格编辑，也没有变更/可视化查询构建器。`Connection::execute` 还会在���协议层拒绝任何非读取语句并给出明确错误，因此写入尝试永远不会变成静默的空操作。
- 仅支持单语句：`Connection::execute` 一次只运行一条只读语句。多语句输入（例如 `SELECT 1; SELECT 2`）在到达线协议之前就会被明确拒绝；允许单个可选的结尾 `;`，而字符串字面量、带引号标识符或注释中的 `;` 不被当作分隔符。
- 没有 `INDEXES` 能力：Redshift 没有真正的索引结构，因此 `TableDetails.indexes` 始终为 `None`，而不是由（非强制的）主键合成。
- 没有触发器：Redshift 不支持触发器，因此不会发现或呈现任何触发器。
- 不支持基于 IAM/SSO 的身份认证。仅支持用户名/密码（可选经 SSH 隧道）；Redshift 基于 IAM 的 `GetClusterCredentials` 与浏览器 SSO 流程均未实现。
- 用于双向 TLS 的客户端证书必须以 PEM 证书加 PKCS#8 PEM 私钥的形式提供（两者配置为不同的文件路径）；不接受合并的 PKCS#12 包。根 CA / 客户端证书加载路径的 PEM 解析与错误处理由单元测试覆盖，但针对由私有 CA 前置或要求客户端证书的集群，端到端的 TLS 握手只由一个 `#[ignore]` 的真实集成测试（`redshift_live_verify_full_with_private_ca_and_client_cert`）验证，因为不存在本地或基于 Docker 的 Redshift 引擎。
- 不支持 `COPY`/`UNLOAD`，也没有 Redshift 专属的数据传输/批量导出集成。
- 没有查询计划可视化（不解析也不渲染 `EXPLAIN` 的输出）。
- 没有实例指标与实例检查器（未声明 `INSTANCE_METRICS`/`INSTANCE_INSPECTOR`）。
- 没有写入权限探测：`Connection::probe_write_privilege` 有意保持 trait 默认值（`WritePrivilege::Unknown`），因为该驱动程序已在线协议层拒绝所有变更语句，与所连角色的实际授权无关。
- `SUPER`/`VARBYTE`/`GEOMETRY`/`GEOGRAPHY`/`HLLSKETCH` 所用的扩展类型 OID 取值，以及用于获取存储提示的 `SVV_TABLE_INFO`/`PG_TABLE_DEF` 查询形状，只由 `#[ignore]` 的真实集成测试（`crates/dbflux_driver_redshift/tests/live_integration.rs`）验证，因为不存在本地或基于 Docker 的 Redshift 引擎。可针对真实集群显式运行：`cargo nextest run -p dbflux_driver_redshift --run-ignored all`。
- `NUMERIC`/`DECIMAL` 值**会被**解码：驱动程序直接把 PostgreSQL 二进制 `NUMERIC` 线格式解析为精确的 `Value::Decimal` 字符串（按列声明的小数位重建整数/小数部分，并处理 `NaN`/±`Infinity`）。格式错误的载荷会安全回退，而不会损坏数据。该二进制解码器由基于合成线载荷的单元测试覆盖；端到端的保真度仍只通过那些 `#[ignore]` 的集成测试针对真实集群验证。
- 只读强制：DBFlux 作为读取无人值守执行的请求（MCP `execute_script` 中分类为 `Read` 或 `Metadata` 的脚本、编辑器自动刷新）除了驱动自身拒绝非读取语句外，还会在 `BEGIN READ ONLY` 中运行并回滚。具有外部效果的函数不会被阻止；真正的边界仍是最小权限的数据库凭据。
- “列”视图没有按列的大小（这需要访问 `stv_blocklist`），也没有分区视图、读取量估算或行分析。它只由单元测试覆盖，尚未针对真实的 Redshift 集群验证。
- 通过提供的流时，列出多个主机或 unix 套接字的连接 URI 会被拒绝，因为流只通向一个主机；Redshift 没有模拟器，所以流路径由使用假线协议服务器的单元测试，以及在带 TLS 的 PostgreSQL 16 上运行同一线协议的 `#[ignore]` 实时测试（`tests/provided_stream_live.rs`）覆盖。使用过 TLS 的会话的取消现在也会用打开该会话的连接器经 TLS 发送；此前总是以明文发送。
