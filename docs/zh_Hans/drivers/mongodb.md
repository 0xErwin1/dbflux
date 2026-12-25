# MongoDB

面向现代应用的文档数据库。

## 速览

- **类别** —— 文档型
- **查询语言** —— MongoDB 查询语法
- **默认端口** —— 27017
- **URI 方案** —— `mongodb`

面向 DBFlux 的 MongoDB 文档驱动程序。

## 功能

- 归类为 `DatabaseCategory::Document`、使用 `MongoQuery` 查询语言的文档型驱动程序；编辑器使用 MongoDB shell 语法，而非 SQL。
- 连接模式：手动（主机/端口/凭据/数据库）与 URI 模式。URI 模式接受 `mongodb://` 与 `mongodb+srv://` 连接串（会解析 SRV 记录以发现副本集）。
- 支持多个逻辑数据库（`MULTIPLE_DATABASES`），带集合浏览与文档计数。
- 直连 MongoDB Atlas 时，URI 模式支持 `MONGODB-AWS` 和经过验证的 TLS。可以使用 AWS SSO、共享凭据配置文件或 AWS SDK 的默认凭据链。
- 支持身份认证（`AUTHENTICATION`）与 TLS/SSL（三种模式：`off`、`on`、`verify`），支持根证书与可选的客户端证书。
- 支持 SSH 隧道，以便通过堡垒机访问 MongoDB。
- 支持 `db.collection.method(...)` 与 `db.method(...)` 形式的 shell 风格查询解析，并保留 JSON 文档回退路径以向后兼容。支持的方法：`find`、`findOne`、`aggregate`、`count`/`countDocuments`、`insertOne`、`insertMany`、`updateOne`、`updateMany`、`deleteOne`、`deleteMany`。`updateOne` 与 `updateMany` 在单条语句和脚本中都接受更新文档或由更新阶段组成的聚合管道（MongoDB 4.2+），因此可以基于字段自身的值更新该字段（`[{ $set: { name: { $trim: { input: "$name" } } } }]`）；空管道会在到达服务器之前被拒绝。凡是过滤条件或文档以 JSON 形式到达驱动的地方（shell 语句、脚本、查询栏位、MCP 文档工具），由 24 位十六进制数字组成的字符串只有作为 `_id` 的值（包括 `author._id` 这类路径及其下的 `$in` 等运算符）时才会读作 `ObjectId`；在其他位置它仍是字符串。`{ "$oid": "…" }` 在任何位置都能显式写出 `ObjectId`，shell 语句与脚本中也可以用 `ObjectId("…")`。解析错误会携带字节偏移位置，供编辑器诊断使用。
- 聚合管道（`AGGREGATION`）；查询能力声明了 order-by、group-by、having、limit 与 offset。
- WHERE 运算符：`Eq`、`Ne`、`Gt`、`Gte`、`Lt`、`Lte`、`In`、`NotIn`，以及逻辑 `And`/`Or`/`Not`。
- 通过游标与分页令牌两种方式分页（`PaginationStyle::Cursor`、`PaginationStyle::PageToken`）。
- 面向文档的 Schema 元数据：集合字段与索引（`INDEXES`），嵌套文档与数组映射到文档树视图（`NESTED_DOCUMENTS`、`ARRAYS`）。
- **在数据网格中浏览集合（`DocumentFeatures::QUERY_SLOTS`）**：浏览集合时，除筛选外还可传入投影文档和排序文档；`sample_collection_schema` 读取随机样本（`$sample`，位于筛选的 `$match` 之后），报告每个字段路径的出现率、类型分布（`String`、`Int32`、`Decimal128`、`Object`、`Array` 等）和值摘要。网格用该样本为查询栏提供字段路径补全、在列标题中绘制出现率条，并提供“结构”视图。无筛选时的计数来自 `estimatedDocumentCount`，并标注为估计值。
- **字段编辑（`DocumentFeatures::FIELD_PATCH`）**：`patch_document` 以 `updateOne` 发送仅包含已修改路径的 `$set` / `$unset`，并保留 BSON 类型（小数仍为 `Decimal128`，日期仍为 `Date`，ObjectId 仍为 `ObjectId`，文本不会被当作 ObjectId）。`replace_document` 以 `replaceOne` 发送且不改动 `_id`；`fetch_document` 按 `_id` 读取单个文档，使网格能判断页面加载后文档是否被修改。Shell 生成器会在服务器更改确认中显示确切的写入，例如 `db.products.updateOne({ _id: ObjectId("…") }, { $set: { "price.amount": Decimal128("119.00") } })`。
- **聚合视图（`DocumentFeatures::AGGREGATE`）**：`aggregate_collection` 对集合运行由 JSON 阶段组成的管道，除非请求要求，否则 `allowDiskUse` 保持关闭。驱动会追加一个比请求上限多一的 `$limit`，当管道返回更多文档时将结果标记为已截断；以 `$out` 或 `$merge` 结尾的管道会保持该阶段位于最后，并且不返回文档。结果使用与 `browse_collection` 相同的文档形态。Shell 生成器将管道显示为 `db.<collection>.aggregate([...])`，语言服务会将包含 `$out` 或 `$merge` 阶段的管道标记为 `MongoAggregateWrite`，因此它在运行前会经过危险查询确认。
- **可视化查询构建器（`DocumentFeatures::VISUAL_BUILDER`）**：`Connection::document_query_codec()` 返回一个编解码器，它将 `DocumentQuerySpec` 转换为 `filter` / `project` / `sort` / `limit` 栏位、聚合管道（`$match`、带 `$count` / `$sum` / `$avg` 的 `$group`、`$sort`、`$skip`、`$limit`）以及 Shell 预览文本，并将栏位读回为 spec。spec 无法容纳的子句（例如 `$expr`）会作为无法表示的文本返回，而不会被丢弃，因此构建器会显示同步冲突，而不是重写它们。参见[文档集合](../QUERY_BUILDER.md#文档集合)。
- **扩展 JSON 日期**：查询栏位、聚合管道和文档写入中的 `{"$date": "<RFC 3339>"}` 会解码为 BSON `Date`。这些位置中无效的日期字符串会报错，而不是被存储为子文档。
- 变更：插入、更新（含 upsert）与删除（`supports_upsert: true`）。`MongoShellGenerator` 会生成 `insertOne`/`insertMany`、`updateOne`/`updateMany`（带 `{ upsert: true }`）与 `deleteOne`/`deleteMany`，用于预览与「复制为查询」。
- DDL：删除数据库、删除集合、创建索引与删除索引。
- 结果的 JSON 导出（`EXPORT_JSON`）。
- 连接时把客户端身份上报为 `appName=dbflux/<version>`（可在服务器日志与 `db.currentOp()` 中看到），除非连接 URI 自己设置了 `appName`。
- 写入权限探测：连接后，通过检查 `connectionStatus`（`showPrivileges: true`）中授予写权限的特权/角色，把会话判定为可写、只读或未知；当直连到不可写节点（例如从节点）时，`hello` 会把结论覆盖为只读。
- **原生命令控制台（`NATIVE_CONSOLE`）**：集合标签页会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 针对集合所在的数据库一次运行一条 shell 命令，并使用与编辑器相同的语言服务校验与危险命令检测、审计记录和查询历史。已确认的危险命令会携带已确认的上限，因此在控制台中输入的脚本与在编辑器中运行的脚本遵循相同的上限规则。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此编辑器的行数上限会限制控制台命令中 Find、Aggregate 和集合列表的结果；其他命令的响应会完整返回。

### 实例指标

基于 MongoDB `serverStatus` 命令精选的一组实时服务器指标。指标通过 BSON 点号路径遍历提取：

- `mongo.connections_current` —— 当前打开的连接数
- `mongo.connections_available` —— 可用的连接槽位数
- `mongo.opcounters_insert` —— 启动以来的插入操作数
- `mongo.opcounters_query` —— 启动以来的查询操作数
- `mongo.opcounters_update` —— 启动以来的更新操作数
- `mongo.opcounters_delete` —— 启动以来的删除操作数
- `mongo.opcounters_getmore` —— 启动以来的 getMore 操作数
- `mongo.mem_resident` —— 常驻内存（MB）
- `mongo.mem_virtual` —— 虚拟内存（MB）
- `mongo.network_bytes_in` —— 启动以来接收的字节数

每个指标以单行 `(timestamp_ms, value)` 返回，用于实时绘图。

### 实例检查器

以表格形式呈现运行中服务器状态的快照：

- `mongo.current_op` —— 来自 `$currentOp` 聚合管道的执行中操作（opid、type、ns、op、secs_running、wait_for_lock）

## 限制

- 导入连接时，URI（或主机）中要求 `MONGODB-AWS`、`MONGODB-OIDC` 或 `GSSAPI` 登录的设置，只有在导入预览中获得你的允许才会保留。
- `execute()` 对 Find、Aggregate 和集合列表执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`）。Find 和 Aggregate 在超出预算一个文档后停止读取游标；集合列表在读取完毕后截断，脚本结果在脚本运行后截断。脚本中的所有语句共享同一个预算，查询自身的 `.limit(n)` 仍然生效。写入、计数和命令会忽略该上限。语句超时以及实例指标或检查器查询上的行数上限仍会在分派前被拒绝。

- 不支持 SQL；查询必须使用 MongoDB shell 风格语法（或 JSON 回退方式）。

- 实例指标每次调用只返回一个数据点（`serverStatus` 的当前快照），而非历史时序。操作计数器（例如 `mongo.opcounters_insert`）单调递增 —— 应将其理解为两次采样之间的增量，而不是绝对速率。

- `$currentOp` 需要 `inprog` 权限，在 Atlas 集群上则需要 `clusterMonitor` 角色。权限不足时，`fetch_inspector_snapshot("mongo.current_op")` 会返回空结果集。
- 不支持查询取消（未设置 `QUERY_CANCELLATION`）。
- 不支持 `RETURNING`；变更能力在能力层面也报告不支持批量插入、批量更新与批量删除（`supports_batch`、`supports_bulk_update`、`supports_bulk_delete` 均为 `false`），即便生成器能生成 `updateMany`/`deleteMany` 文本。
- 处于严格出口模式的无头服务器不提供 MongoDB 服务。[宽松模式](../../HEADLESS_SERVER.md#egress-mode)下则提供；位于 SSH 隧道或代理之后的 URI 配置仍会被拒绝，位于其后的主机加端口配置使用一个本地端口，服务器上的任何本地用户都能访问它。
- 解析器的覆盖范围有意限定在上面列出的受支持方法集，而非完整的交互式 shell 语言；`distinct` 未作为查询能力呈现（`supports_distinct: false`）。
- 在查询能力层面不支持 join、子查询、union、CTE、窗口函数与 `EXPLAIN`。
- 事务在能力层面被声明为支持（`supports_transactions: true`），但不支持隔离级别、保存点、嵌套事务与可延迟（deferrable）事务。
- 只读强制由 DBFlux 按操作实现，而非由服务器实现，因为 MongoDB 没有只读会话模式。DBFlux 作为读取无人值守运行的请求（被归类为 `Read` 或 `Metadata` 的 MCP `execute_script` 脚本）在其类别的上限下运行，且不高于 `Read`：每个操作（无论在脚本中还是单条语句中）都会在发送前分类，超过上限时被拒绝。插入、更新、替换、删除、drop、`createCollection`、任何 `runCommand`/`adminCommand`，以及在任意深度包含 `$out` 或 `$merge` 阶段的 `aggregate` 都会被拒绝；解析器无法识别的操作（`findOneAndUpdate`、`bulkWrite`、`mapReduce`、`createIndex`、`renameCollection`、`getSiblingDB`、`distinct`、`watch` 等）同样会被拒绝。打开变更流（`$changeStream`）的 `aggregate` 也会被拒绝，因为它永不结束。读取中的服务器端 JavaScript（`$where`、`$function`）仍会运行，最小权限的凭据仍然是真正的边界。
- DDL 非事务性（`transactional_ddl: false`）；不支持创建数据库、创建集合、alter、视图与触发器。
- 脚本沙箱资源限制：每次脚本运行 64 MiB 内存、512 KiB 栈，以及 30 秒的挂钟截止时间。截止时间只计算 JavaScript 时间：正在进行的数据库调用无法中途中断。DBFlux 不在服务器端设置 `maxTimeMS`，因此这类调用会一直运行，直到服务器完成它，或在文档之间检测到连接的取消标志。
- 聚合视图每次运行最多显示 1,000 个结果文档；在服务器上失败的阶段（未知运算符、`$merge` 写入用户无权写入的目标）会作为驱动错误报告，不会事先校验。运行前只检查阶段的形态：一个 JSON 数组，其中每个元素都指定一个 `$` 运算符。
- 嵌入文档的字段按键名排序返回，而不是按存储顺序：值模型用有序映射保存嵌入文档。顶层字段保留文档顺序。
- 网格无法区分值为 `null` 的顶层字段和不存在的顶层字段（浏览时会用 `null` 填充缺失的顶层字段）；嵌套字段可以区分，缺失时显示为 `missing`。出于同样原因，服务器更改检查会忽略顶层的 null。
- 从网格写入的整数在能容纳时存为 `Int32`，否则存为 `Int64`，与字段原先的宽度无关。
- 编辑器的 Shell 解析器不识别 JSON 参数中的 `NumberDecimal(...)`、`ISODate(...)` 等构造函数；带类型的写入请通过网格的字段编辑完成。
- 服务器更改检查在写入前重新读取文档并与页面中的副本比较；在这次读取与写入之间发生的更改无法被检测到。
- 在可视化构建器中，文本条件会拒绝由 24 位十六进制数字组成的值，ObjectId 条件则把它作为 `ObjectId` 发送。无法在构建器中将此类字符串作为文本搜索。在查询栏位中，它只有作为 `_id` 的值时才是 `ObjectId`；在其他位置请写成 `{"$oid": "…"}`。
- 构建器条件中的小数值按 double 比较，因此不会匹配 `Decimal128` 字段。
- `{"$date": ...}` 只接受 RFC 3339 字符串；扩展 JSON 的数值形式和 `{"$numberLong": ...}` 形式不会被解码。
