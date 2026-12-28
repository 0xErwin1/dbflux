# Redis

内存中的键值数据库。

## 速览

- **类别** —— 键值
- **查询语言** —— Redis 命令
- **默认端口** —— 6379
- **URI 方案** —— `redis`

面向 DBFlux 的 Redis 键值驱动程序，基于 [`redis`](https://crates.io/crates/redis) crate 构建。

## 功能

- 归类为 `DatabaseCategory::KeyValue`、使用 `RedisCommands` 查询语言的键值驱动程序；编辑器使用 Redis 命令语法，而非 SQL。
- 连接模式：手动（主机/端口/用户/密码/数据库）与 URI 模式。URI 模式接受 `redis://` 与 `rediss://` 连接串。
- 通过 `SELECT <db>` 支持多个逻辑数据库（`MULTIPLE_DATABASES`）。当前数据库索引由连接记录。
- 支持可选用户名 + 密码的身份认证（`AUTHENTICATION`）。
- 原生命令控制台（`NATIVE_CONSOLE`）：键浏览器会停靠一个控制台，数据库在侧边栏中的菜单也可以在单独的标签页中打开一个控制台；它通过 `Connection::execute` 针对当前打开的数据库一次运行一条命令，并使用与编辑器相同的语言服务校验与危险命令检测、审计记录和查询历史。该驱动会执行 `QueryRequest::limit`（`REQUEST_ROW_LIMIT`），因此控制台命令会带上编辑器的行数上限。
- 连接时通过 `CLIENT SETNAME` 把客户端身份上报给服务器（`dbflux/<version>`，可在 `CLIENT LIST` 中看到）；这是尽力而为的行为，因为部分托管服务商会限制 `CLIENT` 命令。
- 连接时进行尽力而为的写入权限探测（`probe_write_privilege`）：先尝试 `ACL WHOAMI` + `ACL DRYRUN`，当 `ACL` 不可用时（旧版服务器或受限的托管服务）回退到一次带命名空间的短 TTL `SET ... NX` / `DEL`；副本返回的 `READONLY` 或 `NOPERM` 拒绝会判定为只读连接。
- TLS/SSL 支持三种模式（`off`、`on`、`verify`）：
  - `off` —— 明文 `redis://` 连接。
  - `on` —— `rediss://`，信任证书但不校验证书链（标记为不安全）。
  - `verify` —— `rediss://`，使用提供的根证书以及可选的客户端证书/私钥，通过 `Client::build_with_tls` 构建。
- 支持 SSH 隧道，以便通过堡垒机访问 Redis（仅限手动模式；见限制部分）。
- 部署拓扑可自动检测，也可显式设置（`standalone`、`cluster`、`sentinel`）：
  - 自动检测会在连接时探测 `ROLE` 与 `INFO cluster`，并路由到单机（standalone）或 Cluster 的处理路径。
  - `cluster` 跳过检测，通过 `ClusterClient` 直接连接，使用主主机/端口以及任何已配置的额外种子节点。Cluster 连接只暴露数据库 0；Cluster 配置上出现非零数据库会在连接时被拒绝，而不是被静默套用到 db 0。
  - `sentinel` 通过 `SentinelClient` 连接，从一个或多个 Sentinel 节点解析具名的主节点（主主机/端口加上任何已配置的额外节点）。解析完成后，驱动程序会执行 `CLIENT SETNAME`、`PING`，以及一次 `ROLE` 健全性检查，确认解析到的节点确实是主节点。
  - Sentinel 故障转移恢复：在由 Sentinel 支撑的连接上发生连接类失败（连接断开、IO 错误）时，会恰好触发一次通过 Sentinel 的重新解析，以及对失败命令的一次重试，之后才把错误呈现出来。
- 键浏览与发现：
  - 基于游标的键扫描（`KV_SCAN`、`PaginationStyle::Cursor`）。一次分页请求会持续执行 `SCAN`，直到该页包含所请求数量的键或扫描结束，因此匹配稀疏的 `MATCH` 过滤器不会产生空页。每页最多 1000 次 `SCAN` 往返、耗时最多 500 ms；达到上限时，该页返回目前找到的键以及待处理的游标。`SCAN` 重复返回的键在每页中只列出一次，一页最多可能比请求的大小多出一个 `SCAN` 批次。该页的键类型通过一个管道一次获取。在 Cluster 连接上，单纯的 `SCAN` 没有单节点含义，因此驱动程序在同一分页上限内依次扫描待处理的主节点：每个节点的游标独立跟踪，聚合后的游标以不透明的 JSON 对象往返，把 `"<host>:<port>"` 映射到其待处理的 `SCAN` 游标。当所有主节点都报告游标 0 时，整体扫描才算结束。取消键扫描会让该页在下一次 `SCAN` 往返之前停止（`KeyValueApi::scan_keys_with_cancel`）；已经发出的往返会先完成。
  - 键空间键总数（`key_count`）：对所选数据库执行 `DBSIZE`；在 Cluster 连接上为所有主节点 `DBSIZE` 之和。键浏览器会在标题栏中显示该总数，并在键列表底栏中显示为“已加载 N / 总数”。
  - 服务器端类型过滤（`KeyValueFeatures::SCAN_TYPE_FILTER`）：带类型的扫描请求会发送 `SCAN ... TYPE <类型>`，因此过滤覆盖整个键空间，而不只是已加载的键。JSON 键按 `ReJSON-RL` 模块类型过滤。每页都会报告服务器检查过的键数估计值（每次往返的 `COUNT`），键浏览器在过滤搜索进行时显示该数值。
  - 批量键元数据（`KeyValueFeatures::KEY_METADATA`）：在一个管道中获取多个键的过期时间（`PTTL`）与内存大小（`MEMORY USAGE`）（Cluster 连接上使用集群管道），并为当前打开的键获取 `OBJECT ENCODING`。键浏览器只请求屏幕上可见的行。当服务器拒绝 `MEMORY USAGE` 或 `OBJECT ENCODING` 时，该批次会仅用 `PTTL` 重试。
  - 命名空间分隔符：按连接设置的驱动程序选项 `key_delimiter`（默认 `:`）决定键浏览器如何把键分组到文件夹中。
  - 按键的类型发现（`KV_KEY_TYPES`），覆盖字符串、哈希、列表、集合、有序集合与流。
  - TTL 检查（`KV_TTL`）与值大小上报（`KV_VALUE_SIZE`）。
  - 存在性检查（`KV_GET`/`KV_EXISTS`）、键重命名（`KV_RENAME`），以及多键的批量获取（`KV_BULK_GET`）。
- 值类型覆盖：字符串、哈希、列表、集合、有序集合与流，包括流的范围读取、流条目添加与流条目删除（`KV_STREAM_RANGE`、`KV_STREAM_ADD`、`KV_STREAM_DELETE`）。
- 大型集合的范围读取：有序集合通过 `ZRANGE`/`ZREVRANGE ... WITHSCORES` 加 `ZCARD` 按排名分页（`KeyValueFeatures::SORTED_SET_RANGE`），流通过 `XRANGE`/`XREVRANGE ... COUNT` 加 `XLEN` 在两个条目 ID 之间分页（`KeyValueFeatures::STREAM_RANGE`）；下一页使用排他边界 `(id` 从最后一个条目之后继续。
- 流消费组（`KeyValueFeatures::STREAM_GROUPS`）：`XINFO GROUPS` 与 `XINFO CONSUMERS` 列出每个组的读取者、待处理数量与最后投递的 ID；`XPENDING` 给出最早待处理条目的空闲时长并列出待处理条目；`XCLAIM ... JUSTID` 把待处理条目转给另一个读取者。
- 可以通过 `EXPIRE` 与 `PERSIST` 编辑已有键的过期时间，并且写入值时会保留键的过期时间（`KeyValueFeatures::KEEP_TTL_ON_WRITE`）：编辑后的字符串用 `SET ... KEEPTTL` 写入；在不支持 `KEEPTTL` 的 6.0 之前版本服务器上，驱动程序会先读取 `PTTL`，写入后再用 `PEXPIRE` 恢复。
- 批量删除（`KeyValueFeatures::BULK_DELETE`）：对一批键执行 `UNLINK`，由服务器在后台释放。在 Cluster 连接上，由于一批键会跨越多个哈希槽，每个键都在集群管道中单独解除链接。
- 值前缀（`KeyValueFeatures::VALUE_PREFIX`）：`GETRANGE` 读取超过预览上限的字符串的前若干字节，并将其报告为被截断的值。
- 可配置的流预览上限，作为一项连接设置暴露。
- 变更：插入、更新、删除、批量操作与批量删除。`RedisCommandGenerator` 会为 set/delete、hash set/delete、list push/set/remove、set add/remove、sorted-set add/remove 以及 stream add/delete 生成 Redis 命令，用于预览与「复制为命令」。
- 删除键或元素的命令（`DEL`, `UNLINK`, `GETDEL`, `HDEL`, `HGETDEL`, `SREM`, `ZREM`, `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `LREM`, `LTRIM`, `XDEL`, `XDELEX`, `XTRIM`, `JSON.DEL`, `JSON.FORGET`, `XACKDEL`, `JSON.CLEAR`, `JSON.ARRTRIM`, `TS.DEL`, `CF.DEL`）在 MCP 策略和环境规则中被归类为破坏性操作，控制台会在执行前请求确认。弹出命令（`LPOP`、`SPOP`、`ZPOPMIN` 等）和其他变更操作归类为写入。
- 结果的 JSON 导出（`EXPORT_JSON`）。
- 整体负载读取的大小闸门：当请求带有字节预算时，字符串/JSON 值会在 `GET` 之前先用 `STRLEN` 探测，超大的值会返回一个带真实大小的占位符，而不是传输整个负载；集合类型不受影响，触及获取上限的流读取会把自己报告为被截断。
- 离线 RDB 转储分析（`DumpAnalyzer`）：无需连接服务器即可逐键扫描 `.rdb` 文件，以 I/O 速度流式读取该文件，内存占用平稳（键值从不解码，只取键名与值类型）。报告内容包括键总数、按类型的分布、最大的 500 个键，以及按前缀的大小汇总。所报告的大小是**每个键在磁盘上的序列化大小**，而不是它在 Redis 活动内存中的占用 —— 分配器开销与内存编码方式会让这两个数字不一致。
- 处于[严格出口模式](../../HEADLESS_SERVER.md#egress-mode)的无头服务器（C1'）：连接设置带有 `egress_tls = "true"` 的配置（严格模式的守护进程会为其提供服务的每个 Redis 配置设置它）只会通过服务器证书与主机名均已验证的 TLS 连接：`ssl_mode = verify`（系统根证书或自定义根 CA；允许使用客户端证书做双向 TLS），或不带 `#insecure` 片段的 `rediss://` URI。其余一律在拨号之前被拒绝，并给出点明该设置的消息：`off`、`on`（信任任何证书的 TLS）、该模式的其他任何写法、未设置 `ssl_mode` 时的旧版 `tls` 标志（它从不验证）、`redis://` URI，以及带 `#insecure` 的 `rediss://` URI。严格模式不提供 Redis Cluster 与 Sentinel 服务：带有这两种拓扑之一的配置会被拒绝并点明模式，standalone 配置背后的服务器实为集群或 Sentinel 时同样如此。桌面端不变，仍接受所有模式与拓扑。`ssh_host_key_pin`（`SHA256:<base64>`）用于固定驱动自行打开的隧道所连堡垒机的主机密钥。
- 无头服务器，提供的流（C6）：驱动声明 `PROVIDED_STREAM`，并为 standalone 拓扑实现 `DbDriver::connect_with_transport`。经由代理或 SSH 隧道时，处于严格出口模式的无头服务器会交给它一个已连接的流，本地端口上没有任何监听。在[宽松模式](../../HEADLESS_SERVER.md#egress-mode)下，位于隧道或代理之后的 Cluster、Sentinel，以及信任任何证书的主机加端口 TLS（`ssl_mode = on` 或旧版 `tls` 标志）使用本地端口，运行时发现的节点则直接拨号。驱动在该流之上用 rustls 完成 TLS 握手（`ring` 提供者，以真实主机名作为服务器名称，因此证书是针对数据库而不是跳点来验证的），并通过一个小型同步 `ConnectionLike` 自行讲 RESP，所以命令、管道、`SCAN` 键浏览、`AUTH`（用户与密码）、数据库选择和实例目录都照常工作。会话建立（握手、`AUTH`、`SELECT`、`PING`）限时 15 秒；此后会话没有期限，与 redis crate 打开的连接一样。

Schema 探查会为每个逻辑数据库报告键数；`INFO keyspace` 中没有出现的数据库不含任何键，报告为 0，这使侧边栏可以把空数据库折叠成一行。在 Cluster 连接上，Schema 探查会报告一个聚合后的 `db0` 键空间：键数与平均 TTL 是对每个主节点的 `DBSIZE`/键空间统计做求和/平均，而不是按节点分别上报。

### 实例指标

基于 `INFO` 命令输出精选的一组实时服务器指标。在 Cluster 连接上不可用 —— 没有可供采样 `INFO` 的单一节点，因此 `instance_catalog()` 返回 `None`，Cluster 配置也就没有实例概览/指标/检查器可用。

- `redis.connected_clients` —— 当前连接的客户端数
- `redis.blocked_clients` —— 正在等待阻塞命令的客户端数
- `redis.used_memory` —— Redis 分配器已分配的字节数
- `redis.used_memory_rss` —— 操作系统分配的字节数（常驻集大小）
- `redis.total_commands_processed` —— 累计已处理的命令数
- `redis.total_connections_received` —— 累计已接受的连接数
- `redis.instantaneous_ops_per_sec` —— 每秒处理的命令数（服务端速率）
- `redis.keyspace_hits` —— 键查找的缓存命中数
- `redis.keyspace_misses` —— 键查找的缓存未命中数
- `redis.evicted_keys` —— 因 `maxmemory` 策略而被逐出的键数
- `redis.expired_keys` —— 因 TTL 而过期的键数
- `redis.rdb_changes_since_last_save` —— 上次 RDB 快照以来的变更数
- `redis.connected_slaves` —— 已挂接的副本数

每个指标以单行 `(timestamp_ms, value)` 返回，用于实时绘图。

### 实例检查器

以表格形式呈现运行中服务器状态的快照：

- `redis.client_list` —— 来自 `CLIENT LIST` 的活动客户端（id、cmd、age、idle、flags、db、sub、multi）

敏感字段（`addr`、`laddr`、`name`）会被脱敏为 `[redacted]`，以免把客户端 IP 地址与主机名暴露出来。

## 限制

- 直接连接、URI 连接或通过 SSH 隧道连接时，如果 30 秒内会话仍未就绪，则放弃连接；打开隧道的时间不计算在内，连接建立后的命令没有时间限制。DBFlux 不调整 TCP keepalive：直接连接沿用操作系统的时间参数，keepalive 无法探测到 SSH 隧道本地套接字之后的情况，并且不适用于提供的流。
- `execute()` 对请求的语句超时，以及实例指标或检查器查询上的行数上限，在发送命令前返回 `NotSupported`。
- 编辑器行数上限只约束以表格显示的回复（由标量值组成的 array、set 或 push 回复）。嵌套数组和 map 回复以文本显示，不受约束；完整回复仍会先从服务器读取，然后才截断。

- 不支持 SQL；查询必须以 Redis 命令的形式书写。

- 实例指标每次调用只返回一个数据点（`INFO` 的当前快照），而非历史时序。累计计数器（例如 `redis.total_commands_processed`）单调递增 —— 应将其理解为两次采样之间的增量，而不是绝对速率。

- `CLIENT LIST` 检查器会把每一行中的 `addr`、`laddr` 与 `name` 字段脱敏，以免把客户端 IP 地址与用户自定义名称暴露给界面。

- 不支持查询取消（未设置 `QUERY_CANCELLATION`）；长时间运行的命令无法从界面中止。
- 不支持 upsert（`supports_upsert: false`）、不支持 `RETURNING`，也不支持批量更新（`supports_bulk_update: false`）。
- DDL 能力全部禁用（没有表、视图、索引、schema）—— 这是键值存储，不是关系型数据库。
- 事务在能力层面被声明为支持（`supports_transactions: true`），但不支持隔离级别、保存点、嵌套事务与可延迟（deferrable）事务。
- 只读请求（`ReadOnlyEnforcement::Required`，用于 MCP 读取类脚本和编辑器自动刷新）由 DBFlux 强制，而不是由服务器强制。发送命令之前，驱动程序通过 `COMMAND INFO` 向服务器查询其标志；除非服务器将其标记为 `readonly`（或命令为 `PING`、`ECHO`、`TIME`、`INFO`）且没有报告其他标志（如 `write`、`admin`、`blocking`、`pubsub` 或 `may_replicate`），否则拒绝该命令；驱动程序不认识的标志同样会导致拒绝。事务、`SELECT`、订阅、`MONITOR`、所有脚本命令（`EVAL`、`EVALSHA`、`FCALL` 及其只读形式 `EVAL_RO`、`EVALSHA_RO`、`FCALL_RO`）、`PFCOUNT`（在 Redis 6.0 及更早版本上会重写缓存值）、模块命令以及服务器无法描述的命令都会被拒绝，计数为负的 `SRANDMEMBER`、`HRANDFIELD` 和 `ZRANDMEMBER` 也会被拒绝。只读模式保护的是数据，而不是可用性：`KEYS *` 或大型 `SMEMBERS`、`HGETALL` 等开销较大的读取仍会运行，并且 DBFlux 不设置 Redis 读取超时，因此慢命令会一直占用连接，直到服务器响应。带子命令的命令（如 `CONFIG`、`CLIENT` 或 `OBJECT`）按子命令自己的条目判断，只有 Redis 7 及更高版本提供该条目，因此在更旧的服务器上会被拒绝。Redis Cluster 连接以及无法响应 `COMMAND INFO` 的服务器会以 `NotSupported` 拒绝只读请求。对于兼容服务器（Valkey、KeyDB、DragonflyDB），仅依据它们报告的标志。没有写权限的 Redis ACL 用户才是真正的边界。
- 未暴露 Pub/Sub（未设置 `PUBSUB` 能力）。
- 启用 URI 模式时无法使用 SSH 隧道；隧道路径只为手动连接模式接入。不支持把 SSH 隧道与 Cluster/Sentinel 的额外种子节点组合使用：隧道只转发主主机/端口，因此额外节点无法通过它访问。
- 可以列出、检查流消费组并从中认领条目，但不能通过键值 API 创建、删除或重置消费组；请在控制台或编辑器中使用 `XGROUP` 命令。
- 类型过滤需要 Redis 6.0 或更高版本（`SCAN ... TYPE`）。对流翻到第一页之后需要 Redis 6.2 或更高版本（排他范围边界）；消费组需要 Redis 5.0 或更高版本。
- 键大小来自 `MEMORY USAGE`，部分托管服务商会禁用该命令；此时大小列保持为空，过期时间列仍会填充。
- 批量删除在删除任何内容之前，会对数据库执行一次完整的 `SCAN` 来统计匹配项，这会把整个键空间读取一遍。
- Sentinel 与 Cluster 的额外种子节点始终通过明文 `redis://` 访问；不支持为这些额外节点配置按节点的 TLS。本轮迭代中，解析出的 Sentinel 主节点连接本身也是明文（无 TLS）。
- Sentinel 的身份认证只作用于解析出的主节点连接（使用配置的用户名/密码）；访问 Sentinel 节点本身时不带认证。
- 经由提供的流时只提供 standalone 拓扑（Cluster 与 Sentinel 需要的不止流所通向的那一个主机和端口），并且拒绝信任任何证书的 TLS（`ssl_mode = on`、`#insecure`）：请使用 `ssl_mode = verify`。URI 配置的根 CA 与客户端证书取自配置中的证书路径。流路径由以下测试覆盖：使用 TLS 之上的假 RESP 服务器的单元测试（服务器名称、错误证书、`AUTH`、管道、无监听），以及一个 `#[ignore]` 的实时测试，它通过 HTTP CONNECT 代理连接以 TLS 启动的官方 Redis 镜像（`tests/provided_stream_live.rs`）。
