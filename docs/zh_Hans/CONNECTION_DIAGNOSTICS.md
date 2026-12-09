# 连接诊断

**Diagnose** 用于解释连接为何失败或性能下降。它依次运行十项检查，在第一项失败处停止，并告诉你哪个步骤出了问题、观察到了什么以及可以尝试什么。所有检查都是只读的。

## 快速路径

1. 在[连接管理器](CONNECTIONS.md#打开连接管理器)中打开该连接。
2. 按下页脚中 **Test connection** 旁边的 **Diagnose**。**Diagnostics** 标签页会打开，各步骤按顺序运行。
3. 阅读顶部横幅：它会指出失败的步骤，或说明所有受支持的检查均已通过。
4. 按下 **Copy as Markdown**，把报告粘贴到工单或聊天中。

## Diagnose 与 Test connection

|  | **Test connection** | **Diagnose** |
|---|---|---|
| 回答的问题 | 连接能打开吗？ | 它在哪里、为什么无法工作？ |
| 结果 | 成功或一条错误消息 | 一份包含十个步骤的报告，每步都有结果、详细信息和建议的修复方法 |
| 还会检查 |  | 权限、元数据访问、安全查询和延迟 |

**Test connection** 保持不变。Diagnose 是单独的操作，两者都可以使用。

## 从哪里打开

- 连接管理器页脚中的 **Diagnose**。
- 连接管理器的 **Diagnostics** 标签页。
- 连接失败的连接在侧边栏菜单中的 **Diagnose…**。
- 报告连接失败的提示消息上的 **Diagnose**。

后两种方式会在 Diagnostics 标签页中打开连接管理器。

## 十个步骤

| # | 步骤 | 检查内容 |
|---|---|---|
| 1 | Configuration | 配置文件的设置有效。 |
| 2 | DNS | 主机名可以解析为地址。 |
| 3 | Tunnel and proxy | 如果你配置了 SSH 隧道或代理，它已就绪。 |
| 4 | Network reachability | DBFlux 可以向该地址和端口建立连接。 |
| 5 | TLS | 连接是否协商了 TLS，以及使用的版本和加密套件。 |
| 6 | Authentication | 服务器接受该用户和凭据。 |
| 7 | Database selection | 所选数据库存在且可以使用。 |
| 8 | Basic permissions | 用户可以写入，还是只读。 |
| 9 | Metadata access | DBFlux 可以列出数据库中的对象。 |
| 10 | Safe query | 一条简单查询得到响应，以及耗时多久。 |

在面板中，这些步骤分为 **Reach the server** 和 **Use the database** 两组。

## 各结果的含义

| 结果 | 含义 | 会使报告失败吗？ |
|---|---|---|
| **Passed** | 检查成功。 | 不会 |
| **Warning** | 检查可以完成，但有值得注意的地方，例如响应缓慢或连接未加密。 | 不会 |
| **Limited** | 检查在低于完整访问的权限下完成。它与严重失败分开显示。 | 不会 |
| **Failed** | 检查未成功。面板会显示详细信息和建议的修复方法。 | 会 |
| **Not supported** | 驱动程序不提供此项检查。 | 不会 |
| **Skipped** | 检查没有运行。 | 不会 |

**Limited**、**Not supported** 和 **Skipped** 永远不会使报告失败。

横幅把运行结果概括为 **Passed**、**Degraded**（已连接，但有需要查看的内容）或 **Failed**。横幅下方的计数显示以各结果结束的步骤数量。

## Diagnose 对数据库做什么

- 检查是只读的，影响很小。Diagnose 不会修改数据，也不会运行开销大的查询。
- 不会运行[连接 Hooks](SETTINGS.md#连接-hooks)。Configuration 步骤只会记录该配置文件有多少个 Hook。
- **Stop** 会提前结束运行，并保留已经完成的步骤。

## Copy as Markdown

**Copy as Markdown** 会把报告以 Markdown 形式放到剪贴板。密码、令牌以及 URI 中的凭据会被替换为 `[REDACTED]`，因此可以放心分享。

## 驱动程序支持

| 驱动程序 | TLS 和权限详情 |
|---|---|
| PostgreSQL | 支持 |
| MySQL 和 MariaDB | 支持。权限永远不会报告为 **Limited**，因为不会解析 grant。 |
| 其他所有驱动程序 | TLS 和权限详情为 **Not supported**。其余步骤仍会运行。 |

## 已知限制

- 对于仅通过 URL 配置的配置文件，例如 ClickHouse、InfluxDB 和 URI 模式，**DNS** 和 **Network reachability** 会被 **Skipped**。这类配置没有可测试的主机和端口。
- 登录失败时，**TLS** 为 **Skipped**，而不是 **Passed**。登录和 TLS 发生在同一次驱动程序调用中，因此 DBFlux 无法得知 TLS 是否正常。
- 某个步骤失败后，其后的所有步骤都会被 **Skipped**。
- DBFlux 只观察它能触及的内容。除这些检查外，它不会排查你的网络，也不会修复凭据。

## 相关文档

- [连接数据库](CONNECTIONS.md) —— 连接管理器、SSH 隧道、代理和认证配置文件。
- [设置与 Hooks](SETTINGS.md) —— 连接 Hooks，Diagnose 不会运行它们。
