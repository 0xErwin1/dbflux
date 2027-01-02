# 连接到数据库 —— 高级设置

本文档涵盖连接管理器（Connection Manager）中除「主机、端口、用户、密码」这一基础配置之外的所有功能，包括：通过 SSH 隧道、代理或 AWS SSM 连接数据库；借助由提供程序驱动的认证配置文件（Auth Profile，如 AWS SSO）完成认证；以及从密钥管理器（Secret Manager）或参数存储（Parameter Store）中获取各项配置值，而无需手动输入。

首次上手流程（创建连接、浏览 Schema、执行查询）请参阅[快速开始](GETTING_STARTED.md)。本文档先介绍如何打开连接管理器和选择驱动，然后讲解连接管理器的**访问**标签页和取值来源选择器。

---

## 打开连接管理器

打开连接管理器以创建或编辑连接：

- 按 `Ctrl+Shift+N`（macOS 上为 `Cmd+Shift+N`）。
- 在侧边栏按 `c`。
- 或使用命令面板（`Ctrl+Shift+P`，macOS 上为 `Cmd+Shift+P`）执行 **打开连接管理器**。

## 选择驱动

连接管理器会显示一个驱动选择器。可用驱动取决于二进制构建时启用的 feature；标准构建包含 SQLite、PostgreSQL、MySQL/MariaDB、Microsoft SQL Server、Amazon Redshift、ClickHouse、Trino、Presto、TursoDB、DuckDB、MongoDB、DynamoDB、Redis、InfluxDB、CloudWatch Logs、Amazon S3 和 AWS Secrets。选择器按类别对驱动分组：关系型、文档、键值、时间序列和日志、对象存储、密钥存储。外部注册的 RPC 驱动在配置后也会出现在这里（参见 `docs/RPC_SERVICES_CONFIG.md`）。

使用 `/` 筛选驱动列表，`j`/`k`（或方向键）移动，`Enter` 确认选择。

每个驱动都有自己的连接表单。表单是动态的：只显示该驱动真正需要的字段。以文件为基础的驱动（如 SQLite）使用文件路径表单。大多数关系型驱动也接受单个连接字符串，参见[表单模式与直接填写 URI](#表单模式与直接填写-uri)。

主选项卡末尾的 **安全** 部分包含 **只读** 开关。开启后，DBFlux 会阻止在该连接上通过数据网格、可视化查询构建器和模式对比进行的更改，拒绝查询编辑器中会更改数据或模式的语句，并拒绝高于 `read` 类别的 MCP 调用（参见[只读连接](MCP_AI_INTEGRATION.md#只读连接)）。读取语句仍会执行。在应用中，开启该设置会立即作用于已打开的连接，关闭则在重新连接后生效。MCP 会在下一次调用时采用任一方向的更改。编辑器根据文本对语句分类，因此在 `SELECT` 中调用有副作用的函数（如 PostgreSQL 的 `setval`）仍会执行：数据库中的只读凭据仍是更强的边界。

主选项卡还有一个 **环境** 选择器（开发、预发布、生产、**无** 或自定义环境）和一个默认为 **使用环境规则** 的 **安全规则** 行。环境的规则决定 DBFlux 在执行会更改数据的语句之前做什么，连接规则只能让它更严格。参见[环境与安全规则](ENVIRONMENTS.md)。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/connections/driver-picker-dark.webp">
  <img src="../images/connections/driver-picker-light.webp" alt="连接管理器的驱动选择器，驱动按关系型、文档、键值、时序与对象存储分组">
</picture>

---

## 访问标签页：DBFlux 如何连接数据库

每个连接**只能**使用一种访问方式，通过**访问方式**（Access Method）下拉框指定。切换访问方式会清空其他方式的配置——一个连接要么是直连，要么是 SSH，要么是代理，要么是 SSM，不会是它们的组合。

| 访问方式 | 作用 |
| --- | --- |
| **直连** | 直接连接基础选项中配置的主机和端口。仍可按字段解析取值来源（参见[取值来源](#取值来源密钥管理器参数存储与认证会话)）。 |
| **SSH 隧道** | 先通过 SSH 主机建立本地端口转发，再经由该隧道连接。 |
| **代理** | 通过 SOCKS5 或 HTTP/HTTPS 代理转发连接。 |
| **SSM 端口转发** | 使用 AWS Systems Manager 将端口转发到目标实例，再经由该隧道连接。需要 `aws` 构建 feature。 |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/connections/access-tab-dark.webp">
  <img src="../images/connections/access-tab-light.webp" alt="PostgreSQL 连接的访问标签页，访问方式列表已展开，显示 Direct、SSH Tunnel、Proxy 与 SSM Port Forwarding">
</picture>

### 点击连接后会发生什么

在驱动程序打开任何 Socket 之前，DBFlux 会先执行一条固定的连接前流水线：

1. **认证** —— 校验或刷新所选认证配置文件的会话（AWS SSO 的浏览器登录就发生在这一步）。
2. **解析取值** —— 解析每个字段的取值来源（密钥管理器、参数存储、环境变量、认证会话字段），并将解析结果填入配置。
3. **建立访问通道** —— 建立 SSH 隧道、代理连接或 SSM 会话（直连时此步不执行任何操作）。
4. **连接驱动并获取 Schema** —— 驱动程序建立连接，DBFlux 加载浅层 Schema。

连接 **Hook**（如果你绑定了任何 Hook）会围绕这条流水线，在**连接前**（PreConnect）、**连接后**（PostConnect）、**断开前**（PreDisconnect）和**断开后**（PostDisconnect）阶段执行。参见[设置与 Hooks](SETTINGS.md#connection-hooks)。

---

## 连接失败时

如果连接尝试失败，错误会以提示消息显示，并且该连接行会保留一个红色错误图标。将指针悬停在图标上即可查看错误。在该行的上下文菜单中选择 **重试**，或在该行上按 `Enter`，即可重新连接。当新的尝试开始、连接成功或你编辑该连接时，该标记会被清除。

要了解哪个步骤失败以及原因，请在该行的上下文菜单（**诊断…**）或错误提示消息中运行 **诊断**。参见[连接诊断](CONNECTION_DIAGNOSTICS.md)。

## 在查询执行时断开连接

断开一个仍有查询在执行的连接时会先询问：**取消查询** 会停止查询并保持连接，**继续等待** 两者都不动，**仍然断开** 会取消查询并断开连接。`Enter` 选择 **取消查询**，`Escape` 选择 **继续等待**。任何连接上有查询在执行时关闭 DBFlux 窗口，会列出这些连接并提出同样的问题，其中 **仍然断开** 换成 **仍然退出**。

---

## TLS 模式与服务器验证

仅加密连接并不能证明应答的是哪台服务器。各模式的行为如下：

| 驱动 | 加密并验证证书和主机名 | 验证证书，不验证主机名 | 不验证服务器，也不保证加密 | 不加密 |
|---|---|---|---|---|
| PostgreSQL、Redshift | `verify-full` | `verify-ca` | `allow`、`prefer`、`require` | `disable` |
| MySQL、MariaDB | `verify-identity` | `verify-ca` | `preferred`、`required` | `disabled` |
| SQL Server | `required (validate cert)` | — | `off`、`on (accept self-signed)` | — |
| MongoDB、Redis | `verify` | — | `on` | `off` |

当无法协商 TLS 时，`allow`、`prefer` 和 `preferred` 会退回到明文。SQL Server 的 `off` 仅加密登录过程，除非服务器强制加密。连接管理器中的新连接从 `prefer`（PostgreSQL、Redshift）、`preferred`（MySQL、MariaDB）、`on`（SQL Server）或 `off`（MongoDB、Redis）开始。已保存、导入和使用 URI 的连接保留原有模式。不提供加密的 SQL Server 会以 "Server does not allow the requested encryption level" 拒绝 `on`，此时请选择 `off`。

当主机不是本机且所选模式未同时验证两者时，连接管理器会在 **SSL 模式** 下方给出提示，并指出能够验证的模式。它不会替你更改模式。在连接 URI 模式下、主机的取值来源不是 Literal 时，或经由 SSH 隧道、代理或 SSM 时，不会显示该提示，因为表单无法得知驱动实际会验证什么。

## SSH 隧道

SSH 隧道有两种用法：

- **引用已保存的隧道** —— 选择你在**设置 > SSH 隧道**中集中管理的隧道配置。当你需要在多个连接中复用同一个堡垒主机时，推荐这种方式。
- **内联配置** —— 直接在访问标签页上填写 SSH 字段。之后可以点击**保存为隧道**，将其提升为可复用的配置。

### SSH 字段

| 字段 | 说明 |
| --- | --- |
| **主机** / **端口** | SSH 服务器地址。端口通常为 `22`。 |
| **用户名** | SSH 登录用户。 |
| **认证方式** | **私钥**或**密码**。 |
| **私钥路径**（私钥方式） | 私钥文件的路径。**留空则使用 SSH agent 或默认密钥**（`~/.ssh/id_rsa` 等）。 |
| **密钥口令**（私钥方式） | 可选；勾选**保存**后存入操作系统密钥环。 |
| **密码**（密码方式） | 勾选**保存**后存入操作系统密钥环。 |

没有单独的「SSH agent」选项——选择**私钥**并将私钥路径留空，就是基于 agent 的认证方式。

**测试 SSH 连接**可在不保存连接的情况下验证隧道是否可用。

### 引用 SSH 配置中的主机

**SSH 配置主机**下拉框会列出 `~/.ssh/config` 中定义的每个 `Host`，并显示各自解析出的用户名、主机名和端口。选择后保存的是别名而不是解析结果，因此之后修改 SSH 配置会在下一次连接时生效，无需改动该配置。选中别名期间，**主机**、**端口**和**用户名**字段不再显示任何内容并被禁用——别名就是目标；密钥路径留空时会采用该主机指定的 `IdentityFile`，若未指定则回退到 SSH agent 或默认密钥。`Include`、`Match` 以及 `IdentityFile` 中的 `%h`、`%r`、`%d` 标记都按 OpenSSH 的方式解析。

配置中使用 `ProxyJump` 的主机会按顺序解析并通过每一跳堡垒机建立连接（包括多跳链与 `ProxyJump none`），依次校验每一跳的主机密钥与凭据。配置中需要 `ProxyCommand` 的主机会被列出并标记：DBFlux 无法连接它，连接会带着该原因失败，而不会直接连接目标主机。主机密钥仍按 DBFlux 数据目录中的自有存储校验，而不是你的 `~/.ssh/known_hosts`，因此即使你多年来一直从终端访问某台主机，首次连接时仍会要求确认其密钥。

### 已记录的主机密钥

隧道只会连接 DBFlux 已固定其密钥的主机。**Settings → SSH 隧道 → 已记录的主机密钥**
按主机、再按端口列出此桌面信任的所有密钥，总数显示在标题中（`· 1,284`）。

- **搜索** — 列表上方的输入框保留 `host:port` 或 SHA256 指纹包含所输入内容的密钥，
  不区分大小写；输入 `bastion.example.com:22` 会按原样匹配该主机和端口。筛选期间，
  标题显示为 `· 3 / 1,284`。按 **Esc** 或 **清除筛选** 可清空。
- **长列表** — 列表有自己的滚动区域，会随窗口增高，并且只绘制可见的行，因此数千个
  密钥与寥寥几个一样流畅。
- **键盘** — **↑ ↓** 移动，**PgUp PgDn** 翻页跳转，**Enter** 移除光标所在的密钥，
  在搜索框中按 **↓** 进入列表。
- **来自密钥变更警告** — 在 Connection Manager 的密钥变更横幅上点击 **Open Settings**，
  会打开已按该主机和端口筛选的此列表。移除其密钥后筛选会自动清除，重新显示完整
  列表，你可以再次测试隧道以比较新的指纹。

移除密钥后，下次连接会拒绝该主机，直到你再次信任它。

### SSH 密钥保存在哪里

口令和密码只保存在**操作系统密钥环**中，绝不会写入数据库。只有在密钥环可用时才会显示**保存**复选框；如果密钥环不可用，密钥不会被保存，你需要在每次会话中重新输入。参见[数据与隐私 → 密钥](PRIVACY.md#密钥与操作系统密钥环)。

---

## 代理

代理在**设置 > 代理**中统一管理；访问标签页只是**选择**一个已保存的代理并展示其详情。如果你还没有配置任何代理，标签页会给出跳转到设置的链接。

| 字段 | 说明 |
| --- | --- |
| **类型** | `SOCKS5`、`HTTP` 或 `HTTPS`。默认端口：SOCKS5 为 `1080`，HTTP/HTTPS 为 `8080`。 |
| **地址** / **端口** | 代理服务器的地址。 |
| **认证** | `None`，或带用户名的 `Basic`（密码保存在密钥环中）。 |
| **不使用代理** | 以逗号分隔、需要绕过代理的主机或匹配模式。支持 `*`（全部）、精确主机名，以及后缀匹配（前导点可省略），不区分大小写。**不支持 CIDR 网段。** |
| **CA 证书** | 仅适用于 `HTTPS`，可选。当代理证书由您的组织签发时，填写 PEM 文件（`.pem` 或 `.crt`，包含一个或多个证书）的路径。这些证书仅在连接该代理时添加到系统证书中；证书校验永远不会关闭。无法读取或不含证书的文件会阻止保存；如果文件之后损坏，连接将失败。导出的包只包含路径，不包含文件。 |
| **已启用** | 代理配置被禁用时，连接会回退为**直连**（并给出警告），而不是直接失败。 |

> **注意：** 代理被禁用，或远程主机命中**不使用代理**规则，都会导致 DBFlux 静默地直接连接。如果你本以为流量会经过代理却没有，请优先检查这两项。

---

## 认证配置文件（AWS SSO 与共享凭据）

认证配置文件保存由提供程序驱动的认证信息，由 DBFlux 在连接时解析。它们在**设置 > 认证配置文件**中创建，并按连接分别选择。当前构建中内置的提供程序**仅限 AWS**：

| 提供程序 | 适用场景 |
| --- | --- |
| **AWS SSO** | 通过 IAM Identity Center（SSO）登录，解析出账户和角色。 |
| **AWS SSO Session** | 可复用的 SSO 会话（起始 URL + 区域 + 作用域），供 AWS SSO 配置文件继承。 |
| **AWS Shared Credentials** | 写入 `~/.aws/credentials` 的具名配置文件（访问密钥 / 密钥 / 可选会话令牌）。 |

外部注册的 RPC 认证提供程序还可以在此添加更多条目，参见 [RPC 服务](RPC_SERVICES_CONFIG.md)。

> DBFlux 会从你的 `~/.aws/config` 实时同步 AWS 配置文件，这些条目显示为**只读**：你可以在这里选择，但不能编辑；如需修改，请直接编辑 AWS 配置文件。

### 使用 IAM 连接 Amazon RDS 上的 PostgreSQL

在支持 PostgreSQL 和 AWS 的构建中，选择 **Main → Authentication → AWS RDS IAM**。输入真实的 RDS 端点、数据库端口、数据库名称和已启用 IAM 认证的数据库用户名，密码留空。在 **Access** 中选择用于签名的 AWS SSO 或共享凭据配置文件。直连且未选择配置文件时，AWS SDK 使用默认凭据链。

对于私有端点，请在 **Access** 中选择 **AWS SSM**，将远程端口设为数据库端口。SSM 访问配置文件负责建立隧道，默认也用于签署令牌。如果单独选择数据库认证配置文件或在 URI 中设置 `awsProfile`，则使用指定的配置文件签名。DBFlux 连接本地转发端口，使用真实的 RDS 端点签名并验证 TLS 主机名。IAM 始终要求验证 TLS。如需指定 RDS CA 证书包，请选择 **verify-full** 并填写根证书路径。SDK 会为每个新连接生成令牌。建立 SSM 隧道仍需 AWS CLI 和 Session Manager 插件。

也可以使用以下 URI。选择 DBFlux 认证配置文件时请省略 `awsProfile`。可选参数 `awsRegion` 指定数据库所在的区域。未指定时，DBFlux 依次从标准 RDS 主机名、所选认证配置文件的区域设置和 AWS SDK 区域链确定签名区域。

```text
postgresql://reader@instance.example.us-east-1.rds.amazonaws.com:5432/app?dbfluxAuth=rds-iam&awsRegion=us-east-1&sslrootcert=/path/to/rds-ca-bundle.pem
```

### 通过 AWS IAM 连接 MongoDB Atlas

在支持 MongoDB 和 AWS 的构建中，选择 **Connection URI** 和 **Direct** 访问方式。在 **Access** 中选择 AWS SSO 或共享凭据配置文件，留空则使用 AWS SDK 的默认凭据链。用户名和密码均留空。驱动程序在每次身份验证时获取当前凭据。

```text
mongodb+srv://cluster.example.com/app?authMechanism=MONGODB-AWS&authSource=%24external&readPreference=secondaryPreferred
```

SRV 连接默认使用经过验证的 TLS。使用 `mongodb://` 种子列表时，请加上 `tls=true`。保持 URI 模式以保留认证机制和读取偏好。MongoDB IAM 不支持 SSH、代理或 SSM 访问。

### 创建 AWS SSO 配置文件

表单由提供程序驱动。创建 AWS SSO 配置文件需要填写：

| 字段 | 说明 |
| --- | --- |
| **配置文件名称** | 例如 `dev`。 |
| **SSO 会话** | 可选，引用一个 **AWS SSO Session** 配置文件。设置后，起始 URL 和区域将从该会话继承，对应的内联字段会置灰。 |
| **SSO 起始 URL** | 你的 Identity Center 门户 URL（使用会话时可跳过）。 |
| **区域** | 例如 `us-east-1`。 |
| **Endpoint URL** | 可选，例如 LocalStack 使用 `http://localhost:4566`。通过 `~/.aws/config` 中的 `[services]` 节，仅作用于 Secrets Manager 和 SSM。AWS 共享凭据配置文件也有同一字段。 |
| **账户** | **登录后才**会填充的下拉框，列出当前 SSO 会话可访问的账户。 |
| **角色** | 选定账户后才会填充的下拉框。 |

**账户**和**角色**下拉框是动态的：它们依赖一个有效的 SSO 会话，并会随依赖项变化而刷新。如果下拉框为空，请先登录（见下文）。

**SSO 向导**（AWS SSO Wizard）以分步引导的方式提供相同的流程：填写名称、起始 URL 和区域后，它会帮你登录，并列出可选的账户和角色。

### SSO 登录流程

当连接（或账户/角色下拉框）需要 SSO 会话时，DBFlux 会弹出登录对话框：

- **自动打开浏览器**访问验证 URL。
- 如果浏览器无法打开，对话框会显示该 URL 并提供**复制 URL** 操作，方便你手动打开。
- 在浏览器中完成认证后，DBFlux 会自动继续后续流程。
- **SSO 登录 5 分钟后超时。**

### 按连接选择认证配置文件

- **直连模式** —— 认证配置文件*可选*。可用于登录 MongoDB Atlas、签署 RDS IAM 令牌或解析 AWS 云密钥管理 / AWS 参数存储 / 认证会话字段取值来源（见下一节）。
- **SSM 模式** —— 认证配置文件**必填**。
- 如果任何字段使用了由认证提供程序支持的 AWS 云密钥管理 / AWS 参数存储取值来源，则**必须**指定匹配的认证配置文件，否则连接会在建立之前被拒绝。

每个配置文件行都有**管理**、**登录**和**刷新**按钮。**登录**按钮仅在所选配置文件确实需要登录时可用。

---

## SSM 端口转发（托管访问）

「托管」访问是指由提供程序为你打通到目标主机的通路。当前随附的实现是 **AWS SSM 端口转发**（需要 `aws` feature）。

| 字段 | 说明 |
| --- | --- |
| **实例 ID** | 目标 EC2 实例。支持取值来源选择器。 |
| **区域** | 留空时默认为 `us-east-1`。 |
| **远程端口** | 实例上需要转发到的端口。 |
| **认证配置文件** | **必填** —— 用于启动 SSM 会话的 AWS 配置文件。 |

**本地**隧道端口由 DBFlux 和操作系统自动分配，只有远程端口可以配置。

SSM 需要 `PATH` 中有 AWS CLI 和 Session Manager 插件。在 macOS 和 Linux 上，如果 DBFlux 不是从终端启动（而是从 Finder、程序坞或桌面启动项启动），它会在启动时读取登录 shell 的 `PATH`，因此能找到通过 Homebrew 安装或在 shell 配置中添加的工具。如果 shell 启动超过五秒，DBFlux 会保留启动时的 `PATH` 并记录一条警告。

---

## 取值来源：密钥管理器、参数存储与认证会话

任何单个连接字段（主机、密码等）都可以从外部来源取值，而不必直接填写固定值。点击字段旁边的取值来源选择器，然后选择：

| 来源 | 作用 |
| --- | --- |
| **字符**（Literal） | 直接输入的值（默认）。 |
| **环境变量**（Environment Variable） | 按名称从环境变量读取。 |
| **Dotenv 文件**（Dotenv File） | 从你拥有的 `.env` 文件中读取一个键，写作 `路径#键`。 |
| **密钥文件**（Secret File） | 读取你拥有的整个文件，或 JSON 文件中的一个键，写作 `路径` 或 `路径#JSON键`。 |
| **AWS 云密钥管理**（Secret Manager） | 从密钥提供程序（AWS Secrets Manager）获取。 |
| **AWS 参数存储**（Parameter Store） | 从参数提供程序（AWS SSM Parameter Store）获取。 |
| **认证会话字段**（Auth Session Field） | 从已解析的认证配置文件会话或凭据中提取指定字段。 |

补充说明：

- AWS 云密钥管理 / AWS 参数存储来源可以指向 JSON 密钥中的某个 **JSON 键**，因此一份 JSON 文档就能为多个字段供值。
- 从 Secret Manager 和 Parameter Store 引用解析的值会缓存 **5 分钟**，避免每次重连都重新获取。环境变量、dotenv 文件和密钥文件的值在每次使用时读取。
- 由认证提供程序支持的 AWS 云密钥管理 / AWS 参数存储来源**要求连接上配置了认证配置文件**（连接前强制校验）。
- 要访问 LocalStack 或 VPC 终端节点，请在 AWS 认证配置文件中设置 **Endpoint URL**。AWS SDK 也会读取 `AWS_ENDPOINT_URL_SECRETS_MANAGER` 和 `AWS_ENDPOINT_URL_SSM`。

> **注意：**DBFlux 将终端节点写入配置文件引用的 `[services]` 节，因此只作用于 Secrets Manager 和 SSM，包括使用该配置文件运行的 AWS CLI `secretsmanager`、`ssm` 命令以及 SSM 端口转发。DynamoDB、S3 和 CloudWatch 保持默认终端节点。与其他配置文件共享的 `[services]` 节不会被修改，DBFlux 会为此配置文件创建单独的副本。

### 环境变量与 dotenv 文件

这两种来源在 DBFlux 每次连接时读取，因此轮换后的值无需重启 DBFlux 即可在下一次连接中生效。DBFlux 只保存引用（变量名，或文件路径和键），从不保存值，两种来源都不会缓存。

| 字段输入 | 来源 | 读取 |
| --- | --- | --- |
| `DB_PASSWORD` | 环境变量 | 启动 DBFlux 时环境中的 `DB_PASSWORD` |
| `~/.config/dbflux/prod.env#DB_PASSWORD` | Dotenv 文件 | 该文件中的 `DB_PASSWORD` |

dotenv 文件必须满足以下规则，否则连接会失败，错误信息会指出文件和键，但绝不会显示值：

- 路径为绝对路径或以 `~/` 开头。
- 是不超过 64 KiB、1024 个条目的 UTF-8 普通文件（指向普通文件的符号链接会被跟随）。
- 在 Linux 和 macOS 上，只有文件所有者可以读写（`chmod 600`），且所有者必须是运行 DBFlux 的用户。
- 每一行是空行、`#` 注释，或 `KEY=value`（可带 `export` 前缀）。值可以不加引号（末尾的 ` # 注释` 会被去掉）、使用单引号（按原样读取）或使用双引号（解析 `\n`、`\t`、`\"`、`\\` 和 `\$`）。值只占一行，`${VAR}` 不会展开。同一个键出现两次时，以最后一次定义为准。

| 问题 | 错误 |
| --- | --- |
| 变量未设置 | `Environment variable 'DB_PASSWORD' not set` |
| 变量为空字符串 | `Environment variable 'DB_PASSWORD' is empty` |
| 文件不存在 | `Dotenv file '~/prod.env' does not exist` |
| 文件不可读 | `Dotenv file '~/prod.env' cannot be read: permission denied` |
| 其他用户可访问该文件 | `Dotenv file '~/prod.env' can be read or changed by other users (mode 644); restrict it with chmod 600` |
| 文件属于其他用户 | `Dotenv file '~/prod.env' is owned by another user; DBFlux only reads files owned by the user it runs as` |
| 某一行不是条目 | `Dotenv file '~/prod.env' has a malformed entry on line 4` |
| 文件中没有该键 | `Key 'DB_PASSWORD' is not defined in dotenv file '~/prod.env'` |
| 键的值为空 | `Key 'DB_PASSWORD' in dotenv file '~/prod.env' is empty` |

读取失败会中止连接。DBFlux 绝不会为该字段改用密钥环中保存的密码。

> **注意：**桌面启动器使用会话环境而不是 shell 环境启动 DBFlux。仅在 `~/.zshrc` 或 `~/.bashrc` 中导出的变量，对从应用菜单启动的 DBFlux 不可见；请改用 dotenv 文件，或在会话环境中设置该变量。

### 密钥文件

密钥文件来源读取由其他工具写入的文件，例如由 sops-nix 或 systemd 凭据提供的密钥。DBFlux 每次连接时都会读取文件，因此通过原子重命名或替换符号链接轮换的文件，无需重启 DBFlux 即可在下一次连接中生效。在已打开的连接上切换数据库时，只有密码字段会从其文件重新读取；其他由文件提供的字段保留连接时解析的值。DBFlux 只保存引用，从不保存文件内容：

```json
{"source": "file", "path": "~/.config/dbflux/db.json", "json_key": "password"}
```

| 字段输入 | 值 |
| --- | --- |
| `/run/secrets/db_password` | 整个文件，去掉末尾恰好一个换行符（`\n` 或 `\r\n`） |
| `~/.config/dbflux/db.json#password` | JSON 对象的顶层 `password` 字段，必须是字符串、数字或布尔值 |

输入在最后一个 `#` 处拆分，键部分可省略。

密钥文件必须满足以下规则，否则连接会失败，错误信息会指出文件和键，但绝不会显示文件内容：

- 路径为绝对路径或以 `~/` 开头。
- 是不超过 64 KiB 的 UTF-8 普通文件（指向普通文件的符号链接会被跟随；目录和 FIFO 会被拒绝）。
- 在 Linux 和 macOS 上，只有文件所有者可以读写。组或其他用户的任何读写位都会被拒绝；`0400` 和 `0600` 模式可以使用。
- 在 Linux 和 macOS 上，文件必须属于运行 DBFlux 的用户。属于其他用户（包括 root）的文件即使模式允许读取也会被拒绝。

| 问题 | 错误 |
| --- | --- |
| 文件不存在 | `Secret file '/run/secrets/db_password' does not exist` |
| 文件不可读 | `Secret file '/run/secrets/db_password' cannot be read: permission denied` |
| 目录、FIFO 或其他非普通文件 | `Secret file '/run/secrets/db_password' is not a regular file` |
| 文件过大 | `Secret file '/run/secrets/db_password' is larger than 64 KiB` |
| 内容不是 UTF-8 | `Secret file '/run/secrets/db_password' is not valid UTF-8` |
| 其他用户可访问该文件 | `Secret file '/run/secrets/db_password' can be read or changed by other users (mode 440); restrict it with chmod 600` |
| 文件属于其他用户 | `Secret file '/run/secrets/db_password' is owned by another user; DBFlux only reads files owned by the user it runs as` |
| 文件为空 | `Secret file '/run/secrets/db_password' is empty` |
| 指定了键但内容不是有效的 JSON 或不是对象 | `Secret file '~/.config/dbflux/db.json' is not a valid JSON object, so key 'password' cannot be read` |
| `#` 后的键为空 | `JSON key in secret file '~/.config/dbflux/db.json' is empty` |
| 对象中没有该键 | `Key 'password' is not defined in secret file '~/.config/dbflux/db.json'` |
| 键的值是对象、数组或 null | `Key 'password' in secret file '~/.config/dbflux/db.json' is not a string, number or boolean` |
| 键的值为空字符串 | `Key 'password' in secret file '~/.config/dbflux/db.json' is empty` |

文件不存在、被锁定或拒绝访问时，连接会中止并显示错误。DBFlux 绝不会为该字段改用密钥环中保存的密码。

#### 来自 sops-nix、secretspec 和 systemd 凭据的文件

DBFlux 只读取文件。这些工具拥有并解密这些文件；DBFlux 从不运行它们。

| 工具 | 需要设置的内容 |
| --- | --- |
| sops-nix（NixOS 模块） | 密钥出现在 `/run/secrets/<name>`。默认情况下密钥属于 root，因此请将密钥的 `owner` 设为你的用户。保留默认的 `mode = "0400"`：`0440` 等组可读模式会被拒绝。 |
| sops-nix（Home Manager 模块） | 密钥位于 `$XDG_RUNTIME_DIR/secrets.d`，并通过 `~/.config/sops-nix/secrets/` 中的符号链接提供；将字段指向该符号链接。 |
| secretspec | 将解析出的密钥写入你拥有、模式为 `0600` 的文件，并将字段指向该文件。 |
| systemd 凭据 | 见下文。 |

`LoadCredential=`、`LoadCredentialEncrypted=` 和 `SetCredential=` 只向该单元的进程提供 `$CREDENTIALS_DIRECTORY` 下的文件。该目录为服务私有：在该单元之外启动的桌面版 DBFlux 无法读取它，也不应假定拥有访问权限。只有在该单元内启动的 DBFlux（例如带 `LoadCredential=` 的 `systemd-run --user` 临时服务）才能使用 `$CREDENTIALS_DIRECTORY/<name>`。DBFlux 不会展开路径中的环境变量，因此请填写展开后的绝对路径。

---

## 导入连接捆绑包

连接管理器中的 **Import connections** 会读取连接捆绑包文件。捆绑包可以包含钩子和值引用，
两者在你连接时都会在本机生效，因此导入预览会在保存任何内容之前列出它们：

- **钩子**按连接列出其阶段，以及所运行的命令和参数（或脚本、Lua 源码）。来自捆绑包的钩子
  无论捆绑包如何声明，导入时一律**处于禁用状态**。若钩子的脚本或 Lua 代码位于文件中，
  预览只显示文件路径而不显示文件内容：启用钩子之前请先打开并阅读该文件。在你阅读并于该连接的 Hooks 标签页中启用之前，
  不会运行任何内容。
- 读取捆绑包之外内容的**值引用**（`env`、`file`、`dotenv`、`secret`、`parameter` 和
  `auth`）按连接列出其填充的字段以及读取的内容：变量、文件路径、dotenv 键，或提供者与定位符。
  获得允许的连接会在连接时于本机读取每个引用，填充密码的引用所读取的内容会发送到该连接使用的主机；
  若捆绑包固定了主机，预览会显示该主机。
- **连接时执行的字段**（例如 DuckDB 的 Init SQL 和 DuckLake 目录）会连同内容一起列出，内容过长时会截短。
  哪些字段属于此类由驱动声明。
- **会访问本机或本机凭据的值**会连同访问方式一起列出，由各驱动声明：不是普通本地文件的 DuckDB 数据库路径
  （`ducklake:`、`md:`、`https://`、`s3://`、网络共享）、位于网络共享上的 SQLite 路径、PostgreSQL 的 RDS IAM
  （复选框，或 URI 中的 `dbfluxAuth=rds-iam`）、MongoDB 的 `MONGODB-AWS`、`MONGODB-OIDC` 和 `GSSAPI` 登录，
  以及 DynamoDB、CloudWatch Logs、S3 和 AWS Secrets Manager 驱动的自定义端点。证书、密钥和本地数据库文件的路径不会列出。
- 捆绑包自行绑定的**认证配置文件**会被列出：在连接字段、访问设置或引用中指定的本地配置文件，
  以及捆绑包自带的配置文件。后者可能指向本机已有的凭据，因此会连同提供者和设置一起显示。
  捆绑包的认证配置文件无论如何都会导入，在被使用之前不会执行任何操作。你在导入对话框中亲自选择的配置文件无需再次授权。

每个列表下方有一个复选框，用于允许该连接使用这些内容，默认不勾选。未获允许的连接仍会导入，但不含其中任何内容，
导入结果会列出变化：留空的字段、改用驱动默认值的字段（例如端口），以及 DBFlux 无法读取的引用。
请在连接前于连接管理器中填写所需内容。其他字段中的字面量值不受影响；但如果缺少被去掉的内容时驱动拒绝这些值，
它们也会留空并一并列出。

驱动未安装的连接不会导入。

仅对你信任的人提供的捆绑包授权，并在继续之前阅读预览。

---

## 表单模式与直接填写 URI

大多数关系型驱动程序都支持两种填写方式：逐项填写各个字段，或直接填写一个连接字符串。基础选项上的 **Use URI** 开关用于在两者之间切换。

- URI 模式适用于 **PostgreSQL、MySQL/MariaDB、SQL Server、MongoDB 和 Redis**；SQLite、DynamoDB、CloudWatch 和 InfluxDB 则使用各自基于字段的表单。
- **开启** URI 模式时，以单个 URI 字段为准，其他字段会被忽略；**关闭**时则使用各个字段。
- URI 中内嵌的密码会被提取出来单独保存（保存时存入密钥环），不会留在 URI 文本里。
- 使用 SSH、代理或 SSM 隧道时，DBFlux 通常将连接字段改写为本地转发地址。通过 SSM 使用 RDS IAM 时，DBFlux 保留 URI 或字段中的原始端点，用于签名和 TLS 验证，仅在建立套接字连接时使用本地端口。

---

## 快速参考：常见易错点

- **每个连接只能使用一种访问方式。** 切换方式会清空其他方式的配置。
- **密钥保存在操作系统密钥环中**，不会写入 DBFlux 数据库。密钥环不可用时，「保存」复选框会消失，密钥也不会被保留。
- **未保存的密码会在连接时询问。** 如果连接的密码既没有保存在密钥环中，也不来自值来源，DBFlux 会在连接前询问密码，并在断开连接之前将其用于该连接打开的每个数据库。服务器不需要密码时可以留空。勾选「在 DBFlux 关闭前记住」会将其保存在内存中（绝不写入密钥环），之后的连接不会再次询问；点击「取消」则连接保持关闭。
- **代理被禁用或命中不使用代理规则时，会静默直连。**
- **`No Proxy`（不使用代理）不支持 CIDR** —— 请填写主机或后缀，而不是 IP 网段。
- **SSM 和由认证提供程序支持的取值来源都需要认证配置文件。**
- **内置的认证提供程序仅限 AWS**（SSO、SSO Session、Shared Credentials），其他提供程序来自外部 RPC 服务。
- **SSO 登录会自动打开浏览器，并在 5 分钟后超时。**

## 相关文档

- [快速开始](GETTING_STARTED.md) —— 基础的连接、查询与结果查看流程。
- [设置与 Hooks](SETTINGS.md) —— 管理 SSH、代理、认证配置文件与 Hook。
- [环境与安全规则](ENVIRONMENTS.md) —— 环境、标签，以及控制更改的规则。
- [数据与隐私](PRIVACY.md#本机上的数据) —— 凭据和数据的保存位置。
- [连接诊断](CONNECTION_DIAGNOSTICS.md) —— 逐步说明连接失败原因的报告。
- [RPC 服务](RPC_SERVICES_CONFIG.md) —— 外部驱动程序与认证提供程序。
