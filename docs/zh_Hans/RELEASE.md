# 发布流程

DBFlux 采用**基于主干的开发模式，配合短生命周期的发布分支**。一条长期存在的分支（`main`）作为集成目标；每个次版本在稳定化阶段会从 `main` 切出一条 `release/vX.Y` 分支，并在 EOL 之后废弃。

本文档是供人工查阅的参考。自动化的 `dbflux-release` 技能（`skills/dbflux-release/SKILL.md`）遵循相同规则。

> 制品发布后，**Sync release channels** 会为 Nix 和网站元数据创建 PR，并仅为稳定版更新 AUR。请按正常流程合并 PR，不要手动推送下文切分或晋升示例中的网站修改。手动打包步骤仅用于恢复。如需重试而不重新构建，请从 `main` 运行 `sync-release-channels.yml`，指定 `tag` 和 `channel`（`metadata`、`aur` 或 `all`）。配置 `CHANNEL_PR_TOKEN`（内容、PR 和工作流写入权限；nightly 工作流也用它推送 `nightly` 标签）、`AUR_SSH_PRIVATE_KEY`（专用维护者）及 `AUR_KNOWN_HOSTS` 变量（独立核验的主机密钥）。Homebrew 继续使用单独的任务。

## 渠道

| 渠道（源分支）          | 标签模式              | GitHub Release            |
|-------------------------|-----------------------|---------------------------|
| **nightly**（`main` HEAD） | `nightly`（滚动）     | 预发布，由每日 cron 构建  |
| **rc**（`release/vX.Y`）   | `vX.Y.Z-rc.N`         | 预发布，在推送标签时构建  |
| **stable**（`release/vX.Y`） | `vX.Y.Z`          | 已发布，在推送标签时构建  |

`-dev.N` 渠道已**废弃**。nightly 已取代它。旧的 `-dev.N` 标签仍保留在 GitHub 上，但不会再创建新的。

## 更新日志模型

两个产物，各自只有一个编写来源：

- **本仓库中的 `CHANGELOG.md` 是正式的更新日志，由人工编写。** 它承载每个 release 面向用户的、经过整理的文字说明。
- **GitHub 发布说明正文由 CI 生成**，在所有渠道上用 [git-cliff](https://git-cliff.org) 从约定式提交生成。仓库根目录的 `cliff.toml` 配置生成器，正文绝不手工编辑。

同一个提交同时供给两者：它的约定式 type 决定生成的发布说明使用哪一节，而在 `## [Unreleased]` 下编写的条目决定仓库更新日志的内容。两者不是彼此的副本。发布说明正文简洁（subject、PR 编号、所属小节）；仓库更新日志是完整的文字说明。

### 仓库更新日志（`CHANGELOG.md`）

- 每个用户可见的改动（`feat`、`fix`、`perf`）都在产生该改动的同一个提交中，于 `### Added`、`### Fixed` 或 `### Changed` 之下添加它的 `## [Unreleased]` 条目。PR 模板的清单会要求这一点。
- `[Unreleased]` 收集将随下一个 **minor** 发布的工作。rc 与 nightly 标签是透明的：它们不会关闭该窗口。
- 在升级为稳定版时，标题**只重命名一次**，改为 `## [X.Y.0] - <date>`，在发布分支上，与版本号更新在同一个提交中（见下文“升级为稳定版”）。当已发布的章节被带回 `main` 时，`main` 会打开一个全新的 `[Unreleased]`。
- **补丁是例外：** 补丁发布的 `## [X.Y.Z]` 章节在发布分支上用 `git-cliff --prepend` 生成。补丁章节不经人工整理。
- 绝不要运行 `git-cliff -o CHANGELOG.md`。整体重新生成会把所有历史章节折叠为自上一个稳定版标签起的一个区间。前置插入或手工编辑是仅有的安全写入方式。

> **v0.7.0 过渡说明：** 补丁章节自 v0.7.x 起由 git-cliff 生成。`## [0.6.0]` 与 `## [0.6.0-dev.N]` 章节是手工编写、已提交到 `CHANGELOG.md` 的基线内容。绝不能重新生成它们——否则会导致重复或折叠。

### 发布说明正文（GitHub）

- 由 `.github/workflows/release.yml` 根据 git-cliff 的输出组装。`feat`、`fix` 或 `perf` 提交会呈现；`chore`、`ci`、`docs`、`test`、`refactor` 或 `style` 提交会被丢弃。与安全相关的改动使用 `fix(security):` 或 `Security:` 脚注。破坏性改动（`feat!:`、`fix!:`，或 `BREAKING CHANGE:` 脚注）始终呈现。
- 稳定版正文涵盖自上一个**稳定版**标签以来的每个用户可见提交。rc 与 nightly 标签是透明的（`cliff.toml` 中的 `skip_tags`）。
- 允许在 GitHub UI 中编辑已发布的正文，用于添加编辑性简介或更正。它不会改动 `CHANGELOG.md`。
- 稳定版标签的版本若在 `CHANGELOG.md` 中没有对应的 `## [X.Y.Z]` 章节，发布作业会直接失败，而不是发布出来。

## 分支

| 分支          | 生命周期 | 接受的内容                       | 产生的标签                                  |
|---------------|----------|----------------------------------|---------------------------------------------|
| `main`        | 永久     | 每个新提交（功能、修复、重构）   | （无——nightly 滚动）                        |
| `release/vX.Y` | 直至 EOL | 仅拣选的修复（不含新功能）       | `vX.Y.Z-rc.N`、`vX.Y.Z`、`vX.Y.(Z+1)`       |

### 不可违反的规则

- 提交**绝不**在发布分支上直接创建。它总是先合入 `main`，再通过 `git cherry-pick -x <sha>` 拣选到发布分支。在发布分支上唯一会写入的提交，是该发布自身的版本制品更新（它们携带 `CHANGELOG.md` 的标题重命名）以及生成的补丁章节。
- 发布分支**绝不**合并回 `main`。
- 发布分支一旦切出，便不再加入新功能。只允许修复缺陷以及该发布自身的版本制品更新。
- `main` 始终开放开发。每个用户可见的改动都在产生该改动的同一个提交中添加它的 `[Unreleased]` 条目。

## 标签

标签必须使用带注释（annotated）的形式：

```bash
git tag -a vX.Y.Z[-suffix.N] -m "vX.Y.Z[-suffix.N]"
git push origin vX.Y.Z[-suffix.N]
```

发布工作流（`.github/workflows/release.yml`）会自动对标签进行分类：

| 标签模式（允许的源分支）        | GitHub Release 类型   |
|--------------------------------|-----------------------|
| `vX.Y.Z-rc.N`（来自 `release/vX.Y`） | 预发布          |
| `vX.Y.Z`（来自 `release/vX.Y`）     | 稳定版（已发布）|
| 其他情况（兜底）               | 草稿                  |

## 版本规则

工作区版本（`Cargo.toml` 中的 `[workspace.package].version`）是唯一事实来源。所有其他清单文件必须与之保持同步。

**`main` 上：**

清单版本为 `X.(Y+1).0-dev.0`，其中 `X.Y` 是正在 `release/vX.Y` 上稳定化的次版本。该标记在切出 `release/vX.Y` 时设置，并在整个稳定化窗口及之后一直保留在 `main` 上，直到下一次切出。它仅作为开发标记——永远不会发布 `-dev.N` 版本。nightly 工作流会剥离预发布后缀并追加 `-nightly+<short-sha>`，由此派生出 `X.(Y+1).0-nightly+<sha>`。

**`release/vX.Y` 上：**

- 下一个 rc：若最后一个标签是 `vX.Y.Z-rc.N` → `-rc.(N+1)`；若没有 → `-rc.0`。
- 升级为稳定版：去掉 rc 后缀 → `vX.Y.0`。
- 补丁：递增 `Z` → `vX.Y.(Z+1)`。绝不在发布分支上更新次版本号。

## 周期示例：`0.7.0`

1. 新功能合入 `main`，每项功能都在同一个提交中向 `CHANGELOG.md` 添加自己的 `## [Unreleased]` 条目。
2. 准备稳定化时，从 `main` HEAD 切出 `release/v0.7`。
   - 在 `release/v0.7` 上：将每个带版本号的制品更新到 `0.7.0-rc.0`。提交并推送。
   - 在 `main` 上：将每个带版本号的制品更新到 `0.8.0-dev.0`。提交并推送。`main` 现在指向下一个次版本。
   - 在 `main` 上：将 `v0.7` 加入 `web/versions.json`，不标记为 current。站点仍在 `/docs/` 提供 `v0.6`。
   - 在发布分支上打标签 `v0.7.0-rc.0`。git-cliff 会自动将未发布区间渲染为 rc 的发布说明正文。
3. rc 期间发现一个 bug：
   - 在 `main` 上提交修复。
   - 通过 `git cherry-pick -x <sha>` 拣选到 `release/v0.7`。
   - 更新到 `v0.7.0-rc.1` 并打标签。
4. 当状态干净时，将发布分支从 `v0.7.0-rc.N` 更新到 `v0.7.0`，并在同一个提交中将 `CHANGELOG.md` 顶部的标题重命名为 `## [0.7.0] - <date>`。打标签 `v0.7.0`。git-cliff 会将自 `v0.6.0` 起的完整区间渲染为稳定版发布说明正文。
5. `main` 已经处于 `0.8.0-dev.0`——稳定版发布后无需再更新。一个提交关闭已发布的 `[Unreleased]` 章节，并在其上方打开全新的章节；另一个提交将 `web/versions.json` 中的 `"current": true` 从 `v0.6` 移到 `v0.7`。
6. 补丁（`v0.7.1`、`v0.7.2`……）通过从 `main` 拣选提交，来自同一条发布分支，并且每个补丁都会向 `CHANGELOG.md` 前置插入生成的 `## [0.7.N]` 章节。

## 制品身份与签名

不同层面承载"这是谁构建的"这一信号：

| 层 | 覆盖内容 | Secret | 缺失时 |
|----|----------|--------|--------|
| GPG 分离签名（`.asc`）和 `.sha256` | 下载的文件本身 | `GPG_PRIVATE_KEY`、`GPG_PASSPHRASE` | 构建失败。每个 release 都必须签名。 |
| `SHA256SUMS` 的分离式 GPG 签名（`SHA256SUMS.asc`） | 无头服务器二进制文件 `dbflux-server` 和 `dbflux-agent` | `RELEASE_SIGNING_KEY`、`RELEASE_SIGNING_KEY_PASSPHRASE`（专用签名子密钥，不是上面的密钥）以及 `RELEASE_SIGNING_FINGERPRINT` 变量 | 标签发布会失败。nightly 不发布服务器资源并给出警告。见下文“无头服务器签名”。 |
| 构建来源证明（provenance attestation） | 产出该制品的 workflow 运行和 commit | 无（无密钥 OIDC） | 始终开启。 |
| `.app` 上的 macOS 代码签名 | 钥匙串和 Gatekeeper 所看到的应用身份 | `MACOS_CERTIFICATE_P12`、`MACOS_CERTIFICATE_PASSWORD` | bundle 以 ad-hoc 方式签名并给出警告。 |
| Windows Authenticode（稳定版和 RC） | 便携 ZIP 和安装程序中的 `dbflux.exe`，以及安装程序可执行文件 | `SIGNPATH_API_TOKEN` | 稳定版和 RC 的 Windows 构建失败；nightly 不请求 Authenticode 签名。 |

### GPG 签名

release GPG 密钥只由一个作业使用：`build.yml` 中的 `sign`。三个构建作业只负责
编译和打包，永远拿不到 `GPG_PRIVATE_KEY` 或 `GPG_PASSPHRASE`，并上传
`unsigned-<platform>` 制品。`sign` 下载这些文件，缺少或多出任何文件都会拒绝，
然后签名，并以 `<platform>` 上传，即 `release.yml` 和 `nightly.yml` 发布的制品。
它不编译任何东西；在 Linux 上只安装发行版自带的 `rpm` 和 `debsigs`。

`.deb` 和 `.rpm` 包还带有会改写文件的内嵌签名，因此该作业在签名之后才生成它们的
`.sha256` 文件和固定名称副本。上传之前，它仅用公钥验证每个 `.asc` 和内嵌签名；
在官方仓库中，签名者还必须是 `scripts/install.sh` 中固定的密钥。因此更换
release 密钥时也要同步更新该指纹。

### Windows 代码签名

稳定版和 RC 的 Windows 构建使用 [SignPath](https://docs.signpath.io/trusted-build-systems/github)，
组织 ID 为 `963ebe33-9db3-4a84-9eea-f726ca65dd9c`，项目为 `dbflux`，策略为
`release-signing`。将具有提交权限的 token 保存为仓库 Actions secret
`SIGNPATH_API_TOKEN`。默认制品配置必须接受单个 PE 文件
（`<pe-file><authenticode-sign /></pe-file>`）；在 SignPath 门户中配置
SignPath Foundation 要求的产品和版本限制。

在 SignPath Foundation 将生产证书导入 `release-signing` 之前，该 job 的
`SIGNPATH_SIGNING_POLICY` 为 `test-signing`，使用项目的自签名测试证书签名。
Windows 不信任该证书，因此这些构建仍会显示未知发布者警告；验证步骤仅对该策略
和该证书接受不受信任的结果。生产证书生效后，将该变量改为 `release-signing`。

workflow 提交两个请求：先签署 `dbflux.exe`，再签署包含该已签名应用的
安装程序可执行文件。每个请求最多等待一小时，供人工在 SignPath 中批准。
token 缺失、请求被拒绝、超时、签名无效或时间戳缺失都会导致构建失败；
不会发布未签名的稳定版或 RC 替代制品。GPG 签名和 SHA256 校验和覆盖最终已签名
的软件包。发布步骤仅选择平台制品，排除中间上传的未签名文件。

nightly 保留现有 GPG 签名及校验和，不使用 Authenticode 签名，因为它在无人值守时构建，没有人可以批准。
此流程不会对 Inno Setup 卸载程序进行 Authenticode 签名。有效签名可以识别
发布者，但不保证 SmartScreen 不再显示任何信誉警告。发布签名要求使用
官方仓库和 GitHub 托管 runner；不支持 `act`。

### macOS 代码签名

macOS 会把钥匙串授权绑定到发起请求的应用签名上。ad-hoc 签名每次构建都不同，
所以没有稳定身份时，每次更新都会让用户在 DBFlux 能读取已保存的数据库密码之前
重新输入登录密码。用同一个证书签署每个 release，这个提示只会出现一次。

自签名证书对钥匙串来说已经足够。它**不能**满足 Gatekeeper：在项目拥有付费的
Developer ID 证书并完成公证之前，应用首次启动时仍是"未识别"状态；届时同样的
两个 secret 可以直接承载这些内容。

在任何装有 OpenSSL 的机器上创建一次证书：

```bash
scripts/macos-signing-cert.sh ~/secure/dbflux-signing
```

脚本会打印需要设置的两个仓库 secret。把 `.p12` 及其密码妥善保存：以后换发新
证书意味着所有用户都要再授权一次钥匙串。证书有效期十年。

bundle 在 `build.yml` 中于创建 DMG 之前签名。该 job 把证书导入临时钥匙串，
在 runner 上将其信任为代码签名证书，签名，用 `codesign --verify --deep --strict`
校验，然后删除该钥匙串。

### Windows 可执行文件身份

`crates/dbflux/build.rs` 在构建时把渠道图标和一个 `VERSIONINFO` 块嵌入
`dbflux.exe`，因此资源管理器、任务栏和"打开方式"对话框显示 DBFlux 图标，
"属性"显示产品名称和版本。图标提交在 `packaging/icons/` 下（`dbflux.ico`、
`dbflux-nightly.ico`），便携 zip 和安装程序快捷方式使用同一批文件。美术资源
变更时，从 `resources/branding/<channel>/` 重新生成：

```bash
scripts/branding/generate-icons.sh
```

该脚本用 `mark.svg`（完整图标）渲染 48 px 及以上的尺寸，用 `mark-small.svg`
（字形）渲染 32 px 及以下的尺寸。它还会重建旁边的 macOS `.icns` 文件
（`dbflux.icns`、`dbflux-nightly.icns`，额外加入 512 和 1024 尺寸，并以
`AppIcon.icns` 的名字进入 bundle）、`packaging/icons/<size>/apps/` 下的 hicolor
PNG、各渠道目录中的应用内 PNG 与组合标识 `wordmark.svg`，以及
`web/public/brand/` 中的网站副本。缺少 `rsvg-convert`、`icotool`、`png2icns`
或带 `fonttools` 与 `uharfbuzz` 的 Python 时，脚本会在 Nix shell 中重新运行自身。

### AppImage 外部更新信息

stable 和 nightly 的 AppImage 会内嵌外部更新信息，并随构建生成 `.zsync`
sidecar，与最终签名的镜像一同发布。stable 通过 GitHub 的 `latest` release
解析，nightly 通过滚动的 `nightly` tag 解析；每个渠道只通告自己的 tag，
因此更新不会把安装迁移到其他渠道。RC 发布不内嵌更新信息，保持手动更新。
sidecar 与内嵌字符串由 appimagetool（`-u`）在构建时生成，并由 `build.yml`
以 fail-closed 方式验证；更新由 AppImageUpdate 之类的外部工具执行——
DBFlux 自身不会自更新。

### 固定的下载文件名

`.deb` 和 `.rpm` 包的文件名带有版本号（`dbflux_0.8.5_linux_amd64.deb`、
`dbflux-0.8.5-1.x86_64.rpm`），因此 `releases/latest/download/` 链接无法指向它们。
`build.yml` 还会发布逐字节相同、名为 `dbflux-linux-<arch>.deb` 和
`dbflux-linux-<arch>.rpm` 的副本，各自带有 `.asc` 和 `.sha256`，
[安装](INSTALL.md) 链接的正是这些文件名。

发布之前，`release.yml` 和 `nightly.yml` 会对下载的制品运行
`scripts/check_release_links.py`。文档、其翻译或网站安装区块中的
`releases/latest/download/` 链接若指向本次发布不包含的文件，任务会失败，
而不是发布一个 404 链接。

### 无头服务器签名

`.github/workflows/build-server.yml` 由 `release.yml` 和 `nightly.yml` 调用，为 Linux
x86_64 和 aarch64 构建 `dbflux-server` 与 `dbflux-agent`（在各架构原生 runner 上使用
Ubuntu 22.04 容器，`--locked`，release profile，像桌面构建一样写入工作区版本，并检查
glibc 2.35 下限），并在其他发布资源旁发布：

| 资源 | 内容 |
|------|------|
| `dbflux-server-linux-x86_64`、`dbflux-server-linux-aarch64` | 守护进程 |
| `dbflux-agent-linux-x86_64`、`dbflux-agent-linux-aarch64` | 代理转发器 |
| `SHA256SUMS` | 四个二进制文件的 `sha256sum` |
| `SHA256SUMS.asc` | `SHA256SUMS` 的分离式 ASCII armor GPG 签名 |

名称不含版本号，与滚动的 nightly 资源相同。工作流把 `RELEASE_SIGNING_KEY` 仓库密钥中的
签名子密钥导入临时 `GNUPGHOME`，用 `--local-user <RELEASE_SIGNING_FINGERPRINT>!`（恰好是
该子密钥）签名，步骤结束时清除该目录，然后用提交在
`packaging/keys/dbflux-release-signing.asc` 的公钥，通过
`scripts/setup-headless-server.sh --verify-only` 验证结果，因此不会发布无人能验证的签名。
用户用同样的方式检查（[无头服务器](HEADLESS_SERVER.md#install)）。

缺少配置绝不会静默成功。在官方仓库中，标签发布（或手动触发 `release.yml`）在以下情况会
**失败**：`RELEASE_SIGNING_KEY` 未设置、`RELEASE_SIGNING_FINGERPRINT` 不是指纹、导入的密钥
不含该子密钥，或公钥文件未提交。nightly 则会构建并给出警告，但不发布服务器资源，因此缺少
密钥不会让桌面 nightly 停下。Fork 没有这个密钥，只会看到警告。

| 当前签名子密钥 | |
|---|---|
| 指纹 | `4349 5179 6B50 9651 132B  4AE4 B788 C43A 4EE5 2371` |
| 主密钥 | `9128 684B D722 C1DF 5135  8B86 3B61 55AC B5D0 7E49` |
| 公钥 | `packaging/keys/dbflux-release-signing.asc` |
| 密钥服务器 | `keyserver.ubuntu.com`、`keys.openpgp.org`（按指纹查询） |

#### 创建签名子密钥并加载 CI 配置（维护者）

请在自己的机器上操作，不要在 CI 或共享主机上。仓库、工作流和代理都不会生成、读取或保存
私钥。

1. 给你的发布密钥添加一个专用签名子密钥，并设置你会续期的有效期（一年是个不错的起点）：

   ```bash
   gpg --quick-add-key <PRIMARY_FINGERPRINT> ed25519 sign 1y
   gpg --list-keys --with-subkey-fingerprints <PRIMARY_FINGERPRINT>   # 记下新子密钥的指纹
   ```

2. 只导出该子密钥（`!` 精确选中它，主密钥不会被导出），并给导出的副本设置独立口令：

   ```bash
   scratch="$(mktemp -d)"
   gpg --export-secret-subkeys --armor "<SUBKEY_FINGERPRINT>!" > "$scratch/subkey.asc"
   GNUPGHOME="$scratch/home" gpg --import "$scratch/subkey.asc"
   GNUPGHOME="$scratch/home" gpg --pinentry-mode loopback --change-passphrase "<SUBKEY_FINGERPRINT>"
   GNUPGHOME="$scratch/home" gpg --export-secret-subkeys --armor "<SUBKEY_FINGERPRINT>!" > "$scratch/ci-subkey.asc"
   ```

3. 加载两个仓库密钥和一个仓库变量（设置页面，或用 `gh`；账户遵循仓库的 `gh` 约定），然后
   删除临时目录：

   - 密钥 `RELEASE_SIGNING_KEY`：`ci-subkey.asc` 的内容；
   - 密钥 `RELEASE_SIGNING_KEY_PASSPHRASE`：第 2 步的口令；
   - 变量 `RELEASE_SIGNING_FINGERPRINT`：该子密钥的指纹。

4. 导出只含该子密钥的公钥并提交，同时在同一个 pull request 中把指纹填入上表：

   ```bash
   gpg --armor --export "<SUBKEY_FINGERPRINT>!" > packaging/keys/dbflux-release-signing.asc
   gpg --show-keys --fingerprint packaging/keys/dbflux-release-signing.asc
   ```

   还要把指纹发布在下载内容无法篡改的地方（发布说明和网站），让用户能与已提交的文件对照。

在第 4 步合并之前，标签发布会按设计失败，安装脚本也会拒绝已签名的发布，并提示密钥应放在
哪里。

#### 轮换与吊销

- **常规轮换（到期、新子密钥）。** 创建新子密钥（第 1-3 步），提交同时包含**两个**子密钥的
  公钥文件，然后把 `RELEASE_SIGNING_FINGERPRINT` 更新为新指纹。由旧子密钥签名的发布仍可用
  已提交的文件验证。只有在你仍支持的发布都不是由旧子密钥签名时，才从文件中移除它。
- **泄露。** 吊销该子密钥（`gpg --edit-key <PRIMARY_FINGERPRINT>`，然后 `key N` 和
  `revkey`），重新导出带吊销信息的公钥并提交，删除仓库密钥，再创建新子密钥。被吊销的子密钥
  会让 `gpgv` 拒绝其签名，包括旧发布的签名，因此对仍需可安装的发布，用新子密钥重新签署其
  `SHA256SUMS`，并在公告中说明。已安装的服务器保留单元每次启动时检查的摘要文件；请与新的已
  签名 `SHA256SUMS` 对照。
- 用 `--signing-key-fingerprint` 固定了旧指纹的用户必须改为固定新指纹。

## 切出流程：`main` → `release/vX.Y`

1. 确认你在 `main` 上、工作树干净、且与 `origin/main` 同步。
2. 确认 `main` 上的 `.github/workflows/release.yml` 包含 `Classify release` 作业。若缺失，先在 `main` 上修复——否则稳定版标签会被发布为草稿。
3. 创建分支（若你使用裸仓库布局，请使用独立工作树，以便 `main` 保持检出状态）：

   ```bash
   git worktree add ../release-vX.Y -b release/vX.Y main
   # 或在单一检出仓库中：
   git checkout -b release/vX.Y
   ```

4. 在 `release/vX.Y` 上：
   - 将每个带版本号的制品更新到 `X.Y.0-rc.0`（见[需要更新的文件](#需要更新的文件)）。
   - 不要动 `CHANGELOG.md`。该分支保留从 `main` 继承来的 `[Unreleased]` 区块，拣选进来的修复会自带各自的条目。标题在升级为稳定版时才重命名，而不是在这里：rc 不是正式发布的记录。
   - 提交信息：`chore(release): cut release/vX.Y at vX.Y.0-rc.0`。
   - 推送：`git push -u origin release/vX.Y`。
5. 回到 `main` 后：
   - 将每个带版本号的制品更新到 `X.(Y+1).0-dev.0`（`main` 现在指向下一个次版本）。
   - 提交信息：`chore(version): move main to X.(Y+1).0-dev.0 marker`。
   - 推送。
6. 在发布分支上打标签 `vX.Y.0-rc.0` 并推送该标签：`git push origin vX.Y.0-rc.0`。

7. 该标签发布后，元数据 PR 会在网站中登记该次版本。请审核并合并该 PR；RC 不会成为当前发布。

rc 的发布说明正文会根据约定式提交自动生成，因此 rc 完全不需要任何 CHANGELOG 步骤。

## 升级为稳定版：`release/vX.Y` → `vX.Y.0`

当 rc 状态干净时，在 `release/vX.Y` 上执行：

1. 将每个带版本号的制品从 `X.Y.0-rc.N` 更新到 `X.Y.0`。
2. 关闭更新日志章节：将 `CHANGELOG.md` 顶部的 `## [Unreleased]` 标题重命名为 `## [X.Y.0] - <date>`，使用今天的日期。在 `main` 上收集、并随拣选带入的条目已经是本次发布的内容；这里不会向文件生成任何内容。

   ```text
   ## [Unreleased]     ->     ## [X.Y.0] - 2026-07-31
   ```

   > **警告：** 不要前置插入生成的章节，也不要使用 `git-cliff -o CHANGELOG.md`。仓库更新日志是人工整理的；发布说明正文单独生成。

3. 提交信息：`chore(release): promote release/vX.Y to vX.Y.0`。
4. 在发布分支上打标签 `vX.Y.0`，并推送分支与标签。
5. CI 会根据自上一个稳定版标签以来的每个用户可见提交，生成稳定版发布说明正文。
6. 审核将该次版本设为网站当前版本的元数据 PR。

发布工作流会拒绝发布一个在 `CHANGELOG.md` 中没有对应 `## [X.Y.Z]` 章节的稳定版标签，因此第 2 步不可能被无声地跳过。

## 下一开发周期

`main` 会在**切出 `release/vX.Y` 时**更新到 `X.(Y+1).0-dev.0`（见切出流程第 5 步）。稳定版标签发布后无需再更新 `main`。nightly 构建会从 `main` HEAD 自动持续进行，在整个稳定化窗口期间生成 `X.(Y+1).0-nightly+<sha>`。

稳定版标签推送后，`main` 会得到一个提交，以同样的方式关闭已发布的章节（将 `## [Unreleased]` 重命名为 `## [X.Y.0] - <date>`），并在其上方打开全新的 `## [Unreleased]`，让仓库更新日志保留已发布的历史。`7a13aceb` 就是这样一个提交的例子。切出之后落在 `main` 上、但未随本次发布的工作，归属新的 `[Unreleased]`，而不是已发布的章节；这一拆分是该模型唯一一处需要手工完成的地方。

## 网站

站点为每个次版本发布一套文档，列在 `web/versions.json` 中（字段说明见 `web/src/data/versions.ts`）。它不随每次发布更新：只在一个次版本生命周期中的三个时间点变化，并且总是通过 `main` 上的提交完成，因为站点从 `main` 部署（`.github/workflows/web.yml`）。

| 事件 | `web/versions.json` 中的变更 | 提交信息 |
|------|------------------------------|----------|
| 首个 RC（`vX.Y.0-rc.0` 已发布） | 在 `nightly` 之后加入 `{ "id": "vX.Y", "ref": "release/vX.Y" }` | 由 **Sync release channels** 创建的元数据 PR `chore: sync release metadata for vX.Y.0-rc.0` |
| 稳定版（`vX.Y.0` 已发布） | 将 `"current": true` 移到 `vX.Y` | 由 **Sync release channels** 创建的元数据 PR `chore: sync release metadata for vX.Y.0` |
| EOL（删除 `release/vX.Y` 之前） | 将 `vX.Y` 的 `ref` 改为其最后一个标签，例如 `vX.Y.Z` | `chore(web): pin vX.Y site docs to vX.Y.Z` |

- **ref 必须先存在于 origin 上。** `web/scripts/fetch-docs.ts` 从每个条目的 git ref 读取文档，克隆中缺少该 ref 时会从 `origin` 拉取。无法读取的 ref 只会被跳过并给出警告，但随后构建会在渲染该版本页面时失败（`No materialised documentation for version "vX.Y"`）。在其分支推送之前合入的条目，或仍指向已删除分支的条目，都会让 `main` 上的每次站点部署失败。
- **产品版本不在任何地方手写。** 站点从每个 ref 的 `Cargo.toml` 读取它，因此它会跟随发布分支的版本更新（`X.Y.0-rc.N`，然后 `X.Y.0`，然后补丁版本），无需修改站点。
- **新次版本的站点文案要等到稳定版发布。** 描述 `vX.Y` 功能的首页或对比页面文案，不得早于将 `vX.Y` 设为 current 的提交进入 `main`；在此之前站点描述的是 `vX.(Y-1)`。

## 需要更新的文件

每次发布，将以下所有文件更新为完全相同的版本：

- `Cargo.toml` — `[workspace.package].version`。工作区各 crate 通过 `version.workspace = true` 继承该版本。
- `flake.nix`
- `resources/windows/installer.iss`
- 人工审查（不继承）：`examples/custom_driver/Cargo.toml`。

在该标签的 GitHub Release 制品发布之后，还需更新：

- `nix/release-info.nix` — `version` 以及两个预构建 tarball 的 `url` 与 `hash`（见[本仓库的 Nix flake](#本仓库的-nix-flake) 下文）。这是一个按分支的渠道指针。它需要已发布的制品，因此在发布工作流完成后才作为后续提交合入。

`web/versions.json` 不属于每次发布的版本更新；它在次版本的切出、升级为稳定版和 EOL 时变化（见[网站](#网站)）。

AUR 的 `PKGBUILD` 位于**外部 AUR 仓库**，而非本仓库。它仅在稳定版标签时更新。

Homebrew cask 位于外部 tap `0xErwin1/homebrew-dbflux`。对于已发布的稳定版标签，`homebrew-tap` 作业会自动更新它；请确认该作业已成功（见 [Homebrew tap](#homebrew-tap)）。

## nightly 工作机制

`.github/workflows/nightly.yml` 每天 UTC 时间 03:17 运行：

1. 从 `Cargo.toml` 读取工作区版本，剥离已有的预发布后缀，并追加 `-nightly+<short-sha>`（例如当 `main` 携带 `0.8.0-dev.0` 时生成 `0.8.0-nightly+abc1234`）。无需提交 `Cargo.toml`。由于从切出 `release/vX.Y` 的那一刻起，`main` 就跟踪**下一个**次版本，因此 nightly 版本始终明确地领先于正在稳定化的产品线。
2. 以 `channel: nightly` 调用 `build.yml`。
3. 计算每个 Linux tarball 的 SHA256 SRI 哈希，并使用真实哈希与滚动发布 URL 重新生成 `nix/nightly-info.nix`。
4. 将更新后的 `nix/nightly-info.nix` 提交到当前 `main` HEAD 之上。该提交**不会被推送到 `main`**——它将成为 `nightly` 标签唯一指向的目标。
5. 将 `nightly` 标签强制移动到被固定的提交，并使用 `CHANNEL_PR_TOKEN` 推送该标签。构建期间合并了工作流变更时，工作流文件会与 `main` HEAD 不同，而 `GITHUB_TOKEN` 无法推送这样的 ref。仅推送标签就足以让该提交在远程可达；无需推送分支。
6. 发布或更新滚动 `nightly` 的 GitHub 预发布，附带新制品以及由 git-cliff 生成的、涵盖自上一个稳定版起所有提交的正文。该发布的标签指向被固定的提交，因此 `nightly` 引用上的 `nix/nightly-info.nix` 始终与已发布的制品一致。

`nightly` 标签会被强制推送，发布内容在每次运行时被替换。只有官方仓库（`0xErwin1/dbflux`）会执行该定时任务。

**当 `main` 没有推进时跳过。** 定时运行会先将当前 `main` HEAD 与上一个 nightly 所基于的提交（`git rev-parse nightly^`，即被固定提交的第一个父提交）进行比较。若两者相同，则整次运行直接跳过：不重新构建、不移动标签、不会对发布造成无意义变动。这避免了用一个新的、不可复现的哈希重新发布一份完全相同的构建，从而不必要地破坏 Nix 的固定引用。若自上一个 nightly 以来改动的所有路径（`git diff nightly^..HEAD`）都只是文档或站点内容（`web/`、`*.md`、`.github/workflows/web.yml`），也会跳过：标签不会移动，因此下一个 nightly 的变更日志仍会涵盖这些提交。手动触发的 `workflow_dispatch` 运行始终会构建，即使没有新提交。

### Nix nightly 包

该工作流在每次运行时将 `nix/nightly-info.nix` 固定在 `nightly` 引用上。下游用户无需从源码编译即可获取预构建的 nightly 二进制：

```bash
# 直接运行 nightly
nix run github:0xErwin1/dbflux/nightly#dbflux-nightly

# 安装到 profile
nix profile install github:0xErwin1/dbflux/nightly#dbflux-nightly
```

从源码构建的 nightly（无需哈希固定）同样可用：

```bash
nix run github:0xErwin1/dbflux/nightly#dbflux-source
```

**请勿从 `main` 分支获取 `#dbflux-nightly`。** 在 `main` 上，`nix/nightly-info.nix` 包含的是占位哈希，无法拉取。请始终使用上文所示的 `nightly` 引用。

## 拣选规范

发布分支绝不应包含 `main` 中没有的提交，发布专属提交（`chore(release): ...`、`chore(version): ...`）除外。

```bash
# 在 main 上：合入修复。
git checkout main
# …提交、推送…

# 在发布分支上：使用 -x 拣选以记录源 SHA。
git checkout release/vX.Y
git cherry-pick -x <sha>
```

审计：自分支切出以来，`release/vX.Y` 上每个非发布的提交，其信息中都应包含 `(cherry picked from commit ...)`。

```bash
git log --grep='cherry picked from' release/vX.Y
```

## 下游渠道

| 标签类型（GitHub Release）   | AUR       | Nix flake（本仓库）                              | nixpkgs（未来） | Homebrew tap |
|------------------------------|-----------|--------------------------------------------------|-----------------|-------------------------|
| nightly（预发布）            | 跳过      | 自动固定——nightly 引用上的 `#dbflux-nightly`    | 跳过            | 跳过 |
| `-rc.N`（预发布）            | 跳过      | 更新发布分支与 `main` 的 `release-info`          | 跳过            | 跳过 |
| 稳定版 `vX.Y.Z`（已发布）    | 更新并推送 | 更新发布分支与 `main` 的 `release-info`          | 更新并发起 PR   | 自动——`homebrew-tap` 作业 |

### AUR

AUR 的 `pkgver` 不允许包含 `-`（该字符保留给 `pkgrel`）。对于稳定版发布，转换无需改动（`pkgver=X.Y.Z`）。对于假设性的 AUR 预发布：

- `vX.Y.Z-rc.N` → `pkgver=X.Y.Z.rc.N`

### 本仓库的 Nix flake

该 flake 在 Linux（x86_64 与 aarch64）上提供以下包：

| 包                | 提供的内容                                              |
|-------------------|---------------------------------------------------------|
| `dbflux`（默认）  | 有预构建稳定版/rc 时提供预构建二进制，否则提供源码构建  |
| `dbflux-bin`      | 基于 `nix/release-info.nix` 的显式预构建                |
| `dbflux-source`   | 通过 crane 进行的源码构建（全平台）                     |
| `dbflux-nightly`  | 基于 `nix/nightly-info.nix` 的滚动 nightly 预构建（使用 nightly 引用） |

**稳定版 / RC（`nix/release-info.nix`）：** 按分支的渠道指针。`main` 跟踪任意类型中最新发布的标签；每条 `release/vX.Y` 跟踪各自产品线中最新的标签。在某标签的制品发布后，于该标签所推进渠道对应的每条分支上刷新 `release-info.nix`。

```bash
ver=X.Y.Z
for arch in amd64 arm64; do
  hex=$(curl -fsSL "https://github.com/0xErwin1/dbflux/releases/download/v$ver/dbflux-linux-$arch.tar.gz.sha256" | awk '{print $1}')
  nix-hash --to-sri --type sha256 "$hex"
done
```

更新 `nix/release-info.nix` 中的 `version`、两个 `url` 与两个 `hash`。本地验证：

```bash
nix build .#dbflux-bin --no-link --print-out-paths
```

**nightly（`nix/nightly-info.nix`）：** 由 nightly 工作流在 `nightly` 引用上自动更新。请勿手动更新此文件。通过以下方式使用：

```bash
nix run github:0xErwin1/dbflux/nightly#dbflux-nightly
```

### Homebrew tap

`.github/workflows/release.yml` 中的 `homebrew-tap` 作业在发布作业之后运行，且仅针对已发布的稳定版标签（RC、nightly 与草稿从不运行）。它下载该 release 的四个 `.sha256` 文件（两个 macOS DMG 与两个 Linux tarball），用 `scripts/homebrew_cask.py` 生成 `Casks/dbflux.rb`，并推送到 [`0xErwin1/homebrew-dbflux`](https://github.com/0xErwin1/homebrew-dbflux)。

| 情况 | 行为 |
|------|------|
| 缺少 `HOMEBREW_TAP_TOKEN` | 作业给出警告并跳过；tap 保留之前的版本。 |
| 令牌过期或被撤销 | 作业失败。续期令牌、更新 secret，然后重新运行作业或手动更新 cask。 |
| 标签早于 tap 中的版本（旧产品线上的补丁） | cask 保持不变并给出警告。tap 绝不回退。 |

`HOMEBREW_TAP_TOKEN` 是一个 fine-grained 个人访问令牌，权限为 **Contents: read and write**，仅限 `0xErwin1/homebrew-dbflux`。

作业失败后如需手动更新 cask，将该 release 的四个 `.sha256` 文件下载到同一目录，然后运行：

```bash
python3 scripts/homebrew_cask.py --version X.Y.Z \
  --checksums <包含四个 .sha256 文件的目录> \
  --output <tap 检出目录>/Casks/dbflux.rb
```

在 tap 检出目录中提交并推送该变更。

### nixpkgs（未来）

尚未合入上游。一旦合入，只有稳定版标签会向 `NixOS/nixpkgs` 提交 PR。PR 标题规范：`dbflux: A -> B`。

## 反模式（务必避免）

- 在 HEAD 位于 `main` 时打 `vX.Y.Z` 或 `vX.Y.Z-rc.N` 标签。
- 在 HEAD 位于 `main` 时打 rc 标签。
- 将 `release/vX.Y` 合并回 `main`。
- 在 `release/*` 分支上创建新功能（非修复提交）。
- 在 `release/*` 分支内更新次版本或主版本号。
- 在工作树不干净时推送标签。
- 推送 AUR 更新时 `pkgver` 含有连字符。
- 从 `main` HEAD 切出 `release/vX.Y`，但该 HEAD 的 `release.yml` 中不包含 `Classify release` 作业。
- 创建新的 `-dev.N` 标签（该渠道已废弃，请改用 nightly）。
- 在 `web/versions.json` 中将处于 rc 阶段的次版本标记为 `"current": true`，或在 `vX.Y.0` 发布后仍让上一个次版本保持 current。
- 在 ref 尚未推送到 origin 时就向 `web/versions.json` 添加条目，或删除仍被某个条目指向的 `release/vX.Y` 分支。

## 打标签前的本地校验

```bash
cargo check --workspace
python3 scripts/lint.py fmt --check
python3 scripts/lint.py clippy
cargo test --workspace
```

`scripts/lint.py` 只覆盖 `crates/` 下的第一方 crate，从不对 `vendor/` 下的第三方 crate 执行 lint 或重新格式化。

这些快速套件不涵盖驱动实时集成测试：各驱动专属的套件分别基于容器、本地文件或需要凭据的 Redshift 集群，记录在 [tests/driver-live/README.md](../../tests/driver-live/README.md)。在为 rc 或 stable 打标签之前请先运行它们。CI 在发布时不运行任何套件：`release.yml` 在不调用 `tests.yml` 或 `style.yml` 的情况下构建并发布，依赖已在拉取请求上运行过的检查。`main` 不会重新运行全部检查：`tests.yml` 和 `style.yml` 仅在 Rust 工具链或依赖清单变化时于推送到 `main` 时运行，另外每周会对 `main` 定时运行一次。包括 nightly 在内，没有任何发布渠道以测试为门槛（`nightly.yml` 直接调用 `build.yml`）。

## 相关文件

- `.github/workflows/release.yml` — 分类逻辑与制品发布
- `.github/workflows/nightly.yml` — 每日 nightly 构建
- `.github/workflows/build.yml` — 可复用的构建作业（由 release 与 nightly 调用）
- `.github/release-template.md` — 追加到每个发布说明正文中的安装章节
- `cliff.toml` — 用于更新日志生成的 git-cliff 配置
- `web/versions.json` — 站点发布的文档版本，以及哪一个是当前版本
- `skills/dbflux-release/SKILL.md` — 自动化此流程、面向智能体的技能
