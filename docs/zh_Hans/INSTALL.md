# 安装 DBFlux

## Linux

### Tarball（推荐）

```bash
# 安装到 /usr/local（需要 sudo）
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/install.sh | sudo bash

# 安装到 ~/.local（无需 sudo）
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/install.sh | bash -s -- --prefix ~/.local
```

Tarball 中的二进制文件在启动时会加载几个系统库：`libxcb`、`libxkbcommon`、
`libxkbcommon-x11` 和 `libdbus-1`。大多数桌面环境已经自带这些库，最小化安装的系统则可能没有。
安装脚本会检查已安装的二进制文件，并打印安装缺失库的命令，例如在 Ubuntu 或 Debian 上：

```bash
sudo apt install libxcb1 libxkbcommon0 libxkbcommon-x11-0 libdbus-1-3
```

`.deb` 和 `.rpm` 软件包将这些库声明为依赖，包管理器会自动安装它们。

### AppImage（便携版）

```bash
# 从 Releases 页面下载（ARM 架构请将 x86_64 替换为 aarch64）
wget https://github.com/0xErwin1/dbflux/releases/latest/download/dbflux-x86_64.AppImage
chmod +x dbflux-x86_64.AppImage
./dbflux-x86_64.AppImage
```

### Arch Linux

可从 AUR 获取：

```bash
# 使用 AUR 助手
paru -S dbflux
# 或
yay -S dbflux
```

### Debian / Ubuntu

从 [Releases 页面](https://github.com/0xErwin1/dbflux/releases) 下载 `.deb` 安装包：

```bash
# ARM 架构请将 amd64 替换为 arm64
wget https://github.com/0xErwin1/dbflux/releases/latest/download/dbflux-linux-amd64.deb
sudo apt install ./dbflux-linux-amd64.deb
```

### Fedora / RHEL / CentOS

从 [Releases 页面](https://github.com/0xErwin1/dbflux/releases) 下载 `.rpm` 安装包：

```bash
# ARM 架构请将 amd64 替换为 arm64
sudo dnf install https://github.com/0xErwin1/dbflux/releases/latest/download/dbflux-linux-amd64.rpm
```

### Nix

使用 flakes（默认包为 Linux x86_64 / aarch64 的**预构建二进制文件**，无需编译）：

```bash
# 直接运行（预构建）
nix run github:0xErwin1/dbflux

# 安装到 profile（预构建）
nix profile install github:0xErwin1/dbflux

# 开发 shell
nix develop github:0xErwin1/dbflux
```

从源码构建，而不使用预构建二进制文件：

```bash
nix run    github:0xErwin1/dbflux#dbflux-source
nix build  github:0xErwin1/dbflux#dbflux-source
```

Nightly 构建跟踪 `main` 分支，与稳定版并列安装（应用 id、图标以及 `dbflux-nightly.db` 数据库均相互独立）。可通过 `nightly` ref 使用：

```bash
nix run github:0xErwin1/dbflux/nightly#dbflux-nightly
nix profile install github:0xErwin1/dbflux/nightly#dbflux-nightly
```

有关渠道模型的说明，参见[docs/RELEASE.md](RELEASE.md)。

通过 overlay 在 NixOS / nix-darwin 中使用：

```nix
{
  inputs.dbflux.url = "github:0xErwin1/dbflux";

  outputs = { nixpkgs, dbflux, ... }: {
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      modules = [
        ({ pkgs, ... }: {
          nixpkgs.overlays = [ dbflux.overlays.default ];
          environment.systemPackages = [
            pkgs.dbflux         # 预构建二进制文件，无需本地编译
            # pkgs.dbflux-source  # 另一种选择：从源码构建
          ];
        })
      ];
    };
  };
}
```

overlay 使用你系统的 nixpkgs 构建所有软件包，因此预构建二进制文件与你的显卡驱动使用同一个 glibc。flake 自身的输出则使用 DBFlux 的 `flake.lock` 中固定的 nixpkgs。如果你系统的 glibc 比它更新，显卡驱动将无法加载，DBFlux 可能在启动时退出。这种情况下：

- 如果你的 flake 使用 `dbflux.packages.<system>.*`，请改用 overlay，或在其中添加 `inputs.dbflux.inputs.nixpkgs.follows = "nixpkgs";`。
- 使用 `nix run` 或 `nix profile install` 时，添加 `--override-input nixpkgs nixpkgs`。这样会使用你的 flake 注册表解析出的 `nixpkgs` 构建 DBFlux。在由 flake 构建的 NixOS 系统上，系统注册表会将其指向系统自身的 nixpkgs，除非你的用户注册表（优先级更高）中有条目将其指向别处。

### Homebrew

DBFlux tap 会安装预构建二进制文件，并将 `dbflux` 链接到 Homebrew 的 `bin` 中：

```bash
brew install --cask 0xErwin1/dbflux/dbflux
```

升级：

```bash
brew update && brew upgrade --cask dbflux
```

## macOS

DBFlux 的 macOS 版本未使用 Apple 开发者证书签名。首次打开时，会看到关于“身份不明的开发者”的警告。

### Homebrew

最简单的方式是使用 DBFlux tap，它会将 `DBFlux.app` 安装到 `/Applications`：

```bash
brew install --cask 0xErwin1/dbflux/dbflux
```

升级：

```bash
brew update && brew upgrade --cask dbflux
```

DBFlux 未经过公证（notarization），因此 cask 会在安装后移除 `com.apple.quarantine` 属性，Gatekeeper 不会阻止首次启动。如果你更愿意自己批准该应用，请按下文所述手动安装 DMG。

### 安装

1. 从 [Releases 页面](https://github.com/0xErwin1/dbflux/releases) 下载适用于你的架构的 DMG：
   - **Intel Mac**：`dbflux-macos-amd64.dmg`
   - **Apple Silicon（M1/M2/M3/M4）**：`dbflux-macos-arm64.dmg`
2. 打开 DMG，将 DBFlux 拖入“应用程序”文件夹
3. 当看到“身份不明的开发者”警告时：
   - 前往 **系统设置 → 隐私与安全性**
   - 在安全警告旁点击**仍要打开**
   - 确认要打开该应用程序

### 从终端绕过 Gatekeeper

```bash
# 移除隔离属性（无需 GUI 确认即可打开）
xattr -cr /Applications/DBFlux.app

# 现在可以正常打开
open /Applications/DBFlux.app
```

### 系统要求

- macOS 11.0（Big Sur）或更高版本

## Windows

### 安装程序

1. 从 [Releases 页面](https://github.com/0xErwin1/dbflux/releases) 下载 `dbflux-windows-amd64-setup.exe`
2. 运行安装程序并按向导完成安装

### 便携版

1. 从 [Releases 页面](https://github.com/0xErwin1/dbflux/releases) 下载 `dbflux-windows-amd64.zip`
2. 解压到任意文件夹
3. 运行 `dbflux.exe`

> **注意**：该可执行文件未使用 Windows 代码签名证书签名，Windows SmartScreen 可能会显示警告。点击“详细信息” → “仍要运行”即可继续。

### 系统要求

- Windows 10 或更高版本
- x86_64（暂不支持 ARM64）

## 从源码构建

```bash
# 通过安装脚本（Linux）
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/install.sh | bash -s -- --build

# 或手动构建
git clone https://github.com/0xErwin1/dbflux.git
cd dbflux

# 推荐：使用完整的默认特性集构建
cargo build --release --features sqlite,postgres,mysql,mssql,mongodb,redis,dynamodb,cloudwatch,influxdb,clickhouse,trino,presto,lua,aws,mcp

# 最小构建（仅关系型驱动，无 AI/MCP，无 Lua）
cargo build --release --no-default-features --features sqlite,postgres,mysql

./target/release/dbflux
```

## 卸载（Linux）

```bash
# 如果通过 install.sh 安装
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/uninstall.sh | sudo bash

# 从 ~/.local 卸载
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/uninstall.sh | bash -s -- --prefix ~/.local

# 同时移除用户配置和数据
./scripts/uninstall.sh --remove-config
```

## 后续步骤

- [快速开始](GETTING_STARTED.md) — 首次启动、创建连接并执行第一个查询
- [连接 — 高级设置](CONNECTIONS.md) — SSH 隧道、代理、AWS SSO 和值来源
