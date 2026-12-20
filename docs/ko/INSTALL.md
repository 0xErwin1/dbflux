# DBFlux 설치

## Linux

### 타르볼 (권장)

```bash
# /usr/local에 설치 (sudo 필요)
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/install.sh | sudo bash

# ~/.local에 설치 (sudo 불필요)
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/install.sh | bash -s -- --prefix ~/.local
```

타르볼 바이너리는 시작할 때 몇 가지 시스템 라이브러리를 불러옵니다: `libxcb`, `libxkbcommon`,
`libxkbcommon-x11`, `libdbus-1`. 대부분의 데스크톱에는 이미 설치되어 있지만 최소 설치 환경에는
없을 수 있습니다. 설치 스크립트는 설치된 바이너리를 검사하고, 빠진 라이브러리를 설치하는 명령을
출력합니다. 예를 들어 Ubuntu나 Debian에서는 다음과 같습니다:

```bash
sudo apt install libxcb1 libxkbcommon0 libxkbcommon-x11-0 libdbus-1-3
```

`.deb`와 `.rpm` 패키지는 이 라이브러리들을 의존성으로 선언하므로 패키지 관리자가 함께 설치합니다.

### AppImage (포터블)

```bash
# 릴리스에서 내려받기 (ARM의 경우 x86_64를 aarch64로 바꾸세요)
wget https://github.com/0xErwin1/dbflux/releases/latest/download/dbflux-x86_64.AppImage
chmod +x dbflux-x86_64.AppImage
./dbflux-x86_64.AppImage
```

### Arch Linux

AUR에서 이용할 수 있습니다:

```bash
# AUR 헬퍼 사용
paru -S dbflux
# 또는
yay -S dbflux
```

### Debian / Ubuntu

[Releases](https://github.com/0xErwin1/dbflux/releases)에서 `.deb` 패키지를 내려받습니다:

```bash
# ARM의 경우 amd64를 arm64로 바꾸세요
wget https://github.com/0xErwin1/dbflux/releases/latest/download/dbflux-linux-amd64.deb
sudo apt install ./dbflux-linux-amd64.deb
```

### Fedora / RHEL / CentOS

[Releases](https://github.com/0xErwin1/dbflux/releases)에서 `.rpm` 패키지를 내려받습니다:

```bash
# ARM의 경우 amd64를 arm64로 바꾸세요
sudo dnf install https://github.com/0xErwin1/dbflux/releases/latest/download/dbflux-linux-amd64.rpm
```

### Nix

flakes 사용 (기본 패키지는 Linux x86_64 / aarch64용 **사전 빌드된 바이너리**이며, 컴파일이 필요하지 않습니다):

```bash
# 직접 실행 (사전 빌드)
nix run github:0xErwin1/dbflux

# 프로필에 설치 (사전 빌드)
nix profile install github:0xErwin1/dbflux

# 개발 셸
nix develop github:0xErwin1/dbflux
```

사전 빌드된 바이너리 대신 소스에서 빌드하려면:

```bash
nix run    github:0xErwin1/dbflux#dbflux-source
nix build  github:0xErwin1/dbflux#dbflux-source
```

나이틀리 빌드는 `main`을 추적하며 안정 버전과 나란히 설치됩니다 (별개의 app id, 아이콘, `dbflux-nightly.db` 데이터베이스를 사용합니다). `nightly` ref에서 이용하세요:

```bash
nix run github:0xErwin1/dbflux/nightly#dbflux-nightly
nix profile install github:0xErwin1/dbflux/nightly#dbflux-nightly
```

채널 모델에 대해서는 [docs/RELEASE.md](RELEASE.md)를 참고하세요.

overlay를 통한 NixOS / nix-darwin:

```nix
{
  inputs.dbflux.url = "github:0xErwin1/dbflux";

  outputs = { nixpkgs, dbflux, ... }: {
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      modules = [
        ({ pkgs, ... }: {
          nixpkgs.overlays = [ dbflux.overlays.default ];
          environment.systemPackages = [
            pkgs.dbflux         # 사전 빌드된 바이너리, 로컬 컴파일 없음
            # pkgs.dbflux-source  # 대안: 소스에서 빌드
          ];
        })
      ];
    };
  };
}
```

overlay는 시스템의 nixpkgs로 모든 패키지를 빌드하므로, 사전 빌드된 바이너리가 그래픽 드라이버와 같은 glibc를 사용합니다. flake 자체의 출력은 대신 DBFlux의 `flake.lock`에 고정된 nixpkgs를 사용합니다. 시스템의 glibc가 그보다 새로우면 그래픽 드라이버가 로드되지 않아 DBFlux가 시작 시 종료될 수 있습니다. 이 경우:

- flake에서 `dbflux.packages.<system>.*`를 사용한다면 overlay로 바꾸거나 `inputs.dbflux.inputs.nixpkgs.follows = "nixpkgs";`를 추가하세요.
- `nix run` 또는 `nix profile install`을 사용한다면 `--override-input nixpkgs nixpkgs`를 추가하세요. flake 레지스트리가 해석한 `nixpkgs`로 DBFlux를 빌드합니다. flake로 빌드된 NixOS 시스템에서는 시스템 레지스트리가 이를 시스템 자체의 nixpkgs로 연결하지만, 우선순위가 더 높은 사용자 레지스트리 항목이 다른 곳으로 연결할 수도 있습니다.

### Homebrew

DBFlux tap은 미리 빌드된 바이너리를 설치하고 `dbflux`를 Homebrew의 `bin`에 연결합니다:

```bash
brew install --cask 0xErwin1/dbflux/dbflux
```

업그레이드:

```bash
brew update && brew upgrade --cask dbflux
```

## macOS

macOS용 DBFlux는 Apple 개발자 인증서로 서명되어 있지 않습니다. 처음 열 때 "인증되지 않은 개발자"에 대한 경고가 표시됩니다.

### Homebrew

가장 쉬운 방법은 DBFlux tap입니다. `DBFlux.app`을 `/Applications`에 설치합니다:

```bash
brew install --cask 0xErwin1/dbflux/dbflux
```

업그레이드:

```bash
brew update && brew upgrade --cask dbflux
```

DBFlux는 공증(notarization)을 받지 않았으므로, cask가 설치 후 `com.apple.quarantine` 속성을 제거하여 Gatekeeper가 첫 실행을 막지 않습니다. 앱을 직접 승인하려면 아래 설명대로 DMG를 수동으로 설치하세요.

### 설치

1. [Releases](https://github.com/0xErwin1/dbflux/releases)에서 아키텍처에 맞는 DMG를 내려받습니다:
   - **Intel Mac**: `dbflux-macos-amd64.dmg`
   - **Apple Silicon (M1/M2/M3/M4)**: `dbflux-macos-arm64.dmg`
2. DMG를 열고 DBFlux를 Applications 폴더로 드래그합니다
3. "인증되지 않은 개발자" 경고가 표시되면:
   - **시스템 설정 → 개인정보 보호 및 보안**(System Settings → Privacy & Security)으로 이동합니다
   - 보안 경고 옆의 **Open Anyway**를 클릭합니다
   - 애플리케이션을 열 것인지 확인합니다

### 터미널에서 Gatekeeper 우회

```bash
# 격리 속성 제거 (GUI 확인 없이 열 수 있도록 허용)
xattr -cr /Applications/DBFlux.app

# 이제 정상적으로 열 수 있습니다
open /Applications/DBFlux.app
```

### 요구 사항

- macOS 11.0 (Big Sur) 이상

## Windows

### 설치 프로그램

1. [Releases](https://github.com/0xErwin1/dbflux/releases)에서 `dbflux-windows-amd64-setup.exe`를 내려받습니다
2. 설치 프로그램을 실행하고 마법사를 따릅니다

### 포터블

1. [Releases](https://github.com/0xErwin1/dbflux/releases)에서 `dbflux-windows-amd64.zip`을 내려받습니다
2. 원하는 폴더에 압축을 풉니다
3. `dbflux.exe`를 실행합니다

> **참고**: 실행 파일은 Windows 코드 서명 인증서로 서명되어 있지 않습니다. Windows SmartScreen에서 경고가 표시될 수 있습니다. "More info" → "Run anyway"를 클릭하여 계속 진행합니다.

### 요구 사항

- Windows 10 이상
- x86_64 (ARM64는 아직 지원되지 않음)

## 소스에서 빌드

```bash
# 설치 스크립트를 통한 방법 (Linux)
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/install.sh | bash -s -- --build

# 또는 수동으로
git clone https://github.com/0xErwin1/dbflux.git
cd dbflux

# 권장: 전체 기본 기능 세트로 빌드
cargo build --release --features sqlite,postgres,mysql,mssql,mongodb,redis,dynamodb,cloudwatch,influxdb,clickhouse,trino,presto,lua,aws,mcp

# 최소 빌드 (관계형 드라이버만 포함, AI/MCP 및 Lua 없음)
cargo build --release --no-default-features --features sqlite,postgres,mysql

./target/release/dbflux
```

## 제거 (Linux)

```bash
# install.sh로 설치한 경우
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/uninstall.sh | sudo bash

# ~/.local에 설치한 경우
curl -fsSL https://raw.githubusercontent.com/0xErwin1/dbflux/main/scripts/uninstall.sh | bash -s -- --prefix ~/.local

# 사용자 설정과 데이터도 함께 제거
./scripts/uninstall.sh --remove-config
```

## 다음 단계

- [시작하기](GETTING_STARTED.md) — 첫 실행, 연결 만들기, 첫 쿼리 실행
- [연결 — 고급 설정](CONNECTIONS.md) — SSH 터널, 프록시, AWS SSO 및 값 소스
