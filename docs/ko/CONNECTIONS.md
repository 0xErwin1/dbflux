# 데이터베이스 연결 — 고급 설정

이 가이드는 연결 관리자에서 기본적인 "호스트, 포트, 사용자 이름, 비밀번호" 폼을 넘어서는
모든 내용을 다룹니다: SSH 터널, 프록시, 또는 AWS SSM을 통한 데이터베이스 접근; 공급자 기반
인증 프로필(AWS SSO)을 사용한 인증; 그리고 값을 직접 입력하는 대신 시크릿 관리자나 파라미터
스토어에서 개별 필드 값을 가져오는 방법입니다.

처음 따라 해 보는 흐름(연결 만들기, 스키마 탐색, 쿼리 실행)은 [시작하기](GETTING_STARTED.md)를
참고하세요. 이 문서는 연결 관리자를 열고 드라이버를 고르는 방법부터 시작해 **액세스**
탭과 값 소스 선택기를 다룹니다.

---
## 연결 관리자 열기

연결을 만들거나 편집하려면 연결 관리자를 엽니다:

- `Ctrl+Shift+N`(macOS에서는 `Cmd+Shift+N`)을 누릅니다.
- 사이드바에서 `c`를 누릅니다.
- 또는 명령 팔레트(macOS에서는 `Ctrl+Shift+P` / `Cmd+Shift+P`)를 열고
  **연결 관리자 열기**를 실행합니다.

## 드라이버 선택

연결 관리자에는 드라이버 선택기가 표시됩니다. 사용 가능한 드라이버는 바이너리가
빌드될 때 포함된 기능에 따라 다르며, 표준 빌드에는 SQLite, PostgreSQL,
MySQL/MariaDB, Microsoft SQL Server, Amazon Redshift, ClickHouse, Trino, Presto, TursoDB,
MongoDB, DynamoDB, Redis, InfluxDB, CloudWatch Logs, Amazon S3, AWS Secrets가
포함됩니다. 선택기는 드라이버를 관계형, 문서, 키-값, 시계열 및 로그, 오브젝트
스토리지, 시크릿 저장소 범주로 묶어 보여 줍니다. 구성되어 있으면 외부에서 등록된 RPC 드라이버도 여기에
표시됩니다(`docs/RPC_SERVICES_CONFIG.md` 참조).

`/`로 드라이버 목록을 필터링하고, `j`/`k`(또는 방향 키)로 이동하고, `Enter`로
선택합니다.

각 드라이버는 자체 연결 폼을 제공합니다. 폼은 동적입니다. 해당 드라이버가 실제로
필요로 하는 필드만 표시합니다. SQLite 같은 파일 기반 드라이버는 파일 경로 폼을
사용합니다. 대부분의 관계형 드라이버는 단일 연결 문자열도 받습니다.
[폼 모드 vs. 직접 URI](#폼-모드-vs-직접-uri)를 참고하세요.

메인 탭 끝의 **안전** 섹션에는 **읽기 전용** 토글이 있습니다. 켜면 DBFlux는 해당
연결에서 데이터 그리드, 비주얼 쿼리 빌더, 스키마 비교로 하는 변경을 차단하고, 데이터나
스키마를 바꾸는 쿼리 편집기의 문을 거부하며, `read` 클래스보다 높은 MCP 호출을 거부합니다
([읽기 전용 연결](MCP_AI_INTEGRATION.md#읽기-전용-연결) 참고). 읽기 문은 그대로
실행됩니다. 앱에서는 설정을 켜면 열려 있는 연결에 바로 적용되고, 끄면 다시 연결한 뒤에 적용됩니다. MCP는 어느 쪽 변경이든 다음 호출부터 반영합니다. 편집기는 문을 텍스트로 분류하므로 PostgreSQL `setval`처럼 부수 효과가 있는
함수를 `SELECT`에서 호출하면 그대로 실행됩니다. 더 강한 경계는 여전히 데이터베이스의 읽기
전용 자격 증명입니다.

메인 탭에는 **환경** 선택기(개발, 스테이징, 운영, **없음** 또는 사용자 지정 환경)와,
기본값이 **환경 규칙 사용**인 **안전 규칙** 행도 있습니다. 환경의 규칙은 데이터를
변경하는 문을 실행하기 전에 DBFlux가 무엇을 할지 정하며, 연결 규칙은 이를 더
엄격하게만 만들 수 있습니다. [환경과 안전 규칙](ENVIRONMENTS.md)을 참고하세요.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/connections/driver-picker-dark.webp">
  <img src="../images/connections/driver-picker-light.webp" alt="관계형, 문서, 키-값, 시계열, 오브젝트 스토리지로 드라이버를 묶어 보여 주는 연결 관리자의 드라이버 선택기">
</picture>

---

## 액세스 탭: DBFlux가 데이터베이스에 도달하는 방법

모든 연결은 **Access Method** 드롭다운에서 선택한 정확히 **하나**의 액세스 방식을
사용합니다. 방식을 전환하면 다른 방식의 설정이 지워집니다 — 연결은 Direct, SSH,
Proxy, SSM 중 하나이며, 조합은 불가능합니다.

| 방식 | 하는 일 |
|--------|--------------|
| **Direct** | 메인 탭의 호스트/포트에 직접 연결합니다. 필드별 값 소스를 계속 확인할 수 있습니다(자세한 내용은 [값 소스](#값-소스-secret-manager-parameter-store-auth-session) 참고). |
| **SSH Tunnel** | SSH 호스트를 통해 로컬 포트 포워딩을 열고 그 경유로 연결합니다. |
| **Proxy** | SOCKS5 또는 HTTP/HTTPS 프록시를 통해 연결을 라우팅합니다. |
| **SSM Port Forwarding** | AWS Systems Manager를 사용해 인스턴스로 포트 포워딩한 뒤 터널을 통해 연결합니다. `aws` 빌드 기능이 필요합니다. |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/connections/access-tab-dark.webp">
  <img src="../images/connections/access-tab-light.webp" alt="Direct, SSH Tunnel, Proxy, SSM Port Forwarding이 보이도록 Access Method 목록을 연 PostgreSQL 연결의 액세스 탭">
</picture>

### Connect를 눌렀을 때 일어나는 일

DBFlux는 드라이버가 소켓을 열기 전에 고정된 사전 연결 파이프라인을 실행합니다:

1. **Authenticating** — 선택한 인증 프로필의 세션을 검증하거나 갱신합니다
   (여기서 AWS SSO 브라우저 로그인이 일어날 수 있습니다).
2. **Resolving values** — 모든 필드별 값 소스(secret manager, parameter store,
   환경 변수, 인증 세션 필드)를 확인해 설정에 반영합니다.
3. **Opening access** — SSH 터널, 프록시 또는 SSM 세션을 설정합니다 (Direct의
   경우 없음).
4. **Driver connect + schema fetch** — 드라이버가 연결하고 DBFlux는 얕은
   스키마를 불러옵니다.

연결 **훅**이 바인딩되어 있다면 이 파이프라인 전후로 PreConnect, PostConnect,
PreDisconnect, PostDisconnect 단계에서 실행됩니다. 자세한 내용은
[Settings & Hooks](SETTINGS.md#연결-훅)를 참고하세요.

---

## 연결에 실패한 경우

연결 시도가 실패하면 오류가 토스트로 표시되고, 연결 행에는 빨간색 오류 아이콘이
남습니다. 아이콘에 마우스를 올리면 오류를 볼 수 있습니다. 다시 연결하려면 행의
컨텍스트 메뉴에서 **다시 시도**를 선택하거나 행에서 `Enter`를 누르세요. 이 표시는
새 시도가 시작되거나, 연결에 성공하거나, 연결을 편집하면 사라집니다.

어느 단계가 왜 실패했는지 알아보려면 행의 컨텍스트 메뉴(**진단…**)나 오류 토스트에서 **진단**을 실행하세요. [연결 진단](CONNECTION_DIAGNOSTICS.md)을 참고하세요.

## 쿼리 실행 중 연결 끊기

쿼리가 아직 실행 중인 연결을 끊으려 하면 먼저 묻습니다: **쿼리 취소**는 쿼리를
중지하고 연결은 유지하며, **계속 기다리기**는 둘 다 그대로 두고, **그래도 연결
끊기**는 쿼리를 취소한 뒤 연결을 끊습니다. `Enter`는 **쿼리 취소**를,
`Escape`는 **계속 기다리기**를 선택합니다. 어느 연결에서든 쿼리가 실행 중일 때
DBFlux 창을 닫으면 해당 연결 이름과 함께 같은 질문을 하며, **그래도 연결
끊기** 대신 **그래도 종료**가 표시됩니다.

---

## TLS 모드와 서버 검증

연결을 암호화하는 것만으로는 어느 서버가 응답했는지 증명되지 않습니다. 각 모드의 동작은 다음과 같습니다.

| 드라이버 | 암호화, 인증서와 호스트 이름 확인 | 인증서만 확인, 호스트 이름은 확인 안 함 | 서버를 확인하지 않고 암호화도 보장 안 함 | 암호화 안 함 |
|---|---|---|---|---|
| PostgreSQL, Redshift | `verify-full` | `verify-ca` | `allow`, `prefer`, `require` | `disable` |
| MySQL, MariaDB | `verify-identity` | `verify-ca` | `preferred`, `required` | `disabled` |
| SQL Server | `required (validate cert)` | — | `off`, `on (accept self-signed)` | — |
| MongoDB, Redis | `verify` | — | `on` | `off` |

`allow`, `prefer`, `preferred`는 TLS를 협상할 수 없으면 평문으로 전환합니다. SQL Server의 `off`는 서버가 암호화를 강제하지 않는 한 로그인만 암호화합니다. 연결 관리자의 새 연결은 `prefer`(PostgreSQL, Redshift), `preferred`(MySQL, MariaDB), `on`(SQL Server) 또는 `off`(MongoDB, Redis)로 시작합니다. 저장된 연결, 가져온 연결, URI 연결은 기존 모드를 유지합니다. 암호화를 제공하지 않는 SQL Server는 "Server does not allow the requested encryption level" 오류로 `on`을 거부하므로, 이 경우 `off`를 선택하세요.

호스트가 이 컴퓨터가 아니고 선택한 모드가 둘 다 확인하지 않으면, 연결 관리자가 **SSL 모드** 아래에 이를 알리고 확인하는 모드의 이름을 표시합니다. 모드를 대신 바꾸지는 않습니다. Connection URI 모드, 호스트의 값 소스가 Literal이 아닌 경우, SSH 터널·프록시·SSM을 거치는 경우에는 드라이버가 무엇을 검증할지 양식이 알 수 없으므로 이 안내가 나타나지 않습니다.

## SSH 터널

SSH 터널은 두 가지 방식으로 사용할 수 있습니다:

- **저장된 터널 참조** — **Settings → SSH Tunnels**에서 중앙 관리하는 터널
  프로필을 선택합니다. 여러 연결에서 같은 배스천을 재사용할 때 권장됩니다.
- **인라인** — 액세스 탭에서 SSH 필드를 직접 채웁니다. 나중에 **Save as
  tunnel**을 눌러 재사용 가능한 프로필로 승격할 수 있습니다.

### SSH 필드

| 필드 | 설명 |
|-------|-------|
| **Host** / **Port** | SSH 서버. 포트는 보통 `22`입니다. |
| **Username** | SSH 사용자입니다. |
| **Auth method** | **Private Key** 또는 **Password**. |
| **Key path** (Private Key) | 개인 키 파일 경로. **SSH 에이전트나 기본 키를 사용하려면 비워 두세요** (`~/.ssh/id_rsa` 등). |
| **Key passphrase** (Private Key) | 선택 사항; **Save**를 체크하면 OS 키링에 저장됩니다. |
| **Password** (Password 인증) | **Save**를 체크하면 OS 키링에 저장됩니다. |

별도의 "SSH agent" 옵션은 없습니다 — 에이전트 기반 인증은 **Private Key**를
선택하고 키 경로를 비워 두었을 때 적용되는 방식입니다.

**Test SSH**는 연결을 저장하지 않고 터널을 검증합니다.

### SSH 설정에서 호스트 참조하기

**SSH config host** 드롭다운에는 `~/.ssh/config`가 정의한 모든 `Host`가
사용자, 호스트 이름, 포트와 함께 표시됩니다. 하나를 선택하면 해석된 값이
아니라 별칭이 저장되므로, 나중에 SSH 설정을 수정하면 프로필을 건드리지 않고도
다음 연결에 반영됩니다. 별칭이 선택된 동안 **Host**, **Port**, **Username**
필드는 아무 값도 표시하지 않고 비활성화됩니다. 별칭이 곧 대상이기 때문입니다.
키 경로를 비워 두면 해당 호스트가 지정한 `IdentityFile`을 사용하고, 지정하지
않으면 SSH 에이전트나 기본 키를 사용합니다. `Include`, `Match`, 그리고
`IdentityFile` 안의 `%h`, `%r`, `%d` 토큰은 OpenSSH와 같은 방식으로
해석됩니다.

설정에 `ProxyJump`를 사용하는 호스트는 각 배스천 홉(다중 홉 체인 및
`ProxyJump none` 포함)을 통해 해석되고 연결되며, 각 홉의 호스트 키와 인증
정보를 순서대로 검증합니다. 설정에 `ProxyCommand`가 필요한 호스트는 목록에
표시되며 표시가 붙습니다. DBFlux는 그 호스트에 연결할 수 없으며, 대상으로 직접
연결하는 대신 그 이유와 함께 실패합니다. 호스트 키는 `~/.ssh/known_hosts`가
아니라 DBFlux 데이터 디렉터리의 자체 저장소로 계속 검증되므로, 오랫동안
터미널에서 접속해 온 호스트라도 처음에는 키 확인을 요청합니다.

### 기록된 호스트 키

터널은 DBFlux가 키를 고정한 호스트에만 연결됩니다. **Settings → SSH 터널 → 기록된
호스트 키**에는 이 데스크톱이 신뢰하는 모든 키가 호스트, 포트 순으로 정렬되어
나타나며, 머리글에 총 개수가 표시됩니다(`· 1,284`).

- **검색** — 목록 위의 필드는 `host:port` 또는 SHA256 지문에 입력한 내용이
  포함된 키만 남기며 대소문자를 구분하지 않습니다. `bastion.example.com:22`를
  입력하면 그 호스트와 포트가 입력한 그대로 일치합니다. 검색어로 걸러지는
  동안 머리글에는 `· 1,284개 중 3개`처럼 표시됩니다. **Esc** 또는 **필터
  지우기**로 비웁니다.
- **긴 목록** — 목록은 창과 함께 커지는 자체 스크롤 영역을 가지며 보이는 행만
  그리므로, 키가 수천 개여도 몇 개일 때처럼 빠릅니다.
- **키보드** — **↑ ↓** 이동, **PgUp PgDn** 한 페이지 점프, **Enter** 커서 아래의
  키 제거, 검색 필드에서 **↓**를 누르면 목록으로 들어갑니다.
- **키 변경 경고에서** — Connection Manager의 키 변경 배너에서 **Open
  Settings**를 누르면 해당 호스트와 포트로 이미 걸러진 이 목록이 열립니다. 그
  키를 제거하면 필터가 해제되어 전체 목록이 다시 보이고, 터널을 테스트해 새
  지문을 비교할 수 있습니다.

키를 제거하면 다시 신뢰할 때까지 다음 연결에서 해당 호스트를 거부합니다.

### SSH 비밀이 저장되는 위치

암호 문구와 비밀번호는 데이터베이스가 아닌 **OS 키링**에 저장됩니다. **Save**
확인란은 키링을 사용할 수 있을 때만 나타나며, 사용할 수 없으면 비밀이 저장되지
않으므로 세션마다 다시 입력해야 합니다. 자세한 내용은
[Data & Privacy → Secrets](PRIVACY.md#비밀과-os-키링)를
참고하세요.

---

## 프록시

프록시는 **Settings → Proxies**에서 관리하며, 액세스 탭은 저장된 프록시를
*선택*하고 세부 정보를 표시할 뿐입니다. 프록시가 없으면 탭에서 설정으로
이동하는 링크를 보여줍니다.

| 필드 | 설명 |
|-------|-------|
| **Type** | `SOCKS5`, `HTTP`, `HTTPS`. 기본 포트: SOCKS5는 `1080`, HTTP/HTTPS는 `8080`. |
| **Host** / **Port** | 프록시 엔드포인트. |
| **Auth** | `None`, 또는 사용자 이름이 있는 `Basic` (비밀번호는 키링에 저장됩니다). |
| **No Proxy** | 우회할 쉼표로 구분된 호스트/패턴입니다. `*` (전체), 정확한 호스트, 접미사 일치(선행 점 유무와 무관)를 지원하며 대소문자를 구분하지 않습니다. **CIDR 범위는 지원되지 않습니다.** |
| **CA 인증서** | `HTTPS`에만 해당하며 선택 사항입니다. 조직에서 인증서를 발급한 프록시를 위한 PEM 파일(`.pem` 또는 `.crt`, 인증서 하나 이상)의 경로입니다. 이 인증서는 해당 프록시 연결에 한해 시스템 인증서에 추가되며, 검증은 절대 꺼지지 않습니다. 읽을 수 없거나 인증서가 없는 파일은 저장을 막고, 나중에 파일이 손상되면 연결이 실패합니다. 내보낸 번들에는 파일이 아니라 경로가 담깁니다. |
| **Enabled** | 프록시 프로필이 비활성화되면 실패하는 대신 (경고와 함께) **직접 연결**로 폴백합니다. |

> **주의:** 비활성화된 프록시 또는 **No Proxy**에 일치하는 원격 호스트는
> 조용히 직접 연결됩니다. 트래픽이 프록시를 통하길 기대했는데 그렇지 않았다면
> 먼저 이 두 가지를 확인하세요.

---

## 인증 프로필 (AWS SSO 및 공유 자격 증명)

인증 프로필은 DBFlux가 연결 시점에 확인하는 공급자 기반 인증을 담습니다.
**Settings → Auth Profiles**에서 만들고 연결별로 선택합니다. 이 빌드에서
내장 공급자는 **AWS뿐**입니다:

| 공급자 | 용도 |
|----------|------------|
| **AWS SSO** | 계정 + 역할을 확인하는 IAM Identity Center (SSO) 로그인입니다. |
| **AWS SSO Session** | AWS SSO 프로필이 상속할 수 있는 재사용 가능한 SSO 세션(Start URL + 리전 + 스코프)입니다. |
| **AWS Shared Credentials** | `~/.aws/credentials`에 저장된 이름 있는 프로필(액세스 키 / 시크릿 / 선택적 세션 토큰)입니다. |

외부에 등록된 RPC 인증 공급자가 여기에 항목을 더 추가할 수 있습니다; 자세한
내용은 [RPC Services](RPC_SERVICES_CONFIG.md)를 참고하세요.

> DBFlux가 `~/.aws/config`에서 실시간으로 반영하는 AWS 프로필은 **읽기
> 전용**으로 표시됩니다 — 여기서는 선택만 할 수 있고 편집할 수 없으므로 AWS
> 파일을 직접 편집하세요.

### Amazon RDS의 PostgreSQL에 IAM으로 연결

PostgreSQL과 AWS를 지원하는 빌드에서 **Main → Authentication → AWS RDS IAM**을 선택합니다. 실제 RDS 엔드포인트, 포트, 데이터베이스 이름과 IAM 인증이 활성화된 데이터베이스 사용자 이름을 입력하고 비밀번호는 비워 둡니다. **Access**에서 서명에 사용할 AWS SSO 또는 공유 자격 증명 프로필을 선택합니다. 직접 연결에서 프로필을 선택하지 않으면 AWS SDK의 기본 자격 증명 체인을 사용합니다.

프라이빗 엔드포인트에는 **Access → AWS SSM**을 선택하고 원격 포트를 데이터베이스 포트로 설정합니다. SSM 액세스 프로필은 터널을 열고 토큰을 서명합니다. 별도의 데이터베이스 인증 프로필을 선택하거나 URI에 `awsProfile`을 지정하면 해당 프로필로 서명합니다. DBFlux는 로컬 포트로 연결하고 실제 RDS 엔드포인트로 토큰을 서명하고 TLS 호스트 이름을 검증합니다. IAM은 항상 TLS 검증을 수행합니다. RDS CA 번들이 필요하면 **verify-full**을 선택하여 루트 인증서 경로를 입력합니다. SDK는 새 연결마다 토큰을 생성합니다. SSM 터널을 열려면 AWS CLI와 Session Manager 플러그인이 필요합니다.

URI 예시는 다음과 같습니다. DBFlux 인증 프로필을 선택했다면 `awsProfile`을 생략합니다. 선택 사항인 `awsRegion`은 데이터베이스가 있는 리전입니다. 이 값을 생략하면 표준 RDS 호스트 이름, 선택한 인증 프로필의 리전 설정, AWS SDK의 리전 체인 순서로 서명 리전을 결정합니다.

```text
postgresql://reader@instance.example.us-east-1.rds.amazonaws.com:5432/app?dbfluxAuth=rds-iam&awsRegion=us-east-1&sslrootcert=/path/to/rds-ca-bundle.pem
```

### AWS IAM으로 MongoDB Atlas에 연결

MongoDB와 AWS를 지원하는 빌드에서 **Connection URI**와 **Direct** 접속을 선택합니다. **Access**에서 AWS SSO 또는 공유 자격 증명 프로필을 선택합니다. 프로필을 비워 두면 AWS SDK의 기본 자격 증명 체인을 사용합니다. 사용자 이름과 비밀번호는 비워 둡니다. 드라이버는 인증할 때마다 현재 자격 증명을 가져옵니다.

```text
mongodb+srv://cluster.example.com/app?authMechanism=MONGODB-AWS&authSource=%24external&readPreference=secondaryPreferred
```

SRV 연결은 기본적으로 인증서와 호스트 이름을 검증하는 TLS를 사용합니다. `mongodb://` 시드 목록에는 `tls=true`를 추가합니다. 인증 방식과 읽기 설정을 유지하려면 URI 모드를 사용합니다. MongoDB IAM에서는 SSH, 프록시 및 SSM 접속을 지원하지 않습니다.

### AWS SSO 프로필 만들기

폼은 공급자가 주도합니다. AWS SSO에서는 다음을 입력합니다:

| 필드 | 설명 |
|-------|-------|
| **Profile name** | 예: `dev`. |
| **SSO session** | **AWS SSO Session** 프로필에 대한 선택적 참조입니다. 설정하면 Start URL과 리전이 상속되고 해당 인라인 필드는 회색으로 비활성화됩니다. |
| **SSO Start URL** | Identity Center 포털 URL입니다(세션을 사용한다면 건너뜁니다). |
| **Region** | 예: `us-east-1`. |
| **Endpoint URL** | 선택 사항. 예: LocalStack의 경우 `http://localhost:4566`. `~/.aws/config`의 `[services]` 섹션을 통해 Secrets Manager와 SSM에만 적용됩니다. AWS Shared Credentials 프로필에도 같은 필드가 있습니다. |
| **Account** | **로그인 후에** 채워지는 드롭다운 — SSO 세션이 접근할 수 있는 계정을 나열합니다. |
| **Role** | 계정을 선택하면 채워지는 드롭다운입니다. |

**Account**와 **Role** 드롭다운은 동적입니다: 살아 있는 SSO 세션이 필요하고
의존성이 바뀌면 갱신됩니다. 비어 있다면 먼저 로그인하세요(아래 참고).

**SSO Wizard**는 같은 흐름을 단계별 안내형 생성자로 제공합니다: 이름, Start
URL, 리전을 입력하면 로그인을 진행한 뒤 계정과 역할을 나열해 선택하게
해줍니다.

### SSO 로그인 흐름

연결(또는 Account/Role 드롭다운)에 SSO 세션이 필요하면 DBFlux는 로그인 모달을
엽니다:

- 검증 URL로 **브라우저를 자동으로 엽니다**.
- 브라우저를 열 수 없으면 모달이 URL과 **Copy URL** 작업을 표시해 수동으로 열
  수 있습니다.
- 브라우저에서 인증을 마치면 DBFlux가 자동으로 계속 진행됩니다.
- **SSO 로그인은 5분 후 시간 초과됩니다.**

### 연결별 인증 프로필 선택

- **Direct 모드** — 인증 프로필은 *선택 사항*입니다. MongoDB Atlas 인증, RDS IAM 토큰 서명 또는 Secret/Parameter/인증 값
  소스를 확인할 때 사용합니다(다음 절).
- **SSM 모드** — 인증 프로필이 **필수**입니다.
- 어떤 필드가 공급자가 인증 공급자인 Secret/Parameter 값 소스를 사용하면
  일치하는 인증 프로필이 **필수**이며, 그렇지 않으면 연결 전에 거부됩니다.

각 프로필 행에는 **Manage**, **Login**, **Refresh** 버튼이 있습니다.
**Login**은 선택한 프로필이 실제로 로그인이 필요할 때만 활성화됩니다.

---

## SSM Port Forwarding (관리형 액세스)

"관리형" 액세스는 공급자가 호스트로 가는 경로를 대신 열어주는 방식입니다.
기본 제공 구현은 **AWS SSM Port Forwarding**입니다 (`aws` 기능 필요).

| 필드 | 설명 |
|-------|-------|
| **Instance ID** | 대상 EC2 인스턴스. 값 소스 선택기를 지원합니다. |
| **Region** | 비워 두면 `us-east-1`이 기본값입니다. |
| **Remote Port** | 인스턴스에서 포워딩할 포트입니다. |
| **Auth Profile** | **필수** — SSM 세션을 시작하는 데 사용되는 AWS 프로필입니다. |

**로컬** 터널 포트는 DBFlux와 OS가 자동으로 할당합니다 — 설정할 수 있는 것은
원격 포트뿐입니다.

SSM을 사용하려면 AWS CLI와 Session Manager 플러그인이 `PATH`에 있어야 합니다.
macOS와 Linux에서 DBFlux를 터미널 밖(Finder, Dock, 데스크톱 항목)에서 실행하면
시작할 때 로그인 셸의 `PATH`를 읽어 오므로, Homebrew로 설치했거나 셸 설정에서
추가한 도구를 찾을 수 있습니다. 셸 시작에 5초 넘게 걸리면 DBFlux는 실행될 때의
`PATH`를 그대로 사용하고 경고를 기록합니다.

---

## 값 소스: Secret Manager, Parameter Store, Auth Session

개별 연결 필드(호스트, 비밀번호 등)는 리터럴 대신 외부 소스에서 값을 가져올 수
있습니다. 필드 옆의 소스 선택기를 클릭하고 선택하세요:

| 소스 | 하는 일 |
|--------|--------------|
| **Literal** | 직접 입력한 값입니다(기본값). |
| **Environment Variable** | 이름으로 환경 변수를 읽습니다. |
| **Dotenv File** | 사용자가 소유한 `.env` 파일에서 키 하나를 읽습니다. `path#KEY` 형식으로 입력합니다. |
| **Secret File** | 사용자가 소유한 파일 전체 또는 JSON 파일의 키 하나를 읽습니다. `path` 또는 `path#json_key` 형식으로 입력합니다. |
| **Secret Manager** | 시크릿 공급자(AWS Secrets Manager)에서 가져옵니다. |
| **Parameter Store** | 파라미터 공급자(AWS SSM Parameter Store)에서 가져옵니다. |
| **Auth Session Field** | 확인된 인증 프로필의 세션/자격 증명에서 필드를 가져옵니다. |

참고:

- Secret/Parameter 소스는 JSON 시크릿 내부의 **JSON 키**를 대상으로 할 수
  있으므로, 하나의 저장된 JSON 문서가 여러 필드를 공급할 수 있습니다.
- Secret Manager와 Parameter Store 참조에서 확인된 값은 재연결 때마다 다시
  가져오지 않도록 **5분** 동안 캐시됩니다. 환경 변수, dotenv 파일, 시크릿 파일
  값은 사용할 때마다 읽습니다.
- 인증 공급자에 의해 지원되는 Secret/Parameter 소스는 연결에 **인증 프로필이
  필요**합니다(연결 전에 강제됩니다).
- LocalStack 또는 VPC 엔드포인트에 연결하려면 AWS 인증 프로필에 **Endpoint
  URL**을 설정하세요. AWS SDK는 `AWS_ENDPOINT_URL_SECRETS_MANAGER`와
  `AWS_ENDPOINT_URL_SSM`도 따릅니다.

> **주의:** DBFlux는 프로필이 참조하는 `[services]` 섹션에 엔드포인트를
> 기록하므로 Secrets Manager와 SSM에만 적용됩니다. 해당 프로필로 실행하는 AWS
> CLI의 `secretsmanager`, `ssm` 명령과 SSM 포트 포워딩도 포함됩니다. DynamoDB,
> S3, CloudWatch는 기본 엔드포인트를 유지합니다. 다른 프로필과 공유하는
> `[services]` 섹션은 수정하지 않으며, 이 프로필에 별도의 사본을 만듭니다.

### 환경 변수와 dotenv 파일

두 소스 모두 DBFlux가 연결할 때마다 읽으므로, 교체된 값은 DBFlux를 다시 시작하지
않아도 다음 연결부터 사용됩니다. DBFlux는 참조(변수 이름, 또는 파일 경로와 키)만
저장하고 값은 저장하지 않으며, 두 소스 모두 캐시하지 않습니다.

| 필드 입력 | 소스 | 읽는 값 |
|-----------|------|---------|
| `DB_PASSWORD` | Environment Variable | DBFlux를 시작한 환경의 `DB_PASSWORD` |
| `~/.config/dbflux/prod.env#DB_PASSWORD` | Dotenv File | 해당 파일의 `DB_PASSWORD` |

dotenv 파일은 다음 규칙을 지켜야 합니다. 그렇지 않으면 파일과 키 이름은 알려 주지만
값은 절대 보여 주지 않는 오류와 함께 연결이 실패합니다:

- 경로는 절대 경로이거나 `~/`로 시작합니다.
- 최대 64 KiB, 1024개 항목의 UTF-8 일반 파일입니다(일반 파일을 가리키는 심볼릭
  링크는 따라갑니다).
- Linux와 macOS에서는 소유자만 읽고 쓸 수 있어야 하며(`chmod 600`), 그
  소유자는 DBFlux를 실행하는 사용자여야 합니다.
- 각 줄은 빈 줄, `#` 주석, 또는 선택적인 `export` 접두사가 붙은 `KEY=value`입니다.
  값은 따옴표 없이(끝의 ` # comment`는 제거), 작은따옴표로(그대로 사용), 또는
  큰따옴표로(`\n`, `\t`, `\"`, `\\`, `\$`를 해석) 쓸 수 있습니다. 값은 한 줄이며
  `${VAR}`는 확장하지 않습니다. 같은 키가 두 번 나오면 마지막 정의가 적용됩니다.

| 문제 | 오류 |
|------|------|
| 변수가 설정되지 않음 | `Environment variable 'DB_PASSWORD' not set` |
| 변수가 빈 문자열로 설정됨 | `Environment variable 'DB_PASSWORD' is empty` |
| 파일 없음 | `Dotenv file '~/prod.env' does not exist` |
| 파일을 읽을 수 없음 | `Dotenv file '~/prod.env' cannot be read: permission denied` |
| 다른 사용자에게 열린 파일 | `Dotenv file '~/prod.env' can be read or changed by other users (mode 644); restrict it with chmod 600` |
| 다른 사용자 소유의 파일 | `Dotenv file '~/prod.env' is owned by another user; DBFlux only reads files owned by the user it runs as` |
| 항목이 아닌 줄 | `Dotenv file '~/prod.env' has a malformed entry on line 4` |
| 파일에 키가 없음 | `Key 'DB_PASSWORD' is not defined in dotenv file '~/prod.env'` |
| 값이 빈 키 | `Key 'DB_PASSWORD' in dotenv file '~/prod.env' is empty` |

읽기에 실패하면 연결이 중단됩니다. DBFlux는 해당 필드에 대해 키링에 저장된
비밀번호로 대체하지 않습니다.

> **주의:** 데스크톱 런처는 셸이 아니라 세션의 환경으로 DBFlux를 시작합니다.
> `~/.zshrc`나 `~/.bashrc`에서만 export한 변수는 애플리케이션 메뉴에서 시작한
> DBFlux에 보이지 않습니다. dotenv 파일을 사용하거나 세션 환경에 변수를 설정하세요.

### 시크릿 파일

Secret File 소스는 sops-nix나 systemd 자격 증명이 프로비저닝한 시크릿처럼 다른
도구가 기록한 파일을 읽습니다. DBFlux는 연결할 때마다 파일을 읽으므로,
원자적 rename이나 심볼릭 링크 교체로 교체된 파일은 DBFlux를 재시작하지 않아도
다음 연결에서 사용됩니다. 열린 연결에서 데이터베이스를 전환하면 비밀번호 필드만
파일에서 다시 읽고, 파일 기반의 다른 필드는 연결할 때 확인된 값을 유지합니다. DBFlux는
참조만 저장하고 파일 내용은 저장하지 않습니다:

```json
{"source": "file", "path": "~/.config/dbflux/db.json", "json_key": "password"}
```

| 필드 입력 | 값 |
|-----------|----|
| `/run/secrets/db_password` | 파일 전체에서 마지막 줄바꿈(`\n` 또는 `\r\n`) 정확히 하나를 제거한 값 |
| `~/.config/dbflux/db.json#password` | JSON 객체의 최상위 `password` 필드. 문자열, 숫자 또는 불리언이어야 합니다 |

입력은 마지막 `#`에서 나뉘며, 키 부분은 선택 사항입니다.

시크릿 파일은 다음 규칙을 지켜야 하며, 그렇지 않으면 파일과 키 이름은 알려 주지만
파일 내용은 절대 보여 주지 않는 오류와 함께 연결이 실패합니다:

- 경로는 절대 경로이거나 `~/`로 시작합니다.
- 최대 64 KiB의 UTF-8 일반 파일입니다(일반 파일을 가리키는 심볼릭 링크는
  따라가며, 디렉터리와 FIFO는 거부합니다).
- Linux와 macOS에서는 소유자만 읽거나 쓸 수 있어야 합니다. 그룹이나 다른
  사용자의 읽기 또는 쓰기 비트가 있으면 거부하며, `0400`과 `0600` 모드는
  동작합니다.
- Linux와 macOS에서는 DBFlux를 실행하는 사용자가 소유한 파일이어야 합니다.
  root를 포함한 다른 사용자 소유의 파일은 모드가 읽기를 허용해도 거부합니다.

| 문제 | 오류 |
|------|------|
| 파일 없음 | `Secret file '/run/secrets/db_password' does not exist` |
| 파일을 읽을 수 없음 | `Secret file '/run/secrets/db_password' cannot be read: permission denied` |
| 디렉터리, FIFO 등 일반 파일이 아님 | `Secret file '/run/secrets/db_password' is not a regular file` |
| 파일이 너무 큼 | `Secret file '/run/secrets/db_password' is larger than 64 KiB` |
| 내용이 UTF-8이 아님 | `Secret file '/run/secrets/db_password' is not valid UTF-8` |
| 다른 사용자에게 열린 파일 | `Secret file '/run/secrets/db_password' can be read or changed by other users (mode 440); restrict it with chmod 600` |
| 다른 사용자 소유의 파일 | `Secret file '/run/secrets/db_password' is owned by another user; DBFlux only reads files owned by the user it runs as` |
| 빈 파일 | `Secret file '/run/secrets/db_password' is empty` |
| 키를 지정했지만 내용이 올바른 JSON이 아니거나 객체가 아님 | `Secret file '~/.config/dbflux/db.json' is not a valid JSON object, so key 'password' cannot be read` |
| `#` 뒤의 키가 비어 있음 | `JSON key in secret file '~/.config/dbflux/db.json' is empty` |
| 객체에 키가 없음 | `Key 'password' is not defined in secret file '~/.config/dbflux/db.json'` |
| 키 값이 객체, 배열 또는 null | `Key 'password' in secret file '~/.config/dbflux/db.json' is not a string, number or boolean` |
| 키 값이 빈 문자열 | `Key 'password' in secret file '~/.config/dbflux/db.json' is empty` |

파일이 없거나 잠겨 있거나 접근이 거부되면 눈에 보이는 오류와 함께 연결이
중단됩니다. DBFlux는 해당 필드에 대해 키링에 저장된 비밀번호로 대체하지 않습니다.

#### sops-nix, secretspec, systemd 자격 증명의 파일

DBFlux는 파일을 읽기만 합니다. 파일을 소유하고 복호화하는 것은 이 도구들이며,
DBFlux는 이 도구들을 실행하지 않습니다.

| 도구 | 설정할 내용 |
|------|-------------|
| sops-nix (NixOS 모듈) | 시크릿은 `/run/secrets/<name>`에 나타납니다. 기본적으로 root 소유이므로 시크릿의 `owner`를 사용자 계정으로 설정하세요. 기본값 `mode = "0400"`을 유지하세요. `0440`처럼 그룹이 읽을 수 있는 모드는 거부됩니다. |
| sops-nix (Home Manager 모듈) | 시크릿은 `$XDG_RUNTIME_DIR/secrets.d`에 있고 `~/.config/sops-nix/secrets/`의 심볼릭 링크로 노출됩니다. 필드에 심볼릭 링크를 지정하세요. |
| secretspec | 확인된 시크릿을 사용자가 소유한 `0600` 모드 파일에 기록하고 필드에 그 파일을 지정하세요. |
| systemd 자격 증명 | 아래를 참고하세요. |

`LoadCredential=`, `LoadCredentialEncrypted=`, `SetCredential=`은
`$CREDENTIALS_DIRECTORY` 아래의 파일을 해당 유닛의 프로세스에만 노출합니다. 이
디렉터리는 서비스 전용이므로, 그 유닛 밖에서 시작한 데스크톱 DBFlux는 읽을 수
없으며 접근할 수 있다고 가정해서는 안 됩니다. 유닛 안에서 실행한 DBFlux(예:
`LoadCredential=`을 지정한 `systemd-run --user` 임시 서비스)만
`$CREDENTIALS_DIRECTORY/<name>`을 사용할 수 있습니다. DBFlux는 경로의 환경 변수를
확장하지 않으므로 확장된 절대 경로를 입력하세요.

---

## 연결 번들 가져오기

Connection Manager의 **Import connections**는 연결 번들 파일을 읽습니다. 번들에는
훅과 값 참조가 들어 있을 수 있고, 둘 다 연결할 때 사용자의 머신에서 동작하므로
가져오기 미리보기가 아무것도 저장하기 전에 이를 나열합니다.

- **훅**은 연결별로 단계와 실행할 명령 및 인수(또는 스크립트나 Lua 소스)와 함께
  나열됩니다. 스크립트나 Lua 코드가 파일에 있는 훅은 미리보기에 파일 내용이 아니라
  파일 경로만 표시되므로, 훅을 활성화하기 전에 해당 파일을 열어 읽으세요.
  번들의 훅은 번들 내용과 상관없이 항상 **비활성화된 상태**로 가져옵니다.
  내용을 읽고 연결의 Hooks 탭에서 활성화하기 전에는 아무것도 실행되지 않습니다.
- 번들 밖을 읽는 **값 참조**(`env`, `file`, `dotenv`, `secret`, `parameter`,
  `auth`)는 연결별로 채우는 필드와 읽는 대상(변수, 파일 경로, dotenv 키 또는
  공급자와 로케이터)과 함께 나열됩니다. 허용한 연결은 연결할 때 각 참조를 이
  머신에서 읽고, 비밀번호를 채우는 참조의 값은 연결이 사용하는 호스트로
  전송되며, 번들이 호스트를 고정한 경우 미리보기에 그 호스트가 표시됩니다.
- DuckDB의 Init SQL과 DuckLake 카탈로그처럼 **연결할 때 실행되는 필드**는
  내용과 함께 나열되며, 길면 줄여서 표시합니다. 어떤 필드인지는 드라이버가
  선언합니다.
- **이 컴퓨터나 이 컴퓨터의 자격 증명에 접근하는 값**은 접근 방식과 함께
  나열됩니다. 드라이버마다 선언합니다. 일반 로컬 파일이 아닌 DuckDB 데이터베이스
  경로(`ducklake:`, `md:`, `https://`, `s3://`, 네트워크 공유), 네트워크 공유에
  있는 SQLite 경로, PostgreSQL RDS IAM(체크박스 또는 URI의
  `dbfluxAuth=rds-iam`), MongoDB의 `MONGODB-AWS`, `MONGODB-OIDC`, `GSSAPI`
  로그인, DynamoDB, CloudWatch Logs, S3, AWS Secrets Manager 드라이버의 사용자
  지정 엔드포인트가 여기에 해당합니다. 인증서, 키, 로컬 데이터베이스 파일의
  경로는 나열하지 않습니다.
- 번들이 스스로 바인딩하는 **인증 프로필**이 나열됩니다. 연결 필드, 액세스 설정
  또는 참조에 지정된 로컬 프로필과, 번들이 직접 가져오는 프로필이며, 후자는 이
  컴퓨터에 이미 있는 자격 증명을 지정할 수 있으므로 공급자 및 설정과 함께
  표시됩니다. 번들의 인증 프로필은 어느 경우에나 가져오며, 무언가가 사용하기
  전에는 아무 일도 하지 않습니다. 가져오기 대화 상자에서 직접 고른 프로필에는
  추가 허용이 필요하지 않습니다.

각 목록 아래의 체크박스로 해당 연결이 이 항목을 사용하도록 허용합니다. 기본값은
선택 해제입니다. 허용하지 않은 연결도 이 항목 없이 가져오며, 결과에는 비워 둔
필드, 대신 드라이버 기본값으로 설정된 필드(예: 포트), DBFlux가 읽지 못한 참조가
나열됩니다. 연결하기 전에 Connection Manager에서 필요한 값을 입력하세요. 다른
필드의 리터럴 값은 영향을 받지 않습니다. 단, 제외된 값 없이는 드라이버가 거부하는
리터럴 값도 비워 두고 함께 나열합니다.

드라이버가 설치되어 있지 않은 연결은 가져오지 않습니다.

신뢰할 수 있는 사람의 번들에 대해서만 허용하고, 계속하기 전에 미리보기를
읽으세요.

---

## 폼 모드 vs. 직접 URI

대부분의 관계형 드라이버는 연결 세부 정보를 개별 필드로도 단일 연결
문자열로도 제공할 수 있습니다. 메인 탭의 **Use URI** 토글이 둘 사이를
전환합니다.

- URI 모드는 **PostgreSQL, MySQL/MariaDB, SQL Server, MongoDB, Redis**에서
  사용할 수 있습니다. SQLite, DynamoDB, CloudWatch, InfluxDB는 대신 자체
  필드 기반 폼을 사용합니다.
- URI 모드가 **켜져** 있으면 단일 URI 필드가 우선하며 개별 필드는
  무시됩니다; **꺼져** 있으면 필드가 사용됩니다.
- URI에 포함된 비밀번호는 추출되어 별도로 저장되며(저장하면 키링에 저장됨)
  URI 텍스트에는 유지되지 않습니다.
- SSH, 프록시 또는 SSM 터널에서는 로컬 주소로 바꾼 필드 기반 설정을 사용합니다. RDS IAM과 SSM을 함께 쓰면 URI 또는 필드의 실제 엔드포인트로 토큰을 서명하고 TLS를 검증하며, 소켓 연결에만 로컬 포트를 사용합니다.

---

## 빠른 참고: 주의할 점

- **연결당 하나의 액세스 방식.** 방식을 전환하면 다른 방식은 지워집니다.
- **비밀은 DBFlux 데이터베이스가 아닌 OS 키링에 저장됩니다.** 키링을 사용할
  수 없으면 "Save" 확인란이 사라지고 비밀이 유지되지 않습니다.
- **저장하지 않은 비밀번호는 연결할 때 묻습니다.** 연결의 비밀번호가 키링에
  저장되어 있지 않고 값 소스에서도 가져오지 않으면, DBFlux는 연결하기 전에
  비밀번호를 묻고, 연결을 끊을 때까지 그 연결이 여는 모든 데이터베이스에 이를
  사용합니다. 비밀번호가 필요 없는 서버라면 비워 두세요. **DBFlux를 닫을
  때까지 기억**을 선택하면 키링이 아닌 메모리에만 보관되어 이후 연결에서 다시
  묻지 않습니다. 취소하면 연결은 닫힌 상태로 남습니다.
- **비활성화된 프록시나 No-Proxy 일치는 조용히 직접 연결됩니다.**
- **`No Proxy`는 CIDR을 지원하지 않습니다** — IP 범위가 아니라
  호스트/접미사를 나열하세요.
- **SSM과 인증 기반 값 소스는 모두 인증 프로필이 필요합니다.**
- **내장된 인증 공급자는 AWS뿐입니다** (SSO, SSO Session, Shared
  Credentials). 다른 공급자는 외부 RPC 서비스에서 제공됩니다.
- **SSO 로그인은 브라우저를 자동으로 열고 5분 후 시간 초과됩니다.**

## 관련 문서

- [시작하기](GETTING_STARTED.md) — 기본 연결/쿼리/결과 흐름.
- [Settings & Hooks](SETTINGS.md) — SSH/프록시/인증 프로필과 훅 관리.
- [환경과 안전 규칙](ENVIRONMENTS.md) — 환경, 태그, 변경을 제어하는 규칙.
- [Data & Privacy](PRIVACY.md#이-컴퓨터에-저장되는-데이터) — 자격 증명과 데이터가 저장되는 위치.
- [연결 진단](CONNECTION_DIAGNOSTICS.md) — 연결이 실패하는 이유를 단계별로 보여 주는 보고서.
- [RPC Services](RPC_SERVICES_CONFIG.md) — 외부 드라이버와 인증 공급자.
