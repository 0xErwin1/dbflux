# DBFlux AI + MCP 통합 가이드

이 가이드는 독립형 MCP 서버 바이너리를 통해 AI 에이전트를 DBFlux와 통합하는 방법을 설명합니다.

이 문서는 현재 사용할 수 있는 것과 아직 준비되지 않은 것을 의도적으로 명확하게 밝힙니다. 이를 통해 통합 작업이 구현되지 않은 동작에 의존하는 일이 없도록 하기 위함입니다.

## 1. 아키텍처 개요

DBFlux는 `dbflux mcp` 하위 명령을 통해 MCP 서버 기능을 노출하며, 이 명령은 stdio 위에서 Model Context Protocol을 사용합니다. AI 클라이언트(Claude Desktop, Cursor 등)는 이 바이너리를 하위 프로세스로 실행하고 JSON-RPC 2.0으로 줄바꿈 단위 통신을 합니다.

```
AI 클라이언트 (Claude Desktop / Cursor / 모든 MCP 클라이언트)
        |  stdio  (JSON-RPC 2.0, 줄바꿈으로 구분)
        v
  dbflux mcp                    ← 메인 dbflux 바이너리에 통합됨
        |
        +--  dbflux_mcp          거버넌스, 권한 부여, 도구 카탈로그
        +--  dbflux_core         프로필, 구성, 드라이버 트레이트
        +--  dbflux_driver_*     실제 데이터베이스 드라이버
        +--  dbflux_policy       정책 엔진
        +--  dbflux_audit        감사 기록 (SQLite)
```

MCP 서버와 DBFlux GUI 앱은 서로 독립적인 프로세스입니다. 두 프로세스는 `~/.local/share/dbflux/dbflux.db`에 있는 동일한 통합 SQLite 데이터베이스(프로필, 거버넌스, 감사, 기록, 세션)를 공유합니다. GUI에서 구성한 거버넌스(신뢰할 수 있는 클라이언트, 역할, 정책, 연결별 설정)는 서버가 시작 시점에 이 데이터베이스에서 읽습니다. `--config-dir` 플래그는 CLI 호환성을 위해 허용되지만 통합 데이터베이스의 위치를 바꾸지는 않으며, 거버넌스와 감사는 항상 `~/.local/share/dbflux/dbflux.db`에서 읽습니다.

**신뢰 경계.** 승인, 정책, 신뢰할 수 있는 클라이언트는 무결성 보호 없이 로컬 `dbflux.db`에 저장됩니다. 셸이 있는 에이전트를 포함해 셸 또는 파일 접근 권한을 가진 채 사용자 계정으로 실행되는 모든 프로세스가 이를 직접 편집할 수 있으며, 예를 들어 `sqlite3`로 자신의 대기 중인 실행을 스스로 승인할 수 있습니다. 따라서 MCP 거버넌스는 MCP 표면으로 제한된 에이전트에 대해서만 경계가 됩니다. 에이전트에 MCP 접근 권한과 함께 데이터 디렉터리에 대한 셸 또는 파일 접근 권한을 모두 주지 마세요.

## 2. MCP 서버 실행

### 빌드

```bash
# MCP 지원을 포함한 모든 드라이버 (기본값)
cargo build -p dbflux --release

# SQLite만 MCP와 함께 사용
cargo build -p dbflux --features sqlite,mcp --release

# MCP 지원 없음 (AI 통합 비활성화)
cargo build -p dbflux --no-default-features --features sqlite,postgres,mysql,mongodb,redis,dynamodb,lua,aws --release
```

MCP 서버는 메인 `dbflux` 바이너리에 통합되어 있습니다.

### 사용법

```
dbflux mcp --client-id <id> [--config-dir <path>]
```

| 플래그 | 설명 |
|------|-------------|
| `--client-id <id>` | 이 AI 클라이언트의 신원입니다. 거버넌스 설정에 등록된 신뢰할 수 있는 클라이언트와 일치해야 합니다. **필수.** |
| `--config-dir <path>` | CLI 호환성을 위해 허용됩니다. 거버넌스/감사 데이터베이스는 항상 통합 데이터베이스인 `~/.local/share/dbflux/dbflux.db`로 해석되며, 이 플래그는 그 위치를 바꾸지 않습니다. 격리된 테스트 환경에서는 대신 `HOME`/`XDG_DATA_HOME`을 재정의하세요. |

### Claude Desktop 설정

macOS의 `~/Library/Application Support/Claude/claude_desktop_config.json`에 추가하거나, 사용 중인 플랫폼의 동일한 역할을 하는 파일에 추가합니다:

```json
{
  "mcpServers": {
    "dbflux": {
      "command": "/path/to/dbflux",
      "args": ["mcp", "--client-id", "claude-desktop"]
    }
  }
}
```

`client-id` 값은 DBFlux GUI의 **설정 → MCP → 클라이언트**에서 만든 신뢰할 수 있는 클라이언트 항목과 일치해야 합니다.

**참고**: `mcp` 기능 없이(`--no-default-features`) DBFlux를 빌드했다면 MCP 서버를 사용할 수 없습니다.

서버는 공유 데이터베이스에서 인라인 연결 훅과 재사용 가능한 훅 바인딩을 불러옵니다. 연결을 설정할 때 PreConnect와 PostConnect를 실행하고, 열린 연결을 끊을 때 PreDisconnect와 PostDisconnect를 실행합니다. 훅 결과는 감사 로그에 기록됩니다. 분리된 PreConnect 훅은 설정된 준비 신호를 내보내야 하며, 그 신호 뒤에 서버는 직접 프로필에 대해서만 엔드포인트를 기다립니다. 파이프라인 또는 SSH 터널 프로필은 파이프라인이나 터널이 엔드포인트를 결정하므로 엔드포인트 대기를 건너뜁니다. 독립형 MCP 서버에는 Lua 훅 실행기가 포함되어 있지 않습니다. 활성화된 Lua 훅은 건너뛰지 않고 단계와 훅을 식별하는 오류를 반환합니다.

## 3. 거버넌스 모델 (핵심 개념)

모든 AI 요청은 다음 계층 전부를 순서대로 거치며 강제됩니다:

1. **신뢰할 수 있는 클라이언트**: 요청자의 신원이 활성 상태이고 등록되어 있어야 합니다.
2. **연결 MCP 게이트**: 대상 연결에서 MCP가 활성화되어 있어야 합니다.
3. **정책 할당**: 액터가 해당 연결에 대해 범위가 지정된 할당을 가지고 있어야 합니다.
4. **도구 + 클래스별 결정**: 도구 ID가 할당된 정책에 나열되어 있어야 하며, 그 정책이 호출의 실행 클래스를 Allow, Ask, Deny 중 하나로 결정합니다 (5절 참조).
5. **승인 경로**: Ask 결정은 호출을 대기 중인 실행으로 큐에 넣습니다. 사람이 DBFlux에서 승인하거나 거부하며, 승인된 호출은 에이전트가 같은 인수로 다시 호출할 때 한 번 실행됩니다.
6. **감사 기록**: 모든 결정은 통합 SQLite 데이터베이스의 `aud_audit_events`에 추가되며 조회와 내보내기가 가능합니다. 전체 이벤트 스키마는 `docs/AUDIT.md`를 참조하세요.

연결을 받지 않는 도구(`list_connections`, `execute_script`를 제외한 스크립트 도구, 감사 도구, `list_pending_executions`, `get_pending_execution`, `wait_for_approval`)는 연결 게이트를 거치지 않고 연결이 없는 범위에서 평가됩니다. 이 범위에서 활성화된 모든 신뢰 클라이언트는 `builtin/read-only`와 함께, MCP가 활성화된 어떤 연결에서든 할당받은 모든 역할과 정책을 가집니다. 따라서 한 연결에서 쓰기가 허용된 클라이언트는 동일한 Allow, Ask, Deny 결정에 따라 스크립트를 만들고 수정할 수 있으며, 연결 할당이 없는 클라이언트는 읽기 전용 접근을 유지합니다. 이 범위는 MCP 서버가 시작될 때 계산되므로, 할당을 변경한 후에는 에이전트의 MCP 세션을 다시 시작하세요.

여섯 계층은 모두 `tools/call` 요청마다 서버 프로세스 내부에서 실행됩니다. 어떤 계층도 클라이언트 쪽에서 우회할 수 없습니다.

## 4. 표준 도구 집합 (v1)

| 그룹 | 도구 ID | 클래스 | 설명 |
|-------|---------|-------|--------------|
| 연결 | `list_connections` | metadata | 구성된 모든 데이터베이스 연결을 나열합니다 |
| 연결 | `connect` | metadata | 구성된 연결에 대해 세션을 엽니다. 드라이버에 데이터베이스 개념이 있으면 응답에 `current_database`와 서버에서 사용할 수 있는 `databases`가 포함되며, 다른 도구는 `database` 매개변수로 다른 데이터베이스를 지정합니다 |
| 연결 | `disconnect` | metadata | 열려 있는 세션을 닫습니다 |
| 연결 | `get_connection_info` | metadata | 드라이버 기능과 연결 메타데이터를 가져옵니다 |
| 스키마 | `list_databases` | metadata | 연결에서 접근할 수 있는 모든 데이터베이스를 나열합니다 |
| 스키마 | `list_schemas` | metadata | 데이터베이스 내의 스키마를 나열합니다 |
| 스키마 | `list_tables` | metadata | 스키마 내의 테이블과 뷰를 나열합니다. `names_only: true`를 전달하면 항목마다 객체 하나 대신 이름을 문자열로 반환합니다 |
| 스키마 | `list_collections` | metadata | MongoDB 컬렉션을 나열합니다. `list_tables`와 마찬가지로 `names_only`를 받습니다 |
| 스키마 | `describe_object` | metadata | 테이블의 열/필드 정의와 인덱스를 가져옵니다 |
| 루트 섹션 | `list_root_sections` | metadata | 연결이 선언한 루트 섹션(현재는 객체 스토리지의 버킷)과 각 섹션이 제공하는 항목 동작 및 그 분류를 나열합니다 |
| 루트 섹션 | `list_root_section_items` | metadata | 섹션 항목의 한 페이지를 반환합니다. 이전 `next_page_token`을 `page_token`으로 전달하며, `null`은 마지막 페이지를 뜻합니다 |
| 루트 섹션 | `run_root_section_action` | 동작이 선언한 분류 | 항목에 대해 선언된 동작을 실행합니다(예: 버킷 삭제). 정책 엔진은 해당 동작에 대해 드라이버가 선언한 분류를 평가합니다 |
| 저장된 차트 | `list_saved_charts` | metadata | 연결의 저장된 차트를 나열합니다 |
| 저장된 차트 | `get_saved_chart` | read | 차트 하나의 정의를 `updated_at` 버전과 함께 읽습니다 |
| 저장된 차트 | `create_saved_chart` | write | 읽기 전용 쿼리로 새 차트를 저장합니다 |
| 저장된 차트 | `update_saved_chart` | write | 읽었을 때의 버전을 기준으로 차트를 변경합니다 |
| 저장된 차트 | `delete_saved_chart` | destructive | 읽었을 때의 버전을 기준으로 차트를 삭제합니다 |
| 읽기 | `select_data` | read | 테이블이나 컬렉션에 대해 구조화된 `SELECT`를 실행합니다. 다른 테이블과의 `joins`는 조인 지원을 선언한 드라이버에서 실행되며, 문서형, 키-값형 및 지원을 선언하지 않은 그 밖의 드라이버는 명시적인 오류를 반환합니다. `on` 조건은 `AND`로 연결된 컬럼 비교만 허용합니다. 조인을 사용할 때, 생성된 쿼리에서 스키마를 버리는 연결(SQLite, Turso)에서의 스키마 한정 테이블, `$ilike`를 선언하지 않은 드라이버에서의 `$ilike`, `asc`나 `desc`가 아닌 `order_by` 방향은 거부됩니다. SQL Server도 행 제한을 `OFFSET … FETCH`로 생성하여 조인을 실행합니다. 조인 테스트는 SQLite에서 실행됩니다 |
| 읽기 | `count_records` | read | 대상의 행/문서 개수를 반환합니다 |
| 읽기 | `aggregate_data` | read | 읽기 전용 집계 파이프라인을 실행합니다 |
| 읽기 | `explain_query` | read | 대상 변경을 실행하지 않고 쿼리 실행 계획을 보여줍니다 |
| 읽기 | `preview_mutation` | read | 쓰기 쿼리에 대한 읽기 전용 미리보기/계획을 반환합니다. 항상 읽기 전용이며 변경은 절대 실행되지 않습니다 |
| 쓰기 | `insert_record` | write | 단일 레코드를 삽입합니다 |
| 쓰기 | `update_records` | write | 필터와 일치하는 레코드를 업데이트합니다 |
| 쓰기 | `upsert_record` | write | 키를 기준으로 단일 레코드를 삽입하거나 업데이트합니다 |
| 쓰기 | `delete_records` | destructive | 필터와 일치하는 레코드를 삭제합니다 |
| 파괴적 | `truncate_table` | destructive | 테이블에서 모든 행을 제거합니다 |
| DDL | `create_table` | admin | 테이블을 만듭니다 |
| DDL | `alter_table` | admin_safe / admin / admin_destructive | 테이블을 변경합니다. 분류는 변경 종류별로 계산됩니다 |
| DDL | `create_index` | admin | 인덱스를 만듭니다 |
| DDL 파괴적 | `drop_index` | admin_destructive | 인덱스를 삭제합니다 |
| DDL | `create_type` | admin | 사용자 정의 타입을 만듭니다 |
| DDL 파괴적 | `drop_table` | admin_destructive | 테이블을 삭제합니다 |
| DDL 파괴적 | `drop_database` | admin_destructive | 데이터베이스를 삭제합니다 |
| 스크립트 | `list_scripts` | metadata | 스크립트 디렉터리에 저장된 스크립트를 나열합니다(외부 스크립트 폴더는 제외) |
| 스크립트 | `get_script` | read | 특정 저장 스크립트의 소스를 가져옵니다 |
| 스크립트 | `create_script` | write | 새 스크립트를 스크립트 디렉터리에 저장합니다 |
| 스크립트 | `update_script` | write | 기존 저장 스크립트를 덮어씁니다 |
| 스크립트 | `delete_script` | admin | 스크립트를 영구적으로 제거합니다 |
| 스크립트 | `execute_script` | computed | 연결에 대해 저장된 데이터베이스 쿼리 스크립트를 실행합니다. 분류는 스크립트 본문에서 도출됩니다. Lua, Python, Bash 스크립트는 거부됩니다(아래 참조) |
| 승인 | `request_execution` | admin | 사람의 승인을 받도록 호출을 큐에 넣습니다. 승인되면 같은 인수로 해당 도구를 직접 호출해 한 번 실행합니다 |
| 승인 | `list_pending_executions` | read | 호출한 클라이언트의 승인 대기 중인 실행을 봅니다. 다른 클라이언트의 실행은 표시되지 않습니다 |
| 승인 | `get_pending_execution` | read | 호출한 클라이언트의 특정 대기 중 실행의 세부 정보를 가져옵니다. 다른 클라이언트의 실행은 찾을 수 없음으로 보고됩니다. 승인되었거나 거부되었거나 만료된 실행은 해당 상태를 반환합니다 |
| 승인 | `wait_for_approval` | read | 폴링 없이, 호출한 클라이언트의 대기 중 실행이 결정되거나 `timeout_secs`(기본 60, 1~120)가 지날 때까지 기다립니다. `approved`, `rejected`(사유 포함), `expired`, `still_pending`, `not_found`를 반환하며, 다른 클라이언트의 요청은 찾을 수 없음으로 보고됩니다 |
| 승인 | `approve_execution` | — | MCP로는 항상 거부됩니다. 사람이 DBFlux에서 승인합니다 |
| 승인 | `reject_execution` | — | MCP로는 항상 거부됩니다. 사람이 DBFlux에서 거부합니다 |
| 감사 | `query_audit_logs` | read | 호출한 클라이언트 자신의 감사 기록을 검색하고 필터링합니다 (기본 limit 100, 최대 1000) |
| 감사 | `get_audit_entry` | read | ID로 호출한 클라이언트의 감사 로그 항목 하나를 가져옵니다. 다른 액터의 항목은 찾을 수 없음으로 보고됩니다 |
| 감사 | `export_audit_logs` | read | 호출한 클라이언트의 감사 로그 항목을 CSV 또는 JSON으로 내려받습니다 (기본 limit 100, 최대 1000) |

감사 도구는 호출한 클라이언트 자신의 이벤트만 볼 수 있습니다. `query_audit_logs`와 `export_audit_logs`는 액터 필터를 호출한 클라이언트의 id로 강제하며(`actor_id` 인수는 무시됩니다), `get_audit_entry`는 다른 액터가 기록한 항목을 찾을 수 없음으로 보고합니다. `limit`의 기본값은 100이며 조회와 내보내기 모두 최대 1000으로 제한됩니다.

루트 섹션은 연결 루트에 표시되는, 드라이버가 선언한 객체 종류로, 사이드바가 사용하는 것과 같은 경계로 노출됩니다. `DriverCapabilities::ROOT_SECTIONS`를 알리지 않는 연결은 아무 섹션도 선언하지 않으며, 두 나열 도구는 빈 목록 대신 오류로 응답합니다. 섹션, 동작, 항목의 id는 연결의 선언에서 오므로, 선언에 없는 조합이나 섹션 나열이 보여 주지 않는 항목은 어떤 동작도 실행되기 전에 잘못된 매개변수로 거부됩니다. 항목이 나열되는지 확인하려면 목록을 읽어야 하므로, 이 확인은 해당 섹션의 항목을 나열할 권한이 이미 있는 클라이언트에 대해서만 정책 결정 전에 실행되며, 그 밖의 클라이언트는 승인된 호출 안에서 거부되므로 거부 결과로 그 차이를 알 수 없습니다. 이 확인은 최대 100페이지만 읽습니다. 찾은 항목은 목록 길이와 무관하게 확인된 것으로 처리되고, 찾지 못한 채 읽지 않은 페이지가 남아 있을 때만 항목을 확인할 수 없었고 어떤 동작도 실행되지 않았다는 오류로 거부됩니다. 그런 항목을 없다고 보고하지는 않습니다. 동작의 분류는 그 동작을 선언한 드라이버의 것이므로 `run_root_section_action`은 고정된 분류를 갖지 않습니다. 정책 엔진, 승인 흐름, 감사 행은 모두 드라이버가 선언한 분류를 보며, 읽기 전용 프로필에서 `read`보다 높은 동작은 `connection_read_only`로 거부됩니다. 기본 제공 정책에 이 세 도구가 포함되어 있으므로, 읽기 전용 역할은 섹션을 나열하고 읽기로 선언된 동작만 실행할 수 있습니다.

드라이버가 `select_data`, `count_records`, `aggregate_data` 또는 `describe_object` 호출을 실패시켰고 조회한 데이터베이스나 스키마의 메타데이터에 해당 테이블이나 컬렉션이 나열되어 있지 않으면, 오류는 이름을 어디에서 찾았는지 알려 주고 나열된 이름 중 가장 비슷한 것을 보여 줍니다. 테이블이 존재하지 않을 수도 있고 연결에 접근 권한이 없을 수도 있으므로, 오류 문구는 "is not listed"(나열되지 않음)입니다. 호출에 `database`를 전달하지 않았고 서버가 둘 이상의 데이터베이스를 나열하면, 오류는 테이블이 다른 데이터베이스에 있을 수 있다는 내용을 덧붙입니다. 컬렉션이 아닌 테이블의 경우, `count_records`, `aggregate_data`, 그리고 실행 전에 확인하지 않는 엔진의 `select_data`(아래 참조)는 `where`나 `order_by`에 지정된 열에 대해서도 같은 방식으로 동작합니다. 힌트에는 클라이언트가 나열할 수 있는 이름만 포함됩니다. 테이블 이름에는 `list_tables`, 열 이름에는 `describe_object`, 데이터베이스 정보에는 `list_databases` 권한이 필요합니다. 드라이버의 원래 오류 텍스트는 끝에 그대로 유지됩니다. 이 조회는 드라이버가 호출을 실패시킨 뒤에만 실행되며, 이 메타데이터를 제공하지 않는 드라이버는 원래 오류를 반환합니다.

반면 `select_data`는 알 수 없는 따옴표 식별자를 문자열로 읽는 엔진에서는 실행하기 전에 열을 확인합니다. SQLite와 Turso가 그런 엔진으로, 철자가 틀린 열은 오류 대신 행을 반환하지 않습니다. 관계형 테이블과 `joins`가 있는 모든 호출에서, `columns`, `where`, `order_by`에 있는 이름 중 한정자가 없거나 해당 테이블로 한정된 이름은 문자 구성과 관계없이 모두 테이블의 열 메타데이터와 비교되며, SQLite처럼 ASCII 문자만 대소문자를 구분하지 않습니다. 나열되지 않은 열은 같은 힌트와 "The query was not run." 문구와 함께 거부되며, 쿼리는 실행되지 않습니다. 테이블과 뷰 이름은 ASCII 대소문자를 구분하지 않고 해석되며, 생성 열, 가상 테이블의 숨겨진 열, 그리고 엔진이 허용하는 곳의 `rowid`, `oid`, `_rowid_`는 나열된 것으로 간주됩니다. `describe_object` 권한이 없으면 거부 메시지에 다른 열 이름이 포함되지 않습니다. 드라이버에 해당 테이블의 열 메타데이터가 없으면 확인을 건너뛰고 호출은 이전처럼 실행되며, 중첩 경로와 다른 테이블로 한정된 이름은 엔진이 거부하므로 확인하지 않습니다. 비용은 호출이 열을 지정한 테이블마다 열 조회 한 번입니다. PostgreSQL, MySQL, MariaDB, SQL Server, ClickHouse, Trino, Presto, Redshift는 알 수 없는 열에서 실패하므로 확인 없이 실행되며, 실패하면 위에서 설명한 힌트가 붙습니다.

드라이버가 해당 테이블에 대해 선언한 의사 열(SQLite의 `rowid`, MySQL의 `_rowid`, PostgreSQL의 `ctid`와 `xmin` 등)은 나열된 것으로 간주되며 제안되지 않습니다. `joins`가 없는 호출이라도 `columns`에 의사 열을 지정하면 조인과 같은 방식으로 생성된 SELECT로 실행되어 값이 반환됩니다. PostgreSQL은 `ctid`를 `(0,1)` 같은 텍스트로, 나머지 시스템 열은 정수로 반환합니다. 이 SELECT는 일반 호출보다 허용하는 범위가 좁습니다. `where`에는 조인에서 허용하는 연산자만, 이름은 단순한 ASCII 식별자만 사용할 수 있고, 각 열은 한 번만 지정할 수 있으며, 정렬 방향은 `asc` 또는 `desc`여야 합니다. 실행 전에 확인하지 않는 엔진에서는 `columns`의 항목이 호출이 읽은 행에 없을 때만 열 조회 한 번으로 의사 열인지 확인합니다.

보류된 도구 (v1에서는 요청 시점에 명시적으로 거부됨):

- `estimate_query_cost`
- `get_execution_status`

### 저장된 차트

저장된 차트는 하나의 연결에 속합니다. 모든 차트 도구는 `connection_id`를 받으므로 해당 연결의 정책이 적용되며, 다른 연결의 차트는 존재하지 않는 차트와 똑같이 응답합니다.

- **읽기 쿼리만 허용합니다.** 차트는 새로 고칠 때마다 쿼리를 다시 실행하므로, `create_saved_chart`와 `update_saved_chart`는 연결의 쿼리 언어에서 `metadata`나 `read`로 분류되지 않는 쿼리를 거부합니다. 아무것도 저장되지 않습니다.
- **열은 인덱스입니다.** `x_column`과 `y_columns`는 쿼리 결과에서 0부터 시작하는 위치입니다. `y_columns`에는 각 열을 한 번만 지정하고 `x_column`은 넣지 않습니다.
- **버전.** `update_saved_chart`와 `delete_saved_chart`는 차트를 읽었을 때의 `updated_at`인 `base_version`을 받습니다. 그 이후에 차트가 바뀌었으면(예: 앱에서) 호출이 거부됩니다. 다시 읽고 재시도합니다.
- **다른 소스.** 컬렉션이나 메트릭 기반 차트는 나열, 읽기, 삭제, 이름 변경이 가능합니다. 생성하거나 다시 정의할 수 있는 것은 쿼리 차트뿐입니다.
- **헤드리스 서버.** 차트를 표시할 인터페이스가 없으므로 이 도구들을 나열하지도 실행하지도 않습니다.

## 5. 실행 클래스

정책은 두 수준에서 도구를 통제합니다: 도구 ID 자체와 실행 분류입니다. 정책은 자신이 다루는 도구를 나열하고, 각 실행 클래스에 하나의 결정을 부여합니다:

| 결정 | 해당 클래스의 호출에 일어나는 일 |
|------|------------------------------|
| Allow | 즉시 실행됩니다 |
| Ask | 사람을 기다립니다: 호출은 대기 중인 실행으로 큐에 들어가며 승인된 후에만 실행됩니다 |
| Deny | 거부됩니다 |

| 클래스 | 포함 범위 |
|-------|---------------|
| `metadata` | 스키마 검사 — 데이터베이스와 테이블 나열, 개체 설명 |
| `read` | 읽기 전용 쿼리 실행, 데이터 가져오기, 읽기 전용 미리보기 |
| `write` | 데이터를 수정하는 삽입, 업데이트 또는 스크립트 실행 |
| `destructive` | DELETE, DROP, TRUNCATE 및 기타 되돌릴 수 없는 작업 |
| `admin_safe` | 추가 스키마 변경, 인덱스 생성 같은 안전한 DDL 작업 |
| `admin` | 위험한 DDL 작업, 감사 내보내기, 특권 작업 |
| `admin_destructive` | 스키마 개체 삭제 같은 되돌릴 수 없는 관리 작업 |

`metadata`와 `read`는 읽기만 합니다. 나머지 다섯 클래스는 데이터나 스키마를 변경하며, 아래에서는 변경 클래스라고 부릅니다.

저장된 행이나 문서를 삭제하는 모든 구문은 `write`가 아니라 `destructive`입니다: SQL `DELETE`(CTE 안이나 `MERGE` 동작인 경우 포함), MongoDB `deleteOne`, `deleteMany` 및 이에 해당하는 작업, 그리고 Redis 명령 `DEL`, `UNLINK`, `GETDEL`, `HDEL`, `HGETDEL`, `SREM`, `ZREM`, `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `LREM`, `LTRIM`, `XDEL`, `XDELEX`, `XTRIM`, `JSON.DEL`, `XACKDEL`, `JSON.CLEAR`, `JSON.ARRTRIM`, `TS.DEL`, `CF.DEL`, `JSON.FORGET`. `LPOP`, `SPOP`, `ZPOPMIN` 같은 Redis pop 명령은 `write`로 유지됩니다. 기본 제공 Write 정책처럼 `write`는 다루지만 `destructive`는 다루지 않는 정책은 이를 거부합니다. SQL Server는 더 엄격합니다: `SELECT`나 `WITH`로 시작하지 않는 구문은 단순 `DELETE`를 포함해 `admin`으로 분류됩니다.

### 정책이 결합되는 방식

액터는 한 연결에서 직접 또는 역할을 통해 여러 정책을 가질 수 있습니다. 요청된 도구를 나열한 정책만 판단에 참여하며, 그중 가장 관대한 결정이 적용됩니다: Allow가 Ask보다, Ask가 Deny보다 우선합니다. 정책은 권한을 부여하는 것이며, Deny는 거부권이 아니라 권한이 없다는 뜻입니다. 따라서 어떤 정책이 한 클래스에 승인을 요구하더라도, 할당된 다른 정책이 이미 그 클래스를 허용한 액터는 막히지 않습니다. 한 클래스가 승인을 기다리게 하려면 액터에게 할당된 다른 어떤 정책도 그 클래스를 허용하지 않도록 하십시오.

### 승인 흐름

1. 에이전트가 정책이 Ask로 결정한 클래스의 도구를 호출합니다. 서버는 호출을 대기 중인 실행으로 큐에 넣고, outcome이 `pending`인 `mcp_authorize` 감사 이벤트를 기록하고, 오류가 아닌 일반 결과로 응답합니다. 그 구조화된 콘텐츠는 `{"code": "approval_required", "status": "pending", "pending_id": "...", "wait_tool": "wait_for_approval", ...}`이고 텍스트는 에이전트가 다음에 할 일을 알려 줍니다.
2. 사람이 DBFlux에서 호출을 승인하거나 거부합니다 (**워크스페이스 → 대기 중인 승인**). 서버와 앱은 `dbflux.db`를 통해 큐를 공유하므로, `dbflux mcp`가 큐에 넣은 호출이 앱에 나타납니다.
3. 에이전트가 `pending_id`로 `wait_for_approval`을 호출합니다. 공유 큐를 약 1초마다 다시 읽으며 최대 `timeout_secs`(기본 60, 최대 120) 동안 기다린 뒤 `approved`, `rejected`, `expired`, `still_pending`을 반환합니다. `still_pending`이면 에이전트가 다시 호출합니다. 대기 중인 호출은 같은 세션의 다른 호출을 막지 않습니다.
4. `approved` 이후 에이전트가 같은 도구를 같은 인수로 다시 호출합니다. 서버는 액터, 연결, 도구, 인수가 일치하는 승인을 찾아 소비하고 호출을 실행합니다. 그 호출의 `mcp_authorize` 이벤트는 outcome이 `success`이며 `details_json.pending_execution_id`에 사용된 승인을 기록합니다.

승인 하나는 호출 하나를 실행합니다. 호출을 다시 반복하면 새 요청이 큐에 들어가며, 인수를 바꿔도 마찬가지입니다. 거부된 호출은 절대 실행되지 않습니다. 승인은 호출이 큐에 들어간 지 24시간 후에 만료됩니다.

승인 큐는 액터별로 상한이 있습니다. 이미 대기 중이며 만료되지 않은 호출과 동일한(같은 액터, 연결, 도구, 인수) 호출을 요청하면 새 항목을 만들지 않고 그 대기 항목을 반환합니다. 한 액터는 대기 중이며 만료되지 않은 승인을 최대 20개까지 가질 수 있으며, 서로 다른 21번째 요청은 오류와 함께 거부되며, 오류 메시지는 액터별 대기 승인 한도 20개에 도달했으며 기존 항목을 처리하거나 만료를 기다리라고 안내합니다. 정책 Ask 경로에서는 거부가 outcome이 `failure`인 `mcp_authorize` 이벤트로 감사됩니다. 한도에 도달한 명시적 `request_execution` 호출은 outcome이 `failure`인 `mcp_tool_execute_failed` 이벤트로 감사됩니다. 만료된 항목은 한도에 포함되지 않습니다. 상한과 중복 제거는 각 런타임이 공유된 `dbflux.db`를 기준으로 적용하며 런타임 간에는 원자적이지 않습니다. 두 런타임이 동시에 큐를 읽으면 둘 다 항목을 추가할 수 있으므로, 한 액터가 일시적으로 대기 중인 승인 20개를 초과하거나 중복 항목을 가질 수 있습니다.

`wait_for_approval`은 `next_action`을 반환합니다: `approved`는 `repeat_identical_call`, `rejected`와 `expired`는 `do_not_retry`, `still_pending`은 `call_wait_for_approval_again`입니다. `get_pending_execution`도 찾을 수 없음 대신 같은 실제 상태(`approved`, `rejected`, `expired`)를 보고하지만, 에이전트는 폴링보다 `wait_for_approval`을 사용해야 합니다.

백그라운드 명령을 실행할 수 있는 에이전트는 `wait_for_approval`을 호출하는 대신 큐를 감시할 수 있습니다. `approval_required` 결과에는 바로 실행할 수 있는 `<dbflux> mcp approvals watch --pending-id <id>`인 `watch_command`가 들어 있습니다. 같은 `dbflux.db`를 약 1초마다 읽고, JSON 한 줄 `{"event": "approved" | "rejected" | "expired" | "not_found", "pending_id": ..., "tool_id": ..., "actor_id": ..., "connection_id": ..., "reason": ...}`(`reason`은 사유가 있는 거부에만)을 정확히 한 번 출력하고 `0`으로 종료합니다. `not_found`는 `1`로 종료합니다. `--timeout <secs>`를 주면 제때 결정되지 않았을 때 `{"event": "still_pending", "pending_id": ...}`를 출력하고 `124`로 종료합니다. `--pending-id`가 없으면 이벤트(`pending`, `approved`, `rejected`, `expired`)마다 한 줄씩 `--timeout`(종료 코드 `0`)까지 또는 무기한 스트리밍하며, 시작 시점에 이미 대기 중인 요청도 포함합니다. `--client-id <id>`는 해당 액터의 요청만 남깁니다. 스트림 모드는 이미 `pending`으로 알린 요청의 결정만 보고합니다. 한 번의 폴링(약 1초) 안에 생성되고 결정된 요청은 아무 줄도 출력하지 않으므로, 특정 요청을 따라가려면 `--pending-id`를 사용하세요. 모든 줄은 즉시 flush됩니다. `dbflux.db`를 열 수 없으면 명령은 stderr에 오류를 쓰고 0이 아닌 코드로 종료합니다. `dbflux mcp approvals watch --help`에 이벤트와 종료 코드가 나열됩니다.

`request_execution`은 호출을 명시적으로 큐에 넣으며, Ask 상태에서 도구를 호출한 것과 결과가 같습니다. `request_execution`, `list_pending_executions`, `get_pending_execution`, `wait_for_approval`은 큐 항목을 만들거나 읽기만 하므로, Ask 상태에서도 자신은 큐에 들어가지 않고 실행됩니다.

MCP 클라이언트는 절대 승인하거나 거부할 수 없습니다: `approve_execution`과 `reject_execution`은 정책과 관계없이 MCP로는 오류 코드 `self_approval_forbidden`과 함께 거부되며, 모든 시도가 감사됩니다. 대기 중인 실행은 DBFlux UI에서 사람만 처리합니다.

### 읽기 스크립트는 읽기 전용으로 실행됩니다

`execute_script`는 스크립트 본문에서 클래스를 도출합니다. 본문은 파일 확장자와 관계없이 스크립트를 실행하는 연결의 쿼리 언어로 분류되며. 스크립트는 자신을 분류한 바로 그 연결에서 실행됩니다. 해당 연결을 열 수 없으면 아무것도 실행되지 않습니다. 스크립트는 프로필의 언어만으로 분류되고, 그 클래스에 정책과 승인이 그대로 적용되며, 연결 오류는 실행이 허용된 클라이언트에게만 반환되고, 시도는 `execute_script` 이벤트로 감사됩니다. 이렇게 대기열에 등록된 승인은 연결이 동일하게 분류하는 실행에만 적용됩니다. `read` 또는 `metadata`로 분류된 스크립트는 읽기 전용 강제와 함께 실행됩니다: 드라이버는 데이터베이스 자체가 데이터 수정을 거부하는 세션에서 스크립트를 실행하며(MongoDB와 Redis에서는 표와 같이 DBFlux가 거부합니다), 호출은 `read` 또는 `metadata`로 통제되고 감사됩니다.

| 드라이버 | 세션을 읽기 전용으로 만드는 방법 |
|----------|----------------------------------|
| PostgreSQL, Redshift | `BEGIN READ ONLY`, 실행 후 롤백 |
| MySQL, MariaDB | `START TRANSACTION READ ONLY`, 실행 후 롤백. 실행 가능한 주석(`/*! */`, `/*M! */`)이나 `INTO`가 있는 스크립트, 또는 열린 트랜잭션이나 `LOCK TABLES` 잠금이 있을 수 있을 때 실행되는 스크립트는 읽기 전용으로 실행되지 않고 `write`로 통제됩니다 |
| SQLite | `PRAGMA query_only` |
| ClickHouse | 요청별 설정 `readonly = 2` |
| MongoDB | MongoDB에는 읽기 전용 세션이 없으므로 DBFlux가 작업마다 강제합니다: 모든 작업은 전송 전에 분류되며 스크립트 클래스(`read` 또는 `metadata`)보다 높으면 거부됩니다. `runCommand`, `adminCommand`, `$out` 또는 `$merge` 스테이지가 있는 `aggregate`도 포함됩니다. 변경 스트림과 DBFlux가 인식하지 못하는 작업도 거부됩니다 |
| Redis | Redis에는 읽기 전용 세션이 없으므로 DBFlux는 스크립트가 보내는 단일 명령을 전송하기 전에 서버가 `COMMAND INFO`에서 그 명령에 대해 보고하는 플래그로 검사합니다. 서버가 `readonly`로 표시하고(또는 `PING`, `ECHO`, `TIME`, `INFO`인 경우) `write`, `admin`, `blocking`, `pubsub`, `may_replicate`처럼 부수 효과를 나타내는 플래그를 보고하지 않을 때만 명령이 실행됩니다. `CONFIG`나 `OBJECT`처럼 하위 명령이 있는 명령은 하위 명령으로 판단하며, 이는 Redis 7 이상이 필요합니다. 트랜잭션, `SELECT`, 구독, 모든 스크립트 명령(`EVAL`, `EVALSHA`, `FCALL`과 그 `_RO` 형태), `PFCOUNT`, 모듈 명령, 서버가 설명하지 못하는 명령, 음수 개수를 지정한 `SRANDMEMBER`, `HRANDFIELD`, `ZRANDMEMBER`는 거부됩니다. 이는 가용성이 아니라 데이터를 보호합니다: `KEYS *` 같은 비용이 큰 읽기는 계속 실행되며, DBFlux는 Redis 읽기 시간 제한을 설정하지 않습니다 |

SQL Server, Turso, Trino, Presto, 외부 IPC 드라이버, DynamoDB, CloudWatch, InfluxDB는 읽기 전용을 강제할 수 없으며, Redis Cluster 연결과 `COMMAND INFO`에 응답하지 못하는 Redis 서버도 마찬가지입니다. 이러한 연결과, 세션에 이미 열린 트랜잭션이 있는 모든 연결에서는 스크립트가 `write`로 통제됩니다: 정책의 `write` 결정(Allow, Ask 또는 Deny)이 적용되고, 감사에는 `write`가 기록됩니다.

SQL Server와 InfluxDB에서는 텍스트를 어휘적으로 읽어 등급을 정하며, 판단할 수 없으면 거부하는 방식(fail closed)입니다. SQL Server에서 배치는 주석, 문자열, 따옴표 이름 밖에 다른 문 키워드, `INTO` 절, 부작용이 있는 함수가 없는 단일 `SELECT` 또는 `WITH` 문일 때만 `read`입니다. T-SQL은 문 사이에 `;`가 필요 없고 알 수 없는 첫 단어가 실패해도 배치의 나머지를 실행하기 때문입니다. `EXPLAIN`, `DESC`, `DESCRIBE`, `SHOW`는 T-SQL이 아니므로 `read`보다 높은 등급이 됩니다. InfluxDB에서는 `SELECT ... INTO`, `;` 뒤의 쓰기 또는 파괴적 문(이후의 읽기는 계속 읽기이며, 가장 위험한 문이 결정), 어떤 표기든 Flux `to()`, `host:` 인수, 순수 패키지 목록 밖의 Flux import가 `read`보다 높은 등급이 됩니다. 이 검사는 파서가 아니므로 호출되는 프로시저가 무엇을 하는지는 볼 수 없고, 문 키워드와 같은 이름의 열처럼 무해한 텍스트도 거부합니다. 데이터베이스 역할이 여전히 경계입니다.

데이터베이스는 세션 안의 데이터 수정을 막지만, PostgreSQL과 MySQL의 읽기 전용 트랜잭션에서도 변경할 수 있는 임시 테이블은 예외이며, 외부 효과가 있는 함수는 막지 않습니다. 예를 들어 PostgreSQL의 `dblink_exec`, `COPY ... TO PROGRAM`, `lo_export`, `pg_terminate_backend`, advisory lock, 그리고 MySQL의 `GET_LOCK`과 사용자 정의 함수가 그렇습니다. 읽기 전용 MCP 클라이언트의 경우 최소 권한 데이터베이스 자격 증명이 여전히 실제 경계입니다.

편집기의 자동 새로고침도 같은 강제를 사용합니다. 드라이버가 읽기 전용을 강제할 수 없는 연결에서는 자동 새로고침이 Manual로 돌아갑니다.

### `execute_script`가 실행할 수 없는 스크립트

`execute_script`는 데이터베이스 쿼리 언어로 작성된 스크립트만 실행합니다. 저장된 Lua, Python, Bash 스크립트는 `list_scripts`에 표시되고 `get_script`로 읽을 수 있지만, `execute_script`는 "Script language not supported for execution (only database queries)" 오류로 거부하며 아무것도 실행되지 않습니다. 이러한 스크립트는 DBFlux 편집기에서 실행하세요.

### 편집기 안전 설정은 적용되지 않습니다

위험 쿼리 설정(**Confirm dangerous queries**, **Require WHERE for DELETE/UPDATE**, **Always require preview**)은 DBFlux 편집기에 속합니다. MCP 서버는 General 수준, 드라이버별 재정의, 연결별 재정의 어디에서도 이 설정을 읽지 않습니다. MCP 호출은 위에서 설명한 정책과 승인 흐름으로만 통제됩니다. 파괴적인 문장이 사람의 승인을 기다리게 하려면 정책에서 `destructive`(또는 `admin_destructive`)의 결정을 Ask 또는 Deny로 설정하세요.

### 읽기 전용 연결

연결 관리자에서 연결 프로필의 **읽기 전용**이 켜져 있으면, 그 연결에서 `read` 클래스보다 높은 모든 호출이 오류 코드 `connection_read_only`로 거부됩니다. 이 검사는 정책보다 먼저 실행되므로 어떤 정책, 역할, 승인도 그 호출을 허용할 수 없습니다. `request_execution`은 거부되고, 설정을 켜기 전에 승인된 호출도 다시 호출하면 거부됩니다. 거부될 때마다 결과가 `failure`인 `mcp_authorize` 감사 이벤트가 기록됩니다.

위에서 설명했듯이 `execute_script`는 읽기 전용을 강제할 수 없는 드라이버에서 읽기 스크립트를 `write`로 다루므로, 그런 드라이버의 읽기 전용 연결에서는 이것도 거부됩니다. `select_data`, `count_records` 등 읽기 도구는 그대로 실행됩니다.

MCP 서버는 호출할 때마다 `dbflux.db`에서 이 설정을 읽으므로, GUI에서 바꾼 내용은 서버를 다시 시작하지 않아도 다음 호출부터 적용됩니다. 서버가 파일을 읽지 못하면 그 연결을 읽기 전용으로 취급합니다.

### 환경 안전 규칙

연결의 환경은 안전 규칙을 가질 수 있고, 연결은 더 엄격한 자체 규칙을 추가할 수 있습니다
([환경과 안전 규칙](ENVIRONMENTS.md) 참고). 서버는 호출할 때마다 읽기 전용 검사 직후,
정책보다 먼저 이를 확인합니다. 읽기와 메타데이터 호출은 영향을 받지 않습니다.
`read` 클래스보다 높은 호출은 다음과 같이 처리됩니다.

| 규칙 | 호출 결과 |
|------|-----------|
| **읽기 전용**, 또는 `destructive`, `admin`, `admin_destructive` 호출에 대한 **파괴적 작업 차단** | 오류 코드 `environment_rule_refused`로 거부됩니다. |
| **입력 확인 필요** | 오류 코드 `environment_requires_typed_confirmation`으로 거부됩니다. MCP 클라이언트는 확인을 입력할 수 없습니다. |
| **승인 필요** | 정책이 호출을 허용하더라도 위의 승인 흐름으로 강제됩니다. 사람이 승인하고 에이전트가 같은 호출을 반복해야만 실행됩니다. |
| **경고만** | 허용됩니다. 경고는 감사 이벤트에 기록됩니다. |

환경 규칙은 역할이나 정책을 완화하지 않습니다. 정책이 거부한 호출은 계속 거부됩니다.
거부될 때마다 결과가 `failure`인 `mcp_authorize` 감사 이벤트가 기록되며, 강제된 승인과 경고는
`details_json`에 환경과 함께 `environment_decision`(`require_approval` 또는 `warn`)을
기록합니다. **읽기 전용**과 마찬가지로 규칙은 호출할 때마다 `dbflux.db`에서 읽으므로 변경은
다음 호출부터 적용됩니다. 승인은 정확히 그 호출과 인수에만 적용됩니다. 승인은 `dbflux.db`에
저장되어 재시작 후에도 유지되며, 호출이 대기열에 들어간 지 24시간이 지나면 만료됩니다.
`dbflux.db`를 열 수 없으면 대기열이 메모리로 대체되어 프로세스가 닫힐 때 승인이 손실됩니다.

### 도구 호출 취소

MCP 클라이언트가 요청을 취소하면(`notifications/cancelled`) 서버는 데이터베이스가 허용하는 범위까지 도구 호출을 중지하며, 계속 실행 중인 작업을 중지했다고 응답하지 않습니다.

- **아직 아무것도 보내지 않음.** 문장이 데이터베이스에 도달하기 전에 취소된 호출은 아무것도 보내지 않고 `Cancelled before anything was sent to the database.`로 응답합니다.
- **읽기와 메타데이터.** 대부분의 읽기(`select_data`, `count_records`, 스키마 도구, `explain_query`)는 드라이버와 관계없이 모든 요청이 공유하는 연결에서 실행되므로, 취소하면 다른 요청의 문장이 중지될 수 있습니다. 따라서 데이터베이스가 끝낼 때까지 실행되고 호출은 그 결과를 반환합니다. 자체 격리 세션에서 실행되는 읽기(현재 DuckDB)만 드라이버의 쿼리 취소로 중지됩니다.
- **쓰기, DDL, 파괴적 호출, 쓰기 스크립트.** 문장을 보낸 뒤에는 되돌릴 수 없습니다. 해당 문장과 같은 작업의 남은 문장은 데이터베이스가 끝낼 때까지 실행되고, 호출은 그 결과를 반환합니다.

DBFlux 창이 열려 있으면 실행 중인 도구 호출이 백그라운드 작업 패널의 행으로도 표시되며, 그 행의 취소 버튼은 같은 규칙을 따릅니다. 아직 아무것도 보내지 않은 호출은 중지되고, 공유 연결을 쓰거나 되돌릴 수 없는 지점을 지난 호출은 취소할 수 없다고 답하며 그 이유가 행에 표시됩니다. 행은 취소를 요청한 때부터 프로세스가 취소 결과를 보고할 때까지 **취소 중**으로 표시되며, 프로세스가 멈추기를 거부할 호출도 마찬가지입니다. 프로세스가 거부한 취소(공유 연결, 되돌릴 수 없는 지점을 지난 호출, 전달하지 못한 요청)는 그 이유와 함께 행을 **실행 중**으로 되돌리고 호출은 계속 실행되며, 작업이 계속 실행되는 동안에는 **취소됨**으로 표시되지 않습니다.

실패한 도구 호출은 완료된 호출과 마찬가지로 끝난 지 약 1분 뒤 패널에서 저절로 사라지므로 에이전트의 오류가 패널에 쌓이지 않으며, 호출 기록은 감사 로그에 남습니다.

이 행은 최선의 노력(best effort)입니다. 열린 창이 등록을 수락할 때만 나타나고, 등록은 백그라운드로 전송되므로 매우 짧은 호출은 행이 나타나기 전에 끝날 수 있습니다. 어느 경우든 호출은 동일하게 실행되며, 행만 없습니다.

서버는 모든 취소의 결과를 로그에 남깁니다.

## 6. 내장 정책과 역할

세 개의 정책과 세 개의 역할은 변경할 수 없는 내장 항목으로 제공됩니다. 디스크에 무엇이 저장되어 있든 항상 존재하며, 삭제하거나 수정할 수 없습니다.

### 내장 정책

읽기는 기본으로 허용되며, 내장 정책이 부여하는 모든 변경 클래스는 승인을 요구합니다.

| ID | Allow | Ask | 범위 |
|----|-------|-----|-------|
| `builtin/read-only` | metadata, read | — | 모든 탐색 + 스키마 도구; 읽기 전용 쿼리와 미리보기 도구; 스크립트 나열/가져오기; 저장된 차트 나열/조회; 감사 읽기 도구 |
| `builtin/write` | metadata, read | write | 모든 읽기 전용 도구에 더해 저장된 차트 생성/수정, 쓰기 가능 스크립트와 요청/승인 제출 흐름 |
| `builtin/admin` | metadata, read | write, destructive, admin_safe, admin, admin_destructive | `approve_execution`과 `reject_execution`을 제외한 모든 표준 도구 |

내장 정책이 나열하지 않은 클래스는 거부됩니다.

### Ask 도입 이전에 만든 정책

Ask 결정이 생기기 전에는 정책이 클래스를 허용하는 것만 가능했으므로, 변경 클래스를 허용한 것이 승인 없이 실행하겠다는 명시적인 선택이었던 적은 없습니다. Ask를 도입한 저장소 마이그레이션(`034_cfg_tool_policy_approval_classes`)은 이에 맞춰 기존 사용자 지정 정책을 다시 씁니다: 허용되던 변경 클래스는 Ask가 되고, 허용되던 `metadata`나 `read` 클래스는 Allow로 유지되며, 허용되지 않던 클래스는 Deny로 유지됩니다. 에이전트가 다시 승인 없이 변경 호출을 실행하게 하려면 정책에서 **승인 없이 모두 허용**을 선택하십시오.

### 내장 역할

내장 역할은 `builtin/read-only`, `builtin/write`, `builtin/admin`의 세 가지입니다. 각 역할에는 동일한 ID의 정책이 할당됩니다.

내장 항목은 GUI 앱(`AppState`)과 MCP 서버(`dbflux_mcp_server::governance`의 `builtin_policies()` / `builtin_roles()` 루프) 양쪽에서 시작 시점에 주입됩니다. 디스크에 기록되는 일은 없습니다. 내장 항목을 삭제하려는 시도는 오류를 반환합니다.

대부분의 통합에서는 `builtin/read-only`로 시작하고, 쓰기 접근이 명시적으로 필요할 때만 `builtin/write`나 사용자 지정 정책으로 올립니다.

## 7. DBFlux GUI에서의 운영자 설정

MCP 서버를 시작하기 전에 DBFlux GUI에서 거버넌스를 구성합니다.

1. **설정 → MCP → 클라이언트 탭**
   - 각 AI 에이전트를 신뢰할 수 있는 클라이언트로 등록합니다 (안정적인 `client_id`, 사람이 읽을 수 있는 이름, 선택적인 발급자).
   - 클라이언트를 활성 상태로 표시합니다. 비활성 클라이언트는 첫 번째 권한 부여 게이트에서 거부됩니다.

2. **설정 → MCP → 역할 탭**
   - 내장 역할(`Read Only`, `Write`, `Admin`)은 목록 맨 위에 나타나며 삭제할 수 없습니다.
   - 다중 선택 드롭다운으로 여러 정책을 조합해 사용자 지정 역할을 만듭니다.

3. **설정 → MCP → 정책 탭**
   - 내장 정책은 목록 맨 위에 나타나며 수정할 수 없습니다.
   - 도구를 선택하고 각 실행 클래스에 Allow, Ask, Deny 중 하나를 골라 사용자 지정 정책을 만듭니다. 키보드로는 클래스 행에서 `enter`를 누르면 다음 결정으로 바뀝니다.
   - **승인 없이 모두 허용**은 모든 변경 클래스를 Allow로 설정합니다. 이후 에이전트는 `DROP DATABASE`를 포함한 모든 변경 호출을 묻지 않고 실행할 수 있습니다.

4. **연결 관리자 → MCP 탭**
   - 대상 연결에 대해 MCP를 활성화합니다.
   - 채워진 드롭다운에서 이 연결의 액터(신뢰할 수 있는 클라이언트), 역할, 정책을 선택합니다.

5. **워크스페이스 → 대기 중인 승인**
   - 정책이 승인으로 보낸 호출을 검토하고 승인하거나 거부합니다. 대기 중인 실행은 이곳에서만 처리됩니다.
   - 대기 중인 호출은 제목 표시줄 종 아이콘의 알림 센터에도 표시되며, 호출이 대기하는 동안 종에 강조색 배지가 붙습니다. 해당 행의 **검토**는 이 탭에서 그 호출을 엽니다. 팝오버 자체는 승인하거나 거부하지 않습니다.
   - 승인된 호출은 에이전트가 같은 인수로 다시 호출할 때 실행됩니다. 모든 결정은 감사 로그에 기록됩니다.

6. **워크스페이스 → 감사**
   - 액터/도구/결정/시간 범위로 필터링하고 CSV/JSON을 내보냅니다.

MCP 서버는 시작 시점에 이 설정들을 디스크에서 읽습니다. 서버가 실행 중인 동안 GUI에서 거버넌스 설정을 변경했다면 새 구성을 적용하도록 서버를 다시 시작하세요.

## 8. 저장되는 파일과 경로

DBFlux는 모든 상태를 단일 통합 SQLite 데이터베이스와 몇 개의 보조 디렉터리에 저장합니다. 경로는 `dirs`가 해석합니다 (Linux에서는 `XDG_*`, macOS에서는 `~/Library`).

일반적인 Linux 기본값:

| 경로 | 내용 |
|------|----------|
| `~/.local/share/dbflux/dbflux.db` | 통합 데이터베이스: 프로필, 인증, SSH 터널, 거버넌스, 감사 이벤트, 기록, 세션, UI 상태 |
| `~/.local/share/dbflux/sessions/` | 세션 복원과 복구를 위해 유지되는 임시 및 섀도 파일 |
| `~/.local/share/dbflux/scripts/` | 사용자가 작성한 스크립트 디렉터리 |

`dbflux.db` 데이터베이스에는 접두사가 붙은 스키마 아래에 모든 도메인 테이블이 들어 있습니다:

- `cfg_*` — 구성 (프로필, 인증, 거버넌스, 서비스, 훅, 드라이버)
- `st_*` — 상태 (세션, 쿼리 기록, UI 상태, 저장된 쿼리)
- `aud_audit_events` — 통합 감사 로그 (MCP 이벤트, 쿼리 이벤트, 연결, 훅, 스크립트)
- `sys_*` — 시스템 (마이그레이션, 레거시 가져오기 추적)

내장 정책과 역할은 시작 시점에 합성되며 디스크에 기록되지 않습니다.

테스트 시 주의: 실제 사용자 디렉터리를 사용하지 마세요. 격리된 실행을 위해 바이너리에 `--config-dir`을 전달하거나 `HOME`/`XDG_CONFIG_HOME`/`XDG_DATA_HOME`을 임시 경로로 설정하세요. `dbflux_audit::temp_sqlite_path(name)` 헬퍼는 감사 테스트용 격리 경로를 생성합니다.

## 9. Rust 통합 패턴

### 인프로세스 (GUI 앱, `AppState`)

```rust
// 신뢰할 수 있는 클라이언트를 등록합니다
state.upsert_mcp_trusted_client(TrustedClientDto {
    id: "agent-a".into(),
    name: "Agent A".into(),
    issuer: None,
    active: true,
})?;

// 연결에 대해 에이전트에 내장 역할을 할당합니다
state.save_mcp_connection_policy_assignment(ConnectionPolicyAssignmentDto {
    connection_id: connection_id.to_string(),
    assignments: vec![ConnectionPolicyAssignment {
        actor_id: "agent-a".into(),
        role_ids: vec!["builtin/read-only".into()],
        policy_ids: vec![],
    }],
})?;
```

### 삭제 전에 내장 ID 확인하기

```rust
if dbflux_mcp::is_builtin(id) {
    // 내장 정책과 역할은 수정하거나 삭제할 수 없습니다
}
```

### 권한 부여 호출 (MCP 서버가 내부적으로 사용)

```rust
use dbflux_mcp::server::authorization::{AuthorizationRequest, authorize_request};

let outcome = authorize_request(
    &trusted_clients,
    &policy_engine,
    &audit_service,
    &AuthorizationRequest {
        identity: RequestIdentity { client_id: "agent-a".into(), issuer: None },
        connection_id: connection_id.to_string(),
        tool_id: "select_data".to_string(),
        classification: ExecutionClassification::Read,
        mcp_enabled_for_connection: true,
        read_only_connection: false,
        correlation_id: None,
    },
    now_epoch_ms(),
)?;

if !outcome.allowed {
    // deny_code와 deny_reason이 이유를 설명합니다
}
```

`authorize_request`에는 승인 큐가 없습니다: Ask 결정은 `deny_code == Some("approval_required")`와 함께 허용되지 않은 결과로 돌아옵니다. MCP 서버는 대신 `McpRuntime::authorize_with_approval_mut`를 호출하며, 이 함수는 호출 인수를 전달해 Ask 결정을 큐에 넣거나 일치하는 승인을 소비해 호출을 실행시킵니다.

## 10. 통합 체크리스트

AI 클라이언트를 MCP 서버에 연결하기 전에:

- [ ] MCP 지원이 포함된 `dbflux` 빌드 (기본값으로 활성화되어 있거나 `--features mcp`로 활성화)
- [ ] DBFlux GUI에 신뢰할 수 있는 클라이언트가 등록되어 활성화되어 있음
- [ ] 바이너리에 전달한 `--client-id`가 등록된 클라이언트와 일치함
- [ ] 대상 연결에서 MCP가 활성화되어 있음
- [ ] 액터가 해당 연결에 대한 정책 할당을 보유함
- [ ] 정책이 에이전트가 사용할 도구를 포괄함
- [ ] 승인이 필요한 클래스를 Ask로 설정했고, 에이전트가 작업하는 동안 누군가 대기 중인 승인을 확인함

## 11. 테스트 위생

테스트 중 개발자 머신을 오염시키지 않으려면:

- `--config-dir`를 임시 디렉터리로 지정하거나 `HOME`/`XDG_CONFIG_HOME`/`XDG_DATA_HOME`을 설정합니다.
- 감사 테스트에는 임시 SQLite 경로를 사용합니다.
- 테스트 코드에서 `~/.config/dbflux`나 `~/.local/share/dbflux`를 읽거나 쓰지 않습니다.
- 내장 정책과 역할은 별도 설정 없이 사용할 수 있습니다 — 테스트 픽스처에 직접 삽입하지 않습니다.
- `dbflux_audit::temp_sqlite_path(name)` 헬퍼는 테스트마다 격리된 경로를 생성합니다.

## 12. 문제 해결

### 서버가 즉시 종료됨

- `--client-id` 인수가 없습니다.
- 설정 디렉터리에 접근할 수 없거나 생성할 수 없습니다.

### 신뢰할 수 없는 클라이언트로 요청이 거부됨

- 클라이언트가 존재하고 신뢰할 수 있는 클라이언트 목록에서 활성화되어 있는지 확인합니다.
- `--client-id`가 등록된 `id`와 정확히 일치하는지 확인합니다 (대소문자 구분).

### 연결에서 MCP가 활성화되지 않아 요청이 거부됨

- 대상 연결의 거버넌스 설정에서 MCP를 활성화합니다 (연결 관리자 → MCP 탭).
- 또는 모든 연결을 활성화하려면 설정에서 `mcp_enabled_by_default: true`를 지정합니다.

### 연결이 읽기 전용이라 요청이 거부됨

- 연결 프로필의 **읽기 전용**이 켜져 있습니다(연결 관리자 → 메인 탭 → 안전). 정책과 관계없이 그 연결에서는 `metadata`와 `read` 호출만 실행됩니다.
- 쓰기를 다시 허용하려면 설정을 끄세요. 다음 호출부터 변경 내용이 적용됩니다.

### 환경 규칙에 의해 요청이 거부됨

- 오류 코드는 `environment_rule_refused` 또는 `environment_requires_typed_confirmation`입니다. 연결의 환경(또는 연결 자체의 안전 규칙)이 **읽기 전용**이거나, 파괴적 작업을 차단하거나, 입력 확인을 요구합니다.
- **설정 → 환경** 또는 연결 관리자에서 규칙을 바꾸세요. 다음 호출부터 변경 내용이 적용됩니다. 위의 환경 안전 규칙을 참고하세요.

### 정책에 의해 거부됨

- 액터가 해당 연결 범위에 할당을 보유하는지 확인합니다.
- 도구 ID가 할당된 정책의 허용 도구에 포함되어 있는지 확인합니다.
- 정책이 해당 실행 클래스를 Deny가 아닌 Allow 또는 Ask로 결정하는지 확인합니다.
- `builtin/read-only`를 사용하는 경우 쓰기 도구(`create_script` 등)는 설계상 제외됩니다.

### 호출이 `approval_required`로 응답됨

- 정책이 호출의 클래스를 Ask로 결정했습니다. 이는 오류가 아닌 일반 결과이며 호출은 실행되지 않았습니다. **워크스페이스 → 대기 중인 승인**에서 `pending_id`가 가리키는 대기 중인 실행을 승인하면, 에이전트가 `wait_for_approval`로 이를 알게 되어 같은 인수로 호출을 반복합니다.
- 다른 인수로 호출을 반복하면 승인을 사용하지 않고 새 요청이 큐에 들어갑니다.
- 에이전트는 자신의 호출을 승인할 수 없습니다: `approve_execution`과 `reject_execution`은 MCP로는 항상 거부됩니다 (`self_approval_forbidden`).

### 감사 내보내기에 이벤트가 누락됨

- 필터(`actor_id`, `tool_id`, 시간 범위, 결정)가 지나치게 제한적이지 않은지 확인합니다.
- `export_audit_logs`는 `read` 실행 클래스로 분류됩니다.

### 정책이나 역할을 삭제할 수 없음

- 내장 ID(`builtin/read-only`, `builtin/write`, `builtin/admin`)는 삭제할 수 없습니다.
- 수정 가능한 변형이 필요하면 다른 ID로 사용자 지정 정책을 만듭니다.

### GUI에서 설정을 변경했지만 서버가 여전히 이전 값을 사용함

- MCP 서버 프로세스를 다시 시작합니다. 거버넌스는 시작 시 디스크에서 한 번 불러옵니다.
