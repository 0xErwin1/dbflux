# DBFlux 감사 시스템

DBFlux는 모든 중요한 작업을 SQLite에 저장된 통합 감사 트레일에 기록합니다. 여기에는 쿼리 실행, 연결 수명 주기, 훅 실행, 스크립트 실행, MCP 거버넌스 결정, 구성 변경이 포함됩니다.

## 저장 위치

모든 감사 이벤트는 통합 데이터베이스에 저장됩니다:

```
~/.local/share/dbflux/dbflux.db
```

테이블: `aud_audit_events`

같은 데이터베이스는 다른 모든 런타임 상태(프로필, 기록, 세션)도 저장합니다. 스키마는 `dbflux_storage/src/migrations/`의 마이그레이션 시스템이 관리합니다.

## 이벤트 구조

모든 감사 이벤트는 다음 필드를 가진 `EventRecord`(`dbflux_core/src/observability/types.rs`)입니다:

| 필드 | 타입 | 설명 |
|-------|------|-------------|
| `id` | `i64` | 삽입 시 자동 할당 |
| `ts_ms` | `i64` | 밀리초 단위 Unix 타임스탬프 |
| `level` | `EventSeverity` | `trace`, `debug`, `info`, `warn`, `error`, `fatal` |
| `category` | `EventCategory` | 이벤트의 도메인 (아래 참조) |
| `action` | `String` | 구체적인 작업 식별자 (예: `query_execute`) |
| `outcome` | `EventOutcome` | `success`, `failure`, `cancelled`, `pending` |
| `actor_type` | `EventActorType` | 이벤트를 트리거한 주체 |
| `actor_id` | `Option<String>` | 행위자의 신원 (MCP 클라이언트 ID, 훅 이름 등) |
| `source_id` | `EventSourceId` | 이벤트가 발생한 위치 |
| `connection_id` | `Option<String>` | 연결 프로필 ID |
| `database_name` | `Option<String>` | 대상 데이터베이스 이름 |
| `driver_id` | `Option<String>` | 드라이버 ID (예: `postgres`, `mongodb`) |
| `object_type` | `Option<String>` | 영향받은 개체의 타입 (예: `table`, `collection`) |
| `object_id` | `Option<String>` | 해당 개체의 ID/이름 |
| `summary` | `String` | 사람이 읽을 수 있는 설명 |
| `details_json` | `Option<String>` | JSON 개체 형태의 추가 구조화된 컨텍스트 |
| `error_code` | `Option<String>` | 실패 시 오류 코드 |
| `error_message` | `Option<String>` | 실패 시 오류 메시지 |
| `duration_ms` | `Option<i64>` | 밀리초 단위 실행 시간 |
| `session_id` | `Option<String>` | 세션 상관 관계 ID |
| `correlation_id` | `Option<String>` | 구성 요소 간 상관 관계 ID |

### `details_json`의 환경

연결이나 쿼리에 대한 이벤트는 연결의 환경을 `details_json`에 기록합니다.
`environment`(`development`, `staging`, `production` 또는 `custom:<id>`)와
`environment_name`입니다. 환경 안전 규칙이나 연결 자체의 규칙이 결과를 바꾼 경우에는
`environment_rule`(예: `read_only`)과 `environment_decision`(`warn`, `confirm_typed`,
`require_approval` 또는 `refuse`)도 포함됩니다. 환경이 없고 적용된 규칙도 없는 연결은
아무것도 추가하지 않습니다. [환경과 안전 규칙](ENVIRONMENTS.md#audit)을 참고하세요.

### 이벤트 카테고리

| 카테고리 | 문자열 | 수집 내용 |
|----------|--------|-----------------|
| `Query` | `query` | SQL 실행, MongoDB 쿼리, 스캔 작업 |
| `Connection` | `connection` | 연결, 연결 끊기, 재연결 수명 주기 |
| `Hook` | `hook` | PreConnect, PostConnect, PreDisconnect, PostDisconnect |
| `Script` | `script` | Lua, Python, Bash 스크립트 실행 |
| `Mcp` | `mcp` | AI 클라이언트 도구 호출과 정책 결정 |
| `Governance` | `governance` | 정책 평가 결과 |
| `Config` | `config` | 프로필 변경, 설정 수정 |
| `System` | `system` | 애플리케이션 시작, 패닉, 마이그레이션 |
| `ObjectStorage` | `object_storage` | 개체 스토리지 CRUD/변경 이벤트 (업로드, 다운로드, 삭제, presign, 이름 바꾸기, 버킷/폴더 만들기, 저장 후 편집) |
| `SecretStore` | `secret_store` | 시크릿 값 조회 (`secret_value_retrieved`, `secret_value_retrieve_failed`); 값 자체는 절대 기록되지 않음 |

### 행위자 타입

| 타입 | 문자열 | 의미 |
|------|--------|---------|
| `User` | `user` | DBFlux GUI를 사용하는 사람 |
| `System` | `system` | 백그라운드 시스템 작업 |
| `App` | `app` | 자율적으로 동작하는 애플리케이션 |
| `McpClient` | `mcp_client` | MCP 프로토콜을 통한 AI 에이전트 |
| `Hook` | `hook` | 수명 주기 훅 스크립트 |
| `Script` | `script` | 사용자가 작성한 스크립트 |

### 카테고리별 필수 필드

검증은 저장 전에 `AuditService::validate_event()`가 강제합니다:

| 카테고리 | `action` + `summary` 외에 필수인 필드 |
|----------|--------------------------------------|
| `Query` | `connection_id`, `driver_id`, `duration_ms` (실행 이벤트의 경우) |
| `Connection` | `connection_id` |
| `Hook` | `object_type`, `object_id`, `connection_id` |
| `Script` | `object_type`, `object_id` |
| `Mcp` | `actor_id`, `object_id` (도구 이름) |
| `Config` | `object_type`, `object_id` |
| `ObjectStorage` | `connection_id`, `object_type`, `object_id` |
| `SecretStore` | `connection_id`, `object_type` (저장소 id), `object_id` (시크릿 이름) |
| `Governance`, `System` | 추가 필드 없음 |

### MCP 실행 대상

아래 도구의 `mcp_tool_execute`, `mcp_tool_execute_failed`, `script_execute`, `script_execute_failed` 이벤트는 `content_count`와 함께 호출이 어떤 대상에 작용했는지를 `details_json`에 기록합니다. 실패한 실행에도 이 필드가 포함됩니다.

| 도구 | `details_json` 필드 |
|------|---------------------|
| `execute_script` | `path`(스크립트 루트 기준 상대 경로)와 `content_sha256`(실행된 스크립트 내용 그대로의 SHA-256) |
| `run_root_section_action` | `section_id`, `item_id`, `action_id` |

`content_sha256`은 64자 소문자 16진수 해시 그대로 기록됩니다. 아래의 마스킹은 이 키의 해당 값만 정확히 예외로 두므로 그대로 읽을 수 있고, 그 밖의 긴 16진수 문자열은 여전히 마스킹됩니다. 같은 해시는 사람이 `execute_script`에 대해 승인하는 내용의 일부이기도 합니다. 승인 후 스크립트를 수정하면 다음 호출은 새로운 대기 실행이 됩니다.

## 개인정보 및 마스킹

기본적으로 `AuditService`는 다음 설정으로 실행됩니다:

- **`redact_sensitive = true`**: `details_json`과 `error_message`의 민감한 값(비밀번호, 토큰, 연결 문자열)은 저장 전에 `[REDACTED]`로 대체됩니다.
- **`capture_query_text = false`**: 전체 쿼리 텍스트는 저장되지 않습니다. 대신 SHA256 지문과 원본 길이가 `query_length`와 함께 `[FINGERPRINT:<16-char-hex>]`로 저장됩니다. 이는 쿼리에 포함된 민감한 데이터가 감사 로그로 유출되는 것을 막습니다.
- **`max_detail_bytes = 65536`**: 저장소 비대화를 막기 위해 64 KiB보다 큰 페이로드는 거부됩니다.

이 설정은 런타임에 `AuditService::set_*()` 메서드로 변경할 수 있습니다. MCP 서버는 이 중 일부를 거버넌스 설정을 통해 노출합니다.

## 감사 뷰어

감사 뷰어는 DBFlux가 기록한 모든 것 — 쿼리, 연결, 훅, 스크립트, 구성 변경,
AI/MCP 거버넌스 결정 — 을 검토하는 단일한 장소입니다.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/audit/viewer-dark.webp">
  <img src="../images/audit/viewer-light.webp" alt="필터 표시줄 아래에 연결, 쿼리, 구성, 시작 이벤트가 나열된 감사 뷰어">
</picture>

### 열기

- 키보드: **Ctrl+Shift+A** (macOS는 **Cmd+Shift+A**).
- 명령 팔레트: **감사 뷰어 열기**.

감사 탭은 하나입니다; 다시 열면 기존 탭에 포커스가 맞춰집니다.

### 표시되는 내용

각 행은 타임스탬프, **심각도** 칩(ERROR/WARN/INFO), **카테고리** 칩, 요약을
표시합니다. 행을 펼치면 **카테고리, 결과, 행위자, 작업, 소요 시간, 요약**을 볼 수
있습니다.

카테고리 한눈에 보기:

| 카테고리 | 포함 범위 |
|----------|--------|
| **Query** | 쿼리 실행과 스캔. |
| **Connection** | 연결 / 연결 끊기 / 다시 연결. |
| **Hook** | 연결 훅 실행. |
| **Script** | Lua / Python / Bash 스크립트 실행. |
| **Mcp** | AI 클라이언트 도구 호출. |
| **Governance** | 정책 결정. |
| **Config** | 프로필과 설정 변경. |
| **System** | 시작, 마이그레이션, 내부 로그 이벤트. |
| **Object Storage** | 버킷 생성과 삭제, 그리고 개체 업로드, 다운로드, 이름 바꾸기, 삭제, 새 폴더, presigned URL, 저장한 편집. |

### 필터

도구 모음은 자유 텍스트 **검색**, **시간 범위**(대시보드와 같은 프리셋에 사용자
지정 추가), **타임스탬프 모드**(Local / UTC), 그리고 **수준**(Error/Warn/Info),
**카테고리**, **결과**(Success/Failure/Cancelled)의 다중 선택 필터를 제공합니다.
**지우기**는 이들을 재설정합니다.

행의 상황에 맞는 메뉴는 **행을 CSV로 복사**, **요약 복사**, 그리고 — 이벤트에 상관
관계 ID가 있을 때 — **상관 관계로 필터**를 추가합니다.

### 오류에서 감사 행까지 추적

수행한 작업이 실패하면 DBFlux는 **감사에서 보기** 작업이 포함된 토스트를
표시합니다. 클릭하면 해당 이벤트로 필터링된 감사 뷰어가 열립니다(토스트와 감사 행이
공유하는 상관 관계 ID로 일치). 오류는 제목 표시줄 종 아이콘의 알림 센터에도 남으며,
그 행에도 같은 **감사에서 보기** 작업이 있습니다. 상태 표시줄의 **오류 배지**는
최근 사용자 대면 실패로 미리 필터링된 뷰어를 엽니다.

### 내보내기

**내보내기** 버튼은 현재 표시된 이벤트를 확장 스키마(구조화된 세부 사항을 포함한
모든 필드)로 **CSV** 또는 **JSON**에 기록합니다. 저장 대화 상자에서 파일을 쓸
위치를 묻고 타임스탬프가 붙은 이름(`audit_export_20260923-140507.csv`)을
제안하므로, 두 번째 내보내기가 첫 번째 파일을 덮어쓰지 않습니다. 대화 상자를
취소하면 아무것도 기록하지 않습니다. 기본 파일 선택기를 사용할 수 없으면 다른
내보내기와 마찬가지로 `~/.local/share/dbflux/exports/`에 파일을 기록합니다.
성공 토스트는 기록된 이벤트 수와 위치를 알려줍니다.

### 보존

설정된 경우 보존 일정에 따라 오래된 이벤트를 제거할 수 있습니다([설정 →
감사](SETTINGS.md#감사) 참조). 감사 로그는 그 외의 경우 사용량에 따라 늘어나며,
다른 모든 것과 같은 `dbflux.db`에 위치합니다([데이터 및
개인정보](PRIVACY.md#감사-및-개인정보)).

## 감사 이벤트 보기

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/audit/event-details-dark.webp">
  <img src="../images/audit/event-details-light.webp" alt="작업, 행위자, 연결, 결정, 쿼리 지문이 보이도록 펼친 감사 이벤트">
</picture>

### DBFlux UI에서

위에서 설명한 [감사 뷰어](#감사-뷰어)는 다음을 지원합니다:

- 행위자, 도구/작업, 날짜 범위, 결정, 카테고리로 필터링
- 필터링된 결과를 CSV 또는 JSON으로 내보내기

같은 `AuditDocument` UI 셸은 드라이버가 일반 코어 추상화(`CollectionPresentation`, `CollectionChildInfo`, `EventStreamTarget`)를 통해 선언하는 드라이버 기반 외부 이벤트 스트림에도 재사용됩니다. UI는 그런 스트림을 열거나 렌더링하기 위해 구체적인 드라이버를 특별 취급해서는 안 됩니다.

### SQLite로 직접

데이터베이스는 표준 SQLite 파일입니다. 직접 쿼리할 수 있습니다:

```bash
sqlite3 ~/.local/share/dbflux/dbflux.db
```

유용한 쿼리:

```sql
-- 최근 24시간의 모든 이벤트
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, level, category, action, outcome, actor_id, summary
FROM aud_audit_events
WHERE ts_ms > (unixepoch('now') - 86400) * 1000
ORDER BY ts_ms DESC;

-- MCP 도구 호출만
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, actor_id, object_id as tool, outcome, summary
FROM aud_audit_events
WHERE category = 'mcp'
ORDER BY ts_ms DESC;

-- 실패한 모든 작업
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, category, action, actor_id, error_message
FROM aud_audit_events
WHERE outcome = 'failure'
ORDER BY ts_ms DESC
LIMIT 50;

-- 연결별 쿼리 이벤트
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, action, driver_id, duration_ms, summary
FROM aud_audit_events
WHERE category = 'query' AND connection_id = 'your-connection-id'
ORDER BY ts_ms DESC;

-- 카테고리와 결과별로 그룹화된 이벤트
SELECT category, outcome, count(*) as count
FROM aud_audit_events
GROUP BY category, outcome
ORDER BY category, outcome;
```

### MCP 도구로 (AI 클라이언트)

MCP 도구 표면은 세 가지 감사 도구를 노출합니다 (`read` 실행 클래스로 분류됨):

```
query_audit_logs    — 행위자, 도구, 날짜 범위, 결정으로 이벤트 필터링
get_audit_entry     — ID로 단일 이벤트 조회
export_audit_logs   — 필터링된 결과를 CSV 또는 JSON으로 내보내기
```

### Rust API로

```rust
use dbflux_audit::{AuditService, AuditQueryFilter, AuditExportFormat};

let service = AuditService::new_sqlite_default()?;

// 최근 이벤트 조회
let filter = AuditQueryFilter {
    category: Some("mcp".to_string()),
    start_epoch_ms: Some(start_ms),
    limit: Some(100),
    ..Default::default()
};
let events = service.query(&filter)?;

// CSV로 내보내기
let csv = service.export(&filter, AuditExportFormat::Csv)?;

// 확장 내보내기 (details_json 포함 모든 필드)
let json = service.export_extended(&filter, AuditExportFormat::Json)?;
```

## 감사 이벤트 생성

### 서비스 레이어에서

`EventSink` 트레이트를 사용합니다. 감사 이벤트를 발행하는 모든 컴포넌트는 `Arc<dyn EventSink>`를 받습니다:

```rust
use dbflux_core::observability::{
    EventOrigin, EventRecord, EventSink,
    types::{EventCategory, EventSeverity, EventOutcome},
    actions,
};

// 이벤트를 만듭니다
let event = EventRecord::new(
    now_epoch_ms(),
    EventSeverity::Info,
    EventCategory::Query,
    EventOutcome::Success,
)
.with_typed_action(actions::QUERY_EXECUTE)
.with_summary("SELECT executed on users table")
.with_actor_id("my-actor-id")
.with_origin(EventOrigin::local())
.with_connection_context("my-profile-id", "mydb", "postgres")
.with_object_ref("table", "users")
.with_duration_ms(42);

// 싱크를 통해 발행합니다 (생성자나 DI로 주입됨)
event_sink.record(event)?;
```

### 표준 액션 상수

액션 문자열은 `dbflux_core/src/observability/actions.rs`에 정의되어 있습니다. 문자열을 그대로 쓰는 대신 상수를 사용합니다:

| 상수 | 문자열 | 카테고리 |
|----------|--------|----------|
| `QUERY_EXECUTE` | `query_execute` | Query |
| `QUERY_EXECUTE_FAILED` | `query_execute_failed` | Query |
| `CONNECTION_CONNECT` | `connection_connect` | Connection |
| `CONNECTION_DISCONNECT` | `connection_disconnect` | Connection |
| `HOOK_EXECUTE` | `hook_execute` | Hook |
| `HOOK_EXECUTE_FAILED` | `hook_execute_failed` | Hook |
| `SCRIPT_EXECUTE` | `script_execute` | Script |
| `SCRIPT_EXECUTE_FAILED` | `script_execute_failed` | Script |
| `MCP_AUTHORIZE` | `mcp_authorize` | Mcp |
| `MCP_APPROVE_EXECUTION` | `mcp_approve_execution` | Mcp |
| `MCP_REJECT_EXECUTION` | `mcp_reject_execution` | Mcp |
| `MCP_TOOL_EXECUTE` | `mcp_tool_execute` | Mcp |
| `MCP_TOOL_EXECUTE_FAILED` | `mcp_tool_execute_failed` | Mcp |
| `SCHEMA_VIZ_OPEN` | `schema_viz_open` | Config |
| `SCHEMA_VIZ_CANCEL` | `schema_viz_cancel` | Config |
| `SCHEMA_VIZ_ERROR` | `schema_viz_error` | Config |
| `SCHEMA_VIZ_LAYOUT_CHANGE` | `schema_viz_layout_change` | Config |
| `SCHEMA_VIZ_EXPORT_DBML` | `schema_viz_export_dbml` | Config |
| `SCHEMA_VIZ_EXPORT_SQL` | `schema_viz_export_sql` | Config |
| `SYSTEM_PANIC` | `system_panic` | System |

### 필수 필드 체크리스트

`record()`를 호출하기 전에 다음을 확인합니다:

1. `action`이 설정되어 있고 비어 있지 않아야 합니다 (`actions`의 상수를 사용)
2. `summary`가 설정되어 있고 비어 있지 않아야 합니다 (사람이 읽을 수 있는 한 문장)
3. 카테고리별 필드가 존재해야 합니다 (위 표 참조)
4. `details_json`을 제공하는 경우 유효한 JSON 개체여야 합니다 — 배열이나 원시 값이 아님
5. `details_json`은 64 KiB 미만이어야 함

### 실패 이벤트

실패 시에는 outcome을 `EventOutcome::Failure`로 설정하고 `error_code`와 `error_message`를 채웁니다:

```rust
let event = EventRecord::new(ts_ms, EventSeverity::Error, EventCategory::Query, EventOutcome::Failure)
    .with_typed_action(actions::QUERY_EXECUTE_FAILED)
    .with_summary("Query failed: syntax error")
    .with_connection("profile-id", Some("mydb"), Some("postgres"))
    .with_error("42601", "syntax error at or near \"SELEC\"");
```

`error_message`는 민감한 패턴을 포함하면 마스킹됩니다. 안정적인 기계 판독 가능 오류 식별자에는 `error_code`를 사용합니다.

## 보존 및 제거

이벤트는 보존 정책에 따라 제거할 수 있습니다:

```rust
// 90일보다 오래된 이벤트를 500개씩 일괄 삭제
let stats = service.purge_old_events(90, 500)?;
println!("Deleted {} events in {} batches", stats.deleted_count, stats.batches);
```

제거는 긴 쓰기 트랜잭션을 피하기 위해 일괄 처리됩니다. 자동으로 실행되지 않으므로 예약된 백그라운드 작업이나 운영자 런북에 추가합니다.

제거는 해시 체인의 가장 오래된 행만 삭제하고 같은 트랜잭션에서 제거 앵커를 기록하므로, 검증은 계속 통과하며 제거 경계에서 시작합니다. [변조 증거](#변조-증거-해시-체인)를 참고하세요.

## 변조 증거 (해시 체인)

감사 로그는 해시 체인입니다. `aud_audit_events`의 행을 삭제, 수정, 재정렬하거나 삽입하면 탐지할 수 있습니다. 모든 행에는 세 개의 체인 열이 있습니다.

| 열 | 의미 |
|----|------|
| `chain_seq` | 1부터 시작하고 빈틈이 없는 체인 내 위치. 고유합니다. |
| `prev_hash` | `chain_seq - 1` 행의 `row_hash`(소문자 hex). 첫 행은 제네시스 앵커(0 64개)를 가리킵니다. |
| `row_hash` | 아래 정규 인코딩의 SHA-256(소문자 hex). |

### 정규 인코딩

`row_hash = SHA-256(인코딩)`이며, 인코딩은 JSON이 아닌 고정 바이트열이므로 키 순서나 텍스트 정규화가 개입하지 않습니다. 모든 정수는 big-endian입니다.

```
u64 length | "dbflux.audit.chain.v2"          도메인 태그
32 bytes   | prev_hash (hex의 원시 바이트)
i64        | chain_seq
u32        | 26 뒤따르는 열의 수
열마다 다음 순서로: id, actor_id, tool_id, decision, reason,
classification, duration_ms, created_at, created_at_epoch_ms, level, category,
action, outcome, actor_type, source_id, summary, connection_id, database_name,
driver_id, object_type, object_id, details_json, error_code, error_message,
session_id, correlation_id:
  0x00                          NULL
  0x01 | i64                    INTEGER
  0x02 | f64 bits               REAL
  0x03 | u64 length | bytes     TEXT (UTF-8)
  0x04 | u64 length | bytes     BLOB
```

해시는 SQLite가 저장한 값을 저장 클래스까지 그대로 포함하므로, 정수를 같은 숫자의 텍스트로 바꾸는 것도 수정입니다. `id`와 `chain_seq`도 포함하므로 행의 번호를 다시 매기거나 바꾸는 것도 수정입니다. 열 목록이나 인코딩을 바꾸려면 새 도메인 태그가 필요합니다.

### 체인에 포함되는 대상

- **새 행.** 모든 추가(`AuditService::record`, 패닉 훅, 모든 `EventSink` 호출자)는 하나의 `BEGIN IMMEDIATE` 트랜잭션에서 헤드를 읽고, 행을 삽입하고, 체인 열을 기록합니다. 한 프로세스든 여러 프로세스든 두 작성자가 체인을 갈라지게 할 수 없습니다. 두 번째 작성자는 첫 번째를 기다립니다. `chain_seq`의 고유 인덱스가 마지막 방어선입니다.
- **체인 이전에 있던 행.** 마이그레이션 057은 체인 열을 추가하고 어떤 행이 그보다 먼저 있었는지 기록합니다. 그 행들은 이후 `id` 순서로 제네시스 앵커부터 5,000행 단위 배치로 체인에 연결되며, 배치마다 짧은 쓰기 트랜잭션을 따로 사용합니다(큰 로그 업그레이드 참고). 이 해시는 체인에 연결된 이후 변경되지 않았음을 증명할 뿐, 그 이전에 무슨 일이 있었는지는 증명하지 못합니다. 독립 감사 저장소만 연 데이터베이스(마이그레이션 미실행)도 같은 방식으로 체인에 연결됩니다. 체인 열이 추가될 때 있던 행만 연결됩니다. 그 뒤에 나타난 체인 열 없는 행(예: 업그레이드 후 이전 DBFlux 빌드가 쓴 행)은 이후에 체인에 연결되지 않으며, 마이그레이션 057을 다시 실행해도 마찬가지입니다. 검증이 삽입된 행으로 보고합니다.
- **마스킹과 한도는 그대로입니다.** 해시는 저장된 값에 대해 계산됩니다. 마스킹 이후, 쿼리 텍스트 대신 지문을 사용하고 `details_json`을 64 KiB로 제한한 값입니다.

### 큰 로그 업그레이드

마이그레이션 057은 체인 열과 `aud_audit_chain_backfill`의 관리용 행만 추가하며 해시는 계산하지 않습니다. 그때 있던 행은 이후 `id` 순서로 5,000행 단위 배치로 체인에 연결됩니다. 배치마다 짧은 쓰기 트랜잭션을 따로 쓰고 배치 사이에 100 ms 간격을 두므로, 다른 프로세스의 작성자는 5초 busy timeout 뒤에 실패하는 대신 배치 사이에 잠금을 얻을 수 있습니다. 배치 하나는 한 번의 측정에서 약 0.15초가 걸렸습니다. 이는 상한이 아니라 표본이며, 작업이 진행 중일 때 들어온 감사 쓰기는 남은 모든 배치를 기다립니다(아래 참고). 행 1,000,000개에서 이 작업은 약 45초가 걸렸고, 측정된 가장 긴 잠금 대기는 스키마 단계의 0.5초였습니다.

이 작업은 재개할 수 있습니다. 중간에 멈춘 작업은 다음 시작 때 마무리되며, 어떤 프로세스든 다음 감사 쓰기가 남은 행을 먼저 체인에 연결한 뒤 이벤트를 저장하므로 이벤트는 체인 연결이 성공한 뒤에만 저장됩니다. 배치가 잠금 경합이 아닌 오류로 실패하면 추가는 그 오류를 반환하고 아무것도 저장하지 않으며, 다시 시도하지 않는 호출자는 이벤트를 기록하지 못한 것입니다. 작업이 진행 중인 동안(체인 열이 생긴 순간부터) `verify_chain`은 아직 체인에 연결되지 않은 행을 삽입된 행으로 보고하는 대신 `ChainVerifyError::BackfillInProgress`를 반환합니다. 끝난 뒤 다시 검증하세요. 제거와 비우기도 무언가를 삭제하기 전에 진행 중인 작업을 먼저 마무리하므로, 삭제되는 행은 체인에 연결되어 있고 앵커는 연결된 행에 놓입니다. 마이그레이션이 모두 적용된 데이터베이스를 여는 데에는 쓰기 잠금이 필요하지 않습니다. 단, 체인 연결 작업이 아직 남아 있으면 열기 과정이 배치별로 이를 마무리합니다. 데이터베이스가 잠겨 있을 때 감사 추가, 제거, 비우기는 쓰기 기한까지 다시 시도한 뒤 실패합니다. 기본값은 6초이며 `AuditRepository::with_write_deadline`으로 저장소마다 설정합니다. 연결의 5초 busy 타임아웃은 남은 시간으로 줄어들므로 쓰기는 기한 안에 커밋되거나 전혀 커밋되지 않으며, 더 긴 자체 제한 시간으로 쓰기를 기다리는 호출자는 포기한 뒤에 행이 커밋되는 일을 보지 않습니다. 데몬(`dbflux-server`의 운영자 채널과 MCP 데몬)은 쓰기에 6초를 허용하고 스토리지 계층에는 4초를 주므로, 완료되지 않았다고 보고하고 되돌린 복사, 승인, 잠금 해제는 이후에 감사 행을 받지 않습니다. 기다려야 하는 쓰기는 기다리기 시작할 때 무엇을 기다리는지 밝히는 경고를 한 번, 포기할 때 한 번 기록합니다.

### 보존과 앵커

`purge_old_events`는 체인의 가장 오래된 *접두부*만 삭제합니다. 기준 시각보다 새로운 첫 행에서 멈추며, 뒤쪽 행의 타임스탬프가 더 오래되었더라도 마찬가지입니다. 그렇게 남은 만료 행은 `PurgeStats::held_back`으로 셀 수 있으며(제거가 커밋된 뒤 집계에 실패하면 `None`), 체인에 연결된 행은 앞에 있는 행이 만료되면 삭제됩니다. 이후 제거에서 대상이 될 수 있는 것은 체인에 연결된 행뿐입니다. 이전 빌드가 쓴, 체인 열이 없는 만료 행은 집계되지만 선택되지 않으므로 `clear`로 삭제하세요(다운그레이드와 복구 참고). 제거는 보존 기간이 지나기 전에는 어떤 행도 삭제하지 않습니다.

같은 트랜잭션에서 마지막으로 삭제한 행(`anchor_seq`, `anchor_hash`)을 한 행짜리 테이블 `aud_audit_chain_anchor`에 기록하고, `category`가 `system`이고 액션이 `system_audit_purge`인 **체인 이벤트를 추가**합니다. 이 이벤트의 `details_json`에는 그 앵커(`anchor_seq`, `anchor_hash`)와 삭제한 행 수(`deleted`)가 들어 있습니다. 로그를 비우면 같은 방식으로 `system_audit_clear`를 추가하고 앵커를 헤드로 이동하므로 이후 추가가 체인을 이어 갑니다. 아무것도 삭제하지 않은 제거는 아무것도 추가하지 않으며, 일괄 제거는 일괄마다 이벤트 하나를 추가하므로 `batch_size`가 크면 이벤트가 적게 기록됩니다. 제거는 아무것도 삭제하기 전에 앵커가 될 마지막 삭제 대상 행을 확인합니다. 해시 형식이 올바르고 열과 일치해야 하며, 다음 행이 그 해시에서 이어져야 합니다. 그렇지 않으면 검증 오류로 중단하고 행과 앵커를 그대로 두므로 `verify_chain`이 손상을 계속 보고합니다.

검증은 저장된 앵커에서 시작하며, 그 앵커가 뒷받침되어야 합니다. 마지막 체인 제거/비우기 이벤트가 지명한 앵커와 같아야 하고, 이벤트가 없으면 제네시스 앵커여야 합니다. 이러한 이벤트 없이 직접 쓰기로 이동한 앵커는 `anchor_unbacked`로 보고됩니다. 형식이 잘못되었거나, 자신보다 앞서지 않는 앵커를 지명하거나, 이전 이벤트보다 오래된 앵커를 지명하는 이벤트는 `anchor_event_invalid`입니다. `verify_chain`은 뒷받침하는 이벤트의 시퀀스 번호를 `anchor_event_seq`로 반환합니다. 따라서 앵커를 옮기려면 추가가 필요하고, 추가는 헤드를 바꿉니다.

### 검증

```rust
use dbflux_audit::{AuditService, ChainVerifyError};

let head = service.chain_head()?;            // 데이터베이스 밖에 보관합니다

match service.verify_chain(Some(&head)) {
    Ok(verified) => println!(
        "rows {:?}..={:?} verified from anchor {}",
        verified.first_seq, verified.last_seq, verified.anchor.seq
    ),
    Err(ChainVerifyError::Broken(broken)) => {
        eprintln!("broken at seq {}: {:?}: {}", broken.seq, broken.kind, broken.detail)
    }
    Err(ChainVerifyError::BackfillInProgress) => println!("체인 연결 작업 진행 중. 끝난 뒤 다시 검증하세요"),
    Err(ChainVerifyError::Storage(error)) => return Err(error.into()),
}
```

`verify_chain`은 하나의 읽기 트랜잭션에서 전체 체인을 읽습니다. 별도의 연결(WAL 스냅샷)에서 실행되므로 긴 검증 중에도 추가가 기다리지 않습니다. 성공하면 검증한 범위를 반환합니다. 시작한 `anchor`(제네시스 앵커 또는 제거 경계. `anchor.seq`까지의 행은 제거되어 포함되지 않음), `first_seq`, `last_seq`, `verified_rows`, `head`, 호출자가 제공한 헤드와 비교했는지(`head_confirmed`), 그리고 체인이 시작된 적 없는 로그의 `unchained_rows`입니다. 실패하면 처음으로 깨진 시퀀스 번호와 이유를 반환합니다.

| 종류 | 의미 |
|------|------|
| `edited` | 저장된 열, `prev_hash` 또는 `row_hash`가 더 이상 해시와 일치하지 않거나, 행이 시퀀스 번호를 정수로 저장하지 않습니다. |
| `missing` | 시퀀스 번호가 없습니다. 행이 삭제되었습니다(처음, 중간, 또는 기록되지 않은 제거 경계). |
| `reordered` | 시퀀스 순서와 `id` 순서가 일치하지 않습니다. 행이 바뀌었거나 번호가 다시 매겨졌습니다. |
| `inserted` | 체인 열이 없거나 시퀀스 번호가 중복된 행입니다. 보고되는 `seq`는 `id` 기준으로 그 행이 차지하는 위치입니다. |
| `link_broken` | 행 자체는 일관되지만 다른 선행 행을 따릅니다. 이웃 행이 다시 쓰였습니다. |
| `truncated` | 체인이 호출자가 제공한 헤드보다 먼저 끝납니다. 끝부분이 삭제되었습니다. |
| `head_mismatch` | 제공된 헤드의 시퀀스 번호에 있는 행의 해시가 다릅니다. |
| `anchor_invalid` | 기록된 앵커가 정수 시퀀스 번호와 SHA-256 hex 다이제스트로 저장되어 있지 않습니다. |
| `anchor_unbacked` | 저장된 앵커가 마지막 제거/비우기 이벤트가 지명한 앵커가 아닙니다. 기록된 제거 없이 이동되었습니다. |
| `anchor_event_invalid` | 제거/비우기 이벤트의 형식이 잘못되었거나, 자신보다 앞서지 않는 앵커를 지명하거나, 이전 이벤트보다 오래된 앵커를 지명합니다. |
| `head_purged` | 제공된 헤드가 앵커보다 오래되어 확인할 수 없습니다. 변조가 아닙니다. |

분류는 최선의 추정이며, 믿을 수 있는 것은 처음 깨진 시퀀스 번호입니다. 이 검증을 실행하는 `dbflux-server` 명령은 후속 작업입니다. 그 전까지는 코드에서 `AuditService::verify_chain`을 호출하세요.

### 다운그레이드와 복구

체인 이전의 DBFlux 빌드는 체인 열 없이 행을 쓰고, 보존 제거도 타임스탬프로 행을 삭제합니다. 이전 빌드가 로그에 쓴 뒤에는 검증이 `inserted`(체인 열이 없는 행) 또는 `missing`(빈틈)을 보고하며, 이전 빌드가 이 로그에 썼을 수 있다고 알려 줍니다. 체인이 적용된 로그에 이전 빌드를 실행하지 마세요. 의도적으로 복구하려면 다음과 같이 합니다.

1. 증거를 보관합니다. `AuditService::export_extended`(JSON)에는 모든 행의 체인 열이 포함되고, `verify_chain`은 처음 깨진 시퀀스 번호를 알려 줍니다. 그 번호는 검증이 처음 실패를 발견한 위치일 뿐, 그 이전의 모든 행이 모든 검사를 통과했다는 증거가 아닙니다. 검증은 행을 먼저 확인하고 그다음에 앵커와 제공된 헤드를 확인하기 때문입니다. 그 번호 이전의 행은 내보내기로 다시 검증할 수 있습니다. 단 `tool_id`와 `decision`이 비어 있고 `action` 또는 `outcome`이 비어 있지 않은 레거시 행은 예외입니다. 내보내기는 이런 행을 투영한 값으로 보여 주므로 내보내기만으로는 `row_hash`를 다시 계산할 수 없습니다. 이 단계 전에 감사 이벤트를 쓰는 모든 프로세스(데스크톱 앱, `dbflux-server`, MCP 및 에이전트 프로세스)를 중지하고 대기 중인 쓰기가 끝나도록 한 뒤, 2단계가 끝날 때까지 중지 상태를 유지하세요. 백업과 `clear` 사이에 기록된 이벤트는 백업에도 새 로그에도 남지 않습니다. 다음 단계 전에 데이터베이스에서 `verify_chain`을 실행하고 SQLite 파일을 복사해 두세요.
2. 1단계처럼 데이터베이스를 다시 검증하고 백업한 뒤 `AuditRepository::clear`로 다시 앵커합니다. 제거는 체인 행만 삭제하므로 체인 행의 손상 너머로 재앵커할 수는 있지만, 이전 빌드가 체인 열 없이 쓴 행은 결코 삭제하지 못합니다. 그런 행에는 `clear`가 유일한 방법입니다. 행을 삭제하고 새 앵커를 지명하는 체인 `system_audit_clear` 이벤트를 추가하므로 재앵커 자체가 기록되고, 체인은 이전 헤드에서 이어집니다. 내보내지 않은 행은 사라집니다. 헤드 행의 해시를 읽을 수 없어 `clear`가 실패하면 롤백되고 아무것도 바뀌지 않습니다. 원본 파일은 증거로 보관하고 사본에서 작업하세요. 사본에서 SQL로 읽을 수 없는 해시를 가진 행과 그 뒤의 모든 행을 삭제한 다음 사본에 `clear`를 실행합니다. 그러면 새 앵커는 이전 헤드가 아니라 손상 직전의 행을 지명합니다. 이 방법은 삭제 후에도 체인 행이 남아 있는 사본에서만 쓸 수 있습니다. 남은 행이 없으면(유일하게 남은 행이 이동한 앵커를 뒷받침하는 제거 또는 비우기 이벤트인 경우) `clear`는 삭제할 것이 없어 이벤트를 쓰지 않고, 검증은 계속 `anchor_unbacked`를 보고합니다. 이 대안을 쓰지 마세요. 원본은 증거로 보관하고, `DELETE FROM aud_audit_events; DELETE FROM aud_audit_chain_anchor;`로 감사 행과 앵커를 지운 데이터베이스의 다른 사본에서 새 로그를 시작하세요. 그러면 체인은 다시 제네시스 앵커에서 시작합니다.

너무 부담스럽다면, 처음 깨진 시퀀스 번호부터는 검증되지 않은 로그로 취급하고 내보내기에서 다시 검증하되, 위에서 말한 레거시 행은 데이터베이스에서 검증하세요.

### 헤드 해시와 체인이 하지 못하는 것

해시 체인은 체인을 다시 계산할 수 없는 사람의 변조를 탐지합니다. **데이터베이스 파일에 쓸 수 있는 공격자는 막지 못합니다. 첫 변경 이후의 모든 행과 해시를 다시 쓸 수 있고, 그러면 체인은 검증을 통과합니다.** 외부 헤드는 이 틈을 줄입니다.

- **외부 헤드가 증명하는 것.** 이전에 기록해 데이터베이스 밖에 보관한 헤드(`chain_seq`, `row_hash`)를 `expected_head`로 전달하면, 그 헤드의 시퀀스 번호에서만 비교됩니다. 체인이 그 시퀀스 번호에 그 해시를 가지고 있음(남아 있는 행이거나, 제거나 비우기 이후에는 앵커 자체이며 원래 행이 남아 있을 필요는 없습니다)과, 앵커부터 그 헤드까지의 행이 수정되지 않고 순서대로 있음을 증명합니다. 기록된 헤드 이후의 행은 서로 일관되는지만 확인되며, 헤드는 그 뒤에 추가된 것을 아무것도 인증하지 않습니다. 앵커는 위에서 설명한 대로 기록된 제거/비우기 이벤트가 뒷받침합니다. 끝부분이 삭제되어 짧아진 체인은 `truncated`이지만, 기록된 헤드 이전(헤드 포함)의 행에 대해서만 그렇습니다. 그 뒤에 추가되었다가 삭제된 행은 감지되지 않습니다.
- **증명하지 못하는 것.** 앵커 이전의 행이 아직 있는지는 증명하지 못합니다. 제거와 비우기는 일부러 그 행을 없앱니다. 해시를 다시 계산할 수 있는 작성자는 오래된 행을 삭제하고 새 앵커를 지명하는 위조 `system_audit_purge` 이벤트를 추가할 수 있으며, 그러면 체인은 검증을 통과합니다. 그 삭제는 조용하지 않습니다. 새 시퀀스 번호의 체인 이벤트이고 결과의 `anchor`와 `anchor_event_seq`가 이를 보여 주기 때문입니다. `anchor`를 헤드와 함께 기록하고, 직접 실행하지 않은 제거 없이 앵커가 이동했다면 경보로 취급하세요.
- **잘린 끝부분은 단독으로 검증을 통과합니다.** `expected_head`가 없으면 최신 행을 삭제해도 내부적으로 일관된 더 짧은 체인이 남습니다.
- **외부 앵커가 완화책입니다.** 헤드 해시를 주기적으로(제거 후마다, 매일, 또는 세션 종료 시) 데이터베이스 작성자가 다시 쓸 수 없는 곳(티켓, 보존 정책이 있는 오브젝트 스토어, 서명된 로그, 추가 전용 원격 저장소)으로 내보내세요. 기록된 헤드는 과거를 고정할 뿐, 그 이후에 추가된 행은 보호하지 않습니다.

헤드는 `AuditService::chain_head()` 또는 SQL로 읽습니다.

```sql
SELECT chain_seq, row_hash FROM aud_audit_events WHERE chain_seq IS NOT NULL
  ORDER BY chain_seq DESC LIMIT 1;
-- 로그가 비었거나 전부 제거된 경우:
SELECT anchor_seq, anchor_hash FROM aud_audit_chain_anchor WHERE id = 1;
-- 체인 행이 한 번도 없던 로그에서는 두 쿼리 모두 행이 없습니다. 이때 헤드는
-- 제네시스 지점, 즉 chain_seq 0과 0 64개입니다(chain_head()가 이를 반환합니다).
```

확장 내보내기(`AuditService::export_extended`, JSON 및 CSV)에는 모든 행의 `chain_seq`, `prev_hash`, `row_hash`가 포함되므로 `chain_seq`가 가장 큰 내보낸 행은 내보내기가 완전할 때만(필터, 제한, 페이지 나누기가 없을 때) 헤드입니다. 이 중 하나라도 있으면 가장 최근 행이 빠질 수 있습니다(타임스탬프가 가장 최신인 행이 기준이 아닙니다. 행의 `created_at_epoch_ms`는 어떤 값이든 될 수 있습니다). 믿을 수 있는 출처는 `AuditService::chain_head()`이며, 내보내기 방식에 의존하지 않습니다. 기본 내보내기에는 없습니다. 내보내기는 비어 있는 레거시 `tool_id`나 `decision`을 투영한 값으로 보여 주므로, 그런 행은 데이터베이스에서만 다시 해시할 수 있습니다. 내보내기는 가장 오래된 행부터 순서대로 나옵니다. 체인 열에 체인이 쓰는 것과 다른 저장소 클래스의 값이 들어 있는 행도 내보내지며, 해당 필드는 비고 `chain_metadata_malformed`가 설정됩니다(CSV에서는 열, JSON에서는 참일 때만 나타나는 키). 그래서 `verify_chain`이 보고하는 손상이 있어도 증거 내보내기는 계속 동작합니다. 단순 조회는 체인 열을 읽지 않습니다.

검증은 제거가 삭제해야 할 행만 삭제했는지도 증명할 수 없습니다. 앵커는 마지막으로 삭제한 행의 저장된 해시를 그대로 가져옵니다.

## Tracing 감사 브리지

Tracing 브리지는 모든 DBFlux 크레이트에서 `log::*!`와 `tracing::*!` 매크로가 발행하는 구조화된 이벤트를 캡처하여, 호출 지점을 수정할 필요 없이 동일한 `aud_audit_events` 테이블에 기록합니다.

### 이벤트 흐름

```mermaid
flowchart TD
    LOG["log::warn!(...)"] --> BRIDGE["LogTracer (tracing-log)"]
    BRIDGE --> EVENT["tracing event"]
    TRACING["tracing::info!(...)"] --> EVENT
    EVENT --> LAYER["AuditLayer::on_event"]
    LAYER -->|레벨 게이트 + 재귀 가드| CHANNEL["bounded mpsc::sync_channel (512)"]
    CHANNEL --> DRAIN["드레인 스레드"]
    DRAIN -->|AuditService::record| TABLE[("aud_audit_events (SQLite)")]
```

### 브리지가 허용하는 카테고리

브리지를 통해 캡처된 모든 이벤트에는 `System` 카테고리가 부여됩니다. 이것은 V1에서 내린 결정입니다: 자유 형식의 로그 이벤트는 다른 카테고리가 요구하는 구조화된 필드(`connection_id`, `object_type`, `object_id`)를 담고 있지 않으므로, 이를 `Connection`이나 `Config`로 라우팅하면 `validate_event`가 거부하게 됩니다. `dbflux_core/src/observability/tracing_bridge/category.rs`의 `PREFIX_CATEGORY_MAP`은 문서화 목적으로 모듈 접두사를 의도된 카테고리에 매핑하지만, 런타임에는 해석된 모든 카테고리가 `System`으로 강제됩니다.

### 캡처 임계값

설정된 `log_capture_min_level` 이상의 이벤트만 감사 저장소에 기록됩니다. `TRACE`와 `DEBUG`는 하드 필터링됩니다 — 설정된 임계값과 무관하게 기록되지 않습니다.

임계값은 `Arc<AtomicU8>`에 `u8` 서수로 저장되며, subscriber를 다시 초기화하지 않고 갱신됩니다. 매핑은 다음과 같습니다:

| 심각도 | 서수 |
|----------|---------|
| Trace    | 0       |
| Debug    | 1       |
| Info     | 2       |
| Warn     | 3       |
| Error    | 4       |

기본 임계값은 `Info`(서수 2)입니다.

### 임계값 설정

DBFlux UI에서: **설정 → 감사 → 로그 캡처 → 최소 레벨** 드롭다운. 레벨을 선택하고 저장을 누르면 `cfg_audit_settings.log_capture_min_level`에 저장되고(마이그레이션 014에서 추가된 열) 브리지에 원자적으로 적용됩니다 — 재시작이 필요 없습니다.

SQLite에서 직접:

```sql
UPDATE cfg_audit_settings SET log_capture_min_level = 'warn';
```

유효한 값: `trace`, `debug`, `info`, `warn`, `error`.

### 드롭 카운터

bounded 채널이 가득 차면(기본 512개 이벤트, `BridgeConfig::queue_capacity`로 설정 가능) 브리지는 블록하는 대신 들어오는 이벤트를 버리고 `Arc<AtomicU64>` 드롭 카운터를 증가시킵니다. 이를 통해 감사 경로가 애플리케이션 코드에 역압(backpressure)을 유발하지 않습니다. 현재 드롭 수는 `BridgeHandle::drop_count()`로 접근할 수 있고 관측성을 위해 `AuditService::dropped_log_event_count()`로 노출되지만, V1에서는 저장되지 않고 UI에도 표시되지 않습니다.

### 시작 구간

프로세스 시작과 싱크 설치 사이에는 짧은 간격이 있으며, 이 동안 이벤트는 드레인 채널로 캡처되지만 아직 SQLite로 플러시되지 않습니다 — 싱크는 `AppState`가 만들어지고 첫 감사 설정 읽기가 끝난 뒤에 설치됩니다. 이 구간에서 처리 중이던 이벤트는 bounded 채널에 보관되고 싱크가 설치되면 전달됩니다. 시작 구간 동안 채널이 가득 차면 이벤트는 버려지고 집계됩니다.

### 재귀 가드

`dbflux_core::observability::tracing_bridge`에서 발행되는 이벤트는 브리지 진단이 자기 자신으로 되먹임되는 피드백 루프를 막기 위해 브리지에서 제외됩니다. 이는 `AuditLayer::on_event`에서 검사하는 `BRIDGE_INTERNAL_TARGET` 상수로 강제됩니다.

### 대상 허용 목록

`target`이 `dbflux`로 시작하는 이벤트만 감사 저장소로 미러링됩니다. `gpui`, `blade_graphics`, `naga`, `wgpu`, `hyper`, `tokio` 같은 업스트림 의존성은 장황한 `INFO` 수준의 trace(렌더 루프 텍스처와 버퍼 수명 주기, surface present mode, HTTP 요청 수명 주기 등)를 발행하는데, 이를 그대로 두면 사후 진단에 아무 가치가 없는 운영 노이즈로 감사 로그가 뒤덮입니다.

이 이벤트들은 여전히 fmt 레이어를 흐르며 `RUST_LOG` 설정에 따라 stderr(또는 로그 파일)에 표시됩니다. 이 게이트는 `layer.rs`의 `passes_target_gate`에 있으며 레코드 생성 전에 실행됩니다.

`dbflux`가 아닌 소스에서 발생한 이벤트를 감사하려면, 발행을 dbflux 모듈 안에 넣고 dbflux target으로 다시 발행합니다 — 브리지는 의도적으로 업스트림 target을 통과시키지 않습니다.

### 이름 있는 Tracing 필드

브리지는 tracing 이벤트에서 다음 이름 있는 필드를 인식하여 `EventRecord` 필드로 매핑합니다:

| Tracing 필드 | `EventRecord` 필드 |
|---------------|---------------------|
| `message` | `summary` |
| `category` | `category` (`System`으로 강제됨) |

`actor_type`, `actor_id`, `connection_id`, `database_name`, `driver_id`, `action`, `outcome`, `details_json` 필드도 마찬가지로 인식되며 같은 이름의 `EventRecord` 필드로 매핑됩니다.

알 수 없는 필드는 JSON 개체로 `details_json`에 누적됩니다. 메시지가 512자를 넘으면 `…`로 잘리고 전체 메시지는 `details_json["message"]`에 저장됩니다.

브리지는 또한 `correlation_id`를 (`details_json`이 아니라) `EventRecord.correlation_id`로 직접 매핑하여, 사용자 대면 오류 토스트와 그에 해당하는 감사 레코드 사이의 컴포넌트 간 상관 관계 추적을 가능하게 합니다.

### 사용자 대면 오류 이벤트

사용자 대면 오류(저장소 실패, 드라이버 오류, 네트워크 문제, 설정 저장 실패)는 `dbflux_ui_base::user_error`의 `report_error` / `report_error_async`를 통해 보고됩니다. 각 호출은 브리지를 흐르는 tracing 이벤트를 발행하고 토스트 알림도 띄웁니다.

tracing 이벤트의 모양:

| Tracing 필드 | 값 |
|---------------|-------|
| `target` | `dbflux_ui::user_error` |
| `action` | `user_error` |
| `outcome` | `failure` |
| `kind` | 문자열 형태의 `ErrorKind` (`storage`, `network`, `auth`, `hook`, `driver`, `user`, `config`) |
| `correlation_id` | 토스트와 감사 레코드를 잇는 UUID v7 |
| `message` | 토스트에 표시되는 사람이 읽을 수 있는 요약 |

`correlation_id` 필드는 `AuditFieldVisitor`가 추출하여 `EventRecord.correlation_id`에 넣습니다. 이 visitor는 `record_str`(Display sigil `%val`)과 `record_debug`(Debug sigil `?val`)을 모두 같은 `record_string_by_name` 디스패처로 보내므로, 앞으로 추가되는 새 타입 슬롯도 호출자가 어떤 sigil을 쓰든 모두 처리됩니다.

UI에서 감사 문서로 돌아오는 경로는 두 가지입니다:

- **토스트별 "감사에서 보기" 액션** — `OpenAuditRequested(Some(correlation_id))`를 발행합니다. 워크스페이스는 감사 문서를 열거나(또는 포커스하고) 일치하는 상관 관계 필터를 적용하여, 사용자가 토스트에 연결된 그 하나의 이벤트만 보게 합니다. `report_error`는 오류를 세션의 알림 센터(`AppStateEntity::notifications`)에도 기록하며, 그 행은 같은 이벤트를 통해 같은 작업을 제공합니다.
- **상태 표시줄 오류 배지 클릭** — `OpenAuditRequested(None)`을 발행합니다. 워크스페이스는 기본 사용자 오류 필터(최근 시간 범위의 `target = dbflux_ui::user_error`)로 감사 문서를 열어, 사용자가 최근의 모든 사용자 대면 실패를 훑어볼 수 있게 합니다.

두 이벤트 모두 `AppStateEntity::request_open_audit`를 통해 흐르므로 워크스페이스는 한 번만 구독합니다.

`EventSeverity`에서의 심각도 매핑:
- `EventSeverity::Info`와 `EventSeverity::Warn` — `WARN` 수준으로 발행; 스로틀 적용(심각도별 5토큰 버킷, 2초마다 1토큰 충전)
- `EventSeverity::Error`와 `EventSeverity::Fatal` — `ERROR` 수준으로 발행; 스로틀 우회

### 브리지 활성화

브리지는 `dbflux_core`를 `tracing-bridge` 기능과 함께 빌드하면 활성화됩니다(`dbflux`, `dbflux_mcp_server`에서는 기본 활성). 프로세스 시작 시 `init_tracing(BridgeConfig { .. })`을 한 번 호출합니다:

```rust
use dbflux_core::observability::tracing_bridge::{init_tracing, BridgeConfig, FmtWriter};

let handle = init_tracing(BridgeConfig {
    include_audit_layer: true,
    fmt_writer: FmtWriter::Stderr,
    env_filter_default: "info",
    ..BridgeConfig::default()
})?;

// 나중에 AuditService가 준비되면:
handle.install_sink(Arc::new(audit_service));
```

`dbflux_driver_host`는 `include_audit_layer: false`를 사용합니다. 드라이버 호스트 프로세스는 수명이 짧고 감사 SQLite 데이터베이스에 접근할 수 없기 때문입니다.

### 주요 파일

| 파일 | 역할 |
|------|------|
| `crates/dbflux_core/src/observability/tracing_bridge/mod.rs` | `init_tracing`, `BridgeHandle`, `BridgeConfig`, `LevelCode` |
| `crates/dbflux_core/src/observability/tracing_bridge/layer.rs` | `AuditLayer`, `AuditFieldVisitor`, 레벨 게이트 |
| `crates/dbflux_core/src/observability/tracing_bridge/category.rs` | `PREFIX_CATEGORY_MAP`, `resolve_category`, `BRIDGE_INTERNAL_TARGET` |
| `crates/dbflux_storage/src/migrations/mod_014_audit_settings_log_capture_min_level.rs` | `cfg_audit_settings`에 `log_capture_min_level` 열 추가 |

## 외부 감사 이벤트 발행 (RPC 드라이버 및 인증 제공자)

외부 RPC 드라이버(프로토콜 v1.2+)와 인증 제공자(프로토콜 v1.3+)는 중간 응답 프레임 형태로 감사 이벤트를 호스트에 되돌려 발행할 수 있습니다. 호스트는 `aud_audit_events`에 기록하기 전에 엄격한 정화를 적용합니다.

### 호스트 권한 정책

호스트가 식별, 상관 관계, 속도 제한 관련 필드를 모두 소유합니다. 외부 서비스는 자신의 식별 정보를 위조하거나 사용이 허가되지 않은 감사 카테고리를 주장할 수 없습니다.

| 필드 | 출처 |
|-------|--------|
| `actor_type` | 항상 `ExternalDriver` 또는 `ExternalAuthProvider` |
| `source_id` | 등록된 `socket_id`와 함께 항상 `ExternalDriver` / `ExternalAuthProvider` |
| `actor_id` | 항상 `rpc:<socket_id>` |
| `connection_id` | 세션 컨텍스트에서 호스트가 제공 (`None`일 수 있음) |
| `database_name` | 세션 컨텍스트에서 호스트가 제공 (`None`일 수 있음) |
| `driver_id` | 항상 `rpc:<socket_id>` |
| `correlation_id` | 호스트가 생성; 드라이버는 세션별 하나, 인증 제공자는 요청별 하나 |
| `ts_ms` | 서비스가 제공하지만 호스트 벽시계 시간과의 편차가 5분을 넘으면 보정됨 |

`correlation_id`는 구조적으로 호스트가 생성함이 보장됩니다. `AuditEventEmitDto`(IPC 페이로드 타입)에 `correlation_id` 필드가 없기 때문입니다. 외부 서비스는 이 값을 공급할 수 없습니다 — 이 필드는 받아서 검증으로 걸러내는 대신 설계 단계(ADR-3)에서 DTO에서 의도적으로 빠졌습니다. 그 결과 "드라이버 DTO가 위조된 correlation_id를 담고 호스트가 런타임에 이를 덮어쓰는" 시나리오는 타입 수준에서 불가능합니다; 저장되는 값은 항상 호스트의 correlation-id 할당 로직이 만듭니다.

### 카테고리 허용 목록

드라이버는 `Connection`, `Query`, `System` 이벤트를 발행할 수 있습니다. 인증 제공자는 `Connection` 이벤트만 발행할 수 있습니다. 허용되지 않은 카테고리를 담은 프레임은 조용히 버려집니다.

### 속도 제한

외부 서비스 각각(`socket_id` 기준)은 토큰 버킷으로 60초당 100개 이벤트로 제한됩니다. 한도를 넘긴 프레임은 버려지고 `AuditService::external_audit_dropped_count()`에 집계됩니다.

### 선택 플래그

- **드라이버**: 드라이버는 hello 응답에 `DriverCapability::AuditEmit`을 포함해야 합니다 (프로토콜 v1.2+). 이 기능을 알리지 않은 드라이버가 보낸 프레임은 조용히 버려집니다.
- **인증 제공자**: 제공자는 hello 응답에 `audit_emit_opt_in: true`를 설정해야 합니다 (프로토콜 v1.3+). 선택하지 않은 제공자가 보낸 프레임은 조용히 버려집니다.

### 발행되는 모든 프레임의 필수 필드

발행되는 `AuditEventEmitDto`는 비어 있지 않은 `action`과 `summary`를 가져야 합니다. 이 검사를 통과하지 못한 프레임은 조용히 버려집니다.

### 전송 메커니즘

발행된 프레임은 정상 응답 시퀀스 안에서 `done=false` 중간 프레임으로 도착합니다. 전송 계층(`dbflux_driver_ipc`의 `RpcClient`, `dbflux_ipc`의 `RpcAuthProvider::dispatch_request_loop`)이 호출자에게 닿기 전에 이를 가로챕니다. 호출자가 보는 것은 언제나 최종 프레임뿐입니다.

### 주요 파일

| 파일 | 역할 |
|------|------|
| `crates/dbflux_ipc/src/audit.rs` | `AuditEventEmitDto`, `ExternalAuditEmitter` 트레이트, `ExternalAuditSource` |
| `crates/dbflux_app/src/rpc_services/external_audit.rs` | `ExternalAuditSink`, 토큰 버킷 속도 제한기, 정화 파이프라인 |
| `crates/dbflux_driver_ipc/src/transport.rs` | `RpcClient::send_raw`가 드라이버 발행 프레임을 가로챔 |
| `crates/dbflux_ipc/src/auth_provider_client.rs` | `dispatch_request_loop`가 인증 제공자 발행 프레임을 가로챔 |

## 아키텍처

```
[서비스 레이어]
  |  EventSink 트레이트를 통해 EventRecord를 발행
  v
AuditService              (dbflux_audit/src/lib.rs)
  |  검증 → 쿼리 텍스트 지문화 → 민감 값 마스킹 → 크기 제한 적용
  v
SqliteAuditStore          (dbflux_audit/src/store/sqlite.rs)
  |  AuditRepository에 위임
  v
AuditRepository           (dbflux_storage/src/repositories/audit.rs)
  |  aud_audit_events에 삽입
  v
~/.local/share/dbflux/dbflux.db
```

주요 파일:

| 파일 | 역할 |
|------|------|
| `crates/dbflux_core/src/observability/types.rs` | `EventRecord`, 모든 열거형 타입 |
| `crates/dbflux_core/src/observability/actions.rs` | 표준 액션 문자열 상수 |
| `crates/dbflux_audit/src/lib.rs` | `AuditService` — 검증, 전처리, 기록 |
| `crates/dbflux_audit/src/query.rs` | `AuditQueryFilter` |
| `crates/dbflux_audit/src/export.rs` | CSV/JSON 내보내기 (기본 및 확장) |
| `crates/dbflux_audit/src/redaction.rs` | 민감 값 마스킹 로직 |
| `crates/dbflux_audit/src/purge.rs` | 보존 정책 기반 이벤트 제거 |
| `crates/dbflux_audit/src/store/sqlite.rs` | SQLite 저장소 어댑터 |
| `crates/dbflux_storage/src/repositories/audit.rs` | `AuditRepository` + `AuditEventDto` |
| `crates/dbflux_storage/src/repositories/audit_chain/` | 해시 체인: 정규 인코딩, 봉인, 제거 앵커, 검증 |
| `crates/dbflux_storage/src/migrations/mod_057_aud_audit_hash_chain.rs` | 체인 열, 앵커 테이블, 기존 행 체인 연결 |
