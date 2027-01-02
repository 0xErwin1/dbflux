# Driver RPC 프로토콜 명세

이 문서는 DBFlux가 로컬 IPC를 통해 RPC 서비스를 발견하고, 실행하고, 통신하는 방법을 정의합니다.

DBFlux는 현재 세 개의 런타임 서비스 패밀리를 활성화합니다:

- `RpcServiceKind::Driver` -> 런타임 데이터베이스 드라이버
- `RpcServiceKind::AuthProvider` -> 앱과 MCP 서버의 런타임 인증 프로바이더 레지스트리
- `RpcServiceKind::SecretProvider` -> 모든 연결의 값 리졸버에 등록되는 런타임 시크릿 프로바이더. [Secret Provider RPC Protocol](../SECRET_PROVIDER_RPC_PROTOCOL.md) 참고

## 진실의 원천

활성 드라이버 서비스의 경우 **서비스가 다음 항목의 단일 진실 공급원(source of truth)**입니다:

- 드라이버 종류 (`DbKind`)
- 드라이버 메타데이터 (`DriverMetadataDto`: 이름, 아이콘, 카테고리, 기능, 쿼리 언어 등)
- 연결 폼 정의 (`DriverFormDefDto`)

DBFlux는 실행 구성을 SQLite 기반의 서비스 구성에 저장합니다. RPC 서비스는 **설정 → RPC 서비스**에서 만들고 편집합니다.

## 통합 모델

앱 시작 시 DBFlux는 `~/.local/share/dbflux/dbflux.db`에서 구성된 RPC 서비스를 불러온 뒤, 각 서비스에 대해:

1. 저장된 서비스 디스크립터(`RpcServiceKind` 포함)를 조회합니다
2. `kind`에 따라 분기합니다
3. 서비스가 실행 중인지 확인하고, 필요하면 시작합니다
4. 패밀리별 `Hello` 핸드셰이크를 수행합니다
5. 서비스에서 런타임 메타데이터를 읽어 옵니다
6. 변환된 런타임 서비스를 적절한 인메모리 레지스트리에 등록합니다

한 단계라도 실패하면 시작을 중단하지 않고 해당 서비스만 건너뜁니다. 드라이버 실패가 인증 프로바이더를 망가뜨리지 않고, 인증 프로바이더 실패가 드라이버를 망가뜨리지도 않습니다.

중요한 동작:

- 서비스 구성은 시작 시점에 읽힙니다. RPC 서비스 설정을 변경한 후에는 DBFlux를 다시 시작하세요.
- `socket_id`는 있는 그대로 사용됩니다(DBFlux가 재작성하지 않습니다).
- 내부 레지스트리 키는 `rpc:<socket_id>`입니다.

## 전송

DBFlux는 `interprocess`를 통해 로컬 소켓을 사용합니다:

- **Linux**: 추상 네임스페이스 Unix 소켓 (`\0name`)
- **macOS**: `/tmp/` 아래의 Unix 소켓
- **Windows**: 네임드 파이프 (`\\.\pipe\...`)

메시지는 다음처럼 프레이밍됩니다:

- 4바이트 리틀 엔디안 길이 (`u32`)
- postcard 페이로드

최대 메시지 크기: `16 MiB`. 드라이버 RPC v1.14부터 이보다 큰 드라이버 응답은 조각으로 나누어 전송됩니다(아래 **더 큰 응답** 참조).

소켓 정리는 프로세스 종료/drop 시 자동으로 이루어집니다(`interprocess`가 제공합니다).

### 서비스 소켓의 소유자

소켓 이름은 예측 가능하고 Linux에서는 파일 권한이 없으므로 다른 로컬 사용자가 먼저 바인딩할 수 있습니다. Linux와 macOS에서 DBFlux는 인증 토큰을 포함해 무엇이든 쓰기 전에, 소켓에서 수신 대기 중인 프로세스의 소유자를 커널에 확인합니다. 그 소유자가 DBFlux를 실행하는 사용자가 아니거나 확인할 수 없으면, 오류와 함께 연결을 닫습니다. 드라이버, 인증 프로바이더, 시크릿 프로바이더, app-control 연결에 모두 적용됩니다.

- 외부에서 시작하는 서비스는 DBFlux와 같은 사용자로 실행하세요. `root`나 서비스 계정으로 실행되는 서비스는 거부됩니다.
- 시스템 서비스 관리자가 소켓 활성화한 소켓은 `root` 소유이므로 거부됩니다. 사용자 유닛을 사용하세요.
- Linux에서 DBFlux의 PID 네임스페이스에서 프로세스가 보이지 않는 서비스(예: DBFlux는 컨테이너에서 실행되고 서비스는 그렇지 않은 경우)나, 사용자가 DBFlux의 사용자 네임스페이스에 매핑되지 않은 서비스는 식별할 수 없어 거부됩니다.
- Windows 네임드 파이프는 확인하지 않습니다.

## 런타임 구성

기본 저장소: `~/.local/share/dbflux/dbflux.db` (`cfg_services`, `cfg_service_args`, `cfg_service_env`)

설정 UI: **설정 → RPC 서비스**

참고:

- `socket_id`는 필수입니다.
- `kind`는 `driver`와 `auth_provider`를 지원합니다.
- `command`는 선택 사항입니다.
  - `command`가 없고 `args`가 비어 있으면 DBFlux는 서비스가 이미 실행 중이라고 가정합니다.
  - `driver`의 경우 `command`가 없고 `args`가 비어 있지 않으면 DBFlux가 `dbflux-driver-host`를 실행합니다.
  - `auth_provider`의 경우 관리형 실행에는 명시적인 `command`가 필요합니다. DBFlux는 기본 호스트 바이너리를 가정하지 않습니다.
- `args`, `env`, `startup_timeout_ms`는 선택 사항입니다.
- DBFlux는 `rpc:<socket_id>` 형태의 내부 드라이버 레지스트리 키를 만듭니다.
- `driver` 서비스만 데이터베이스 드라이버로 등록됩니다.
- `auth_provider` 서비스는 인증 프로바이더 레지스트리에만 등록되며 `rpc:<socket_id>` 드라이버 식별자를 받지 않습니다.

## 핸드셰이크 계약

DBFlux가 먼저 연결한 뒤 `Hello`를 보냅니다.

현재 활성 드라이버 RPC API 패밀리는 `driver_rpc`입니다. 현재의 전용 드라이버 RPC 전송에서는 이 패밀리가 `Hello` 동안 와이어로 전송되는 대신 프로토콜 자체에 암묵적으로 포함됩니다. 호환성은 드라이버 RPC 엔드포인트와 선택된 프로토콜 메이저 버전으로 강제되며, 마이너 버전은 해당 메이저 라인 안에서 결정적으로 협상됩니다. v1.7까지의 마이너 버전은 추가 확장(additive)입니다. v1.8은 일부 기존 페이로드의 인코딩 방식을 바꾸는 와이어 형식 수정이며, 이전에 디코딩되던 모든 형태는 바이트 단위로 동일합니다(아래 **와이어 형식 수정** 참고). v1.9는 다시 추가 확장입니다. v1.10도 추가 확장입니다. 요청 변형 두 개를 덧붙이고 v1.9의 모든 페이로드는 바이트 단위로 그대로 둡니다(아래 **셀 SQL 표현식** 참고). v1.11은 추가 확장입니다. 객체 스토리지용 요청 변형 하나와 응답 변형 하나를 덧붙입니다(아래 **객체 스토리지** 참고). v1.12는 추가 확장입니다. 객체 내용을 위해 그 두 열거형에 변형을 덧붙입니다(아래 **객체 내용** 참고). v1.13은 추가 확장입니다. 시크릿 스토어를 위한 요청 변형 하나와 응답 변형 하나를 추가합니다(아래 **시크릿 스토어** 참조). v1.14는 추가 확장입니다. 한 프레임보다 큰 응답을 위한 응답 변형 하나를 추가합니다(아래 **더 큰 응답** 참조).

클라이언트 요청:

```rust
DriverRequestBody::Hello(DriverHelloRequest {
    client_name: "dbflux_driver_ipc".to_string(),
    client_version: "<version>".to_string(),
    supported_versions: vec![
        ProtocolVersion::new(1, 0),
        ProtocolVersion::new(1, 1),
        ProtocolVersion::new(1, 2),
        ProtocolVersion::new(1, 3),
        ProtocolVersion::new(1, 4),
        ProtocolVersion::new(1, 5),
        ProtocolVersion::new(1, 6),
        ProtocolVersion::new(1, 7),
        ProtocolVersion::new(1, 8),
        ProtocolVersion::new(1, 9),
        ProtocolVersion::new(1, 10),
        ProtocolVersion::new(1, 11),
    ],
    requested_capabilities: vec![
        DriverCapability::Cancellation,
        DriverCapability::ChunkedResults,
        DriverCapability::SchemaIntrospection,
        DriverCapability::MultiDatabase,
    ],
})
```

서버 응답에는 다음이 포함되어야 합니다:

- `selected_version`
- `capabilities`
- `driver_kind`
- `driver_metadata`
- `form_definition`

예시:

```rust
DriverResponseBody::Hello(DriverHelloResponse {
    server_name: "my-driver".to_string(),
    server_version: "1.0.0".to_string(),
    selected_version: DRIVER_RPC_VERSION,
    capabilities: vec![DriverCapability::SchemaIntrospection],
    driver_kind: DbKind::SQLite,
    driver_metadata: DriverMetadataDto {
        id: "my-driver".to_string(),
        display_name: "My Driver".to_string(),
        description: "External RPC driver".to_string(),
        category: DatabaseCategory::Relational,
        query_language: QueryLanguageDto::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE.bits(),
        default_port: None,
        uri_scheme: "mydriver".to_string(),
        icon: Icon::Database,
    },
    form_definition: DriverFormDefDto {
        tabs: vec![
            // ...
        ],
    },
})
```

호환되는 마이너 버전이 여러 개 겹치면 호스트는 서로가 공유하는 가장 높은 마이너 버전을 선택해야 합니다.

호환되는 버전이 없으면 `DriverRpcErrorCode::VersionMismatch`를 반환합니다.

`Hello` 이후의 모든 요청/응답 엔벨로프는 협상된 `selected_version`을 사용해야 합니다. 핸드셰이크 이후 다른 엔벨로프 버전을 받은 피어는 버전 불일치로 거부해야 합니다.

현재 검증 경계:

- DBFlux는 서비스별 API 패밀리/버전 메타데이터를 저장해 발견(discovery)과 향후 런타임 확장 지점(seam)에 대비합니다.
- 실제 드라이버 핸드셰이크는 현재 협상된 프로토콜 버전을 검증하지만, 드라이버 RPC 전송이 이미 패밀리 전용이므로 API 패밀리 문자열을 와이어로 전송하거나 별도로 재검증하지는 않습니다.

### 드라이버의 감사 이벤트 발행 (v1.2+)

`DriverCapability::AuditEmit`(driver RPC ≥ 1.2)을 광고하는 드라이버는 요청/응답 주기 동안 `EmitAuditEvent` 중간 프레임(`done=false`)을 보내 호스트 감사 로그에 기록할 수 있습니다. 호스트는 모든 이벤트를 `aud_audit_events`에 저장하기 전에 정제(sanitize)합니다.

허용되는 카테고리: `Connection`, `Query`, `System`. 그 외의 카테고리는 조용히 버려집니다.

호스트는 `AppState`에서 오는 신원 필드(`actor_type` → `ExternalDriver`, `actor_id`, `source_id`, `driver_id`, `correlation_id`)와 연결 컨텍스트를 덮어쓰고, `details_json`을 구성된 한도까지 자릅니다. 속도 제한은 인증 프로바이더와 공유됩니다: `socket_id`별로 60초마다 100개 이벤트이며, 초과분은 세션에 오류를 일으키지 않고 버려집니다. v1.2 미만으로 협상하거나 이 기능을 광고하지 않는 피어는 아무 이벤트도 보내지 않습니다. 전체 정제 계약은 [감사 § 외부 감사 이벤트 발행](AUDIT.md)을 참고하세요.

### 키-값 읽기 크기 게이트 (v1.3+)

`KeyGetRequest`는 `max_value_bytes: Option<u64>`를 담고 있으며, 이는 `KvGetKey` 호출이 전송할 수 있는 값 바이트의 선택적 상한입니다. `None`은 무제한을 뜻하며, v1.3 미만으로 협상하는 피어도 동일하게 동작합니다: 이 필드는 추가 확장(additive)이고 와이어 페이로드에 없을 때 `None`이 기본값이라, 오래된 드라이버와 호스트도 여전히 전체 값을 가져옵니다.

`KeyGetResult`는 `load_state: KeyLoadState`를 담고 있으며, `value`가 완전한 페이로드인지를 알려줍니다:

- `Loaded` — 전체 값을 가져왔습니다. 필드가 와이어 페이로드에 없을 때의 기본값입니다.
- `Truncated { returned_bytes, total_bytes }` — 값의 일부만 가져왔습니다(예: 컬렉션 타입에 대한 드라이버 쪽 항목 상한). 드라이버가 알고 있다면 `total_bytes`는 전체 크기입니다.
- `TooLarge { size_bytes, limit_bytes }` — `max_value_bytes`를 초과하여 값을 가져오지 않았습니다. `value`는 비어 있습니다.

두 필드 모두 기존 요청/응답 타입의 평범한 `#[serde(default)]` 구조체 필드이지 새 기능 플래그가 아닙니다: `Hello` 협상이 이를 게이트하지 않으며, `max_value_bytes`를 무시하는 드라이버는 단순히 항상 `Loaded`를 반환합니다.

### 대량 스키마 열 조회 (v1.4+)

`SchemaColumns { database, schema }`는 하나의 호출로 스키마 안의 모든 릴레이션의 열을 가져와 `SchemaColumns { columns: Vec<SchemaColumnInfo> }`로 응답하며, 각 항목은 평소의 `ColumnInfo` 옆에 자신의 `table_name`을 담고 있습니다. 호스트는 `SchemaIndexes` 및 `SchemaForeignKeys`와 정확히 같은 방식으로 이 요청을 연결의 `schema_columns` 확장 지점(seam)으로 전달합니다.

위의 v1.3 필드들과 달리 이 작업은 와이어상 추가 확장(additive)이 아닙니다: 프레임은 postcard로 인코딩되며, postcard는 열거형 변형(variant)에 이름이 아닌 varint 판별자 인덱스를 붙입니다. 따라서 `SchemaColumns`는 요청 열거형과 응답 열거형 양쪽 모두에서 마지막 v1.3 변형 뒤에 덧붙여집니다; 열거형 중간에 삽입하면 이후 모든 변형의 인덱스가 밀려나서, v1.3으로 협상한 피어가 밀려난 변형들을 잘못된 것으로 디코딩하고 프레임의 나머지 부분을 디코딩하지 못해 스트림이 어긋납니다. 클라이언트도 로컬에서 게이트합니다: `IpcConnection::schema_columns`는 `Hello`에서 선택된 버전을 검사하여 협상된 마이너가 1.4 미만이면 아무것도 보내지 않고 `DbError::NotSupported`를 반환하므로, 오래된 호스트는 새 변형을 전혀 받지 않습니다. 소비자는 이 오류를 트레이트 자체의 `NotSupported` 기본값과 동일하게 취급하며 테이블별 `table_details` 로드로 폴백합니다.

### 키 개수 (v1.5+)

`KvKeyCount { keyspace }`는 키스페이스의 키 개수를 요청하며(`None`은 세션의 현재 키스페이스를 뜻합니다) `KvKeyCountResult { count }`로 응답합니다. 호스트는 요청을 연결의 `KeyValueApi::key_count` 시임으로 전달합니다; 이를 구현하지 않은 드라이버는 트레이트의 `NotSupported` 기본값으로 응답하며, 이는 클라이언트에 `UnsupportedMethod`로 전달됩니다.

두 변형 모두 위에서 설명한 와이어 인덱스 이유로 각 열거형의 마지막 v1.4 변형 뒤에 덧붙여집니다. 클라이언트도 같은 방식으로 로컬에서 게이트합니다: 협상된 마이너가 1.5 미만이면 `IpcConnection::key_count`는 아무것도 보내지 않고 `DbError::NotSupported`를 반환합니다. 키 브라우저는 이 오류를 "전체 개수 없음"으로 취급하고 페이지 키 수만 표시합니다.

### 요청 행 제한 (v1.6+)

`Execute`와 `ExecuteWithHandle`은 편집기 행 제한인 `QueryRequestDto::limit`를 실을 수 있습니다. `QueryResultDto`에는 플래그를 담을 자리가 없으므로, 호스트는 `ExecuteResult`와 `ExecuteWithHandleResult` 대신 `ExecuteResultWithTruncation { result, rows_truncated }`와 `ExecuteWithHandleResultWithTruncation { handle_id, result, rows_truncated }`로 응답합니다. `rows_truncated`는 드라이버가 제한을 지키기 위해 행을 버렸을 때만 `true`입니다.

두 응답 변형 모두 위에서 설명한 와이어 인덱스 이유로 `KvKeyCountResult` 뒤에 덧붙여집니다. 호스트는 정확히 v1.6을 협상한 세션의 실행 호출에서만 이 변형을 보냅니다. v1.7은 이를 아래의 결과 집합 응답으로 대체하고, 이전 세션은 v1.5 응답을 그대로 사용합니다. 어떤 요청이 제한을 싣는지는 아래 **보호된 실행**을 참고하세요.

### 결과 집합 (v1.7+)

문장 배치나 저장 프로시저는 여러 결과 집합을 반환할 수 있고, 각 결과 집합은 따로 행을 생략할 수 있습니다. v1.7부터 호스트는 첫 번째 결과 집합만이 아니라 모든 결과 집합으로 응답합니다.

| 요청 | v1.7 응답 |
| --- | --- |
| `Execute` | `ExecuteResultSets { results }` |
| `ExecuteWithHandle` | `ExecuteWithHandleResultSets { handle_id, results }` |
| `BrowseTable`, `BrowseCollection`, `Explain`, `DescribeTable` | `BrowseResultSets { results }` |

`results`는 `QueryResultSetsDto { primary, additional }`입니다. 각 항목은 `ResultSetDto { result, rows_truncated }`이며, `primary`는 첫 번째 결과 집합이고 `additional`은 나머지를 드라이버가 반환한 순서대로 담습니다. `rows_truncated`는 드라이버가 해당 결과 집합에서 행을 버렸을 때만 `true`이므로, 행을 제한하지 않는 드라이버는 항상 `false`를 보냅니다.

세 변형은 위에서 설명한 와이어 인덱스 이유로 `ExecuteWithHandleResultWithTruncation` 뒤에 덧붙여집니다. 호스트는 v1.7 이상을 협상한 세션에서만 이 변형을 보냅니다. v1.6 세션은 `ExecuteResultWithTruncation`, `ExecuteWithHandleResultWithTruncation`, `BrowseResult`를 유지하고, 그보다 이전 세션은 v1.5 응답을 유지하며, 이런 세션에서는 기본 결과 집합만 와이어를 건너갑니다. 클라이언트는 협상된 버전과 관계없이 모든 변형을 받아들이므로, 호스트는 어떤 클라이언트 빌드와 통신하는지 알 필요가 없습니다.

### 와이어 형식 수정 (v1.8)

v1.8은 요청 변형이나 응답 변형을 추가하지 않습니다. 대신 일부 기존 페이로드의 인코딩 방식을 바꿔, 프로토콜이 정의하는 모든 페이로드를 postcard로 디코딩할 수 있게 합니다:

| 페이로드 | v1.8 인코딩 |
| --- | --- |
| JSON 문서: `BrowseCollection`(`CollectionBrowseRequestDto`)의 `filter`, `projection`, `sort`, `CountCollection`(`CollectionCountRequestDto`)의 `filter`, `UpdateDocument`(`DocumentUpdateDto`)의 필터와 업데이트, `InsertDocument`(`DocumentInsertDto`)의 문서, `DeleteDocument`(`DocumentDeleteDto`)의 필터, `CrudResult`(`CrudResultDto`)의 `metadata_extra` 값 | JSON 텍스트: 직렬화된 JSON을 담은 postcard 문자열이며, 프로토콜 경계에서 다시 파싱됩니다 |
| 이전에 `skip_serializing_if`가 붙어 있던 선택 필드와 목록 필드. 예: browse 및 count 요청의 `semantic_filter`와 `columns`, `ColumnInfo`의 `enum_values`, `CrudResult`의 `metadata_extra`, `ColumnAssignment`의 `type_name`, `ExecutionContext`의 `source`, `FormSection`의 `icon` | 항상 인코딩되며, 값이 없으면 `None` 또는 빈 목록으로 인코딩됩니다 |
| `IndexData` | 외부 태그 방식: 변형 인덱스 다음에 인덱스 목록이 옵니다 |

원시 `serde_json::Value`는 `deserialize_any`를 통해서만 역직렬화되는데 postcard가 이를 지원하지 않으므로, 쓸 수는 있어도 다시 읽을 수는 없었습니다. 생략된 필드는 디코더가 여전히 읽으려는 상태에서 프레임을 짧게 만들어, 그 뒤의 모든 필드가 밀려났습니다. 내부 태그 방식의 `IndexData`는 아예 인코딩할 수 없어서, 인덱스가 있는 테이블에 대한 `TableDetails`와 `GenerateCode`가 실패했습니다.

이 인코딩은 협상된 버전에 따라 달라지지 않습니다. v1.8 이전에 디코딩되던 형태는 v1.8에서도 바이트 단위로 동일하며, 어떤 피어도 디코딩할 수 없던 형태의 바이트만 바뀌므로 이전 마이너 버전의 피어도 계속 동작합니다.

### 루트 섹션 (v1.9+)

드라이버는 S3 버킷처럼 사이드바에서 연결의 루트에 표시되는 섹션을 선언할 수 있습니다. 페이로드는 `dbflux_core`의 루트 섹션 타입을 그대로 전달합니다:

| 요청 | 응답 |
| --- | --- |
| `RootSections` | `RootSections { sections }`, 표시 순서대로 정렬된 `Vec<RootSectionDef>` |
| `RootSectionItems { section_id, page_token }` | `RootSectionPage { page }`; `page_token`은 첫 페이지에서는 `None`이고 그 이후에는 이전 페이지의 `next_page_token`입니다 |
| `ExecuteRootSectionAction { section_id, item_id, action_id }` | `RootSectionActionDone` |

호스트는 세 요청을 연결의 `Connection::root_section_source`로 전달합니다. 소스가 없는 드라이버는 `UnsupportedMethod`(`Driver does not declare root sections`)로 응답하고, 드라이버 오류는 다른 `Error`와 같은 방식으로 응답합니다. 이전 마이너 버전을 협상한 세션에서는 호스트가 드라이버를 호출하지 않고 `VersionMismatch`(`root section requests require driver RPC protocol 1.9 or newer`)로 요청을 거부합니다.

여섯 개의 변형은 위에서 설명한 와이어 인덱스 이유로 각 열거형의 마지막 v1.8 변형 뒤에 추가됩니다. 클라이언트는 세션이 v1.9 이상을 협상했고 드라이버 메타데이터가 `DriverCapabilities::ROOT_SECTIONS`를 선언한 경우에만 루트 섹션을 노출합니다. 그렇지 않으면 `IpcConnection`은 해당 기능을 지우고 아무것도 보내지 않습니다. `IpcConnection`은 연결마다 선언을 한 번 가져와 캐시하며, 가져오기에 실패하면 오류를 반환하고 캐시하지 않으므로 호스트는 이를 다시 시도 행으로 표시하고 그 행에서 다시 요청합니다. 섹션 id에는 `|`를 넣을 수 없으며, 호스트는 그런 선언을 거부하고 알립니다. 호스트는 `object_store_api`가 없는 연결에서 개체 스토리지 문서를 여는 프레젠테이션의 섹션을 숨깁니다. `IpcConnection`은 v1.11 이상을 협상한 세션에서 `DriverCapabilities::OBJECT_STORAGE`를 선언한 드라이버에 대해서만 이를 가지며(아래 **객체 스토리지** 참고), 지금까지 제공된 두 프레젠테이션(`ObjectContainerTable`, `ObjectBrowser`)은 모두 그런 종류입니다. 모든 `RootSectionAction`은 `ExecutionClassification`을 포함하므로, 호스트는 외부 드라이버의 액션도 내장 드라이버와 같은 방식으로 확인하고 감사합니다.

### 셀 SQL 표현식 (v1.10)

v1.10은 요청 변형 두 개, `InsertRowV2 { insert }`와 `UpdateRowV2 { patch }`를 추가하며, 위에서 설명한 와이어 인덱스 이유로 요청 열거형의 마지막 v1.9 변형 뒤에 덧붙입니다. 이 변형은 `RowInsert`와 `RowPatch`를 담고, 각각 마지막 필드 뒤에 목록이 하나씩 더 있습니다. `column_expressions`와 `change_expressions`이며, 열과 나란히 놓이는 `Vec<Option<String>>`입니다. 비어 있지 않은 항목은 드라이버가 값 리터럴 대신 그대로 쓰는 SQL 표현식(`gen_random_uuid()`, `now()`)이고, 그 열로 보내는 값은 `Null`입니다. 리터럴은 표현식으로 승격되지 않습니다. 이 목록의 항목만 표현식이므로 `now()` 같은 텍스트는 따옴표가 붙은 문자열로 남습니다.

`InsertRow`와 `UpdateRow`는 v1.9 와이어 형태를 그대로 유지하며 표현식을 담을 자리가 없습니다. postcard는 뒤에 남는 바이트를 무시하므로 이전 피어가 열을 `Null`로 둔 채 쓰기를 실행하게 되기 때문에, 인코더는 표현식을 버리지 않고 직렬화 자체를 거부합니다. 그래서 클라이언트는 표현식이 없는 모든 쓰기에 이전 변형을 보내고, v1.9 피어는 양방향 모두 계속 동작합니다. 표현식이 있는 쓰기는 v1.10 이상을 협상한 세션에서만 `InsertRowV2` 또는 `UpdateRowV2`로 보냅니다. 더 오래된 세션에서는 `IpcConnection`이 프레임을 보내지 않고 `NotSupported`(`the negotiated driver RPC protocol does not support SQL expressions in row writes`)를 반환합니다. 드라이버 호스트는 이전 변형과 V2 변형을 모두 처리합니다. SQL 기반이 아닌 드라이버는 문장을 만들지 않으며 지금처럼 행 삽입과 갱신을 거부합니다. MCP 도구는 표현식을 만들지 않습니다. 도구 입력은 값으로만 변환되기 때문입니다.

### 객체 스토리지 (v1.11+)

`DriverRequestBody::ObjectStore`와 `DriverResponseBody::ObjectStore`는 `ObjectStoreConnection`의 호출을 전달합니다. 각각 해당 열거형의 마지막 변형이며, 새 객체 호출은 내부 열거형의 끝에 추가됩니다.

| 요청 | 응답 |
| --- | --- |
| `ListBuckets` | `Buckets { buckets }` |
| `BucketDetails { bucket }` | `BucketDetails { details }` |
| `EstimateBucketSize { bucket, object_cap }` | `SizeEstimate { estimate }` |
| `List { bucket, prefix, continuation_token }` | `Page { page }` |
| `Head { bucket, key }` | `Metadata { metadata }` |
| `Versions { bucket, key }` | `Versions { versions }` |
| `Copy { bucket, source_key, target_key }`, `CreateEmpty { bucket, key, content_type }`, `Delete { bucket, key }`, `DeleteBucket { bucket }` | `Done` |
| `DeletePrefix { bucket, prefix }` | `PrefixDeleted { outcome }` |
| `Presign { bucket, key, method, expiry_secs }` | `Presigned { url }` |
| `CreateBucket { bucket, options }` | `BucketCreated { outcome }` |

어떤 요청도 파일을 지정하지 않습니다. 내용은 아래의 v1.12 요청으로만 전달됩니다. 폴더 생성이 보내는, 내용이 없는 `put_object`는 `CreateEmpty`로 전달되며 v1.11도 이를 처리합니다.

응답에는 상한이 있습니다. `List`는 한 페이지와 연속 토큰을 반환합니다. `Buckets`와 `Versions`는 최대 10,000개 항목을 담으며, 이를 넘으면 잘라내지 않고 실패합니다. 크기 추정은 최대 100,000개 객체를 순회하고 잘렸으면 그렇게 알립니다. `DeletePrefix`는 접두사 아래의 모든 객체를 삭제하지만 버전 관리 버킷의 이전 버전은 남기며, 개수를 반환합니다. 삭제하지 못한 객체가 있으면 오류가 됩니다. 미리 서명된 URL은 가진 사람에게 접근 권한을 주므로 로그에 남기면 안 됩니다.

`object_store_api`가 없는 드라이버는 `UnsupportedMethod`(`Driver does not support object storage`)로 응답합니다. 호스트는 더 낮은 마이너 버전을 협상한 세션의 요청을 `VersionMismatch`(`object storage requests require driver RPC protocol 1.11 or newer`)로 거부합니다. 클라이언트는 v1.11 이상에서 `OBJECT_STORAGE`를 선언한 드라이버에만 객체 저장소를 제공하며, 그렇지 않으면 `IpcConnection`이 해당 기능을 지웁니다.

### 객체 내용 (v1.12+)

v1.12는 객체를 청크 단위로 읽고 씁니다. 변형은 `ObjectStore` 내부 열거형의 끝에 추가됩니다.

| 요청 | 응답 |
| --- | --- |
| `ReadBegin { bucket, key, range }` | `ReadStarted { transfer_id, size, data }`, `Preparing { transfer_id, size }` |
| `ReadChunk { transfer_id, offset }` | `ReadData { data }`, `Preparing { transfer_id, size }` |
| `WriteBegin { bucket, key, content_type, size }` | `WriteStarted { transfer_id }` |
| `WriteChunk { transfer_id, offset, data }` | `Done` |
| `WriteCommit { transfer_id }` | `Done`, `Committing` |
| `EndTransfer { transfer_id }` | `Done` |
| `RangeReads` | `RangeReads { supported }` |

내용은 드라이버 소켓에서는 원시 바이트이고, 메시지가 JSON인 곳에서는 base64입니다. 요청이나 응답 하나는 최대 2 MiB를 전달합니다.

**읽기.** `range`는 반개구간 바이트 범위이며, 객체 전체를 읽을 때는 없고, 객체 크기에 맞게 잘립니다. `size`는 읽는 대상의 길이이고 `data`는 첫 번째 청크입니다. `transfer_id`가 없으면 그것이 전부입니다. `size`바이트가 모두 도착할 때까지 받은 오프셋부터 `ReadChunk`를 요청합니다. 모든 청크는 객체의 한 버전에 속합니다. 읽는 도중 객체가 바뀌면 읽기가 실패하며 아무것도 섞이지 않습니다. 범위를 읽을 수 없는 저장소를 가진 서버, 또는 읽은 버전의 ETag나 날짜를 보고하지 않는 저장소를 가진 서버는 먼저 객체 전체를 임시 파일로 복사하고, 복사가 끝날 때까지 `Preparing`으로 응답합니다.

**쓰기.** `WriteBegin`이 크기를 알립니다. 청크는 순서대로 도착해 서비스하는 쪽의 임시 파일에서 대기합니다. `WriteCommit` 전에는 아무것도 저장소에 도달하지 않으며, `WriteCommit`은 파일 전체를 `upload_object`에 넘깁니다. 응답이 `Committing`인 동안 `WriteCommit`을 다시 보냅니다. 진행 중인 커밋은 포기할 수 없습니다.

**키당 쓰기 하나.** 저장소에 쓰는 동안 같은 버킷과 키에 대한 `WriteBegin`과 `WriteCommit`은 이전 변경이 아직 끝나지 않았다는 메시지와 함께 거부됩니다. 그 키를 원본이나 대상으로 하는 `Copy`, `CreateEmpty`, `Delete`, 그 키를 포함하는 `DeletePrefix`도 마찬가지입니다. 응답이 유실된 커밋은 객체를 저장했을 수 있습니다. 반대로 `Copy`, `CreateEmpty`, `Delete`, `DeletePrefix`는 저장소가 응답할 때까지 해당 키를 점유합니다. 그동안 `WriteBegin`, `WriteCommit`, 그리고 그 키를 쓰는 다른 변경은 거부됩니다. 삭제끼리는 서로 거부하지 않으며, 같은 원본의 두 복사도 마찬가지입니다.

**정리.** 실패한 단계는 전송을 종료합니다. `EndTransfer`, 세션 닫기, 연결 끊김, 서버 중지, 10분 동안 요청 없음도 마찬가지입니다. 종료된 쓰기는 아무것도 저장하지 않으며 임시 파일은 삭제됩니다.

**제한.** 쓰거나 읽기 위해 복사하는 객체는 최대 5 GiB이며, 이는 S3 `PutObject` 한 번이 받는 크기입니다. 세션 하나는 전송 8개와 임시 파일 5 GiB까지, 서버는 64개와 10 GiB까지 동시에 가질 수 있습니다. 범위 읽기는 파일을 두지 않으며 크기 제한이 없습니다.

더 낮은 마이너 버전을 협상한 세션에서 호스트는 이 요청을 `VersionMismatch`(`object content requests require driver RPC protocol 1.12 or newer`)로 거부합니다. 그런 세션에서 `IpcConnection`은 프레임을 보내지 않고 내용에 대해 `NotSupported`를 반환합니다. `IpcConnection`은 세션을 열 때 `RangeReads`를 한 번 보내며, 로컬 파일은 직접 읽고 씁니다. 경로는 전송되지 않습니다.

### 시크릿 스토어 (v1.13+)

`DriverRequestBody::SecretStore`와 `DriverResponseBody::SecretStore`는 `SecretStoreSource`의 호출을 전달합니다. 각각 해당 열거형의 마지막 변형이며, 새 호출은 내부 열거형의 끝에 추가됩니다.

| 요청 | 응답 |
| --- | --- |
| `OpenInRegion { region }` | `SessionOpened` |
| `Stores` | `Stores { stores, region }` |
| `Regions` | `Regions { regions }` |
| `List { store_id, request }` | `Page { page }` |
| `Describe { store_id, name }` | `Details { details }` |
| `Versions { store_id, name }` | `Versions { versions }` |
| `GetValue { store_id, name, version }` | `Value { version, payload }` |
| `PutValue { store_id, name, payload, stage }` | `Written { version }` |
| `Create { store_id, request }` | `Created { created }` |
| `RollBack { store_id, request }` | `RolledBack { rollback }` |
| `Delete { store_id, request }` | `Deleted { deletion }` |
| `Restore { store_id, name }`, `UpdateTags { store_id, update }` | `Done` |
| `RotateNow { store_id, name }` | `RotationStarted { start }` |
| `UpdateRotation { store_id, update }` | `RotationChanged { change }` |
| `UpdateDescription { store_id, update }` | `DescriptionChanged { change }` |

디스패치된 저장소 작업은 실패를 `Failed { failure, refused }`로 보고합니다. `failure`에는 오류의 종류, 메시지, 재시도 가능 여부가 담기고, `refused`는 저장소를 호출하기 전에 규칙이 요청을 거부했음을 뜻합니다. 연결된 머신 채널에서는 요청 중 터널이 끊긴 디스패치된 작업, 리전에서 세션을 여는 요청, 머신 정책 거부가 대신 `connect_failed`, `invalid_request` 또는 `read_only` 같은 외부 오퍼레이터 오류로 응답할 수 있습니다.

**값.** 값은 `GetValue`의 응답과 `PutValue`, `Create`에서만 `Text`(일반 문자열) 또는 `Binary`(드라이버 소켓에서는 원시 바이트, 메시지가 JSON인 곳에서는 base64)로 전달됩니다. 양쪽 모두 `Debug`에서 가려지고 해제될 때 지워지는 타입에 값을 보관합니다. 요청이나 응답에 담기는 값은 최대 1 MiB입니다. 오류에서는 페이로드, 설명, 태그 값을 제거하며 요청이 보낸 모든 내용을 제거하지는 않습니다.

**상한.** 목록은 최대 10,000개의 항목과 하위 경로, 버전 목록은 10,000개의 버전, 리전 목록은 1,000개를 담으며, 이를 넘으면 잘라내지 않고 실패합니다.

**리전.** 프로필을 보관하는 서버의 클라이언트는 `OpenSession` 대신 `OpenInRegion`을 보냅니다. 서버는 세션의 프로필 사본을 해당 리전으로 옮기고 나머지는 모두 유지하며 저장된 프로필은 바뀌지 않습니다. 리전은 소문자로 시작하는 리전 이름이어야 하고 저장된 프로필과 같은 파티션에 있어야 합니다(소문자, 숫자, 하이픈, 최대 32자). 외부 드라이버 호스트는 이를 처리하지 않습니다.

더 낮은 마이너 버전을 협상한 세션에서 호스트는 이 요청을 `VersionMismatch`(`secret store requests require driver RPC protocol 1.13 or newer`)로 거부합니다. 그런 세션에서 `IpcConnection`은 `SECRET_STORE`와 `REGION_SWITCH`를 지우고 아무것도 보내지 않습니다. `IpcConnection`은 세션이 드라이버 RPC 1.13 이상을 협상하고 드라이버가 `SECRET_STORE`를 선언한 경우에만 세션을 열 때 `Stores`를 한 번 보냅니다. 그렇지 않으면 보내지 않습니다.

### 더 큰 응답 (v1.14+)

인코딩한 크기가 16 MiB를 넘는 드라이버 응답(보통 큰 결과 집합)은 한 프레임 대신 여러 개의 `DriverResponseBody::ResponseFragment { data }` 프레임으로 전송됩니다. 이 변형은 `DriverResponseBody`의 마지막 변형입니다.

- **전송.** 전체 응답 엔벌로프를 한 번 인코딩하고, 바이트를 조각으로 나눈 뒤 같은 `request_id`로 순서대로 보냅니다. `done`은 마지막 조각을 제외한 모든 조각에서 `false`입니다. `dbflux_ipc::send_driver_response`는 8 MiB 조각으로 이 작업을 수행하며, 한 프레임에 들어가는 응답은 그대로 보냅니다.
- **수신.** 조각들의 `data`를 이어 붙이고 거기서 원래 엔벌로프를 디코딩합니다. `dbflux_ipc::ResponseAssembly`가 이 작업을 수행합니다.
- **한도.** 조각으로 나뉜 응답의 합계는 최대 1 GiB입니다. 요청은 조각으로 나누지 않습니다. 연결된 머신과의 연결도 조각으로 나누지 않고 `response_too_large`로 응답합니다([헤드리스 서버](../HEADLESS_SERVER.md) 참조).

세션이 더 낮은 마이너 버전을 협상했거나 응답이 1 GiB를 넘어 보낼 수 없는 경우, `send_driver_response`는 응답 크기와 한도를 알려 주는 `Transport` 오류로 응답합니다. 연결과 세션은 열린 상태로 유지됩니다.

## 인증 프로바이더 RPC 계약

현재 활성 인증 프로바이더 RPC API 패밀리는 `1.3` 버전의 `auth_provider_rpc`입니다.

DBFlux는 저장된 `api_family` / `api_major` 메타데이터를 시작 프리플라이트로 사용합니다. 호환되는 항목은 이후 `Hello` 동안 서로가 공유하는 가장 높은 마이너 버전을 협상합니다.

클라이언트 요청:

```rust
AuthProviderRequestBody::Hello(AuthProviderHelloRequest {
    client_name: "dbflux_ipc".to_string(),
    client_version: "<version>".to_string(),
    supported_versions: vec![
        ProtocolVersion::new(1, 3),
        ProtocolVersion::new(1, 2),
        ProtocolVersion::new(1, 1),
        ProtocolVersion::new(1, 0),
    ],
    auth_token: Some("<token>".to_string()),
})
```

서버 응답에는 다음이 포함되어야 합니다:

- `selected_version`
- `provider_id`
- `display_name`
- `form_definition`

v1.2 `Hello` 응답에는 `secret_dependency_opt_in` (`bool`)이 추가로 담기며, 이는 동적 옵션 조회를 위해 종속성 맵 안의 비밀 필드 값을 받는 것에 프로바이더가 선택(opt-in)했는지를 선언합니다. `false`(기본값)이면 DBFlux는 `FetchDynamicOptions` 요청을 전달하기 전에 종속성 맵에서 비밀 값을 제거합니다.

v1.3 `Hello` 응답에는 `audit_emit_opt_in` (`bool`)이 추가로 담깁니다. 감사 이벤트 발행을 사용하려면 `true`로 설정하세요(아래 참고). 기본값은 `false`입니다.

지원되는 요청/응답 흐름:

| 요청 → 응답 | 목적 |
|---|---|
| `Hello` → `Hello` | 프로토콜 협상 + 프로바이더 식별 |
| `ValidateSession` → `SessionState` | 캐시된 인증 상태 검증 |
| `Login` → `LoginUrlProgress?` + `LoginResult` | 선택적 검증 URL + 최종 로그인 결과 |
| `ResolveCredentials` → `Credentials` | 런타임 자격 증명 필드 해석 |
| `FetchDynamicOptions` → `DynamicOptions` | `DynamicSelect` 폼 필드의 동적 드롭다운 옵션 해석 (v1.2+) |
| (모든 요청) → `EmitAuditEvent` (중간) | 감사 이벤트 발행 (v1.3+) |

참고:

- `Login`은 `LoginResult` 전에 `LoginUrlProgress` 이벤트를 0개 또는 1개 발행할 수 있습니다.
- 진행 이벤트가 전송되지 않으면 DBFlux는 검증 URL 콜백을 `None`으로 취급합니다.
- `FetchDynamicOptions`는 협상된 버전이 `1.2` 이상일 때만 사용할 수 있습니다. v1.2 미만으로 협상하는 프로바이더는 IPC 왕복 없이 호스트로부터 영구적인 "not supported" 결과를 받습니다.
- `detect_importable_profiles`, 프로필 write-back 훅, 프로바이더별 값-프로바이더 등록은 이번 변경에서 RPC 계약의 범위 밖으로 의도적으로 제외되었습니다.
- 인증 프로바이더의 런타임 실패는 기존 `DbError` 처리를 통해 드러나며 시작을 중단하지 않습니다.

### 인증 프로바이더의 감사 이벤트 발행 (v1.3+)

v1.3 이상으로 협상하고 `audit_emit_opt_in: true`를 설정한 인증 프로바이더는 요청/응답 주기 동안 `EmitAuditEvent` 중간 프레임(`done=false`)을 보낼 수 있습니다. 호스트는 이를 정제한 뒤 `aud_audit_events`에 기록합니다.

허용되는 카테고리는 `Connection`뿐입니다. 그 외의 카테고리는 조용히 버려집니다.

`AuditEventEmitDto` 페이로드는 드라이버 발행 프레임과 동일한 구조를 따릅니다. 호스트는 신원 필드(`actor_type`, `actor_id`, `source_id`, `driver_id`, `correlation_id`)를 덮어씁니다. 속도 제한은 드라이버와 공유됩니다: `socket_id`별로 60초마다 100개 이벤트입니다.

## 폼 계약

DBFlux에 표시되는 연결 폼은 `Hello`에서 반환된 `form_definition`으로 만들어집니다.

- 서비스가 필드/탭/섹션을 정의합니다.
- DBFlux가 UI에서 필수 필드를 검증합니다.
- 연결/저장 시 DBFlux는 수집한 값을 `OpenSession` 프로필 JSON의 `DbConfig::External.values`로 보냅니다.

`form_definition.tabs`가 비어 있으면 연결 폼에 드라이버별 입력이 표시되지 않습니다.

`icon`이 `Startup`인 섹션은 그 필드가 연결을 열 때 무언가를 실행하거나 로드한다고 선언합니다. DBFlux는 사용자가 허용하지 않으면 가져온 연결에서 해당 필드를 제거하므로, 그런 필드는 모두 이 섹션에 두세요. `AuthProfileRef` 종류의 필드도 같은 방식으로 처리됩니다.

## 세션 수명 주기

1. `Hello`
2. `OpenSession`
3. 요청/응답 작업
4. `CloseSession`

`OpenSession`은 여전히 메타데이터와 함께 `SessionOpened`를 반환합니다. 이 메타데이터를 `Hello`의 메타데이터와 일관되게 유지하세요.

DBFlux는 저장된 프로필 JSON을 `OpenSession`으로 전송합니다. 외부 드라이버의 경우 프로필 설정은 다음과 같습니다:

```rust
DbConfig::External {
    kind: DbKind,
    values: HashMap<String, String>,
}
```

`values`에는 `form_definition`에서 수집한 필드 값이 담깁니다.

서비스는 `profile_json`을 파싱하고 `DbConfig::External`을 예상하며, 필수 필드를 서버 측에서 다시 검증해야 합니다.

## 요청/응답 개요

| 요청 → 응답 | 용도 |
|---|---|
| `Hello` → `Hello` | 프로토콜 협상 + 드라이버 식별 정보 |
| `OpenSession` → `SessionOpened` | 연결/세션 열기 |
| `CloseSession` → `SessionClosed` | 세션 닫기 |
| `Ping` → `Pong` | 활성 여부 |
| `Execute` → `ExecuteResult` (v1.7부터 `ExecuteResultSets`) | 쿼리 실행 |
| `Schema` → `Schema` | 스키마 스냅샷 |
| `ListDatabases` → `Databases` | 데이터베이스 목록 |
| `RootSections` → `RootSections`, `RootSectionItems` → `RootSectionPage`, `ExecuteRootSectionAction` → `RootSectionActionDone` (v1.9+) | 사이드바 루트 섹션 |
| `ObjectStore` → `ObjectStore` (v1.11+) | 객체 스토리지 |
| `SecretStore` → `SecretStore` (v1.13+) | 시크릿 스토어 |
| 모든 요청 → `ResponseFragment` (v1.14+) | 한 프레임보다 큰 응답 |

이 프로토콜은 탐색, CRUD, 키-값, 코드 생성 작업도 지원합니다. 전체 열거형 집합은 `crates/dbflux_ipc/src/driver_protocol.rs`를 참고하세요.

**보호된 실행:** v1.6 이상을 협상한 세션에서는 메타데이터에 `DriverCapabilities::REQUEST_ROW_LIMIT`를 선언한 드라이버가 `QueryRequestDto::limit`를 받습니다. 드라이버는 행을 수집하는 동안 모든 결과 집합에 걸쳐 한 번만 세어 제한을 적용하고 행을 버렸을 때만 `rows_truncated`를 설정하거나, 아무것도 실행하기 전에 요청을 거부해야 합니다. 드라이버가 이 기능을 선언하지 않으면 호스트 세션이 제한이 있는 요청을 `UnsupportedMethod`로 거부합니다. v1.6 미만에서는 클라이언트가 제한을 보내지 않습니다: `IpcConnection`은 `REQUEST_ROW_LIMIT`를 알리지 않으며, `QueryRequest.limit`가 `Some(n)`(`Some(0)` 포함)이면 RPC를 보내기 전에 `Execute`와 `ExecuteWithHandle`을 `NotSupported`로 거부합니다. 모든 버전에서 클라이언트는 `statement_timeout`이나 읽기 전용 강제를 같은 방식으로 거부하고, 호스트는 `statement_timeout`을 거부합니다. v1.7 미만에서는 기본 결과 집합만 와이어를 건너므로 추가 결과 집합과 그 플래그는 버려지며, v1.7부터는 모든 결과 집합이 자체 플래그와 함께 건너갑니다(위의 **결과 집합** 참고). 클라이언트는 드라이버의 선언을 신뢰합니다: `REQUEST_ROW_LIMIT`를 선언하고 제한을 무시하는 드라이버는 잘리지 않은 것으로 표시된 제한 없는 행을 반환합니다. 탐색 및 CRUD 작업은 영향을 받지 않습니다.

## 드라이버의 감사 이벤트 내보내기 (v1.2+)

프로토콜 버전 v1.2 이상으로 협상한 드라이버는 중간 응답 프레임(`done=false`)으로 감사 이벤트를 호스트에 되돌려 보낼 수 있습니다. 호스트는 이를 마스킹하고 속도를 제한한 뒤 `aud_audit_events`에 기록합니다.

### 선택 방법

`Hello` 응답의 `capabilities` 목록에 `DriverCapability::AuditEmit`를 포함하세요. 이 기능을 알리지 않는 드라이버가 보내는 `EmitAuditEvent` 프레임은 호스트가 조용히 버립니다.

### 감사 프레임 보내기

최종 응답 전에 요청 처리 중 어느 시점이든 `done = false`와 `body = DriverResponseBody::EmitAuditEvent(AuditEventEmitDto { .. })`를 담은 `DriverResponseEnvelope`를 내보내세요:

```rust
DriverResponseEnvelope {
    protocol_version: negotiated_version,
    request_id: request.request_id,
    session_id: request.session_id,
    done: false,
    body: DriverResponseBody::EmitAuditEvent(AuditEventEmitDto {
        ts_ms: chrono::Utc::now().timestamp_millis(),
        level: EventSeverityDto::Info,
        category: EventCategoryDto::Connection,
        action: "session.open".to_string(),
        outcome: EventOutcomeDto::Success,
        summary: "Database session opened".to_string(),
        object_type: None,
        object_id: None,
        duration_ms: Some(42),
        error_code: None,
        error_message: None,
        details_json: None,
    }),
}
```

그런 다음 평소처럼 최종 응답을 보냅니다.

### 호스트가 제공하는 값

호스트는 항상 다음 필드를 덮어씁니다. DTO에 포함하지 마세요(의도적으로 `AuditEventEmitDto`에 없습니다):

- `actor_type`, `actor_id`, `source_id`, `driver_id` — 항상 `ExternalDriver` / `rpc:<socket_id>`로 설정됩니다
- `connection_id`, `database_name` — 활성 세션 컨텍스트에서 해석됩니다
- `correlation_id` — 세션당 하나씩, 호스트가 생성합니다

### 허용되는 카테고리

드라이버는 `Connection`, `Query`, `System` 이벤트를 내보낼 수 있습니다. 다른 모든 카테고리는 조용히 버려집니다.

### 속도 제한

`socket_id`당 60초마다 100개의 이벤트입니다. 초과 프레임은 버려지고 `AuditService::external_audit_dropped_count()`에 집계됩니다.

## 오류 처리

구조화된 오류는 `DriverResponseBody::Error(DriverRpcError { ... })`를 통해 반환합니다.

주요 코드:

- `InvalidRequest`
- `UnsupportedMethod`
- `VersionMismatch`
- `SessionNotFound`
- `Timeout`
- `Cancelled`
- `Transport`
- `Driver`
- `Internal`

잘못된 형식의 프로필/폼 값에는 `InvalidRequest`를, 의도적으로 구현하지 않은 메서드에는 `UnsupportedMethod`를 사용하세요. 인증 공급자 RPC는 운영상 의미가 같은 별도의 `AuthProviderRpcErrorCode` 집합을 사용합니다(`VersionMismatch`, `UnsupportedMethod`, `Timeout`, `Transport` 등).

## 프로세스 수명 주기와 정리

DBFlux가 서비스 프로세스를 직접 시작할 때(`command` 또는 지원되는 기본 호스트 명령을 통해) 해당 프로세스는 관리 대상 호스트로 추적됩니다.

DBFlux 종료 시:

- 추적 중인 모든 관리 대상 호스트를 종료합니다 (`kill + wait`)
- DBFlux 밖에서 수동으로 시작한 호스트는 추적하지 않고 종료하지도 않습니다

이를 통해 DBFlux는 자신이 소유한 프로세스만 정리합니다.

관리 대상 호스트가 조기 종료되거나 소켓이 준비되기 전에 시간 초과되면, DBFlux는 문제 해결에 도움이 되도록 서비스 id와 최근 stdout/stderr의 길이 제한된 꼬리 부분을 함께 보고합니다.

## 최소 구현 체크리스트

서비스는 다음을 수행해야 합니다:

1. `interprocess`로 소켓을 바인딩합니다
2. `Hello`를 처리하고 메타데이터/종류를 반환합니다
3. `Hello`에서 폼 정의를 반환합니다
4. `OpenSession`/`CloseSession`을 처리합니다
5. 최소 하나의 유용한 작업(`Execute`)을 구현합니다
6. 구현하지 않은 작업에는 `UnsupportedMethod`를 반환합니다

권장 사항:

7. `OpenSession`에서 `DbConfig::External.values`를 검증합니다
8. 누락되었거나 잘못된 폼 값에는 명확한 `InvalidRequest` 오류를 반환합니다
9. `Hello` 메타데이터와 `SessionOpened` 메타데이터를 일관되게 유지합니다
10. 최신 상수를 가정하는 대신, `Hello` 이후의 모든 엔벨로프에 협상된 버전을 기입합니다

## 이 리포지토리의 작동하는 예제

다음을 사용하세요:

- `examples/custom_driver/src/main.rs`
- `examples/custom_driver/README.md`
- `examples/custom_auth_provider/src/main.rs`
- `examples/custom_auth_provider/README.md`

이 예제들은 현재 활성화된 드라이버 서비스 통합 모델과 호환됩니다.

빠른 테스트 경로:

1. **설정 → RPC Services**에서 새 **Driver** 서비스를 추가합니다
2. `command`가 빌드한 예제 바이너리를 가리키게 합니다
3. `args`를 `--socket <your-socket-id>`로 설정합니다
4. DBFlux를 다시 시작합니다
5. 서비스가 노출하는 UI 폼을 통해 연결(드라이버 예제) 또는 인증 프로필(인증 공급자 예제)을 만듭니다

## 참고 자료

- `crates/dbflux_ipc/src/driver_protocol.rs`
- `crates/dbflux_driver_ipc/src/transport.rs`
- `crates/dbflux_driver_host/src/main.rs`
- `crates/dbflux/src/app.rs`
- `crates/dbflux_driver_ipc/src/driver.rs`
- `docs/RPC_SERVICES_CONFIG.md`
