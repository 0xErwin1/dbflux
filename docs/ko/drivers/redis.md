# Redis

인메모리 키-값 데이터베이스입니다.
## 한눈에 보기

- **분류** — 키-값
- **쿼리 언어** — Redis 명령
- **기본 포트** — 6379
- **URI 스킴** — `redis`

[`redis`](https://crates.io/crates/redis) 크레이트를 기반으로 만들어진 DBFlux용 Redis 키-값 드라이버입니다.

## 기능

- `RedisCommands` 쿼리 언어와 함께 `DatabaseCategory::KeyValue`로 분류되는 키-값 드라이버입니다. 에디터는 SQL이 아니라 Redis 명령 구문을 사용합니다.
- 연결 모드: 수동(호스트/포트/사용자/비밀번호/데이터베이스)과 URI 모드. URI 모드는 `redis://`와 `rediss://` 연결 문자열을 받습니다.
- `SELECT <db>`를 통한 여러 논리 데이터베이스(`MULTIPLE_DATABASES`). 활성 데이터베이스 인덱스는 연결에서 추적됩니다.
- 선택적인 사용자 이름 + 비밀번호를 통한 인증(`AUTHENTICATION`).
- 네이티브 명령 콘솔(`NATIVE_CONSOLE`): 키 브라우저에는 `Connection::execute`를 통해 열린 데이터베이스에 대해 명령을 한 번에 하나씩 실행하는 콘솔이 붙고, 사이드바의 데이터베이스 메뉴에서는 이 콘솔을 별도 탭으로 열 수 있으며, 편집기가 쓰는 것과 같은 언어 서비스의 검증과 위험 명령 감지, 감사 행, 쿼리 기록을 사용합니다. 이 드라이버는 `QueryRequest::limit`(`REQUEST_ROW_LIMIT`)을 적용하므로 콘솔 명령에도 편집기의 행 제한이 적용됩니다.
- 연결 시 `CLIENT SETNAME`으로 서버에 클라이언트 식별자를 보고합니다(`dbflux/<version>`, `CLIENT LIST`에서 확인 가능). 일부 관리형 공급자가 `CLIENT` 명령을 제한하므로 최선의 시도로 수행됩니다.
- 연결 시 최선의 시도로 수행하는 쓰기 권한 프로브(`probe_write_privilege`): 먼저 `ACL WHOAMI` + `ACL DRYRUN`을 시도하고, `ACL`을 사용할 수 없으면(구버전 서버 또는 제한된 관리형 공급자) 짧은 TTL의 네임스페이스가 지정된 `SET ... NX` / `DEL`로 대체합니다. 복제본의 `READONLY` 응답이나 `NOPERM` 거부는 읽기 전용 연결로 해석됩니다.
- 세 가지 모드(`off`, `on`, `verify`)를 갖춘 TLS/SSL:
  - `off` — 일반 `redis://` 연결.
  - `on` — 인증서 체인 검증 없이 인증서를 신뢰하는 `rediss://` (안전하지 않음 표시).
  - `verify` — 제공된 루트 인증서와 선택적인 클라이언트 인증서/키를 사용하는 `rediss://`, `Client::build_with_tls`를 통해 구축됩니다.
- 배스천 호스트를 통해 Redis에 도달하기 위한 SSH 터널 지원(수동 모드 전용. 제한 사항 참조).
- 배포 토폴로지는 자동으로 감지하거나 명시적으로 설정할 수 있습니다(`standalone`, `cluster`, `sentinel`):
  - 자동 감지는 연결 시점에 `ROLE`과 `INFO cluster`를 프로브하여 standalone 또는 Cluster 처리로 라우팅합니다.
  - `cluster`는 감지를 건너뛰고 기본 호스트/포트와 설정된 추가 시드 노드를 사용해 `ClusterClient`로 직접 연결합니다. Cluster 연결은 항상 데이터베이스 0만 노출하며, Cluster 프로필에 0이 아닌 데이터베이스가 지정되면 db 0에 조용히 적용되는 대신 연결 시점에 거부됩니다.
  - `sentinel`은 `SentinelClient`를 통해 연결하며, 하나 이상의 Sentinel 노드(기본 호스트/포트와 설정된 추가 노드)에서 이름이 지정된 마스터를 해석합니다. 해석 후 드라이버는 `CLIENT SETNAME`, `PING`, 그리고 해석된 노드가 실제로 마스터인지 확인하는 `ROLE` 검사를 실행합니다.
  - Sentinel 장애 조치 복구: Sentinel 기반 연결에서 연결 클래스 장애(연결 끊김, IO 오류)가 발생하면 오류가 표면화되기 전에 Sentinel을 통한 재해석 한 번과 실패한 명령의 재시도 한 번이 정확히 한 차례 이루어집니다.
- 키 탐색 및 검색:
  - 커서 기반 키 스캔(`KV_SCAN`, `PaginationStyle::Cursor`). 한 번의 페이지 요청은 페이지가 요청한 개수의 키를 채우거나 스캔이 끝날 때까지 `SCAN`을 계속 실행하므로, 드물게 일치하는 `MATCH` 필터도 빈 페이지를 만들지 않습니다. 각 페이지는 `SCAN` 왕복 1000회와 500 ms로 제한되며, 제한에 도달하면 그때까지 찾은 키와 대기 중인 커서를 반환합니다. `SCAN`이 반복해서 돌려준 키는 페이지마다 한 번만 표시되며, 페이지는 요청한 크기를 최대 `SCAN` 배치 하나만큼 초과할 수 있습니다. 페이지의 키 타입은 하나의 파이프라인으로 가져옵니다. Cluster 연결에서는 일반 `SCAN`이 단일 노드 기준으로 의미가 없으므로 드라이버는 같은 페이지 제한 안에서 대기 중인 마스터를 차례로 스캔합니다: 각 노드의 커서는 독립적으로 추적되며, 집계된 커서는 `"<host>:<port>"`를 해당 노드의 대기 중인 `SCAN` 커서에 매핑하는 불투명한 JSON 개체로 왕복합니다. 전체 스캔은 모든 마스터가 커서 0을 보고하면 소진됩니다. 키 스캔을 취소하면 페이지는 다음 `SCAN` 왕복 전에 멈춥니다(`KeyValueApi::scan_keys_with_cancel`). 이미 보낸 왕복은 먼저 끝납니다.
  - 키스페이스 전체 키 수(`key_count`): 선택한 데이터베이스에 대한 `DBSIZE`이며, Cluster 연결에서는 모든 마스터의 `DBSIZE` 합계입니다. 필터가 없을 때 키 브라우저가 페이지 키 수 옆에 표시합니다.
  - 키별 타입 검색(`KV_KEY_TYPES`): string, hash, list, set, sorted set, stream을 지원합니다.
  - TTL 검사(`KV_TTL`)와 값 크기 보고(`KV_VALUE_SIZE`).
  - 존재 확인(`KV_GET`/`KV_EXISTS`), 키 이름 바꾸기(`KV_RENAME`), 여러 키의 대량 가져오기(`KV_BULK_GET`).
- 값 타입 지원 범위: 문자열, 해시, 리스트, 셋, 정렬된 셋, 스트림. 스트림 범위 읽기, 스트림 항목 추가, 스트림 항목 삭제를 포함합니다(`KV_STREAM_RANGE`, `KV_STREAM_ADD`, `KV_STREAM_DELETE`).
- 연결 설정으로 노출되는 구성 가능한 스트림 미리 보기 제한.
- 변경 작업: 삽입, 업데이트, 삭제, 일괄 처리, 대량 삭제. `RedisCommandGenerator`는 미리 보기와 쿼리로 복사에서 사용하기 위해 set/delete, hash set/delete, list push/set/remove, set add/remove, sorted-set add/remove, stream add/delete에 대한 Redis 명령을 생성합니다.
- 키나 요소를 삭제하는 명령(`DEL`, `UNLINK`, `GETDEL`, `HDEL`, `HGETDEL`, `SREM`, `ZREM`, `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `LREM`, `LTRIM`, `XDEL`, `XDELEX`, `XTRIM`, `JSON.DEL`, `JSON.FORGET`, `XACKDEL`, `JSON.CLEAR`, `JSON.ARRTRIM`, `TS.DEL`, `CF.DEL`)은 MCP 정책과 환경 규칙에서 파괴적 작업으로 분류되며, 콘솔은 실행하기 전에 확인을 요청합니다. pop 명령(`LPOP`, `SPOP`, `ZPOPMIN`, ...)과 그 밖의 변경 작업은 쓰기로 분류됩니다.
- 결과의 JSON 내보내기(`EXPORT_JSON`).
- 전체 페이로드 읽기에 대한 크기 게이트: 요청이 바이트 예산을 갖는 경우 string/JSON 값은 `GET` 전에 `STRLEN`으로 프로브되고, 한도를 초과한 값은 페이로드를 전송하는 대신 실제 크기를 밝힌 자리 표시자를 반환합니다. 컬렉션 타입은 영향을 받지 않으며, 가져오기 상한에 도달한 스트림 읽기는 잘림(truncated)으로 스스로 보고합니다.
- 오프라인 RDB 덤프 분석(`DumpAnalyzer`): `.rdb` 파일을 서버에 연결하지 않고 키 단위로 스캔하며, I/O 속도로 파일을 스트리밍하고 평탄한 메모리를 유지합니다(키 값은 절대 디코딩되지 않고 키 이름과 값 타입만 다룹니다). 전체 키 개수, 타입별 분류, 가장 큰 500개의 키, 접두사별 크기 롤업을 보고합니다. 보고되는 크기는 각 키의 **디스크상 직렬화 크기**이며 라이브 Redis 메모리에서의 점유량이 아닙니다 — 할당자 오버헤드와 인메모리 인코딩 때문에 두 수치는 서로 달라집니다.
- [엄격한 egress 모드](../../HEADLESS_SERVER.md#egress-mode)의 헤드리스 서버 (C1'): 연결 설정에 `egress_tls = "true"`가 있는 프로필(엄격한 데몬은 서비스하는 모든 Redis 프로필에 이 값을 설정합니다)은 서버 인증서와 호스트 이름이 검증되는 TLS로만 연결합니다: `ssl_mode = verify`(시스템 루트 또는 사용자 지정 루트 CA이며, 상호 TLS용 클라이언트 인증서도 허용됩니다) 또는 `#insecure` 조각이 없는 `rediss://` URI입니다. 그 외에는 아무것도 접속하기 전에 설정 이름을 밝히는 메시지와 함께 거부됩니다: `off`, `on`(모든 인증서를 신뢰하는 TLS), 모드의 다른 모든 철자, `ssl_mode`가 없을 때의 레거시 `tls` 플래그(검증하지 않습니다), `redis://` URI, `#insecure`가 붙은 `rediss://` URI입니다. Redis Cluster와 Sentinel은 엄격 모드에서 서비스되지 않습니다: 두 토폴로지 중 하나를 가진 프로필은 모드 이름과 함께 거부되며, standalone 프로필 뒤의 서버가 알고 보니 클러스터나 Sentinel인 경우도 마찬가지입니다. 데스크톱은 변경되지 않으며 모든 모드와 토폴로지를 계속 허용합니다. `ssh_host_key_pin`(`SHA256:<base64>`)은 드라이버가 직접 여는 터널의 배스천 호스트 키를 고정합니다.
- 헤드리스 서버, 제공된 스트림 (C6): 드라이버는 `PROVIDED_STREAM`을 선언하고 standalone 토폴로지에 대해 `DbDriver::connect_with_transport`를 구현합니다. 프록시나 SSH 터널을 통할 때 엄격한 egress 모드의 헤드리스 서버가 연결된 스트림을 넘겨 주며 로컬 포트의 리스너는 없습니다. [완화 모드](../../HEADLESS_SERVER.md#egress-mode)에서는 터널이나 프록시 뒤의 Cluster, Sentinel, 그리고 모든 인증서를 신뢰하는 호스트·포트 방식의 TLS(`ssl_mode = on` 또는 레거시 `tls` 플래그)가 로컬 포트를 사용하며, 실행 중에 발견한 노드에는 직접 접속합니다. 드라이버는 그 위에서 rustls로 TLS 핸드셰이크를 수행하고(`ring` 공급자, 서버 이름은 실제 호스트 이름이므로 인증서는 중계 지점이 아니라 데이터베이스를 기준으로 검증됩니다), 작은 동기식 `ConnectionLike`를 통해 직접 RESP를 사용하므로 명령, 파이프라인, `SCAN` 키 탐색, `AUTH`(사용자와 비밀번호), 데이터베이스 선택, 인스턴스 카탈로그가 그대로 동작합니다. 세션 설정(핸드셰이크, `AUTH`, `SELECT`, `PING`)은 15초로 제한되며, 이후 세션에는 redis crate가 여는 연결과 마찬가지로 제한 시간이 없습니다.

Cluster 연결에서의 스키마 인트로스펙션은 집계된 단일 `db0` 키스페이스를 보고합니다: 키 개수와 평균 TTL은 노드별로 보고되는 대신 모든 마스터의 `DBSIZE`/키스페이스 통계에 대해 합산/평균됩니다.

### 인스턴스 메트릭

`INFO` 명령 출력에서 가져온 라이브 서버 메트릭의 엄선된 집합을 노출합니다. Cluster 연결에서는 사용할 수 없습니다 — `INFO`를 샘플링할 단일 노드가 없으므로 `instance_catalog()`가 `None`을 반환하고 Cluster 프로필에 대해서는 인스턴스 개요/메트릭/검사기를 사용할 수 없습니다.

- `redis.connected_clients` — 현재 연결된 클라이언트
- `redis.blocked_clients` — 블로킹 명령을 기다리는 클라이언트
- `redis.used_memory` — Redis 할당자가 할당한 바이트
- `redis.used_memory_rss` — OS가 할당한 바이트(상주 집합 크기)
- `redis.total_commands_processed` — 누적으로 처리된 명령
- `redis.total_connections_received` — 누적으로 수락된 연결
- `redis.instantaneous_ops_per_sec` — 초당 처리된 명령(서버 측 비율)
- `redis.keyspace_hits` — 키 조회에 대한 캐시 히트
- `redis.keyspace_misses` — 키 조회에 대한 캐시 미스
- `redis.evicted_keys` — `maxmemory` 정책으로 인해 축출된 키
- `redis.expired_keys` — TTL로 만료된 키
- `redis.rdb_changes_since_last_save` — 마지막 RDB 스냅샷 이후의 변경
- `redis.connected_slaves` — 연결된 복제본 개수

각 메트릭은 라이브 차트 작성을 위해 단일 `(timestamp_ms, value)` 행으로 반환됩니다.

### 인스턴스 검사기

실행 중인 서버 상태의 표 형태 스냅샷을 노출합니다:

- `redis.client_list` — `CLIENT LIST`의 활성 클라이언트 (id, cmd, age, idle, flags, db, sub, multi)

민감한 필드(`addr`, `laddr`, `name`)는 클라이언트 IP 주소와 호스트 이름 노출을 피하기 위해 `[redacted]`로 마스킹됩니다.

## 제한 사항

- 직접 연결, URI 연결, SSH 터널 연결은 30초 안에 세션이 준비되지 않으면 중단합니다. 터널을 여는 시간은 포함되지 않으며, 연결이 수립된 뒤의 명령에는 시간 제한이 없습니다. DBFlux는 TCP keepalive를 조정하지 않습니다. 직접 연결은 운영 체제의 타이밍을 사용하고, keepalive는 SSH 터널의 로컬 소켓 너머를 감지하지 못하며, 제공된 스트림에는 적용되지 않습니다.
- `execute()`는 요청한 명령문 시간 제한과 인스턴스 지표 또는 검사기 쿼리의 행 제한에 대해 명령을 전송하기 전에 `NotSupported`를 반환합니다.
- 편집기 행 제한은 테이블로 표시되는 응답(스칼라 값으로 된 array, set, push 응답)만 제한합니다. 중첩 배열과 map 응답은 텍스트로 표시되며 제한되지 않습니다. 응답 전체는 잘리기 전에 여전히 서버에서 모두 읽힙니다.

- SQL은 지원되지 않습니다. 쿼리는 Redis 명령으로 작성해야 합니다.

- 인스턴스 메트릭은 과거 시계열이 아니라 호출당 단일 데이터 포인트(`INFO`의 현재 스냅샷)를 반환합니다. 누적 카운터(예: `redis.total_commands_processed`)는 단조 증가하므로 절대 비율이 아니라 샘플 간 델타로 해석해야 합니다.

- `CLIENT LIST` 검사기는 클라이언트 IP 주소와 사용자가 입력한 이름이 UI에 노출되지 않도록 모든 행에서 `addr`, `laddr`, `name` 필드를 마스킹합니다.

- 쿼리 취소는 지원되지 않습니다(`QUERY_CANCELLATION`이 설정되지 않음). UI에서 장기 실행 명령을 중단할 수 없습니다.
- 업서트가 없고(`supports_upsert: false`), `RETURNING`도 없으며, 대량 업데이트도 없습니다(`supports_bulk_update: false`).
- DDL 기능은 모두 비활성화되어 있습니다(테이블, 뷰, 인덱스, 스키마 없음) — 이것은 관계형이 아니라 키-값 저장소입니다.
- 트랜잭션은 기능 수준에서 광고되지만(`supports_transactions: true`) 격리 수준, 저장점, 중첩 트랜잭션, deferrable 지원이 없습니다.
- 읽기 전용 요청(`ReadOnlyEnforcement::Required`, MCP 읽기 스크립트와 편집기 자동 새로 고침에서 사용)은 서버가 아니라 DBFlux가 강제합니다. 명령을 전송하기 전에 드라이버는 `COMMAND INFO`로 서버에 플래그를 묻고, 서버가 `readonly`로 표시하고(또는 `PING`, `ECHO`, `TIME`, `INFO`인 경우) `write`, `admin`, `blocking`, `pubsub`, `may_replicate` 같은 다른 플래그를 보고하지 않을 때만 허용합니다. 드라이버가 모르는 플래그도 명령을 거부합니다. 트랜잭션, `SELECT`, 구독, `MONITOR`, 모든 스크립트 명령(`EVAL`, `EVALSHA`, `FCALL`과 읽기 전용 형태인 `EVAL_RO`, `EVALSHA_RO`, `FCALL_RO`), `PFCOUNT`(Redis 6.0 이하에서 캐시된 값을 다시 씀), 모듈 명령, 서버가 설명하지 못하는 명령은 거부되며, 음수 개수를 지정한 `SRANDMEMBER`, `HRANDFIELD`, `ZRANDMEMBER`도 거부됩니다. 읽기 전용 모드는 가용성이 아니라 데이터를 보호합니다: `KEYS *`나 큰 `SMEMBERS`, `HGETALL` 같은 비용이 큰 읽기는 계속 실행되고, DBFlux는 Redis 읽기 시간 제한을 설정하지 않으므로 느린 명령은 서버가 응답할 때까지 연결을 점유합니다. `CONFIG`, `CLIENT`, `OBJECT`처럼 하위 명령이 있는 명령은 하위 명령 자체의 항목으로 판단하며, 이 항목은 Redis 7 이상에서만 제공되므로 이전 서버에서는 거부됩니다. Redis Cluster 연결과 `COMMAND INFO`에 응답하지 못하는 서버는 읽기 전용 요청을 `NotSupported`로 거부합니다. 호환 서버(Valkey, KeyDB, DragonflyDB)는 보고하는 플래그만큼만 신뢰합니다. 쓰기 권한이 없는 Redis ACL 사용자가 여전히 실제 경계입니다.
- Pub/Sub은 노출되지 않습니다(`PUBSUB` 기능이 설정되지 않음).
- URI 모드가 활성화되어 있으면 SSH 터널링을 사용할 수 없습니다. 터널 경로는 수동 연결 모드에만 연결되어 있습니다. SSH 터널을 Cluster 또는 Sentinel 추가 시드 노드와 결합하는 것은 지원되지 않습니다: 터널은 기본 호스트/포트만 포워딩하므로 추가 노드는 터널을 통해 도달할 수 없습니다.
- 스트림 소비자 그룹은 모델링되지 않습니다. 범위 읽기, 항목 추가, 항목 삭제만 지원됩니다.
- Sentinel과 Cluster 추가 시드 노드는 항상 일반 `redis://`로 연락됩니다. 해당 추가 노드에 대한 노드별 TLS 구성은 지원되지 않습니다. 이번 반복에서 해석된 Sentinel 마스터 연결 자체도 일반(비 TLS)입니다.
- Sentinel 인증은 해석된 마스터 연결에만 적용됩니다(구성된 사용자 이름/비밀번호를 통해). Sentinel 노드 자체는 인증 없이 연락됩니다.
- 제공된 스트림을 통할 때는 standalone 토폴로지만 서비스되며(Cluster와 Sentinel은 스트림이 가리키는 단일 호스트와 포트 이상이 필요합니다), 모든 인증서를 신뢰하는 TLS(`ssl_mode = on`, `#insecure`)는 거부됩니다. `ssl_mode = verify`를 사용하세요. URI 프로필은 프로필의 인증서 경로에서 루트 CA와 클라이언트 인증서를 가져옵니다. 스트림 경로는 TLS 위의 가짜 RESP 서버(서버 이름, 잘못된 인증서, `AUTH`, 파이프라인, 리스너 없음)를 쓰는 단위 테스트와, TLS로 시작한 공식 Redis 이미지에 HTTP CONNECT 프록시를 통해 접속하는 `#[ignore]` 라이브 테스트(`tests/provided_stream_live.rs`)로 검증됩니다.
