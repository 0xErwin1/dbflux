# PostgreSQL

고급 오픈 소스 관계형 데이터베이스입니다.

## 한눈에 보기

- **분류** — 관계형
- **쿼리 언어** — SQL
- **기본 포트** — 5432
- **URI 스킴** — `postgresql`

## 기능

- 연결 시간 제한: 연결(TCP, TLS, 로그인)은 30초 또는 URI의 `connect_timeout`(`0`은 제한 없음)에 호스트 주소 수를 곱한 시간이 지나면 실패합니다. 모든 주소가 이 시간을 함께 쓰므로, TCP를 수락한 뒤 응답하지 않는 서버가 전부 소진할 수 있습니다. 로그인 뒤의 `search_path` 조회에는 별도의 제한이 적용됩니다. SSH 터널 열기와 제공된 스트림의 연결은 포함되지 않습니다. 직접 연결에서는 URI에 keepalive 값이 없는 한 이후 TCP keepalive가 약 2분 안에 사라진 서버를 감지합니다. SSH 터널이나 제공된 스트림을 통해서는 감지할 수 없습니다.
- Amazon RDS IAM 인증 시 AWS SDK가 연결마다 새 토큰을 생성합니다.
- SQL 쿼리 실행과 스키마 탐색을 갖춘 PostgreSQL 관계형 드라이버입니다.
- 네이티브 콘솔(`NATIVE_CONSOLE`): 테이블에는 콘솔이 붙고, 사이드바의 데이터베이스 메뉴에서는 콘솔을 별도 탭으로 열 수 있습니다. 콘솔은 `Connection::execute`를 통해 SQL 문 한 줄씩 실행하며, 편집기의 검증, 위험 쿼리 확인, 감사 행, 쿼리 기록을 사용합니다. 이 드라이버는 `QueryRequest::limit`(`REQUEST_ROW_LIMIT`)을 적용하므로 콘솔 명령에도 편집기의 행 제한이 적용됩니다.
- 스키마, 테이블, 뷰, 인덱스, 외래 키, CHECK 제약 조건, UNIQUE 제약 조건, 사용자 정의 타입을 지원합니다.
- 저장 루틴(함수, 프로시저, 집계 함수, 윈도우 함수)을 스키마 트리에서 읽기 전용 정의 뷰어와 함께 노출합니다.
- 인증, SSL, SSH 터널링, URI/수동 연결 모드를 지원합니다. libpq와 마찬가지로 `verify-ca`는 인증서 체인만 검증하고, `verify-full`은 호스트 이름도 확인합니다. SSH 터널을 통할 때 TLS는 프로필의 데이터베이스 호스트 이름을 검증하며, 소켓이 접속하는 loopback 리스너를 검증하지 않습니다. 연결 문자열에 libpq의 `hostaddr` 분리(RDS IAM 경로와 같은 메커니즘)가 포함되므로, TCP가 `127.0.0.1:<터널 포트>`에 접속하는 동안 `host`는 계속 TLS 서버 이름과 인증서 아이덴티티를 제공합니다.
- Supabase 정체성(`supabase`, `supabase` 기능이 켜져 있을 때 `postgres` 옆에 등록되며 기본적으로 켜져 있습니다): Supabase 프로젝트를 위해 같은 구현을 자체 메타데이터, 폼, 드라이버 키(`builtin:supabase`)로 제공합니다. 폼은 기본적으로 사용자와 데이터베이스를 `postgres`로, 포트를 `5432`로 두고 `sslmode=verify-full`로 연결합니다. 평문 폴백을 허용하는 libpq의 `prefer`와 달리 인증서 체인과 호스트를 검증합니다. Supabase는 자체 CA로 인증서에 서명하므로, 프로젝트의 Database Settings에서 루트 인증서를 내려받아 루트 인증서 필드에서 선택하거나 URI에 `sslrootcert`로 지정하십시오. 루트 인증서가 없으면 연결이 실패합니다. `sslmode`를 선언하지 않는 연결 URI도 `verify-full`로 연결하며, 선언된 값은 그대로 둡니다. 지원되는 두 방식 모두 클라이언트 연결마다 서버 연결 하나를 유지하므로 prepared statement, `search_path`를 통한 스키마 선택 등 모든 세션 기능이 동작합니다: 직접 연결(`db.<project-ref>.supabase.co:5432`)과 Supavisor 세션 풀러(`aws-<index>-<region>.pooler.supabase.com:5432`, 사용자 `postgres.<project-ref>`). 인덱스는 프로젝트마다 다르므로 프로젝트의 Connect 대화 상자에서 호스트를 복사하십시오.
- 엄격한 이그레스 TLS(C1', 기본값인 엄격한 egress 모드의 헤드리스 서버. 완화 모드에서는 프로필이 설정된 대로 연결합니다): 연결 설정에 `egress_tls = "true"`가 있는 프로필은 `sslmode=verify-full`로만 연결합니다. 다른 모든 모드는 연결을 시도하기 전에 모드와 호스트를 명시한 오류와 함께 거부되며, 폼 경로, 터널 경로, URI 경로 모두 동일합니다. 플래그는 불리언입니다: 대소문자를 구분하지 않는 `true` 또는 `false`이며, 그 밖의 값은 키와 값을 명시한 오류와 함께 연결을 거부합니다(다른 철자를 가진 직접 편집한 프로필은 예전에는 조용히 엄격 모드가 아닌 상태로 남았지만, 이제는 데스크톱에서도 거부됩니다). 게이트는 PostgreSQL 클라이언트가 실제로 실행할 내용을 기준으로 판단합니다: 최종 연결 문자열이 만들어지면 클라이언트 자체 파서로 분석하고, 클라이언트가 게이트가 허용한 TLS 모드로 읽지 않으면 연결을 거부합니다. 비밀번호 안의 `?` 또는 `@`, 또는 URI 필드의 키워드 문자열 때문에, 텍스트를 직접 분할하는 게이트는 `verify-full`로 읽는데 클라이언트는 `sslmode=disable`로 실행할 수 있습니다. 따라서 엄격한 이그레스에서 URI 필드는 `postgres://` 및 `postgresql://` URI만 받으며, libpq 키워드 문자열은 거부됩니다. 유일한 예외는 bastion loopback입니다: `egress_tunnel_loopback = "true"`가 설정되어 있고 데이터베이스 대상이 bastion 자신의 loopback(`127.0.0.1`, `::1` 또는 `localhost`)인 SSH 터널 프로필은 설정된 sslmode를 그대로 사용합니다. SSH 채널 이후에 암호화되지 않은 네트워크 구간이 남지 않기 때문입니다. `ssh_host_key_pin = "SHA256:<지문>"`은 선택적으로 bastion의 호스트 키를 고정합니다: SSH 터널은 정확히 그 키를 제시하는 bastion에만 연결하며(일치하는 고정값이 있는 알 수 없는 호스트는 명시적 결정으로 기록되고, 그 밖의 키는 거부됩니다), 형식이 잘못된 고정값은 키 이름을 명시하며 연결을 거부하고, 고정값이 없으면 데스크톱과 같이 기록된 호스트 키가 결정합니다. 키는 `STRICT_EGRESS_TLS_SETTING`, `TUNNEL_LOOPBACK_EXCEPTION_SETTING`, `SSH_HOST_KEY_PIN_SETTING`으로 다시 내보내지며, 데스크톱 연결 폼은 이를 설정하지 않으므로 이를 가지지 않은 프로필은 데스크톱 기본값을 유지합니다.
- 제공된 스트림 전송(`DriverCapabilities::PROVIDED_STREAM`, `DbDriver::connect_with_transport`): 헤드리스 데몬은 로컬 리스너 없이 프록시 또는 SSH 터널을 통해 데이터베이스에 접근합니다. 드라이버는 연결의 `StreamDialer`에 실제 호스트와 포트로 연결된 스트림을 요청하고, 그 위에서 TLS를 포함한 PostgreSQL 프로토콜을 실행합니다. 따라서 서버 인증서는 데이터베이스 자체의 호스트 이름에 대해 검증되고(`verify-full`) 중간 구간은 바이트만 중계하며, 취소 요청도 같은 구간을 통해 자체 스트림을 엽니다. 폼 필드 또는 정확히 하나의 TCP 호스트를 지정한 URI를 받으며, 엄격한 이그레스는 직접 연결과 동일하게 적용됩니다. 헤드리스 데몬은 PostgreSQL 프로필에서 `egress_tunnel_loopback`을 제거하므로 bastion-loopback 예외는 거기서 적용되지 않습니다.
- TLS 인증서 파일: Connection Manager의 루트 인증서, 클라이언트 인증서, 클라이언트 키 필드 또는 libpq URI 매개변수 `sslrootcert`, `sslcert`, `sslkey`(예: `postgresql://user@host/db?sslmode=verify-full&sslrootcert=/path/ca.pem`). `verify-ca`와 `verify-full`에서는 루트 인증서가 신뢰할 수 있는 루트에 추가되며, 체인을 검증하지 않는 다른 모드에서는 무시됩니다. 클라이언트 인증서와 키는 `disable`을 제외한 모든 모드에서 상호 TLS용으로 제시됩니다. 파일은 PEM 형식이며 클라이언트 키는 PKCS#8이어야 합니다. 파일이 없거나 읽을 수 없거나 유효하지 않은 경우, 또는 키 없이 클라이언트 인증서만 있는 경우(또는 그 반대)에는 연결을 시도하기 전에 해당 파일을 명시한 오류로 연결이 실패합니다. `sslmode=disable`에서는 파일이 무시됩니다.
- PostgreSQL 취소 토큰을 통한 쿼리 취소를 지원합니다. 취소는 요청 시점에 실행 중이던 쿼리를 대상으로 합니다. 그 쿼리가 끝난 뒤에 드라이버에 도착한 취소는 전송되지 않습니다. PostgreSQL은 취소 요청을 비동기로 적용하므로, 문장이 끝나는 순간에 전송된 요청은 다음 문장에 도달할 수 있습니다.
- 구조화된 쿼리 계획(`Connection::query_plan`): 정확히 하나의 문에 `EXPLAIN (FORMAT JSON)`을 실행하며 분석된 계획을 요청하지 않는 한 `ANALYZE` 없이 실행하므로 문은 실행되지 않습니다. 계획 트리(작업, 릴레이션, 인덱스, 예상 비용과 행 수, 기타 속성)를 드라이버에 독립적인 계획 모델로 매핑합니다. 여러 문으로 된 쿼리나 빈 쿼리는 아무것도 전송하기 전에 거부됩니다.
- 분석된 계획(`QueryPlanRequest::analyzed`, `supports_explain_analyze`): `EXPLAIN (ANALYZE, FORMAT JSON)`을 실행하고 `Actual Startup Time`, `Actual Total Time`, `Actual Rows`, `Actual Loops`, `Planning Time`, `Execution Time`을 매핑하며, `Rows Removed by Filter` 같은 엔진 세부 정보는 노드의 세부 정보에 남습니다. 공유 분류기가 `Read` 또는 `Metadata`로 분류한 문만 허용되고, 쓰기 문은 아무것도 전송하기 전에 거부되며, 문은 `BEGIN READ ONLY`에서 실행된 뒤 롤백되므로 분류기가 놓친 쓰기(예: 삽입하는 volatile 함수)도 서버가 거부합니다. 단, 읽기 전용 트랜잭션이 여전히 허용하는 `TEMPORARY` 테이블에 대한 쓰기는 예외이며, 트랜잭션은 이후 롤백됩니다.
- CRUD, 인덱스, reindex, 외래 키, 타입 작업을 위한 PostgreSQL 전용 SQL/코드 생성을 포함합니다.
- 편집기 컨텍스트 바에서 선택한 스키마가 스키마로 한정되지 않은 이름을 해석합니다. 스키마가 지정된 쿼리를 실행하기 전에 이 스키마가 세션 `search_path`의 맨 앞, 세션의 원래 경로보다 앞에 놓이며, MySQL의 `USE`와 같습니다. 스키마는 공유 세션에 그대로 남으므로, 같은 연결에서 스키마를 선택하지 않은 요청은 마지막으로 선택한 스키마를 기준으로 해석됩니다. 단, 롤백되는 트랜잭션 안에서 이루어진 선택은 그 트랜잭션과 함께 취소됩니다. 세션의 원래 경로는 연결을 열 때 읽습니다. 스키마를 선택할 수 없는 경우(예: 중단된 트랜잭션 안), 여러 문으로 된 스크립트는 실행되지 않고 실패하며, `ROLLBACK` 같은 단일 문은 그대로 실행됩니다. 스크립트가 직접 실행한 `SET search_path`는 선택된 스키마가 있는 다음 쿼리까지 적용됩니다.
- 다중 문 스크립트(여러 개의 `;`로 구분된 문)는 단순 쿼리 프로토콜을 통해 배치로 실행되며 문마다 하나의 결과 집합을 반환합니다.
- 쿼리가 발생시킨 서버 알림과 경고(예: 단독 `COMMIT`의 `WARNING: there is no transaction in progress` 또는 `RAISE NOTICE`)는 그 결과와 함께 반환됩니다. 배치는 모든 알림을 기본 결과에 붙이며, 실패한 쿼리는 알림을 버립니다. 쿼리는 처음 100개의 알림을 유지하고, 나머지 개수를 알려 주는 알림 하나를 덧붙입니다.
- 데이터 전송 엔진: 네이티브 다중 행 `INSERT` 대량 적재(`BULK_INSERT`), 원본 테이블의 열을 기반으로 한 드라이버 네이티브 `CREATE TABLE` DDL, `TRUNCATE TABLE` 지원, FK 안전 마이그레이션을 위한 참조 무결성 토글(`SET session_replication_role`).
- 검증된 1차원 배열을 포함해 `pgvector`의 `vector`, `halfvec`, `sparsevec` 값을 텍스트 결과로 표시합니다.
- `pgvector` `vector` 열이 있는 테이블에서 선택한 행과 가장 가까운 행을 L2 거리, 코사인 거리 또는 내적으로 찾습니다. 쿼리는 거리를 `nearest_distance`(`dbflux_core::NEAREST_DISTANCE_COLUMN`)로 이름 붙이고, 그리드는 선택한 행 아래에 거리를 첫 열로 보여 주며 pgvector의 음의 내적 대신 내적 자체를 표시합니다. `halfvec`와 `sparsevec` 열은 이 검색을 제공하지 않습니다.
- `json` 또는 `jsonb` 열이 있는 테이블은 그리드 옆에 문서 보기를 제공합니다. 각 행은 JSON 값이 펼쳐진 문서로 열립니다. 트리는 읽기 전용이며 편집은 그리드에서 합니다.
- TimescaleDB 하이퍼테이블은 시계열로 읽힙니다. 세부 정보에 시간 차원을 지정하는 `Hypertable` 저장 힌트가 붙고, 테이블은 행 옆에 그 열을 축으로 한 차트와 함께 열립니다. TimescaleDB가 없는 서버에서는 달라지는 것이 없습니다.
- 1차원 배열을 포함해 전문 검색의 `tsvector`와 `tsquery` 값을 PostgreSQL의 정규 텍스트 형태로 표시합니다.
- 1차원 `numeric[]` 배열을 포함해 `numeric` 값을 PostgreSQL이 저장한 정확한 십진수로 표시합니다.
- `infinity`와 `-infinity` 날짜와 타임스탬프, 그리고 그 1차원 배열을 PostgreSQL 자체의 텍스트로 표시합니다.
- 연결 문자열이 이미 `application_name`을 설정하고 있지 않은 한, 클라이언트 신원을 서버에 `application_name=dbflux/<version>`으로 보고합니다. 설정되어 있다면 사용자가 지정한 값을 유지합니다.
- 연결 후 쓰기 권한을 프로브합니다: 복제본이거나 읽기 전용 트랜잭션 모드라면 권한과 무관하게 읽기 전용으로 확인되고, 그렇지 않으면 인증된 역할이 보이는 기본 테이블에 가진 `INSERT`/`UPDATE`/`DELETE` 권한이 결정합니다. 데이터베이스가 비어 있거나 프로브가 실패하면 판정 불가로 처리되어 프로필 자체의 변경 정책은 그대로 유지됩니다.
- 스키마 diff를 통한 컬럼 이름 변경: `ALTER TABLE ... RENAME COLUMN ... TO ...`(`CodeGenerator::generate_rename_column`), `Admin`으로 분류됩니다.
- 스키마 diff를 통한 제약 조건 변경: 기본 키, 고유 제약 조건, 체크 제약 조건의 추가 또는 삭제(`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`, `generate_add_unique`, `generate_drop_unique`, `generate_add_check`, `generate_drop_check`)를 지원하며, 외래 키 추가 및 삭제와 함께 동작합니다. 수정된 외래 키나 제약 조건은 drop 후 add로 적용됩니다. 기본 키 삭제는 인트로스펙션으로 읽은 기본 인덱스의 이름을 사용하며, 이름이 없으면 변경은 사유와 함께 거부됩니다. 체크 표현식은 문에 반영되기 전에 검증되고, 고유 제약 조건의 지원 인덱스는 제약 조건으로서 한 번만 보고됩니다.

### 인스턴스 지표

PostgreSQL 시스템 뷰에서 가져온 엄선된 실시간 서버 지표 집합을 노출합니다:

- `pg.tps` — 초당 트랜잭션 수(`pg_stat_database`에서)
- `pg.cache_hit_ratio` — 버퍼 캐시 적중률(`pg_statio_user_tables`에서)
- `pg.active_connections` — 상태가 `'active'`인 연결
- `pg.idle_connections` — 상태가 `'idle'`인 연결
- `pg.blocks_read` — 디스크에서 읽은 블록(`pg_statio_user_tables`에서)
- `pg.stat_statements.mean_exec_ms` — 쿼리별 평균 실행 시간(`pg_stat_statements` 확장 필요)

각 지표는 실시간 차트 그리기를 위해 단일 `(timestamp_ms, value)` 행으로 반환됩니다.

### 인스턴스 검사기

실행 중인 서버 상태의 표 형태 스냅샷을 노출합니다:

- `pg.activity` — `pg_stat_activity`의 현재 세션(쿼리 텍스트, 상태, 대기 이벤트, 소요 시간)
- `pg.locks` — `pg_locks`를 `pg_class`와 조인한 활성 잠금

- 행 제한은 결과를 스트리밍하면서 요청 전체에 걸쳐 요청한 수의 행만 보관하고, 결과 집합마다 생략된 행이 있는지 표시합니다. 실행은 항상 끝까지 완료됩니다.
- 행 제한이 있는 다중 문 배치는 같은 타입 지정 스트리밍 경로로 문을 하나씩 실행하며, 요청 전체가 하나의 행 예산을 공유합니다. 예산이 소진된 뒤의 문도 계속 실행되고, 결과 집합은 제한 없는 실행과 같은 순서를 유지하며(첫 번째가 기본 결과), 배치는 첫 번째 실패에서 멈춥니다.
- 행 제한이 있는 배치는 같은 스크립트를 제한 없이 하나의 단순 쿼리로 실행할 때와 같은 트랜잭션 경계를 유지합니다. 사용자 트랜잭션 밖의 문은 드라이버가 열고 커밋하는 트랜잭션 안에서 실행되며, 실패하면 롤백되므로 어떤 문도 남지 않습니다. 스크립트의 `BEGIN`은 앞선 문을 그 트랜잭션에 포함하고 `COMMIT` 또는 `ROLLBACK`은 이를 끝냅니다. 이는 PostgreSQL의 암시적 트랜잭션 블록과 같습니다. 열려 있는 세션 트랜잭션 안에서는 문이 그 트랜잭션에 합류하며, 실패하면 트랜잭션이 중단된 상태로 남습니다.
- 요청된 실행 시간 제한은 실행 전에 거부됩니다.
- 서버가 문을 거부한 위치를 보고합니다. 구문 오류나 알 수 없는 이름에는 문제가 된 토큰의 위치가 포함되며(`ErrorPosition::Original`, 1부터 시작하는 문자 인덱스를 드라이버가 전송한 SQL 안의 바이트 오프셋으로 변환하고, 스크립트와 행 제한 배치 안에서도 마찬가지), 편집기가 그 토큰을 표시합니다. PL/pgSQL 본문처럼 서버가 생성한 쿼리 안의 위치(`ErrorPosition::Internal`)는 무시합니다. 편집기는 전송된 텍스트가 편집기의 텍스트와 여전히 일치하는 동안에만 토큰을 표시합니다. 오류가 돌아오기 전에 편집하거나 전송 전에 텍스트가 바뀌면 표시가 없습니다.

## 제한 사항

- Supabase 트랜잭션 모드는 지원하지 않습니다. 포트 `6543`(트랜잭션 풀러의 포트로, 문이 비어 있는 아무 서버 연결에서나 실행되어 prepared statement와 세션 상태가 깨지는 곳)의 `supabase` 프로필은 어떤 연결 시도보다 먼저, 폼과 모든 연결 경로(폼, URI, 제공된 스트림)에서 직접 연결과 세션 방식이라는 대안을 알려 주는 오류와 함께 거부됩니다. 일반 `postgres` 프로필은 다른 포트와 마찬가지로 포트 `6543`을 그대로 사용합니다. URI 필드는 libpq 키워드 문자열(`host=... dbname=...`)도 받지만, 이 구문으로는 `verify-full`을 요청할 수 없습니다. `sslmode`를 선언하지 않은 키워드 문자열은 검증 없이 연결하는 대신 연결 시도 전에 거부되며, 선언된 값은 그대로 둡니다. 비밀번호에 인코딩되지 않은 `?`가 있는 경우처럼 포트나 TLS 모드를 확실하게 읽을 수 없는 URI도 거부됩니다. Supabase 폼은 RDS IAM도 SSH 터널도 제공하지 않으며, RDS IAM(`dbfluxAuth=rds-iam`)을 요청하는 프로필은 거부됩니다. 헤드리스 서버와 `dbflux-driver-host`는 이 정체성을 PostgreSQL 이그레스 규칙으로 처리하며, 데몬은 두 이그레스 모드 중 어느 쪽에서든 트랜잭션 모드 프로필을 거부합니다.
- RDS IAM(체크박스 또는 URI의 `dbfluxAuth=rds-iam`)을 요청하는 가져온 연결은 가져오기 미리보기에서 허용한 경우에만 이를 유지합니다. 허용하지 않으면 이 옵션이 있는 URI는 통째로 제외됩니다.
- 엄격한 이그레스 TLS는 프록시로 리디렉션된 프로필에도 여전히 적용되지만, 호스트 이름 아이덴티티는
 사라집니다: `redirect_to_tunnel`(dbflux_core)이 프로필의 연결 설정을 유지한 채 프로필의 호스트와
 포트를 리디렉션 대상으로 덮어쓰므로, 엄격한 게이트는 여전히 실행되어 약한 sslmode를 거부합니다 —
 하지만 `verify-full`은 프로필의 원래 데이터베이스 호스트 이름 대신 리디렉션이 접속한 주소인
 `127.0.0.1`을 검증하므로, 서버 인증서가 그 주소를 포함해야 합니다. 엄격한 이그레스 TLS는 직접
 연결, SSH 터널, 리디렉션 연결 모두에 적용되며, 리디렉션에서 사라지는 것은 원래 호스트 이름의
 아이덴티티 검증뿐입니다. RDS IAM 프로필은 예외입니다: 리디렉션이 런타임 터널 포트만 기록하고(드라이버가
 자체 비밀번호를 생성하므로 `redirect_to_tunnel`이 프로필의 호스트를 그대로 둡니다), IAM 연결은
 프로필의 데이터베이스 호스트 이름을 검증합니다 — loopback은 접속 주소(`hostaddr`)일 뿐이므로
 아이덴티티는 사라지지 않습니다.

- 제공된 스트림 위에서는 여러 호스트나 유닉스 소켓을 지정한 연결 URI가 거부되고(스트림은 하나의 대상으로 이어집니다), RDS IAM도 거부되며, 아직 SSH 터널을 지정한 프로필도 거부됩니다. 호출자가 먼저 프로필에서 중간 구간을 제거해야 합니다. HTTPS 프록시와 NTLM 또는 Negotiate 인증이 필요한 프록시는 프록시 다이얼러가 거부합니다. 드라이버가 받는 스트림은 단순히 연결된 소켓이기 때문입니다.

- RDS IAM에는 AWS 지원 빌드와 호스트 이름을 검증하는 TLS가 필요합니다. 직접 연결 또는 AWS SSM 터널을 지원합니다. IAM 연결은 클라이언트 인증서나 키를 보내지 않습니다. 상호 TLS는 지원하지 않으며 IAM URI에서는 `sslcert`와 `sslkey`를 사용할 수 없습니다.
- 행 제한은 서버 작업, 네트워크 전송량, 실행 시간이 아닌 보관량만 제한합니다. 변경 작업은 모든 효과를 완료합니다.
- 인스턴스 지표와 검사기의 행 제한은 실행 전에 거부됩니다. 제한 없는 배치는 기존 동작을 유지합니다.
- 행 제한이 있는 배치는 어떤 문도 실행하기 전에 `PREPARE TRANSACTION`과, 명시적 트랜잭션 밖의 문 뒤에 오는 `SAVEPOINT`, `RELEASE`, `ROLLBACK TO` 또는 체인된 `COMMIT`/`ROLLBACK`을 거부합니다. PostgreSQL은 암시적 트랜잭션 블록 안에서 이들을 거부하지만, 드라이버가 여는 트랜잭션은 이들을 허용하기 때문입니다.
- `VACUUM`이나 `CREATE INDEX CONCURRENTLY`처럼 트랜잭션 블록 안에서 실행할 수 없는 문은 행 제한이 있는 배치 안에서 PostgreSQL 자체 오류로 실패하며, 이는 제한 없는 배치와 같습니다.
- 행 제한이 있는 배치는 SQL 편집기의 문 분할기로 나뉘는데, 이 분할기는 SQL 표준 `BEGIN ATOMIC` 함수 본문을 인식하지 않습니다. 이를 포함한 배치는 실행되지 않고 구문 오류로 실패하며 롤백됩니다. 같은 함수만 담은 요청은 정상적으로 실행됩니다.

- 제한 없는 배치(다중 문) 결과 열에는 타입 메타데이터가 없습니다. 값은 텍스트로 반환되며 이에 대해서는 차트 자동 감지가 비활성화됩니다. 완전한 타입 정보를 가진 열이 필요하면 단일 문을 실행하세요.

- `pg.stat_statements.mean_exec_ms`는 `pg_stat_statements` 확장이 설치되어 있고 로드되어 있을 때만 사용할 수 있습니다. 드라이버는 카탈로그 생성 시점에 이 확장의 존재를 확인하고, 없으면 해당 지표를 `list_metrics()`에서 생략합니다.

- 인스턴스 지표는 호출당 하나의 데이터 포인트(현재 스냅샷)를 반환하며 과거 시계열이 아닙니다. UI는 설정된 새로고침 간격으로 폴링하여 실시간 차트를 만듭니다.

- SQL 전용 드라이버입니다. 문서 또는 키-값 API를 노출하지 않습니다.
- 드라이버가 디코딩할 수 없는 단일 문의 `NULL`이 아닌 값(예: 디코더가 없는 타입의 값이나 표현할 수 있는 범위를 벗어난 날짜)은 지원되지 않는 타입으로 표시되고 결과에 표시가 남습니다. 실제 `NULL`은 계속 `NULL`로 표시됩니다. 서버 자체의 텍스트를 읽으려면 열을 `text`로 캐스팅하세요. 인스턴스 검사기는 그런 셀의 열과 타입을 로그에 기록합니다.
- `money` 값은 지원되지 않는 타입으로 표시됩니다. 전송 형식은 정수 금액을 담고 있고 그 소수 자릿수는 클라이언트가 볼 수 없는 서버의 `lc_monetary` 설정에서 정해집니다. 읽으려면 열을 `numeric` 또는 `text`로 캐스팅하세요.
- 집계 함수와 윈도우 함수의 루틴 정의는 `pg_get_functiondef`가 지원하지 않기 때문에 카탈로그 메타데이터로부터 합성됩니다.
- 루틴 편집과 실행은 지원되지 않습니다. 루틴 뷰어는 읽기 전용입니다.
- 취소는 최선 노력이며 취소 시점의 서버/세션 상태에 따라 달라집니다.
- 취소는 문장 하나가 아니라 요청 전체를 대상으로 합니다. 행 제한이 있는 여러 문장 실행에서 한 문장 중에 요청한 취소가 같은 실행의 이후 문장을 중단할 수 있습니다.
- 코드 생성은 지원되는 PostgreSQL 구문만 대상으로 합니다. 지원되지 않는 생성기 ID는 `NotSupported`를 반환합니다.
- 읽기 전용 강제: DBFlux가 읽기로 무인 실행하는 요청(MCP `execute_script`에서 `Read` 또는 `Metadata`로 분류된 스크립트, 편집기 자동 새로 고침)은 `BEGIN READ ONLY` 안에서 실행된 뒤 롤백되며, 열린 트랜잭션 안에서는 거부됩니다. PostgreSQL은 세션의 데이터 변경을 거부하지만, 읽기 전용 트랜잭션에서도 변경할 수 있는 `TEMPORARY` 테이블은 예외이며 `dblink_exec`, `COPY ... TO PROGRAM`, `lo_export`, `pg_terminate_backend`, advisory lock 같은 외부 효과가 있는 함수는 막지 못합니다. 실제 경계는 여전히 최소 권한 데이터베이스 자격 증명입니다. 열린 트랜잭션을 감지하기 위해 드라이버는 먼저 `SAVEPOINT` 프로브를 실행하며, 이 프로브는 트랜잭션 밖에서는 SQLSTATE `25P01`(활성 트랜잭션 없음)로 실패합니다. 따라서 트랜잭션 밖에서 실행되는 읽기 전용 요청마다, 편집기 자동 새로 고침의 각 주기를 포함해, 서버 로그에 `ERROR`가 한 줄씩 기록됩니다.
- 분석된 계획은 문을 실제로 실행합니다. `SELECT`는 그 비용만큼 들고, 읽기 전용 트랜잭션이 막지 못하는 부작용(`TEMPORARY` 테이블, `dblink_exec`, `pg_terminate_backend`, advisory lock)은 그대로 발생합니다. 분석된 계획은 열린 트랜잭션 안에서는 다른 읽기 전용 요청처럼 거부됩니다.

## DDL 지원 범위

### 트랜잭션 DDL

PostgreSQL은 **트랜잭션 DDL**을 지원합니다 — `CREATE INDEX CONCURRENTLY`를 제외한 모든 DDL 작업은 트랜잭션으로 감싸고 롤백할 수 있습니다:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- 변경 사항을 테스트해 봅니다
ROLLBACK;  -- 문제가 생기면 안전하게 롤백할 수 있습니다
```

**예외**: `CREATE INDEX CONCURRENTLY`와 `DROP INDEX CONCURRENTLY`는 트랜잭션 안에서 실행할 수 없습니다.

### ALTER TABLE 동작

**기본값과 함께 열 추가(PostgreSQL 11+)**:
- 빠름(메타데이터만 변경하는 작업)
- 테이블 재작성이 필요 없습니다
- 읽기/쓰기를 위해 테이블을 잠그지 않습니다

**기본값 없이 열 추가**:
- 빠름(재작성 없음)
- 기존 행은 새 열에서 `NULL`을 갖습니다

**열 타입 변경**:
- 테이블 재작성이 필요할 수 있습니다(테이블 잠금)
- 사용자 지정 변환에는 `USING` 절을 사용하세요: `ALTER COLUMN age TYPE integer USING age::integer`

**열 삭제**:
- 빠름(열을 삭제됨으로 표시, 재작성 없음)
- 데이터는 즉시 회수되지 않습니다(필요하면 `VACUUM FULL`을 사용)

**열 이름 바꾸기**:
- 빠름(메타데이터만 변경)
- 뷰, 트리거, 애플리케이션 코드가 깨질 수 있습니다

### 인덱스 작업

**CREATE INDEX**:
- 쓰기 작업에 대해 테이블을 잠급니다(읽기는 허용)
- 무중단 인덱스 생성에는 `CONCURRENTLY`를 사용하세요:
  ```sql
  CREATE INDEX CONCURRENTLY idx_users_email ON users(email);
  ```

**DROP INDEX**:
- 쓰기 작업에 대해 테이블을 잠급니다(읽기는 허용)
- 무중단 인덱스 제거에는 `CONCURRENTLY`를 사용하세요:
  ```sql
  DROP INDEX CONCURRENTLY idx_users_email;
  ```

**REINDEX**:
- 읽기와 쓰기 모두에 대해 테이블을 잠급니다
- 무중단 reindex에는 `CONCURRENTLY`(PostgreSQL 12+)를 사용하세요

### 제약 조건

**제약 조건 추가**:
- `CHECK`와 `UNIQUE` 제약 조건은 테이블을 스캔합니다(대형 테이블에서는 시간이 걸릴 수 있음)
- 검증을 미루려면 `NOT VALID`를 사용하세요:
  ```sql
  ALTER TABLE users ADD CONSTRAINT age_check CHECK (age >= 0) NOT VALID;
  -- 나중에 잠금 없이 검증합니다:
  ALTER TABLE users VALIDATE CONSTRAINT age_check;
  ```

**외래 키**:
- 외래 키 추가는 두 테이블을 모두 스캔합니다
- 무중단 FK 생성에는 `NOT VALID` + `VALIDATE CONSTRAINT`를 사용하세요

### 사용자 정의 타입

**CREATE TYPE (enum)**:
- 빠름(메타데이터만 변경)
- 열거형 값을 추가하려면 `ALTER TYPE ... ADD VALUE`를 사용하세요:
  ```sql
  ALTER TYPE status_enum ADD VALUE 'archived';
  ```
  **참고**: 트랜잭션 안에서 롤백할 수 없습니다(즉시 커밋됨)

**DROP TYPE**:
- 테이블이 해당 타입을 사용 중이면 실패합니다
- 의존하는 열을 먼저 삭제해야 합니다

### 알려진 제한 사항

- `CREATE INDEX CONCURRENTLY`는 순간적으로 배타적 잠금이 필요합니다(트래픽이 많은 테이블에서는 차단될 수 있음)
- `ALTER TYPE ADD VALUE`는 롤백할 수 없습니다
- 열 삭제는 디스크 공간을 즉시 회수하지 않습니다(`VACUUM FULL` 필요)
