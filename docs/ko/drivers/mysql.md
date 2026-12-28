# MySQL과 MariaDB

널리 사용되는 오픈 소스 관계형 데이터베이스입니다.
## 한눈에 보기

- **분류** — 관계형
- **쿼리 언어** — SQL
- **기본 포트** — 3306
- **URI 스킴** — `mysql`

## 기능

- 하나의 크레이트에 MySQL과 MariaDB 관계형 드라이버 구현을 모두 포함합니다.
- 네이티브 콘솔(`NATIVE_CONSOLE`): 테이블에는 콘솔이 붙고, 사이드바의 데이터베이스 메뉴에서는 콘솔을 별도 탭으로 열 수 있습니다. 콘솔은 `Connection::execute`를 통해 SQL 문 한 줄씩 실행하며, 편집기의 검증, 위험 쿼리 확인, 감사 행, 쿼리 기록을 사용합니다. 이 드라이버는 `QueryRequest::limit`(`REQUEST_ROW_LIMIT`)을 적용하므로 콘솔 명령에도 편집기의 행 제한이 적용됩니다.
- SQL 실행, 스키마 탐색, 인덱스, 외래 키, CHECK 제약 조건, UNIQUE 제약 조건을 지원합니다.
- `DECIMAL` 값을 MySQL이 저장한 정확한 십진수로 표시합니다.
- 인증, SSH 터널링, URI/수동 연결 모드를 지원합니다.
- 다섯 가지 고유 SSL 모드(`DISABLED`, `PREFERRED`, `REQUIRED`, `VERIFY_CA`, `VERIFY_IDENTITY`)를 갖춘 TLS: `VERIFY_CA`는 호스트 이름 검증을 건너뛰면서 서버 인증서 체인을 검증하고, `VERIFY_IDENTITY`는 둘 다 검증합니다. 검증 모드에서는 사용자 지정 루트 CA가 시스템 신뢰 저장소를 대체하며, 클라이언트 인증서 + 키로 상호 TLS를 활성화할 수 있습니다. `rustls`/`aws-lc-rs` 백엔드를 사용합니다.
- SSL 모드는 프로필을 읽는 지점에서 한 번 정규화됩니다: 앞뒤 공백을 제거하고 대문자로 바꾸므로, 직접 편집한 `preferred`, `verify_ca`, `Verify_Identity`는 표준 모드로 읽힙니다. 이로 인해 직접 편집한 비표준 철자의 데스크톱 동작이 바뀌었습니다. 이전에는 정확한 대문자 철자만 인식되었고 다른 철자는 알 수 없는 모드 분기로 빠져, TLS로 연결하고 유효하지 않은 인증서를 허용하며 평문으로 되돌아가지 않았습니다. 이제 소문자 `preferred`는 서버가 TLS를 제공하지 않으면 평문으로 되돌아가는데, 이전에는 TLS 없이 연결하지 않고 실패했습니다. 소문자 `disabled`는 TLS 없이 연결하는데, 이전에는 TLS를 사용했습니다. 소문자 `verify_ca`와 `verify_identity`는 체인(`verify_identity`는 호스트 이름도)을 검증하는데, 이전에는 유효하지 않은 인증서를 허용했습니다. 소문자 `required`는 그대로입니다. 정규화는 검증 모드에 더 안전한 해석이므로 유지되며, Connection Manager는 대문자 철자를 기록하므로 직접 편집한 프로필만 영향을 받습니다.
- 엄격한 이그레스 TLS(C1', 기본값인 엄격한 egress 모드의 헤드리스 서버. 완화 모드에서는 프로필이 설정된 대로 연결합니다): 연결 설정에 `egress_tls = "true"`가 있는 프로필은 `VERIFY_IDENTITY`로만 연결합니다. 다른 모든 모드 — 유효하지 않은 인증서를 허용하는 모드(`PREFERRED`, `REQUIRED`, 알 수 없는 값), `DISABLED`, `VERIFY_CA` — 는 연결을 시도하기 전에 모드와 호스트를 명시한 오류와 함께 거부되며, 폼 경로와 터널 경로 모두 동일합니다. 리스너 기반 SSH 터널(데스크톱의 터널)을 통할 때는 `VERIFY_IDENTITY`조차 데이터베이스 호스트를 명시한 타입 오류로 거부됩니다. 클라이언트가 데이터베이스 호스트 대신 터널의 loopback 리스너를 검증하기 때문입니다(제한 사항 참조). 거기서 연결되는 것은 bastion-loopback 예외뿐입니다. 제공된 스트림 위에서(다음 항목)는 실제 호스트를 검증하므로 `VERIFY_IDENTITY`가 허용됩니다. URI 프로필은 아예 거부됩니다. 이 드라이버에서 mysql URI는 TLS 설정을 전달할 수 없기 때문입니다. 유일한 예외는 bastion loopback입니다: `egress_tunnel_loopback = "true"`가 설정되어 있고 데이터베이스 대상이 bastion 자신의 loopback(`127.0.0.1`, `::1` 또는 `localhost`)인 SSH 터널 프로필은 설정된 모드를 그대로 사용합니다. SSH 채널 이후에 암호화되지 않은 네트워크 구간이 남지 않기 때문입니다. 플래그는 불리언입니다: 대소문자를 구분하지 않는 `true` 또는 `false`이며, 그 밖의 값은 키와 값을 명시한 오류와 함께 연결을 거부합니다(다른 철자를 가진 직접 편집한 프로필은 예전에는 조용히 엄격 모드가 아닌 상태로 남았지만, 이제는 데스크톱에서도 거부됩니다). `ssh_host_key_pin = "SHA256:<지문>"`은 선택적으로 bastion의 호스트 키를 고정합니다: SSH 터널은 정확히 그 키를 제시하는 bastion에만 연결하며(일치하는 고정값이 있는 알 수 없는 호스트는 명시적 결정으로 기록되고, 그 밖의 키는 거부됩니다), 형식이 잘못된 고정값은 키 이름을 명시하며 연결을 거부하고, 고정값이 없으면 데스크톱과 같이 기록된 호스트 키가 결정합니다. 키는 `STRICT_EGRESS_TLS_SETTING`, `TUNNEL_LOOPBACK_EXCEPTION_SETTING`, `SSH_HOST_KEY_PIN_SETTING`으로 다시 내보내지며, 데스크톱 연결 폼은 이를 설정하지 않으므로 이를 가지지 않은 프로필은 데스크톱 기본값을 유지합니다.
- 제공된 스트림 전송(`DriverCapabilities::PROVIDED_STREAM`, `DbDriver::connect_with_transport`): 드라이버가 보유하는 각 세션(카탈로그 세션, 쿼리 세션, `KILL QUERY`를 보내는 세션)은 연결의 `StreamDialer`에 실제 호스트와 포트로 연결된 스트림을 요청합니다. 그래서 헤드리스 데몬은 로컬 리스너 없이 프록시 또는 SSH 터널을 통해 데이터베이스에 접근합니다. 세션 옵션은 여전히 실제 호스트를 지정하므로 `VERIFY_IDENTITY`는 중간 구간이 아니라 데이터베이스에 대해 인증서를 검증하며, 엄격한 이그레스가 여기서 이를 허용하는 이유입니다. `PREFERRED`는 TLS 협상 자체가 실패했을 때만 평문으로 되돌아갑니다. 헤드리스 데몬은 MySQL과 MariaDB 프로필에서 `egress_tunnel_loopback`을 제거하므로 bastion-loopback 예외는 거기서 적용되지 않습니다. MySQL과 MariaDB가 이 지원을 공유합니다.
- 연결 시간 제한: 기본적으로 30초 안에 TCP 연결이 되지 않거나, 세션을 준비하는 동안 한 번의 읽기에서 30초간 응답이 없으면 연결이 실패합니다(읽기 제한은 Unix에서만 적용되며, 연결된 뒤에는 해제되어 긴 쿼리가 중단되지 않습니다). DNS, SSH 터널 열기, 제공된 스트림의 연결은 포함되지 않습니다. 드라이버가 직접 연 연결에서는 TCP keepalive(유휴 60초, Linux와 macOS에서는 간격 15초와 프로브 4회도 설정)가 이후에 사라진 서버도 감지해 끊습니다. 다만 SSH 터널이나 프록시 너머는 감지하지 못하며, 제공된 스트림에는 적용되지 않습니다. URI에서 TCP 연결 제한 시간과 keepalive를 직접 지정할 수 있습니다.
- 전용 취소 경로(`KILL QUERY` 흐름)를 통한 쿼리 취소를 지원합니다.
- CRUD, 인덱스, 외래 키, 테이블 DDL 작업을 위한 SQL/코드 생성을 포함합니다.
- 루틴 탐색: `information_schema.ROUTINES`에서 저장 프로시저와 사용자 정의 함수를 매개변수 타입 및 반환 타입 힌트와 함께 나열합니다(함수만 해당).
- 루틴 정의: `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE`로 전체 `CREATE FUNCTION` 또는 `CREATE PROCEDURE` 본문을 가져옵니다(읽기 전용. 뷰어에서 정의를 편집하거나 실행할 수 없습니다).
- 다중 문 스크립트(여러 개의 `;`로 구분된 문)는 문별로 분할 실행되며, 각 문은 타입이 지정된 prepared 경로로 실행되어 문마다 하나의 결과 집합을 반환합니다. 서버가 prepare를 거부하는 문(예: MySQL의 `START TRANSACTION`, `BEGIN`)은 텍스트 프로토콜로 실행됩니다. 명시적 행 제한은 스크립트와 서버 결과 집합 전체에서 최대 N행만 보관하며, N이 0이어도 실제로 생략된 행을 표시합니다. 이후 변경 작업은 끝까지 실행되고 오류는 전파됩니다.
- 데이터 전송 엔진: 네이티브 다중 행 `INSERT` 대량 적재(`BULK_INSERT`), 원본 테이블의 열을 기반으로 한 드라이버 네이티브 `CREATE TABLE` DDL, `TRUNCATE TABLE` 지원, FK 안전 마이그레이션을 위한 참조 무결성 토글(`SET FOREIGN_KEY_CHECKS`). MySQL과 MariaDB 모두 이 기능을 지원합니다.
- 선언된 테이블: 테이블 편집기가 완전한 생성 메타데이터(ID 열, 기본 키 순서, 차단 요소 없음)를 제공하면, 테이블이 아직 존재하지 않으므로 `SHOW CREATE TABLE` 대신 선언된 열로 `CREATE TABLE`을 생성합니다(`AUTO_INCREMENT`, 열 이름을 알려 주는 타입·기본값 검증). 메타데이터가 없으면 "Generate SQL", 스키마 비교, 전송은 이전처럼 `SHOW CREATE TABLE`로 실제 정의를 복사합니다.
- 행 삽입과 갱신은 셀에 SQL 표현식(`NOW()`, `UUID()`, `DEFAULT`)을 받으며, 따옴표가 붙은 리터럴 대신 그대로 씁니다.
- `program_name` 연결 속성을 `dbflux/<version>`으로 전송하며, `performance_schema.session_connect_attrs`에서 확인할 수 있습니다.
- 쓰기 권한 프로브: 연결 후 현재 사용자에 대해 `@@read_only`/`@@super_read_only`와 `SHOW GRANTS`를 확인하여 읽기 전용 복제본 또는 `INSERT`/`UPDATE`/`DELETE` 권한이 없는 역할을 감지하고, 서버가 어차피 쓰기를 거부할 상황이라면 확인된 변경 정책을 읽기 전용으로 강화합니다(부작용 없음. `@@super_read_only`가 없는 MariaDB에서는 `@@read_only`만 확인합니다).
- 스키마 diff를 통한 컬럼 이름 변경: `ALTER TABLE ... RENAME COLUMN ... TO ...`(`CodeGenerator::generate_rename_column`), `Admin`으로 분류됩니다. MySQL 8.0 이상 또는 MariaDB 10.5.2 이상이 필요합니다.
- 스키마 diff를 통한 제약 조건 변경: 기본 키, 고유 제약 조건, 체크 제약 조건의 추가 또는 삭제(`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`, `generate_add_unique`, `generate_drop_unique`, `generate_add_check`, `generate_drop_check`)를 지원하며, 외래 키 추가 및 삭제와 함께 동작합니다. 수정된 외래 키나 제약 조건은 drop 후 add로 적용됩니다. `DROP PRIMARY KEY`는 이름을 받지 않으며, 고유 제약 조건은 `DROP INDEX`로 삭제합니다. 체크 제약 조건은 추가에 MySQL 8.0.16 이상, 삭제(`DROP CONSTRAINT`)에 8.0.19 이상 또는 MariaDB 10.2.1 이상이 필요하며, 더 오래된 서버는 자체 오류를 반환합니다. 고유 제약 조건의 지원 인덱스는 제약 조건으로서 한 번만 보고됩니다.

### 인스턴스 지표

`SHOW GLOBAL STATUS`에서 가져온 엄선된 실시간 서버 지표 집합을 노출합니다:

- `mysql.threads_connected` — 현재 열려 있는 연결 수
- `mysql.threads_running` — 현재 실행 중인 쿼리
- `mysql.queries_per_sec` — 초당 쿼리 수(누적 카운터)
- `mysql.innodb_buffer_pool_hit_ratio` — InnoDB 버퍼 풀 읽기 효율
- `mysql.innodb_rows_read` — InnoDB 스토리지 엔진에서 읽은 행
- `mysql.innodb_rows_inserted` — InnoDB에 삽입된 행
- `mysql.innodb_rows_updated` — InnoDB에서 업데이트된 행
- `mysql.innodb_rows_deleted` — InnoDB에서 삭제된 행
- `mysql.slow_queries` — 누적 슬로우 쿼리 수
- `mysql.table_locks_waited` — 테이블 수준 잠금 경합 카운터
- `mysql.bytes_sent` — 전송된 네트워크 바이트

각 지표는 실시간 차트 그리기를 위해 단일 `(timestamp_ms, value)` 행으로 반환됩니다.

### 인스턴스 검사기

실행 중인 서버 상태의 표 형태 스냅샷을 노출합니다:

- `mysql.processlist` — `information_schema.PROCESSLIST`의 활성 세션(user, host, db, command, time, state, info)
- 구조화된 쿼리 계획(`Connection::query_plan`): 정확히 하나의 문에 `EXPLAIN FORMAT=JSON`을 실행하며 분석된 계획을 요청하지 않는 한 `ANALYZE` 없이 실행하므로 문은 실행되지 않습니다. MySQL 8과 MariaDB의 계획 트리(테이블, 접근 유형, 키, 검사했거나 예상한 행 수, 비용, 기타 속성)를 드라이버에 독립적인 계획 모델로 매핑합니다. 여러 문으로 된 쿼리나 빈 쿼리는 아무것도 전송하기 전에 거부됩니다.
- 분석된 계획(`QueryPlanRequest::analyzed`, `supports_explain_analyze`): MariaDB는 `ANALYZE FORMAT=JSON`을 실행하며, 이는 `r_rows`, `r_loops`, `r_*_time_ms` 실측값과 옵티마이저 시간이 포함된 동일한 JSON을 반환합니다(MariaDB는 시간을 모든 반복에 걸친 합으로 보고하며, 계획은 반복당 값으로 보관합니다). MySQL 8.0.18+는 `EXPLAIN ANALYZE`를 실행하는데, 실측값을 TREE 텍스트로만 보고하므로 드라이버가 트리 줄(`cost`, `rows`, `actual time=startup..total rows=N loops=L`, `never executed`)을 파싱하고 텍스트를 원본 계획으로 보관하며, MySQL은 계획 수립 시간을 보고하지 않습니다. 공유 분류기가 `Read` 또는 `Metadata`로 분류한 문만 허용되고, 쓰기 문은 아무것도 전송하기 전에 거부되며, 문은 `START TRANSACTION READ ONLY`에서 실행된 뒤 롤백되므로 분류기가 놓친 쓰기(예: 삽입하는 저장 함수)도 서버가 거부합니다. 단, 읽기 전용 트랜잭션이 여전히 허용하는 `TEMPORARY` 테이블에 대한 쓰기는 예외이며, 트랜잭션은 이후 롤백되지만 MyISAM 같은 비트랜잭션 임시 테이블에 대한 쓰기는 롤백으로 되돌릴 수 없습니다.

## 제한 사항

- 리스너 기반 SSH 터널(클라이언트에 loopback 주소를 넘기는 데스크톱의 터널)을 통한 엄격한 이그레스 TLS는 약화되는 대신 거부됩니다: MySQL 클라이언트는 접속하는 주소에서 TLS 서버 이름을 얻고 `mysql` 크레이트의 `SslOpts`는 서버 이름 재정의를 노출하지 않으므로, 거기서의 `VERIFY_IDENTITY`는 프로필의 데이터베이스 호스트 이름이 아니라 터널의 loopback 리스너(`127.0.0.1`)를 검증하게 됩니다. 엄격한 이그레스는 bastion-loopback 예외가 적용되지 않는 한, 터널을 열기 전에 호스트를 명시한 타입 오류로 이 조합을 거부합니다. 서버 이름 재정의 수단은 없습니다. 제공된 스트림 전송은 클라이언트를 실제 호스트로 이어지는 스트림에 연결해 그 필요를 없애며, 헤드리스 데몬이 쓰는 경로가 이것입니다(기능 참조). 이전 빌드는 리스너 조합을 허용하고 loopback 리스너를 검증했습니다.
- 제공된 스트림 위에서는 연결 URI 프로필이 거부되고(이 드라이버에서 mysql URI는 TLS 설정을 전달할 수 없습니다. 프로필을 호스트, 포트, ssl 모드 필드로 복사하세요), 아직 SSH 터널을 지정한 프로필도 거부됩니다. 호출자가 먼저 프로필에서 중간 구간을 제거해야 합니다. HTTPS 프록시와 NTLM 또는 Negotiate 인증이 필요한 프록시는 프록시 다이얼러가 거부합니다. 드라이버가 받는 스트림은 단순히 연결된 소켓이기 때문입니다.
- 엄격한 이그레스 TLS는 프록시로 리디렉션된 프로필에도 여전히 적용되지만, 호스트 이름 아이덴티티는
 사라집니다: `redirect_to_tunnel`(dbflux_core)이 프로필의 연결 설정을 유지한 채 프로필의 호스트와
 포트를 리디렉션 대상으로 덮어쓰므로, 엄격한 게이트는 여전히 실행되어 약한 모드를 거부합니다 — 하지만
 `VERIFY_IDENTITY`는 리디렉션이 접속한 주소(`127.0.0.1`)를 검증하지 프로필의 원래 데이터베이스 호스트
 이름을 검증하지 않으므로, 서버 인증서가 그 주소를 포함해야 합니다. 엄격한 이그레스 TLS는 직접 연결,
 SSH 터널, 리디렉션 연결 모두에 적용되며, 리디렉션에서 사라지는 것은 원래 호스트 이름의 아이덴티티
 검증뿐입니다.
- 표현식 셀을 담은 삽입이나 서버가 `AUTO_INCREMENT` id를 생성하는 삽입은 저장된 행을 돌려주지 않고 성공합니다. 드라이버가 어떤 행을 썼는지 알 수 없으므로, 그리드는 다시 불러올 때까지 서버 쪽 값으로 갱신되지 않습니다.
- 명시적 문 실행 시간 제한과 행 수 제한이 있는 인스턴스 지표/검사기 요청은 실행 전에 거부됩니다. 제한 없는 요청은 기존 동작을 유지합니다. 보관 행 수 제한은 바이트 수, 서버 작업량, 엔진 메모리 할당 또는 경과 시간을 제한하지 않습니다. 호스팅된 MariaDB는 검증하지 않았습니다.
- SQL 전용 드라이버입니다. 문서 또는 키-값 API를 노출하지 않습니다.
- `information_schema.VIEW_TABLE_USAGE`가 없는 MariaDB에서는 테이블 삭제 확인 창이 뷰 정의에서 `` `database`.`table` `` 이름을 검색해 종속 뷰를 찾으므로, 다른 뷰를 통해서만 테이블을 읽는 뷰는 표시되지 않습니다.
- MySQL 8.0.16 이전 버전은 `CHECK` 제약 조건을 저장하지 않으므로 테이블 세부 정보에 표시되지 않습니다. MariaDB 10.2.22 이전 버전(10.3 시리즈는 10.3.10 이전)은 제약 조건을 저장하지만 `information_schema.CHECK_CONSTRAINTS`가 없으므로, 테이블 세부 정보에 check 제약 조건이 조건식 없이 표시됩니다.
- `DECIMAL` 열은 decimal 열 종류가 없으므로 `ColumnKind::Float`로 보고됩니다. 차트 등 열 종류를 사용하는 기능은 이 열을 부동소수점 숫자로 취급하지만, 값 자체는 정확하게 유지됩니다.

- 인스턴스 지표는 호출당 하나의 데이터 포인트(`SHOW GLOBAL STATUS`의 현재 스냅샷)를 반환하며 과거 시계열이 아닙니다. 누적 카운터(예: `mysql.bytes_sent`)는 단조 증가하므로 절대적인 비율이 아니라 샘플 간 변화량으로 해석해야 합니다.

- `performance_schema` 가용성 프로브는 카탈로그 생성 시점에 한 번 실행됩니다. `performance_schema`가 없으면 performance_schema 전용 지표는 `list_metrics()`에서 생략됩니다. 정적 지표 집합(`SHOW GLOBAL STATUS` 기반)은 항상 사용할 수 있습니다.

- 다중 문 스크립트는 하나의 원자적 서버 측 배치가 아니라 각 문을 순차적으로 실행합니다. 문 분할은 텍스트 기반이므로 `;`를 포함하는 저장 프로그램 본문(예: `CREATE PROCEDURE ... BEGIN ... END`)을 잘못 분할할 수 있습니다.
- 취소는 `KILL QUERY`가 실행될 때의 서버 권한과 연결 상태에 따라 달라집니다.
- 코드 생성은 지원되는 MySQL/MariaDB 구문으로 한정됩니다. 지원되지 않는 생성기 ID는 `NotSupported`를 반환합니다.
- 루틴 목록은 FUNCTION과 PROCEDURE 타입만 다룹니다. MySQL 집계 함수(`CREATE AGGREGATE FUNCTION` UDF 플러그인으로 등록)와 윈도우 함수는 `information_schema.ROUTINES`에 나타나지 않으므로 목록에 포함되지 않습니다.
- `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE`는 `SHOW_ROUTINE` 권한(MySQL 8.0+) 또는 해당 루틴의 소유권이 필요합니다. 권한이 충분하지 않으면 정의 열이 `NULL`을 반환하고 뷰어는 소스 대신 알림을 표시합니다.
- 읽기 전용 강제: DBFlux가 읽기로 무인 실행하는 요청(MCP `execute_script`에서 `Read` 또는 `Metadata`로 분류된 스크립트, 편집기 자동 새로 고침)은 `START TRANSACTION READ ONLY` 안에서 실행된 뒤 롤백됩니다. 요청에는 실행 가능한 주석(`/*! */`, `/*M! */`)과 `INTO`라는 단어가 없는 `SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXPLAIN`, `TABLE`, `VALUES` 문만 들어갈 수 있으며, 서버가 열린 트랜잭션이 없고 세션이 `LOCK TABLES` 잠금을 보유할 수 없음을 증명하지 못하면 거부됩니다. MySQL은 세션의 데이터 변경을 거부하지만, 읽기 전용 트랜잭션에서도 변경할 수 있는 `TEMPORARY` 테이블은 예외이며 `GET_LOCK`이나 사용자 정의 함수 같은 외부 효과가 있는 함수는 막지 못합니다. 실제 경계는 여전히 최소 권한 데이터베이스 자격 증명입니다.
- 분석된 계획은 문을 실제로 실행하며 MySQL 8.0.18 이상이 필요합니다(MySQL 5.7은 구문 오류로 응답). 읽기 전용 트랜잭션은 `GET_LOCK`이나 `TEMPORARY` 테이블 같은 부작용을 막지 못합니다. MariaDB의 `ANALYZE FORMAT=JSON`은 읽기 전용 요청에서 허용되지만 `ANALYZE TABLE`은 허용되지 않습니다.

## DDL 지원 범위

### 비트랜잭션 DDL

**중요**: MySQL DDL 작업은 **트랜잭션으로 처리되지 않습니다** — 롤백할 수 없습니다:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- DDL은 즉시 커밋되며, ROLLBACK은 효과가 없습니다!
ROLLBACK;  -- 너무 늦었습니다. 열이 이미 추가되었습니다
```

**예외**: `RENAME TABLE`은 원자적이며(트랜잭션에서 사용해도 안전합니다).

### ALTER TABLE 동작

**테이블 재작성**:
- 대부분의 `ALTER TABLE` 작업은 전체 테이블을 재작성합니다(작업 동안 테이블 잠금)
- 온라인 DDL에는 `ALGORITHM=INPLACE`와 `LOCK=NONE`을 사용하세요(MySQL 5.6+):
  ```sql
  ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL, ALGORITHM=INPLACE, LOCK=NONE;
  ```

**열 추가**:
- 테이블 **끝에** 열 추가: 빠름(메타데이터만 변경)
- 테이블 **중간에** 열 추가: 테이블 재작성(테이블 잠금)
- `AFTER column_name`으로 위치를 지정할 수 있습니다

**기본값과 함께 열 추가**:
- 테이블 재작성(테이블 잠금)
- 기본값이 기존 모든 행에 기록됩니다

**열 타입 변경**:
- 항상 테이블 재작성이 필요합니다(테이블 잠금)
- 데이터 변환은 재작성 중에 이루어집니다

**열 삭제**:
- 테이블 재작성(테이블 잠금)
- 데이터는 즉시 삭제됩니다

**열 이름 바꾸기**:
- 테이블 재작성(테이블 잠금)
- 뷰, 트리거, 애플리케이션 코드가 깨질 수 있습니다

### 인덱스 작업

**CREATE INDEX**:
- 쓰기 작업에 대해 테이블을 잠급니다(읽기는 허용)
- 온라인 인덱스 생성에는 `ALGORITHM=INPLACE, LOCK=NONE`을 사용하세요:
  ```sql
  CREATE INDEX idx_users_email ON users(email) ALGORITHM=INPLACE, LOCK=NONE;
  ```

**DROP INDEX**:
- 쓰기 작업에 대해 테이블을 잠급니다(읽기는 허용)
- 온라인 인덱스 제거에는 `ALGORITHM=INPLACE, LOCK=NONE`을 사용하세요

### 제약 조건

**외래 키**:
- 외래 키 추가는 두 테이블을 모두 스캔합니다(둘 다 잠금)
- 가능하면 `ALGORITHM=INPLACE, LOCK=NONE`을 사용하세요

**UNIQUE 제약 조건**:
- 인덱스 생성이 필요합니다(테이블 잠금)

**CHECK 제약 조건** (MySQL 8.0.16+):
- 메타데이터만 변경(빠름)
- INSERT/UPDATE 시에만 검증됩니다

### 온라인 DDL (MySQL 5.6+)

**ALGORITHM 옵션**:
- `INPLACE` — 테이블을 제자리에서 수정(복사 없음)
- `COPY` — 새 테이블을 만들고 행을 복사(구버전 MySQL의 기본값)
- `INSTANT` — 메타데이터만 변경(MySQL 8.0+, 일부 작업만 지원)

**LOCK 옵션**:
- `NONE` — 동시 읽기와 쓰기 허용
- `SHARED` — 읽기 허용, 쓰기 차단
- `EXCLUSIVE` — 읽기와 쓰기 모두 차단

**예제**:
```sql
ALTER TABLE users 
  ADD COLUMN phone VARCHAR(20) NULL,
  ALGORITHM=INPLACE,
  LOCK=NONE;
```

### 알려진 제한 사항

- DDL은 트랜잭션으로 처리되지 않음(롤백 불가)
- 대부분의 `ALTER TABLE` 작업은 전체 테이블을 재작성함(테이블 잠금)
- 테이블 중간에 열을 추가하려면 재작성이 필요합니다
- 온라인 DDL 지원은 MySQL 버전에 따라 다릅니다
- 대형 테이블의 무중단 DDL에는 `pt-online-schema-change`(Percona Toolkit)를 사용하세요

### 모범 사례

1. **먼저 복사본에서 테스트** — DDL은 롤백할 수 없습니다
2. **온라인 DDL 사용** — 지원되는 경우 `ALGORITHM=INPLACE, LOCK=NONE`을 추가하세요
3. **유지보수 시간 확보** — 트래픽이 적은 시간에 DDL을 실행하세요
4. **테이블 크기 모니터링** — 큰 테이블은 재작성에 더 오래 걸립니다
5. **pt-online-schema-change 사용** — 프로덕션 테이블의 무중단 DDL에 사용하세요
