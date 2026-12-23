# SQL Server

Base de datos relacional Microsoft SQL Server.

## De un vistazo

- **Categoría** — Relacional
- **Query language** — T-SQL
- **Puerto por defecto** — 1433
- **Esquema de URI** — `sqlserver`

Driver de Microsoft SQL Server para DBFlux, construido sobre el cliente TDS
[`tiberius`](https://crates.io/crates/tiberius).

## Funcionalidades

- Driver relacional para SQL Server / Azure SQL con ejecución de queries SQL y
  descubrimiento de schema.
- Planes de query estructurados (`Connection::query_plan`): el plan estimado
  proviene de `SET SHOWPLAN_XML`, así que el statement se compila y nunca se
  ejecuta, y se devuelve como un árbol de operadores con costos, estimaciones de
  filas, uso de índices y advertencias. `SHOWPLAN_XML` es estado de la sesión,
  por lo que se activa y desactiva mientras se retiene la conexión, y una sesión
  que no puede revertirse se reemplaza.
- Consola nativa (`NATIVE_CONSOLE`): las tablas acoplan una consola, y el menú
  de una base de datos en la barra lateral abre una en su propia pestaña, que
  ejecuta una línea de sentencia SQL a la vez mediante `Connection::execute`
  con la validación del editor, la confirmación de queries peligrosas, las
  filas de auditoría y el historial de consultas. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- Autenticación mediante logins de SQL Server (usuario + contraseña); el modo
  URI acepta connection strings ADO, JDBC y
  `sqlserver://user:pass@host:port/db`. Una cadena ADO o JDBC sin la clave
  `Encrypt` se conecta con el cifrado en `off`; usa `Encrypt=true` para cifrar
  la sesión.
- Las columnas `sql_variant` se decodifican al valor del tipo base de cada
  fila: un `int` se muestra como entero, un `nvarchar` como texto y un `NULL`
  como nulo.
- Reporta `Application Name` como `dbflux/<version>` salvo que la connection
  string o URI ya definan uno, en cuyo caso el valor del usuario siempre gana;
  el esquema de URL `sqlserver://`/`mssql://` acepta un parámetro de query
  `applicationname` para esto.
- Modos de encriptación TLS (`off`, `on`, `required`) vía el `EncryptionLevel`
  de tiberius. El formulario expone un único desplegable **SSL Mode**; el flag
  `TrustServerCertificate` se deriva automáticamente:
  - `off` — sin encriptación (el paquete de login sigue encriptado por TDS).
  - `on` — encriptado, acepta certificados autofirmados. Ideal para SQL Server
    local/de desarrollo con su certificado autogenerado.
  - `required` — encriptado, valida la cadena del certificado. Úsalo contra
    servidores con un certificado firmado por una CA real (Azure SQL, etc.).
    Seleccionar `required` muestra la ruta de **CA certificate**; cuando se
    define, la cadena se valida contra esa CA (`trust_cert_ca` de tiberius),
    por lo que los servidores firmados por una CA privada o corporativa
    conectan sin confiar en cualquier certificado; la CA se confía junto con
    el almacén de confianza del sistema. Si se deja vacía, se usa solo el
    almacén de confianza del sistema. El modo `on` ignora la ruta.
  En modo URI, `?trust=true|false` sobrescribe explícitamente el valor derivado
    si necesitas una combinación inusual (p. ej.
    `?encrypt=required&trust=true`).
- Soporte opcional de instancias con nombre de SQL Server (`SQLEXPRESS`,
  `MSSQLSERVER2019`, etc.) resueltas en el momento de conectar consultando SQL
  Browser sobre UDP 1434 (habilitado vía el feature `sql-browser-tokio` de
  tiberius). El campo Instance del formulario, la forma `host\instance` al
  estilo SSMS en modo URI, y el parámetro de query `?instance=` en la URI fijan
  todos el mismo `instance_name` en la configuración de tiberius.
- Renombrado de columna mediante el schema diff: `EXEC sp_rename
  N'[schema].[table].[column]', N'new_name', N'COLUMN'`
  (`CodeGenerator::generate_rename_column`), clasificado como `Admin`. Cada
  parte del nombre del objeto se entrecomilla con corchetes y los literales se
  escapan.
- Cambios de constraints mediante el schema diff: agregar o eliminar una clave
  primaria, una constraint unique, una constraint check y una clave foránea
  (`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`,
  `generate_add_unique`, `generate_drop_unique`, `generate_add_check`,
  `generate_drop_check`, `generate_add_foreign_key`,
  `generate_drop_foreign_key`). Una clave foránea o constraint modificada se
  aplica como un drop seguido de un add. Eliminar una clave primaria usa el
  nombre del índice primario introspeccionado; sin él, el cambio se rechaza con
  un motivo. Una clave primaria nueva se crea sin nombre, por lo que SQL Server
  le asigna uno.
- Soporte de túnel SSH para conectar a través de bastion hosts (la búsqueda de
  instancia con nombre no está disponible a través de un túnel solo-TCP).
- Cambio de base de datos por pestaña vía `USE [database]`; el estado de sesión
  (opciones SET, tablas temporales, transacciones) persiste entre llamadas a
  `execute()` sobre la misma conexión.
- Lotes con múltiples result sets: cuando un lote produce varios result sets (p.
  ej. `SELECT 1; SELECT 2;` o un stored procedure con múltiples `SELECT`), el
  driver devuelve el **último** set no vacío como el `QueryResult` primario
  (preservando la UX histórica de "gana la última sentencia") y adjunta cada set
  anterior no vacío a `QueryResult.additional_results` en el orden del lote. Los
  lotes de pura preparación (`SET LOCK_TIMEOUT 5000`) siguen mostrándose como un
  único primario vacío. Los callers que quieran recorrer cada set usan
  `QueryResult::iter_result_sets()`.
- Ejecución acotada: un límite de filas solicitado (`QueryRequest::limit`) se
  aplica durante la recolección — el stream de tiberius se lee de forma perezosa
  y solo se retienen y convierten las filas solicitadas. Un presupuesto de filas
  restantes se comparte en toda la petición execute: cada result set del lote
  consume del mismo presupuesto en el orden real del stream (el límite es un
  total, no un tope por set), y cada set se drena hasta completarse, de modo que
  los efectos de una mutación terminan por completo, las sentencias posteriores
  siguen ejecutándose una vez agotado el presupuesto, los errores tardíos se
  propagan en vez de descartarse, y cada set reporta `rows_truncated` solo cuando
  realmente omitió una fila. El resultado primario sigue siendo el último set. Un
  límite de `0` no retiene ninguna fila pero igualmente ejecuta y drena todo; las
  peticiones sin límite conservan el comportamiento anterior sin tope.
- Rechaza, antes de cualquier ejecución y sin borrar una cancelación
  pendiente, las peticiones que no puede acotar de forma segura: un statement
  timeout solicitado y una petición con límite de filas dirigida a las instance
  metrics o inspectores del driver.
- Motor de transferencia de datos: carga masiva nativa multi-fila con `INSERT`
  (`BULK_INSERT`, con un tope de 1000 filas por sentencia según el límite de
  filas de `VALUES` de T-SQL, expuesto vía `DriverLimits::max_bulk_insert_rows`)
  y DDL `CREATE TABLE` nativo del driver a partir de las columnas de una tabla
  origen (`TRUNCATE_TABLE` también está soportado).
- Sondeo de privilegio de escritura: tras conectar, revisa
  `DATABASEPROPERTYEX(DB_NAME(), 'Updateability')` para detectar una base de
  datos de solo lectura (p. ej. una secundaria legible de Always On) y, si no
  lo es, si el login tiene `INSERT`/`UPDATE`/`DELETE` sobre alguna tabla base
  visible que no sea del sistema vía `HAS_PERMS_BY_NAME`, ajustando la política
  de mutación resuelta a solo lectura cuando el servidor rechazaría las
  escrituras de todos modos (sin efectos secundarios; una base de datos vacía
  es inconcluyente y deja la política sin cambios).
- Daemon headless, egress estricto (C1'): un perfil cuyos ajustes de conexión llevan `egress_tls = "true"` (el daemon lo pone en todo perfil de SQL Server que sirve en modo de egress estricto, el predeterminado; en modo relajado el perfil se conecta tal como está configurado) solo conecta con cifrado obligatorio y el certificado del servidor y su nombre de host verificados: `ssl_mode = required` sin `trust_server_certificate`, y se permite una CA raíz propia. Todo lo demás se rechaza con un mensaje que nombra el ajuste antes de marcar nada: `off`, `disabled`, `on` y cualquier otra grafía del modo, un perfil que aún confía en el certificado, una URL `sqlserver://`/`mssql://` cuyo `encrypt` no sea `required`/`strict` (un `encrypt` ausente es `on`) o que fije `trust=true`, y una cadena ADO.NET o JDBC, de la que el driver no puede leer `Encrypt` ni `TrustServerCertificate` en la configuración ya parseada. Un perfil con URI guarda `on` y la confianza en sus propios campos, así que la compuerta lee la propia URL. SQL Server no tiene la excepción del loopback del bastión.
- Daemon headless, streams provistos (C6): el driver declara `PROVIDED_STREAM` e implementa `DbDriver::connect_with_transport`. A través de un proxy o un túnel SSH el daemon le entrega un stream conectado y la sesión corre sobre él con tiberius configurado con el nombre real del host, de modo que el certificado se verifica contra la base de datos y el ClientHello lo lleva como nombre de servidor, sin ningún listener en un puerto local. Una reconexión y la conexión `KILL <spid>` que cancela una sentencia piden sus propios streams al mismo dialer. `ssh_host_key_pin` (`SHA256:<base64>`) fija la clave de host del bastión para un túnel que abre el propio driver.

### Instance Metrics

Expone un conjunto curado de métricas de servidor en vivo obtenidas de
`sys.dm_os_performance_counters`:

- `mssql.batch_requests_per_sec` — batch requests de T-SQL por segundo
- `mssql.compilations_per_sec` — compilaciones SQL por segundo
- `mssql.recompilations_per_sec` — recompilaciones SQL por segundo
- `mssql.user_connections` — conexiones de usuario abiertas actualmente
- `mssql.lock_waits_per_sec` — esperas de lock por segundo (instancia `_Total`)
- `mssql.page_reads_per_sec` — lecturas de página del buffer pool por segundo
- `mssql.page_writes_per_sec` — escrituras de página del buffer pool por segundo
- `mssql.buffer_cache_hit_ratio` — ratio de aciertos del buffer cache
  (porcentaje)
- `mssql.server_memory_kb` — memoria total del servidor en KB

Cada métrica se devuelve como una única fila `(timestamp_ms, value)` para
graficado en vivo.

Requiere el permiso de servidor `VIEW SERVER STATE`. Sin él, `list_metrics()`
devuelve una lista vacía y se registra una advertencia. El driver sondea este
permiso una vez al construir el catálogo.

### Instance Inspector

Expone snapshots tabulares del estado del servidor en ejecución:

- `mssql.active_sessions` — sesiones de usuario de `sys.dm_exec_sessions` unidas
  con `sys.dm_exec_requests` (session id, login name, host name, program name,
  status, tiempo de CPU, uso de memoria, command, request status, wait type,
  wait time, blocking session id)

Requiere el permiso `VIEW SERVER STATE`.

### Cancelación de queries

- La cancelación se implementa como `KILL <spid>` emitido desde una conexión
  side-channel nueva. tiberius actualmente no expone la primitiva TDS Attention
  que usa SSMS, así que la siguiente mejor opción es pedirle al servidor que
  termine la sesión que ejecuta la query.
- Al conectar, el driver captura `@@SPID` y cachea un clon de la `Config` de
  tiberius (con el login ya incorporado). El handle de cancelación abre una
  segunda conexión bajo demanda, ejecuta `KILL <spid>`, y marca la conexión
  primaria como envenenada.
- Tras la cancelación, `cleanup_after_cancel()` reconstruye el cliente tiberius
  primario, captura el nuevo SPID, y reemite el `USE [db]` anterior para que la
  siguiente query se ejecute en la misma base de datos. Desde la perspectiva de
  la UI, la conexión sigue conectada; solo cambia el id de sesión subyacente.
- Los errores lanzados en la sesión eliminada (códigos 596 / 233 / 6005) se
  traducen a `DbError::Cancelled` para que la UI muestre "query cancelled" en
  vez de un fallo a nivel de transporte.
- El propietario de la sesión puede hacer `KILL` de su propio SPID en SQL Server
  moderno sin el permiso `ALTER ANY CONNECTION`. En logins más antiguos o
  restringidos, el propio KILL puede fallar con un error de permisos; el driver
  lo muestra al usuario.

### Sesiones caídas

- El socket de cada sesión tiene TCP keepalive activado (primer sondeo tras
  60 segundos de inactividad), para que los gateways NAT, firewalls y
  balanceadores que cortan conexiones silenciosas mantengan la sesión abierta.
- Si aun así el servidor o la red cortan la sesión, la siguiente llamada
  falla con un error de I/O (broken pipe, connection reset o fin de archivo
  inesperado). El driver descarta el cliente muerto y marca la conexión para
  reconectar, igual que tras una cancelación.
- Las lecturas de metadatos (bases de datos, tablas, vistas, detalles de
  tablas y vistas, tipos, índices, foreign keys y rutinas del schema) abren
  una sesión nueva, restauran la base de datos activa y reintentan una vez,
  así que abrir una tabla tras un rato inactivo funciona sin reconectar a mano.
- Las ediciones de filas (insert, update, delete), la navegación, el conteo y
  las consultas de filas y dependencias abren la sesión nueva antes de
  ejecutarse, así que funcionan sin reconectar a mano una vez que una llamada
  anterior detectó la caída. Si nada la detectó todavía, la primera operación
  falla y no se repite; una escritura fallida nunca se repite. La recuperación está serializada, de modo
  que los llamadores concurrentes comparten una sola sesión nueva en lugar de
  reemplazarse entre sí. Un error del servidor que indica una sesión terminada
  (596, 233, 6005) se trata igual que un socket caído.
- Un batch de queries nunca se reintenta, porque el servidor puede haberlo
  ejecutado ya. Se muestra su error, y la siguiente query o ping abre una
  sesión nueva.

### Descubrimiento de schema

- Bases de datos (`sys.databases`, oculta las bases de datos de sistema).
- Tablas y vistas por base de datos (`sys.tables`, `sys.views`).
- Columnas por tabla + flag de primary key, índices, foreign keys.
- Constraints por tabla: constraints CHECK (con su definición) y constraints
  UNIQUE (vía `sys.indexes.is_unique_constraint`).
- Índices y foreign keys de todo el schema para el panel lateral de navegación
  de schema.
- Tipos definidos por el usuario (`sys.types where is_user_defined = 1`)
  clasificados como `Domain` (tipos alias) o `Composite` (table types).
- `view_details()` verifica que la vista existe en la base de datos solicitada.
- **Routines:** stored procedures (`P`), scalar functions (`FN`), inline
  table-valued functions (`IF`), multi-statement table-valued functions (`TF`),
  y CLR aggregates (`AF`) se listan por schema vía `sys.objects`. Las
  definiciones fuente se obtienen con `OBJECT_DEFINITION(object_id)`.

### CREATE TABLE fiel (schema diff)

- La introspección de columnas reporta **dimensiones de tipo exactas**:
  longitudes de `nvarchar`/`nchar` en caracteres (bytes UTF-16 divididos por
  dos, `-1` se renderiza como `MAX`), longitudes en bytes de
  `varchar`/`char`/`binary`/`varbinary`, precisión y escala de
  `decimal`/`numeric`, escala de `datetime2`/`datetimeoffset`/`time` y
  precisión de `float(n)`. La identidad deliberadamente **no** forma parte de
  `type_name`: viaja en los metadatos estructurados de creación.
- `table_creation_metadata()` reporta la semilla y el incremento de identidad
  como **texto exacto convertido por el servidor** (un valor de identidad
  `numeric(38,0)` puede exceder cualquier entero de 64 bits), las columnas de
  la primary key en su orden declarado, un reporte de completitud que nombra
  lo no observable, y blockers para las semánticas de creación que el
  generador no puede expresar.
- `generate_code_with_creation_metadata("create_table", …)` renderiza un
  `CREATE TABLE` fiel a partir de los metadatos del **lado de referencia**:
  identificadores entre corchetes escapados, texto exacto de identidad,
  nulabilidad y defaults por columna, y una primary key en su orden declarado.
  Se niega (`NotSupported` con nombre) cuando no hay metadatos —los snapshots
  viejos deben recapturarse como snapshots profundos— o cuando los metadatos
  están incompletos o tienen blockers. El seam legado
  `generate_code("create_table")` se niega por diseño: no puede llevar
  metadatos de referencia. Para la **regeneración de tablas enteras del
  schema diff**, el soporte depende enteramente del camino consciente de
  metadatos `generate_code_with_creation_metadata`, y ese es el camino que
  describe `DdlCapabilities::supports_create_table` para esta operación; el
  soporte de DDL estructurado existe como siempre fuera de esa
  regeneración, mientras que el seam legado
  `generate_code("create_table")` se niega siempre que falten los metadatos
  de referencia.
- Lo usa el documento de schema diff cuando una tabla existe en la referencia
  y se crea en el target; la conexión target genera, la conexión de referencia
  solo provee metadatos.

### CRUD con OUTPUT

- INSERT/UPDATE/DELETE sobre una fila usan la cláusula `OUTPUT INSERTED.*` /
  `OUTPUT DELETED.*` de SQL Server para que los datos de la fila post-mutación
  se devuelvan al caller (`CrudResult::success(row)`), de la misma forma que el
  driver de Postgres usa `RETURNING *`.
- `MutationCapabilities::supports_returning` es `true`.
- La identidad de fila debe ser una primary key compuesta (la única variante de
  `RecordIdentity` que tiene sentido para un driver relacional).

### Planificación de queries

- `explain()` ejecuta la query bajo `SET SHOWPLAN_XML ON` y devuelve el plan de
  query como XML. El driver siempre ejecuta `SET SHOWPLAN_XML OFF` después para
  que el estado de sesión no se filtre.
- `version_query()` devuelve `SELECT @@VERSION`.

### Dialecto

- Comillas de identificador con `[corchetes]` con escape de `]`.
- Literales de string Unicode `N'…'`; literales binarios `0x…` (en mayúsculas);
  `1`/`0` para valores booleanos (`BIT`).
- Paginación `OFFSET … ROWS FETCH NEXT … ROWS ONLY` (con un fallback
  `ORDER BY (SELECT NULL)` para que las queries con OFFSET sin ORDER BY no den
  error y no se ordene por ninguna columna).
- `SELECT TOP N` no se usa; OFFSET/FETCH es la forma canónica de paginación.
- `UPSERT` intencionalmente no se genera; `MERGE` en SQL Server tiene bugs
  conocidos y debería escribirse a mano.

### Reporte de errores

- Los errores de token `Server` de tiberius muestran su código numérico,
  severity state, y línea de origen a través de `FormattedError`.
- Los números de error comunes de MSSQL se mapean a variantes semánticas de
  `DbError` en vez del `QueryFailed` genérico:

  | Código(s)                                      | Variante de DbError   |
  | ---------------------------------------------- | --------------------- |
  | 4060, 18450, 18452, 18456, 18486, 18487, 18488 | `AuthFailed`          |
  | 229, 230, 262, 297, 916                        | `PermissionDenied`    |
  | 207, 208, 2812, 4902                           | `ObjectNotFound`      |
  | 245, 334, 515, 547, 2601, 2627, 8152           | `ConstraintViolation` |
  | 102, 156, 8180                                 | `SyntaxError`         |

- Los mensajes de violación de constraint se parsean para poblar `ErrorLocation`
  (schema, tabla, columna, nombre de constraint) para que la UI pueda resaltar
  el objeto en cuestión.

### Operaciones y límites

- Todas las operaciones declaran `transactional_ddl: true` y
  `supports_savepoints: true`.
- Niveles de aislamiento soportados: ReadUncommitted, ReadCommitted,
  RepeatableRead, Serializable, Snapshot. El valor por defecto es ReadCommitted.

## Comportamiento de DDL

- **DDL transaccional.** La mayoría del DDL en SQL Server es transaccional.
  Envolver `CREATE`, `ALTER`, o `DROP TABLE` dentro de `BEGIN TRAN … COMMIT` /
  `ROLLBACK` funciona. Excepciones: `CREATE DATABASE`, `DROP DATABASE`, `ALTER
  DATABASE`, `BACKUP`/`RESTORE`, y `CREATE FULLTEXT INDEX` no pueden ejecutarse
  dentro de una transacción explícita.
- **Locking de ALTER TABLE.** `ALTER TABLE … ADD COLUMN <nullable>` es rápido
  (solo metadata). Agregar una columna NOT NULL con un default escribe en cada
  página y toma un lock Sch-M. `ALTER TABLE … ALTER COLUMN` puede reescribir la
  tabla y bloquea lecturas y escrituras hasta que termina.
- **Operaciones de índice online** (Enterprise / Azure SQL): `CREATE INDEX …
  WITH (ONLINE = ON)` y `ALTER INDEX … REBUILD WITH (ONLINE = ON)` permiten DML
  concurrente. Sin `ONLINE = ON`, la construcción de índices toma un lock Sch-M
  y bloquea escrituras (Standard/Express solo soportan modo offline).
- **TRUNCATE TABLE.** Solo metadata, rápido, transaccional, requiere el permiso
  `ALTER` sobre la tabla. No puede usarse en tablas referenciadas por una
  foreign key (usa `DELETE` o elimina la FK primero).
- **DROP TABLE / DROP VIEW.** Transaccional. `IF EXISTS` está soportado desde
  2016+.
- **Constraints.** Agregar constraints `CHECK` / `UNIQUE` / `FOREIGN KEY` valida
  todas las filas existentes por defecto (toma un Sch-M brevemente). Usa `WITH
  NOCHECK` para agregar el constraint sin escanear, luego `WITH CHECK CHECK
  CONSTRAINT` más tarde para validar cuando quieras — el mismo patrón que `NOT
  VALID` + `VALIDATE CONSTRAINT` en Postgres.

## Limitaciones

- La comprobación de solo lectura (perfiles de solo lectura y `read_query` de MCP) es un clasificador léxico de T-SQL, no un analizador. Un lote cuenta como lectura solo si es una única sentencia `SELECT` o `WITH` sin otra palabra de sentencia, cláusula `INTO` ni función con efectos fuera de comentarios, cadenas y nombres entrecomillados. No ve qué hace un procedimiento o función al que se llama y rechaza algún texto inofensivo, como una columna con nombre de palabra de sentencia. El rol de la base de datos sigue siendo el límite.
- El certificado de CA del modo `required` se suma al almacén de confianza
  del sistema en lugar de reemplazarlo, así que un certificado que una CA
  pública emitió para el mismo hostname también se valida; tiberius no ofrece
  forma de confiar solo en la CA indicada. El archivo debe usar la extensión
  `.pem`, `.crt` o `.der`, y un archivo PEM puede contener varios
  certificados (tiberius con rustls). Las URL `sqlserver://` no tienen
  parámetro de certificado de CA; las cadenas de conexión ADO y JDBC aceptan
  en su lugar la clave `TrustServerCertificateCA=<ruta>` de tiberius, y
  combinarla con `TrustServerCertificate=true` falla con un error.
- La conexión se abandona si el handshake de login (prelogin, TLS y login)
  no termina en 15 segundos, el valor por defecto de tiberius. Las consultas
  no tienen límite de tiempo.
- A través de un túnel SSH el driver se conecta a `127.0.0.1`, por lo que ese
  es el nombre de servidor que se verifica en el modo `required`: un
  certificado de CA privada emitido para el hostname real falla la
  verificación del hostname.
- La generación fiel de `CREATE TABLE` (schema diff) se niega, en vez de
  aplanar, las tablas cuya semántica de creación no puede reproducir: columnas
  calculadas, tipos de columna definidos por el usuario/CLR (y alias), columnas
  sparse, `FILESTREAM`, `ROWGUIDCOL`, tablas memory-optimized, tablas
  temporales system-versioned, primary keys nonclustered, compresión
  row/page y tablas en un filegroup que no es el default. Los índices (distintos
  de la primary key), las foreign keys y los constraints CHECK/UNIQUE no viajan
  con `CREATE TABLE`; aplícalos por separado.
- La constraint de primary key generada recibe nombre del servidor: el nombre
  original no se captura, así que el `PK_…` difiere del origen.
- El schema diff detecta la creación de tablas enteras desde la lista shallow
  de tablas. Los metadatos de creación de referencia se **recolectan para toda
  tabla viva de referencia** (y se leen de cada fila de snapshot que los
  lleve), pero solo se **consumen** para altas de tablas enteras
  (`TableAdded`), donde se genera una tabla nueva en el target. Un cambio de
  identidad o de primary key sobre una tabla ya existente no se recolecta ni
  aplica como diff y debe gestionarse a mano.
- Los snapshots profundos capturados antes del soporte de metadatos de creación
  (DBF-161 PR1) no llevan metadatos; usarlos como referencia del diff niega la
  creación y el snapshot debe recapturarse. Si se conoce la base de datos de
  la sesión, la UI captura un snapshot profundo al conectar solo cuando todas
  las tablas tienen columnas o campos de muestra cargados; incluye metadatos
  de creación donde estén disponibles. Los errores de captura dejan la
  conexión abierta sin guardar un snapshot profundo parcial. Reconecta para
  obtener uno nuevo y válido. Una **conexión viva** aún puede proporcionar
  metadatos mediante el mecanismo genérico `table_creation_metadata` sin
  snapshot guardado. Los metadatos ausentes, incompletos o bloqueados siguen
  impidiendo generar `CREATE TABLE`.
- Las tablas con cualquier columna de tipo carácter (`char`, `varchar`,
  `nchar`, `nvarchar`, `text`, `ntext`) siempre se niegan:
  `sys.columns.collation_name` no es nulo para toda columna de carácter
  —incluso cuando la collation solo se heredó del default de la base de datos
  fuente— y la collation default de la base de datos target se desconoce al
  momento de generar, así que una columna recreada podría ordenar y comparar
  en silencio de forma distinta. Solo las tablas cuyas columnas tienen todas
  tipos sin collation (enteros, decimales, fechas, binarios, `xml` sin tipo,
  …) pueden generarse fielmente.
- Las columnas `xml` tipadas —`xml` ligado a una XML schema collection— se
  niegan: generar una columna `xml` simple descartaría silenciosamente el
  binding a la collection. Las columnas `xml` sin tipo se generan fielmente.

- Las funcionalidades de Instance Metrics e Instance Inspector requieren el
  permiso de servidor `VIEW SERVER STATE`. Sin él, tanto `list_metrics()` como
  `list_inspectors()` devuelven listas vacías en vez de un error.

- Instance Metrics devuelve un único dato por llamada (valor actual de
  `sys.dm_os_performance_counters`), no una serie temporal histórica. Los
  contadores de tasa (p. ej. `mssql.batch_requests_per_sec`) representan el
  promedio en ejecución que reporta la DMV del lado del servidor, no un delta
  calculado por el driver.

- SQL Server mínimo soportado: 2016 (13.0). El driver usa la sintaxis `DROP
  INDEX IF EXISTS … ON …`, que los servidores más antiguos rechazan con un error
  de sintaxis (102). Azure SQL Database y Managed Instance funcionan bien.
- CRUD sobre tablas (o vistas actualizables) con triggers `INSTEAD OF` no está
  soportado. El driver devuelve la fila post-mutación vía `OUTPUT INSERTED.*` /
  `OUTPUT DELETED.*` sin una cláusula `INTO`, que SQL Server rechaza con el
  error 334 ("the target table cannot have any enabled triggers if the statement
  contains an OUTPUT clause without INTO"). El error se muestra como
  `ConstraintViolation`.
- Driver solo SQL; no expone APIs de documentos ni de key-value.
- La cancelación elimina la sesión subyacente y reconecta de forma transparente;
  no es la cancelación quirúrgica vía TDS Attention que usa SSMS (tiberius
  actualmente no expone esa primitiva). En la práctica, la única diferencia
  visible para el usuario es que todo el estado local de sesión (opciones `SET`,
  tablas temporales, transacciones abiertas) se reinicia con la cancelación. La
  base de datos activa se restaura automáticamente.
- La latencia de cancelación depende del scheduler de SQL Server: típicamente
  unos pocos milisegundos para queries limitadas por CPU, inmediata para las que
  esperan un lock. Los rollbacks largos (p. ej. cancelar un `DELETE` grande a
  mitad de transacción) pueden mantener el SPID *del lado del servidor* en
  estado KILLED/ROLLBACK durante un rato después de que el driver ya pasó a una
  sesión nueva.
- No se usa parameter binding — las sentencias se despachan vía `simple_query`.
  Los helpers CRUD componen valores dentro del texto SQL a través del
  `SqlQueryBuilder` compartido y los formatters de literales del dialecto. Los
  payloads binarios o Unicode grandes se insertan como literales `0x…` o `N'…'`.
- La ejecución acotada es un tope de retención, no un límite del lado del
  servidor: la sentencia igualmente se ejecuta hasta completarse, todas las filas
  pasadas el tope se reciben y descartan, y no se aplica ningún presupuesto de
  trabajo del servidor, de tiempo ni de bytes. El tope aplica a las filas
  retenidas, no a los bytes totales transferidos, y una fila individual enorme se
  retiene completa. Una mutación bajo un límite de filas completa todos sus
  efectos.
- El tope de filas aplica a la ejecución SQL ordinaria, no a todo contexto de
  execute: una petición acotada dirigida a las instance metrics o inspectores del
  driver se rechaza antes del lock de conexión o de cualquier dispatch — esas
  queries internas de catálogo no tienen dónde aplicar un tope — mientras que las
  peticiones sin límite contra ellas siguen funcionando.
- Un statement timeout solicitado (`QueryRequest::statement_timeout`) no está
  soportado y se rechaza antes de la ejecución: el driver no implementa ningún
  mecanismo de deadline propio — ni watchdog, ni deadline basada en `KILL`, ni
  `SET` a nivel de sesión. Las queries ordinarias sin límite siguen siendo
  cancelables por la vía existente de `KILL`.
- El comportamiento de ejecución acotada y de rechazo se probó en vivo solo
  contra la imagen `mcr.microsoft.com/mssql/server:2022-latest` (SQL Server
  2022); no se probó contra Azure SQL Database ni Managed Instance.
- Streaming: los result sets se materializan en `Vec<Row>`. El trait
  `Connection::execute` devuelve un `QueryResult` totalmente resuelto, así que
  el streaming al estilo cursor requeriría un cambio de API a nivel de
  workspace, no solo del driver.
- Los lotes multi-sentencia muestran cada result set no vacío vía
  `QueryResult.additional_results`, pero la UI actualmente solo renderiza el set
  primario (el último). Hasta que el sistema de pestañas de resultados lea
  `additional_results`, los sets anteriores son capturados por el driver pero
  invisibles en el editor.
- Los mensajes `PRINT` e informativos emitidos durante un lote se descartan.
  Mostrarlos requeriría manejar el `TokenStream` de bajo nivel de tiberius en
  vez de `QueryStream::into_results()`.
- `UPSERT` intencionalmente no se genera. Usa `MERGE` manualmente cuando lo
  necesites.
- Las instancias con nombre se respetan al conectar directamente (tiberius
  consulta el servicio SQL Browser sobre UDP 1434) pero no al pasar por un túnel
  SSH, ya que libssh2 solo hace forward de TCP. El workaround estándar es
  asignar un puerto TCP estático a la instancia y conectar directamente a ese
  puerto.
- La introspección de schema usa las vistas de catálogo `sys.*`; los usuarios
  sin el permiso `VIEW DEFINITION` por defecto verán metadata parcial. Aplican
  las reglas de visibilidad de metadata de SQL Server.
- Las rutinas CLR (funciones escalares CLR, funciones table-valued CLR, stored
  procedures CLR) y cualquier rutina creada con `ENCRYPTION` devuelven `NULL`
  desde `OBJECT_DEFINITION`, en cuyo caso el driver muestra un mensaje de
  fallback corto en vez de un error.
- `parameter_types` no se pobla para rutinas; `sys.parameters` no se consulta en
  esta implementación.
- SQL Server no tiene un tipo `Window` en la taxonomía de `sys.objects.type`;
  este driver nunca emite `RoutineKind::Window`.
- Sin toggle de integridad referencial para el flujo de migración del motor de
  transferencia de datos (`DriverCapabilities::DISABLE_FK_CHECKS` no está
  fijado; `Connection::set_referential_integrity` devuelve `NotSupported`). SQL
  Server deshabilita la comprobación de FK por tabla vía `ALTER TABLE ...
  NOCHECK CONSTRAINT`, lo cual no encaja con el toggle global único del motor;
  una variante por tabla es una posible mejora futura.
- Sin modo de solo lectura aplicado por la base de datos: las peticiones que lo requieren se rechazan, así que `execute_script` en MCP gobierna como escrituras los scripts clasificados `Read` o `Metadata`, y el auto-refresh del editor no está disponible en conexiones de SQL Server.
- Los planes de query analizados (valores reales y tiempos) aún no están soportados; solo está disponible el plan estimado de `SHOWPLAN_XML`.
- Por un stream provisto se rechazan una instancia con nombre (que se encuentra con el servicio SQL Browser por UDP) y una cadena de conexión ADO.NET o JDBC: indica el puerto TCP de la instancia, una URL `sqlserver://`/`mssql://`, o los campos de host y puerto. La ruta del stream se cubre con tests unitarios con un servidor TDS falso (pre-login y handshake TLS) y con un test live `#[ignore]` contra SQL Server con un certificado TLS (`tests/provided_stream_live.rs`).
