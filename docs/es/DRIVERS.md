# Drivers de DBFlux

Este documento es una visión comparativa de los drivers de base de datos que se
distribuyen con DBFlux. Para el detalle de cada driver, sigue el enlace al
`README.md` del crate correspondiente. Para la arquitectura interna de los
drivers (traits, registro, la interfaz `DbDriver`/`Connection`), consulta la
sección **Driver System** de [`ARCHITECTURE.md`](../ARCHITECTURE.md). Los
contribuidores que vayan a implementar un driver deben empezar por la [Guía de
autoría de drivers](DRIVER_AUTHORING.md).

## Cómo se abstraen los drivers

Cada driver expone un valor `DriverMetadata` (definido en
`crates/dbflux_core/src/driver/capabilities.rs`). La UI es agnóstica al driver y
se adapta únicamente a partir de estos metadatos. Los campos relevantes son:

- **`DatabaseCategory`** — selecciona el modelo de vista y la terminología.
  Valores: `Relational`, `Document`, `KeyValue`, `TimeSeries`, `LogStream`,
  `ObjectStorage`, `SecretStore`. Una categoría entra junto con un driver que la declara.
- **`QueryLanguage`** — determina el modo del editor, el texto de placeholder y
  el parseo de queries. Incluye `Sql`, `MongoQuery`, `RedisCommands`, `Cypher`,
  `InfluxQuery`, `Flux`, `Cql`, `CloudWatchLogsInsightsQl`, `OpenSearchPpl`,
  `OpenSearchSql`, los lenguajes de script `Lua` / `Python` / `Bash`, y
  `Custom(String)`.
- **`DriverCapabilities`** — un conjunto de bitflags `u64` que declara las
  funcionalidades soportadas (transactions, pagination, schemas, operaciones
  key-value, etc.). Las bases de conveniencia `RELATIONAL_BASE`, `DOCUMENT_BASE`
  y `KEYVALUE_BASE` agrupan los flags comunes de cada categoría.

Los flags de capacidad listados abajo son exactamente los que cada driver fija
en su `DriverMetadata` en código; nada se infiere.

## Comparación

| Driver          | Categoría      | Lenguaje de query          | Capacidades clave                                                                                                                                                                                                  | Notas / limitaciones                                                                                                                                                               |
| --------------- | -------------- | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| PostgreSQL      | Relacional     | SQL                        | Base relacional + schemas, túnel SSH, SSL, auth, foreign keys, constraints check/unique, tipos personalizados, `RETURNING`, DDL transaccional, routines, multi-statement                                           | Driver SQL completo; el visor de routines es de solo lectura; DDL transaccional salvo `CREATE INDEX CONCURRENTLY`.                                                                 |
| Supabase | Relacional | SQL | Las mismas capacidades que PostgreSQL; el formulario no ofrece RDS IAM ni túnel SSH | Registrada como una metadata `supabase` separada que comparte la implementación de PostgreSQL; `sslmode=verify-full` por defecto; solo conexión directa y session pooler de Supavisor; el modo transacción (puerto 6543) se rechaza antes de cualquier conexión. |
| Amazon Redshift | Relacional     | SQL                        | Múltiples bases de datos, schemas, views, túnel SSH, SSL/certificados de cliente, auth, cancelación de queries, prepared statements, paginación, ordenamiento, filtrado, export CSV/JSON                           | Solo lectura sobre el protocolo wire de PostgreSQL; single-statement; expone hints de almacenamiento de Redshift; sin writes/DDL, IAM/SSO ni índices.                              |
| MySQL           | Relacional     | SQL                        | Base relacional + túnel SSH, SSL, auth, foreign keys, constraints check/unique, routines, multi-statement                                                                                                          | El DDL no es transaccional; los scripts multi-statement se dividen por texto y se ejecutan en secuencia; el listado de routines cubre solo FUNCTION/PROCEDURE.                     |
| MariaDB         | Relacional     | SQL                        | Mismo crate y capacidades que MySQL                                                                                                                                                                                | Registrado como metadatos `mariadb` separados que comparten la implementación de MySQL.                                                                                            |
| SQLite          | Relacional     | SQL                        | Views, índices, foreign keys, constraints check/unique, prepared statements, insert/update/delete, paginación, ordenamiento, filtrado, export CSV/JSON, cancelación de queries, DDL transaccional, multi-statement | Driver de archivo embebido: sin red, túnel SSH ni TLS; sin namespace multi-schema.                                                                                                 |
| SQL Server      | Relacional     | SQL                        | Base relacional + schemas, túnel SSH, SSL, auth, foreign keys, constraints check/unique, DDL transaccional, routines, multi-statement                                                                              | Construido sobre `tiberius`; la búsqueda por instancia nombrada no está disponible a través de túnel SSH; los batches multi-result-set devuelven el último set como primario.      |
| MongoDB         | Documental     | MongoQuery                 | Base document + aggregation, túnel SSH, índices                                                                                                                                                                    | Solo sintaxis estilo shell de MongoDB (sin SQL); sin cancelación de queries; el parser está limitado a los patrones de comando soportados.                                         |
| Redis           | Key-Value      | RedisCommands              | Base key-value + múltiples bases de datos, TTL, tipos de key, tamaño de valor, rename, bulk get, stream range/add/delete, auth, túnel SSH, SSL                                                                     | Solo sintaxis de comandos de Redis (sin SQL); sin cancelación de queries; el túnel SSH no está disponible en modo URI.                                                             |
| DynamoDB        | Documental     | Custom("DynamoDB")         | Auth, paginación, filtrado, insert/update/delete, documentos anidados, arrays                                                                                                                                      | Gestionado por AWS; envelope de comandos nativo (`scan`/`query`/`put`/`update`/`delete`); sin PartiQL/transactions; sin cancelación de queries; `update many+upsert` no soportado. |
| CloudWatch Logs | Log Stream     | Sql (default de metadatos) | Auth                                                                                                                                                                                                               | Gestionado por AWS; ejecuta Logs Insights QL, OpenSearch PPL y OpenSearch SQL vía contexto de fuente gestionado por el editor; aún sin cancelación de queries.                     |
| InfluxDB        | Time Series    | InfluxQuery                | Auth, múltiples bases de datos, paginación, export CSV/JSON                                                                                                                                                        | v1 y v2 en un solo crate; InfluxQL en ambas, Flux solo en v2; solo lectura (sin INSERT/UPDATE/DELETE); sin transactions.                                                           |
| ClickHouse      | Relacional     | SQL                        | Múltiples bases de datos, views, auth, paginación, ordenamiento, filtrado, agrupación, joins, CTEs, windows, export CSV/JSON                                                                                       | HTTP(S), incluyendo ClickHouse Cloud; integración orientada a lectura sin mutaciones estructuradas, DDL, transactions, túnel SSH ni parámetros de query.                           |
| Trino           | Relacional     | SQL                        | Múltiples bases de datos (catalogs), schemas, views, auth (contraseña sobre HTTPS), paginación, ordenamiento, filtrado, agrupación, joins, CTEs, windows, export CSV/JSON, cancelación de queries, límite de filas | Protocolo REST de cliente hacia un coordinator; las escrituras dependen del conector de cada catalog, así que no se ofrecen mutaciones estructuradas, DDL ni transactions; sin túnel SSH, parámetros de query, Kerberos/OAuth/JWT ni protocolo de spooling. |
| Presto          | Relacional     | SQL                        | Múltiples bases de datos (catalogs), schemas, views, auth (contraseña sobre HTTPS), paginación, ordenamiento, filtrado, agrupación, joins, CTEs, windows, export CSV/JSON, cancelación de queries, límite de filas | Protocolo REST de cliente hacia un coordinator; verificado con Presto 0.300; las escrituras dependen del conector de cada catalog, así que no se ofrecen mutaciones estructuradas, DDL ni transactions; sin túnel SSH, parámetros de query, Kerberos/OAuth/JWT ni dashboards de instancia. |
| TursoDB         | Relacional     | SQL                        | Auth token, views, índices, foreign keys, constraints check/unique, prepared statements, insert/update/delete, paginación, ordenamiento, filtrado, export CSV/JSON, transactions, DDL transaccional, multi-statement | Turso / libSQL remoto sobre HTTP (`libsql://`, o `http://` para un `sqld` local); las transactions interactivas corren en streams del servidor por documento; sin cancelación de queries, túnel SSH, réplicas ni cambio de base de datos. |
| DuckDB          | Relacional     | SQL                        | Varias bases de datos, schemas, views, índices, foreign keys, constraints check/unique, prepared statements, insert/update/delete con RETURNING, paginación, ordenamiento, filtrado, export CSV/JSON, transactions, DDL transaccional, cancelación de queries, límite de filas, enforcement de solo lectura, multi-statement | Archivo embebido o base en memoria; adjunta un catálogo DuckLake al conectar; solo un proceso puede abrir un archivo para escritura; sin timeouts de statement. |
| Amazon S3       | Object Storage | Custom("S3")               | Auth (profile/SSO o credenciales estáticas, endpoint personalizado), navegación de buckets, navegación paginada de objetos, preview, CRUD completo, URLs presignadas                                               | Compatible con S3 (Cloudflare R2, MinIO); sin panel de multipart upload/transfers, sin visor de PDF embebido, sin gestión de lifecycle/ACL ni S3 Select.                           |
| AWS Secrets | Secret Store | Custom("AWS Secrets") | Auth (profile/SSO o credenciales estáticas, endpoint personalizado), Secrets Manager y Parameter Store en una conexión, listado paginado con búsqueda por nombre, jerarquía de paths de parámetros, detalles, lectura explícita del valor | Los valores se pueden editar y guardar como versiones nuevas, el historial de versiones se puede explorar, y desde la UI se pueden crear, revertir, borrar, restaurar, rotar, etiquetar y describir secretos, cada operación por la ruta de escritura gobernada; una región por conexión; LocalStack no respeta el tamaño de página de Parameter Store. |

## Resumen por driver

### PostgreSQL

Driver SQL completo con descubrimiento de schema, routines almacenadas (visor de
solo lectura), SSL, túnel SSH, cancelación de queries vía cancel tokens, DDL
transaccional y generación de código específica de PostgreSQL. Los scripts
multi-statement se ejecutan como batch vía el simple query protocol. Ver
[`crates/dbflux_driver_postgres/README.md`](../crates/dbflux_driver_postgres/README.md).

### Supabase

La implementación de PostgreSQL con su propio registro `supabase`, para un
proyecto de Supabase: la conexión directa y el session pooler de Supavisor, con
`sslmode=verify-full` por defecto. El modo transacción de Supavisor (puerto 6543)
se rechaza antes de cualquier intento de conexión. Véase las notas de Supabase en
[`crates/dbflux_driver_postgres/README.md`](../crates/dbflux_driver_postgres/README.md).

### Amazon Redshift

Driver SQL relacional de solo lectura que usa el protocolo wire de PostgreSQL.
Soporta introspección de schema, table, view y column; túnel SSH; TLS y
certificados de cliente; cancelación de queries; y hints de
distribución/sort-key de almacenamiento de Redshift. No soporta writes ni DDL,
autenticación IAM/SSO, queries multi-statement ni índices. Ver
[`crates/dbflux_driver_redshift/README.md`](../crates/dbflux_driver_redshift/README.md).

### MySQL / MariaDB

Un solo crate implementa MySQL y MariaDB. Soporta ejecución SQL, descubrimiento
de schema, cancelación de queries vía `KILL QUERY`, generación de código y
descubrimiento de routines para functions y procedures. El DDL no es
transaccional y la división multi-statement se hace por texto. Ver
[`crates/dbflux_driver_mysql/README.md`](../crates/dbflux_driver_mysql/README.md).

### SQLite

Driver embebido basado en archivo con descubrimiento de schema, cancelación de
queries vía interrupt handles, DDL transaccional y generación de código. Sin
transporte de red, túnel SSH ni TLS, y sin namespace multi-schema. Ver
[`crates/dbflux_driver_sqlite/README.md`](../crates/dbflux_driver_sqlite/README.md).

### SQL Server

Construido sobre el cliente TDS `tiberius`. Soporta SQL Server / Azure SQL,
modos TLS, instancias nombradas (resueltas vía SQL Browser), túnel SSH, cambio
de base de datos por pestaña y batches multi-result-set. Ver
[`crates/dbflux_driver_mssql/README.md`](../crates/dbflux_driver_mssql/README.md).

### MongoDB

Driver document con navegación de collections, CRUD de documentos, parseo de
queries estilo shell de MongoDB, aggregation y metadatos de schema orientados a
documentos. SQL no está soportado y la cancelación de queries no está
disponible. Ver
[`crates/dbflux_driver_mongodb/README.md`](../crates/dbflux_driver_mongodb/README.md).

### Redis

Driver key-value que cubre strings, hashes, lists, sets, sorted sets y streams,
además de key scanning, operaciones TTL, rename, bulk get y múltiples bases de
datos lógicas. SQL no está soportado y el túnel SSH no está disponible en modo
URI. Ver
[`crates/dbflux_driver_redis/README.md`](../crates/dbflux_driver_redis/README.md).

### DynamoDB

Driver NoSQL de AWS construido sobre `aws-sdk-dynamodb` con configuración de
region/profile/endpoint. El descubrimiento de tables mapea metadatos de PK/SK y
GSI/LSI; la ejecución usa un envelope de comandos nativo (`scan`, `query`,
`put`, `update`, `delete`). PartiQL y las transactions de DynamoDB no se
exponen. Ver
[`crates/dbflux_driver_dynamodb/README.md`](../crates/dbflux_driver_dynamodb/README.md).

### CloudWatch Logs

Driver de AWS CloudWatch Logs que ejecuta queries a través de `StartQuery` con
time range y contexto de fuente de log-group gestionados por el editor. Los
documentos de query pueden ejecutar Logs Insights QL, OpenSearch PPL y
OpenSearch SQL; el descubrimiento de schema enumera log groups y expone los log
streams como hijos de event-stream. Su `DriverMetadata.query_language` se fija
en `Sql` como modo de editor por defecto, mientras que el modo real se elige por
documento de query. Ver
[`crates/dbflux_driver_cloudwatch/README.md`](../crates/dbflux_driver_cloudwatch/README.md).

### InfluxDB

Driver time-series que soporta InfluxDB v1 y v2 en un solo crate. InfluxQL se
ejecuta en ambas versiones; Flux solo en v2. La API de queries es de solo
lectura (sin INSERT/UPDATE/DELETE, sin transactions), con bucket/database por
defecto opcional y routing de bucket por query. Ver
[`crates/dbflux_driver_influxdb/README.md`](../crates/dbflux_driver_influxdb/README.md).

### ClickHouse

Driver SQL relacional para ClickHouse autoalojado y ClickHouse Cloud vía
HTTP(S). Descubre databases, tables, views, columns y metadatos de engine, y
soporta flujos SQL orientados a lectura con paginación y generación visual de
SELECT. Las mutaciones estructuradas, el DDL, las transactions, el túnel SSH y
los parámetros de query genéricos no están soportados en este alcance inicial.
Ver
[`crates/dbflux_driver_clickhouse/README.md`](../crates/dbflux_driver_clickhouse/README.md).

### Trino

Driver SQL relacional para un coordinator Trino sobre su protocolo REST de
cliente. Los catalogs aparecen como databases y los schemas agrupan sus tables
y views; los metadatos se leen del `information_schema` de cada catalog. Sigue
las páginas `nextUri`, cancela una query en ejecución, respeta el límite de
filas de la petición y mapea los tipos de Trino a kinds de columna para que el
ordenamiento, el filtrado y los charts funcionen. Las escrituras dependen del
conector de cada catalog, así que la grilla de datos no ofrece mutaciones
estructuradas y DBFlux no declara un contrato de DDL ni de transactions; las
sentencias escritas en el editor igualmente se ejecutan. Ver
[`crates/dbflux_driver_trino/README.md`](../../crates/dbflux_driver_trino/README.md).

### Presto

Driver SQL relacional para un coordinator Presto sobre el mismo protocolo REST
de cliente que Trino, construido sobre el cliente del driver Trino en lugar de
una copia suya. Los catalogs, schemas, la paginación, la cancelación, los
límites de filas y los kinds de columna se comportan como en Trino. Las
diferencias se resuelven dentro del driver: las cabeceras `X-Presto-`, `OFFSET`
habilitado por sentencia mediante la propiedad de sesión
`offset_clause_enabled`, los objetos inexistentes que Presto informa como
errores de sintaxis, y los valores array, map y row que llegan como texto JSON.
Verificado con Presto 0.300. Las escrituras dependen del conector de cada
catalog, así que la grilla de datos no ofrece mutaciones estructuradas y DBFlux
no declara un contrato de DDL ni de transactions. Ver
[`crates/dbflux_driver_presto/README.md`](../../crates/dbflux_driver_presto/README.md).

### TursoDB

Driver SQL relacional para Turso Cloud y `sqld` autoalojado vía HTTP, construido
sobre su propio cliente Hrana sobre HTTP. Habla el dialecto SQLite, descubre tables,
views, columns, índices, foreign keys y constraints mediante `sqlite_master` y
PRAGMAs, y soporta CRUD tipado, parámetros vinculados, scripts en batch y
transactions interactivas en streams del servidor por documento, con un
statement de control por ejecución del editor. No soporta cancelación de
queries, savepoints, túnel SSH, réplicas embebidas ni cambio de base de datos.
Ver
[`crates/dbflux_driver_turso/README.md`](../crates/dbflux_driver_turso/README.md).

### DuckDB

Driver SQL analítico embebido, construido sobre el motor DuckDB incluido en el
binario. Un perfil abre un archivo de base de datos, o una base en memoria si la
ruta queda vacía, y puede adjuntar un catálogo DuckLake (un archivo de metadatos
local o un catálogo PostgreSQL, SQLite o MySQL, con los datos en disco local o
en almacenamiento de objetos) que pasa a ser la base de datos por defecto. Cada
catálogo adjuntado es una base de datos en el sidebar, con sus schemas, tables y
views cargados bajo demanda. Soporta parámetros vinculados, scripts
multi-statement, límite de filas, cancelación, CRUD tipado con `RETURNING` y
enforcement de solo lectura mediante una transaction `READ ONLY` que además
rechaza lecturas de archivos y de red mediante table functions nombradas en el
statement; no se verifican las views y macros creadas antes ni las funciones
escalares que agregan las extensiones. No soporta timeouts de
statement. Ver
[`crates/dbflux_driver_duckdb/README.md`](../crates/dbflux_driver_duckdb/README.md).

### Amazon S3

Driver de almacenamiento de objetos para AWS S3 y endpoints compatibles con S3
(Cloudflare R2, MinIO), autenticando vía profile/SSO de AWS o credenciales
estáticas con override de endpoint y direccionamiento path-style. La raíz de la
conexión abre una tabla de buckets; la navegación de buckets pagina por nivel
(estilo consola de AWS) con un modo de árbol no paginado opcional. El preview de
objetos cubre imágenes de forma nativa, objetos de tipo texto en un buffer
editable inline con save-back, y metadatos más download/abrir-externamente para
PDF y otros objetos binarios; las clases de almacenamiento archivadas (GLACIER,
DEEP_ARCHIVE) omiten por completo el preview del cuerpo. Soporta upload, delete,
borrado recursivo de prefix/bucket con confirmación por escritura, creación de
folder/bucket, rename (copy-then-delete) y URLs presignadas. No soporta
multipart upload, un panel de transfers, un visor de PDF embebido, gestión de
lifecycle/ACL ni S3 Select. Ver
[`crates/dbflux_driver_s3/README.md`](../crates/dbflux_driver_s3/README.md).

### AWS Secrets

Driver de almacén de secretos para AWS Secrets Manager y Systems Manager
Parameter Store, que se autentica vía AWS profile/SSO o credenciales estáticas
con un override de endpoint opcional. Una conexión muestra los dos almacenes en
el sidebar. El listado se pagina del lado del servidor con búsqueda por nombre,
y los paths de Parameter Store se recorren de a un nivel. Ni el listado ni el
panel de detalles leen un valor: el valor se lee solo cuando el usuario lo pide, con
Obtener valor, con una versión del historial o con Editar valor (el botón de la barra inferior o `e`) sobre un valor que aún no está cargado, que lo obtiene primero; el menú contextual de la fila ofrece Obtener valor en ese caso, y Editar valor cuando el valor ya está cargado. Cada una de esas acciones es una lectura, y registra un evento de auditoría sin el valor cuando la auditoría está activa y la escritura de auditoría tiene éxito; la lectura en sí puede completarse sin registro. Confirmar Editar descripción en un parámetro de Parameter Store también vuelve a leer su valor dentro del driver, para escribirlo de nuevo: esa lectura no se muestra y no es una obtención de valor. Los secretos
JSON de clave/valor se muestran como tabla, el resto del texto como texto plano
y los secretos binarios en base64, y los secretos que pertenecen a otro
servicio se marcan como de solo lectura. La falta del permiso `kms:Decrypt` se
informa como error, nunca como un valor vacío. El selector de región lista las regiones que devuelve `ec2:DescribeRegions`; cuando las credenciales no pueden llamarlo (un usuario IAM sin ese permiso, LocalStack sin EC2) el documento muestra en silencio la región configurada de la conexión, sin selector, registra una advertencia por cada descubrimiento fallido, y Refresh vuelve a consultarlo. Un valor, incluido un secreto JSON de clave/valor, se puede editar con Editar valor (el botón del panel de detalles, el menú contextual de la fila o `e` sobre la fila seleccionada) y guardar como una versión nueva. Guardar pasa por la ruta de escritura gobernada: rechaza una conexión de solo lectura o que requiere aprobación y, mientras el registro de auditoría de DBFlux está activo, registra un evento de auditoría que nunca incluye el valor; con la auditoría desactivada, un guardado puede completarse sin registro de auditoría de DBFlux. Si registrar ese evento falla después de que la escritura se aplicó, la escritura se mantiene y el editor muestra una advertencia, no un error. Un valor almacenado como JSON se abre en Formateado, con sangría para editar, y se puede pasar a Sin formato. Guardar escribe el texto del modo que se está editando: Sin formato guarda el texto tal cual, incluidos los saltos de línea añadidos a un valor almacenado en una línea, mientras que Formateado devuelve a una sola línea un valor almacenado en una línea y escribe tal como se editó un valor almacenado en varias líneas. En ambos modos Guardar rechaza texto que ya no sea JSON válido. El editor muestra números de línea, marca las líneas que cambiaron y un pie con el tamaño, la versión, el número de líneas cambiadas y el cursor. Los valores binarios mantienen su vista de solo lectura. El panel de detalles, su barra inferior y el menú contextual de la fila ofrecen el resto de escrituras que admite el driver; todas excepto Restaurar (que solo cancela una eliminación programada y se ejecuta con un clic) y el Guardar del editor de valores (un botón, no un diálogo) preguntan antes en un diálogo, no se escribe nada hasta confirmarlo y todas pasan por la misma ruta de escritura gobernada (una conexión de solo lectura o que requiere aprobación la rechaza; mientras el registro de auditoría de DBFlux está activo se registra un evento de auditoría por intento, y con la auditoría desactivada, o cuando falla el registro del evento, el intento queda sin registro de auditoría de DBFlux, y una escritura que ya se aplicó se mantiene y se informa como tal; un fallo se informa una vez con su id de correlación): Revertir en cada versión anterior de un almacén con etiquetas de etapa (`b` lo abre para la más reciente), Eliminar (`x`) — programada con un período de recuperación de 7 a 30 días en Secrets Manager (el secreto no está disponible desde ese momento hasta que se restaura, y el período solo limita cuánto tiempo funciona Restaurar) y nunca sin recuperación, irreversible en Parameter Store y solo después de volver a escribir el nombre exacto — con Restaurar para un secreto cuya eliminación está programada, Rotar ahora (su diálogo dice que ejecuta la función de rotación y crea una nueva versión que pasa a ser la actual cuando termina la rotación) y Editar rotación, Editar etiquetas, Editar descripción (que en Parameter Store vuelve a escribir el valor como una versión nueva, y el diálogo lo dice) y Nuevo secreto o Nuevo parámetro en la barra de herramientas. Un secreto que gestiona otro servicio rechaza estas escrituras, y también lo hace uno cuya eliminación está programada, salvo Restaurar, que es el camino de vuelta. Un secreto se abre en su propia pestaña desde el botón de expandir del panel de detalles o desde la opción Abrir en una pestaña del menú de la fila, una pestaña por conexión, almacén, nombre, versión y región: muestra los mismos detalles, valor, historial, rotación y etiquetas y ofrece las mismas escrituras por la misma ruta gobernada, y su valor permanece oculto hasta una recuperación auditada. Una pestaña en una región distinta a la de la conexión, o de un secreto eliminado, no inicia lecturas ni escrituras y explica por qué; un guardado ya en curso no se cancela y aún puede llegar a la región anterior, lo que la pestaña informa. Editar valor en el panel de detalles o en el menú de la fila abre esa pestaña con el editor activo y recupera allí el valor antes (auditado) si no está cargado; el panel lateral ya no aloja el editor y se redimensiona arrastrando su borde izquierdo.
Ver
[`crates/dbflux_driver_aws_secrets/README.md`](../crates/dbflux_driver_aws_secrets/README.md).

## Drivers RPC externos

DBFlux puede cargar drivers que se ejecutan fuera de proceso y se comunican por
IPC local, implementados a través de `dbflux_driver_ipc` y alojados vía
`dbflux_driver_host`. Estos drivers se registran con el formato de ID sintético
`rpc:<socket_id>` y proveen su propio `DriverMetadata` (category, query
language, capabilities) por el wire, de modo que la UI los trata exactamente
igual que a los drivers integrados. Para el handshake de descubrimiento, el
ciclo de vida del servicio y los detalles del protocolo, ver
[`docs/DRIVER_RPC_PROTOCOL.md`](DRIVER_RPC_PROTOCOL.md).
