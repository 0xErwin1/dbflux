# PostgreSQL

Base de datos relacional open-source avanzada.

## De un vistazo

- **Categoría** — Relacional
- **Query language** — SQL
- **Puerto por defecto** — 5432
- **Esquema de URI** — `postgresql`

## Funcionalidades

- Límite de tiempo al conectar: la conexión (TCP, TLS e inicio de sesión) falla tras 30 s, o el `connect_timeout` de la URI (`0` quita el límite), multiplicado por el número de direcciones del host. Las direcciones comparten ese total, así que un servidor que acepta TCP y luego no responde puede agotarlo. La consulta de `search_path` posterior al inicio de sesión tiene su propio límite. No cubre la apertura de un túnel SSH ni la conexión de un stream proporcionado. En una conexión directa, el keepalive de TCP detecta después un servidor desaparecido en unos 2 minutos, salvo que la URI defina sus propios valores; no puede hacerlo a través de un túnel SSH ni de un stream proporcionado.
- Autenticación IAM de Amazon RDS con tokens generados por el SDK de AWS para cada conexión.
- Driver relacional de PostgreSQL con ejecución de queries SQL y descubrimiento
  de schema.
- Consola nativa (`NATIVE_CONSOLE`): las tablas acoplan una consola, y el menú
  de una base de datos en la barra lateral abre una en su propia pestaña, que
  ejecuta una línea de sentencia SQL a la vez mediante `Connection::execute`
  con la validación del editor, la confirmación de queries peligrosas, las
  filas de auditoría y el historial de consultas. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- Soporta schemas, tablas, vistas, índices, foreign keys, constraints CHECK,
  constraints UNIQUE, y tipos personalizados.
- Expone routines almacenadas (funciones, procedures, agregados, funciones
  window) en el árbol de schema con un visor de definición de solo lectura.
- Soporta autenticación, SSL, túnel SSH, y modos de conexión URI/manual. Como en libpq, `verify-ca` valida solo la cadena de certificados y `verify-full` además comprueba el nombre del host. A través de un túnel SSH, TLS verifica el nombre del host de la base de datos del perfil, no el listener de loopback al que el socket se conecta: la cadena de conexión lleva la división `hostaddr` de libpq (el mismo mecanismo que usa la ruta RDS IAM), así que `host` sigue aportando el nombre del servidor TLS y la identidad del certificado mientras TCP se conecta a `127.0.0.1:<puerto del túnel>`.
- Identidad Supabase (`supabase`, registrada junto a `postgres` cuando la característica `supabase` está activa, como lo está por defecto): la misma implementación con sus propios metadatos, formulario y clave de driver (`builtin:supabase`), para un proyecto de Supabase. El formulario usa por defecto el usuario y la base de datos `postgres` en el puerto `5432`, y conecta con `sslmode=verify-full`: se verifican la cadena de certificados y el host en lugar del `prefer` de libpq, que acepta un fallback en texto plano. Supabase firma sus certificados con su propia CA, así que descarga el certificado raíz desde Database Settings del proyecto y selecciónalo en el campo de certificado raíz, o indícalo con `sslrootcert` en una URI; sin él, la conexión falla. Una URI de conexión que no declara `sslmode` también conecta con `verify-full`; una declarada se respeta. Ambas vías admitidas mantienen una conexión de servidor por cada conexión de cliente, por lo que funcionan las prepared statements, la selección de schema mediante `search_path` y todas las demás funciones de sesión: la conexión directa (`db.<project-ref>.supabase.co:5432`) y el session pooler de Supavisor (`aws-<index>-<region>.pooler.supabase.com:5432`, usuario `postgres.<project-ref>`). El índice varía según el proyecto, así que copia el host desde el diálogo Connect del proyecto.
- TLS egress estricto (C1', un servidor headless en modo de egress estricto, el predeterminado; en modo relajado el perfil se conecta tal como está configurado): un perfil cuya configuración de conexión lleva `egress_tls = "true"` solo se conecta con `sslmode=verify-full`; cualquier otro modo se rechaza antes de cualquier intento de conexión con un error que nombra el modo y el host, tanto en la ruta del formulario como en la del túnel y la de URI. Los indicadores son booleanos: `true` o `false` con cualquier combinación de mayúsculas, y cualquier otro valor rechaza la conexión con un error que nombra la clave y el valor (un perfil editado a mano con otra grafía antes quedaba sin modo estricto en silencio; ahora también se rechaza en el escritorio). La puerta decide según lo que el cliente de PostgreSQL ejecutará realmente: una vez construida la cadena de conexión final, se analiza con el propio parser del cliente y la conexión se rechaza salvo que el cliente lea el modo TLS que la puerta concedió. Un `?` o un `@` en una contraseña, o una cadena de palabras clave en el campo URI, pueden hacer que una puerta que divide el texto por su cuenta lea `verify-full` mientras el cliente ejecuta `sslmode=disable`; por eso, con egress estricto el campo URI solo admite URIs `postgres://` y `postgresql://`, y una cadena de palabras clave de libpq en él se rechaza. La única excepción es el loopback del bastion: con `egress_tunnel_loopback = "true"` establecido, un perfil con túnel SSH cuyo destino de base de datos es el propio loopback del bastion (`127.0.0.1`, `::1` o `localhost`) respeta el sslmode configurado, porque no queda ningún salto de red sin cifrar después del canal SSH. `ssh_host_key_pin = "SHA256:<huella>"` fija opcionalmente la clave de host del bastion: el túnel SSH solo se conecta a un bastion que presente exactamente esa clave (un host desconocido con una huella coincidente se registra como decisión explícita; cualquier otra clave se rechaza), una huella mal formada rechaza la conexión nombrando la clave, y sin ella deciden las claves de host registradas, como en el escritorio. Las claves se re-exportan como `STRICT_EGRESS_TLS_SETTING`, `TUNNEL_LOOPBACK_EXCEPTION_SETTING` y `SSH_HOST_KEY_PIN_SETTING`; el formulario de conexión del escritorio nunca las establece, así que un perfil que no las lleva conserva el valor por defecto del escritorio.
- Transporte de stream provisto (`DriverCapabilities::PROVIDED_STREAM`, `DbDriver::connect_with_transport`): el daemon headless llega a la base de datos a través de un proxy o un túnel SSH sin ningún listener local. El driver pide al `StreamDialer` de la conexión un stream conectado al host y puerto reales y ejecuta el protocolo de PostgreSQL sobre él, TLS incluido, de modo que el certificado del servidor se verifica contra el nombre de host de la propia base de datos (`verify-full`) y el salto solo retransmite bytes; una solicitud de cancelación abre su propio stream por el mismo salto. Acepta los campos del formulario o una URI que nombre exactamente un host TCP, y el egress estricto se aplica igual que en una conexión directa. El daemon headless quita `egress_tunnel_loopback` de los perfiles de PostgreSQL, así que la excepción del loopback del bastion nunca se aplica allí.
- Archivos de certificado TLS: los campos de certificado raíz, certificado de cliente y clave de cliente del Connection Manager, o los parámetros URI de libpq `sslrootcert`, `sslcert` y `sslkey` (por ejemplo `postgresql://user@host/db?sslmode=verify-full&sslrootcert=/path/ca.pem`). Con `verify-ca` y `verify-full` el certificado raíz se agrega a las raíces de confianza; los demás modos no validan la cadena y lo ignoran. El certificado y la clave de cliente se presentan para TLS mutuo en todos los modos excepto `disable`. Los archivos son PEM; la clave de cliente debe ser PKCS#8. Un archivo inexistente, ilegible o inválido, o un certificado de cliente sin su clave (o al revés), hace fallar la conexión con un error que nombra el archivo, antes de cualquier intento de conexión. Con `sslmode=disable` los archivos se ignoran.
- Soporta cancelación de queries a través de los cancel tokens de PostgreSQL. Una cancelación apunta a la query que estaba en ejecución cuando se pidió; si llega al driver cuando esa query ya terminó, no se envía. PostgreSQL aplica la cancelación de forma asíncrona, así que una solicitud enviada justo cuando la sentencia termina todavía puede alcanzar la siguiente.
- Plan de query estructurado (`Connection::query_plan`): ejecuta `EXPLAIN
  (FORMAT JSON)` sobre exactamente un statement, sin `ANALYZE` salvo que se pida un plan analizado, así que el
  statement no se ejecuta, y mapea el árbol del plan (operación, relación,
  índice, costos y filas estimados, otros atributos) al modelo de plan
  independiente del driver. Un query con varios statements, o uno vacío, se
  rechaza antes de enviar nada.
- Planes analizados (`QueryPlanRequest::analyzed`, `supports_explain_analyze`):
  ejecuta `EXPLAIN (ANALYZE, FORMAT JSON)` y mapea `Actual Startup Time`,
  `Actual Total Time`, `Actual Rows`, `Actual Loops`, `Planning Time` y
  `Execution Time`; los detalles del motor como `Rows Removed by Filter` quedan
  en los detalles del nodo. Solo se acepta un statement que el clasificador
  compartido marca como `Read` o `Metadata`, un write se rechaza antes de enviar
  nada, y el statement se ejecuta en `BEGIN READ ONLY` y se revierte, así que el
  servidor también rechaza un write que el clasificador no detectó, como una
  función volátil que inserta, salvo en tablas `TEMPORARY`, que una transacción de solo lectura todavía permite (la transacción se revierte después).
- Incluye generación de SQL/código específica de PostgreSQL para CRUD, índices,
  reindex, foreign keys, y operaciones de tipos.
- El esquema elegido en la barra de contexto del editor resuelve los nombres sin calificar: antes de cada consulta que lo lleva se coloca primero en el `search_path` de la sesión, delante de la ruta original de la sesión, como `USE` en MySQL. Permanece en la sesión compartida, así que las solicitudes de la misma conexión que no eligen esquema se resuelven contra el último elegido, salvo que una elección hecha dentro de una transacción que se revierte se deshace con ella. La ruta original de la sesión se lee al abrir la conexión. Si el esquema no se puede elegir (por ejemplo dentro de una transacción abortada), un script de varias sentencias falla sin ejecutarse, mientras que una sola sentencia como `ROLLBACK` se ejecuta igual. Un `SET search_path` del propio script se aplica hasta la siguiente consulta con un esquema elegido.
- Los scripts multi-sentencia (varias sentencias separadas por `;`) se ejecutan
  como un lote vía el simple query protocol, devolviendo un result set por
  sentencia.
- Los avisos y advertencias del servidor que produce una consulta (por ejemplo `WARNING: there is no transaction in progress` de un `COMMIT` suelto, o `RAISE NOTICE`) se devuelven con su resultado; un lote los adjunta todos al resultado principal y una consulta fallida los descarta. Una consulta conserva sus primeros 100 avisos, seguidos de uno que cuenta el resto.
- Motor de transferencia de datos: carga masiva nativa multi-fila con `INSERT`
  (`BULK_INSERT`), DDL `CREATE TABLE` nativo del driver a partir de las columnas
  de una tabla origen, soporte de `TRUNCATE TABLE`, y un toggle de integridad
  referencial (`SET session_replication_role`) para migraciones seguras con FK.
- Muestra valores `vector`, `halfvec`, y `sparsevec` de `pgvector`, incluyendo
  arrays unidimensionales verificados, como resultados textuales.
- Encuentra las filas más cercanas a una fila seleccionada en una tabla con una
  columna `vector` de `pgvector`, por distancia L2, distancia coseno o producto
  interno. La consulta nombra la distancia `nearest_distance`
  (`dbflux_core::NEAREST_DISTANCE_COLUMN`); la grilla la muestra primero, bajo
  la fila seleccionada, y muestra el producto interno en sí en lugar del
  producto negativo de pgvector. Las columnas
  `halfvec` y `sparsevec` no ofrecen la búsqueda.
- Una tabla con una columna `json` o `jsonb` ofrece una vista Documento junto a
  la grilla: cada fila se abre como un documento con sus valores JSON
  expandidos. El árbol es de solo lectura; las ediciones pasan por la grilla.
- Una hypertable de TimescaleDB se lee como serie temporal: sus detalles llevan
  una pista de almacenamiento `Hypertable` que nombra la dimensión de tiempo, y
  la tabla se abre con un gráfico sobre esa columna junto a las filas. En un
  servidor sin TimescaleDB no cambia nada.
- Muestra valores `tsvector` y `tsquery` de búsqueda de texto completo,
  incluyendo arrays unidimensionales, en la forma de texto canónica de
  PostgreSQL.
- Muestra valores `numeric`, incluyendo arrays unidimensionales `numeric[]`,
  como el decimal exacto que guarda PostgreSQL.
- Muestra fechas y timestamps `infinity` y `-infinity`, y sus arrays
  unidimensionales, con el texto propio de PostgreSQL.
- Reporta su identidad de cliente al servidor como
  `application_name=dbflux/<version>`, salvo que la connection string ya defina
  `application_name`, en cuyo caso se conserva el valor del usuario.
- Verifica el privilegio de escritura al conectar: una réplica o una
  transacción en modo solo lectura resuelve a solo lectura sin importar los
  grants, y en caso contrario decide según los privilegios `INSERT`/`UPDATE`/
  `DELETE` del rol autenticado sobre las tablas base visibles; una base vacía
  o un fallo en la verificación es inconcluyente y deja intacta la política de
  mutación del perfil.
- Vistas de tabla (`TableViewFeatures`): la vista Columnas de una tabla muestra
  las estadísticas del planificador desde `pg_stats` (proporción de nulos,
  estimación de valores distintos, límites del histograma como rango, valores
  más comunes con su proporción) y el método de acceso de la tabla, la clave de
  partición de una tabla particionada, cuándo se actualizaron las estadísticas
  (último `ANALYZE` o autoanalyze, o "never"), las filas estimadas y
  `pg_table_size`. Leerlas no lee filas de la tabla. La vista Datos incorpora
  un selector de columnas que nombra en la query solo las columnas elegidas y
  mantiene la clave primaria en una tabla editable. Ver [Columnas y
  particiones](../TABLE_VIEWS.md).
- Renombrado de columna mediante el schema diff: `ALTER TABLE ... RENAME COLUMN
  ... TO ...` (`CodeGenerator::generate_rename_column`), clasificado como
  `Admin`.
- Cambios de constraints mediante el schema diff: agregar o eliminar una clave
  primaria, una constraint unique o una constraint check
  (`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`,
  `generate_add_unique`, `generate_drop_unique`, `generate_add_check`,
  `generate_drop_check`), junto con el alta y la baja de claves foráneas. Una
  clave foránea o constraint modificada se aplica como un drop seguido de un
  add. Eliminar una clave primaria usa el nombre del índice primario
  introspeccionado; sin él, el cambio se rechaza con un motivo. Las expresiones
  check se validan antes de llegar al statement, y el índice de respaldo de una
  constraint unique se reporta una sola vez, como la constraint.

### Instance Metrics

Expone un conjunto curado de métricas de servidor en vivo obtenidas de las
vistas de sistema de PostgreSQL:

- `pg.tps` — transacciones por segundo (de `pg_stat_database`)
- `pg.cache_hit_ratio` — ratio de aciertos del buffer cache (de
  `pg_statio_user_tables`)
- `pg.active_connections` — conexiones en estado `'active'`
- `pg.idle_connections` — conexiones en estado `'idle'`
- `pg.blocks_read` — bloques leídos desde disco (de `pg_statio_user_tables`)
- `pg.stat_statements.mean_exec_ms` — tiempo de ejecución medio por query
  (requiere la extensión `pg_stat_statements`)

Cada métrica se devuelve como una única fila `(timestamp_ms, value)` para
graficado en vivo.

### Instance Inspector

Expone snapshots tabulares del estado del servidor en ejecución:

- `pg.activity` — sesiones actuales de `pg_stat_activity` (texto de query,
  state, wait event, duración)
- `pg.locks` — locks activos de `pg_locks` unidos con `pg_class`

- Los límites de filas transmiten los resultados, retienen como máximo la cantidad solicitada en todo el pedido e informan por cada result set si omitió filas; una sentencia única que devuelve filas deja de leer al alcanzar el límite (ver Limitaciones), y cualquier otra solicitud se ejecuta por completo.
- Un lote multi-sentencia con límite de filas se ejecuta sentencia por sentencia por la misma ruta tipada de streaming, con un único presupuesto de filas compartido por todo el pedido. Las sentencias posteriores al agotamiento del presupuesto se siguen ejecutando, los result sets conservan el orden sin límite (el primero es el resultado principal) y el lote se detiene en el primer fallo.
- Un lote con límite de filas conserva los límites de transacción que tiene el mismo script cuando se ejecuta sin límite como una única simple query. Las sentencias fuera de una transacción del usuario se ejecutan dentro de una transacción que el driver abre y confirma, o revierte si hay un fallo, así que un fallo no deja ninguna de ellas aplicada. Un `BEGIN` en el script adopta las sentencias anteriores y un `COMMIT` o `ROLLBACK` la termina, como hace el bloque de transacción implícito de PostgreSQL. Dentro de una transacción de sesión abierta, las sentencias se suman a ella y un fallo la deja abortada.
- Los tiempos de espera solicitados se rechazan antes de ejecutar.
- Informa dónde rechazó el servidor un statement: un error de sintaxis o un nombre desconocido lleva la posición del token ofensor (`ErrorPosition::Original`, un índice de caracteres base 1 que el driver convierte en un desplazamiento en bytes dentro del SQL enviado, también dentro de un script y de un lote con límite de filas), y el editor marca ese token. Se ignora una posición dentro de una query generada por el servidor, como el cuerpo de PL/pgSQL (`ErrorPosition::Internal`). El editor marca el token solo mientras el texto enviado siga coincidiendo con el del editor: una edición antes de que vuelva el error, o un cambio del texto antes de enviarlo, no deja marca.

## Limitaciones

- El modo transacción de Supabase no es compatible. Un perfil `supabase` en el puerto `6543` (el puerto del transaction pooler, donde las sentencias se ejecutan en cualquier conexión de servidor libre y las prepared statements y el estado de sesión dejan de funcionar) se rechaza antes de cualquier intento de conexión, en el formulario y en todas las rutas de conexión (formulario, URI y stream proporcionado), con un error que nombra las alternativas directa y de sesión. Los perfiles `postgres` genéricos conservan el puerto `6543` como cualquier otro. El campo de URI también acepta una cadena de palabras clave de libpq (`host=... dbname=...`), pero esa sintaxis no puede solicitar `verify-full`: una cadena que no declara `sslmode` se rechaza antes de cualquier intento de conexión, en lugar de conectarse sin verificar, y un modo declarado se conserva. También se rechaza una URI cuyo puerto o modo TLS no se pueda leer de forma fiable, por ejemplo por un `?` sin codificar en la contraseña. El formulario de Supabase no ofrece ni RDS IAM ni túnel SSH, y un perfil que solicita RDS IAM (`dbfluxAuth=rds-iam`) se rechaza. El servidor headless y `dbflux-driver-host` sirven la identidad con las reglas de egress de PostgreSQL, y el daemon rechaza un perfil en modo transacción en cualquiera de los dos modos de egress.
- Una conexión importada que pide RDS IAM (la casilla, o `dbfluxAuth=rds-iam` en su URI) solo lo conserva si lo permites en la vista previa de la importación. Sin ese permiso, una URI con esa opción se descarta entera.
- El TLS egress estricto sigue aplicándose a un perfil redirigido por proxy, pero la identidad
 del nombre del host se pierde: `redirect_to_tunnel` (dbflux_core) sobrescribe el host y el puerto
 del perfil con el destino de la redirección mientras conserva la configuración de conexión del
 perfil, así que la puerta estricta sigue ejecutándose y rechaza un sslmode débil — pero
 `verify-full` entonces verifica `127.0.0.1`, la dirección que la redirección marcó, en lugar del
 nombre del host original de la base de datos del perfil, así que el certificado del servidor
 tendría que cubrir esa dirección. El TLS egress estricto se aplica igual en conexiones directas,
 por túnel SSH y redirigidas; solo la verificación de identidad del nombre del host original se
 pierde en una redirección. Los perfiles RDS IAM son la excepción: su redirección registra solo
 el puerto del túnel en runtime (el driver genera su propia contraseña, así que
 `redirect_to_tunnel` no toca el host del perfil), y la conexión IAM verifica el nombre del host
 de la base de datos del perfil — el loopback es solo la dirección de marcado (`hostaddr`), así que
 ahí no se pierde ninguna identidad.

- Sobre un stream provisto, se rechaza una URI de conexión que nombre varios hosts o un socket unix (el stream conduce a un único destino), se rechaza RDS IAM, y se rechaza un perfil que todavía nombre un túnel SSH: quien llama quita primero el salto del perfil. El dialer de proxy rechaza los proxies HTTPS y los que exigen autenticación NTLM o Negotiate, porque el stream que recibe un driver es un socket conectado simple.

- RDS IAM requiere una compilación con soporte de AWS y TLS con verificación del nombre de host. Admite acceso directo o mediante un túnel AWS SSM. Las conexiones IAM no envían certificado ni clave de cliente. No admiten TLS mutuo y sus URI rechazan `sslcert` y `sslkey`.
- Una sentencia única con límite de filas que devuelve filas deja de leer al alcanzar el límite: se ejecuta en una transacción que el driver abre y confirma, y obtiene una fila más que el límite mediante un portal, así que el servidor deja de producir filas ahí y el resultado se marca como truncado solo cuando quedan filas. No se informa un error que la sentencia produciría en una fila posterior. Las mutaciones con `RETURNING` completan todos sus efectos. `CALL`, las sentencias dentro de una transacción abierta y los lotes con límite restringen solo la retención, no el trabajo del servidor, el tráfico ni el tiempo. Para detectar una transacción abierta, el driver ejecuta primero `SELECT transaction_timestamp() = statement_timestamp()`, que no produce ningún error.
- Los límites de filas en métricas e inspectores de instancia se rechazan antes del despacho. Los lotes sin límite conservan su comportamiento previo.
- Un lote con límite de filas rechaza, antes de ejecutar cualquier sentencia, `PREPARE TRANSACTION`, y un `SAVEPOINT`, `RELEASE`, `ROLLBACK TO` o `COMMIT`/`ROLLBACK` encadenado que sigue a sentencias fuera de una transacción explícita. PostgreSQL los rechaza dentro de su bloque de transacción implícito, mientras que la transacción que abre el driver los aceptaría.
- Las sentencias que no pueden ejecutarse dentro de un bloque de transacción, como `VACUUM` o `CREATE INDEX CONCURRENTLY`, fallan dentro de un lote con límite de filas con el error propio de PostgreSQL, igual que en un lote sin límite.
- Un lote con límite de filas se divide con el divisor de sentencias del editor SQL, que no reconoce los cuerpos de función `BEGIN ATOMIC` del estándar SQL. Un lote que contiene uno falla con un error de sintaxis y se revierte en lugar de ejecutarse; la misma función sola en un pedido se ejecuta normalmente.

- Las columnas de resultados en lote sin límite (multi-sentencia) no llevan metadata de
  tipo; los valores se devuelven como texto y la auto-detección de gráficos está
  deshabilitada para ellas. Ejecuta una única sentencia para obtener columnas
  completamente tipadas.

- `pg.stat_statements.mean_exec_ms` solo está disponible cuando la extensión
  `pg_stat_statements` está instalada y cargada. El driver sondea su presencia
  al construir el catálogo; cuando está ausente, la métrica se omite de
  `list_metrics()`.

- Instance Metrics devuelve un único dato por llamada (snapshot actual), no una
  serie temporal histórica. La UI hace polling en el intervalo de refresco
  configurado para construir el gráfico en vivo.

- Driver solo SQL; no expone APIs de documentos ni de key-value.
- Un valor no `NULL` de una sentencia única que el driver no puede
  decodificar, como un valor de un tipo sin decodificador o una fecha fuera del
  rango que puede representar, se muestra como tipo no soportado y queda
  marcado en el resultado; un `NULL` real sigue apareciendo como `NULL`.
  Convierte la columna a `text` para leer el texto del propio servidor. Los
  inspectores de instancia registran en el log la columna y el tipo de esa
  celda.
- Los valores `money` se muestran como tipo no soportado: el formato de
  transmisión lleva un importe entero cuya escala decimal proviene de la
  configuración `lc_monetary` del servidor, que el cliente no puede ver.
  Convierte la columna a `numeric` o `text` para leerla.
- Las definiciones de routines para funciones agregadas y window se sintetizan a
  partir de metadata del catálogo porque `pg_get_functiondef` no las soporta.
- La edición y ejecución de routines no están soportadas; el visor de routines
  es de solo lectura.
- La cancelación es best effort y depende del estado del servidor/sesión en el
  momento de la cancelación.
- Una cancelación apunta a la solicitud completa, no a una sentencia: en una
  ejecución de varias sentencias con límite de filas, una cancelación pedida
  durante una sentencia puede detener una sentencia posterior de la misma
  ejecución.
- La generación de código apunta solo a construcciones de PostgreSQL soportadas;
  los IDs de generador no soportados devuelven `NotSupported`.
- Aplicación de solo lectura: una petición que DBFlux ejecuta sin supervisión como lectura (scripts de `execute_script` en MCP clasificados `Read` o `Metadata`, auto-refresh del editor) se ejecuta en `BEGIN READ ONLY` y se revierte, y se rechaza dentro de una transacción abierta. PostgreSQL rechaza entonces la modificación de datos en la sesión, salvo en las tablas `TEMPORARY`, que una transacción de solo lectura todavía puede modificar, y no impide las funciones con efectos externos como `dblink_exec`, `COPY ... TO PROGRAM`, `lo_export`, `pg_terminate_backend` o los advisory locks; las credenciales de base de datos con privilegios mínimos siguen siendo el límite real. Para detectar una transacción abierta, el driver ejecuta primero una prueba con `SAVEPOINT`, que fuera de una transacción falla con SQLSTATE `25P01` (no hay transacción activa), así que el servidor registra un `ERROR` por cada petición de solo lectura que se ejecuta fuera de una transacción, incluido cada ciclo del auto-refresh del editor.
- La vista Columnas muestra estimaciones del planificador, tan recientes como
  el último `ANALYZE`. Una columna sin estadísticas del planificador muestra
  todos sus datos como desconocidos. No tiene tamaños ni codecs por columna,
  vista de particiones, estimación de lectura ni perfil de filas.
- Los planes analizados ejecutan el statement: un `SELECT` cuesta lo que cuesta,
  y los efectos que una transacción de solo lectura no detiene (tablas
  `TEMPORARY`, `dblink_exec`, `pg_terminate_backend`, advisory locks) siguen
  ocurriendo. Un plan analizado se rechaza dentro de una transacción abierta,
  como cualquier petición de solo lectura.

## Capacidades de DDL

### DDL transaccional

PostgreSQL soporta **DDL transaccional** — todas las operaciones de DDL (excepto
`CREATE INDEX CONCURRENTLY`) pueden envolverse en transacciones y revertirse con
rollback:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- Prueba el cambio
ROLLBACK;  -- Seguro de revertir si algo sale mal
```

**Excepción**: `CREATE INDEX CONCURRENTLY` y `DROP INDEX CONCURRENTLY` no pueden
ejecutarse dentro de una transacción.

### Comportamiento de ALTER TABLE

**Agregar columnas con defaults (PostgreSQL 11+)**:
- Rápido (operación solo de metadata)
- No requiere reescritura de tabla
- No bloquea la tabla para lecturas/escrituras

**Agregar columnas sin defaults**:
- Rápido (sin reescritura)
- Las filas existentes reciben `NULL` para la columna nueva

**Cambiar tipos de columna**:
- Puede requerir reescritura de tabla (bloquea la tabla)
- Usa la cláusula `USING` para conversión personalizada: `ALTER COLUMN age TYPE
  integer USING age::integer`

**Eliminar columnas**:
- Rápido (marca la columna como eliminada, sin reescritura)
- Los datos no se liberan inmediatamente (usa `VACUUM FULL` si es necesario)

**Renombrar columnas**:
- Rápido (solo metadata)
- Puede romper vistas, triggers, y código de la aplicación

### Operaciones de índice

**CREATE INDEX**:
- Bloquea la tabla para escrituras (lecturas permitidas)
- Usa `CONCURRENTLY` para creación de índices sin downtime:
  ```sql
  CREATE INDEX CONCURRENTLY idx_users_email ON users(email);
  ```

**DROP INDEX**:
- Bloquea la tabla para escrituras (lecturas permitidas)
- Usa `CONCURRENTLY` para eliminación de índices sin downtime:
  ```sql
  DROP INDEX CONCURRENTLY idx_users_email;
  ```

**REINDEX**:
- Bloquea la tabla para lecturas y escrituras
- Usa `CONCURRENTLY` (PostgreSQL 12+) para reindex sin downtime

### Constraints

**Agregar constraints**:
- Los constraints `CHECK` y `UNIQUE` escanean la tabla (puede tomar tiempo en
  tablas grandes)
- Usa `NOT VALID` para diferir la validación:
  ```sql
  ALTER TABLE users ADD CONSTRAINT age_check CHECK (age >= 0) NOT VALID;
  -- Más tarde, valida sin bloquear:
  ALTER TABLE users VALIDATE CONSTRAINT age_check;
  ```

**Foreign keys**:
- Agregar foreign keys escanea ambas tablas
- Usa `NOT VALID` + `VALIDATE CONSTRAINT` para creación de FK sin downtime

### Tipos personalizados

**CREATE TYPE (enum)**:
- Rápido (solo metadata)
- Usa `ALTER TYPE ... ADD VALUE` para agregar valores enum:
  ```sql
  ALTER TYPE status_enum ADD VALUE 'archived';
  ```
  **Nota**: no se puede revertir con rollback dentro de una transacción (se
  confirma inmediatamente)

**DROP TYPE**:
- Falla si el tipo está en uso por tablas
- Debes eliminar primero las columnas dependientes

### Limitaciones conocidas

- `CREATE INDEX CONCURRENTLY` requiere un lock exclusivo momentáneamente (puede
  bloquear en tablas de alto tráfico)
- `ALTER TYPE ADD VALUE` no se puede revertir con rollback
- Eliminar columnas no libera el espacio en disco inmediatamente (requiere
  `VACUUM FULL`)
