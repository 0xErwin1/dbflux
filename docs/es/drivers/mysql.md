# MySQL y MariaDB

Base de datos relacional open-source popular.

## De un vistazo

- **Categoría** — Relacional
- **Query language** — SQL
- **Puerto por defecto** — 3306
- **Esquema de URI** — `mysql`

## Funcionalidades

- Implementaciones de driver relacional para MySQL y MariaDB en un solo crate.
- Consola nativa (`NATIVE_CONSOLE`): las tablas acoplan una consola, y el menú
  de una base de datos en la barra lateral abre una en su propia pestaña, que
  ejecuta una línea de sentencia SQL a la vez mediante `Connection::execute`
  con la validación del editor, la confirmación de queries peligrosas, las
  filas de auditoría y el historial de consultas. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- Soporta ejecución de SQL, descubrimiento de schema, índices, foreign keys,
  constraints CHECK, y constraints UNIQUE.
- Muestra valores `DECIMAL` como el decimal exacto que guarda MySQL.
- Soporta autenticación, túnel SSH, y modos de conexión URI/manual.
- TLS con los cinco modos SSL nativos (`DISABLED`, `PREFERRED`, `REQUIRED`,
  `VERIFY_CA`, `VERIFY_IDENTITY`): `VERIFY_CA` verifica la cadena del servidor
  sin validar el hostname y `VERIFY_IDENTITY` verifica ambos. Una CA raíz
  personalizada reemplaza el trust store del sistema en los modos que verifican,
  y un certificado de cliente + clave habilita mutual TLS. Usa el backend
  `rustls`/`aws-lc-rs`.
- El modo SSL se normaliza una sola vez, al leer el perfil: se recortan los espacios alrededor y el modo se pasa a mayúsculas, así que un `preferred`, `verify_ca` o `Verify_Identity` editado a mano se lee como el modo canónico. Esto cambió el comportamiento en el escritorio de las grafías no canónicas editadas a mano. Antes solo se reconocía la grafía exacta en mayúsculas y cualquier otra caía en la rama de modo desconocido, que se conecta con TLS, acepta certificados inválidos y nunca vuelve a texto plano. Ahora `preferred` en minúsculas vuelve a texto plano cuando el servidor no ofrece TLS, donde antes fallaba en lugar de conectarse sin TLS; `disabled` en minúsculas se conecta sin TLS, donde antes usaba TLS; `verify_ca` y `verify_identity` en minúsculas verifican la cadena (y el hostname en `verify_identity`), donde antes aceptaban certificados inválidos; `required` en minúsculas no cambia. La normalización se mantiene porque es la lectura más segura para los modos que verifican, y el Connection Manager escribe las grafías en mayúsculas, así que solo se ven afectados los perfiles editados a mano.
- TLS egress estricto (C1', un servidor headless en modo de egress estricto, el predeterminado; en modo relajado el perfil se conecta tal como está configurado): un perfil cuya configuración de conexión lleva `egress_tls = "true"` solo se conecta con `VERIFY_IDENTITY`; cualquier otro modo — incluidos los que aceptan certificados inválidos (`PREFERRED`, `REQUIRED`, valores desconocidos), `DISABLED` y `VERIFY_CA` — se rechaza antes de cualquier intento de conexión con un error que nombra el modo y el host, tanto en la ruta del formulario como en la del túnel. A través de un túnel SSH basado en listener (el del escritorio) incluso `VERIFY_IDENTITY` se rechaza con un error tipado que nombra el host de la base de datos, porque el cliente verificaría el listener de loopback del túnel en lugar del host de la base de datos (véase Limitaciones); allí solo la excepción del loopback del bastion se conecta. Sobre un stream provisto (siguiente viñeta) `VERIFY_IDENTITY` se acepta, porque verifica el host real. Un perfil URI se rechaza directamente, porque una URI de mysql no puede llevar configuración de TLS en este driver. La única excepción es el loopback del bastion: con `egress_tunnel_loopback = "true"` establecido, un perfil con túnel SSH cuyo destino de base de datos es el propio loopback del bastion (`127.0.0.1`, `::1` o `localhost`) respeta el modo configurado, porque no queda ningún salto de red sin cifrar después del canal SSH. Los indicadores son booleanos: `true` o `false` con cualquier combinación de mayúsculas, y cualquier otro valor rechaza la conexión con un error que nombra la clave y el valor (un perfil editado a mano con otra grafía antes quedaba sin modo estricto en silencio; ahora también se rechaza en el escritorio). `ssh_host_key_pin = "SHA256:<huella>"` fija opcionalmente la clave de host del bastion: el túnel SSH solo se conecta a un bastion que presente exactamente esa clave (un host desconocido con una huella coincidente se registra como decisión explícita; cualquier otra clave se rechaza), una huella mal formada rechaza la conexión nombrando la clave, y sin ella deciden las claves de host registradas, como en el escritorio. Las claves se re-exportan como `STRICT_EGRESS_TLS_SETTING`, `TUNNEL_LOOPBACK_EXCEPTION_SETTING` y `SSH_HOST_KEY_PIN_SETTING`; el formulario de conexión del escritorio nunca las establece, así que un perfil que no las lleva conserva el valor por defecto del escritorio.
- Transporte de stream provisto (`DriverCapabilities::PROVIDED_STREAM`, `DbDriver::connect_with_transport`): cada sesión que mantiene el driver (la del catálogo, la de queries y aquella por la que se envía un `KILL QUERY`) pide al `StreamDialer` de la conexión un stream al host y puerto reales, de modo que el daemon headless llega a la base de datos a través de un proxy o un túnel SSH sin ningún listener local. Las opciones de la sesión siguen nombrando el host real, así que `VERIFY_IDENTITY` verifica el certificado contra la base de datos y no contra el salto, y por eso el egress estricto lo acepta aquí. `PREFERRED` sigue recurriendo a texto claro solo cuando falló la propia negociación TLS. El daemon headless quita `egress_tunnel_loopback` de los perfiles de MySQL y MariaDB, así que la excepción del loopback del bastion nunca se aplica allí. MySQL y MariaDB comparten este soporte.
- Límites de tiempo de conexión: por defecto, una conexión falla tras 30 s sin conexión TCP, o tras 30 s de silencio en cualquier lectura mientras se prepara la sesión (el límite de lectura solo aplica en Unix y se retira una vez conectado, así que las consultas largas no se cortan). No cubren el DNS, la apertura de un túnel SSH ni la conexión de un stream provisto. En una conexión que abre el propio driver, el keepalive de TCP (60 s de inactividad; en Linux y macOS, también un intervalo de 15 s y 4 sondas) descarta un servidor que desaparezca después; no ve más allá de un túnel SSH o un proxy, y los streams provistos no lo tienen. Una URI puede definir su propio tiempo de conexión TCP y su keepalive.
- Soporta cancelación de queries a través de un camino de cancelación dedicado
  (flujo `KILL QUERY`).
- Incluye generación de SQL/código para CRUD, índices, foreign keys, y
  operaciones de DDL de tabla.
- Descubrimiento de routines: lista stored procedures y funciones definidas por
  el usuario desde `information_schema.ROUTINES` incluyendo tipos de parámetros
  y hints de tipo de retorno (solo Functions).
- Definición de routines: obtiene el cuerpo completo de `CREATE FUNCTION` o
  `CREATE PROCEDURE` vía `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE` (de solo
  lectura; la definición no es editable ni ejecutable en el visor).
- Los scripts multi-sentencia (varias sentencias separadas por `;`) se dividen y
  ejecutan sentencia por sentencia, cada una a través del camino preparado
  tipado, devolviendo un result set por sentencia. Una sentencia que el
  servidor se niega a preparar, como `START TRANSACTION` o `BEGIN` en MySQL, se
  ejecuta por el protocolo de texto. Un límite explícito retiene
  como máximo N filas en total entre los resultados del script y del servidor,
  e indica las filas realmente omitidas incluso si N es cero; las mutaciones
  posteriores se completan y los errores se propagan.
- Motor de transferencia de datos: carga masiva nativa multi-fila con `INSERT`
  (`BULK_INSERT`), DDL `CREATE TABLE` nativo del driver a partir de las columnas
  de una tabla origen, soporte de `TRUNCATE TABLE`, y un toggle de integridad
  referencial (`SET FOREIGN_KEY_CHECKS`) para migraciones seguras con FK. Tanto
  MySQL como MariaDB comparten este soporte.
- Tablas declaradas: cuando el editor de tablas aporta metadatos de creación completos (identidad, orden de la clave primaria, sin bloqueos), `CREATE TABLE` se genera a partir de las columnas declaradas (`AUTO_INCREMENT`, validación de tipo y valor por defecto con el nombre de la columna) en lugar de `SHOW CREATE TABLE`, porque la tabla aún no existe. Sin metadatos, «Generate SQL», la comparación de esquemas y la transferencia siguen copiando la definición real con `SHOW CREATE TABLE`.
- Las inserciones y actualizaciones de filas aceptan expresiones SQL (`NOW()`, `UUID()`, `DEFAULT`) en una celda, escritas tal cual en lugar de como un literal entre comillas.
- Envía el atributo de conexión `program_name` como `dbflux/<version>`, visible
  en `performance_schema.session_connect_attrs`.
- Sondeo de privilegio de escritura: después de conectar, revisa `@@read_only`/
  `@@super_read_only` y `SHOW GRANTS` del usuario actual para detectar una
  réplica de solo lectura o un rol sin grants de `INSERT`/`UPDATE`/`DELETE`,
  ajustando la política de mutación resuelta a solo lectura cuando el servidor
  igual rechazaría escrituras (sin efectos secundarios; en MariaDB, que no
  tiene `@@super_read_only`, recae solo en `@@read_only`).
- Renombrado de columna mediante el schema diff: `ALTER TABLE ... RENAME COLUMN
  ... TO ...` (`CodeGenerator::generate_rename_column`), clasificado como
  `Admin`. Requiere MySQL 8.0+ o MariaDB 10.5.2+.
- Cambios de constraints mediante el schema diff: agregar o eliminar una clave
  primaria, una constraint unique o una constraint check
  (`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`,
  `generate_add_unique`, `generate_drop_unique`, `generate_add_check`,
  `generate_drop_check`), junto con el alta y la baja de claves foráneas. Una
  clave foránea o constraint modificada se aplica como un drop seguido de un
  add. `DROP PRIMARY KEY` no recibe nombre; una constraint unique se elimina con
  `DROP INDEX`. Las constraints check requieren MySQL 8.0.16+ para agregarse y
  8.0.19+ para eliminarse (`DROP CONSTRAINT`), o MariaDB 10.2.1+; un servidor
  más antiguo devuelve su propio error. El índice de respaldo de una constraint
  unique se reporta una sola vez, como la constraint.

### Instance Metrics

Expone un conjunto curado de métricas de servidor en vivo obtenidas de `SHOW
GLOBAL STATUS`:

- `mysql.threads_connected` — conexiones abiertas actualmente
- `mysql.threads_running` — queries en ejecución actualmente
- `mysql.queries_per_sec` — queries por segundo (contador acumulativo)
- `mysql.innodb_buffer_pool_hit_ratio` — eficiencia de lectura del buffer pool
  de InnoDB
- `mysql.innodb_rows_read` — filas leídas del storage engine InnoDB
- `mysql.innodb_rows_inserted` — filas insertadas en InnoDB
- `mysql.innodb_rows_updated` — filas actualizadas en InnoDB
- `mysql.innodb_rows_deleted` — filas eliminadas en InnoDB
- `mysql.slow_queries` — conteo acumulativo de slow queries
- `mysql.table_locks_waited` — contador de contención de locks a nivel de tabla
- `mysql.bytes_sent` — bytes de red enviados

Cada métrica se devuelve como una única fila `(timestamp_ms, value)` para
graficado en vivo.

### Instance Inspector

Expone snapshots tabulares del estado del servidor en ejecución:

- `mysql.processlist` — sesiones activas de `information_schema.PROCESSLIST`
  (user, host, db, command, time, state, info)
- Plan de query estructurado (`Connection::query_plan`): ejecuta `EXPLAIN
  FORMAT=JSON` sobre exactamente un statement, sin `ANALYZE` salvo que se pida un plan analizado, así que el
  statement no se ejecuta, y mapea los árboles de plan de MySQL 8 y MariaDB
  (tabla, tipo de acceso, clave, filas examinadas o estimadas, costos, otros
  atributos) al modelo de plan independiente del driver. Un query con varios
  statements, o uno vacío, se rechaza antes de enviar nada.
- Planes analizados (`QueryPlanRequest::analyzed`, `supports_explain_analyze`):
  MariaDB ejecuta `ANALYZE FORMAT=JSON`, que devuelve el mismo JSON con los
  valores reales `r_rows`, `r_loops` y `r_*_time_ms` y el tiempo del optimizador
  (MariaDB reporta los tiempos sobre todas las iteraciones; el plan los guarda
  por iteración). MySQL 8.0.18+ ejecuta `EXPLAIN ANALYZE`, que solo reporta
  valores reales en texto TREE, así que el driver parsea las líneas del árbol
  (`cost`, `rows`, `actual time=startup..total rows=N loops=L`,
  `never executed`) y guarda el texto como plan sin procesar; MySQL no reporta
  tiempo de planificación. Solo se acepta un statement que el clasificador
  compartido marca como `Read` o `Metadata`, un write se rechaza antes de enviar
  nada, y el statement se ejecuta en `START TRANSACTION READ ONLY` y se revierte,
  así que el servidor también rechaza un write que el clasificador no detectó,
  como una función almacenada que inserta, salvo en tablas `TEMPORARY`, que una transacción de solo lectura todavía permite (la transacción se revierte después, pero el rollback no deshace escrituras en una tabla temporal no transaccional, como una MyISAM).

## Limitaciones

- El TLS egress estricto a través de un túnel SSH basado en listener (el del escritorio, que entrega al cliente una dirección de loopback) se rechaza en lugar de debilitarse: el cliente MySQL deriva el nombre del servidor TLS de la dirección a la que se conecta y el `SslOpts` del crate `mysql` no expone ninguna forma de sobrescribirlo, así que allí `VERIFY_IDENTITY` verificaría el listener de loopback del túnel (`127.0.0.1`), no el nombre del host de la base de datos del perfil. El egress estricto rechaza esa combinación con un error tipado que nombra el host, antes de abrir el túnel, salvo que se aplique la excepción del loopback del bastion. No existe una costura de nombre de servidor; el transporte de stream provisto evita necesitarla conectando el cliente por un stream al host real, que es la ruta que usa el daemon headless (véase Funcionalidades). Las compilaciones anteriores aceptaban la combinación con listener y verificaban el listener de loopback.
- Sobre un stream provisto, se rechaza un perfil con URI de conexión (una URI de mysql no puede llevar configuración de TLS en este driver; copie el perfil como campos de host, puerto y modo ssl) y se rechaza un perfil que todavía nombre un túnel SSH: quien llama quita primero el salto del perfil. El dialer de proxy rechaza los proxies HTTPS y los que exigen autenticación NTLM o Negotiate, porque el stream que recibe un driver es un socket conectado simple.
- El TLS egress estricto sigue aplicándose a un perfil redirigido por proxy, pero la identidad del
 nombre del host se pierde: `redirect_to_tunnel` (dbflux_core) sobrescribe el host y el puerto del
 perfil con el destino de la redirección mientras conserva la configuración de conexión del
 perfil, así que la puerta estricta sigue ejecutándose y rechaza un modo débil — pero
 `VERIFY_IDENTITY` entonces verifica la dirección que la redirección marcó (`127.0.0.1`), no el
 nombre del host original de la base de datos del perfil, así que el certificado del servidor
 tendría que cubrir esa dirección. El TLS egress estricto se aplica igual en conexiones directas,
 por túnel SSH y redirigidas; solo la verificación de identidad del nombre del host original se
 pierde en una redirección.
- Una inserción que lleva una celda con expresión, o que hace que el servidor genere un id `AUTO_INCREMENT`, se completa sin devolver la fila guardada: el driver no puede saber qué fila escribió, así que la grilla no muestra los valores del servidor hasta que se recarga.
- Los timeouts explícitos de sentencia y las solicitudes acotadas de métricas
  o inspección de instancia se rechazan antes de ejecutarse; las solicitudes
  sin límites mantienen la compatibilidad. El límite de filas retenidas no
  acota bytes, trabajo del servidor, asignación de memoria del motor ni tiempo
  transcurrido. No se verificó MariaDB alojado.
- Driver solo SQL; no expone APIs de documentos ni de key-value.
- En MariaDB, que no tiene `information_schema.VIEW_TABLE_USAGE`, la confirmación
  de eliminar tabla busca las vistas dependientes en las definiciones de vista
  por el nombre `` `base`.`tabla` ``, así que una vista que llega a la tabla solo
  a través de otra vista no aparece.
- MySQL anterior a 8.0.16 no guarda las restricciones `CHECK`, así que los
  detalles de tabla no muestran ninguna. MariaDB anterior a 10.2.22 (10.3.10 en
  la serie 10.3) las guarda pero no tiene `information_schema.CHECK_CONSTRAINTS`,
  así que los detalles de tabla muestran sus restricciones de verificación sin
  la cláusula.
- Las columnas `DECIMAL` se reportan como `ColumnKind::Float`, porque no existe
  un tipo de columna decimal: los gráficos y otros usos del tipo de columna las
  tratan como números de punto flotante, aunque los valores en sí se mantienen
  exactos.

- Instance Metrics devuelve un único dato por llamada (snapshot actual de `SHOW
  GLOBAL STATUS`), no una serie temporal histórica. Los contadores acumulativos
  (p. ej. `mysql.bytes_sent`) crecen de forma monótona — interprétalos como
  deltas entre muestras en vez de tasas absolutas.

- El sondeo de disponibilidad de `performance_schema` se ejecuta una vez al
  construir el catálogo. Cuando `performance_schema` no está presente, las
  métricas específicas de performance schema se omiten de `list_metrics()`. El
  conjunto de métricas estáticas (basado en `SHOW GLOBAL STATUS`) siempre está
  disponible.

- Un script multi-sentencia ejecuta cada sentencia secuencialmente en vez de
  como un único lote atómico del lado del servidor; la división de sentencias es
  basada en texto y puede dividir incorrectamente cuerpos de stored programs que
  contienen `;` (p. ej. `CREATE PROCEDURE ... BEGIN ... END`).
- La cancelación depende de los permisos del servidor y el estado de la conexión
  cuando se emite `KILL QUERY`.
- La generación de código está limitada a las construcciones MySQL/MariaDB
  soportadas; los IDs de generador no soportados devuelven `NotSupported`.
- El listado de routines cubre solo los tipos FUNCTION y PROCEDURE. Las
  funciones agregadas de MySQL (registradas vía el plugin UDF `CREATE AGGREGATE
  FUNCTION`) y las funciones window no aparecen en `information_schema.ROUTINES`
  y por lo tanto no se listan.
- `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE` requiere el privilegio
  `SHOW_ROUTINE` (MySQL 8.0+) o ser propietario de la rutina; sin privilegios
  suficientes la columna de definición devuelve `NULL` y el visor muestra un
  aviso en vez del código fuente.
- Aplicación de solo lectura: una petición que DBFlux ejecuta sin supervisión como lectura (scripts de `execute_script` en MCP clasificados `Read` o `Metadata`, auto-refresh del editor) se ejecuta en `START TRANSACTION READ ONLY` y se revierte. Solo puede contener sentencias `SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXPLAIN`, `TABLE` y `VALUES` sin comentarios ejecutables (`/*! */`, `/*M! */`) ni la palabra `INTO`, y se rechaza salvo que el servidor demuestre que no hay una transacción abierta y que la sesión no puede tener bloqueos de `LOCK TABLES`. MySQL rechaza entonces la modificación de datos en la sesión, salvo en las tablas `TEMPORARY`, que una transacción de solo lectura todavía puede modificar, y no impide las funciones con efectos externos como `GET_LOCK` o las funciones definidas por el usuario; las credenciales de base de datos con privilegios mínimos siguen siendo el límite real.
- Los planes analizados ejecutan el statement y requieren MySQL 8.0.18 o
  posterior (MySQL 5.7 responde con un error de sintaxis). Una transacción de
  solo lectura no detiene efectos como `GET_LOCK` o las tablas `TEMPORARY`.
  `ANALYZE FORMAT=JSON` de MariaDB se acepta en una petición de solo lectura;
  `ANALYZE TABLE` no.

## Capacidades de DDL

### DDL no transaccional

**CRÍTICO**: las operaciones de DDL en MySQL **NO son transaccionales** — no se
pueden revertir con rollback:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- El DDL se confirma inmediatamente, ¡ROLLBACK no tiene efecto!
ROLLBACK;  -- Demasiado tarde, la columna ya fue agregada
```

**Excepción**: `RENAME TABLE` es atómico (seguro de usar dentro de
transacciones).

### Comportamiento de ALTER TABLE

**Reescrituras de tabla**:
- La mayoría de las operaciones `ALTER TABLE` reescriben toda la tabla (bloquea
  la tabla durante la operación)
- Usa `ALGORITHM=INPLACE` y `LOCK=NONE` para DDL online (MySQL 5.6+):
  ```sql
  ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL, ALGORITHM=INPLACE, LOCK=NONE;
  ```

**Agregar columnas**:
- Agregar columna al **final de la tabla**: rápido (solo metadata)
- Agregar columna en **medio de la tabla**: reescritura de tabla (bloquea la
  tabla)
- Usa `AFTER column_name` para controlar la posición

**Agregar columnas con defaults**:
- Reescritura de tabla (bloquea la tabla)
- El valor por defecto se escribe en todas las filas existentes

**Cambiar tipos de columna**:
- Siempre requiere reescritura de tabla (bloquea la tabla)
- La conversión de datos ocurre durante la reescritura

**Eliminar columnas**:
- Reescritura de tabla (bloquea la tabla)
- Los datos se eliminan inmediatamente

**Renombrar columnas**:
- Reescritura de tabla (bloquea la tabla)
- Puede romper vistas, triggers, y código de la aplicación

### Operaciones de índice

**CREATE INDEX**:
- Bloquea la tabla para escrituras (lecturas permitidas)
- Usa `ALGORITHM=INPLACE, LOCK=NONE` para creación de índices online:
  ```sql
  CREATE INDEX idx_users_email ON users(email) ALGORITHM=INPLACE, LOCK=NONE;
  ```

**DROP INDEX**:
- Bloquea la tabla para escrituras (lecturas permitidas)
- Usa `ALGORITHM=INPLACE, LOCK=NONE` para eliminación de índices online

### Constraints

**Foreign keys**:
- Agregar foreign keys escanea ambas tablas (bloquea ambas)
- Usa `ALGORITHM=INPLACE, LOCK=NONE` cuando sea posible

**Constraints UNIQUE**:
- Requiere creación de índice (bloquea la tabla)

**Constraints CHECK** (MySQL 8.0.16+):
- Solo metadata (rápido)
- Validado solo en INSERT/UPDATE

### DDL online (MySQL 5.6+)

**Opciones de ALGORITHM**:
- `INPLACE` — modifica la tabla en su lugar (sin copia)
- `COPY` — crea una nueva tabla y copia las filas (por defecto en versiones
  antiguas de MySQL)
- `INSTANT` — solo metadata (MySQL 8.0+, operaciones limitadas)

**Opciones de LOCK**:
- `NONE` — permite lecturas y escrituras concurrentes
- `SHARED` — permite lecturas, bloquea escrituras
- `EXCLUSIVE` — bloquea lecturas y escrituras

**Ejemplo**:
```sql
ALTER TABLE users 
  ADD COLUMN phone VARCHAR(20) NULL,
  ALGORITHM=INPLACE,
  LOCK=NONE;
```

### Limitaciones conocidas

- El DDL no es transaccional (no se puede revertir con rollback)
- La mayoría de las operaciones `ALTER TABLE` reescriben toda la tabla (bloquea
  la tabla)
- Agregar una columna en medio de la tabla requiere reescritura
- El soporte de DDL online varía según la versión de MySQL
- Usa `pt-online-schema-change` (Percona Toolkit) para DDL sin downtime en
  tablas grandes

### Buenas prácticas

1. **Prueba primero en una copia** — el DDL no se puede revertir con rollback
2. **Usa DDL online** — agrega `ALGORITHM=INPLACE, LOCK=NONE` cuando esté
   soportado
3. **Planifica ventanas de mantenimiento** — ejecuta el DDL en periodos de bajo
   tráfico
4. **Monitorea el tamaño de la tabla** — las tablas grandes tardan más en
   reescribirse
5. **Usa pt-online-schema-change** — para DDL sin downtime en tablas de
   producción
