# Sistema de Audit de DBFlux

DBFlux registra todas las operaciones significativas en un audit trail unificado
almacenado en SQLite. Esto cubre la ejecución de queries, el ciclo de vida de
las conexiones, la ejecución de hooks, las ejecuciones de scripts, las
decisiones de governance de MCP y los cambios de configuración.

## Ubicación de almacenamiento

Todos los audit events se almacenan en la base de datos unificada:

```
~/.local/share/dbflux/dbflux.db
```

Tabla: `aud_audit_events`

La misma base de datos almacena todo el resto del estado en tiempo de ejecución
(profiles, history, sessions). El schema lo gestiona el sistema de migraciones
en `dbflux_storage/src/migrations/`.

## Estructura de un evento

Cada audit event es un `EventRecord` (`dbflux_core/src/observability/types.rs`)
con estos campos:

| Campo            | Tipo             | Descripción                                                     |
| ---------------- | ---------------- | --------------------------------------------------------------- |
| `id`             | `i64`            | Asignado automáticamente al insertar                            |
| `ts_ms`          | `i64`            | Timestamp Unix en milisegundos                                  |
| `level`          | `EventSeverity`  | `trace`, `debug`, `info`, `warn`, `error`, `fatal`              |
| `category`       | `EventCategory`  | Dominio del evento (ver abajo)                                  |
| `action`         | `String`         | Identificador específico de la acción (p. ej., `query_execute`) |
| `outcome`        | `EventOutcome`   | `success`, `failure`, `cancelled`, `pending`                    |
| `actor_type`     | `EventActorType` | Quién disparó el evento                                         |
| `actor_id`       | `Option<String>` | Identidad del actor (client ID de MCP, nombre del hook, etc.)   |
| `source_id`      | `EventSourceId`  | Dónde se originó el evento                                      |
| `connection_id`  | `Option<String>` | ID del connection profile                                       |
| `database_name`  | `Option<String>` | Nombre de la base de datos destino                              |
| `driver_id`      | `Option<String>` | ID del driver (p. ej., `postgres`, `mongodb`)                   |
| `object_type`    | `Option<String>` | Tipo de objeto afectado (p. ej., `table`, `collection`)         |
| `object_id`      | `Option<String>` | ID/nombre del objeto específico                                 |
| `summary`        | `String`         | Descripción legible por humanos                                 |
| `details_json`   | `Option<String>` | Contexto estructurado adicional como objeto JSON                |
| `error_code`     | `Option<String>` | Código de error en caso de fallo                                |
| `error_message`  | `Option<String>` | Mensaje de error en caso de fallo                               |
| `duration_ms`    | `Option<i64>`    | Tiempo de ejecución en milisegundos                             |
| `session_id`     | `Option<String>` | ID de correlación de sesión                                     |
| `correlation_id` | `Option<String>` | ID de correlación entre componentes                             |

### Entorno en `details_json`

Los eventos sobre una conexión o una query registran el entorno de la conexión en
`details_json`: `environment` (`development`, `staging`, `production` o
`custom:<id>`) y `environment_name`. Cuando una regla de seguridad del entorno o
la propia regla de la conexión cambió lo ocurrido, el evento incluye además
`environment_rule` (por ejemplo `read_only`) y `environment_decision` (`warn`,
`confirm_typed`, `require_approval` o `refuse`). Una conexión sin entorno y sin
regla aplicada no añade nada. Ver
[Entornos y reglas de seguridad](ENVIRONMENTS.md#audit).

### Categorías de eventos

| Categoría       | String           | Qué captura                                                                                                        |
| --------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------ |
| `Query`         | `query`          | Ejecución de SQL, queries de MongoDB, operaciones de scan                                                          |
| `Connection`    | `connection`     | Ciclo de vida de connect, disconnect, reconnect                                                                    |
| `Hook`          | `hook`           | PreConnect, PostConnect, PreDisconnect, PostDisconnect                                                             |
| `Script`        | `script`         | Ejecución de scripts Lua, Python, Bash                                                                             |
| `Mcp`           | `mcp`            | Llamadas a tools de un AI client y decisiones de policy                                                            |
| `Governance`    | `governance`     | Resultados de evaluación de policy                                                                                 |
| `Config`        | `config`         | Cambios de profile, modificaciones de settings                                                                     |
| `System`        | `system`         | Arranque de la aplicación, panics, migraciones                                                                     |
| `ObjectStorage` | `object_storage` | Eventos de CRUD/mutación de object storage (upload, download, delete, presign, rename, create bucket/folder, save-back edit) |
| `SecretStore` | `secret_store` | Lecturas de valores de secretos (`secret_value_retrieved`, `secret_value_retrieve_failed`); el valor nunca se registra |

### Tipos de actor

| Tipo        | String       | Significado                           |
| ----------- | ------------ | ------------------------------------- |
| `User`      | `user`       | Humano operando la GUI de DBFlux      |
| `System`    | `system`     | Operación de sistema en segundo plano |
| `App`       | `app`        | Aplicación actuando de forma autónoma |
| `McpClient` | `mcp_client` | AI agent vía el protocolo MCP         |
| `Hook`      | `hook`       | Script de un lifecycle hook           |
| `Script`    | `script`     | Script escrito por el usuario         |

### Campos obligatorios por categoría

La validación la aplica `AuditService::validate_event()` antes de almacenar:

| Categoría              | Obligatorio además de `action` + `summary`                              |
| ---------------------- | ----------------------------------------------------------------------- |
| `Query`                | `connection_id`, `driver_id`, `duration_ms` (para eventos de ejecución) |
| `Connection`           | `connection_id`                                                         |
| `Hook`                 | `object_type`, `object_id`, `connection_id`                             |
| `Script`               | `object_type`, `object_id`                                              |
| `Mcp`                  | `actor_id`, `object_id` (nombre de la tool)                             |
| `Config`               | `object_type`, `object_id`                                              |
| `ObjectStorage`        | `connection_id`, `object_type`, `object_id`                             |
| `SecretStore`          | `connection_id`, `object_type` (id del almacén), `object_id` (nombre del secreto) |
| `Governance`, `System` | Sin campos adicionales                                                  |

### Objetivo de la ejecución MCP

Los eventos `mcp_tool_execute`, `mcp_tool_execute_failed`, `script_execute` y `script_execute_failed` de las tools siguientes registran en `details_json`, junto a `content_count`, sobre qué actuó la llamada. Los campos también están presentes en las ejecuciones fallidas.

| Tool | Campos de `details_json` |
|------|--------------------------|
| `execute_script` | `path` (relativa a la raíz de scripts) y `content_sha256`, el SHA-256 del contenido exacto del script que se ejecutó |
| `run_root_section_action` | `section_id`, `item_id` y `action_id` |

`content_sha256` es el hash hexadecimal en minúsculas de 64 caracteres, sin modificar. La redacción de abajo exime exactamente ese valor bajo esa clave, así que sigue siendo legible; cualquier otra cadena hexadecimal larga se sigue redactando. El mismo hash forma parte de lo que una persona aprueba para `execute_script`: reescribir el script después de una aprobación convierte la siguiente llamada en una nueva ejecución pendiente.

## Privacidad y redacción

Por defecto, `AuditService` se ejecuta con estos ajustes:

- **`redact_sensitive = true`**: los valores sensibles (contraseñas, tokens,
  connection strings) en `details_json` y `error_message` se reemplazan por
  `[REDACTED]` antes de almacenarse.
- **`capture_query_text = false`**: el texto completo de la query nunca se
  almacena. En su lugar, se guardan un fingerprint SHA256 más la longitud
  original como `[FINGERPRINT:<16-char-hex>]` con `query_length`. Esto evita que
  datos sensibles en las queries se filtren al audit log.
- **`max_detail_bytes = 65536`**: los payloads mayores de 64 KiB se rechazan
  para prevenir el crecimiento descontrolado del almacenamiento.

Estos ajustes se pueden cambiar en tiempo de ejecución vía los métodos
`AuditService::set_*()`. El servidor MCP expone algunos de ellos a través de la
configuración de governance.

## Visor de audit

El visor de audit es el único lugar para revisar todo lo que DBFlux registró:
queries, conexiones, hooks, scripts, cambios de configuración y decisiones de
governance de AI/MCP.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/audit/viewer-dark.webp">
  <img src="../images/audit/viewer-light.webp" alt="El visor de audit con eventos de conexión, de queries, de configuración y de arranque bajo su barra de filtros">
</picture>

### Abrirlo

- Teclado: **Ctrl+Shift+A** (**Cmd+Shift+A** en macOS).
- Command palette: **Open audit viewer**.

Hay una única pestaña de audit; reabrirla enfoca la existente.

### Qué se ve

Una línea de tiempo sobre la lista dibuja una barra por cada tramo del rango de
tiempo, con los errores apilados sobre el resto de eventos. Arrastra sobre las
barras para acercar el rango de tiempo a ellas; los selectores del rango
Custom muestran entonces la ventana ampliada.

Cada fila muestra la hora, un badge de **level** (ERROR/WARN/INFO), la
**category**, el summary, el actor, la duración y el **outcome**. Expande una
fila para ver sus detalles (hora, action, actor, conexión, source, correlation
id y la tool, la clasificación y la decisión de una llamada de agente), su error
y sus detalles estructurados. La fila expandida ofrece **Filtrar por
correlación**, **Copiar fila como JSON** y, para una llamada de agente en espera
de aprobación, **Abrir aprobación**, que abre la vista de aprobaciones MCP.

Las categorías de un vistazo:

| Categoría      | Cubre                                            |
| -------------- | ------------------------------------------------ |
| **Query**      | Ejecución de queries y scans.                    |
| **Connection** | Connect / disconnect / reconnect.                |
| **Hook**       | Ejecuciones de connection-hooks.                 |
| **Script**     | Ejecuciones de scripts Lua / Python / Bash.      |
| **Mcp**        | Llamadas a tools de un AI client.                |
| **Governance** | Decisiones de policy.                            |
| **Config**     | Cambios de profile y settings.                   |
| **System**     | Arranque, migraciones y eventos de log internos. |
| **Object Storage** | Creación y borrado de buckets, y subidas, descargas, renombrados y borrados de objetos, carpetas nuevas, URL prefirmadas y ediciones guardadas. |

### Filtrar

La toolbar ofrece **búsqueda** de texto libre, los presets de **time range** (los
mismos que los dashboards, más Custom), un **timestamp mode** (Local / UTC), y
filtros multi-select para **Level** (Error/Warn/Info), **Category** y
**Outcome** (Success/Failure/Cancelled). **Clear** los restablece, y **Table /
Chart** alterna entre la lista de eventos y un chart de los eventos agrupados
por category, outcome o level. Desde el teclado, activar los presets de tiempo
pasa al siguiente.

El menú contextual de una fila lista **Copy row as CSV**, **Copy summary**,
**Copy row as JSON**, **Filter by correlation** cuando el evento tiene un
correlation id, y **Open approval** para una llamada de agente que espera
aprobación. Se abre con clic derecho sobre una fila, o con `m` (o `Shift+F10`)
sobre la fila seleccionada.

Desde el teclado, `Ctrl+E` (`Cmd+E` en macOS) abre el menú de exportación y
`Alt+L` / `Alt+H` alternan entre la tabla y el chart. Las demás teclas del visor
están en [Atajos de teclado](KEYBOARD.md#visor-de-auditoría).

### Seguir un error hasta su fila de audit

Cuando algo que hiciste falla, DBFlux muestra un toast con una acción **View in
Audit**. Al hacer clic se abre el visor de audit filtrado a ese evento exacto
(emparejado por un correlation id compartido entre el toast y la fila de audit).
El error también queda en el centro de notificaciones de la campana de la barra
de título, cuya fila tiene la misma acción **View in Audit**. El **badge de
error** en la status bar abre el visor pre-filtrado a los fallos recientes
orientados al usuario.

### Exportar

El botón **Export** escribe los eventos actualmente visibles a **CSV** o
**JSON**, usando el schema extendido (todos los campos, incluidos los details
estructurados). Un diálogo de guardado pregunta dónde escribir el archivo y
propone un nombre con fecha y hora (`audit_export_20260923-140507.csv`), así que
una segunda exportación no reemplaza a la primera. Cancelar el diálogo no
escribe nada. Si no hay un selector de archivos nativo disponible, el archivo
va a `~/.local/share/dbflux/exports/`, igual que en las demás exportaciones. Un
toast de éxito informa de cuántos eventos se escribieron y dónde.

### Retención

Los eventos antiguos se pueden purgar según una programación de retención cuando
está configurada (ver [Settings → Audit](SETTINGS.md#audit)). El audit log crece
con el uso salvo que se purgue; vive en el mismo `dbflux.db` que todo lo demás
([Data & Privacy](PRIVACY.md#auditoría-y-privacidad)).

## Ver los audit events

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/audit/event-details-dark.webp">
  <img src="../images/audit/event-details-light.webp" alt="Un evento de audit expandido con su acción, actor, conexión, decisión y la huella de la query">
</picture>

### En la UI de DBFlux

El [visor de audit](#visor-de-audit) descrito arriba soporta:

- Filtrado por actor, tool/action, rango de fechas, decision, category
- Exportar los resultados filtrados a CSV o JSON

El mismo shell de UI `AuditDocument` se reutiliza también para los event streams
externos respaldados por un driver, cuando un driver los declara a través de
abstracciones genéricas del core (`CollectionPresentation`,
`CollectionChildInfo`, `EventStreamTarget`). La UI no debe hacer casos
especiales para drivers concretos al abrir o renderizar esos streams.

### Directamente vía SQLite

La base de datos es un archivo SQLite estándar. Consúltala directamente:

```bash
sqlite3 ~/.local/share/dbflux/dbflux.db
```

Queries útiles:

```sql
-- All events in the last 24 hours
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, level, category, action, outcome, actor_id, summary
FROM aud_audit_events
WHERE ts_ms &gt; (unixepoch('now') - 86400) * 1000
ORDER BY ts_ms DESC;

-- MCP tool calls only
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, actor_id, object_id as tool, outcome, summary
FROM aud_audit_events
WHERE category = 'mcp'
ORDER BY ts_ms DESC;

-- All failed operations
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, category, action, actor_id, error_message
FROM aud_audit_events
WHERE outcome = 'failure'
ORDER BY ts_ms DESC
LIMIT 50;

-- Query events by connection
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, action, driver_id, duration_ms, summary
FROM aud_audit_events
WHERE category = 'query' AND connection_id = 'your-connection-id'
ORDER BY ts_ms DESC;

-- Events grouped by category and outcome
SELECT category, outcome, count(*) as count
FROM aud_audit_events
GROUP BY category, outcome
ORDER BY category, outcome;
```

### Vía MCP Tools (AI clients)

La superficie de tools de MCP expone tres audit tools (clasificadas dentro de la
execution class `read`):

```
query_audit_logs    — Filter events by actor, tool, date range, decision
get_audit_entry     — Retrieve a single event by ID
export_audit_logs   — Export filtered results as CSV or JSON
```

### Vía la API de Rust

```rust
use dbflux_audit::{AuditService, AuditQueryFilter, AuditExportFormat};

let service = AuditService::new_sqlite_default()?;

// Query recent events
let filter = AuditQueryFilter {
    category: Some("mcp".to_string()),
    start_epoch_ms: Some(start_ms),
    limit: Some(100),
    ..Default::default()
};
let events = service.query(&amp;filter)?;

// Export to CSV
let csv = service.export(&amp;filter, AuditExportFormat::Csv)?;

// Export extended (all fields including details_json)
let json = service.export_extended(&amp;filter, AuditExportFormat::Json)?;
```

## Generar audit events

### Desde las capas de servicio

Usa el trait `EventSink`. Todos los componentes que emiten audit events aceptan
un `Arc<dyn EventSink>`:

```rust
use dbflux_core::observability::{
    EventOrigin, EventRecord, EventSink,
    types::{EventCategory, EventSeverity, EventOutcome},
    actions,
};

// Build the event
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

// Emit through the sink (injected via constructor or DI)
event_sink.record(event)?;
```

### Constantes canónicas de acción

Las cadenas de action se definen en `dbflux_core/src/observability/actions.rs`.
Usa las constantes en lugar de strings sueltos:

| Constante                 | String                    | Categoría  |
| ------------------------- | ------------------------- | ---------- |
| `QUERY_EXECUTE`           | `query_execute`           | Query      |
| `QUERY_EXECUTE_FAILED`    | `query_execute_failed`    | Query      |
| `KEY_BULK_DELETE`         | `key_bulk_delete`         | Query      |
| `KEY_BULK_DELETE_FAILED`  | `key_bulk_delete_failed`  | Query      |
| `CONNECTION_CONNECT`      | `connection_connect`      | Connection |
| `CONNECTION_DISCONNECT`   | `connection_disconnect`   | Connection |
| `HOOK_EXECUTE`            | `hook_execute`            | Hook       |
| `HOOK_EXECUTE_FAILED`     | `hook_execute_failed`     | Hook       |
| `SCRIPT_EXECUTE`          | `script_execute`          | Script     |
| `SCRIPT_EXECUTE_FAILED`   | `script_execute_failed`   | Script     |
| `MCP_AUTHORIZE`           | `mcp_authorize`           | Mcp        |
| `MCP_APPROVE_EXECUTION`   | `mcp_approve_execution`   | Mcp        |
| `MCP_REJECT_EXECUTION`    | `mcp_reject_execution`    | Mcp        |
| `MCP_TOOL_EXECUTE`        | `mcp_tool_execute`        | Mcp        |
| `MCP_TOOL_EXECUTE_FAILED` | `mcp_tool_execute_failed` | Mcp        |
| `SCHEMA_VIZ_OPEN`         | `schema_viz_open`         | Config     |
| `SCHEMA_VIZ_CANCEL`       | `schema_viz_cancel`       | Config     |
| `SCHEMA_VIZ_ERROR`        | `schema_viz_error`        | Config     |
| `SCHEMA_VIZ_LAYOUT_CHANGE` | `schema_viz_layout_change` | Config     |
| `SCHEMA_VIZ_EXPORT_DBML`  | `schema_viz_export_dbml`  | Config     |
| `SCHEMA_VIZ_EXPORT_SQL`   | `schema_viz_export_sql`   | Config     |
| `SYSTEM_PANIC`            | `system_panic`            | System     |

### Checklist de campos obligatorios

Antes de llamar a `record()`, asegúrate de que:

1. `action` está definido y no está vacío (usa una constante de `actions`)
2. `summary` está definido y no está vacío (legible por humanos, una frase)
3. Los campos específicos de la categoría están presentes (ver la tabla de
   arriba)
4. `details_json` es un objeto JSON válido si se proporciona — no un array ni un
   primitivo
5. `details_json` ocupa menos de 64 KiB

### Eventos de fallo

Para los fallos, establece outcome a `EventOutcome::Failure` y rellena
`error_code` y `error_message`:

```rust
let event = EventRecord::new(ts_ms, EventSeverity::Error, EventCategory::Query, EventOutcome::Failure)
    .with_typed_action(actions::QUERY_EXECUTE_FAILED)
    .with_summary("Query failed: syntax error")
    .with_connection("profile-id", Some("mydb"), Some("postgres"))
    .with_error("42601", "syntax error at or near \"SELEC\"");
```

`error_message` se redacta si contiene patrones sensibles. Usa `error_code` para
identificadores de error estables y legibles por máquina.

## Retención y purga

Los eventos se pueden purgar según una política de retención:

```rust
// Delete events older than 90 days, in batches of 500
let stats = service.purge_old_events(90, 500)?;
println!("Deleted {} events in {} batches", stats.deleted_count, stats.batches);
```

La purga se ejecuta en lotes para evitar transacciones de escritura largas. No
se ejecuta automáticamente — añádela a una tarea programada en segundo plano o a
un runbook de operaciones.

La purga borra solo las filas más antiguas de la cadena de hashes y registra un ancla de purga en la misma transacción, así que la verificación sigue pasando y parte del límite de la purga; consulta [Evidencia de manipulación](#evidencia-de-manipulación-cadena-de-hashes).

## Evidencia de manipulación (cadena de hashes)

El registro de audit es una cadena de hashes: borrar, editar, reordenar o insertar una fila de `aud_audit_events` es detectable. Cada fila lleva tres columnas de cadena:

| Columna | Significado |
|---------|-------------|
| `chain_seq` | Posición en la cadena, desde 1, sin huecos. Única. |
| `prev_hash` | `row_hash` de la fila en `chain_seq - 1` (hex en minúsculas). La primera fila apunta al ancla génesis: 64 ceros. |
| `row_hash` | SHA-256 en hex minúsculas de la codificación canónica descrita abajo. |

### Codificación canónica

`row_hash = SHA-256(codificación)`, donde la codificación es una cadena de bytes fija, no JSON, así que no intervienen el orden de claves ni la normalización de texto. Todos los enteros son big-endian.

```
u64 length | "dbflux.audit.chain.v2"          etiqueta de dominio
32 bytes   | prev_hash (bytes crudos del hex)
i64        | chain_seq
u32        | 26 el número de columnas que siguen
por columna, en este orden: id, actor_id, tool_id, decision, reason,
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

El hash cubre los valores exactamente como SQLite los almacena, con su clase de almacenamiento, así que convertir un entero en los mismos dígitos como texto es una edición. Incluye `id` y `chain_seq`, así que renumerar o intercambiar filas también es una edición. Un cambio en la lista de columnas o en la codificación exige una etiqueta de dominio nueva.

### Qué se encadena

- **Filas nuevas.** Cada alta (`AuditService::record`, el hook de pánico, cada llamador de `EventSink`) se ejecuta en una sola transacción `BEGIN IMMEDIATE` que lee la cabeza, inserta la fila y escribe sus columnas de cadena. Dos escritores, en un proceso o en varios, no pueden bifurcar la cadena: el segundo espera al primero. Un índice único sobre `chain_seq` es la última línea de defensa.
- **Filas anteriores a la cadena.** La migración 057 añade las columnas de cadena y registra qué filas son anteriores a ellas; esas filas se encadenan después en orden de `id` desde el ancla génesis, en lotes de 5 000 filas, cada uno en su propia transacción de escritura corta (véase Actualizar un registro grande). Sus hashes demuestran que no han cambiado desde que se encadenaron; nada demuestra qué les pasó antes. Una base de datos que solo abrió el almacén de audit independiente (sin ejecutar migraciones) se encadena igual. Solo se encadenan las filas que existían cuando se añadieron las columnas de cadena. Una fila sin columnas de cadena que aparece después, por ejemplo una que escribió una versión anterior de DBFlux tras una actualización, no se encadena nunca más, ni siquiera si la migración 057 se vuelve a ejecutar: la verificación la informa como insertada.
- **La redacción y los límites no cambian.** El hash se calcula sobre lo almacenado: tras la redacción, con la huella de la consulta en lugar del texto y con `details_json` limitado a 64 KiB.

### Actualizar un registro grande

La migración 057 solo añade las columnas de cadena y una fila de control en `aud_audit_chain_backfill`; no calcula ningún hash. Las filas que existían entonces se encadenan después, en orden de `id`, en lotes de 5 000 filas. Cada lote es su propia transacción de escritura corta y hay una pausa de 100 ms entre lotes, así que un escritor de otro proceso puede tomar el bloqueo entre lotes en lugar de fallar tras su tiempo de espera de 5 s. Un lote tardó unos 0,15 s en una medición; es una muestra, no un límite, y una alta de audit que llega mientras el encadenado está pendiente espera todos los lotes restantes (más abajo). Con 1 000 000 de filas el encadenado tardó unos 45 s y la espera más larga por el bloqueo que se midió fue de 0,5 s, durante el paso del esquema.

El encadenado se puede reanudar. El siguiente arranque termina uno que se interrumpió a medias, y también lo hace la siguiente alta de audit de cualquier proceso: encadena las filas restantes antes de guardar su evento, así que el evento se guarda solo después de que el encadenado termine con éxito. Si un lote falla con un error distinto de la contención del bloqueo, la alta devuelve ese error y no guarda nada, y quien llama y no reintenta no ha registrado el evento. Mientras un encadenado está pendiente, desde el momento en que existen las columnas de la cadena, `verify_chain` devuelve `ChainVerifyError::BackfillInProgress` en lugar de informar como insertadas las filas que aún no están encadenadas; vuelve a verificar cuando termine. Una purga o un vaciado también terminan primero un encadenado pendiente, así que las filas que eliminan están encadenadas y el ancla queda en una fila encadenada. Abrir una base de datos con todas las migraciones aplicadas no toma el bloqueo de escritura, salvo que quede un encadenado pendiente: entonces la apertura lo termina, lote a lote. Una alta, purga o vaciado de audit que encuentra la base de datos bloqueada reintenta hasta su plazo de escritura y luego falla: 6 s por defecto, configurable por repositorio con `AuditRepository::with_write_deadline`. El tiempo de espera de 5 s de la conexión se recorta al tiempo restante, así que una escritura se confirma dentro de su plazo o no se confirma, y quien limita la escritura con un tiempo propio más largo nunca ve la fila confirmada después de rendirse. Los demonios (el canal de operador de `dbflux-server` y el demonio MCP) dan 6 s a una escritura y 4 s a la capa de almacenamiento, de modo que una copia, aprobación o desbloqueo que informan como no realizados y deshacen nunca recibe después su fila de audit. Una escritura que tiene que esperar registra un aviso al empezar a esperar, con lo que espera, y otro cuando se rinde.

### Retención y el ancla

`purge_old_events` borra solo el *prefijo* más antiguo de la cadena: se detiene en la primera fila más reciente que el límite, aunque una fila posterior tenga una marca de tiempo más antigua. Esas filas vencidas no se pierden de vista: `PurgeStats::held_back` las cuenta (`None` si el recuento falló después de confirmarse la purga), y una fila encadenada se va cuando vence la fila que tiene delante. Solo las filas encadenadas pueden pasar a ser elegibles en una purga posterior: una fila vencida sin columnas de cadena, escrita por una versión anterior, se cuenta pero nunca se selecciona; elimínala con `clear` (véase Versiones anteriores y recuperación). Una purga nunca borra una fila antes de que venza su retención.

En la misma transacción registra la última fila borrada (`anchor_seq`, `anchor_hash`) en la tabla de una sola fila `aud_audit_chain_anchor` y **añade un evento encadenado** con `category` `system` y acción `system_audit_purge`, cuyo `details_json` nombra ese ancla (`anchor_seq`, `anchor_hash`) y el número de filas `deleted`. Vaciar el registro añade `system_audit_clear` del mismo modo y mueve el ancla a la cabeza, así que las altas continúan la cadena. Una purga que no borra nada no añade nada; una purga por lotes añade un evento por lote, así que un `batch_size` mayor escribe menos eventos. Antes de borrar nada, la purga comprueba la última fila que borraría, que pasa a ser el ancla: su hash debe estar bien formado y coincidir con sus columnas, y la fila siguiente debe continuar desde él. Si no, la purga se detiene con un error de validación y deja filas y ancla como estaban, de modo que `verify_chain` sigue informando del daño.

La verificación parte del ancla almacenada y exige que esté respaldada: debe ser igual al ancla que nombra el último evento encadenado de purga o vaciado, o ser el ancla génesis si no hay ninguno. Un ancla movida con una escritura directa, sin ese evento, se informa como `anchor_unbacked`; un evento mal formado, que nombra un ancla que no es anterior a él, o que nombra un ancla más antigua que la de un evento previo, es `anchor_event_invalid`. `verify_chain` devuelve el número de secuencia del evento de respaldo como `anchor_event_seq`. Mover el ancla exige, por tanto, una alta, que cambia la cabeza.

### Verificar

```rust
use dbflux_audit::{AuditService, ChainVerifyError};

let head = service.chain_head()?;            // guárdala fuera de la base de datos

match service.verify_chain(Some(&head)) {
    Ok(verified) => println!(
        "rows {:?}..={:?} verified from anchor {}",
        verified.first_seq, verified.last_seq, verified.anchor.seq
    ),
    Err(ChainVerifyError::Broken(broken)) => {
        eprintln!("broken at seq {}: {:?}: {}", broken.seq, broken.kind, broken.detail)
    }
    Err(ChainVerifyError::BackfillInProgress) => println!("encadenado en curso; vuelve a verificar cuando termine"),
    Err(ChainVerifyError::Storage(error)) => return Err(error.into()),
}
```

`verify_chain` lee toda la cadena en una transacción de lectura. Se ejecuta en una conexión propia (una instantánea WAL), así que las altas no esperan a una comprobación larga. Si tiene éxito devuelve el rango que cubre: el `anchor` del que partió (el ancla génesis o el límite de purga: las filas hasta `anchor.seq` se purgaron y no están cubiertas), `first_seq`, `last_seq`, `verified_rows`, la `head`, si la cabeza se comparó con una aportada por quien llama (`head_confirmed`) y `unchained_rows` (solo en un registro cuya cadena nunca se inició). Si falla devuelve el primer número de secuencia roto y el motivo:

| Tipo | Significado |
|------|-------------|
| `edited` | Una columna almacenada, `prev_hash` o `row_hash` ya no coincide con el hash, o una fila no almacena su número de secuencia como entero. |
| `missing` | Falta un número de secuencia: se borró una fila (al inicio, en medio, o frente a un límite de purga que no se registró). |
| `reordered` | El orden por secuencia y el orden por `id` no coinciden: se intercambiaron o renumeraron filas. |
| `inserted` | Una fila sin columnas de cadena, o que repite un número de secuencia. El `seq` informado es la posición que la fila ocupa por `id`. |
| `link_broken` | La fila es coherente consigo misma pero sigue a otro predecesor: se reescribieron sus vecinas. |
| `truncated` | La cadena termina antes de la cabeza que aportó quien llama: se borró la cola. |
| `head_mismatch` | La fila en el número de secuencia de la cabeza aportada tiene otro hash. |
| `anchor_invalid` | El ancla registrada no está almacenada como un número de secuencia entero y un resumen SHA-256 en hex. |
| `anchor_unbacked` | El ancla almacenada no es la que nombra el último evento de purga o vaciado: se movió sin una purga registrada. |
| `anchor_event_invalid` | Un evento de purga o vaciado está mal formado, nombra un ancla que no es anterior a él, o nombra un ancla más antigua que la de un evento previo. |
| `head_purged` | La cabeza aportada es anterior al ancla, así que no se puede comprobar. No es manipulación. |

La clasificación es de mejor esfuerzo; lo fiable es el primer número de secuencia roto. El comando `dbflux-server` que ejecuta esta verificación es un seguimiento posterior: hasta que exista, llama a `AuditService::verify_chain` desde código.

### Versiones anteriores y recuperación

Una versión de DBFlux anterior a la cadena escribe filas sin columnas de cadena, y su purga por retención borra filas por marca de tiempo. Cuando una versión anterior ha escrito en el registro, la verificación informa `inserted` (una fila sin columnas de cadena) o `missing` (un hueco) y avisa de que una versión anterior pudo escribir en él. No ejecutes una versión anterior sobre un registro encadenado. Para recuperarlo de forma deliberada:

1. Conserva la evidencia: `AuditService::export_extended` (JSON) incluye las columnas de cadena de cada fila, y `verify_chain` nombra el primer número de secuencia roto. Ese número es donde la verificación encontró su primer fallo, no una prueba de que todas las filas anteriores superaron todas las comprobaciones: la verificación comprueba primero las filas y después el ancla y la cabeza aportada. Las filas anteriores a ese número se pueden volver a verificar con la exportación, salvo las filas heredadas con `tool_id` y `decision` vacíos y `action` u `outcome` no vacíos: la exportación las muestra como sus proyecciones, así que su `row_hash` no se puede recalcular a partir de ella. Antes de este paso, detén todos los procesos que escriben eventos de audit (la aplicación de escritorio, `dbflux-server`, los procesos MCP y de agente) y deja que terminen sus escrituras pendientes, y mantenlos detenidos hasta terminar el paso 2: un evento escrito entre la copia y `clear` no queda ni en la copia ni en el registro nuevo. Ejecuta `verify_chain` sobre la base de datos y copia el archivo SQLite antes del paso siguiente.
2. Reancla con `AuditRepository::clear`, una vez que la base de datos se haya vuelto a verificar y respaldado como en el paso 1. Una purga solo elimina filas encadenadas: puede reanclar más allá de un daño en filas encadenadas, pero nunca elimina una fila que una versión anterior escribió sin columnas de cadena; para esas, `clear` es la única vía. Borra las filas y añade un evento encadenado `system_audit_clear` que nombra el ancla nueva, así que el reanclaje queda registrado y la cadena continúa desde la cabeza anterior. Las filas que no se exportaron se pierden. Si `clear` falla porque no se puede leer el hash de la fila de cabeza, revierte y no cambia nada. Conserva el archivo original como evidencia y trabaja sobre una copia: borra de la copia, con SQL, la fila con el hash ilegible y todas las posteriores, y ejecuta `clear` sobre la copia. Su ancla nombra entonces la fila anterior al daño, no la cabeza antigua. Esto exige una copia que conserve una fila encadenada tras el borrado. Si no conserva ninguna (la única fila que quedaba era el evento de purga o vaciado que respalda un ancla movida), `clear` no tiene nada que borrar y no escribe ningún evento, y la verificación sigue informando `anchor_unbacked`: no uses este recurso. Conserva el original como evidencia y empieza el registro nuevo en otra copia de la base de datos, de la que `DELETE FROM aud_audit_events; DELETE FROM aud_audit_chain_anchor;` haya eliminado las filas de audit y el ancla, de modo que la cadena vuelve a empezar en el ancla génesis.

Si es demasiado, trata el registro como no verificado desde el primer número de secuencia roto y vuelve a verificarlo desde la exportación, y desde la base de datos para las filas heredadas indicadas arriba.

### El hash de cabeza y lo que la cadena no hace

Una cadena de hashes detecta la manipulación por parte de alguien que no puede recalcular la cadena. **No detiene a un atacante que puede escribir el archivo de la base de datos: puede reescribir cada fila y cada hash posterior al primer cambio, y la cadena verificará.** Una cabeza externa reduce la brecha:

- **Qué demuestra una cabeza externa.** Una cabeza (`chain_seq`, `row_hash`) registrada antes y guardada fuera de la base de datos, pasada como `expected_head`, se compara solo en su propio número de secuencia: demuestra que la cadena contiene ese hash en ese número, en una fila conservada o, tras una purga o un vaciado, como el propio ancla (la fila original no tiene que seguir existiendo), y que las filas desde el ancla hasta ella están sin editar y en orden. Las filas posteriores a la cabeza registrada solo se comprueban entre sí: la cabeza no autentica nada de lo añadido después. El ancla se respalda con un evento registrado de purga o vaciado, como se explicó. Una cadena más corta cuya cola se borró es `truncated`, pero solo para las filas anteriores o iguales a la cabeza registrada: las filas añadidas después y luego borradas no se detectan.
- **Qué no demuestra.** Que las filas anteriores al ancla sigan ahí: la purga y el vaciado las eliminan a propósito. Quien puede recalcular hashes puede borrar filas antiguas, añadir un evento `system_audit_purge` falso que nombre el ancla nueva, y la cadena verifica. Ese borrado no es silencioso, porque es un evento encadenado con un número de secuencia nuevo y el `anchor` y el `anchor_event_seq` del resultado lo muestran. Registra el `anchor` junto a la cabeza y trata como alarma un ancla que se movió sin una purga que ejecutaste tú.
- **Una cola truncada verifica por sí sola.** Sin `expected_head`, borrar las filas más recientes deja una cadena más corta internamente coherente.
- **La mitigación es un ancla externa.** Exporta el hash de cabeza periódicamente (tras cada purga, a diario o al final de una sesión) a un lugar que quien escribe la base de datos no pueda reescribir: un ticket, un almacén de objetos con retención, un log firmado, un destino remoto de solo anexado. La cabeza registrada fija el pasado; no protege las filas añadidas después.

Lee la cabeza con `AuditService::chain_head()` o con SQL:

```sql
SELECT chain_seq, row_hash FROM aud_audit_events WHERE chain_seq IS NOT NULL
  ORDER BY chain_seq DESC LIMIT 1;
-- registro vacío, o todo purgado:
SELECT anchor_seq, anchor_hash FROM aud_audit_chain_anchor WHERE id = 1;
-- ambas sin filas en un registro que nunca tuvo una fila encadenada: la cabeza es
-- entonces el punto génesis, chain_seq 0 y 64 ceros (chain_head() lo devuelve).
```

La exportación extendida (`AuditService::export_extended`, JSON y CSV) incluye `chain_seq`, `prev_hash` y `row_hash` de cada fila, así que la fila exportada con el mayor `chain_seq` es la cabeza solo si la exportación está completa: sin filtro, sin límite y sin paginación, porque cualquiera de ellos puede dejar fuera las filas más recientes (tampoco la de marca de tiempo más reciente: una fila puede llevar cualquier `created_at_epoch_ms`). `AuditService::chain_head()` es la fuente fiable y no depende de cómo se hizo la exportación. La exportación básica no. Una exportación muestra un `tool_id` o `decision` heredado vacío como su proyección; esa fila solo se puede volver a hashear desde la base de datos. La exportación sale de la más antigua a la más reciente. Una fila cuyas columnas de cadena contienen un valor de otra clase de almacenamiento que la que escribe la cadena se exporta igualmente, con esos campos vacíos y `chain_metadata_malformed` activado (una columna en CSV; una clave en JSON que solo aparece cuando es verdadera), de modo que la exportación de evidencia sigue funcionando sobre el daño que informa `verify_chain`. Las consultas simples no leen las columnas de cadena.

La verificación tampoco puede demostrar que una purga borró solo las filas debidas: el ancla toma el hash almacenado de la última fila borrada.

## Puente de Tracing a Audit

El puente de tracing captura los eventos estructurados emitidos por las macros
`log::*!` y `tracing::*!` en todos los crates de DBFlux y los escribe en la
misma tabla `aud_audit_events` sin requerir migración de los call sites.

### Flujo del evento

```mermaid
flowchart TD
    LOG["log::warn!(...)"] --&gt; BRIDGE["LogTracer (tracing-log)"]
    BRIDGE --&gt; EVENT["tracing event"]
    TRACING["tracing::info!(...)"] --&gt; EVENT
    EVENT --&gt; LAYER["AuditLayer::on_event"]
    LAYER --&gt;|level gate + recursion guard| CHANNEL["bounded mpsc::sync_channel (512)"]
    CHANNEL --&gt; DRAIN["drain thread"]
    DRAIN --&gt;|AuditService::record| TABLE[("aud_audit_events (SQLite)")]
```

### Categoría permitida por el puente

Todos los eventos capturados a través del puente se asignan a la categoría
`System`. Esta es la resolución de la V1: los eventos de log de formato libre no
llevan los campos estructurados (`connection_id`, `object_type`, `object_id`)
que otras categorías requieren, así que enrutarlos a `Connection` o `Config`
haría que `validate_event` los rechazara. El `PREFIX_CATEGORY_MAP` en
`dbflux_core/src/observability/tracing_bridge/category.rs` mapea prefijos de
módulo a categorías previstas con fines documentales, pero todas las categorías
resueltas se coaccionan a `System` en tiempo de ejecución.

### Umbral de captura

Solo se escriben en el audit store los eventos con nivel igual o superior al
`log_capture_min_level` configurado. `TRACE` y `DEBUG` se filtran de forma
estricta — nunca se escriben, sin importar el umbral configurado.

El umbral se almacena como un ordinal `u8` en un `Arc<AtomicU8>` y se actualiza
sin reinicializar el subscriber. El mapeo es:

| Severidad | Ordinal |
| --------- | ------- |
| Trace     | 0       |
| Debug     | 1       |
| Info      | 2       |
| Warn      | 3       |
| Error     | 4       |

El umbral por defecto es `Info` (ordinal 2).

### Configurar el umbral

En la UI de DBFlux: desplegable **Settings → Audit → Log Capture → Minimum
Level**. Al seleccionar un nivel y pulsar Save se persiste en
`cfg_audit_settings.log_capture_min_level` (columna añadida por la migración
014) y se aplica al puente de forma atómica — no requiere reiniciar.

Directamente en SQLite:

```sql
UPDATE cfg_audit_settings SET log_capture_min_level = 'warn';
```

Valores válidos: `trace`, `debug`, `info`, `warn`, `error`.

### Contador de descartes

Cuando el canal acotado está lleno (512 eventos por defecto, configurable vía
`BridgeConfig::queue_capacity`), el puente descarta el evento entrante en lugar
de bloquear, e incrementa un contador de descartes `Arc<AtomicU64>`. Esto evita
que la ruta de audit introduzca contrapresión en el código de la aplicación. El
contador de descartes actual es accesible vía `BridgeHandle::drop_count()` y se
expone a través de `AuditService::dropped_log_event_count()` para
observabilidad, pero no se persiste ni se muestra en la UI en la V1.

### Ventana de arranque

Existe un breve intervalo entre el inicio del proceso y la instalación del sink
durante el cual los eventos se capturan en el canal de drenaje pero aún no se
vuelcan a SQLite — el sink se instala después de que se construye `AppState` y
se completa la primera lectura de audit settings. Los eventos en tránsito
durante esta ventana se retienen en el canal acotado y se entregan una vez
instalado el sink. Si el canal se llena durante la ventana de arranque, los
eventos se descartan y se contabilizan.

### Guardia de recursión

Los eventos emitidos desde `dbflux_core::observability::tracing_bridge` quedan
excluidos del puente para evitar bucles de realimentación en los que los
diagnósticos del propio puente se retroalimenten a sí mismos. Esto se aplica
mediante la constante `BRIDGE_INTERNAL_TARGET`, comprobada en
`AuditLayer::on_event`.

### Lista de permitidos por target

Solo los eventos cuyo `target` empiece por `dbflux` se reflejan en el audit
store. Dependencias upstream como `gpui`, `blade_graphics`, `naga`, `wgpu`,
`hyper` y `tokio` emiten trazas verbosas de nivel `INFO` (ciclo de vida de
texturas y buffers del render-loop, modo de presentación de superficie, ciclo de
vida de peticiones HTTP, etc.) que de otro modo inundarían el audit log de ruido
operacional sin ningún valor para el diagnóstico posterior.

Estos eventos siguen fluyendo a través de la capa fmt y permanecen visibles en
stderr (o en el archivo de log) según `RUST_LOG`. El gate vive en
`passes_target_gate`, en `layer.rs`, y se ejecuta antes de construir el record.

Para auditar un evento de una fuente que no sea `dbflux`, envuelve la emisión en
un módulo de dbflux y reemítela con un target de dbflux — el puente
intencionalmente no deja pasar targets upstream.

### Campos de tracing con nombre

El puente reconoce estos campos con nombre en los eventos de tracing y los mapea
a campos de `EventRecord`:

| Campo de tracing | Campo de `EventRecord`              |
| ---------------- | ----------------------------------- |
| `message`        | `summary`                           |
| `category`       | `category` (coaccionado a `System`) |

Los campos `actor_type`, `actor_id`, `connection_id`, `database_name`,
`driver_id`, `action`, `outcome` y `details_json` también se reconocen y se
mapean al campo de `EventRecord` con el mismo nombre.

Los campos desconocidos se acumulan en `details_json` como un objeto JSON. Si el
mensaje excede los 512 caracteres, se trunca con `…` y el mensaje completo se
guarda en `details_json["message"]`.

El puente también mapea `correlation_id` directamente a
`EventRecord.correlation_id` (no dentro de `details_json`), lo que permite la
correlación entre componentes entre los toasts de error orientados al usuario y
sus audit records correspondientes.

### Eventos de error orientados al usuario

Los errores orientados al usuario (fallos de storage, errores de driver,
problemas de red, fallos al persistir la configuración) se reportan a través de
`report_error` / `report_error_async` desde `dbflux_ui_base::user_error`. Cada
llamada emite un evento de tracing que fluye a través del puente y además
dispara una notificación toast.

La forma del evento de tracing:

| Campo de tracing | Valor                                                                                      |
| ---------------- | ------------------------------------------------------------------------------------------ |
| `target`         | `dbflux_ui::user_error`                                                                    |
| `action`         | `user_error`                                                                               |
| `outcome`        | `failure`                                                                                  |
| `kind`           | `ErrorKind` como string (`storage`, `network`, `auth`, `hook`, `driver`, `user`, `config`) |
| `correlation_id` | UUID v7 que vincula el toast con el audit record                                           |
| `message`        | El resumen legible por humanos mostrado en el toast                                        |
| `cause`          | El texto del error subyacente mostrado en el bloque de código del toast. Se omite cuando el error no tiene causa. Se guarda en `details_json` |
| `suggested_action` | La sugerencia mostrada en el cuerpo del toast. Se omite cuando no está definida. Se guarda en `details_json` |

El campo `correlation_id` lo extrae `AuditFieldVisitor` hacia
`EventRecord.correlation_id`. Nótese que el visitor enruta tanto `record_str`
(sigilo Display `%val`) como `record_debug` (sigilo Debug `?val`) a través del
mismo dispatcher `record_string_by_name`, de forma que los nuevos slots tipados
que se añadan en el futuro se recogen sin importar qué sigilo use quien llama.

Hay dos caminos desde la UI de vuelta al audit document:

- **Acción "View in Audit" por toast** — emite
  `OpenAuditRequested(Some(correlation_id))`. El workspace abre (o enfoca) el
  Audit document y aplica el filtro de correlation coincidente para que el
  usuario vea exactamente el único evento vinculado al toast. `report_error`
  también registra el error en el centro de notificaciones de la sesión
  (`AppStateEntity::notifications`), cuya fila ofrece la misma acción a través
  del mismo evento.
- **Clic en el badge de error de la status bar** — emite
  `OpenAuditRequested(None)`. El workspace abre el Audit document con el filtro
  de user-error por defecto (`target = dbflux_ui::user_error` sobre una ventana
  de tiempo reciente) para que el usuario pueda explorar todos los fallos
  orientados al usuario recientes.

Ambos eventos fluyen a través de `AppStateEntity::request_open_audit` para que
el workspace se suscriba una sola vez.

Mapeo de severidad desde `EventSeverity`:
- `EventSeverity::Info` y `EventSeverity::Warn` — emitidos a nivel `WARN`;
  regulados (throttled) (token bucket de 5, 1 recarga cada 2 segundos, por
  severidad)
- `EventSeverity::Error` y `EventSeverity::Fatal` — emitidos a nivel `ERROR`;
  evitan el throttle

### Activar el puente

El puente se activa compilando `dbflux_core` con el feature `tracing-bridge`
(activado por defecto para `dbflux`, `dbflux_mcp_server`). Llama a
`init_tracing(BridgeConfig { .. })` una vez al arrancar el proceso:

```rust
use dbflux_core::observability::tracing_bridge::{init_tracing, BridgeConfig, FmtWriter};

let handle = init_tracing(BridgeConfig {
    include_audit_layer: true,
    fmt_writer: FmtWriter::Stderr,
    env_filter_default: "info",
    ..BridgeConfig::default()
})?;

// Later, after AuditService is ready:
handle.install_sink(Arc::new(audit_service));
```

`dbflux_driver_host` usa `include_audit_layer: false` porque los procesos de
driver host son efímeros y no tienen acceso a la base de datos SQLite de audit.

### Archivos clave

| Archivo                                                                                | Rol                                                                 |
| -------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| `crates/dbflux_core/src/observability/tracing_bridge/mod.rs`                           | `init_tracing`, `BridgeHandle`, `BridgeConfig`, `LevelCode`         |
| `crates/dbflux_core/src/observability/tracing_bridge/layer.rs`                         | `AuditLayer`, `AuditFieldVisitor`, level gate                       |
| `crates/dbflux_core/src/observability/tracing_bridge/category.rs`                      | `PREFIX_CATEGORY_MAP`, `resolve_category`, `BRIDGE_INTERNAL_TARGET` |
| `crates/dbflux_storage/src/migrations/mod_014_audit_settings_log_capture_min_level.rs` | Añade la columna `log_capture_min_level` a `cfg_audit_settings`     |

## Emisión externa de audit (drivers RPC y auth providers)

Los drivers RPC externos (protocolo v1.2+) y los auth providers (protocolo
v1.3+) pueden emitir audit events de vuelta al host como frames de respuesta
intermedios. El host aplica una sanitización estricta antes de escribir en
`aud_audit_events`.

### Política controlada por el host

El host posee todos los campos de identidad, correlation y rate-limiting. Un
servicio externo nunca puede falsificar su propia identidad ni reclamar una
audit category para la que no tiene permiso.

| Campo            | Origen                                                                                                                    |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `actor_type`     | Siempre `ExternalDriver` o `ExternalAuthProvider`                                                                         |
| `source_id`      | Siempre `ExternalDriver` / `ExternalAuthProvider` con el `socket_id` registrado                                           |
| `actor_id`       | Siempre `rpc:<socket_id>`                                                                                                 |
| `connection_id`  | Provisto por el host desde el contexto de sesión (puede ser `None`)                                                       |
| `database_name`  | Provisto por el host desde el contexto de sesión (puede ser `None`)                                                       |
| `driver_id`      | Siempre `rpc:<socket_id>`                                                                                                 |
| `correlation_id` | Generado por el host; uno por sesión para drivers, uno por request para auth providers                                    |
| `ts_ms`          | Suministrado por el servicio, pero limitado si la desviación respecto al reloj de pared del host supera los cinco minutos |

`correlation_id` está garantizado estructuralmente a ser generado por el host
porque `AuditEventEmitDto` (el tipo de payload IPC) no tiene ningún campo
`correlation_id`. Los servicios externos no pueden suministrar uno — el campo se
omitió intencionalmente del DTO en el momento del diseño (ADR-3) en lugar de
aceptarse y validarse después. Como resultado, el escenario "el DTO del driver
lleva un correlation_id falsificado y el host lo sobrescribe en tiempo de
ejecución" es imposible a nivel de tipos; el valor almacenado siempre lo produce
la lógica de asignación de correlation-id del host.

### Lista blanca de categorías

Los drivers pueden emitir eventos `Connection`, `Query` y `System`. Los auth
providers solo pueden emitir eventos `Connection`. Cualquier frame con una
categoría no permitida se descarta silenciosamente.

### Rate limiting

Cada servicio externo (por `socket_id`) está limitado a 100 eventos cada 60
segundos mediante un token-bucket. Los frames que superan el presupuesto se
descartan y se contabilizan en `AuditService::external_audit_dropped_count()`.

### Flags de opt-in

- **Drivers**: el driver debe incluir `DriverCapability::AuditEmit` en su
  respuesta hello (protocolo v1.2+). Los frames enviados por drivers que no
  anunciaron esta capacidad se descartan silenciosamente.
- **Auth providers**: el provider debe establecer `audit_emit_opt_in: true` en
  su respuesta hello (protocolo v1.3+). Los frames de providers que no optaron
  por esto se descartan silenciosamente.

### Campos obligatorios en cada frame emitido

Un `AuditEventEmitDto` emitido debe tener `action` y `summary` no vacíos. Los
frames que no cumplan esta comprobación se descartan silenciosamente.

### Mecanismo de transporte

Los frames emitidos llegan como frames intermedios `done=false` dentro de una
secuencia de respuesta normal. La capa de transporte (`RpcClient` en
`dbflux_driver_ipc`, `RpcAuthProvider::dispatch_request_loop` en `dbflux_ipc`)
los intercepta antes de que lleguen a quien hizo la llamada. Quien llama solo
llega a ver el frame terminal.

### Archivos clave

| Archivo                                                | Rol                                                                         |
| ------------------------------------------------------ | --------------------------------------------------------------------------- |
| `crates/dbflux_ipc/src/audit.rs`                       | `AuditEventEmitDto`, trait `ExternalAuditEmitter`, `ExternalAuditSource`    |
| `crates/dbflux_app/src/rpc_services/external_audit.rs` | `ExternalAuditSink`, rate limiter de token-bucket, pipeline de sanitización |
| `crates/dbflux_driver_ipc/src/transport.rs`            | `RpcClient::send_raw` intercepta los frames de emisión del driver           |
| `crates/dbflux_ipc/src/auth_provider_client.rs`        | `dispatch_request_loop` intercepta los frames de emisión del auth provider  |

## Arquitectura

```
[Service layers]
  |  emit EventRecord via EventSink trait
  v
AuditService              (dbflux_audit/src/lib.rs)
  |  validate → fingerprint query text → redact sensitive values → enforce size limit
  v
SqliteAuditStore          (dbflux_audit/src/store/sqlite.rs)
  |  delegates to AuditRepository
  v
AuditRepository           (dbflux_storage/src/repositories/audit.rs)
  |  inserts into aud_audit_events
  v
~/.local/share/dbflux/dbflux.db
```

Archivos clave:

| Archivo                                           | Rol                                           |
| ------------------------------------------------- | --------------------------------------------- |
| `crates/dbflux_core/src/observability/types.rs`   | `EventRecord`, todos los tipos enum           |
| `crates/dbflux_core/src/observability/actions.rs` | Constantes canónicas de cadenas de action     |
| `crates/dbflux_audit/src/lib.rs`                  | `AuditService` — validate, preprocess, record |
| `crates/dbflux_audit/src/query.rs`                | `AuditQueryFilter`                            |
| `crates/dbflux_audit/src/export.rs`               | Export a CSV/JSON (básico y extendido)        |
| `crates/dbflux_audit/src/redaction.rs`            | Lógica de redacción de valores sensibles      |
| `crates/dbflux_audit/src/purge.rs`                | Purga de eventos basada en retención          |
| `crates/dbflux_audit/src/store/sqlite.rs`         | Adaptador del store de SQLite                 |
| `crates/dbflux_storage/src/repositories/audit.rs` | `AuditRepository` + `AuditEventDto`           |
| `crates/dbflux_storage/src/repositories/audit_chain/` | Cadena de hashes: codificación canónica, sellado, ancla de purga, verificación |
| `crates/dbflux_storage/src/migrations/mod_057_aud_audit_hash_chain.rs` | Columnas de cadena, tabla de ancla, encadenado de filas existentes |
