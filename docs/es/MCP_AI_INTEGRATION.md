# Guía de integración de DBFlux con IA + MCP

Esta guía explica cómo integrar agentes de IA con DBFlux a través del binario
standalone del servidor MCP.

Es intencionalmente explícita sobre qué está disponible hoy y qué sigue
pendiente, para que las integraciones no dependan de un comportamiento que no
está implementado.

## 1. Visión general de la arquitectura

DBFlux expone la funcionalidad de servidor MCP a través del subcomando `dbflux
mcp`, que habla el Model Context Protocol sobre stdio. Los clientes de IA
(Claude Desktop, Cursor, etc.) lanzan este binario como subproceso y se
comunican vía JSON-RPC 2.0, delimitado por saltos de línea.

```
AI Client (Claude Desktop / Cursor / any MCP client)
        |  stdio  (JSON-RPC 2.0, newline-delimited)
        v
  dbflux mcp                    ← integrated into main dbflux binary
        |
        +--  dbflux_mcp          governance, authorization, tool catalog
        +--  dbflux_core         profiles, config, driver traits
        +--  dbflux_driver_*     real database drivers
        +--  dbflux_policy       policy engine
        +--  dbflux_audit        audit trail (SQLite)
```

El servidor MCP y la app GUI de DBFlux son procesos independientes. Comparten la
misma base de datos SQLite unificada en `~/.local/share/dbflux/dbflux.db`
(profiles, governance, audit, history, sessions). La governance configurada en
la GUI (trusted clients, roles, policies, ajustes por conexión) es leída por el
servidor desde esa base de datos al arrancar. El flag `--config-dir` se acepta
por compatibilidad de CLI, pero no reubica la base de datos unificada;
governance y audit siempre leen desde `~/.local/share/dbflux/dbflux.db`.

**Frontera de confianza.** Las aprobaciones, las políticas y los clientes de confianza se guardan en el `dbflux.db` local sin protección de integridad. Cualquier proceso que se ejecute como tu usuario con acceso a una shell o a archivos, incluido un agente que tenga una shell, puede editarlos directamente, por ejemplo aprobar su propia ejecución pendiente con `sqlite3`. Por eso la governance de MCP es una frontera solo frente a agentes restringidos a la superficie MCP; no des a un agente acceso a MCP y a la vez una shell o acceso a archivos de tu directorio de datos.

## 2. Ejecutar el servidor MCP

### Build

```bash
# All drivers with MCP support (default)
cargo build -p dbflux --release

# SQLite only with MCP
cargo build -p dbflux --features sqlite,mcp --release

# Without MCP support (AI integration disabled)
cargo build -p dbflux --no-default-features --features sqlite,postgres,mysql,mongodb,redis,dynamodb,lua,aws --release
```

El servidor MCP está integrado en el binario principal `dbflux`.

### Uso

```
dbflux mcp --client-id <id> [--config-dir <path>]
```

| Flag                  | Descripción                                                                                                                                                                                                                                              |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--client-id <id>`    | Identidad de este cliente de IA. Debe coincidir con un trusted client registrado en la configuración de governance. **Obligatorio.**                                                                                                                     |
| `--config-dir <path>` | Se acepta por compatibilidad de CLI. La base de datos de governance/audit siempre se resuelve a la unificada `~/.local/share/dbflux/dbflux.db`; este flag no la reubica. Para entornos de test aislados, sobrescribe `HOME`/`XDG_DATA_HOME` en su lugar. |

### Configuración de Claude Desktop

Agrega esto a `~/Library/Application Support/Claude/claude_desktop_config.json`
(macOS) o el equivalente en tu plataforma:

```json
{
  "mcpServers": {
    "dbflux": {
      "command": "/path/to/dbflux",
      "args": ["mcp", "--client-id", "claude-desktop"]
    }
  }
}
```

El valor de `client-id` debe coincidir con una entrada de trusted client que
hayas creado en la GUI de DBFlux, en **Settings → MCP → Clients**.

**Nota**: si compilaste DBFlux sin el feature `mcp` (`--no-default-features`),
el servidor MCP no estará disponible.

El servidor carga los hooks de conexión en línea y las vinculaciones de hooks reutilizables desde la base de datos compartida. Ejecuta PreConnect y PostConnect al establecer una conexión, y PreDisconnect y PostDisconnect al desconectar una conexión abierta. Los resultados de los hooks se registran en el registro de auditoría. Un hook PreConnect independiente debe emitir su señal de preparación configurada; después de esa señal, el servidor espera el endpoint solo para perfiles directos. Los perfiles con pipeline o túnel SSH omiten esa espera porque el pipeline o el túnel resuelve su endpoint. El servidor MCP independiente no incluye un ejecutor de hooks Lua; un hook Lua habilitado devuelve un error que identifica su fase y el hook en lugar de omitirse.

## 3. Modelo de governance (conceptos centrales)

Toda solicitud de IA se hace cumplir a través de todas estas capas, en orden:

1. **Trusted client**: la identidad del solicitante debe estar activa y
   registrada.
2. **Connection MCP gate**: la conexión objetivo debe tener MCP habilitado.
3. **Policy assignment**: el actor debe tener una asignación con scope en esa
   conexión.
4. **Tool + decisión por clase**: el tool ID debe estar listado en una policy
   asignada, y esa policy decide la clase de ejecución de la llamada como Allow,
   Ask o Deny (ver la sección 5).
5. **Approval path**: una decisión Ask encola la llamada como ejecución
   pendiente. Una persona la aprueba o la rechaza en DBFlux, y una llamada
   aprobada se ejecuta una vez cuando el agente la repite con los mismos
   argumentos.
6. **Audit trail**: cada decisión se añade a `aud_audit_events` en la base de
   datos SQLite unificada y es consultable/exportable. Ver `docs/AUDIT.md` para
   el esquema completo de eventos.

Las tools que no reciben conexión (`list_connections`, las de scripts salvo
`execute_script`, las de auditoría, `list_pending_executions`,
`get_pending_execution` y `wait_for_approval`) no pasan por el gate de conexión y se evalúan en un scope sin
conexión. En ese scope cada trusted client activo tiene `builtin/read-only` más
todos los roles y policies que tenga asignados en cualquier conexión con MCP
habilitado. Un cliente que puede escribir en una conexión puede, por lo tanto,
crear y actualizar scripts, sujeto a las mismas decisiones Allow, Ask o Deny; un
cliente sin asignaciones de conexión conserva acceso de solo lectura. El scope se
calcula al arrancar el servidor MCP, así que reinicia la sesión MCP del agente
después de cambiar asignaciones.

Las seis capas se ejecutan dentro del proceso del servidor en cada solicitud
`tools/call`. Ninguna puede saltarse desde el lado del cliente.

## 4. Superficie canónica de tools (v1)

| Grupo           | Tool ID                   | Clase                                  | Qué hace                                                                                                             |
| --------------- | ------------------------- | -------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Connection      | `list_connections`        | metadata                               | Enumera todas las conexiones de base de datos configuradas                                                           |
| Connection      | `connect`                 | metadata                               | Abre una sesión contra una conexión configurada. La respuesta informa `current_database` y las `databases` disponibles en el servidor cuando el driver tiene bases de datos; las demás herramientas aceptan un parámetro `database` para apuntar a otra |
| Connection      | `disconnect`              | metadata                               | Cierra una sesión abierta                                                                                            |
| Connection      | `get_connection_info`     | metadata                               | Obtiene las capabilities del driver y los metadatos de la conexión                                                   |
| Schema          | `list_databases`          | metadata                               | Lista todas las bases de datos accesibles en una conexión                                                            |
| Schema          | `list_schemas`            | metadata                               | Lista los schemas dentro de una base de datos                                                                        |
| Schema          | `list_tables`             | metadata                               | Lista tablas y vistas dentro de un schema. Con `names_only: true` devuelve los nombres como strings en lugar de un objeto por entrada |
| Schema          | `list_collections`        | metadata                               | Lista colecciones de MongoDB. Acepta `names_only` igual que `list_tables`                                            |
| Schema          | `describe_object`         | metadata                               | Obtiene las definiciones de columnas/campos e índices de una tabla                                                   |
| Root Sections   | `list_root_sections`      | metadata                               | Lista las secciones raíz que declara la conexión (hoy, los buckets de un almacenamiento de objetos), con las acciones que ofrece cada una y su clasificación |
| Root Sections   | `list_root_section_items` | metadata                               | Devuelve una página de los elementos de una sección. Pasa `page_token` con el `next_page_token` anterior; `null` significa la última página |
| Root Sections   | `run_root_section_action` | la que declara la acción               | Ejecuta una acción declarada sobre un elemento, por ejemplo borrar un bucket. La clasificación que el driver declaró para esa acción es la que evalúa el motor de políticas |
| Gráficos guardados | `list_saved_charts` | metadata | Lista los gráficos guardados de una conexión |
| Gráficos guardados | `get_saved_chart` | read | Lee la definición de un gráfico, con su versión `updated_at` |
| Gráficos guardados | `create_saved_chart` | write | Guarda un gráfico nuevo sobre una consulta de solo lectura |
| Gráficos guardados | `update_saved_chart` | write | Cambia un gráfico, a partir de la versión que se leyó |
| Gráficos guardados | `delete_saved_chart` | destructive | Elimina un gráfico, a partir de la versión que se leyó |
| Read            | `select_data`             | read                                   | Ejecuta un SELECT estructurado contra una tabla o colección. Los `joins` con otras tablas se ejecutan en drivers que declaran soporte de joins; los documentales, clave-valor y demás drivers que no lo declaran devuelven un error explícito. La condición `on` solo acepta comparaciones entre columnas unidas por `AND`. Con joins se rechazan una tabla calificada con esquema en conexiones que descartan el esquema (SQLite, Turso), `$ilike` en drivers que no lo declaran y una dirección de `order_by` distinta de `asc` o `desc`. SQL Server también ejecuta los joins, con su límite de filas generado como `OFFSET … FETCH`; las pruebas de joins se ejecutan en SQLite |
| Read            | `count_records`           | read                                   | Devuelve un conteo de filas/documentos para un target                                                                |
| Read            | `aggregate_data`          | read                                   | Ejecuta un pipeline de agregación de solo lectura                                                                    |
| Read            | `explain_query`           | read                                   | Muestra el plan de ejecución de la query sin ejecutar la mutación objetivo                                           |
| Read            | `preview_mutation`        | read                                   | Devuelve un preview/plan de solo lectura para una write query. Siempre de solo lectura; la mutación nunca se ejecuta |
| Write           | `insert_record`           | write                                  | Inserta un único registro                                                                                            |
| Write           | `update_records`          | write                                  | Actualiza registros que coinciden con un filtro                                                                      |
| Write           | `upsert_record`           | write                                  | Inserta o actualiza un único registro por clave                                                                      |
| Write           | `delete_records`          | destructive                            | Elimina registros que coinciden con un filtro                                                                        |
| Destructive     | `truncate_table`          | destructive                            | Elimina todas las filas de una tabla                                                                                 |
| DDL             | `create_table`            | admin                                  | Crea una tabla                                                                                                       |
| DDL             | `alter_table`             | admin_safe / admin / admin_destructive | Altera una tabla; la clasificación se calcula según el tipo de cambio                                                |
| DDL             | `create_index`            | admin                                  | Crea un índice                                                                                                       |
| DDL Destructive | `drop_index`              | admin_destructive                      | Elimina un índice                                                                                                    |
| DDL             | `create_type`             | admin                                  | Crea un tipo definido por el usuario                                                                                 |
| DDL Destructive | `drop_table`              | admin_destructive                      | Elimina una tabla                                                                                                    |
| DDL Destructive | `drop_database`           | admin_destructive                      | Elimina una base de datos                                                                                            |
| Scripts         | `list_scripts`            | metadata                               | Lista los scripts guardados en el directorio de scripts (las carpetas externas no se exponen)                        |
| Scripts         | `get_script`              | read                                   | Obtiene el source de un script guardado específico                                                                   |
| Scripts         | `create_script`           | write                                  | Guarda un nuevo script en el directorio de scripts                                                                   |
| Scripts         | `update_script`           | write                                  | Sobrescribe un script guardado existente                                                                             |
| Scripts         | `delete_script`           | admin                                  | Elimina permanentemente un script                                                                                    |
| Scripts         | `execute_script`          | computed                               | Ejecuta un script guardado de consultas de base de datos contra una conexión. La clasificación se deriva del cuerpo del script. Los scripts Lua, Python y Bash se rechazan (ver más abajo) |
| Aprobación      | `request_execution`       | admin                                  | Encola una llamada para que la apruebe una persona. Una vez aprobada, llama a la tool con los mismos argumentos para ejecutarla una vez |
| Aprobación      | `list_pending_executions` | read                                   | Muestra las ejecuciones pendientes de aprobación del cliente que llama; las de otros clientes nunca se listan |
| Aprobación      | `get_pending_execution`   | read                                   | Obtiene los detalles de una ejecución pendiente del cliente que llama; la de otro cliente se informa como no encontrada. Una aprobada, rechazada o vencida devuelve ese estado, y la rechazada además el motivo |
| Aprobación      | `wait_for_approval`       | read                                   | Espera, sin sondeo, hasta que se decide una ejecución pendiente del cliente que llama o transcurre `timeout_secs` (por defecto 60, de 1 a 120). Devuelve `approved`, `rejected` (con el motivo), `expired`, `still_pending` o `not_found`; la solicitud de otro cliente se informa como no encontrada |
| Aprobación      | `approve_execution`       | —                                      | Siempre se deniega por MCP. Una persona aprueba en DBFlux                                                            |
| Aprobación      | `reject_execution`        | —                                      | Siempre se deniega por MCP. Una persona rechaza en DBFlux                                                            |
| Auditoría       | `query_audit_logs`        | read                                   | Busca y filtra el audit trail del propio cliente que llama (límite por defecto 100, máximo 1000)                      |
| Auditoría       | `get_audit_entry`         | read                                   | Obtiene por ID una entrada del audit log del cliente que llama; la de otro actor se informa como no encontrada        |
| Auditoría       | `export_audit_logs`       | read                                   | Descarga como CSV o JSON las entradas del audit log del cliente que llama (límite por defecto 100, máximo 1000)       |

Las tools de auditoría solo ven los eventos del propio cliente que llama. `query_audit_logs` y `export_audit_logs` fuerzan el filtro de actor al id del cliente que llama (un argumento `actor_id` se ignora), y `get_audit_entry` informa como no encontrada una entrada registrada para otro actor. `limit` vale 100 por defecto y se limita a 1000, tanto en la consulta como en la exportación.

Las secciones raíz son los tipos de objeto que declara el driver y que se muestran en la raíz de una conexión, expuestos por la misma costura que usa la barra lateral. Una conexión que no anuncia `DriverCapabilities::ROOT_SECTIONS` no declara ninguna, y ambas herramientas de listado responden con un error en lugar de una lista vacía. Los ids de sección, de acción y de elemento provienen de la declaración de la propia conexión: un par que la declaración no incluye, o un elemento que el listado de la sección nunca muestra, se rechaza como parámetro inválido antes de ejecutar cualquier acción. Probar que un elemento figura en el listado lee ese listado, así que solo ocurre antes de la decisión de política para un cliente al que ya se le permite listar los elementos de esa sección; a cualquier otro se le rechaza dentro de la llamada autorizada, donde una denegación no puede notar la diferencia. El recorrido lee como máximo 100 páginas: un elemento que encuentra queda verificado sea cual sea la longitud del listado, y solo se rechaza el que no encontró quedando otra página sin leer, con un error que dice que el elemento no se pudo verificar y que no se ejecutó ninguna acción. Ese elemento nunca se informa como inexistente. La clasificación de una acción pertenece al driver que la declara, y por eso `run_root_section_action` no tiene una clase fija: el motor de políticas, el flujo de aprobación y la fila de auditoría ven la clase que el driver declaró, y una acción por encima de `read` en un perfil de solo lectura se rechaza con `connection_read_only`. Las políticas integradas incluyen estas tres herramientas, así que un rol de solo lectura puede listar secciones y ejecutar únicamente las acciones declaradas como lectura.

Cuando el driver hace fallar una llamada a `select_data`, `count_records`, `aggregate_data` o `describe_object` y la tabla o colección no figura en los metadatos de esquema de la base de datos o del esquema consultado, el error indica dónde se buscó el nombre y lista los nombres listados más parecidos. Dice "is not listed" (no figura), porque la tabla puede no existir o la conexión puede no tener acceso a ella. Si la llamada no pasó `database` y el servidor lista más de una base de datos, el error agrega que la tabla puede estar en otra. Para tablas, no para colecciones, `count_records`, `aggregate_data` y `select_data` donde no se revisa antes de ejecutarse (ver abajo) hacen lo mismo con una columna nombrada en `where` u `order_by`. Una sugerencia solo incluye los nombres que el cliente tiene permitido listar: los nombres de tablas requieren `list_tables`, los de columnas requieren `describe_object` y los datos de bases de datos requieren `list_databases`. El texto de error del driver se conserva al final. La búsqueda solo se ejecuta después de que el driver hace fallar la llamada, y los drivers que no exponen estos metadatos devuelven el error original.

`select_data`, en cambio, revisa sus columnas antes de ejecutarse en los motores que leen un identificador entre comillas desconocido como un texto: SQLite y Turso, donde una columna mal escrita no devuelve filas en lugar de un error. En una tabla relacional, y en toda llamada con `joins`, cada nombre de `columns`, `where` u `order_by` sin calificar o calificado con su tabla se compara con los metadatos de columnas de la tabla, sean cuales sean sus caracteres, y solo las letras ASCII se igualan sin distinguir mayúsculas, como hace SQLite. Una columna que no figura se rechaza con la misma sugerencia, seguida de "The query was not run.", y no se ejecuta nada. Los nombres de tablas y vistas se resuelven sin distinguir mayúsculas ASCII, y cuentan como listadas las columnas generadas, las columnas ocultas de las tablas virtuales y `rowid`, `oid` y `_rowid_` donde el motor los acepta. Sin `describe_object` el rechazo no nombra ninguna otra columna. La revisión se omite, y la llamada se ejecuta como antes, cuando el driver no tiene metadatos de columnas para la tabla, y no se revisan las rutas anidadas ni los nombres calificados con otra tabla, porque el motor los rechaza. Cuesta una consulta de columnas por cada tabla de la que la llamada nombra una columna. PostgreSQL, MySQL, MariaDB, SQL Server, ClickHouse, Trino, Presto y Redshift fallan ante una columna desconocida, así que sus llamadas se ejecutan sin revisión y un fallo recibe la sugerencia descrita arriba.

Una pseudocolumna que el driver declara para la tabla, como `rowid` de SQLite, `_rowid` de MySQL o `ctid` y `xmin` de PostgreSQL, cuenta como listada y nunca se sugiere. Una llamada sin `joins` cuyo `columns` nombra una se ejecuta como un SELECT generado, igual que un join, así que el valor se devuelve: PostgreSQL devuelve `ctid` como un texto del tipo `(0,1)` y sus otras columnas de sistema como enteros. Ese SELECT acepta menos que una llamada normal: solo los operadores de `where` que acepta un join, identificadores ASCII simples, cada columna una vez y `asc` o `desc` como dirección de orden. En los motores que no se revisan antes de ejecutar, encontrar la pseudocolumna cuesta una consulta de columnas, que solo se hace cuando una entrada de `columns` falta en las filas que leyó la llamada.

Tools diferidas (rechazadas explícitamente en tiempo de solicitud en v1):

- `estimate_query_cost`
- `get_execution_status`

### Gráficos guardados

Un gráfico guardado pertenece a una conexión. Todas las tools de gráficos reciben `connection_id`, así que se aplica la policy de esa conexión, y un gráfico de otra conexión se responde igual que uno inexistente.

- **Solo consultas de lectura.** Un gráfico vuelve a ejecutar su consulta en cada actualización, así que `create_saved_chart` y `update_saved_chart` rechazan una consulta que no se clasifique como `metadata` o `read` en el lenguaje de consultas de la conexión. No se guarda nada.
- **Las columnas son índices.** `x_column` e `y_columns` son posiciones, desde cero, en el resultado de la consulta. `y_columns` nombra cada columna una sola vez y no incluye `x_column`.
- **Versiones.** `update_saved_chart` y `delete_saved_chart` reciben `base_version`, el `updated_at` que tenía el gráfico cuando se leyó. Si el gráfico cambió desde entonces, por ejemplo en la app, la llamada se rechaza. Vuelve a leerlo y reintenta.
- **Otros orígenes.** Los gráficos sobre una colección o una métrica se pueden listar, leer, eliminar y renombrar. Solo los gráficos de consulta se pueden crear o redefinir.
- **Servidor headless.** No tiene interfaz para mostrar gráficos, así que no lista ni ejecuta estas tools.

## 5. Clases de ejecución

Las policies controlan las tools en dos niveles: el tool ID en sí y la
clasificación de ejecución. Una policy lista las tools que cubre y le da a cada
clase de ejecución una decisión:

| Decisión | Qué pasa con una llamada de esa clase                                                                   |
| -------- | ------------------------------------------------------------------------------------------------------- |
| Allow    | Se ejecuta de inmediato                                                                                 |
| Ask      | Espera a una persona: la llamada se encola como ejecución pendiente y solo se ejecuta después de aprobarse |
| Deny     | Se rechaza                                                                                              |

| Clase               | Qué cubre                                                                         |
| ------------------- | --------------------------------------------------------------------------------- |
| `metadata`          | Inspección de schema — listar bases de datos, tablas y describir objetos          |
| `read`              | Ejecutar queries de solo lectura, obtener datos y previews de solo lectura        |
| `write`             | Insertar, actualizar o ejecutar scripts que modifican datos                       |
| `destructive`       | DELETE, DROP, TRUNCATE y otras operaciones irreversibles                          |
| `admin_safe`        | Operaciones DDL seguras como cambios de schema aditivos y creación de índices     |
| `admin`             | Operaciones DDL riesgosas, export de audit y acciones privilegiadas               |
| `admin_destructive` | Operaciones admin irreversibles, como eliminar objetos de schema                  |

`metadata` y `read` solo leen. Las otras cinco clases modifican datos o schema y
más abajo se llaman clases que modifican datos.

Toda sentencia que elimina filas o documentos almacenados es `destructive`, nunca `write`: el `DELETE` de SQL (también dentro de una CTE o como acción de un `MERGE`) `deleteOne`, `deleteMany` y sus equivalentes de MongoDB, y los comandos de Redis `DEL`, `UNLINK`, `GETDEL`, `HDEL`, `HGETDEL`, `SREM`, `ZREM`, `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `LREM`, `LTRIM`, `XDEL`, `XDELEX`, `XTRIM`, `JSON.DEL`, `XACKDEL`, `JSON.CLEAR`, `JSON.ARRTRIM`, `TS.DEL`, `CF.DEL` y `JSON.FORGET`. Las extracciones de Redis como `LPOP`, `SPOP` y `ZPOPMIN` siguen siendo `write`. Una política que cubre `write` pero no `destructive`, como la política integrada Write, las deniega. SQL Server es más estricto: una sentencia que no empieza por `SELECT` o `WITH`, incluido un `DELETE` simple, se clasifica como `admin`.

### Cómo se combinan las policies

Un actor puede tener varias policies en una conexión, directamente y a través de
roles. Solo participan las policies que listan la tool pedida, y entre ellas gana
la decisión más permisiva: Allow sobre Ask sobre Deny. Las policies otorgan
acceso; un Deny es la ausencia de un permiso, no un veto. Por eso, una policy que
pide aprobación para una clase no frena a un actor al que otra policy asignada ya
le permite ejecutar esa clase. Para que una clase espere aprobación, asegúrate de
que ninguna otra policy asignada al actor la permita.

### El flujo de aprobación

1. El agente llama a una tool cuya clase la policy decide como Ask. El servidor
   encola la llamada como ejecución pendiente, registra un evento de auditoría
   `mcp_authorize` con outcome `pending` y responde con un resultado normal, no un error, cuyo
   contenido estructurado es `{"code": "approval_required", "status": "pending", "pending_id": "...", "wait_tool": "wait_for_approval", ...}` y cuyo texto indica al agente qué hacer.
2. Una persona aprueba o rechaza la llamada en DBFlux (**Workspace → Pending
   Approvals**). El servidor y la app comparten la cola a través de
   `dbflux.db`, así que una llamada encolada por `dbflux mcp` aparece en la app.
3. El agente llama a `wait_for_approval` con el `pending_id`. Relee la cola compartida
   aproximadamente una vez por segundo, como máximo `timeout_secs` (por defecto 60,
   máximo 120), y devuelve `approved`, `rejected`, `expired` o `still_pending`; con
   `still_pending` el agente vuelve a llamarla. Una llamada en espera no bloquea
   otras llamadas de la misma sesión.
4. Tras `approved`, el agente vuelve a llamar a la misma tool con los mismos argumentos. El
   servidor encuentra la aprobación que coincide con el actor, la conexión, la
   tool y los argumentos, la consume y ejecuta la llamada. El evento
   `mcp_authorize` de esa llamada tiene outcome `success` y nombra la aprobación
   en `details_json.pending_execution_id`.

Una aprobación ejecuta una llamada. Repetir la llamada otra vez encola una nueva
solicitud, igual que cambiar cualquier argumento. Una llamada rechazada nunca se
ejecuta. Una aprobación vence 24 horas después de encolarse la llamada.

La cola de aprobaciones tiene un tope por actor. Solicitar una llamada idéntica (mismo actor, conexión, tool y argumentos) a una que ya está pendiente y sin vencer devuelve esa entrada pendiente en lugar de crear otra. Un actor puede tener como máximo 20 aprobaciones pendientes y sin vencer; la solicitud distinta número 21 se deniega con un error cuyo mensaje indica que se alcanzó el límite por actor de 20 aprobaciones pendientes y que hay que resolver las existentes o esperar a que venzan. En la ruta de política Ask, la denegación se audita como un evento `mcp_authorize` con outcome `failure`. Una llamada explícita a `request_execution` que alcanza el límite se audita como un evento `mcp_tool_execute_failed` con outcome `failure`. Las entradas vencidas no cuentan para el límite. El tope y la deduplicación los aplica cada runtime contra el `dbflux.db` compartido y no son atómicos entre runtimes: dos runtimes que lean la cola al mismo tiempo pueden añadir ambos una entrada, así que un actor puede superar brevemente las 20 aprobaciones pendientes o tener entradas duplicadas.

`wait_for_approval` devuelve `next_action`: `repeat_identical_call` para `approved`,
`do_not_retry` para `rejected` y `expired`, y `call_wait_for_approval_again` para
`still_pending`. `get_pending_execution` informa del mismo estado real (`approved`,
`rejected`, `expired`) en lugar de no encontrada, pero los agentes deben preferir
`wait_for_approval` al sondeo.

Un agente que puede ejecutar un comando en segundo plano puede vigilar la cola en lugar de llamar a `wait_for_approval`. El resultado `approval_required` incluye `watch_command`, un `<dbflux> mcp approvals watch --pending-id <id>` listo para ejecutar. Lee el mismo `dbflux.db` aproximadamente una vez por segundo, imprime exactamente una línea JSON `{"event": "approved" | "rejected" | "expired" | "not_found", "pending_id": ..., "tool_id": ..., "actor_id": ..., "connection_id": ..., "reason": ...}` (`reason` solo en un rechazo que lo tenga) y termina con código `0`; `not_found` termina con `1`. Con `--timeout <secs>` imprime `{"event": "still_pending", "pending_id": ...}` y termina con `124` si nadie decidió a tiempo. Sin `--pending-id` emite una línea por evento (`pending`, `approved`, `rejected`, `expired`) hasta `--timeout` (código `0`) o indefinidamente, incluidas las solicitudes ya pendientes al arrancar; `--client-id <id>` conserva solo las solicitudes de ese actor. El modo stream informa una decisión solo para una solicitud que ya anunció como `pending`: una solicitud creada y decidida dentro de un mismo sondeo (alrededor de un segundo) no produce ninguna línea, así que para seguir una solicitud concreta usa `--pending-id`. Cada línea se vacía (flush) de inmediato. Si no se puede abrir `dbflux.db`, el comando escribe un error en stderr y termina con un código distinto de cero. `dbflux mcp approvals watch --help` lista los eventos y los códigos de salida.

Tras un rechazo, `wait_for_approval` y `get_pending_execution` devuelven `status: "rejected"` y un
campo `reason` con el texto que la persona escribió al rechazar, recortado y
limitado a 500 caracteres, o `null` si no escribió ninguno. El mismo motivo queda
registrado en el evento de auditoría `mcp_reject_execution`.

`request_execution` encola una llamada de forma explícita, con el mismo resultado
que llamar a la tool bajo Ask. `request_execution`, `list_pending_executions`,
`get_pending_execution` y `wait_for_approval` solo crean o leen entradas de la cola, así que bajo Ask
se ejecutan sin encolarse ellas mismas.

Los clientes MCP nunca pueden aprobar ni rechazar: `approve_execution` y
`reject_execution` se deniegan por MCP diga lo que diga la policy, con el código
de error `self_approval_forbidden`, y cada intento se audita. Solo una persona
resuelve las ejecuciones pendientes, en la UI de DBFlux.

### Los scripts de lectura se ejecutan en solo lectura

`execute_script` deriva su clase del cuerpo del script. El cuerpo se clasifica según el lenguaje de consultas de la conexión que lo ejecuta, sea cual sea la extensión del archivo. El script se ejecuta en la misma conexión que lo clasificó. Si esa conexión no se puede abrir, no se ejecuta nada: el script se clasifica solo según el lenguaje del perfil, la política y las aprobaciones se siguen aplicando a esa clase, el error de conexión solo se devuelve a un cliente autorizado a ejecutarlo y el intento se audita como un evento `execute_script`. Una aprobación encolada así solo cubre una ejecución que la conexión clasifique igual. Un script clasificado
`read` o `metadata` se ejecuta con aplicación de solo lectura: el driver lo
ejecuta en una sesión donde la propia base de datos rechaza la modificación de
datos (en MongoDB y Redis la rechaza DBFlux, como muestra la tabla), y la llamada se gobierna y se audita como `read` o `metadata`.

| Driver               | Cómo la sesión queda en solo lectura                                                                                                                                                                    |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| PostgreSQL, Redshift | `BEGIN READ ONLY`, revertida al terminar                                                                                                                                                                |
| MySQL, MariaDB       | `START TRANSACTION READ ONLY`, revertida al terminar. Un script con un comentario ejecutable (`/*! */`, `/*M! */`) o `INTO`, o que se ejecuta cuando puede haber una transacción o un bloqueo de `LOCK TABLES` abierto, no se ejecuta en solo lectura y se gobierna como `write` |
| SQLite               | `PRAGMA query_only`                                                                                                                                                                                     |
| ClickHouse           | El ajuste por petición `readonly = 2`                                                                                                                                                                   |
| MongoDB              | MongoDB no tiene sesión de solo lectura, así que DBFlux la aplica por operación: cada operación se clasifica antes de enviarse y se rechaza por encima de la clase del script (`read` o `metadata`), incluidos `runCommand`, `adminCommand` y un `aggregate` con una etapa `$out` o `$merge`. Se rechazan los change streams y las operaciones que DBFlux no reconoce |
| Redis                | Redis no tiene sesión de solo lectura, así que DBFlux compara el único comando que envía el script con los flags que el servidor informa para él en `COMMAND INFO`, antes de enviarlo. El comando solo se ejecuta si el servidor lo marca `readonly` (o es `PING`, `ECHO`, `TIME` o `INFO`) y no informa ningún flag que indique un efecto secundario, como `write`, `admin`, `blocking`, `pubsub` o `may_replicate`. Los comandos con subcomandos, como `CONFIG` u `OBJECT`, se juzgan por el subcomando, lo que requiere Redis 7 o posterior. Se rechazan las transacciones, `SELECT`, las suscripciones, todos los comandos de script (`EVAL`, `EVALSHA`, `FCALL` y sus formas `_RO`), `PFCOUNT`, los comandos de módulos, los comandos que el servidor no describe y `SRANDMEMBER`, `HRANDFIELD` o `ZRANDMEMBER` con un conteo negativo. Esto protege los datos, no la disponibilidad: las lecturas costosas como `KEYS *` se siguen ejecutando, y DBFlux no fija ningún tiempo máximo de lectura en Redis |

SQL Server, Turso, Trino, Presto, los drivers externos por IPC, DynamoDB, CloudWatch e
InfluxDB no pueden aplicar solo lectura, ni tampoco las conexiones a Redis
Cluster ni los servidores Redis que no responden a `COMMAND INFO`. En esas conexiones, y en
cualquier conexión cuya sesión ya tenga una transacción abierta, el script se
gobierna como `write`: se aplica la decisión de la policy para `write` (Allow,
Ask o Deny), y el audit registra `write`.

La base de datos detiene la modificación de datos en la sesión, salvo en las
tablas temporales, que una transacción de solo lectura en PostgreSQL y MySQL
todavía puede modificar, y no detiene las funciones con efectos externos, como `dblink_exec`, `COPY ... TO PROGRAM`,
`lo_export`, `pg_terminate_backend` y los advisory locks en PostgreSQL, o
`GET_LOCK` y las funciones definidas por el usuario en MySQL. Para un cliente
MCP de solo lectura, las credenciales de base de datos con privilegios mínimos
siguen siendo el límite real.

En SQL Server e InfluxDB la clase sale de una lectura léxica del texto que falla de forma cerrada. En SQL Server un lote es `read` solo si es una única sentencia `SELECT` o `WITH` sin otra palabra de sentencia, cláusula `INTO` ni función con efectos fuera de comentarios, cadenas y nombres entrecomillados, porque T-SQL no necesita `;` entre sentencias y ejecuta el resto del lote cuando falla una primera palabra desconocida: `EXPLAIN`, `DESC`, `DESCRIBE` y `SHOW` no son T-SQL y se clasifican por encima de `read`. En InfluxDB, `SELECT ... INTO`, cada sentencia de escritura o destructiva tras un `;` (las lecturas posteriores siguen siendo lecturas; decide la más peligrosa), el `to()` de Flux con cualquier grafía, un argumento `host:` y cualquier import de Flux fuera de una lista corta de paquetes puros se clasifican por encima de `read`. La comprobación no es un analizador: no ve qué hace un procedimiento al que se llama y también rechaza texto inofensivo, como una columna con nombre de palabra de sentencia. El rol de la base de datos sigue siendo el límite.

El auto-refresh del editor usa la misma aplicación. En una conexión cuyo driver
no puede aplicar solo lectura, el auto-refresh vuelve a Manual.

### Scripts que `execute_script` no puede ejecutar

`execute_script` solo ejecuta scripts escritos en un lenguaje de consultas de
base de datos. Un script Lua, Python o Bash guardado aparece en `list_scripts` y
se puede leer con `get_script`, pero `execute_script` lo rechaza con "Script
language not supported for execution (only database queries)" y no se ejecuta
nada. Ejecute esos scripts desde el editor de DBFlux.

### Los ajustes de seguridad del editor no se aplican

Los ajustes de consultas peligrosas (**Confirm dangerous queries**, **Require
WHERE for DELETE/UPDATE** y **Always require preview**) pertenecen al editor de
DBFlux. El servidor MCP no los lee, ni en el nivel General, ni como override por
driver, ni como override por conexión. Una llamada MCP solo está controlada por
las policies y el flujo de aprobación descritos arriba: para que las sentencias
destructivas esperen a una persona, configure la decisión de la policy para
`destructive` (o `admin_destructive`) como Ask o Deny.

### Conexiones de solo lectura

Cuando el perfil de una conexión tiene **Solo lectura** activado en el Connection Manager, toda llamada por encima de la clase `read` en esa conexión se deniega con el código de error `connection_read_only`. La comprobación se hace antes de las políticas, así que ninguna política, rol ni aprobación puede permitir la llamada: `request_execution` se deniega, y una llamada aprobada antes de activar el ajuste se deniega cuando se repite. Cada denegación queda registrada como un evento de auditoría `mcp_authorize` con resultado `failure`.

`execute_script` gobierna un script de lectura como `write` en un driver que no puede imponer solo lectura, como se describe arriba, así que en una conexión de solo lectura con ese driver también se deniega. `select_data`, `count_records` y las demás herramientas de lectura se siguen ejecutando.

El servidor MCP lee el ajuste de `dbflux.db` en cada llamada, así que un cambio hecho en la GUI se aplica a la siguiente llamada sin reiniciar el servidor. Si el servidor no puede leer el archivo, trata la conexión como de solo lectura.

### Reglas de seguridad del entorno

El entorno de una conexión puede llevar una regla de seguridad, y la conexión
puede añadir una propia más estricta (ver
[Entornos y reglas de seguridad](ENVIRONMENTS.md)). El servidor la comprueba en
cada llamada, justo después de la comprobación de solo lectura y antes de las
políticas. Las llamadas de lectura y de metadatos nunca se ven afectadas. Para una
llamada por encima de la clase `read`:

| Regla | Qué recibe la llamada |
|-------|-----------------------|
| **Solo lectura**, o **Bloquear operaciones destructivas** en una llamada `destructive`, `admin` o `admin_destructive` | Se deniega con el código de error `environment_rule_refused`. |
| **Exigir confirmación escrita** | Se deniega con el código de error `environment_requires_typed_confirmation`: un cliente MCP no puede escribir una confirmación. |
| **Exigir aprobación** | Pasa a la aprobación descrita arriba aunque la política permitiera la llamada. Solo se ejecuta cuando una persona la aprueba y el agente repite la misma llamada. |
| **Solo advertir** | Se permite. La advertencia queda registrada en el evento de auditoría. |

La regla del entorno nunca relaja un rol ni una política: una llamada que las
políticas deniegan sigue denegada. Cada denegación es un evento de auditoría
`mcp_authorize` con resultado `failure`; una aprobación forzada y una advertencia
registran `environment_decision` (`require_approval` o `warn`) en `details_json`
junto con el entorno. Igual que **Solo lectura**, la regla se lee de `dbflux.db` en
cada llamada, así que un cambio se aplica a la siguiente llamada. Una aprobación
cubre exactamente esa llamada y sus argumentos. Las aprobaciones se guardan en
`dbflux.db` y sobreviven a un reinicio; vencen 24 horas después de encolarse la
llamada, y cuando `dbflux.db` no se puede abrir la cola pasa a memoria y sus
aprobaciones se pierden al cerrar el proceso.

### Cancelar una llamada a una tool

Cuando el cliente MCP cancela una petición (`notifications/cancelled`), el servidor detiene la llamada hasta donde la base de datos lo permite, y nunca responde que detuvo un trabajo que sigue en ejecución:

- **Aún no se envió nada.** Una llamada cancelada antes de que su sentencia llegue a la base de datos no envía nada y responde `Cancelled before anything was sent to the database.`
- **Lecturas y metadatos.** La mayoría de las lecturas (`select_data`, `count_records`, las tools de esquema, `explain_query`) se ejecutan en la conexión que comparten todas las peticiones, con cualquier driver, así que cancelar podría detener la sentencia de otra petición: siguen hasta que la base de datos las termina y la llamada devuelve su resultado. Solo una lectura que se ejecuta en su propia sesión aislada (hoy DuckDB) se detiene con la cancelación de consultas del driver.
- **Escrituras, DDL, llamadas destructivas y scripts de escritura.** Una vez enviada la sentencia no hay vuelta atrás: la sentencia, y las sentencias restantes de la misma operación, se ejecutan hasta que la base de datos las termina, y la llamada devuelve su resultado.

Mientras la ventana de DBFlux está abierta, una llamada en ejecución aparece también en su panel de tareas en segundo plano, y el botón Cancelar de esa fila sigue las mismas reglas: una llamada que aún no envió nada se detiene, mientras que una llamada sobre una conexión compartida o después de su punto de no retorno responde que no se puede cancelar y muestra el motivo en la fila. La fila muestra **Cancelando** desde la solicitud hasta que el proceso informa qué logró la cancelación, incluso para una llamada que se negará a detener: una cancelación que rechaza (una conexión compartida, una llamada después de su punto de no retorno o una petición que no pudo entregar) devuelve la fila a **En ejecución** con ese motivo mientras la llamada continúa, y nunca muestra **Cancelada** mientras el trabajo sigue en ejecución.

Una llamada que falla sale sola del panel alrededor de un minuto después de terminar, como una que termina bien, para que los errores del agente no se acumulen ahí; la llamada queda en el registro de auditoría.

La fila es best effort. Aparece solo cuando la ventana abierta acepta el registro, que se envía en segundo plano, así que una llamada muy corta puede terminar antes de que aparezca su fila. En cualquier caso la llamada se ejecuta exactamente igual; solo falta la fila.

El servidor registra en el log el resultado de cada cancelación.

## 6. Policies y roles integrados

Se incluyen tres policies y tres roles como built-ins inmutables. Siempre están
presentes sin importar qué esté persistido en disco, y no pueden eliminarse ni
modificarse.

### Policies integradas

La lectura se permite por defecto y cada clase que modifica datos que otorga un
built-in pide aprobación.

| ID                  | Allow          | Ask                                                      | Scope                                                                                                                              |
| ------------------- | -------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `builtin/read-only` | metadata, read | —                                                        | Todas las tools de discovery + schema; tools de query y preview de solo lectura; listado/get de scripts; listado/get de gráficos guardados; tools de lectura de audit |
| `builtin/write`     | metadata, read | write                                                    | Todas las tools de solo lectura más los flujos de scripts con capacidad de write y de request/approval-submission; crear/actualizar gráficos guardados |
| `builtin/admin`     | metadata, read | write, destructive, admin_safe, admin, admin_destructive | Todas las tools canónicas excepto `approve_execution` y `reject_execution`                                                         |

Las clases que un built-in no lista se deniegan.

### Policies creadas antes de que existiera Ask

Antes de la decisión Ask, una policy solo podía permitir una clase, así que
permitir una clase que modifica datos nunca fue una elección explícita de
ejecutarla sin aprobación. La migración de almacenamiento que introdujo Ask
(`034_cfg_tool_policy_approval_classes`) reescribe las policies personalizadas
existentes en consecuencia: una clase que modifica datos y estaba permitida pasa
a Ask, una clase `metadata` o `read` permitida sigue en Allow y una clase que no
estaba permitida sigue en Deny. Para que un agente vuelva a ejecutar llamadas que
modifican datos sin aprobación, elige **Permitir todo sin aprobación** en la
policy.

### Roles integrados

Hay tres roles integrados: `builtin/read-only`, `builtin/write` y
`builtin/admin`. A cada uno se le asigna la policy con el mismo ID.

Los built-ins se inyectan al arranque tanto en la app GUI (`AppState`) como en
el servidor MCP (a través de los loops `builtin_policies()` / `builtin_roles()`
en `dbflux_mcp_server::governance`). Nunca se escriben en disco. Cualquier
intento de eliminar un built-in devuelve un error.

Para la mayoría de las integraciones, asigna `builtin/read-only` para empezar y
escala a `builtin/write` o a una policy personalizada solo cuando el acceso de
escritura sea explícitamente necesario.

## 7. Configuración del operador en la GUI de DBFlux

Configura la governance en la GUI de DBFlux antes de arrancar el servidor MCP.

1. **Settings → MCP → pestaña Clients**
   - Registra cada agente de IA como trusted client (`client_id` estable, nombre
     legible, issuer opcional).
   - Marca los clients como activos. Los clients inactivos se deniegan en el
     primer gate de autorización.

2. **Settings → MCP → pestaña Roles**
   - Los roles integrados (`Read Only`, `Write`, `Admin`) aparecen arriba y no
     se pueden eliminar.
   - Crea roles personalizados combinando múltiples policies con el dropdown
     multi-select.

3. **Settings → MCP → pestaña Policies**
   - Las policies integradas aparecen arriba y no se pueden modificar.
   - Crea policies personalizadas eligiendo tools y decidiendo Allow, Ask o
     Deny para cada clase de ejecución. Con el teclado, `enter` en una fila de
     clase pasa a la decisión siguiente.
   - **Permitir todo sin aprobación** pone en Allow todas las clases que
     modifican datos. El agente podrá entonces ejecutar cualquier llamada que
     modifique datos, incluido `DROP DATABASE`, sin preguntar.

4. **Connection Manager → pestaña MCP**
   - Habilita MCP para la conexión objetivo.
   - Selecciona el actor (trusted client), el role y/o la policy para esta
     conexión desde los dropdowns ya poblados.

5. **Workspace → Pending Approvals**
   - Revisa y aprueba o rechaza las llamadas que una policy envió a aprobación.
     Es el único lugar donde se resuelven las ejecuciones pendientes.
   - Una llamada en espera también aparece en el centro de notificaciones de la
     campana de la barra de título, que lleva el badge de acento mientras haya
     una esperando. **Revisar** en su fila abre esta pestaña en esa llamada; el
     popover nunca aprueba ni rechaza.
   - `j` / `k` recorren las llamadas pendientes, `a` aprueba la seleccionada y
     `r` la rechaza. Una llamada aprobada se ejecuta cuando el agente la repite
     con los mismos argumentos. Cada decisión se escribe en el audit log.
   - El campo de motivo del pie se envía al agente al rechazar. Mientras tiene el
     foco, `r` y `a` escriben texto en lugar de decidir. Se vacía tras cada
     decisión.

6. **Workspace → Audit**
   - Filtra por actor/tool/decisión/rango de tiempo y exporta CSV/JSON.

El servidor MCP lee esta configuración desde disco al arrancar. Si cambias la
configuración de governance en la GUI mientras el servidor está corriendo,
reinícialo para que tome la nueva configuración.

## 8. Archivos y rutas persistidas

DBFlux persiste todo su estado en una única base de datos SQLite unificada y
unos pocos directorios de soporte. Las rutas se resuelven con `dirs` (`XDG_*` en
Linux, `~/Library` en macOS).

Valores por defecto típicos en Linux:

| Ruta                              | Contenido                                                                                                       |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `~/.local/share/dbflux/dbflux.db` | Base de datos unificada: profiles, auth, SSH tunnels, governance, audit events, history, sessions, estado de UI |
| `~/.local/share/dbflux/sessions/` | Archivos de scratch y shadow conservados para restaurar y recuperar la sesión |
| `~/.local/share/dbflux/scripts/`  | Directorio de scripts creados por el usuario                                                                    |

La base de datos `dbflux.db` contiene todas las tablas de dominio bajo schemas
con prefijo:

- `cfg_*` — config (profiles, auth, governance, services, hooks, drivers)
- `st_*` — state (sessions, query history, estado de UI, saved queries)
- `aud_audit_events` — audit log unificado (eventos MCP, eventos de query,
  conexiones, hooks, scripts)
- `sys_*` — system (migrations, tracking de legacy import)

Las policies y roles integrados se sintetizan al arrancar y nunca se escriben en
disco.

Importante para tests: no uses directorios reales del usuario. Pasa
`--config-dir` al binario o define `HOME`/`XDG_CONFIG_HOME`/`XDG_DATA_HOME` a
rutas temporales para ejecuciones aisladas. El helper
`dbflux_audit::temp_sqlite_path(name)` genera rutas aisladas para tests de
audit.

## 9. Patrón de integración en Rust

### En proceso (app GUI, `AppState`)

```rust
// Register a trusted client
state.upsert_mcp_trusted_client(TrustedClientDto {
    id: "agent-a".into(),
    name: "Agent A".into(),
    issuer: None,
    active: true,
})?;

// Assign a built-in role to the agent on a connection
state.save_mcp_connection_policy_assignment(ConnectionPolicyAssignmentDto {
    connection_id: connection_id.to_string(),
    assignments: vec![ConnectionPolicyAssignment {
        actor_id: "agent-a".into(),
        role_ids: vec!["builtin/read-only".into()],
        policy_ids: vec![],
    }],
})?;
```

### Comprobar IDs de built-ins antes de eliminar

```rust
if dbflux_mcp::is_builtin(id) {
    // built-ins cannot be modified or deleted
}
```

### Llamada de autorización (usada internamente por el servidor MCP)

```rust
use dbflux_mcp::server::authorization::{AuthorizationRequest, authorize_request};

let outcome = authorize_request(
    &amp;trusted_clients,
    &amp;policy_engine,
    &amp;audit_service,
    &amp;AuthorizationRequest {
        identity: RequestIdentity { client_id: "agent-a".into(), issuer: None },
        connection_id: connection_id.to_string(),
        tool_id: "select_data".to_string(),
        classification: ExecutionClassification::Read,
        mcp_enabled_for_connection: true,
        read_only_connection: false,
        correlation_id: None,
    },
    now_epoch_ms(),
)?;

if !outcome.allowed {
    // deny_code and deny_reason explain why
}
```

`authorize_request` no tiene cola de aprobación: una decisión Ask vuelve como no
permitida con `deny_code == Some("approval_required")`. El servidor MCP llama en
su lugar a `McpRuntime::authorize_with_approval_mut`, que pasa los argumentos de
la llamada para que una decisión Ask se encole, o consume una aprobación que
coincide y deja ejecutar la llamada.

## 10. Checklist de integración

Antes de apuntar un cliente de IA al servidor MCP:

- [ ] `dbflux` compilado con soporte MCP (habilitado por defecto, o con
  `--features mcp`)
- [ ] Trusted client registrado y activo en la GUI de DBFlux
- [ ] `--client-id` pasado al binario coincide con el client registrado
- [ ] La conexión objetivo tiene MCP habilitado
- [ ] El actor tiene una policy assignment en esa conexión
- [ ] La policy cubre las tools que usará el agente
- [ ] Las clases que necesitan aprobación están en Ask, y alguien atiende
  Pending Approvals mientras el agente trabaja

## 11. Higiene de tests

Para evitar contaminar las máquinas de desarrollo durante los tests:

- Pasa `--config-dir` a un directorio temporal o define
  `HOME`/`XDG_CONFIG_HOME`/`XDG_DATA_HOME`.
- Usa rutas SQLite temporales para tests de audit.
- No leas/escribas `~/.config/dbflux` ni `~/.local/share/dbflux` en código de
  test.
- Las policies y roles integrados están disponibles sin ninguna configuración
  previa — no los insertes manualmente en fixtures de test.
- El helper `dbflux_audit::temp_sqlite_path(name)` genera una ruta aislada para
  cada test.

## 12. Solución de problemas

### El servidor se cierra inmediatamente

- Falta el argumento `--client-id`.
- El directorio de configuración es inaccesible o no se puede crear.

### La solicitud se deniega como no confiable

- Verifica que el client exista y esté activo en la lista de trusted clients.
- Verifica que `--client-id` coincida exactamente con el `id` registrado
  (sensible a mayúsculas/minúsculas).

### La solicitud se deniega porque la conexión no tiene MCP habilitado

- Habilita MCP en la configuración de governance de la conexión objetivo
  (Connection Manager → pestaña MCP).
- O define `mcp_enabled_by_default: true` en la configuración si quieres que
  todas las conexiones estén habilitadas.

### Solicitud denegada porque la conexión es de solo lectura

- El perfil de la conexión tiene **Solo lectura** activado (Connection Manager → pestaña Main → Seguridad). En ella solo se ejecutan llamadas `metadata` y `read`, digan lo que digan las políticas.
- Desactiva el ajuste para volver a permitir escrituras. La siguiente llamada ve el cambio.

### Solicitud denegada por la regla del entorno

- El código de error es `environment_rule_refused` o `environment_requires_typed_confirmation`. El entorno de la conexión (o la propia regla de seguridad de la conexión) es **Solo lectura**, bloquea las operaciones destructivas o exige confirmación escrita.
- Cambia la regla en **Settings → Entornos** o en el Connection Manager. La siguiente llamada ve el cambio. Ver Reglas de seguridad del entorno, arriba.

### Policy denegada

- Confirma que el actor tiene una assignment en el scope de esa conexión.
- Confirma que el tool ID está en las tools permitidas de la policy asignada.
- Confirma que la policy decide la clase de ejecución como Allow o Ask, no Deny.
- Si usas `builtin/read-only`, las tools de write (`create_script`, etc.) quedan
  excluidas por diseño.

### La llamada responde con `approval_required`

- La policy decide la clase de la llamada como Ask. Es un resultado normal, no un
  error: la llamada no se ejecutó. Aprueba la ejecución pendiente indicada por
  `pending_id` en **Workspace → Pending Approvals**; el agente lo sabe mediante
  `wait_for_approval` y repite la llamada con los mismos argumentos.
- Repetir la llamada con otros argumentos encola una nueva solicitud en lugar de
  usar la aprobación.
- Un agente no puede aprobar sus propias llamadas: `approve_execution` y
  `reject_execution` siempre se deniegan por MCP (`self_approval_forbidden`).

### La exportación de audit no muestra eventos

- Verifica que los filtros (`actor_id`, `tool_id`, rango de tiempo, decisión) no
  sean demasiado restrictivos.
- `export_audit_logs` está clasificada con la clase de ejecución `read`.

### No se puede eliminar una policy o un role

- Los IDs integrados (`builtin/read-only`, `builtin/write`, `builtin/admin`) no
  se pueden eliminar.
- Crea una policy personalizada con un ID distinto si necesitas una variante
  modificable.

### La configuración cambió en la GUI pero el servidor sigue usando los valores anteriores

- Reinicia el proceso del servidor MCP. La governance se carga desde disco una
  sola vez, al arrancar.
