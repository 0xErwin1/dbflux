# Especificación del protocolo Driver RPC

Este documento define cómo DBFlux descubre, lanza y se comunica con servicios
RPC a través de IPC local.

DBFlux ahora activa tres familias de servicios en runtime:

- `RpcServiceKind::Driver` -> drivers de base de datos en runtime
- `RpcServiceKind::AuthProvider` -> registros de auth-provider en runtime, en la
  app y en el servidor MCP
- `RpcServiceKind::SecretProvider` -> secret providers en runtime en el value
  resolver de cada conexión; ver
  [Secret Provider RPC Protocol](../SECRET_PROVIDER_RPC_PROTOCOL.md)

## Fuente de verdad

Para los servicios de driver activos, **el servicio es la fuente de verdad**
para:

- el tipo de driver (`DbKind`)
- los metadatos del driver (`DriverMetadataDto`: nombre, icon, category,
  capabilities, query language, etc.)
- la definición del formulario de conexión (`DriverFormDefDto`)

DBFlux guarda la configuración de lanzamiento en su services config respaldada
por SQLite. Los servicios RPC se crean y editan desde **Settings → RPC
Services**.

## Modelo de integración

Al arrancar la app, DBFlux carga los servicios RPC configurados desde
`~/.local/share/dbflux/dbflux.db`, y para cada servicio:

1. descubre el descriptor de servicio persistido, incluyendo `RpcServiceKind`
2. bifurca según `kind`
3. asegura que el servicio esté corriendo (lo inicia si es necesario)
4. realiza el handshake `Hello` específico de la familia
5. lee los metadatos en runtime desde el servicio
6. registra el servicio en runtime adaptado en el registro en memoria
   correspondiente

Si algún paso falla, ese servicio se omite sin abortar el arranque. Los fallos
de driver no rompen los auth providers, y los fallos de auth-provider no rompen
los drivers.

Comportamiento importante:

- La configuración de servicios se lee al arrancar. Reinicia DBFlux después de
  cambiar la configuración de servicios RPC.
- `socket_id` se usa tal cual (DBFlux no lo reescribe).
- La clave interna del registro es `rpc:<socket_id>`.

## Transporte

DBFlux usa sockets locales vía `interprocess`:

- **Linux**: sockets Unix de namespace abstracto (`\0name`)
- **macOS**: sockets Unix en `/tmp/`
- **Windows**: named pipes (`\\.\pipe\...`)

Los mensajes se enmarcan como:

- longitud little-endian de 4 bytes (`u32`)
- payload en postcard

Tamaño máximo de mensaje: `16 MiB`. Desde driver RPC v1.14, una respuesta de driver más grande se envía en fragmentos (ver **Respuestas más grandes** más abajo).

La limpieza de sockets es automática al salir/soltar el proceso (provista por
`interprocess`).

### Quién puede ser dueño del socket de un servicio

Los nombres de socket son predecibles y en Linux no tienen permisos de archivo, así que otro usuario local podría enlazar uno antes. En Linux y macOS, antes de escribir nada (incluido el token de autenticación), DBFlux le pregunta al kernel qué usuario es dueño del proceso que escucha en el socket. Si no es el usuario con el que corre DBFlux, o no se puede averiguar, DBFlux cierra la conexión con un error. Esto vale para las conexiones de drivers, auth providers, secret providers y app-control.

- Ejecuta un servicio iniciado externamente con el mismo usuario que DBFlux. Un servicio que corre como `root` o como cuenta de servicio se rechaza.
- Un socket activado por el gestor de servicios del sistema pertenece a `root` y se rechaza; usa una unidad de usuario.
- En Linux, un servicio cuyo proceso no es visible desde el namespace de PID de DBFlux (por ejemplo, DBFlux se ejecuta en un contenedor y el servicio no), o cuyo usuario no está mapeado en su namespace de usuario, no se puede identificar y se rechaza.
- Las named pipes de Windows no se comprueban.

## Configuración en runtime

Almacenamiento primario: `~/.local/share/dbflux/dbflux.db` (`cfg_services`,
`cfg_service_args`, `cfg_service_env`)

UI de settings: **Settings → RPC Services**

Notas:

- `socket_id` es obligatorio.
- `kind` soporta `driver` y `auth_provider`.
- `command` es opcional.
  - Si `command` se omite y `args` está vacío, DBFlux espera que el servicio ya
    esté corriendo.
  - Para `driver`, si `command` se omite y `args` no está vacío, DBFlux lanza
    `dbflux-driver-host`.
  - Para `auth_provider`, el lanzamiento gestionado requiere un `command`
    explícito; DBFlux no asume un binario host por defecto.
- `args`, `env` y `startup_timeout_ms` son opcionales.
- DBFlux deriva una clave interna de registro de drivers como `rpc:<socket_id>`.
- Solo los servicios `driver` se registran como drivers de base de datos.
- Los servicios `auth_provider` se registran únicamente en los registros de
  auth-provider y nunca reciben una identidad de driver `rpc:<socket_id>`.

## Contrato de handshake

DBFlux conecta y envía `Hello` primero.

La familia activa de la API driver RPC es `driver_rpc`. En el transporte driver
RPC dedicado actual, esa familia es implícita en el propio protocolo en lugar de
transmitirse por el cable durante `Hello`. La compatibilidad se hace cumplir
mediante el endpoint driver RPC más la versión mayor de protocolo seleccionada;
las versiones menores se negocian de forma determinista dentro de esa línea
mayor. Hasta v1.7 las versiones menores son aditivas; v1.8 es una corrección
del formato de wire que cambia cómo se codifican algunos payloads existentes, y
toda forma que se decodificaba antes es idéntica byte a byte (ver **Corrección
del formato de wire** más abajo). v1.9 vuelve a ser aditiva. v1.10 también es aditiva: añade dos variantes de solicitud y deja todos los payloads de v1.9 idénticos byte a byte (ver **Expresiones SQL de celda** más abajo). v1.11 es aditiva: añade una variante de solicitud y una de respuesta para el almacenamiento de objetos (ver **Almacenamiento de objetos** más abajo). v1.12 es aditiva: añade variantes a esos dos enums para el contenido de los objetos (ver **Contenido de objetos** más abajo). v1.13 es aditiva: añade una variante de solicitud y una de respuesta para los almacenes de secretos (ver **Almacenes de secretos** más abajo). v1.14 es aditiva: añade una variante de respuesta para las respuestas que no caben en un frame (ver **Respuestas más grandes** más abajo).

Solicitud del cliente:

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

La respuesta del servidor debe incluir:

- `selected_version`
- `capabilities`
- `driver_kind`
- `driver_metadata`
- `form_definition`

Ejemplo:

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

Si se solapan varias versiones menores compatibles, el host debe seleccionar la
versión menor mutua más alta.

Si no existe ninguna versión compatible, se devuelve
`DriverRpcErrorCode::VersionMismatch`.

Después de `Hello`, cada envelope de request y response debe usar la
`selected_version` negociada. Un peer que reciba un envelope post-handshake con
una versión distinta debe rechazarlo como version mismatch.

Límite de validación actual:

- DBFlux persiste metadatos de API family/version por servicio, para discovery y
  futuros seams en runtime.
- El handshake de driver en vivo actualmente valida las versiones de protocolo
  negociadas, pero no transmite ni revalida por separado el string de API family
  en el cable, porque el transporte driver RPC ya es específico de esa familia.

### Emisión de audit desde drivers (v1.2+)

Un driver que anuncia `DriverCapability::AuditEmit` (driver RPC ≥ 1.2) puede
escribir en el audit log del host enviando frames intermedios `EmitAuditEvent`
(`done=false`) durante cualquier ciclo de request/response. El host sanitiza
cada evento antes de persistirlo en `aud_audit_events`.

Categorías permitidas: `Connection`, `Query`, `System`. Todas las demás
categorías se descartan silenciosamente.

El host sobrescribe los campos de identidad (`actor_type` → `ExternalDriver`,
`actor_id`, `source_id`, `driver_id`, `correlation_id`) y el contexto de
conexión desde `AppState`, y trunca `details_json` al límite configurado. El
rate limiting se comparte con los auth providers: 100 eventos por 60 segundos
por `socket_id`; los eventos que exceden ese límite se descartan sin generar
error en la sesión. Los peers que negocian por debajo de v1.2 u omiten la
capability permanecen silenciosos. Ver [Audit § emisión de audit
externa](AUDIT.md) para el contrato completo de sanitización.

### Puerta de tamaño de lectura de clave-valor (v1.3+)

`KeyGetRequest` lleva `max_value_bytes: Option<u64>`, un límite superior
opcional sobre los bytes de valor que una llamada `KvGetKey` puede transferir.
`None` significa sin límite, que es también lo que obtiene un peer que negocie
por debajo de v1.3: el campo es aditivo y toma el valor `None` por defecto
cuando falta en la carga del wire, de modo que los drivers y hosts antiguos
siguen obteniendo el valor completo.

`KeyGetResult` lleva `load_state: KeyLoadState`, que informa si `value` es la
carga completa:

- `Loaded` — se obtuvo el valor completo. Es el valor por defecto cuando el
  campo falta en la carga del wire.
- `Truncated { returned_bytes, total_bytes }` — solo se obtuvo parte del valor
  (por ejemplo, un límite por ítem impuesto por el driver sobre un tipo de
  colección); `total_bytes` es el tamaño completo cuando el driver lo conoce.
- `TooLarge { size_bytes, limit_bytes }` — el valor no se obtuvo porque excede
  `max_value_bytes`; `value` queda vacío.

Ambos campos son campos de struct comunes con `#[serde(default)]` sobre tipos
de request/response existentes, no un nuevo flag de capability: ninguna
negociación de `Hello` los limita, y un driver que ignora `max_value_bytes`
simplemente siempre devuelve `Loaded`.

### Columnas de esquema en bloque (v1.4+)

`SchemaColumns { database, schema }` obtiene las columnas de todas las
relaciones de un esquema en una sola llamada y responde
`SchemaColumns { columns: Vec<SchemaColumnInfo> }`, donde cada entrada lleva su
`table_name` junto con el `ColumnInfo` habitual. El host despacha la solicitud
al seam `schema_columns` de la conexión, igual que `SchemaIndexes` y
`SchemaForeignKeys`.

A diferencia de los campos de v1.3, esta operación no es aditiva en el wire:
los frames se codifican con postcard, que etiqueta las variantes de enum con
un índice discriminante en varint, nunca con un nombre. Por eso
`SchemaColumns` se agrega después de la última variante de v1.3 tanto del enum
de requests como del de responses; insertarla a mitad del enum desplazaría el
índice de todas las variantes posteriores, y un peer que negoció v1.3
decodificaría esas variantes desplazadas como otras distintas y dejaría el
resto del frame sin decodificar, desincronizando el stream. Además, el cliente
la controla localmente: `IpcConnection::schema_columns` inspecciona la versión
seleccionada durante el `Hello` y devuelve `DbError::NotSupported` sin enviar
nada cuando la versión negociada es anterior a la 1.4, de modo que un host
antiguo jamás recibe la nueva variante. Los consumidores tratan ese error igual
que el default `NotSupported` del propio trait y vuelven a la carga por tabla
con `table_details`.

### Conteo de claves (v1.5+)

`KvKeyCount { keyspace }` pide la cantidad de claves de un keyspace (`None`
significa el keyspace actual de la sesión) y responde
`KvKeyCountResult { count }`. El host despacha la solicitud al seam
`KeyValueApi::key_count` de la conexión; un driver que no lo implementa
responde con el default `NotSupported` del trait, que llega al cliente como
`UnsupportedMethod`.

Ambas variantes se agregan después de la última variante de v1.4 de su enum,
por la razón de índices en el wire descrita arriba. El cliente también la
controla localmente de la misma forma: `IpcConnection::key_count` devuelve
`DbError::NotSupported` sin enviar nada cuando la versión negociada es
anterior a la 1.5. El explorador de claves trata ese error como "sin total" y
muestra solo el conteo de la página.

### Límite de filas de la solicitud (v1.6+)

`Execute` y `ExecuteWithHandle` pueden llevar `QueryRequestDto::limit`, el
límite de filas del editor. Un host las responde con
`ExecuteResultWithTruncation { result, rows_truncated }` y
`ExecuteWithHandleResultWithTruncation { handle_id, result, rows_truncated }`
en lugar de `ExecuteResult` y `ExecuteWithHandleResult`, porque
`QueryResultDto` no tiene lugar para la marca. `rows_truncated` es `true` solo
cuando el driver descartó filas para respetar el límite.

Ambas variantes de respuesta se agregan después de `KvKeyCountResult`, por la
razón de índices en el wire descrita arriba. Un host las envía en las llamadas
de ejecución solo en sesiones que negociaron exactamente v1.6; v1.7 las
reemplaza por las respuestas de conjuntos de resultados descritas abajo, y las
sesiones anteriores conservan las respuestas de v1.5. Consulta **Ejecución
protegida** más abajo para saber qué solicitudes llevan un límite.

### Conjuntos de resultados (v1.7+)

Un lote de sentencias o un procedimiento almacenado puede devolver varios
conjuntos de resultados, y cada uno puede omitir filas por su cuenta. Desde
v1.7 un host responde con todos los conjuntos de resultados en lugar de solo el
primero:

| Solicitud | Respuesta de v1.7 |
| --- | --- |
| `Execute` | `ExecuteResultSets { results }` |
| `ExecuteWithHandle` | `ExecuteWithHandleResultSets { handle_id, results }` |
| `BrowseTable`, `BrowseCollection`, `Explain`, `DescribeTable` | `BrowseResultSets { results }` |

`results` es un `QueryResultSetsDto { primary, additional }`. Cada entrada es
un `ResultSetDto { result, rows_truncated }`: `primary` es el primer conjunto
de resultados y `additional` contiene el resto en el orden en que el driver los
devolvió. `rows_truncated` es `true` solo cuando el driver descartó filas de
ese conjunto, así que un driver que nunca limita filas siempre envía `false`.

Las tres variantes se agregan después de
`ExecuteWithHandleResultWithTruncation`, por la razón de índices en el wire
descrita arriba. Un host las envía solo en sesiones que negociaron v1.7 o
posterior. Una sesión v1.6 conserva `ExecuteResultWithTruncation`,
`ExecuteWithHandleResultWithTruncation` y `BrowseResult`, y una sesión
anterior conserva las respuestas de v1.5; en esas sesiones solo el conjunto de
resultados principal cruza el wire. El cliente acepta todas las variantes sea
cual sea la versión negociada, así que un host nunca necesita saber con qué
build del cliente habla.

### Corrección del formato de wire (v1.8)

v1.8 no agrega ninguna variante de solicitud ni de respuesta. Cambia cómo se
codifican algunos payloads existentes, para que postcard pueda decodificar
todos los payloads que define el protocolo:

| Payload | Codificación de v1.8 |
| --- | --- |
| Documentos JSON: `filter`, `projection` y `sort` de `BrowseCollection` (`CollectionBrowseRequestDto`), `filter` de `CountCollection` (`CollectionCountRequestDto`), el filtro y la actualización de `UpdateDocument` (`DocumentUpdateDto`), los documentos de `InsertDocument` (`DocumentInsertDto`), el filtro de `DeleteDocument` (`DocumentDeleteDto`) y los valores de `metadata_extra` de `CrudResult` (`CrudResultDto`) | Texto JSON: un string de postcard con el JSON serializado, que se vuelve a parsear en el límite del protocolo |
| Campos opcionales y de lista que antes llevaban `skip_serializing_if`, como `semantic_filter` y `columns` en las solicitudes de browse y count, `enum_values` en `ColumnInfo`, `metadata_extra` en `CrudResult`, `type_name` en `ColumnAssignment`, `source` en `ExecutionContext` e `icon` en `FormSection` | Siempre se codifican, como `None` o una lista vacía cuando no tienen valor |
| `IndexData` | Etiquetado externo: el índice de la variante y después la lista de índices |

Un `serde_json::Value` crudo se podía escribir pero nunca volver a leer, porque
solo se deserializa mediante `deserialize_any`, que postcard no admite. Un
campo omitido acortaba el frame mientras el decodificador lo seguía leyendo,
así que todos los campos posteriores se desplazaban. Un `IndexData` con
etiquetado interno no se podía codificar, así que `TableDetails` y
`GenerateCode` fallaban para cualquier tabla con índices.

La codificación no depende de la versión negociada. Una forma que se
decodificaba antes de v1.8 es idéntica byte a byte en v1.8; solo cambian los
bytes de las formas que ningún peer podía decodificar, así que los peers con
versiones menores anteriores siguen funcionando.

### Secciones raíz (v1.9+)

Un driver puede declarar secciones que se muestran en la raíz de su conexión en
la barra lateral, como los buckets de S3. Los payloads son los tipos de sección
raíz de `dbflux_core`, transportados tal cual:

| Solicitud | Respuesta |
| --- | --- |
| `RootSections` | `RootSections { sections }`, un `Vec<RootSectionDef>` en orden de visualización |
| `RootSectionItems { section_id, page_token }` | `RootSectionPage { page }`; `page_token` es `None` para la primera página y el `next_page_token` de la página anterior después |
| `ExecuteRootSectionAction { section_id, item_id, action_id }` | `RootSectionActionDone` |

El host despacha las tres solicitudes a `Connection::root_section_source` de la
conexión. Un driver sin fuente responde `UnsupportedMethod`
(`Driver does not declare root sections`), y un error del driver responde como
cualquier otro `Error`. En una sesión que negoció una versión menor anterior, el
host rechaza las solicitudes con `VersionMismatch`
(`root section requests require driver RPC protocol 1.9 or newer`) sin llamar al
driver.

Las seis variantes se agregan después de la última variante de v1.8 de su enum,
por la razón de índices en el wire descrita arriba. El cliente expone las
secciones raíz solo cuando la sesión negoció v1.9 o posterior y los metadatos
del driver declaran `DriverCapabilities::ROOT_SECTIONS`; si no, `IpcConnection`
quita esa capacidad y no envía nada. `IpcConnection` obtiene la declaración una
vez por conexión y la guarda en caché; si la obtención falla, devuelve el error
sin guardarlo, así que el host lo muestra con una fila para reintentar y vuelve a
pedirla desde ahí. Un id de sección no puede contener `|`; el host rechaza e
informa esa declaración. El host oculta una sección cuya presentación abre un
documento de almacenamiento de objetos en una conexión sin `object_store_api`.
`IpcConnection` lo tiene solo en una sesión que negoció v1.11 o posterior con un driver que declara `DriverCapabilities::OBJECT_STORAGE` (ver **Almacenamiento de objetos** más abajo), y las dos presentaciones disponibles hasta ahora (`ObjectContainerTable` y `ObjectBrowser`) son de ese tipo. Cada
`RootSectionAction` lleva su `ExecutionClassification`, así que el host confirma
y audita las acciones de los drivers externos igual que las de los integrados.

### Expresiones SQL de celda (v1.10)

v1.10 añade dos variantes de solicitud, `InsertRowV2 { insert }` y `UpdateRowV2 { patch }`, añadidas después de la última variante v1.9 del enum de solicitudes por el motivo de índice de wire descrito arriba. Llevan `RowInsert` y `RowPatch` con una lista extra cada uno, añadida después del último campo: `column_expressions` y `change_expressions`, un `Vec<Option<String>>` paralelo a las columnas. Una entrada no vacía es una expresión SQL que el driver escribe tal cual en lugar del literal del valor (`gen_random_uuid()`, `now()`), y el valor enviado para esa columna es `Null`. Un literal nunca se promueve a expresión: solo una entrada de esta lista lo es, de modo que un texto como `now()` sigue siendo una cadena entre comillas.

`InsertRow` y `UpdateRow` conservan exactamente su forma de wire de v1.9 y no tienen lugar para una expresión: el codificador se niega a serializarla en vez de descartarla, porque postcard ignora los bytes sobrantes y un par más antiguo ejecutaría la escritura con la columna en `Null`. Por eso el cliente envía las variantes antiguas en toda escritura sin expresión, y los pares v1.9 siguen funcionando en ambas direcciones. Una escritura con expresión se envía como `InsertRowV2` o `UpdateRowV2` solo en una sesión que negoció v1.10 o posterior; en una sesión más antigua `IpcConnection` devuelve `NotSupported` (`the negotiated driver RPC protocol does not support SQL expressions in row writes`) sin enviar ningún frame. Un driver host atiende tanto las variantes antiguas como las V2. Un driver que no está basado en SQL nunca construye la sentencia y rechaza las inserciones y actualizaciones de filas como ya lo hace. Las herramientas MCP nunca producen una expresión, porque la entrada de las herramientas solo se convierte en valores.

### Almacenamiento de objetos (v1.11+)

`DriverRequestBody::ObjectStore` y `DriverResponseBody::ObjectStore` llevan las llamadas de `ObjectStoreConnection`. Cada una es la última variante de su enum, y las nuevas llamadas de objetos se añaden al final de los enums internos.

| Solicitud | Respuesta |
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

Ninguna solicitud nombra un archivo. El contenido viaja solo en las solicitudes v1.12 de más abajo; un `put_object` sin contenido, lo que envía la creación de una carpeta, viaja como `CreateEmpty`, que v1.11 también atiende.

Las respuestas están acotadas: `List` responde una página y su token de continuación; `Buckets` y `Versions` contienen como máximo 10.000 entradas y fallan por encima de ese número en lugar de recortarse; una estimación de tamaño recorre como máximo 100.000 objetos e indica cuándo quedó truncada; `DeletePrefix` elimina todos los objetos bajo el prefijo, pero no sus versiones anteriores en un bucket con versiones, y responde un recuento; un objeto que no se pudo eliminar lo convierte en un error. Una URL prefirmada da acceso a quien la tenga y no debe registrarse en logs.

Un driver sin `object_store_api` responde `UnsupportedMethod` (`Driver does not support object storage`). Un host rechaza la solicitud en una sesión que negoció una versión menor anterior con `VersionMismatch` (`object storage requests require driver RPC protocol 1.11 or newer`). El cliente ofrece el almacén de objetos solo en v1.11 o posterior y a un driver que declara `OBJECT_STORAGE`; en caso contrario `IpcConnection` borra esa capacidad.

### Contenido de objetos (v1.12+)

v1.12 lee y escribe objetos por fragmentos, con variantes añadidas al final de los enums internos de `ObjectStore`.

| Solicitud | Respuesta |
| --- | --- |
| `ReadBegin { bucket, key, range }` | `ReadStarted { transfer_id, size, data }`, `Preparing { transfer_id, size }` |
| `ReadChunk { transfer_id, offset }` | `ReadData { data }`, `Preparing { transfer_id, size }` |
| `WriteBegin { bucket, key, content_type, size }` | `WriteStarted { transfer_id }` |
| `WriteChunk { transfer_id, offset, data }` | `Done` |
| `WriteCommit { transfer_id }` | `Done`, `Committing` |
| `EndTransfer { transfer_id }` | `Done` |
| `RangeReads` | `RangeReads { supported }` |

El contenido son bytes crudos en el socket del driver y base64 donde los mensajes son JSON. Una solicitud o respuesta lleva como máximo 2 MiB de contenido.

**Lectura.** `range` es un rango de bytes semiabierto, o ninguno para el objeto entero, y se recorta al objeto. `size` es la longitud de lo que se está leyendo y `data` su primer fragmento; sin `transfer_id`, eso es todo. Pide `ReadChunk` desde el offset recibido hasta que lleguen `size` bytes. Todos los fragmentos pertenecen a una misma versión del objeto: si cambia a mitad de camino, la lectura falla y no se mezcla nada. Un servidor cuyo almacén no puede leer rangos, o no informa ni de un ETag ni de una fecha de la versión que leyó, copia antes el objeto entero a un archivo temporal y responde `Preparing` hasta que la copia está lista.

**Escritura.** `WriteBegin` anuncia el tamaño. Los fragmentos llegan en orden y esperan en un archivo temporal del lado que sirve; nada llega al almacén antes de `WriteCommit`, que entrega el archivo entero a `upload_object`. Envía `WriteCommit` de nuevo mientras la respuesta sea `Committing`. Un commit en curso no se puede abandonar.

**Una escritura por clave.** Mientras se escribe en el almacén, `WriteBegin` y `WriteCommit` para el mismo bucket y clave se rechazan, indicando que un cambio anterior todavía está terminando, y también `Copy` desde o hacia ella, `CreateEmpty`, `Delete` y un `DeletePrefix` que la incluya. Un commit cuya respuesta se pierde puede haber almacenado el objeto. A la inversa, un `Copy`, `CreateEmpty`, `Delete` o `DeletePrefix` retiene sus claves hasta que el almacén responde: mientras tanto se rechazan `WriteBegin`, `WriteCommit` y cualquier otro cambio que escriba una de ellas. Los borrados no se rechazan entre sí, tampoco dos copias de un mismo origen.

**Limpieza.** Un paso fallido termina la transferencia. También `EndTransfer`, cerrar la sesión, perder la conexión, detener el servidor y 10 minutos sin solicitudes. Una escritura terminada así no almacena nada y su archivo temporal se borra.

**Límites.** Un objeto que se escribe, o que se copia para leerlo, ocupa como máximo 5 GiB, lo que acepta un `PutObject` de S3. Una sesión puede tener 8 transferencias y 5 GiB de archivos temporales en curso, y el servidor 64 y 10 GiB. Una lectura por rangos no guarda ningún archivo y no tiene límite de tamaño.

Un host rechaza estas solicitudes en una sesión que negoció una versión menor anterior con `VersionMismatch` (`object content requests require driver RPC protocol 1.12 or newer`). En una sesión así `IpcConnection` devuelve `NotSupported` para el contenido sin enviar ningún frame. `IpcConnection` envía `RangeReads` una vez al abrir la sesión, y lee y escribe él mismo los archivos locales: no se envía ninguna ruta.

### Almacenes de secretos (v1.13+)

`DriverRequestBody::SecretStore` y `DriverResponseBody::SecretStore` llevan las llamadas de `SecretStoreSource`. Cada una es la última variante de su enum, y las llamadas nuevas se añaden al final de los enums internos.

| Solicitud | Respuesta |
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

Las operaciones despachadas al almacén informan de sus fracasos con `Failed { failure, refused }`: `failure` contiene el tipo del error, su mensaje y si se puede reintentar, y `refused` indica que una regla la rechazó antes de llamar al almacén. En un canal de máquina enlazada, una operación despachada cuyo túnel muere durante la solicitud, abrir una sesión en una región y los rechazos de política de la máquina pueden responder en cambio con errores externos del operador, como `connect_failed`, `invalid_request` o `read_only`.

**Valores.** Un valor viaja solo en la respuesta de `GetValue` y en `PutValue` y `Create`, como `Text` (una cadena simple) o `Binary` (bytes sin codificar en el socket del driver, base64 donde los mensajes son JSON). Ambos lados lo guardan en tipos que `Debug` oculta y que se borran al liberarse. Una solicitud o respuesta lleva como máximo 1 MiB de valor. De los errores se eliminan los payloads, las descripciones y los valores de las etiquetas, no todo lo que envió la solicitud.

**Límites.** Un listado contiene como máximo 10.000 entradas y subrutas, una lista de versiones 10.000 versiones y una de regiones 1.000; por encima de eso falla en lugar de recortarse.

**Región.** Un cliente de un servidor que guarda el perfil envía `OpenInRegion` en lugar de `OpenSession`. El servidor mueve la copia de la sesión del perfil a esa región y conserva todo lo demás; el perfil guardado no cambia. La región debe ser un nombre de región que empiece con una letra minúscula y siga en la partición del perfil guardado (letras minúsculas, dígitos y guiones, 32 como máximo). Un host de driver externo no la atiende.

Un host rechaza estas solicitudes en una sesión que negoció una versión menor anterior con `VersionMismatch` (`secret store requests require driver RPC protocol 1.13 or newer`). En una sesión así `IpcConnection` retira `SECRET_STORE` y `REGION_SWITCH` y no envía nada. `IpcConnection` envía `Stores` una vez al abrir la sesión si la sesión negoció el protocolo RPC de driver 1.13 o posterior y el driver declara `SECRET_STORE`; si no, no envía ninguno.

### Respuestas más grandes (v1.14+)

Una respuesta de driver que codificada pasa de 16 MiB, normalmente un result set grande, se envía en varios frames `DriverResponseBody::ResponseFragment { data }` en lugar de uno. Es la última variante de `DriverResponseBody`.

- **Envío.** Codifica una vez el envelope completo de la respuesta, corta los bytes en fragmentos y envíalos en orden con el mismo `request_id`. `done` es `false` en todos los fragmentos salvo el último. `dbflux_ipc::send_driver_response` lo hace con fragmentos de 8 MiB y envía sin cambios una respuesta que cabe en un frame.
- **Recepción.** Une el `data` de los fragmentos y decodifica de ahí el envelope original. `dbflux_ipc::ResponseAssembly` lo hace.
- **Límites.** Una respuesta fragmentada suma como máximo 1 GiB. Las solicitudes nunca se fragmentan. La conexión con una máquina enlazada tampoco fragmenta: responde `response_too_large` (ver [Servidor headless](../HEADLESS_SERVER.md)).

Cuando una respuesta no se puede enviar, porque la sesión negoció una versión menor anterior o porque pasa de 1 GiB, `send_driver_response` responde con un error `Transport` que indica su tamaño y el límite. La conexión y sus sesiones siguen abiertas.

## Contrato RPC de auth-provider

La familia activa de la API auth-provider RPC es `auth_provider_rpc` en `1.3`.

DBFlux usa los metadatos persistidos `api_family` / `api_major` como preflight
de arranque. Las filas compatibles luego negocian la versión menor mutua más
alta durante `Hello`.

Solicitud del cliente:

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

La respuesta del servidor debe incluir:

- `selected_version`
- `provider_id`
- `display_name`
- `form_definition`

La respuesta `Hello` de v1.2 lleva adicionalmente `secret_dependency_opt_in`
(`bool`), que declara si el provider opta por recibir valores de campos secretos
dentro de los dependency maps para las búsquedas de opciones dinámicas. Cuando
es `false` (default), DBFlux elimina los valores secretos de los dependency maps
antes de reenviar las solicitudes `FetchDynamicOptions`.

La respuesta `Hello` de v1.3 lleva adicionalmente `audit_emit_opt_in` (`bool`).
Establécelo en `true` para habilitar la emisión de audit events (ver abajo). El
default es `false`.

Flujo de request/response soportado:

| Request → Response                            | Propósito                                                                                   |
| --------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `Hello` → `Hello`                             | negociación de protocolo + identidad del provider                                           |
| `ValidateSession` → `SessionState`            | validar el estado de auth cacheado                                                          |
| `Login` → `LoginUrlProgress?` + `LoginResult` | URL de verificación opcional + resultado de login terminal                                  |
| `ResolveCredentials` → `Credentials`          | resolver los campos de credenciales en runtime                                              |
| `FetchDynamicOptions` → `DynamicOptions`      | resolver opciones de dropdown dinámicas para un campo de formulario `DynamicSelect` (v1.2+) |
| (cualquier request) → `EmitAuditEvent` (intermedio) | emisión de audit event (v1.3+)                                                        |

Notas:

- `Login` puede emitir cero o un evento `LoginUrlProgress` antes de
  `LoginResult`.
- Si no se envía ningún evento de progreso, DBFlux trata el callback de la URL
  de verificación como `None`.
- `FetchDynamicOptions` solo está disponible cuando la versión negociada es al
  menos `1.2`. Los providers que negocian por debajo de v1.2 reciben del host un
  resultado permanente de "not supported" sin round-trip de IPC.
- `detect_importable_profiles`, los hooks de write-back de perfil y el registro
  de value-provider específico de cada provider quedan intencionalmente fuera
  del alcance del contrato RPC en este cambio.
- Los fallos en runtime de auth-provider se manejan a través del manejo
  existente de `DbError` y no abortan el arranque.

### Emisión de audit desde auth providers (v1.3+)

Los auth providers que negocian v1.3+ y establecen `audit_emit_opt_in: true`
pueden enviar frames intermedios `EmitAuditEvent` (`done=false`) durante
cualquier ciclo de request/response. El host los sanitiza y los escribe en
`aud_audit_events`.

Categoría permitida: solo `Connection`. Todas las demás categorías se descartan
silenciosamente.

El payload `AuditEventEmitDto` sigue la misma estructura que los frames de emit
de driver. El host sobrescribe los campos de identidad (`actor_type`,
`actor_id`, `source_id`, `driver_id`, `correlation_id`). El rate limiting se
comparte con los drivers: 100 eventos por 60 segundos por `socket_id`.

## Contrato del formulario

El formulario de conexión mostrado en DBFlux se construye a partir de
`form_definition`, devuelto en `Hello`.

- El servicio define fields/tabs/sections.
- DBFlux valida los campos obligatorios en la UI.
- Al conectar/guardar, DBFlux envía los valores recolectados a través de
  `DbConfig::External.values` en el JSON de profile de `OpenSession`.

Si `form_definition.tabs` está vacío, el formulario de conexión no mostrará

Una sección cuyo `icon` es `Startup` declara que sus campos ejecutan o cargan algo al abrir la conexión. DBFlux los quita de una conexión importada salvo que el usuario lo permita, así que coloca ahí todos esos campos. Un campo de tipo `AuthProfileRef` se trata igual.
ningún input específico del driver.

## Ciclo de vida de la sesión

1. `Hello`
2. `OpenSession`
3. operaciones de request/response
4. `CloseSession`

`OpenSession` siempre devuelve `SessionOpened` con metadatos. Mantén esto
consistente con los metadatos de `Hello`.

DBFlux envía el JSON del profile guardado a `OpenSession`. Para drivers
externos, la configuración del profile es:

```rust
DbConfig::External {
    kind: DbKind,
    values: HashMap<String, String>,
}
```

`values` contiene los valores de campo recolectados desde tu `form_definition`.

El servicio debe parsear `profile_json`, esperar `DbConfig::External`, y validar
de nuevo los campos obligatorios del lado del servidor.

## Resumen de request/response

| Request → Response               | Propósito                                       |
| -------------------------------- | ----------------------------------------------- |
| `Hello` → `Hello`                | negociación de protocolo + identidad del driver |
| `OpenSession` → `SessionOpened`  | abrir conexión/sesión                           |
| `CloseSession` → `SessionClosed` | cerrar sesión                                   |
| `Ping` → `Pong`                  | liveness                                        |
| `Execute` → `ExecuteResult` (`ExecuteResultSets` desde v1.7) | ejecución de query |
| `Schema` → `Schema`              | snapshot de schema                              |
| `ListDatabases` → `Databases`    | listado de bases de datos                       |
| `RootSections` → `RootSections`, `RootSectionItems` → `RootSectionPage`, `ExecuteRootSectionAction` → `RootSectionActionDone` (v1.9+) | secciones raíz de la barra lateral |
| `ObjectStore` → `ObjectStore` (v1.11+) | almacenamiento de objetos |
| `SecretStore` → `SecretStore` (v1.13+) | almacenes de secretos |
| cualquiera → `ResponseFragment` (v1.14+) | una respuesta que no cabe en un frame |

El protocolo también soporta operaciones de browse, CRUD, key-value y generación
de código. Ver `crates/dbflux_ipc/src/driver_protocol.rs` para el conjunto
completo de enums.

**Ejecución protegida:** en una sesión que negoció v1.6 o posterior, un driver cuyos metadatos declaran `DriverCapabilities::REQUEST_ROW_LIMIT` recibe `QueryRequestDto::limit`. Debe aplicar el límite mientras recolecta filas, contándolo una sola vez entre todos los conjuntos de resultados, y marcar `rows_truncated` solo cuando descartó filas, o bien rechazar la solicitud antes de ejecutar nada. La sesión del host rechaza una solicitud con límite con `UnsupportedMethod` cuando el driver no declara la capacidad. Por debajo de v1.6 el cliente nunca envía un límite: `IpcConnection` no anuncia `REQUEST_ROW_LIMIT` y rechaza `Execute` y `ExecuteWithHandle` con `NotSupported` antes de enviar el RPC cuando `QueryRequest.limit` es `Some(n)` (incluido `Some(0)`). En todas las versiones el cliente rechaza del mismo modo un `statement_timeout` o la aplicación de solo lectura, y el host rechaza un `statement_timeout`. Por debajo de v1.7 solo el conjunto de resultados principal cruza el wire, así que los conjuntos adicionales y sus marcas se descartan; desde v1.7 cada conjunto de resultados cruza con su propia marca (ver **Conjuntos de resultados** arriba). El cliente confía en la declaración del driver: un driver que declara `REQUEST_ROW_LIMIT` e ignora el límite devuelve filas sin límite marcadas como no truncadas. Las operaciones de exploración y CRUD no se ven afectadas.

## Emisión de audit desde drivers (v1.2+)

Los drivers que negocian la versión de protocolo v1.2 o superior pueden emitir
audit events de vuelta al host como frames de respuesta intermedios
(`done=false`). El host los sanitiza, aplica rate limiting y los escribe en
`aud_audit_events`.

### Habilitar la opción

Incluye `DriverCapability::AuditEmit` en la lista `capabilities` de tu respuesta
`Hello`. Los drivers que no anuncian esta capability tendrán cualquier frame
`EmitAuditEvent` descartado silenciosamente por el host.

### Enviar un frame de audit

Emite un `DriverResponseEnvelope` con `done = false` y `body =
DriverResponseBody::EmitAuditEvent(AuditEventEmitDto { .. })` en cualquier punto
durante una request, antes de la respuesta terminal:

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

Luego envía la respuesta terminal como de costumbre.

### Qué provee el host

El host siempre sobrescribe estos campos; no los incluyas en el DTO (están
intencionalmente ausentes de `AuditEventEmitDto`):

- `actor_type`, `actor_id`, `source_id`, `driver_id` — siempre fijados a
  `ExternalDriver` / `rpc:<socket_id>`
- `connection_id`, `database_name` — resueltos desde el contexto de sesión
  activo
- `correlation_id` — uno por sesión, generado por el host

### Categorías permitidas

Los drivers pueden emitir eventos `Connection`, `Query` y `System`. Todas las
demás categorías se descartan silenciosamente.

### Rate limit

100 eventos por 60 segundos por `socket_id`. Los frames que exceden el límite se
descartan y se cuentan en `AuditService::external_audit_dropped_count()`.

## Manejo de errores

Devuelve errores estructurados a través de
`DriverResponseBody::Error(DriverRpcError { ... })`.

Códigos comunes:

- `InvalidRequest`
- `UnsupportedMethod`
- `VersionMismatch`
- `SessionNotFound`
- `Timeout`
- `Cancelled`
- `Transport`
- `Driver`
- `Internal`

Usa `InvalidRequest` para profiles/valores de formulario malformados y
`UnsupportedMethod` para métodos intencionalmente no implementados. El
auth-provider RPC usa el conjunto paralelo `AuthProviderRpcErrorCode` con el
mismo significado operativo (`VersionMismatch`, `UnsupportedMethod`, `Timeout`,
`Transport`, etc.).

## Ciclo de vida del proceso y limpieza

Cuando DBFlux inicia un proceso de servicio por sí mismo (vía `command` o el
comando de host por defecto soportado), ese proceso se rastrea como un host
gestionado.

Al cerrar DBFlux:

- todos los hosts gestionados rastreados se matan (`kill + wait`)
- los hosts iniciados manualmente fuera de DBFlux no se rastrean y no se matan

Esto garantiza que DBFlux solo limpia los procesos que posee.

Si un host gestionado sale antes de tiempo o excede el timeout antes de que el
socket esté listo, DBFlux reporta el id del servicio junto con una cola acotada
del stdout/stderr reciente para ayudar en el diagnóstico.

## Checklist mínimo de implementación

Tu servicio debería:

1. hacer bind del socket vía `interprocess`
2. manejar `Hello` y devolver metadata/kind
3. devolver una definición de formulario en `Hello`
4. manejar `OpenSession`/`CloseSession`
5. implementar al menos una operación útil (`Execute`)
6. devolver `UnsupportedMethod` para operaciones no implementadas

Recomendado:

7. validar `DbConfig::External.values` en `OpenSession`
8. devolver errores `InvalidRequest` claros para valores de formulario
   faltantes/inválidos
9. mantener consistentes los metadatos de `Hello` y los de `SessionOpened`
10. sellar cada envelope post-`Hello` con la versión negociada en lugar de
    asumir la última constante

## Ejemplo funcional en este repositorio

Usa:

- `examples/custom_driver/src/main.rs`
- `examples/custom_driver/README.md`
- `examples/custom_auth_provider/src/main.rs`
- `examples/custom_auth_provider/README.md`

Esos ejemplos son compatibles con el modelo de integración de servicio de driver
activo actual.

Ruta de prueba rápida:

1. agrega un nuevo servicio **Driver** en **Settings → RPC Services**
2. apunta `command` a tu binario de ejemplo compilado
3. establece `args` a `--socket <your-socket-id>`
4. reinicia DBFlux
5. crea ya sea una conexión (ejemplo de driver) o un perfil de auth (ejemplo de
   auth-provider) a través de los formularios de UI expuestos por el servicio

## Referencias

- `crates/dbflux_ipc/src/driver_protocol.rs`
- `crates/dbflux_driver_ipc/src/transport.rs`
- `crates/dbflux_driver_host/src/main.rs`
- `crates/dbflux/src/app.rs`
- `crates/dbflux_driver_ipc/src/driver.rs`
- `docs/RPC_SERVICES_CONFIG.md`
