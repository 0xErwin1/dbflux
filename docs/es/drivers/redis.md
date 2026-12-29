# Redis

Base de datos clave-valor en memoria.

## De un vistazo

- **Categoría** — Clave-valor
- **Lenguaje de query** — Comandos Redis
- **Puerto por defecto** — 6379
- **Esquema de URI** — `redis`

Driver de clave-valor Redis para DBFlux, construido sobre el crate
[`redis`](https://crates.io/crates/redis).

## Funcionalidades

- Driver clave-valor clasificado como `DatabaseCategory::KeyValue` con el
  lenguaje de query `RedisCommands`; el editor usa sintaxis de comandos Redis,
  no SQL.
- Modos de conexión: manual (host/port/user/password/database) y modo URI. El
  modo URI acepta cadenas de conexión `redis://` y `rediss://`.
- Múltiples databases lógicas mediante `SELECT <db>` (`MULTIPLE_DATABASES`). El
  índice de la database activa se rastrea en la conexión.
- Autenticación con username + password opcionales (`AUTHENTICATION`).
- Consola de comandos nativa (`NATIVE_CONSOLE`): el navegador de claves acopla
  una consola, y el menú de una base de datos en la barra lateral abre una en
  su propia pestaña, que ejecuta un comando a la vez mediante `Connection::execute`
  contra la database abierta, con la validación y la detección de comandos
  peligrosos del language service, las filas de auditoría y el historial de
  consultas que usa el editor. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- Reporta su identidad de cliente al servidor vía `CLIENT SETNAME` al conectar
  (`dbflux/<version>`, visible en `CLIENT LIST`); best-effort, ya que algunos
  proveedores managed restringen los comandos `CLIENT`.
- Sondeo best-effort de privilegios de escritura al conectar
  (`probe_write_privilege`): intenta primero `ACL WHOAMI` + `ACL DRYRUN`, y
  recurre a un `SET ... NX` / `DEL` con TTL corto sobre una clave con
  namespace propio cuando `ACL` no está disponible (servidor antiguo o
  proveedor managed restringido); una respuesta `READONLY` de una réplica o
  una denegación `NOPERM` resuelven a una conexión de solo lectura.
- TLS/SSL con tres modos (`off`, `on`, `verify`):
  - `off` — conexión `redis://` plana.
  - `on` — `rediss://` con el certificado confiado sin validación de cadena
    (marcador inseguro).
  - `verify` — `rediss://` con un certificado raíz suministrado y
    certificado/clave de cliente opcionales, construido a través de
    `Client::build_with_tls`.
- Soporte de túnel SSH para llegar a Redis a través de un bastion host (solo en
  modo manual; ver Limitaciones).
- La topología de despliegue puede detectarse automáticamente o configurarse
  explícitamente (`standalone`, `cluster`, `sentinel`):
  - La detección automática sondea `ROLE` e `INFO cluster` al conectar y
    enruta hacia el manejo de standalone o de Cluster.
  - `cluster` omite la detección y conecta directamente vía `ClusterClient`,
    usando el host/port primario más cualquier nodo semilla adicional
    configurado. Una conexión Cluster solo expone jamás la database 0; una
    database distinta de cero en un perfil Cluster se rechaza al conectar en
    lugar de aplicarse silenciosamente contra la db 0.
  - `sentinel` conecta a través de `SentinelClient`, resolviendo el master
    nombrado desde uno o más nodos Sentinel (host/port primario más
    cualquier nodo adicional configurado). Tras resolver, el driver ejecuta
    `CLIENT SETNAME`, `PING` y una comprobación de sanidad `ROLE` de que el
    nodo resuelto es efectivamente un master.
  - Recuperación ante failover de Sentinel: un fallo de clase conexión
    (conexión caída, error de IO) en una conexión respaldada por Sentinel
    dispara exactamente una re-resolución vía Sentinel y un reintento del
    comando fallido antes de propagar el error.
- Exploración y descubrimiento de claves:
  - Escaneo de claves basado en cursor (`KV_SCAN`, `PaginationStyle::Cursor`).
    Una solicitud de página sigue emitiendo `SCAN` hasta que la página tiene
    la cantidad de claves pedida o el escaneo termina, así que un filtro
    `MATCH` poco frecuente no produce páginas vacías. Cada página está
    limitada a 1000 round trips de `SCAN` y 500 ms; al llegar al límite, la
    página devuelve las claves encontradas hasta ese momento con un cursor
    pendiente. Una clave que `SCAN` repite aparece una sola vez por página, y
    una página puede superar el tamaño pedido en a lo sumo un lote de `SCAN`.
    Los tipos de las claves de la página se obtienen en un solo pipeline. En
    una conexión Cluster, un `SCAN` plano no tiene sentido de nodo único, así
    que el driver recorre los masters pendientes uno tras otro con el mismo
    límite de página: el cursor de cada nodo se rastrea de forma
    independiente, y el cursor agregado viaja como un objeto JSON opaco que
    mapea `"<host>:<port>"` a su cursor `SCAN` pendiente. El escaneo completo
    termina cuando todos los masters reportan cursor 0. Cancelar un escaneo de
    claves detiene la página antes de su siguiente round trip de `SCAN`
    (`KeyValueApi::scan_keys_with_cancel`); un round trip ya enviado termina
    primero.
  - Total de claves del keyspace (`key_count`): `DBSIZE` sobre la base de datos
    seleccionada; en una conexión Cluster, la suma de `DBSIZE` de todos los
    masters. El explorador de claves lo muestra en su cabecera y como cifra
    "Cargadas N de total" en el pie de la lista de claves.
  - Filtro de tipo en el servidor (`KeyValueFeatures::SCAN_TYPE_FILTER`): un
    escaneo con tipo envía `SCAN ... TYPE <tipo>`, así que el filtro cubre todo
    el keyspace y no solo las claves ya cargadas. Las claves JSON se filtran por
    el tipo de módulo `ReJSON-RL`. Cada página informa una estimación de las
    claves que examinó el servidor (`COUNT` por round trip), que el explorador
    muestra mientras corre una búsqueda filtrada.
  - Metadatos de claves en lotes (`KeyValueFeatures::KEY_METADATA`): caducidad
    (`PTTL`) y tamaño en memoria (`MEMORY USAGE`) de muchas claves en un solo
    pipeline (un pipeline de cluster en conexiones Cluster), más
    `OBJECT ENCODING` para la clave abierta. El explorador solo pide las filas
    visibles. Si el servidor rechaza `MEMORY USAGE` u `OBJECT ENCODING`, el lote
    se reintenta solo con `PTTL`.
  - Delimitador de espacios de nombres: el ajuste de driver `key_delimiter` por
    conexión (por defecto `:`) indica al explorador cómo agrupar las claves en
    carpetas.
  - Descubrimiento de tipo por clave (`KV_KEY_TYPES`) entre string, hash, list,
    set, sorted set y stream.
  - Inspección de TTL (`KV_TTL`) y reporte de tamaño de valor (`KV_VALUE_SIZE`).
  - Comprobaciones de existencia (`KV_GET`/`KV_EXISTS`), renombrado de claves
    (`KV_RENAME`) y obtención masiva de múltiples claves (`KV_BULK_GET`).
- Cobertura de tipos de valor: strings, hashes, lists, sets, sorted sets y
  streams, incluyendo lecturas de rango de stream, adición de entradas de stream
  y eliminación de entradas de stream (`KV_STREAM_RANGE`, `KV_STREAM_ADD`,
  `KV_STREAM_DELETE`).
- Lecturas por rangos para colecciones grandes: los sorted sets se paginan por
  posición con `ZRANGE`/`ZREVRANGE ... WITHSCORES` más `ZCARD`
  (`KeyValueFeatures::SORTED_SET_RANGE`), y los streams se paginan entre dos IDs
  de entrada con `XRANGE`/`XREVRANGE ... COUNT` más `XLEN`
  (`KeyValueFeatures::STREAM_RANGE`); la página siguiente continúa después de la
  última entrada con un límite exclusivo `(id`.
- Grupos de consumidores de stream (`KeyValueFeatures::STREAM_GROUPS`):
  `XINFO GROUPS` y `XINFO CONSUMERS` listan los lectores de cada grupo, sus
  pendientes y el último ID entregado; `XPENDING` da el tiempo inactivo de la
  entrada pendiente más antigua y lista las pendientes; `XCLAIM ... JUSTID`
  pasa entradas pendientes a otro lector.
- La caducidad de claves existentes se edita con `EXPIRE` y `PERSIST`, y las
  escrituras de valores conservan la caducidad de la clave
  (`KeyValueFeatures::KEEP_TTL_ON_WRITE`): un string editado se escribe con
  `SET ... KEEPTTL`; en servidores anteriores a 6.0, que rechazan `KEEPTTL`, el
  driver lee `PTTL` antes y lo restaura con `PEXPIRE` después de escribir.
- Eliminación masiva (`KeyValueFeatures::BULK_DELETE`): `UNLINK` de un lote de
  claves, que el servidor libera en segundo plano. En una conexión Cluster cada
  clave se desvincula por separado dentro de un pipeline de cluster, porque un
  lote abarca varios hash slots.
- Prefijo de valor (`KeyValueFeatures::VALUE_PREFIX`): `GETRANGE` lee los
  primeros bytes de un string que supera el límite de vista previa y lo informa
  como valor truncado.
- Límite de vista previa de stream configurable, expuesto como ajuste de
  conexión.
- Mutaciones: insert, update, delete, operaciones por lotes y eliminación
  masiva. `RedisCommandGenerator` emite comandos Redis para set/delete, hash
  set/delete, list push/set/remove, set add/remove, sorted-set add/remove y
  stream add/delete, para su uso en vistas previas y copy-as-command.
- Los comandos que eliminan claves o elementos (`DEL`, `UNLINK`, `GETDEL`,
  `HDEL`, `HGETDEL`, `SREM`, `ZREM`, `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`,
  `ZREMRANGEBYSCORE`, `LREM`, `LTRIM`, `XDEL`, `XDELEX`, `XTRIM`, `JSON.DEL`,
  `JSON.FORGET`, `XACKDEL`, `JSON.CLEAR`, `JSON.ARRTRIM`, `TS.DEL`, `CF.DEL`) se
  clasifican como destructivos para las políticas de MCP y las reglas de
  entorno, y la consola pregunta antes de ejecutarlos. Las extracciones (`LPOP`,
  `SPOP`, `ZPOPMIN`, ...) y las demás mutaciones se clasifican como escrituras.
- Exportación de resultados a JSON (`EXPORT_JSON`).
- Gate de tamaño en lecturas de payload completo: cuando el request trae un
  presupuesto de bytes, los valores string/JSON se sondean con `STRLEN` antes
  del `GET` y los valores que lo exceden devuelven un placeholder con el tamaño
  real en lugar de transferir el payload; los tipos de colección no se ven
  afectados, y las lecturas de stream que alcanzan el tope de fetch se reportan
  como truncadas.
- Análisis offline de dumps RDB (`DumpAnalyzer`): un archivo `.rdb` se escanea
  clave por clave sin conectarse a un servidor, procesando el archivo a
  velocidad de E/S con memoria plana (los valores de las claves nunca se
  decodifican, solo los nombres de clave y el tipo de valor). Reporta el total
  de claves, un desglose por tipo, las 500 claves más grandes y una
  agregación por prefijo. Los tamaños reportados son el **tamaño serializado
  en disco** de cada clave, no su huella en la memoria viva de Redis — el
  overhead del allocator y las codificaciones en memoria hacen que ambos
  números diverjan.
- Un servidor headless en [modo de egress estricto](../../HEADLESS_SERVER.md#egress-mode) (C1'): un perfil cuyos ajustes de conexión llevan `egress_tls = "true"` (un daemon estricto lo pone en todo perfil de Redis que sirve) solo conecta con TLS cuyo certificado de servidor y nombre de host están verificados: `ssl_mode = verify` (las raíces del sistema o una CA raíz propia; se permite un certificado de cliente para TLS mutuo) o una URI `rediss://` sin el fragmento `#insecure`. Todo lo demás se rechaza con un mensaje que nombra el ajuste antes de marcar nada: `off`, `on` (TLS que confía en cualquier certificado), cualquier otra grafía del modo, la marca heredada `tls` cuando no hay `ssl_mode` (nunca verifica), una URI `redis://` y una URI `rediss://` con `#insecure`. Redis Cluster y Sentinel no se sirven en modo estricto: un perfil con cualquiera de las dos topologías se rechaza nombrando el modo, igual que un servidor que resulta ser un cluster o un Sentinel detrás de un perfil standalone. El escritorio no cambia y sigue aceptando todos los modos y topologías. `ssh_host_key_pin` (`SHA256:<base64>`) fija la clave de host del bastión para un túnel que abre el propio driver.
- Un servidor headless, streams provistos (C6): el driver declara `PROVIDED_STREAM` e implementa `DbDriver::connect_with_transport` para la topología standalone. A través de un proxy o un túnel SSH, un servidor headless en modo de egress estricto le entrega un stream conectado, sin ningún listener en un puerto local. En [modo relajado](../../HEADLESS_SERVER.md#egress-mode), Cluster, Sentinel y el TLS de host y puerto que confía en cualquier certificado (`ssl_mode = on`, o la marca heredada `tls`) detrás de un túnel o un proxy usan un puerto local, y los nodos descubiertos en tiempo de ejecución se marcan directamente. El driver hace el handshake TLS sobre él con rustls (el proveedor `ring`, con el nombre real del host como nombre de servidor, de modo que el certificado se verifica contra la base de datos y no contra el salto) y habla RESP por sí mismo mediante un pequeño `ConnectionLike` síncrono, así que comandos, pipelines, la exploración de claves con `SCAN`, `AUTH` (usuario y contraseña), la selección de base de datos y el catálogo de instancia funcionan sin cambios. La preparación de la sesión (handshake, `AUTH`, `SELECT`, `PING`) está acotada a 15 segundos; después la sesión no tiene plazo, igual que una conexión que abre el crate redis.

La introspección de schema reporta un conteo de claves para cada base de datos
lógica; una base de datos ausente de `INFO keyspace` no tiene claves y reporta
0, lo que permite a la barra lateral agrupar las bases de datos vacías en una
sola fila. Reporta un único keyspace `db0` agregado en una
conexión Cluster: el conteo de claves y el TTL promedio se suman/promedian a
partir del `DBSIZE`/estadísticas de keyspace de cada master, en lugar de
reportarse por nodo.

### Instance Metrics

Expone un conjunto seleccionado de métricas de servidor en vivo tomadas de la
salida del comando `INFO`. No disponible en una conexión Cluster — no hay un
único nodo contra el cual muestrear `INFO`, así que `instance_catalog()`
devuelve `None` y el Instance Overview, las métricas y los inspectores no
están disponibles para perfiles Cluster:

- `redis.connected_clients` — clientes actualmente conectados
- `redis.blocked_clients` — clientes esperando en un comando bloqueante
- `redis.used_memory` — bytes asignados por el allocator de Redis
- `redis.used_memory_rss` — bytes asignados por el sistema operativo (resident
  set size)
- `redis.total_commands_processed` — comandos procesados acumulados
- `redis.total_connections_received` — conexiones aceptadas acumuladas
- `redis.instantaneous_ops_per_sec` — comandos procesados por segundo (tasa del
  lado del servidor)
- `redis.keyspace_hits` — aciertos de caché en búsquedas de claves
- `redis.keyspace_misses` — fallos de caché en búsquedas de claves
- `redis.evicted_keys` — claves desalojadas por la política `maxmemory`
- `redis.expired_keys` — claves expiradas por TTL
- `redis.rdb_changes_since_last_save` — cambios desde el último snapshot RDB
- `redis.connected_slaves` — cantidad de réplicas conectadas

Cada métrica se devuelve como una única fila `(timestamp_ms, value)` para
graficado en vivo.

### Instance Inspector

Expone snapshots tabulares del estado del servidor en ejecución:

- `redis.client_list` — clientes activos desde `CLIENT LIST` (id, cmd, age,
  idle, flags, db, sub, multi)

Los campos sensibles (`addr`, `laddr`, `name`) se redactan a `[redacted]` para
evitar exponer direcciones IP y hostnames de clientes.

## Limitaciones

- Al conectar directamente, por URI o a través de un túnel SSH, el intento se abandona si la sesión no queda lista en 30 segundos; abrir el túnel no cuenta, y los comandos de una conexión ya establecida no tienen límite de tiempo. DBFlux no ajusta el keepalive TCP: una conexión directa conserva los tiempos del sistema operativo, el keepalive no ve más allá del socket local de un túnel SSH y no se aplica a los streams provistos.
- `execute()` rechaza un tiempo máximo de ejecución solicitado, y un límite de filas en queries de métricas o inspectores de instancia, con `NotSupported` antes de enviar el comando.
- El límite de filas del editor solo acota las respuestas que se muestran como tabla (una respuesta array, set o push de valores escalares). Los arrays anidados y las respuestas de tipo map se muestran como texto y no se acotan; la respuesta completa se sigue leyendo del servidor antes de recortarla.

- SQL no está soportado; las queries deben escribirse como comandos Redis.

- Las métricas de instancia devuelven un único punto de datos por llamada
  (snapshot actual de `INFO`), no una serie temporal histórica. Los contadores
  acumulativos (p. ej. `redis.total_commands_processed`) crecen de forma
  monótona — interprétalos como deltas entre muestras en lugar de tasas
  absolutas.

- El inspector `CLIENT LIST` redacta los campos `addr`, `laddr` y `name` en cada
  fila para evitar exponer direcciones IP y nombres suministrados por el usuario
  a la UI.

- La cancelación de query no está soportada (`QUERY_CANCELLATION` no está
  establecida); los comandos de larga duración no se pueden abortar desde la UI.
- Sin upsert (`supports_upsert: false`), sin `RETURNING` y sin update masivo
  (`supports_bulk_update: false`).
- Las capacidades DDL están todas deshabilitadas (sin tables, views, indexes,
  schemas) — esto es un almacén clave-valor, no relacional.
- Las transacciones se anuncian a nivel de capacidad (`supports_transactions:
  true`) pero sin niveles de aislamiento, savepoints, transacciones anidadas
  ni soporte deferrable.
- Las peticiones de solo lectura (`ReadOnlyEnforcement::Required`, usadas por
  los scripts de lectura de MCP y el auto-refresh del editor) las aplica
  DBFlux, no el servidor. Antes de enviar el comando, el driver pide sus flags
  al servidor con `COMMAND INFO` y lo rechaza salvo que el servidor lo marque
  `readonly` (o sea `PING`, `ECHO`, `TIME` o `INFO`) y no informe ningún otro
  flag, como `write`, `admin`, `blocking`, `pubsub` o `may_replicate`; un flag
  que el driver no conoce también rechaza el comando. Se rechazan las
  transacciones, `SELECT`, las suscripciones, `MONITOR`, todos los comandos de
  script (`EVAL`, `EVALSHA`, `FCALL` y sus formas de solo lectura `EVAL_RO`,
  `EVALSHA_RO` y `FCALL_RO`), `PFCOUNT` (que reescribe un valor en caché en
  Redis 6.0 y anteriores), los comandos de módulos y los comandos que el
  servidor no describe, y también `SRANDMEMBER`, `HRANDFIELD` y `ZRANDMEMBER`
  con un conteo negativo. El modo de solo lectura protege los datos, no la
  disponibilidad: las lecturas costosas como `KEYS *` o un `SMEMBERS` o
  `HGETALL` grande se siguen ejecutando, y DBFlux no fija ningún tiempo máximo
  de lectura en Redis, así que un comando lento retiene la conexión hasta que
  el servidor responde. Los comandos con subcomandos, como `CONFIG`,
  `CLIENT` u `OBJECT`, se juzgan por la entrada propia del subcomando, que
  solo describen Redis 7 y posteriores, así que en servidores anteriores se
  rechazan. Las conexiones a Redis Cluster y los servidores que no responden a
  `COMMAND INFO` rechazan las peticiones de solo lectura con `NotSupported`.
  En los servidores compatibles (Valkey, KeyDB, DragonflyDB) se confía en los
  flags que informan. Un usuario ACL de Redis sin permisos de escritura sigue
  siendo el límite real.
- Pub/Sub no está expuesto (la capacidad `PUBSUB` no está establecida).
- El túnel SSH no está disponible cuando el modo URI está habilitado; la ruta
  del túnel solo está conectada para el modo de conexión manual. Combinar un
  túnel SSH con nodos semilla adicionales de Cluster o Sentinel no está
  soportado: el túnel solo reenvía el host/port primario, así que los nodos
  adicionales quedan inalcanzables a través de él.
- Los grupos de consumidores de stream se pueden listar, inspeccionar y usar
  para reclamar entradas, pero no crear, eliminar ni reiniciar mediante la API
  clave-valor; usa comandos `XGROUP` en la consola o el editor.
- El filtro de tipo requiere Redis 6.0 o posterior (`SCAN ... TYPE`). Paginar un
  stream más allá de su primera página requiere Redis 6.2 o posterior (límites
  de rango exclusivos); los grupos de consumidores requieren Redis 5.0 o
  posterior.
- Los tamaños de clave vienen de `MEMORY USAGE`, que algunos proveedores
  gestionados deshabilitan; en ese caso la columna de tamaño queda vacía y la
  de caducidad se sigue completando.
- La eliminación masiva cuenta las coincidencias con un `SCAN` completo de la
  base de datos antes de borrar nada, lo que lee todo el keyspace una vez.
- Los nodos semilla adicionales de Sentinel y Cluster siempre se contactan por
  `redis://` plano; la configuración de TLS por nodo para esos nodos extra no
  está soportada. La propia conexión al master resuelto de Sentinel también es
  plana (sin TLS) en esta iteración.
- La autenticación de Sentinel solo aplica a la conexión al master resuelto
  (vía el username/password configurados); los propios nodos Sentinel se
  contactan sin autenticación.
- El formulario de configuración de conexión todavía no expone los campos de
  topología/Sentinel/nodos-semilla-de-Cluster; los campos `topology`,
  `sentinel_master_name` y `additional_nodes` de `DbConfig::Redis` existen y se
  respetan al conectar, pero por ahora deben configurarse editando el perfil
  guardado directamente. La configuración de topología/Sentinel/Cluster de un
  perfil guardado tampoco se persiste todavía en el almacén de conexiones
  respaldado por SQLite (`ConnectionDriverConfigsRepository`), así que solo
  sobrevive mientras dura el `DbConfig` en memoria que creó la conexión.
- Por un stream provisto solo se sirve la topología standalone (Cluster y Sentinel necesitan más que el único host y puerto al que lleva un stream), y se rechaza el TLS que confía en cualquier certificado (`ssl_mode = on`, `#insecure`): usa `ssl_mode = verify`. Un perfil con URI toma su CA raíz y su certificado de cliente de las rutas de certificados del perfil. La ruta del stream se cubre con tests unitarios con un servidor RESP falso sobre TLS (nombre de servidor, certificado erróneo, `AUTH`, pipelines, sin listener) y con un test live `#[ignore]` contra la imagen oficial de Redis iniciada con TLS, a través de un proxy HTTP CONNECT (`tests/provided_stream_live.rs`).
