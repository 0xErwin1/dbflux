# MongoDB

Base de datos de documentos para aplicaciones modernas.

## De un vistazo

- **Categoría** — Documento
- **Lenguaje de query** — Sintaxis de query de MongoDB
- **Puerto por defecto** — 27017
- **Esquema de URI** — `mongodb`

Driver de documentos MongoDB para DBFlux.

## Funcionalidades

- Driver de documentos clasificado como `DatabaseCategory::Document` con el
  lenguaje de query `MongoQuery`; el editor usa sintaxis de shell de MongoDB, no
  SQL.
- Modos de conexión: manual (host/port/credenciales/database) y modo URI. El
  modo URI acepta cadenas de conexión `mongodb://` y `mongodb+srv://` (los
  registros SRV se parsean para el descubrimiento de replica-set).
- Múltiples databases lógicas (`MULTIPLE_DATABASES`) con browsing de collections
  y conteo de documentos.
- Las conexiones directas a MongoDB Atlas admiten `MONGODB-AWS` en modo URI con TLS verificado y un perfil de AWS SSO o de credenciales compartidas, o la cadena de credenciales predeterminada del SDK de AWS.
- Autenticación (`AUTHENTICATION`) y TLS/SSL con tres modos (`off`, `on`,
  `verify`), soportando un certificado raíz y un certificado de cliente
  opcional.
- Soporte de túnel SSH para llegar a MongoDB a través de un bastion host.
- Parseo de queries en estilo shell para las formas `db.collection.method(...)`
  y `db.method(...)`, con un fallback de documento JSON para
  retrocompatibilidad. Métodos soportados: `find`, `findOne`, `aggregate`,
  `count`/`countDocuments`, `insertOne`, `insertMany`, `updateOne`,
  `updateMany`, `deleteOne`, `deleteMany`. `updateOne` y `updateMany` aceptan
  un documento de actualización o un pipeline de agregación con etapas de
  actualización (MongoDB 4.2+), tanto en una sentencia suelta como en scripts,
  así que un campo se puede actualizar a partir de su propio valor
  (`[{ $set: { name: { $trim: { input: "$name" } } } }]`);
  un pipeline vacío se rechaza antes de llegar al servidor. Allí donde un filtro o documento llega al driver como JSON (sentencias de shell, scripts, campos de consulta, herramientas de documentos de MCP), una cadena de 24 dígitos hexadecimales se lee como `ObjectId` solo como valor de `_id` (incluidas rutas como `author._id` y operadores como `$in` dentro de ellas); en cualquier otro lugar sigue siendo una cadena. `{ "$oid": "…" }` escribe un `ObjectId` de forma explícita en todas partes, y `ObjectId("…")` también en sentencias de shell y scripts. Los errores de parseo llevan
  posiciones de byte-offset para los diagnósticos del editor.
- Pipelines de agregación (`AGGREGATION`); las capacidades de query anuncian
  order-by, group-by, having, limit y offset.
- Operadores WHERE: `Eq`, `Ne`, `Gt`, `Gte`, `Lt`, `Lte`, `In`, `NotIn`, y los
  lógicos `And`/`Or`/`Not`.
- Paginación mediante los estilos cursor y page-token
  (`PaginationStyle::Cursor`, `PaginationStyle::PageToken`).
- Metadata de schema centrada en documentos: campos e índices de collection
  (`INDEXES`), con documentos anidados y arrays mapeados a la vista de árbol de
  documentos (`NESTED_DOCUMENTS`, `ARRAYS`).
- **Exploración de colecciones en el data grid (`DocumentFeatures::QUERY_SLOTS`)**: la exploración de una colección acepta un documento de proyección y uno de orden junto al filtro, y `sample_collection_schema` lee una muestra aleatoria (`$sample`, después del `$match` del filtro) para informar, por cada ruta de campo, su presencia, la distribución de tipos (`String`, `Int32`, `Decimal128`, `Object`, `Array`, …) y un resumen de valores. El grid usa la muestra para completar rutas de campo en la barra de consulta, para las barras de presencia de las cabeceras y para la vista Esquema. Los conteos sin filtro salen de `estimatedDocumentCount` y se marcan como estimados.
- **Edición de campos (`DocumentFeatures::FIELD_PATCH`)**: `patch_document` envía `updateOne` con `$set` / `$unset` solo sobre las rutas modificadas y conserva los tipos BSON (los decimales siguen como `Decimal128`, las fechas como `Date`, los ObjectId como `ObjectId`, y el texto nunca se interpreta como ObjectId). `replace_document` envía `replaceOne` sin tocar `_id`, y `fetch_document` lee un documento por `_id` para que el grid sepa si cambió después de cargar la página. El generador de shell muestra la escritura exacta en la confirmación de cambio en el servidor, por ejemplo `db.products.updateOne({ _id: ObjectId("…") }, { $set: { "price.amount": Decimal128("119.00") } })`.
- **Vista Agregación (`DocumentFeatures::AGGREGATE`)**: `aggregate_collection` ejecuta un pipeline de etapas JSON sobre la colección, con `allowDiskUse` desactivado salvo que la solicitud lo pida. El driver añade un `$limit` uno por encima del tope pedido y marca el resultado como truncado cuando el pipeline devuelve más; un pipeline que termina en `$out` o `$merge` mantiene esa etapa al final y no devuelve documentos. Los resultados vuelven con la misma forma de documento que usa `browse_collection`. El generador de shell muestra el pipeline como `db.<collection>.aggregate([...])`, y el servicio de lenguaje marca un pipeline con una etapa `$out` o `$merge` como `MongoAggregateWrite`, así que pasa por la confirmación de consultas peligrosas antes de ejecutarse.
- **Constructor visual de consultas (`DocumentFeatures::VISUAL_BUILDER`)**: `Connection::document_query_codec()` devuelve un códec que convierte un `DocumentQuerySpec` en los campos `filter` / `project` / `sort` / `limit`, en un pipeline de agregación (`$match`, `$group` con `$count` / `$sum` / `$avg`, `$sort`, `$skip`, `$limit`) y en texto de vista previa de shell, y lee los campos de vuelta como especificación. Las cláusulas que la especificación no puede contener, como `$expr`, vuelven como texto no representable en lugar de descartarse, así que el constructor muestra un conflicto de sincronización en vez de reescribirlas. Ver [Colecciones de documentos](../QUERY_BUILDER.md#colecciones-de-documentos).
- **Fechas en JSON extendido**: `{"$date": "<RFC 3339>"}` en los campos de consulta, en los pipelines de agregación y en las escrituras de documentos se decodifica como `Date` de BSON. Una cadena de fecha no válida en esos lugares falla con un error en lugar de guardarse como subdocumento.
- Mutaciones: insert, update (incluyendo upsert) y delete (`supports_upsert:
  true`). `MongoShellGenerator` emite `insertOne`/`insertMany`,
  `updateOne`/`updateMany` (con `{ upsert: true }`), y `deleteOne`/`deleteMany`
  para vistas previas y copy-as-query.
- DDL: drop database, drop collection, create index y drop index.
- Exportación de resultados a JSON (`EXPORT_JSON`).
- Reporta la identidad de cliente como `appName=dbflux/<version>` al conectar
  (visible en los logs del servidor y en `db.currentOp()`), salvo que la URI de
  conexión ya defina un `appName`.
- Sondeo de privilegio de escritura: tras conectar, clasifica la sesión como
  writable, read-only o unknown inspeccionando `connectionStatus`
  (`showPrivileges: true`) en busca de privilegios o roles que otorguen
  escritura, con `hello` forzando el veredicto a read-only cuando la conexión
  es directa a un nodo no writable (por ejemplo, un secundario).
- **Consola de comandos nativa (`NATIVE_CONSOLE`)**: una pestaña de colección
  acopla una consola, y el menú de una base de datos en la barra lateral abre
  una en su propia pestaña, que ejecuta un comando de shell a la vez mediante
  `Connection::execute` contra la base de datos de la colección, con la
  validación y la detección de comandos peligrosos del language service, las
  filas de auditoría y el historial de consultas que usa el editor. Un comando
  peligroso confirmado lleva el techo confirmado, así que un script escrito en
  la consola sigue las mismas reglas de techo que uno ejecutado desde el editor.
  El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que el límite de filas del
  editor acota los resultados de Find, Aggregate y los listados de colecciones
  de los comandos de la consola; las demás respuestas de comandos se devuelven
  completas.

### Instance Metrics

Expone un conjunto seleccionado de métricas de servidor en vivo tomadas del
comando `serverStatus` de MongoDB. Las métricas se extraen mediante recorrido de
rutas con puntos en BSON:

- `mongo.connections_current` — conexiones abiertas actualmente
- `mongo.connections_available` — slots de conexión disponibles
- `mongo.opcounters_insert` — operaciones insert desde el arranque
- `mongo.opcounters_query` — operaciones query desde el arranque
- `mongo.opcounters_update` — operaciones update desde el arranque
- `mongo.opcounters_delete` — operaciones delete desde el arranque
- `mongo.opcounters_getmore` — operaciones getMore desde el arranque
- `mongo.mem_resident` — memoria residente en MB
- `mongo.mem_virtual` — memoria virtual en MB
- `mongo.network_bytes_in` — bytes recibidos desde el arranque

Cada métrica se devuelve como una única fila `(timestamp_ms, value)` para
graficado en vivo.

### Instance Inspector

Expone snapshots tabulares del estado del servidor en ejecución:

- `mongo.current_op` — operaciones en curso desde el pipeline de agregación
  `$currentOp` (opid, type, ns, op, secs_running, wait_for_lock)

## Limitaciones

- Una conexión importada cuya URI (o host) pide el inicio de sesión `MONGODB-AWS`, `MONGODB-OIDC` o `GSSAPI` solo lo conserva si lo permites en la vista previa de la importación.
- `execute()` aplica `QueryRequest::limit` (`REQUEST_ROW_LIMIT`) a Find, Aggregate y los listados de colecciones. Find y Aggregate dejan de leer el cursor un documento después del presupuesto; los listados de colecciones se recortan después de leerse, y los resultados de un script después de ejecutarlo. Un script comparte un único presupuesto entre sus sentencias, y el `.limit(n)` propio de una query sigue aplicándose. Las escrituras, los conteos y los comandos ignoran el límite. Un tiempo de espera de sentencia, y un límite de filas en queries de métricas o inspectores de instancia, se siguen rechazando antes de ejecutarse.

- SQL no está soportado; las queries deben usar sintaxis estilo shell de MongoDB
  (o el fallback JSON).

- Las métricas de instancia devuelven un único punto de datos por llamada
  (snapshot actual de `serverStatus`), no una serie temporal histórica. Los
  contadores de operaciones (p. ej. `mongo.opcounters_insert`) crecen de forma
  monótona — interprétalos como deltas entre muestras en lugar de tasas
  absolutas.

- `$currentOp` requiere el privilegio `inprog` o el rol `clusterMonitor` en
  clusters de Atlas. Sin privilegios suficientes,
  `fetch_inspector_snapshot("mongo.current_op")` devuelve un result set vacío.
- La cancelación de query no está soportada (`QUERY_CANCELLATION` no está
  establecida).
- `RETURNING` no está soportado; las capacidades de mutación también reportan
  sin batch, sin update masivo y sin delete masivo a nivel de capacidad
  (`supports_batch`, `supports_bulk_update`, `supports_bulk_delete` son todos
  `false`), aunque el generador pueda emitir texto `updateMany`/`deleteMany`.
- Un servidor headless en modo de egress estricto no sirve MongoDB. En [modo relajado](../../HEADLESS_SERVER.md#egress-mode) sí; un perfil con URI detrás de un túnel SSH o un proxy se sigue rechazando, y un perfil de host y puerto detrás de uno usa un puerto local al que puede llegar cualquier usuario local del servidor.
- La cobertura del parser está intencionalmente acotada al conjunto de métodos
  soportado arriba, no al lenguaje completo del shell interactivo; `distinct` no
  se expone como capacidad de query (`supports_distinct: false`).
- Sin joins, subqueries, uniones, CTEs, funciones de ventana ni `EXPLAIN` a
  nivel de capacidad de query.
- Las transacciones se anuncian a nivel de capacidad (`supports_transactions:
  true`) pero sin niveles de aislamiento, savepoints, transacciones anidadas ni
  soporte deferrable.
- La aplicación de solo lectura la hace DBFlux por operación, no el servidor,
  porque MongoDB no tiene un modo de sesión de solo lectura. Una solicitud que
  DBFlux ejecuta sin supervisión como lectura (scripts de MCP `execute_script`
  clasificados `Read` o `Metadata`) se ejecuta con el techo de su clase, nunca
  por encima de `Read`: cada operación, en un
  script o en una sentencia única, se clasifica antes de enviarse y se rechaza
  cuando supera el techo. Se rechazan inserts, updates, replaces, deletes,
  drops, `createCollection`, cualquier `runCommand`/`adminCommand` y un
  `aggregate` con una etapa `$out` o `$merge` a cualquier profundidad; también
  se rechazan las operaciones que los parsers no reconocen (`findOneAndUpdate`,
  `bulkWrite`, `mapReduce`, `createIndex`, `renameCollection`, `getSiblingDB`,
  `distinct`, `watch`, …). También se rechaza un `aggregate` que abre un change
  stream (`$changeStream`), porque nunca termina. El JavaScript del servidor dentro de una lectura (`$where`,
  `$function`) sigue ejecutándose, y las credenciales con privilegios mínimos
  siguen siendo el límite real.
- El DDL no es transaccional (`transactional_ddl: false`); create-database,
  create-collection, alter, views y triggers no están soportados.
- Límites del sandbox de scripts: 64 MiB de memoria, 512 KiB de pila y un
  plazo de 30 segundos de reloj por ejecución. El plazo solo cuenta tiempo de
  JavaScript: una llamada a la base de datos en curso no se puede interrumpir.
  DBFlux no configura `maxTimeMS` en el servidor, así que esa llamada sigue
  hasta que el servidor la termina o hasta que se observa la cancelación de la
  conexión entre documentos.
- La vista Agregación muestra como máximo 1.000 documentos de resultado por ejecución; una etapa que falla en el servidor (un operador desconocido, un `$merge` hacia un destino que el usuario no puede escribir) se informa como error del driver, no se valida de antemano. Antes de ejecutar solo se comprueba la forma de las etapas: un arreglo JSON cuyos elementos nombran cada uno un operador `$`.
- Los campos de los documentos embebidos vuelven ordenados por clave, no en el orden almacenado: el modelo de valores guarda los documentos embebidos en un mapa ordenado. Los campos de primer nivel conservan el orden del documento.
- Un campo de primer nivel con `null` y uno ausente se ven igual en el grid (la exploración rellena con `null` los campos de primer nivel ausentes); los campos anidados sí se distinguen y se muestran como `missing`. Por el mismo motivo, la comprobación de cambios en el servidor ignora los nulos de primer nivel.
- Los enteros escritos desde el grid se guardan como `Int32` si caben y como `Int64` si no, sin importar el ancho que tenía el campo.
- El parser de shell del editor no lee constructores como `NumberDecimal(...)` o `ISODate(...)` dentro de argumentos JSON; las escrituras con tipo pasan por la edición de campos del grid.
- La comprobación de cambios en el servidor compara una lectura nueva del documento con la copia de la página justo antes de escribir; un cambio que llegue entre esa lectura y la escritura no se detecta.
- En el constructor visual, una condición de texto rechaza un valor de 24 dígitos hexadecimales y una condición ObjectId lo envía como `ObjectId`. Una cadena así no se puede buscar como texto desde el constructor. En los campos de consulta es un `ObjectId` solo como valor de `_id`; en otro lugar escribe `{"$oid": "…"}`.
- Los valores decimales en las condiciones del constructor se comparan como double, así que no coinciden con campos `Decimal128`.
- `{"$date": ...}` solo acepta una cadena RFC 3339; las formas numérica y `{"$numberLong": ...}` del JSON extendido no se decodifican.
