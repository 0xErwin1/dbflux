# ClickHouse

Base de datos analítica orientada a columnas sobre HTTP.

## De un vistazo

- **Categoría** — Relacional
- **Query language** — SQL
- **Puerto por defecto** — 8123
- **Esquema de URI** — `http`

## Conexión

El driver habla la interfaz HTTP de ClickHouse en lugar del protocolo nativo,
así que el endpoint es una URL y no un par host/port.

| Campo              | Por defecto             | Notas                                                                         |
| ------------------ | ----------------------- | ----------------------------------------------------------------------------- |
| URL HTTP           | `http://localhost:8123` | los endpoints `https://` se sirven a través de rustls                         |
| Database           | `default`               | delimita el descubrimiento de schema y las queries sin calificar              |
| Timeout de request | `30` segundos           | debe ser mayor que cero                                                       |
| Usuario            | `default`               |                                                                               |
| Contraseña         | —                       | se guarda en el keyring del sistema operativo y se envía como HTTP Basic auth |

## Funcionalidades

- Transporte HTTP(S) bloqueante construido sobre rustls, autenticando con HTTP
  Basic.
- Consola nativa (`NATIVE_CONSOLE`): las tablas acoplan una consola, y el menú
  de una base de datos en la barra lateral abre una en su propia pestaña, que
  ejecuta una línea SQL a la vez mediante `Connection::execute` con la
  validación del editor, la confirmación de queries peligrosas, las filas de
  auditoría y el historial de consultas. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- SQL arbitrario de un solo statement, con respuestas forzadas a `JSONCompact`
  para que los nombres y tipos de columna lleguen junto con las filas.
- El ancho de fila se verifica contra el número de columnas declaradas en cada
  respuesta, así que una respuesta malformada falla con un error claro en lugar
  de desplazar valores entre columnas.
- Descubrimiento de schema desde `system.databases`, `system.tables` y
  `system.columns`: databases, tables, views, columns, engine, sorting y
  partition keys, tamaño en disco y compresión.
- La carga de schema es perezosa por database, así que un servidor con muchas
  databases no paga el costo de todas ellas al conectar.
- Las queries con límite de filas leen su resultado en streaming y dejan de
  leer una fila después del límite, así que un resultado grande vuelve
  truncado en lugar de fallar por el límite de bytes de la respuesta. El
  request activa `cancel_http_readonly_queries_on_client_close`, así que el
  servidor detiene una query de solo lectura cuando el cliente cierra la
  conexión.
- El SQL se envía sin modificaciones por HTTP. El valor `offset` existente se
  envía como parámetro de la URL HTTP; aquí no se certifica su comportamiento
  en el servidor.
- Generación de SELECT visual de solo lectura, usando las reglas de quoting de
  identificadores y literales de ClickHouse.
- Creación de gráficos a partir de resultados de queries, y exportación a CSV y
  JSON.
- Cada request HTTP reporta `dbflux/<versión>` como header `User-Agent`, visible
  en los logs de request del lado del servidor.
- La detección de queries peligrosas usa el `SqlLanguageService` compartido (sin
  override específico de ClickHouse): `ALTER TABLE ... DELETE WHERE ...` y
  `ALTER TABLE ... UPDATE ... WHERE ...` ya se detectan como `Alter` (cualquier
  statement que empiece con `ALTER` se marca sin importar el subcomando), y
  `TRUNCATE`/`DROP` se detectan como de costumbre. `KILL QUERY`/`KILL MUTATION`
  y `OPTIMIZE TABLE ... FINAL` no se marcan — ninguno borra filas ni cambia la
  estructura de la tabla — igual que otros drivers relacionales tratan
  statements administrativos no destructivos comparables.
- Sondeo de privilegio de escritura: tras conectar, revisa el setting de
  servidor `readonly` y `system.grants` para el usuario actual y sus roles de
  sesión activos, para detectar una sesión de solo lectura o un usuario sin
  grants `INSERT`/`ALTER UPDATE`/`ALTER DELETE`, ajustando la política de
  mutación resuelta a solo lectura cuando el servidor rechazaría las
  escrituras de todos modos (sin efectos secundarios; los grants alcanzables
  solo a través de un rol dentro de otro rol no se resuelven y dejan la
  política sin cambios).
- Vistas de tabla (`TableViewFeatures`): la vista Columnas de una tabla lee
  `system.columns`, `system.tables` y `system.parts` para obtener el codec de
  cada columna, su tamaño en disco y sin comprimir, la razón de compresión, la
  posición en la clave de ordenación y la clave de partición, y el motor, las
  claves, el TTL, las partes activas, las filas y el tamaño de la tabla. La
  vista Particiones lista las partes activas, filas, tamaños y rango de clave
  de cada partición desde `system.parts`, de la más reciente a la más antigua.
  La vista Datos incorpora un selector de columnas que nombra en la query solo
  las columnas elegidas, y una estimación de lectura a partir de
  `EXPLAIN ESTIMATE`. Un filtro con una subconsulta, o con `IN` seguido del
  nombre de una tabla, no recibe estimación, porque planificarlo leería esa
  subconsulta o tabla. **Perfilar las primeras 1 000 000 filas** calcula, a
  pedido, la cantidad de nulos, los conteos aproximados de valores distintos
  (`uniq`) y los rangos, y queda registrado en el log de auditoría. Ver [Columnas y
  particiones](../TABLE_VIEWS.md).
- Cliente HTTP compartido: las peticiones pasan por el cliente bloqueante de `dbflux_egress_http` en todas las rutas. En el escritorio habla `http://` y `https://` (TLS verificado, raíces web PKI incluidas) y respeta las variables de entorno `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` y `NO_PROXY` y, en macOS y Windows, la configuración de proxy del sistema (proxies HTTP, SOCKS5 y `https://`); nunca sigue una redirección y decodifica gzip.
- Modo daemon (`dbflux-server`): el driver declara `PROVIDED_STREAM`, así que un proxy (un túnel SSH no está disponible para este driver ahí) le entrega un stream hacia el host real del servidor y no se abre ningún listener local. Un servidor en modo de egress estricto, el predeterminado, solo acepta TLS verificado contra ese nombre de host. Ver `docs/HEADLESS_SERVER.md` § HTTP drivers.

### Manejo de tipos

Los valores se decodifican de forma recursiva, así que un `Map(String,
Array(Nullable(Decimal256)))` llega completamente estructurado en lugar de como
texto crudo:

- Wrappers — `Nullable`, `LowCardinality`
- Contenedores — `Array`, `Tuple`, `Map`, `Nested`
- Números — enteros hasta `UInt256`, `Decimal256`, `BFloat16`, `Bool`
- Tiempo — `Date32`, `DateTime64`
- Otros — `Enum16`, `Nothing`

## Limitaciones

- Sin túneles SSH.
- Sin transacciones, prepared statements ni cancelación de query. Los timeouts
  de statement explícitos, y los límites de filas en queries de métricas o
  inspectores de instancia, se rechazan antes del despacho. Un error que el
  servidor reporta después del corte del límite de filas no se ve, porque la
  lectura se detiene en el corte: el resultado se muestra como truncado. El timeout HTTP de
  transporte configurado sigue vigente, pero no garantiza detener el trabajo
  ni las mutaciones en el servidor. Una query sin límite puede alojar todo el
  resultado en memoria (dentro del límite del cuerpo HTTP). El driver no
  reporta soporte de lock-timeout.
- Sin soporte estructurado de `INSERT`, `UPDATE`, `DELETE`, DDL ni transferencia
  de datos. El SQL de escritura solo se ejecuta cuando se escribe explícitamente
  en el editor, así que la grilla es de solo lectura y el driver no es un
  destino de transferencia.
- Un statement SQL por request; los scripts multi-statement no se procesan por
  lotes.
- Los cuerpos de respuesta HTTP están limitados a 128 MiB. El límite se aplica
  a las queries sin límite de filas, y a las que lo tienen solo cuando las filas
  conservadas por sí solas lo superan.
- Las zonas horarias con nombre de ClickHouse no se interpretan del lado del
  cliente. Los timestamps ISO con un offset se manejan correctamente; los
  timestamps sin uno se tratan como UTC.
- Todavía sin métricas de instancia ni instance inspector
  (`INSTANCE_METRICS`/`INSTANCE_INSPECTOR` no se declaran). A diferencia de
  DynamoDB y CloudWatch, ClickHouse no tiene un servicio de métricas externo al
  cual apuntar en su lugar: `system.metrics`, `system.events` y
  `system.processes` son candidatos naturales para un futuro `InstanceCatalog`,
  así que esto está planeado y no excluido permanentemente.
- Aplicación de solo lectura: una petición que DBFlux ejecuta sin supervisión como lectura (scripts de `execute_script` en MCP clasificados `Read` o `Metadata`, auto-refresh del editor) se envía con el ajuste por petición `readonly = 2`, de modo que ClickHouse rechaza escrituras, DDL e intentos de cambiar `readonly`. El ajuste no limita lo que una lectura puede alcanzar; las credenciales de base de datos con privilegios mínimos siguen siendo el límite real.
- La estimación de lectura es una cota superior: un `LIMIT` puede detener la
  lectura antes. Sus bytes escalan el tamaño en disco de cada columna leída por
  la proporción de gránulos que toca la lectura, así que son una aproximación.
- **Perfilar las primeras 1 000 000 filas** lee las primeras filas que devuelve
  el servidor, no una muestra aleatoria. En una tabla MergeTree siguen la clave
  de ordenación, así que el rango de una columna inicial de esa clave puede ser
  más estrecho que el de la tabla.
- En un servidor headless en modo de egress estricto (`egress_tls = "true"`) solo se acepta una URL `https://`, sin excepción para loopback ni para conexiones sin contraseña, y no se leen las variables de entorno de proxy; en modo relajado se aplican las reglas del escritorio, salvo que se rechaza una dirección link-local. El escritorio lee las variables de entorno de proxy y la configuración de proxy del sistema de macOS y Windows, admite proxies HTTP, SOCKS5 y `https://` (un proxy `https://` necesita un host Unix y se rechaza en los demás, sin contactarlo nunca en claro), y nunca sigue una redirección.
