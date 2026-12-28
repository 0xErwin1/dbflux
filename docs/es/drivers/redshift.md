# Amazon Redshift

Data warehouse gestionado por AWS, compatible a nivel de wire protocol con
PostgreSQL. Solo lectura.

## De un vistazo

- **Categoría** — Relacional
- **Query language** — SQL
- **Puerto por defecto** — 5439
- **Esquema de URI** — `redshift`

Driver de Amazon Redshift para DBFlux (v1 de solo lectura), construido
directamente sobre el cliente de wire protocol
[`postgres`](https://crates.io/crates/postgres) en lugar de sobre
`dbflux_driver_postgres`.

## Funcionalidades

- Límite de tiempo al conectar: la conexión (TCP, TLS e inicio de sesión) falla tras 30 s, o el `connect_timeout` de la URI (`0` quita el límite), multiplicado por el número de direcciones del host. Las direcciones comparten ese total, así que un servidor que acepta TCP y luego no responde puede agotarlo. No cubre la apertura de un túnel SSH ni la conexión de un stream proporcionado. En una conexión directa, el keepalive de TCP detecta después un servidor desaparecido en unos 2 minutos, salvo que la URI defina sus propios valores; no puede hacerlo a través de un túnel SSH ni de un stream proporcionado.
- Driver relacional (`DatabaseCategory::Relational`, `QueryLanguage::Sql`) que
  habla el protocolo wire de PostgreSQL contra un cluster de Redshift o un
  endpoint de Redshift Serverless.
- Consola nativa (`NATIVE_CONSOLE`): las tablas acoplan una consola, y el menú
  de una base de datos en la barra lateral abre una en su propia pestaña, que
  ejecuta una línea SQL a la vez mediante `Connection::execute` con la
  validación del editor, la confirmación de queries peligrosas, las filas de
  auditoría y el historial de consultas. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- Formulario de conexión con host, port (por defecto `5439`), database, user,
  password, SSL/`sslmode`
  (`disable`/`allow`/`prefer`/`require`/`verify-ca`/`verify-full`), un modo de
  URI de conexión (`redshift://...`, normalizado internamente a
  `postgresql://...`), y túnel SSH. Como en libpq, `verify-ca` valida solo la
  cadena de certificados y `verify-full` además comprueba el nombre del host.
- Confianza TLS personalizada y TLS mutuo: para `verify-ca`/`verify-full` se
  agrega un archivo de CA raíz privada fijada (PEM) al almacén de confianza además de las
  raíces del sistema, incluido cada certificado de un bundle como
  `redshift-ca-bundle.crt` de AWS (los modos que no validan la cadena lo ignoran), y un certificado de cliente + clave privada (PEM/PKCS#8)
  habilitan el TLS mutuo. El material del certificado se carga por conexión
  desde las rutas configuradas en el formulario; la validación nunca se debilita
  (`verify-ca`/`verify-full` siguen rechazando un certificado no confiable). Un
  archivo de certificado/clave faltante, ilegible o malformado se muestra como
  un error de conexión claro en lugar de recurrir silenciosamente al almacén de
  confianza del sistema, y el contenido de la clave privada nunca se registra en
  logs.
- Introspección de schema sobre `information_schema` para databases, schemas,
  tables, views y columns, con clasificación de `ColumnKind`
  (timestamp/integer/float/text) reflejando los OIDs estándar de PostgreSQL.
- Los tipos extendidos exclusivos de Redshift (`SUPER`, `VARBYTE`, `GEOMETRY`,
  `GEOGRAPHY`, `HLLSKETCH`) se clasifican como `ColumnKind::Text` y se
  renderizan como texto; cualquier otro OID no reconocido recurre a una
  decodificación defensiva a texto UTF-8 en lugar de causar un panic.
- Los detalles de table exponen metadata de almacenamiento específica de
  Redshift a través del seam genérico `TableInfo.storage_hints` (leído de
  `SVV_TABLE_INFO` y `PG_TABLE_DEF`): distribution key
  (`KEY`/`EVEN`/`ALL`/`AUTO`, con la columna clave cuando aplica) y sort key
  (compuesta o interleaved, con sus columnas ordenadas). Las constraints
  declaradas de primary key, foreign key y unique se siguen exponiendo a través
  de las formas de metadata estándar del núcleo, cada una etiquetada como
  advisory/no forzada — Redshift acepta pero nunca fuerza estas constraints, y
  no se fabrica ninguna lista de índices a partir de ellas.
- La ejecución de queries (`SELECT`/browse) devuelve filas con columnas tipadas
  a través de la ruta estándar `Connection::execute`; la cancelación de query
  está soportada a través del token de cancelación del cliente de wire protocol.
  Una cancelación apunta a la sentencia que estaba en ejecución cuando se
  pidió; si llega al driver cuando esa sentencia ya terminó, no se envía. El
  servidor aplica la cancelación de forma asíncrona, así que una solicitud
  enviada justo cuando la sentencia termina todavía puede alcanzar la siguiente.
- `RedshiftErrorFormatter` mapea fallos comunes de conexión y de query
  (timeouts, conexiones rechazadas, fallos de autenticación, clusters
  inalcanzables, errores de query con `SQLSTATE`) a mensajes claros formateados
  por el driver en lugar de output de debug crudo.
- Reporta `application_name` como `dbflux/<version>` en cada conexión, salvo
  que la URI de conexión ya defina su propio parámetro de query
  `application_name`.
- Vistas de tabla (`TableViewFeatures`): la vista Columnas de una tabla lee
  `pg_attribute` para obtener la codificación de cada columna
  (`format_encoding`), su posición en la clave de ordenación (compuesta o
  intercalada) y la clave de distribución, y `svv_table_info` para el estilo de
  distribución, las filas, el tamaño (contado en bloques de 1 MB) y la
  proporción sin ordenar de la tabla. La vista Datos incorpora un selector de
  columnas que nombra en la query solo las columnas elegidas. Ver [Columnas y
  particiones](../TABLE_VIEWS.md).
- Informa dónde rechazó el servidor un statement: un error de sintaxis o un nombre desconocido lleva la posición del token ofensor (`ErrorPosition::Original`, un índice de caracteres base 1 que el driver convierte en un desplazamiento en bytes dentro del SQL enviado), y el editor marca ese token. Se ignora una posición dentro de una query generada por el servidor (`ErrorPosition::Internal`). El editor marca el token solo mientras el texto enviado siga coincidiendo con el del editor: una edición antes de que vuelva el error, o un cambio del texto antes de enviarlo, no deja marca.
- Daemon headless, egress estricto (C1'): un perfil cuyos ajustes de conexión llevan `egress_tls = "true"` (el daemon lo pone en todo perfil de Redshift que sirve en modo de egress estricto, el predeterminado; en modo relajado el perfil se conecta tal como está configurado) solo conecta con `verify-full`. Cualquier otro modo se rechaza con un mensaje que lo nombra antes de marcar nada: `disable`, `allow`, `prefer`, `require`, `verify-ca`, un modo mal escrito y uno sin definir (ambos se leen como `prefer`), tanto en el formulario como en una URI `redshift://`/`postgresql://` (una URI sin `sslmode` es `prefer`). Una CA raíz propia sigue aceptándose, y un valor del ajuste que no sea `true` ni `false` rechaza la conexión. Redshift no tiene la excepción del loopback del bastión.
- Daemon headless, streams provistos (C6): el driver declara `PROVIDED_STREAM` e implementa `DbDriver::connect_with_transport`. A través de un proxy o un túnel SSH el daemon le entrega un stream conectado y el driver ejecuta su protocolo sobre él, con el certificado verificado contra el nombre real del cluster (el ClientHello TLS lo lleva como nombre de servidor) y sin ningún listener en un puerto local. La cancelación de una query abre su propio stream por el mismo dialer y sobre TLS cuando la sesión usó TLS. `ssh_host_key_pin` (`SHA256:<base64>`) fija la clave de host del bastión para un túnel que abre el propio driver.

## Limitaciones

- Los tiempos máximos de sentencia se rechazan antes de validar la consulta de solo lectura o prepararla. Un límite de filas del request transmite las filas y conserva solo las que entran en el presupuesto, como el driver de PostgreSQL, pero el resultado se sigue leyendo hasta el final; no hay un límite de trabajo del servidor. La prueba de rechazo temprano usa PostgreSQL 16 descartable para comprobar la compatibilidad del protocolo, no un clúster Redshift.

- Solo lectura: `DriverMetadata.capabilities` omite `INSERT`, `UPDATE`,
  `DELETE`, `RETURNING`, `BULK_INSERT`, `TRUNCATE_TABLE`, y todas las flags de
  DDL/DDL-transaccional. No hay edición inline en la grilla ni
  mutation/visual-query builder para este driver. `Connection::execute` además
  rechaza cualquier statement que no sea de lectura a nivel del wire con un
  error explícito, así que un intento de escritura nunca se convierte en un
  no-op silencioso.
- Solo un statement por vez: `Connection::execute` ejecuta un statement de solo
  lectura a la vez. La entrada multi-statement (p. ej. `SELECT 1; SELECT 2`) se
  rechaza con un error explícito antes de llegar al wire; se permite un único
  `;` final opcional, y `;` dentro de literales de cadena, identificadores
  entrecomillados o comentarios no se trata como separador.
- Sin capacidad `INDEXES`: Redshift no tiene estructuras de índice reales, así
  que `TableDetails.indexes` siempre es `None` en lugar de sintetizarse a partir
  de la primary key (no forzada).
- Sin triggers: Redshift no soporta triggers, así que ninguno se descubre ni se
  expone.
- Sin autenticación basada en IAM/SSO. Solo se soporta username/password
  (opcionalmente vía túnel SSH); el `GetClusterCredentials` basado en IAM de
  Redshift y los flujos de SSO por navegador no están implementados.
- Los certificados de cliente para TLS mutuo deben suministrarse como un
  certificado PEM más una clave privada PEM PKCS#8 (ambos se configuran como
  rutas de archivo separadas); no se acepta un bundle PKCS#12 combinado. El
  parseo PEM y el manejo de errores de la ruta de carga de CA raíz/certificado
  de cliente están cubiertos por pruebas unitarias, pero el handshake TLS de
  extremo a extremo contra un cluster respaldado por una CA privada o que
  requiere un certificado de cliente solo se valida mediante una prueba de
  integración en vivo marcada `#[ignore]`
  (`redshift_live_verify_full_with_private_ca_and_client_cert`), ya que no
  existe ningún motor de Redshift local ni basado en Docker.
- Sin soporte de `COPY`/`UNLOAD` ni integración de transferencia de
  datos/exportación masiva específica de Redshift.
- Sin visualización de plan de query (el output de `EXPLAIN` no se parsea ni se
  renderiza).
- Sin métricas de instancia ni inspector de instancia
  (`INSTANCE_METRICS`/`INSTANCE_INSPECTOR` no están declaradas).
- Sin sondeo de privilegio de escritura: `Connection::probe_write_privilege`
  se queda intencionalmente en el valor por defecto del trait
  (`WritePrivilege::Unknown`), ya que el driver ya rechaza toda sentencia de
  mutación a nivel de wire, sin importar los grants reales del rol conectado.
- Los valores de OID de tipo extendido usados para
  `SUPER`/`VARBYTE`/`GEOMETRY`/`GEOGRAPHY`/`HLLSKETCH`, y las formas exactas de
  query de `SVV_TABLE_INFO`/`PG_TABLE_DEF` usadas para los storage hints, solo
  se validan mediante pruebas de integración en vivo marcadas `#[ignore]`
  (`crates/dbflux_driver_redshift/tests/live_integration.rs`), ya que no existe
  ningún motor de Redshift local ni basado en Docker. Ejecútalas explícitamente
  contra un cluster real con `cargo nextest run -p dbflux_driver_redshift
  --run-ignored all`.
- Los valores `NUMERIC`/`DECIMAL` SÍ se decodifican: el driver parsea el formato
  wire binario `NUMERIC` de PostgreSQL directamente a una cadena
  `Value::Decimal` exacta (reconstrucción de parte entera/fraccionaria a la
  escala declarada de la columna, más `NaN`/±`Infinity`). Los payloads
  malformados recurren a un fallback seguro en lugar de corromper datos. El
  decodificador binario está cubierto por pruebas unitarias sobre payloads wire
  sintéticos; la fidelidad de extremo a extremo solo se valida contra un cluster
  real vía las pruebas de integración marcadas `#[ignore]`.
- Aplicación de solo lectura: una petición que DBFlux ejecuta sin supervisión como lectura (scripts de `execute_script` en MCP clasificados `Read` o `Metadata`, auto-refresh del editor) también se ejecuta en `BEGIN READ ONLY` y se revierte, además del rechazo propio del driver a las sentencias que no son lecturas. Las funciones con efectos externos no se detienen; las credenciales de base de datos con privilegios mínimos siguen siendo el límite real.
- La vista Columnas no tiene tamaños por columna, porque requieren acceso a
  `stv_blocklist`, ni vista de particiones, estimación de lectura o perfil de
  filas. Solo la cubren pruebas unitarias y no se comprobó contra un clúster
  Redshift real.
- Por un stream provisto se rechaza una URI de conexión que lista varios hosts o un socket unix, porque el stream lleva a un solo host; y no existe un emulador de Redshift, así que la ruta del stream se cubre con tests unitarios con un servidor de protocolo falso y con un test live `#[ignore]` que ejecuta el mismo protocolo contra PostgreSQL 16 con TLS (`tests/provided_stream_live.rs`). Una cancelación sobre una sesión que usó TLS ahora también se envía por TLS, con el conector que abrió la sesión; antes siempre iba en claro.
