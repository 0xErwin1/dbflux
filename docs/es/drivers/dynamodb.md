# DynamoDB

Base de datos NoSQL clave-valor y de documentos gestionada por AWS.

## De un vistazo

- **Categoría** — Documento
- **Lenguaje de query** — Expresiones DynamoDB
- **Esquema de URI** — `dynamodb`

Driver de AWS DynamoDB para DBFlux, construido sobre el SDK
[`aws-sdk-dynamodb`](https://crates.io/crates/aws-sdk-dynamodb).

## Funcionalidades

- Driver NoSQL gestionado clasificado como `DatabaseCategory::Document` con un
  envelope de comandos `QueryLanguage::Custom("DynamoDB")`; el editor usa una
  sintaxis específica de DynamoDB, no SQL.
- Configuración de conexión AWS vía región, perfil con nombre y override de
  endpoint opcional (para DynamoDB Local o endpoints VPC). `deployment_class` es
  `CloudManaged`.
- Descubrimiento de tables con `ListTables` y `DescribeTable`, mapeando la
  metadata de clave de partition key (PK), sort key (SK) y Global/Local
  Secondary Index (GSI/LSI) a las abstracciones de schema de DBFlux.
- Ejecución nativa de envelope de comandos para `scan`, `query`, `put`, `update`
  y `delete`. El generador de queries emite envelopes de vista previa con forma
  de scan y anota que la ejecución puede optimizarse a `Query` cuando el filtro
  coincide con el key schema de la table. El límite propio del envelope sigue
  aplicándose.
- `execute` aplica `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que las
  queries del editor llevan el límite de filas del editor.
- Opciones de lectura para el direccionamiento de índices, control de lectura
  consistente y una política de fallback de traducción de filtros (filtro del
  lado del servidor vs. fallback del lado del cliente; el filtrado del lado del
  cliente se rechaza cuando la política de fallback está configurada para
  rechazar).
- Operadores WHERE en filtros semánticos: `Eq`, `Ne`, `Gt`, `Gte`, `Lt`, `Lte`,
  `In`, `NotIn`, y el lógico `And`/`Or` (ver Limitaciones para `Not`).
- Mutaciones: insert (`put`), update y delete (`INSERT`/`UPDATE`/`DELETE`). Las
  escrituras por lotes soportan hasta 25 items (`max_insert_values: 25`,
  `supports_batch: true`) con reintento acotado para items de batch-write no
  procesados.
- Soporte de upsert de un solo item vía un update condicional con fallback a
  put; el mapa de clave se resuelve desde el filtro o el payload de update
  (partition key requerida, sort key requerida cuando la table define una).
- Ruta de update multi-item (`update` con `many=true`) usando una expresión de
  update compartida.
- Documentos anidados y arrays mapeados a la vista de árbol de documentos
  (`NESTED_DOCUMENTS`, `ARRAYS`).
- DDL: drop table (`supports_drop_table: true`).
- Paginación vía page tokens (`PaginationStyle::PageToken`).
- Identidad del cliente: cada request lleva `dbflux-<versión>` como app name del
  SDK de AWS, visible en el campo `userAgent` de CloudTrail.
- Modo daemon (`dbflux-server`): el driver declara `PROVIDED_STREAM`, así que un proxy (un túnel SSH no está disponible para este driver ahí) le entrega un stream hacia el host real del servicio y no se abre ningún listener local. Un servidor en modo de egress estricto, el predeterminado, solo acepta TLS verificado contra ese nombre de host. Ver `docs/HEADLESS_SERVER.md` § AWS drivers.

## Limitaciones

- Una conexión importada solo conserva un perfil con nombre o un endpoint personalizado si lo permites en la vista previa de la importación, porque las solicitudes a ese endpoint se firman con credenciales de AWS.
- El campo `profile` (perfil con nombre de AWS) es un campo de formulario
  `AuthProfileRef`. El seam genérico de portabilidad
  (`DbDriver::export_field_hint`) mapea todos los campos `AuthProfileRef` a
  `RequiredOnImport`, así que el valor del campo se omite de cualquier bundle
  exportado y los destinatarios deben suministrar o crear un auth profile
  coincidente al momento de importar. No se requiere ningún override específico
  del driver.
- Los tiempos máximos explícitos de ejecución se rechazan antes de ejecutar,
  incluso si son cero. La cancelación de query no está soportada; el driver
  devuelve `NotSupported` para las solicitudes de cancelación.
- El límite de filas del request no se envía como `Limit` de DynamoDB, que
  cuenta ítems evaluados. PartiQL `SELECT` y los envelopes Scan/Query recortan
  localmente los ítems devueltos y marcan el resultado como truncado solo cuando
  el límite descartó ítems; un resultado truncado no lleva token de paginación.
  Las escrituras aceptan el límite y lo ignoran.
- PartiQL `SELECT` lee una primera página completa (hasta 1 MB) antes de
  recortarla, así que una query con límite consume tanta capacidad de lectura
  como una sin límite. PartiQL devuelve solo la primera página y expone un
  token para la siguiente, pero `QueryRequest` no admite un token de entrada.
- Los límites de filas acotan las filas devueltas, no los bytes ni el trabajo
  del servidor DynamoDB.
- La API de envelope de comandos no expone PartiQL ni operaciones de transacción
  de DynamoDB; las transacciones están deshabilitadas (`supports_transactions:
  false`).
- El upsert de un solo item está soportado (`supports_upsert: true`); `update`
  con `many=true` y `upsert=true` juntos se rechaza (`update_many_with_upsert`).
- El update masivo y el delete masivo no están soportados
  (`supports_bulk_update: false`, `supports_bulk_delete: false`), y `RETURNING`
  no está soportado.
- Los filtros semánticos no soportan expresiones `NOT` ni operadores fuera del
  conjunto soportado; los operadores no soportados devuelven `NotSupported`.
- Sin formulario SSL (TLS es manejado por el transporte del SDK de AWS), sin
  schemas, y sin DDL más allá de drop-table (sin creación/alteración de table,
  sin creación de índices).
- Las requests de agregación no están soportadas por el planificador semántico.
- El browsing de collections en la capa de request del núcleo permanece basado
  en offset, mientras que la API subyacente está basada en page-token.
- Sin sondeo de privilegio de escritura: `Connection::probe_write_privilege`
  se queda intencionalmente en el valor por defecto del trait
  (`WritePrivilege::Unknown`), ya que un chequeo confiable necesitaría
  `iam:SimulatePrincipalPolicy`, un permiso que el rol conectado típicamente
  no tiene.
- Sin métricas de instancia ni instance inspector (`INSTANCE_METRICS`/
  `INSTANCE_INSPECTOR` no se declaran): las métricas del lado del servidor de
  DynamoDB ya viven en CloudWatch, así que un `InstanceCatalog` por driver
  duplicaría esa superficie en lugar de agregar una nueva.
- Sin constructor visual de consultas de documentos (`DocumentFeatures::VISUAL_BUILDER`
  no se declara): el botón Constructor de la cabecera de la colección aparece
  deshabilitado para las tablas de DynamoDB.
- En un servidor headless en modo de egress estricto (`egress_tls = "true"`) un endpoint personalizado debe ser una URL `https://` con un nombre de host DNS (sin dirección IP, `localhost` ni información de usuario); se rechaza una variable `AWS_ENDPOINT_URL*` o una entrada `endpoint_url`/`services` en el perfil de `~/.aws` en uso; se rechaza `credential_process`; y los endpoints de credenciales del servicio de metadatos de EC2 y del contenedor de ECS no están disponibles porque usan http sin cifrar. Una autoridad certificadora privada solo es de confianza cuando el `egress_ca_file` del daemon la nombra. En modo relajado, el endpoint personalizado también puede usar `http://`, una dirección IP o `localhost`, pero nunca una dirección link-local; se mantienen los rechazos de las variables de endpoint, de los endpoints de `~/.aws` y de `credential_process`.
