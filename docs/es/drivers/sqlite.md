# SQLite

Base de datos embebida basada en archivos.

## De un vistazo

- **Categoría** — Relacional
- **Query language** — SQL
- **Esquema de URI** — `sqlite`

## Funcionalidades

- Driver relacional SQLite embebido usando rutas de base de datos basadas en
  archivos.
- Consola nativa (`NATIVE_CONSOLE`): las tablas acoplan una consola, y el menú
  de una base de datos en la barra lateral abre una en su propia pestaña, que
  ejecuta una línea de sentencia SQL a la vez mediante `Connection::execute`
  con la validación del editor, la confirmación de queries peligrosas, las
  filas de auditoría y el historial de consultas. El driver aplica
  `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), así que los comandos de la
  consola llevan el límite de filas del editor.
- Soporta ejecución de SQL, descubrimiento de schema, vistas, índices, foreign
  keys, constraints CHECK, y constraints UNIQUE.
- Soporta cancelación de queries vía los handles de interrupt de SQLite,
  respaldados por un progress handler que revisa el pedido de cancelación
  mientras corre una sentencia, así que una cancelación que llega antes de que
  empiece la primera sentencia igual termina la query.
- Incluye generación de SQL/código para CRUD, índices, reindex, create table, y
  drop table.
- Una tabla nueva creada mediante el schema diff declara sus foreign keys dentro de `CREATE TABLE` (`CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE`), porque SQLite no puede agregarlas después; las tablas se crean primero la referenciada y un ciclo entre tablas nuevas se rechaza. El texto simple de «Generar SQL → CREATE TABLE» no cambia y no incluye foreign keys.
- Los scripts multi-sentencia (varias sentencias separadas por `;`) se dividen y
  ejecutan sentencia por sentencia, cada una a través del camino preparado
  tipado, devolviendo un result set por sentencia. (`rusqlite::prepare` solo
  parsea la primera sentencia de un string, así que un script debe dividirse.)
- Aplica el límite de filas solicitado en toda sentencia única que produce filas
  (`SELECT`, `PRAGMA`, `EXPLAIN`, `WITH ... SELECT`, `VALUES` y DML con
  `RETURNING`) reteniendo solo las filas pedidas durante la iteración: la iteración drena hasta el final, así que
  los efectos de una mutación siempre se completan, un error tardío por fila
  aún se propaga, y el resultado informa cuando se omitieron filas.
- Ejecuta un lote multi-sentencia con límite de filas sentencia por sentencia,
  con un único presupuesto de filas compartido por todo el pedido. El lote se
  divide con el lexer propio de SQLite, así que una barra invertida no es un
  escape y los punto y coma dentro de literales, comentarios y cuerpos de
  triggers no dividen una sentencia; los comentarios o punto y coma finales no
  crean una sentencia extra. Cada sentencia que produce filas retiene filas solo
  mientras quede presupuesto, las sentencias posteriores al agotamiento del
  presupuesto se siguen ejecutando, y el lote se detiene en el primer fallo
  exactamente como un lote sin límite.
- Rechaza, antes de cualquier preparación o ejecución, los pedidos que no puede
  acotar de forma segura: un pedido con límite de filas dirigido a instance
  metrics o inspectors, y un statement timeout solicitado.
- Motor de transferencia de datos: carga masiva nativa multi-fila con `INSERT`
  (`BULK_INSERT`), DDL `CREATE TABLE` nativo del driver a partir de las columnas
  de una tabla origen, y un toggle de integridad referencial por conexión
  (`PRAGMA foreign_keys`) para migraciones seguras con FK.
- Informa dónde rechazó SQLite un statement, cuando SQLite da una posición: un error de sintaxis con un token ofensor lleva su desplazamiento en bytes (`rusqlite::Error::SqlInputError`), desplazado por el inicio del statement cuando es uno de varios en un script, y el editor marca ese token. El editor marca el token solo mientras el texto enviado siga coincidiendo con el del editor: una edición antes de que vuelva el error, o un cambio del texto antes de enviarlo, no deja marca. Un error sin token, como un `SELECT * FROM` incompleto, no tiene posición ni marca.
- Plan de query estructurado (`Connection::query_plan`): ejecuta `EXPLAIN QUERY
  PLAN` sobre exactamente un statement, así que el statement no se ejecuta, y
  construye el árbol del plan a partir de las filas `id`/`parent` (operación,
  relación, índice, condición de acceso). SQLite no reporta costos ni
  estimaciones de filas. Un query con varios statements, o uno vacío, se rechaza
  antes de enviar nada.
- Renombrado de columna mediante el schema diff: `ALTER TABLE ... RENAME COLUMN
  ... TO ...` nativo (`CodeGenerator::generate_rename_column`), sin reconstruir
  la tabla, clasificado como `Admin`. Un renombrado o una columna añadida pueden
  combinarse con una alteración o eliminación administrada en una misma
  selección: primero se ejecuta la alteración o eliminación (una columna
  renombrada se direcciona por su nombre anterior) y después los renombrados y
  las altas en una transacción nativa. Esa solicitud no es atómica por tabla y
  la vista previa lo indica: si fallan las altas o los renombrados, el cambio
  previo de la tabla permanece aplicado. Las altas y los renombrados se validan
  al planificar (nombres existentes, NOT NULL sin valor por defecto, valores por
  defecto no constantes), de modo que una solicitud que no puede tener éxito se
  rechaza completa antes de ejecutar nada.

## Limitaciones

- Una conexión importada cuya ruta está en un recurso compartido de red (`\\host\share`, o una URI `file:` que nombra otro host) solo la conserva si lo permites en la vista previa de la importación.
- Driver solo de archivo local; sin transporte de red, túnel SSH, ni modo
  TLS/SSL.
- El límite de filas solicitado es un tope de retención, no un límite del
  motor: la sentencia sigue ejecutándose hasta el final dentro del motor
  embebido, todas las filas que pasan el tope se observan y descartan, y no se
  aplica ningún presupuesto de bytes, memoria ni tiempo — las asignaciones del
  sorter y de `RETURNING` no están acotadas por el tope. Una mutación con
  límite de filas completa todos sus efectos.
- Dividir un lote con límite de filas no prepara nada, pero consulta el texto de
  la sentencia con el lexer de SQLite en cada `;`, lo que es cuadrático en la
  longitud de una sentencia con muchos punto y coma dentro de literales,
  comentarios o cuerpos de triggers. Los lotes sin límite mantienen el
  comportamiento previo de división y ejecución.
- Sin límite de filas, `WITH ... SELECT`, `VALUES` y DML con `RETURNING`
  mantienen el comportamiento previo: reportan un error de ejecución no
  soportada después de que la sentencia ya se ejecutó.
- Un pedido con límite de filas dirigido a las instance metrics o inspectors
  del driver se rechaza antes del lock de conexión o de cualquier dispatch — el
  tipo público de pedido puede llevar esos contextos aunque el driver no
  anuncie instance catalog — mientras que los pedidos sin tope mantienen el
  comportamiento existente.
- Un statement timeout solicitado (`QueryRequest::statement_timeout`) no está
  soportado y se rechaza antes de la ejecución. Los queries normales sin tope
  siguen siendo cancelables por la vía de interrupción existente.
- Las constraints de clave primaria, clave foránea, unique y check no pueden
  agregarse, eliminarse ni modificarse mediante el schema diff: SQLite no tiene
  una forma de `ALTER TABLE` para ellas y requerirían reconstruir la tabla. Todo
  cambio de ese tipo se rechaza con un motivo que nombra a SQLite; las
  alteraciones administradas de tablas nunca las incluyen.
- Driver solo SQL; no expone APIs de documentos ni de key-value.
- El modelo de schema de SQLite no tiene un equivalente de namespace
  multi-schema del lado del servidor.
- No existe la sentencia `TRUNCATE TABLE`; la opción de carga Truncate del motor
  de transferencia de datos no está disponible para destinos SQLite
  (`DriverCapabilities::TRUNCATE_TABLE` no está fijado).
- El descubrimiento del esquema lista solo las columnas con nombre de un índice: una columna de expresión, como `lower(name)` en `CREATE INDEX ... ON t (lower(name), id)`, queda fuera de la lista de columnas del índice.
- Aplicación de solo lectura: una petición que DBFlux ejecuta sin supervisión como lectura (scripts de `execute_script` en MCP clasificados `Read` o `Metadata`, auto-refresh del editor) se ejecuta bajo `PRAGMA query_only`, que se comprueba antes de cada sentencia y se restaura después, y se rechaza dentro de una transacción abierta. SQLite rechaza entonces las escrituras en la base de datos, pero no los efectos de extensiones cargadas ni de funciones definidas por la aplicación; los permisos de archivo siguen siendo el límite real.
- Los planes de query analizados (valores reales y tiempos) no están soportados; SQLite no tiene `EXPLAIN ANALYZE`, así que la vista de plan solo ofrece la estimación.

## Capacidades de DDL

### DDL transaccional

SQLite soporta **DDL transaccional** — las operaciones manuales de DDL pueden
envolverse en transacciones y revertirse con rollback:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone TEXT NULL;
-- Prueba el cambio
ROLLBACK;  -- Seguro de revertir si algo sale mal
```

Las alteraciones administradas de tablas son diferentes: su planificador requiere
una conexión en autocommit porque el driver controla la transacción por tabla.

### ALTER TABLE administrado

Para una solicitud que solo contiene `DROP COLUMN`, DBFlux usa primero la ruta
nativa `DROP COLUMN` de SQLite cuando la versión de SQLite enlazada la soporta.
Los drops nativos conservan las reglas de aceptación de SQLite; no están
limitados por la gramática de reconstrucción. DBFlux sigue verificando
previamente las dependencias conocidas y SQLite vuelve a validar la solicitud al
ejecutarse. Un drop se rechaza en la preparación, con el nombre del CHECK, cuando
un CHECK conservado usa la columna eliminada («SQLite native DROP found known
dependency: CHECK constraint on main.{table}.{owner} uses selected column
{column}», o «table CHECK constraint {clause} on main.{table}» si es de tabla).
Una tabla que la gramática de reconstrucción no puede analizar omite esta
comprobación, y el CHECK propio de una columna nunca impide eliminarla.

Para cambios seleccionados de tipo, nulabilidad o valor predeterminado, y para
un drop aislado cuando la versión de SQLite enlazada no dispone de `DROP COLUMN`
nativo, DBFlux usa una reconstrucción conservadora de una tabla del esquema
`main`. Una solicitud de reconstrucción también puede combinar esos cambios de
columna con drops.

La reconstrucción copia las filas retenidas sin casts, conversión ni backfill.
Preserva exactamente la identidad de fila comprobada y los valores almacenados;
un valor predeterminado modificado solo se aplica a inserciones futuras. Por ello,
hacer una columna obligatoria puede fallar si las filas existentes son
incompatibles. Las filas que ya incumplen una CHECK (posible si se escribieron bajo `PRAGMA ignore_check_constraints`) hacen fallar la copia; la reconstrucción se revierte con «SQLite rebuild cannot copy existing rows: they violate CHECK constraint {name or expression}» y la sugerencia «Fix or remove the rows that violate the CHECK constraint, then retry».

La preparación es de solo lectura. La vista previa expuesta mediante la UI
genérica y MCP es una descripción inmutable e ilustrativa del ciclo de vida, no
SQL ejecutable para aplicar. El driver administra la tabla de reemplazo privada,
la copia y comparación exacta, el reemplazo de la tabla origen, la restauración
de índices explícitos comprobados y la validación final.

Cada reconstrucción es atómica para una única tabla. Ante un fallo, el driver
verifica el rollback y la restauración de los ajustes de conexión. Los fallos de
limpieza siguen siendo visibles; un estado de transacción incierto o un fallo al
restaurar los ajustes pone la conexión en cuarentena hasta reconectarla. No existe
atomicidad entre tablas.

#### Alcance de la reconstrucción

La ruta de reconstrucción solo acepta formas de tabla que puede demostrar seguras
en el esquema `main`. Conserva literalmente las constraints CHECK de columna y
de tabla y las expresiones DEFAULT entre paréntesis, y rechaza un cambio cuando
una CHECK conservada usa una columna eliminada o cambiada, o califica una
columna con el nombre de la tabla. También conserva literalmente las columnas
generadas (`GENERATED ALWAYS AS (expr)` o `AS (expr)`, `STORED` o `VIRTUAL`) y
las excluye de la copia de filas, porque SQLite las recalcula. Los valores
`STORED` conservados se comparan con las filas de origen, de modo que una
reconstrucción que cambiaría alguno falla y se revierte. Una columna generada se puede eliminar pero no modificar, y no se
puede eliminar ni modificar una columna que usa una columna generada
conservada. Rechaza, por ejemplo, las columnas ocultas de tablas virtuales, `AUTOINCREMENT`, `STRICT`, `WITHOUT ROWID`, vistas o triggers,
índices de expresión o parciales, esquemas adjuntos y transacciones activas del
llamador. Un valor predeterminado se puede conservar, quitar o establecer como un único literal (número, cadena, blob, `NULL`, `TRUE`, `FALSE` o `CURRENT_*`); establecerlo como expresión se rechaza antes de ejecutar nada («SQLite rebuild cannot reconstruct main.{table}: a DEFAULT change must be a single literal value (number, string, blob, NULL, TRUE, FALSE, CURRENT_TIME, CURRENT_DATE or CURRENT_TIMESTAMP), not an expression: {value}»). Estos límites solo se aplican a las reconstrucciones: un drop nativo
aislado que sea aplicable no se rechaza solo por estar fuera de la gramática de
reconstrucción.

### Operaciones de índice

**CREATE INDEX**:
- Bloquea la base de datos durante la operación (bloquea escrituras)
- Sin opción concurrente (a diferencia de PostgreSQL)

**DROP INDEX**:
- Rápido (solo metadata)

**REINDEX**:
- Reconstruye el índice (bloquea la base de datos)

### Constraints

**Agregar constraints**:
- SQLite valida los constraints en el momento de `INSERT`/`UPDATE`
- No se pueden agregar constraints a tablas existentes (requiere recreación de
  la tabla)

**Foreign keys**:
- Deshabilitadas por defecto (deben habilitarse con `PRAGMA foreign_keys = ON`)
- No se pueden agregar a tablas existentes (requiere recreación de la tabla)

### Limitaciones conocidas

- El planificador administrado de alteración de tablas cambia tipos, nulabilidad, valores predeterminados y drops seleccionados; no agrega constraints a una tabla existente.
- Las reconstrucciones se limitan deliberadamente a las formas de tabla comprobadas descritas antes.
- Sin creación de índices concurrente (bloquea la base de datos)
- Tipado dinámico (los tipos de columna son solo indicativos)

### Buenas prácticas

1. **Usa transacciones para DDL manual** — las alteraciones administradas de tablas requieren autocommit.
2. **Planifica el schema con anticipación** — es difícil de modificar después.
3. **Revisa la vista previa de ALTER administrado** — es descriptiva; aplícala mediante DBFlux en lugar de ejecutar sus sentencias.
4. **Planifica por separado las formas no admitidas** — la reconstrucción rechaza vistas, triggers y otras formas no comprobadas.
5. **Prueba primero en una copia** — especialmente antes de una reconstrucción administrada.
6. **Habilita foreign keys** — `PRAGMA foreign_keys = ON` antes de alterar el schema.
7. **Usa VACUUM** — para liberar espacio en disco después de `DROP TABLE` o de recrear una tabla.
