# Explorar el schema

El sidebar tiene tres vistas, que se eligen desde la barra de actividad a su
izquierda:

- **Connections** — el árbol del schema (bases de datos, schemas,
  tablas/collections, columnas, índices y — donde el driver lo soporte — una
  carpeta Routines).
- **Scripts** — gestión de archivos y carpetas para archivos de query guardados,
  script hooks y otros archivos de usuario.
- **Dashboards** — todos los dashboards guardados, agrupados por la conexión a
  la que pertenecen, esté abierta o no. Los dashboards sin conexión aparecen en
  **Sin conexión**. Haz doble clic en un dashboard, o selecciónalo y pulsa
  `Enter`, para abrirlo; haz clic derecho para abrirlo, renombrarlo,
  duplicarlo o eliminarlo. El botón `+` crea un dashboard.

Recorre las vistas con `q` o `e`. Elegir desde la barra la vista que ya está en
pantalla contrae el sidebar.

## Navegar el árbol

- `j`/`k` (o `Down`/`Up`) — mueve la selección.
- `h` colapsa, `l` expande el nodo actual. `Space` alterna expandir/colapsar.
- `g` salta al primer elemento, `Shift+g` al último; `Home`/`End` hacen lo
  mismo.
- `Ctrl+d`/`Ctrl+u` (o `PageDown`/`PageUp`) — recorre listas largas por páginas.
- `/` enfoca la búsqueda/filtro del sidebar.
- `Enter` abre el elemento seleccionado (por ejemplo, una tabla abre un data
  grid).
- `r` refresca el schema; `d` desconecta la conexión activa.
- `m` abre el menú contextual del elemento seleccionado. En una tabla, vista,
  colección, columna o campo de colección, el menú copia su nombre, sin el
  esquema ni la base de datos.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/schema-browser/tree-dark.webp">
  <img src="../images/schema-browser/tree-light.webp" alt="El árbol del schema en el sidebar para una conexión PostgreSQL, con una tabla expandida hasta sus columnas, índices y restricciones">
</picture>

## Disposición simple y avanzada

Cada conexión a una base de datos con esquemas tiene una **Vista del
navegador** en la pestaña Main del administrador de conexiones:

- **Avanzada** (la predeterminada): cada esquema agrupa sus tablas y vistas en
  las carpetas **Tables** y **Views**, junto a sus tipos, índices, claves
  foráneas y, cuando el driver los admite, rutinas.
- **Compacta**: el árbol oculta las carpetas intermedias: la conexión muestra
  sus bases de datos, cada base de datos sus esquemas y cada esquema sus
  tablas, vistas, rutinas y tipos de datos directamente. Las tablas siguen
  desplegando sus columnas, índices, claves foráneas y restricciones, por lo
  que se omiten las carpetas Indexes y Foreign Keys del esquema. Instance
  Overview, Instance Metrics e Instance Inspectors se agrupan en una sola
  carpeta **Instance**. Nada de lo que muestra la vista Avanzada queda
  inaccesible.
- **Simple**: solo las bases de datos, sus esquemas y las tablas y vistas de
  cada esquema, como la vista simple de DBeaver. Se ocultan las rutinas, los
  tipos de datos, los dashboards y las vistas de la instancia; cambia a
  Compacta o Avanzada para acceder a ellos. Las tablas siguen desplegando sus
  columnas, índices y restricciones.

La disposición cambia en cuanto guardas la conexión, también mientras está abierta.

Junto al campo **Database**, **Show all databases** decide qué bases de datos
muestra el árbol para un servidor que tiene varias. Está activado por defecto y
el árbol muestra todas las bases de datos. Desactívalo para mostrar solo la
base de datos escrita en el campo. Si el campo está vacío, o nombra una base de
datos que el servidor no lista, se siguen mostrando todas.

## Carpetas externas de scripts

La vista Scripts puede listar scripts que están fuera de la carpeta de scripts
de DBFlux, como un repositorio de archivos SQL compartido entre proyectos, sin
copiarlos. Elige **Agregar carpeta externa** en el menú `+` de la vista Scripts,
o ejecuta **Agregar carpeta externa de scripts…** desde la paleta de comandos, y
selecciona la carpeta.

- La carpeta aparece debajo de tus propios scripts, con su nombre como etiqueta.
  Solo se listan los archivos que abre el editor (`.sql`, `.js`, `.redis`,
  `.lua`, `.py`, `.sh` y los demás tipos de script). Se ocultan las subcarpetas
  que solo contienen otros archivos; las vacías se muestran, así que una carpeta
  que acabas de crear sigue visible. Los enlaces simbólicos que salen de la
  carpeta no se listan, y nada se escribe a través de ellos.
- Los scripts se abren y se guardan en su lugar, así que los archivos quedan
  sincronizados con la carpeta. Crear, renombrar y eliminar archivos y
  subcarpetas dentro de ella funciona igual que en tu propia carpeta de scripts.
  Mover un archivo entre dos carpetas distintas se rechaza.
- DBFlux no vigila la carpeta. Pulsa `r` sobre la carpeta, o elige **Actualizar**
  en su menú, para ver archivos agregados o modificados fuera de DBFlux. Las
  carpetas también se escanean en segundo plano cada vez que DBFlux arranca.
- Si la carpeta se mueve, se elimina, se desmonta o no se puede leer, sigue en
  la lista marcada como **no disponible** hasta que vuelva o la quites. Su menú
  indica por qué no se pudo leer.
- **Quitar del panel lateral** (`x`) solo olvida la carpeta. Sus archivos nunca
  se tocan, y la carpeta en sí no se puede renombrar, mover ni eliminar desde
  DBFlux.
- Las carpetas externas no se comparten con clientes de IA: las herramientas MCP
  de scripts solo ven la carpeta de scripts de DBFlux.

## Carga diferida (lazy loading)

El schema se carga de forma diferida. Al conectar, DBFlux obtiene metadatos
superficiales (nombres). Los metadatos detallados — columnas, índices y
similares — se obtienen bajo demanda al expandir un nodo. Esto mantiene rápida
la conexión inicial en bases de datos grandes.

## Vista temporal del panel lateral contraído

Al pasar el puntero sobre el panel lateral contraído, este aparece tras 250 ms;
entrar mediante el teclado (FocusSidebar, ciclo de foco, navegación direccional
o paleta de comandos) lo muestra de inmediato. La vista temporal se cierra
cuando tanto el puntero como el foco salen, salvo que haya un menú, selector de
hijos, destino de arrastre detectado o ajuste de tamaño activo. Fuera de la
vista temporal, ToggleSidebar (Ctrl+B) cambia la elección explícita entre
contraído y expandido. Durante la vista temporal, Ctrl+B o la flecha visible
solo la cierran. Los selectores de origen y destino del asistente de migración
comparten la jerarquía de carga diferida, pero mantienen selecciones
independientes.

## Rutinas / procedimientos almacenados

Para los drivers que declaran soporte de rutinas (PostgreSQL es la primera
implementación), el árbol del schema incluye una carpeta **Routines** con
funciones, procedimientos, agregados y rutinas de ventana. Abrir una rutina abre
un documento de código de solo lectura que muestra su definición. El documento
no es editable, pero puedes seleccionar y copiar su texto; los controles de
ejecución y mutación están ocultos.

## Diagrama de esquema

Las conexiones relacionales cuyo driver declara soporte de claves foráneas (por
ejemplo PostgreSQL, MySQL/MariaDB, SQLite y SQL Server) pueden dibujar las
tablas y sus claves foráneas como un diagrama. Ábrelo desde el menú contextual
del sidebar:

- **Ver diagrama de esquema** sobre una base de datos cargada dibuja todas sus
  tablas, hasta 100. Si la base de datos tiene más, se muestra el aviso "Se
  muestran las primeras 100 tablas — el esquema tiene más."
- **Ver relaciones** sobre una tabla dibuja esa tabla, las tablas a las que
  referencia y las tablas que la referencian.

El diagrama se abre en su propia pestaña, y abrir el mismo diagrama otra vez
cambia a esa pestaña. La carga se ejecuta como una tarea en segundo plano
("Diagrama de esquema: _base de datos_") que puedes cancelar desde el panel
Tasks. Cada tabla lista sus columnas, con un icono de llave en las columnas de
clave primaria y un icono de enlace en las de clave foránea, y unas líneas
conectan cada clave foránea con la tabla que referencia.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/schema-browser/diagram-dark.webp">
  <img src="../images/schema-browser/diagram-light.webp" alt="El diagrama de esquema de una base de datos PostgreSQL, con cuatro tablas y líneas desde cada clave foránea hasta la tabla a la que referencia">
</picture>

| Control de la toolbar | Qué hace |
|---|---|
| `+` / `-` | Acerca / aleja, entre 25% y 400%. El zoom actual aparece a su lado. |
| **Restablecer** | Vuelve al 100% de zoom y a la posición inicial. |
| **Organizar** | Descarta las posiciones de las tablas que moviste y recalcula el diseño. |
| **Ajustar** | Aplica zoom y desplaza la vista para que todas las tablas sean visibles. |
| Desplegable de diseño | **De izquierda a derecha** (predeterminado) coloca a la izquierda las tablas que tienen claves foráneas y a la derecha las tablas que referencian. **Copo de nieve** pone una tabla en el centro y sus vecinas directas en un círculo alrededor: la tabla elegida en **Ver relaciones**, la tabla con más relaciones en un diagrama de base de datos. **Compacto** agrupa las tablas en una cuadrícula ajustada, ordenada por nombre. Cambiar el diseño también descarta las tablas movidas y ajusta el diagrama a la vista. |
| **Exportar** | **Copiar como DBML** o **Copiar como SQL** copia al portapapeles las tablas que muestra el diagrama. El SQL son sentencias `CREATE TABLE` más `ALTER TABLE ... ADD CONSTRAINT` para las claves foráneas. |
| _N_ tablas · _M_ relaciones | Cuántas tablas y claves foráneas muestra el diagrama. |
| **Tipos** / **Índices** | Muestra los tipos de columna (activado por defecto) / una lista de índices bajo cada tabla (desactivado por defecto). |

Arrastra un espacio vacío para desplazar la vista, arrastra una tabla para
moverla (se ajusta a la cuadrícula) y usa la rueda del ratón para hacer zoom
alrededor del puntero. Un diagrama de base de datos se abre ajustado a la vista.
Haz clic en una tabla para seleccionarla y abrir sus detalles en el panel de la
derecha: el nombre calificado de la tabla, una línea de resumen (columnas,
índices, claves foráneas y cuántas claves foráneas la referencian) y luego
ÍNDICES, CLAVES FORÁNEAS y REFERENCIADA POR. Cada sección aparece solo cuando
tiene entradas. Con el panel abierto, seleccionar otra tabla con el teclado lo
mueve a esa tabla. El clic derecho
abre un menú contextual con **Acercar**, **Alejar**, **Diseño** y **Copiar
como**. El clic derecho sobre una tabla también la selecciona, y mientras haya
una tabla seleccionada el menú agrega **Inspeccionar esquema**, que abre el
mismo panel. Los atajos de teclado están en la
[Referencia de teclado](KEYBOARD.md#diagrama-de-esquema).

### Modo de edición: el diseñador de esquemas

En una conexión que puede cambiar su esquema, la toolbar del diagrama tiene un
interruptor **Ver** / **Editar** (`e`). El modo de edición convierte el diagrama
en un diseñador de esquemas: preparas cambios en tablas, columnas y
restricciones sobre el lienzo, revisas el DDL que producen y lo aplicas. Nada se
ejecuta hasta que aplicas.

Ábrelo desde el menú contextual del sidebar:

- **Editar estructura…** sobre una tabla, justo después de **Ver esquema**, abre
  el diagrama de toda la base de datos en modo de edición, con la tabla
  seleccionada, centrada y su inspector abierto.
- **Diseñar esquema…** sobre una base de datos cargada, después de **Comparar
  esquema…**, abre ese mismo diagrama en modo de edición.

Un esquema tiene un diseñador y un conjunto de cambios: ambos elementos abren o
reutilizan la única pestaña del diagrama de la base de datos («shop · schema»),
nunca una pestaña por tabla, y los cambios pendientes se conservan. Un diagrama
enfocado en una tabla (**Ver esquema**) sigue siendo una vista de solo lectura:
su interruptor Editar queda desactivado con el motivo «Las tablas se editan en
el diagrama de esquema de toda la base de datos. Usa Diseñar esquema… o Editar
estructura… para abrirlo.» La paleta de comandos tiene las mismas entradas bajo
**Esquema:** (véase la [referencia de teclado](KEYBOARD.md#diagrama-de-esquema)).
Pulsa `/` o elige **Buscar tabla…** para abrir el popover **Buscar tabla**
sobre el lienzo: escribe para filtrar las tablas por nombre, elige con `Arriba` /
`Abajo`, confirma con `Enter` y cierra con `Escape`. Sin coincidencias indica
que ninguna tabla coincide con lo escrito. La tabla elegida se selecciona, se
centra y, si la vista está alejada, se acerca. Ajustar centra el diagrama en la
vista.

Ambos elementos siguen lo que informa la conexión, nunca el nombre de su
driver. No se ofrecen en conexiones que no son relacionales. En una conexión
relacional permanecen en el menú pero deshabilitados, con el motivo bajo la
etiqueta, cuando la conexión es de solo lectura ("Esta conexión es de solo
lectura. No se permiten cambios de esquema.") o su driver no genera cambios de
esquema ("Este driver no puede generar cambios de esquema."). El interruptor
Editar aplica la misma regla. Dentro del modo de edición cada acción se
comprueba contra lo que el driver puede generar, de modo que un cambio no
compatible se rechaza con su motivo en lugar de prepararse y omitirse.

En el modo de edición, una segunda fila de la toolbar tiene **Agregar tabla**
(`n`), **Agregar columna** (`a`), **Clave foránea…** (`f`), **Descartar**
(`Shift+d`) y **Revisar cambios** (`Ctrl+Enter`), con el número de cambios
pendientes. Los cambios preparados se marcan en el lienzo: **NUEVA**,
**ELIMINAR**, **CAMBIADA** y **RENOMBRADA** en tablas y columnas, y en las
líneas de las claves foráneas añadidas o quitadas. Arrastra desde una columna
hasta la columna clave de otra tabla para crear una clave foránea, o pulsa `f`
para elegir ambas columnas con el teclado.

Selecciona una tabla para editarla en el inspector de la derecha. **Columnas**
es una cuadrícula con nombre, tipo, nulabilidad, valor por defecto y clave;
**Restricciones** lista la clave primaria, las claves foráneas, las
restricciones únicas y las de comprobación (check), y **Agregar restricción**
abre un formulario para cada tipo. Las filas se pueden revertir o eliminar.
Cuando renombras una columna que menciona una restricción check, la expresión se
reescribe con el nuevo nombre y no cuenta como un cambio del check. `Ctrl+l`
pasa del lienzo al inspector y `Ctrl+h` vuelve.

**Revisar cambios** abre un panel inferior que compara el esquema deseado con el
actual, agrupado por tabla o, con `g`, por orden de aplicación. Los números son
el orden de aplicación: primero se eliminan las claves foráneas, luego las
restricciones de clave primaria, únicas y check, luego las tablas (una tabla
antes que las tablas que referencia), luego los cambios de columnas e índices,
luego las tablas nuevas (primero las referenciadas), luego se agregan las
restricciones y las claves foráneas se crean al final, también las de las tablas
nuevas salvo que el driver las declare dentro de `CREATE TABLE`. Una clave foránea modificada es una sola fila con un drop
y un add. Las filas llevan las mismas insignias de riesgo que el diff de
esquema. Cuando otros cambios romperían una clave foránea, el planificador
agrega una fila marcada **DEPENDIENTE** que la elimina antes y la crea de nuevo
después. Un cambio que el driver no puede aplicar se lista como no compatible, y
**Aplicar…** sigue sin estar disponible hasta que se revierta o se edite.

Los números siguen el orden en que se ejecutan las sentencias, con cualquiera de
las dos agrupaciones. Una fila también es un enlace a su cambio: haz clic en
ella, o muévete con `j` / `k` y pulsa `Enter`, y la tabla se selecciona y se
centra en el lienzo mientras el inspector se abre en la columna o restricción a
la que apunta el cambio (en la cabecera de la tabla si es nueva). Una tabla que
el driver reconstruye (SQLite) lo indica en una línea sencilla en su primera
fila; **Mostrar el plan** (`Derecha` sobre la fila) muestra los pasos ilustrativos
del driver y **Ocultar el plan** (`Izquierda`) los cierra. Esos pasos no son SQL que
la aplicación envíe, y la confirmación lista solo lo que se ejecuta. Cuando el
driver rechaza parte del conjunto de cambios, un aviso («Estos cambios no se
pueden aplicar juntos») dice qué se rechazó y por qué, con las palabras del
propio driver en **Detalle del controlador**. No se ejecutó nada, y **Aplicar…**
sigue sin estar disponible hasta que se resuelva el problema.

**Aplicar…** vuelve a comprobar la política de mutación de la conexión, pide
aprobación cuando la conexión la exige y pide una confirmación que nombra los
cambios destructivos. El panel indica si las sentencias se ejecutan en una
transacción ("Todas las sentencias se ejecutan en una transacción. Si una
falla, no se aplica ninguna.") o no ("No es atómico: si una sentencia falla, las
anteriores quedan aplicadas."). Tras un fallo se conservan las sentencias que se
ejecutaron, los cambios restantes se listan de nuevo y un aviso, **La aplicación
se detuvo a medias**, nombra las tablas aplicadas, la que falló y las que no se
intentaron, con el motivo. Tras un éxito, el diagrama vuelve a leer el esquema
de la base de datos. Tras un éxito o un fallo parcial, la lista de tablas del
sidebar y la paleta de comandos también reflejan las tablas creadas o
eliminadas, sin refrescar manualmente. Aplicar en el diff de esquema hace lo
mismo.

Límites de los drivers que conviene conocer:

- **SQLite** rechaza añadir, cambiar o eliminar restricciones (clave primaria,
  clave foránea, única, check) en una tabla existente. El inspector lo dice de
  antemano: un aviso en la sección de restricciones da el motivo ("Este driver
  no puede cambiar las restricciones de una tabla existente. Las tablas nuevas
  sí pueden declarar las suyas."), **Agregar restricción** y los controles para
  editar o eliminar las restricciones de esa tabla quedan desactivados, y no se
  abre ningún selector para fallar después. Los cambios de tipo,
  nulabilidad y valor por defecto de una tabla existente se aplican
  reconstruyendo la tabla. La reconstrucción conserva literalmente las
  restricciones CHECK y las expresiones DEFAULT. Rechaza un cambio cuando una
  restricción CHECK conservada usa la columna que se elimina o se cambia
  («SQLite rebuild found known dependency: CHECK constraint on
  main.{table}.{owner} uses selected column {column}», o «table CHECK
  constraint {clause} on main.{table}» si es una restricción de tabla). Las
  columnas generadas (`GENERATED ALWAYS AS (expr)` o `AS (expr)`, `STORED` o
  `VIRTUAL`) se conservan literalmente y se excluyen de la copia de filas, porque
  SQLite las recalcula. Los valores `STORED` conservados se comparan con las
  filas de origen, de modo que una reconstrucción que cambiaría alguno falla y
  se revierte; se puede eliminar una, pero no modificarla («SQLite
  rebuild cannot alter generated column main.{table}.{column}»), y no se puede
  eliminar ni modificar una columna que usa una columna generada conservada
  («SQLite rebuild found known dependency: generated column main.{table}.{owner}
  uses selected column {column}»). Se rechaza un CHECK que califica una columna con el nombre de
  la tabla («SQLite rebuild cannot safely reconstruct main.{table}: cannot carry a CHECK constraint that qualifies a column with a table name: {clause}»), y también una columna generada que hace lo mismo («SQLite rebuild cannot safely reconstruct main.{table}: cannot carry a generated column that qualifies a column with a table name: {clause}»). También se rechaza establecer un valor predeterminado como expresión («SQLite rebuild cannot reconstruct main.{table}: a DEFAULT change must be a single literal value (number, string, blob, NULL, TRUE, FALSE, CURRENT_TIME, CURRENT_DATE or CURRENT_TIMESTAMP), not an expression: {value}»); solo se puede establecer un único literal, mientras que una expresión predeterminada existente se conserva tal cual. Estos rechazos ocurren antes de ejecutar nada. Si las filas existentes ya incumplen una restricción CHECK conservada, la copia falla y la reconstrucción se revierte con «SQLite rebuild cannot copy existing rows: they violate CHECK constraint {name or expression}» (sugerencia: «Fix or remove the rows that violate the CHECK constraint, then retry»). Un
  drop simple de columna usa el `DROP COLUMN` nativo de SQLite en lugar de la
  reconstrucción; si un CHECK conservado usa esa columna, el drop se rechaza antes
  de ejecutar nada («SQLite native DROP found known dependency: CHECK constraint
  on main.{table}.{owner} uses selected column {column}», o «table CHECK
  constraint {clause} on main.{table}» si es una restricción de tabla). Una tabla
  fuera de la gramática de reconstrucción (STRICT, AUTOINCREMENT, WITHOUT ROWID o
  un CHECK que califica una columna con el nombre de la tabla) no se comprueba al
  preparar, ni tampoco una columna que usa una columna generada conservada: el
  drop va directo a SQLite. Si SQLite lo rechaza (por ejemplo con «no such
  column»), falla al ejecutar y se revierte; si SQLite lo acepta, el drop se
  mantiene, aunque un CHECK conservado pase a leer un nombre de otra manera (un
  CHECK que nombraba una columna llamada `true` pasa a usar el literal). El
  soporte se sigue en
  [#1506](https://github.com/0xErwin1/dbflux/issues/1506).
- **MySQL y MariaDB** renombran una columna con `RENAME COLUMN`, que necesita
  MySQL 8.0 o MariaDB 10.5.2. Las restricciones check necesitan MySQL 8.0.16
  para añadirse y 8.0.19 para eliminarse, o MariaDB 10.2.1; un servidor más
  antiguo devuelve su propio error. Allí el DDL no es transaccional, así que
  Aplicar no es atómico.
- **PostgreSQL** ejecuta su DDL en una transacción.
