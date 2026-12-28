# Política de privacidad

DBFlux es una aplicación de escritorio local-first. La telemetría opcional tiene
tres niveles: Apagado no envía nada, Mínimo envía un aviso de compilación y un
evento de actividad semanal, y Básico (preseleccionado en el diálogo de
bienvenida) envía un informe semanal con recuentos agregados de uso en lugar del
evento de actividad. No se envía nada hasta que confirmas el aviso de
bienvenida. Nunca envía identificadores de personas, consultas, resultados ni
metadatos de conexión. El sitio web del proyecto no usa
cookies ni carga scripts de terceros. Este documento describe esos límites y
los proveedores de infraestructura que ven el tráfico en su camino hacia ti.

## Ruta rápida

1. El tráfico de base de datos va directamente a los servidores que configuras,
   con lo necesario para ejecutar las consultas que pides; la telemetría opcional
   es independiente.
2. La telemetría tiene tres niveles: Apagado, Mínimo y Básico. Básico viene
   preseleccionado en el diálogo de bienvenida, pero no se envía nada hasta que
   confirmas el aviso, y Apagado no envía nada. Nunca envía
   consultas, resultados, credenciales, rutas de archivos ni metadatos de
   conexión. Los detalles están en [Telemetría](#telemetría-opcional).
3. No hay informes de fallos, analítica de uso más allá de la telemetría descrita
   ni cuentas.
4. El sitio web y la documentación son páginas estáticas. No usan cookies, no
   cargan scripts de terceros y no guardan registro de visitantes
   individuales. Una medición anónima del uso de las páginas, gestionada por el
   servidor propio del proyecto, se describe en
   [Medición de uso del sitio web](#medición-de-uso-del-sitio-web); todavía no
   está activa.

## La aplicación

| Pregunta | Respuesta |
|----------|-----------|
| ¿DBFlux envía datos de uso a algún sitio? | Solo después de confirmar el aviso de bienvenida. Mínimo envía un aviso de compilación y un evento de actividad semanal, sin datos de uso. Básico, preseleccionado en el diálogo de bienvenida, sustituye el evento de actividad por un informe semanal que incluye recuentos de uso. Apagado no envía nada. Ver [Telemetría](#telemetría-opcional). |
| ¿Comprueba si hay actualizaciones? | Sí, salvo que lo desactives. Al iniciar consulta la API de GitHub (`api.github.com`) por las últimas releases; no envía ningún identificador. Se desactiva con «Buscar una nueva versión en GitHub al iniciar» en Ajustes › Actualizaciones y privacidad. |
| ¿Qué conexiones de red abre? | Las que configuras: servidores de base de datos, túneles SSH, proxies, APIs cloud y el destino de telemetría bajo las condiciones siguientes. |
| ¿Dónde viven mis datos? | En tu máquina, en un único archivo SQLite más el llavero del sistema operativo para los secretos. |
| ¿Guarda un registro de lo que hago? | El historial y el log de auditoría registran el trabajo localmente. Básico también conserva contadores agregados acotados; solo los informes de telemetría pueden enviarse automáticamente bajo las condiciones siguientes. |
| ¿Se comparte algo con el proyecto? | Los eventos de telemetría llegan por defecto al colector del proyecto en `https://telemetry.dbflux.dev` una vez confirmado el aviso de bienvenida, salvo que el nivel sea Apagado. Los reportes de error y los logs llegan al proyecto solo cuando tú los adjuntas a un issue. |

Las conexiones a una base de datos, un host SSH, un proxy o un proveedor cloud
van directamente desde tu máquina al servidor que indicaste. El proyecto no
opera ninguno de esos servidores y no tiene visibilidad de ese tráfico.

[Tus datos en este equipo](#tus-datos-en-este-equipo) documenta los archivos que DBFlux
escribe, qué registra el log de auditoría, cómo se guardan los secretos y cómo
hacer copia de seguridad o reiniciar la aplicación por completo.

### Telemetría (opcional)

DBFlux incluye un módulo de telemetría opcional. Es una funcionalidad
compilada que puede excluirse por completo con `--no-default-features`, como
las demás funcionalidades por defecto. Por defecto, los eventos van a
`https://telemetry.dbflux.dev`. No se envía nada y no se cuenta ningún uso hasta
que confirmas con Empezar el aviso de bienvenida mostrado de forma visible.
Ocultarlo mediante código o cerrarlo con Escape no es una confirmación.

Básico viene preseleccionado en el diálogo de bienvenida, así que confirmar sin
cambiar la selección aplica Básico; elige Mínimo o Apagado ahí para enviar
menos. Si habías desactivado el diálogo de bienvenida, se abre en cada arranque
tras actualizar, siempre que la telemetría arranque, hasta que confirmes el
aviso.

| Nivel | Qué envía |
|-------|-----------|
| Apagado | Nada: ni aviso, ni evento de actividad, ni informe de uso. No se pone nada en cola, y elegir Apagado borra todos los envíos pendientes y los contadores de uso. |
| Mínimo | Un aviso por cada compilación publicada, más un evento de actividad por semana: identificador aleatorio de instalación, versión de la app, canal, sistema operativo y arquitectura. Sin idioma del sistema, país ni recuentos de uso. |
| Básico (preseleccionado) | El aviso de Mínimo, más un informe semanal en lugar del evento de actividad. El informe añade idioma del sistema (no el de la interfaz), país (ver abajo) y recuentos acotados de operaciones compatibles exitosas en las diez categorías siguientes. |

**País.** La app no envía país; envía el valor de relleno `ZZ`. Solo en los
informes de Básico, el colector guarda el país aproximado que Cloudflare resuelve
en su borde. El colector nunca guarda la dirección IP. Cloudflare y Fly.io, que
transportan la petición, conservan sus propios registros de peticiones.

**Retención.** El colector conserva los eventos en bruto, incluido el
identificador de instalación, durante 90 días desde su recepción. Después solo
quedan recuentos sin identificadores.

**Desactivarla.** Elige Apagado en el diálogo de bienvenida o en Ajustes ›
Actualizaciones y privacidad. Para desactivar el envío sin abrir la app, por
ejemplo en equipos gestionados, define la variable de entorno
`DBFLUX_TELEMETRY=off`; tiene prioridad sobre cualquier nivel y destino. Una
compilación sin la característica `telemetry` no contiene código de telemetría.

**Sustitución del destino.** `https://telemetry.dbflux.dev` es el destino por
defecto, no el único posible. Si defines `DBFLUX_TELEMETRY_ENDPOINT` con otra URL
HTTPS, los informes se envían allí una vez confirmado el aviso, y un valor no
válido desactiva el envío en lugar de volver al destino por defecto. La
retención, el país y los encargados del tratamiento descritos en esta sección
se refieren solo al colector del proyecto; un destino sustituido lo rige quien
lo opere. Una compilación de depuración no tiene destino por defecto: solo envía
informes a un `DBFLUX_TELEMETRY_ENDPOINT` explícito, de modo que las ejecuciones
de desarrollo nunca llegan al colector del proyecto.

#### Qué operaciones cuentan

Los recuentos miden operaciones completas, no filas ni rendimiento. Una operación
exitosa con cero filas puede contar. Las actualizaciones en segundo plano, los
fallos parciales, los errores y las cancelaciones no cuentan. Básico y la
confirmación del aviso deben estar activos antes de comenzar; una fuente no
disponible o Audit desactivado o degradado impiden contabilizar.

| Categoría | Cobertura |
|-----------|-----------|
| `query_run` | Consultas explícitas del usuario desde la barra de herramientas, comandos o margen del editor; no actualizaciones automáticas ni ejecuciones derivadas de Explain. |
| `visual_query_builder` | Run del usuario con ejecución completa exitosa. Poner una solicitud en cola o aprobarla no es ejecutarla y no cuenta. |
| `dashboard_open` | Aperturas o reenfoques directos desde la barra lateral con metadatos de dashboard válidos; no creación, importación ni restauración de sesión implícitas. |
| `script_run` | Ejecuciones explícitas de scripts del editor con código de salida canónico 0, sin timeout ni ejecución detached. |
| `mcp_tool` | Solo operaciones principales revisadas, compatibles y exitosas a través del propietario de primer plano de una GUI en ejecución y autenticada; ver los límites siguientes. |
| `schema_inspect` | Inspección explícita enfocada o global que carga por primera vez todos los metadatos requeridos hasta Ready; no reenfocar una pestaña existente. Un alcance deliberadamente acotado a 100 tablas puede contar; los metadatos requeridos fallidos no, pero una recuperación completa sí. |
| `linked_machine` | La conexión a una máquina vinculada que llega a conectada, una vez por máquina y sesión. |
| `remote_query` | Una sentencia, o la exploración de una tabla o colección, que se completa en una conexión de una máquina vinculada. |
| `machine_approval` | Una decisión de aprobación (aprobar o rechazar) enviada desde el escritorio a una máquina vinculada y confirmada por ella. |
| `copy_to_machine` | Una copia de conexión a una máquina vinculada que la máquina confirmó. |

**La cobertura de MCP es limitada, no un recuento de todas las llamadas.** Un
servidor independiente sin el propietario de la GUI en ejecución no cuenta.
Herramientas desconocidas, ayuda/protocolo, controles de aprobación y aprobaciones
pendientes no cuentan. `count_records`, `insert_record` y `list_scripts` se excluyen
incluso si tienen éxito porque sus APIs actuales no conservan suficiente evidencia
de finalización. `update_records` y `delete_records` requieren la finalización
con un `QueryResult` tipado de la mutación principal; un `DocumentCrudResult`
opaco exitoso no basta. Las finalizaciones tipadas comprobadas de update, upsert
y delete SQL pueden contar, incluso con cero filas afectadas. Estas exclusiones
no cambian si las propias herramientas tienen éxito.

Para operaciones MCP compatibles, el permiso se adquiere después de que la
autorización permite el trabajo y antes de iniciarlo. El contador se acredita
solo tras completar la operación principal y registrar con éxito la auditoría
de ejecución, no al autorizar. Se usa la autenticación local existente, no una
nueva garantía de identidad de cliente de confianza. Una cancelación puede dejar
un permiso acotado hasta una futura revisión de caducidad en primer plano (tope
de 24 horas); la limpieza no es inmediata ni se garantiza cobertura de llamadas
arbitrariamente largas. Los nombres de herramientas aquí son detalles locales
de cobertura, nunca campos del contenido de telemetría.

Datos que no cambian según el nivel:

- El identificador de instalación es un UUID aleatorio creado en el primer
  arranque y se conserva mientras exista la instalación: no rota por calendario.
  Es **seudónimo, no anónimo**: identifica una instalación, no una persona ni un
  dispositivo único. Cada informe también tiene un UUID de entrega, único por
  informe. Restablecer el identificador en Ajustes lo reemplaza por uno nuevo
  aleatorio y la app no envía nada que vincule a los dos. Restablecer no borra
  los envíos anteriores del [log de auditoría](#auditoría-y-privacidad) local,
  que puede conservar el identificador anterior, ni retira los eventos que el
  colector ya recibió; estos caducan según la retención indicada arriba.
- Nunca se envían: identificadores de operaciones, consultas, clientes o personas,
  nombres de herramientas, consultas, resultados, credenciales, rutas de archivos,
  metadatos de conexión, datos de actores entre procesos ni texto de error sin
  restricciones. No hay informes Extended, estadísticas públicas, recuentos por
  motor, reportes de errores ni tiempos de rendimiento.
- Cada intento de entrega registra el contenido completo correlacionado, el nivel
  y el resultado en el [log de auditoría](#auditoría-y-privacidad) local. Las
  etiquetas legibles no cambian el almacenamiento, la copia, la exportación ni
  el contenido enviado sin procesar. Los eventos solo van al colector del
  proyecto en `https://telemetry.dbflux.dev` por defecto, para ayudar a orientar
  el desarrollo. Consulta la sustitución del destino más arriba.
- Reiniciar el id de instalación en Configuración › Actualizaciones y
  privacidad reemplaza el identificador de inmediato y cancela los envíos
  pendientes; las compilaciones ya confirmadas siguen confirmadas.

El nivel y los informes están en Configuración › Actualizaciones y
privacidad. El nivel se aplica al guardar; reiniciar a los valores por
defecto deja Básico sin tocar el id de instalación. Elegir Básico o guardar no
promete un informe de red inmediato. Salir de Básico borra el informe Básico
pendiente y los contadores, y Apagado también borra un aviso pendiente; un
envío ya entregado a la red aún puede completarse. Confirmar una instantánea
enviada conserva los incrementos posteriores. Reiniciar invalida el trabajo de
uso en curso anterior y conserva el historial de compilaciones confirmadas.

#### Máquinas vinculadas, servidores y el servidor headless

DBFlux puede vincular servidores headless (`dbflux-server`) y ejecutar trabajo
en ellos desde el escritorio. Los recuentos de servidores son recuentos de
instalaciones, nunca de contenido:

- **`server_id`.** Cada servidor headless crea un UUID aleatorio la primera vez
  que arranca y lo guarda en su propio `dbflux.db`. No se deriva del host, de
  la dirección ni de ninguna cuenta. El servidor lo envía en el saludo con un
  escritorio vinculado (el `hello`) y, como telemetría propia, al colector. Es
  **seudónimo, no anónimo**, igual que el identificador de instalación.
- **El informe del propio servidor.** El servidor es una instalación en sí
  misma: su identificador de telemetría es su `server_id`. En Básico (el
  predeterminado de un servidor) envía el aviso de compilación y un informe
  semanal; en Mínimo, un aviso y un evento semanal de actividad; en Desactivado,
  nada. Los eventos llevan el `server_id`, la versión, el canal, el sistema
  operativo y la arquitectura, e indican que el emisor es un servidor. No
  llevan recuentos de funciones, perfiles, consultas, hosts, usuarios, agentes
  ni rutas. El nivel es `telemetry = "basic"|"minimal"|"off"` en `daemon.toml`,
  fijado por el indicador `--telemetry` del script de instalación; el
  predeterminado es Básico, y el script, `store init` y el registro del demonio
  en cada arranque lo dicen e indican cómo desactivarlo. `DBFLUX_TELEMETRY=off`
  en el entorno del demonio prevalece sobre el archivo. El servidor solo se
  conecta hacia fuera, por HTTPS a la dirección del colector, con verificación
  de certificado, sin proxy ni redirecciones, y no abre ningún puerto de
  escucha para ello. Es un camino separado de las conexiones del servidor a
  las bases de datos.
- **La lista de servidores del escritorio.** En Básico, el informe semanal de
  un escritorio con máquinas vinculadas también lista el `server_id` de hasta
  ocho servidores distintos que esas máquinas identificaron en la sesión
  actual, y cuántos hubo en total. La lista se mantiene en memoria y se
  reconstruye con los saludos de las máquinas; no se guarda en el estado de
  telemetría, y una máquina que se desvincula sale de ella. Mínimo nunca la
  envía. Un servidor que no envía id no se cuenta.
- **`account_id`.** El contrato reserva un identificador de cuenta aleatorio
  para contar personas distintas entre sus máquinas cuando exista una
  sincronización cifrada entre dispositivos. Esa sincronización aún no existe,
  así que ninguna compilación de DBFlux envía `account_id`. Si llega, se
  anunciará en las notas de la versión y aquí antes de enviar nada.
- **Qué ve el colector.** Por evento: el identificador de la instalación o del
  servidor, la compilación, el canal, el sistema operativo y la arquitectura,
  el tipo de emisor (escritorio o servidor) y, en Básico, idioma, país,
  recuentos y la lista de servidores anterior. Ve la dirección IP de la
  petición, como cualquier host, y no la almacena. No ve nombres de bases de
  datos, hosts, consultas, resultados, nombres de máquinas, direcciones ni
  claves.
- **Retención.** La misma que todo evento de telemetría: los eventos en bruto,
  con los identificadores, se conservan 90 días; los servidores y cuentas
  distintos de un periodo se cuentan con identificadores que se eliminan al
  final de ese periodo, y solo quedan recuentos sin identificadores.
- **Para qué.** Para contar cuántas instalaciones, servidores y personas usan
  DBFlux y para decidir si una sincronización de pago es viable. Es solo
  contar: no se usa para marketing y los datos nunca se venden.

## Tus datos en este equipo

Dónde almacena DBFlux tus datos, cómo protege tus credenciales, qué guarda el
audit log y cómo hacer un backup o un reseteo completo.

### De un vistazo

| Tus datos                                                                  | Dónde viven                                                          |
| -------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| Perfiles de conexión, settings, historial, saved charts/queries, audit log | Un único archivo SQLite: `dbflux.db` en el directorio de datos       |
| Pestañas abiertas / sesión                                                 | El mismo `dbflux.db`, más archivos de script y archivos scratch/shadow en disco |
| Contraseñas, passphrases, secretos de API                                  | Tu **keyring del sistema operativo** — nunca en `dbflux.db`          |
| Token de auth de IPC/MCP                                                   | Un archivo `0600` en el directorio de configuración                  |

DBFlux mantiene casi todo en una única base de datos SQLite. Los secretos son la
excepción deliberada: van al keyring del sistema operativo, y la base de datos
solo almacena una *referencia* a ellos.

### Ubicaciones de datos

DBFlux usa los directorios estándar de tu plataforma.

| Plataforma  | Directorio de datos                     | Directorio de configuración             |
| ----------- | --------------------------------------- | --------------------------------------- |
| **Linux**   | `~/.local/share/dbflux/`                | `~/.config/dbflux/`                     |
| **macOS**   | `~/Library/Application Support/dbflux/` | `~/Library/Application Support/dbflux/` |
| **Windows** | `%APPDATA%\dbflux\`                     | `%APPDATA%\dbflux\`                     |

El directorio de datos contiene:

- **`dbflux.db`** — la base de datos unificada (todo lo de más abajo en [Qué hay
  en la base de datos](#qué-hay-en-la-base-de-datos)).
- **`sessions/`** — archivos scratch/shadow para las pestañas de editor
  abiertas: contenido sin título, más una copia de recuperación de las ediciones
  sin guardar.
- **`ipc_auth_token`** — el token de auth de IPC/MCP (ver [más
  abajo](#token-de-auth-de-ipcmcp)).
- **`ssh_known_hosts`** — claves de host SSH aceptadas (TOFU).

DBFlux ya no usa el directorio de configuración. Versiones antiguas almacenaban
ahí el token de auth de IPC y los known-hosts de SSH; pueden quedar archivos
residuales tras actualizar y se pueden eliminar.

#### Stable vs. Nightly

Un build Nightly usa un archivo de base de datos separado, `dbflux-nightly.db`,
así que una migración de pre-lanzamiento nunca puede tocar tus datos stable. Los
builds Stable y release candidate usan ambos `dbflux.db`.

Puedes hacer que un build Nightly comparta la base de datos stable mediante
**Settings → General → Storage → Use the stable database** (aplica en el
siguiente arranque). Internamente esto solo crea un archivo marcador vacío
`use-stable-db` en el directorio de datos.

### Qué hay en la base de datos

`dbflux.db` es un único archivo SQLite. Sus tablas se agrupan por prefijo:

| Prefijo | Contiene                                                                                                                                                                                                                                   |
| ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `cfg_*` | Configuración: perfiles de conexión, perfiles de auth/proxy/túnel SSH, servicios RPC, hooks de conexión, gobernanza MCP, y los settings de General/Audit. (Los *valores* de los secretos **no** están aquí — solo referencias al keyring.) |
| `st_*`  | Estado del workbench: sesiones/pestañas abiertas, **historial de queries** (texto completo de la query), saved queries, elementos recientes, caché de schema, estado de la UI.                                                             |
| `aud_*` | El audit log y los filtros de auditoría guardados.                                                                                                                                                                                         |
| `viz_*` | Saved charts y dashboards.                                                                                                                                                                                                                 |
| `qry_*` | Saved queries del Visual Query Builder.                                                                                                                                                                                                    |
| `sys_*` | Interno: versión de migración del schema, metadatos de la app.                                                                                                                                                                             |

> **Nota sobre el historial de queries.** El historial de queries del workbench
> (`st_*`) almacena el **texto completo** de las queries que ejecutas, en claro.
> Esto es distinto del audit log, que por defecto convierte el texto de la query
> en fingerprint (ver abajo). Si no quieres que se retenga el texto de las
> queries, reduce **Max history entries** en Settings → General, o borra el
> historial desde la vista de historial del editor.

### Secretos y el keyring del sistema operativo

Las contraseñas, passphrases SSH, credenciales de proxy y secretos de provider
se almacenan en el keyring de tu sistema operativo, **no** en `dbflux.db`.

| Plataforma  | Backend de keyring                                              |
| ----------- | --------------------------------------------------------------- |
| **Linux**   | Secret Service (GNOME Keyring / KWallet, a través de libsecret) |
| **macOS**   | Keychain                                                        |
| **Windows** | Windows Credential Manager                                      |

Todas las entradas se almacenan bajo el nombre de servicio **`dbflux`**. La base
de datos solo guarda un string de referencia por secreto:

| Secreto                          | Referencia                                         |
| -------------------------------- | -------------------------------------------------- |
| Contraseña de conexión           | `dbflux:conn:<profile-id>`                         |
| Contraseña/passphrase SSH inline | `dbflux:ssh:<profile-id>`                          |
| Túnel SSH guardado               | `dbflux:ssh_tunnel:<tunnel-id>`                    |
| Credencial de proxy              | `dbflux:proxy:<proxy-id>`                          |
| Campo de auth profile            | `dbflux:auth:<profile-id>:<field>` (uno por campo) |

#### Cuándo se guardan los secretos (y cuándo no)

- La contraseña de una conexión solo se almacena cuando marcas **Save
  password**; los secretos de SSH y proxy solo cuando marcas su casilla
  **Save**.
- Si no hay ningún keyring disponible, DBFlux oculta las casillas **Save** y no
  persiste secretos — tendrás que reintroducirlos cada sesión.
- Un keyring *bloqueado* sigue contando como disponible: las escrituras pueden
  fallar hasta que lo desbloquees, pero DBFlux mantiene el soporte de secretos
  habilitado.

### Restauración de sesión y pestañas

Qué pestañas tienes abiertas — su tipo, rutas de archivo, orden, pestaña activa
y estado de pin — se registra en `dbflux.db` (`st_sessions` /
`st_session_tabs`). Las copias scratch/shadow que se usan para restaurarlas
viven bajo `sessions/` en el directorio de datos. Un script respaldado por un
archivo se guarda en ese archivo mismo: en el intervalo de auto-guardado, al
cerrar su pestaña y al salir. El contenido sin título sin guardar se conserva
en la carpeta `sessions/`. Esas escrituras automáticas nunca sobrescriben un
archivo de script que cambió fuera de dbflux: la escritura se rechaza y las
ediciones pendientes quedan en el editor (y en la copia de la carpeta
`sessions/`). `Ctrl+s` y **Save file as…** son deliberados: escriben el archivo
tal como lo pediste. Al arrancar,
DBFlux restaura esta sesión cuando **Settings → General → Restore session on
startup** está activado (el valor por defecto).

### Auditoría y privacidad

DBFlux registra operaciones significativas (queries, conexiones, hooks, scripts,
cambios de configuración, decisiones de MCP/gobernanza) en el audit log dentro
de `dbflux.db`. Está diseñado para preservar la privacidad por defecto:

| Comportamiento              | Por defecto | Efecto                                                                                                                                          |
| --------------------------- | ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| **Capture query text**      | Desactivado | El texto de la query se reemplaza por un **fingerprint** SHA-256 más su longitud — el texto completo nunca se almacena en la fila de auditoría. |
| **Redact sensitive values** | Activado    | Los patrones sensibles (claves de AWS, JWTs, connection strings con credenciales, etc.) se reemplazan por `[REDACTED]`.                         |
| **Detail size cap**         | 64 KiB      | Los payloads de evento sobredimensionados se truncan a un pequeño envelope parcial.                                                             |

Las **claves JSON** sensibles (`password`, `token`, `secret`, `api_key`,
`access_key`, `session_token`, `connection_string`, `url`, …) siempre se
redactan — incluso si desactivas la redacción basada en patrones.

> Recuerda la [salvedad del historial de queries](#qué-hay-en-la-base-de-datos): el
> audit log convierte el texto de la query en fingerprint, pero el *historial
> del workbench* lo almacena completo. Son dos almacenes distintos.

Para el schema completo de eventos, las categorías y el visor, ver
[Audit](AUDIT.md) y [Audit → Visor de audit](AUDIT.md#visor-de-audit).

### Token de auth de IPC/MCP

DBFlux expone una superficie IPC local (usada por el servidor MCP y los
servicios RPC externos). Autentica a los llamantes con un token almacenado en:

```
<data dir>/dbflux/ipc_auth_token
```

(en Linux, `~/.local/share/dbflux/ipc_auth_token`). Es un valor aleatorio que se
regenera en cada arranque, se escribe con permisos `0600` de solo el
propietario, y también se exporta a las variables de entorno `DBFLUX_IPC_TOKEN`,
`DBFLUX_DRIVER_IPC_TOKEN` y `DBFLUX_AUTH_PROVIDER_IPC_TOKEN` para los procesos
hijos.

Este token es **solo de identidad de proceso** — cualquier proceso local que
pueda leerlo puede conectarse. No expongas la superficie IPC/MCP más allá de
localhost sin una capa de autenticación adicional. Ver [AI + MCP
Integration](MCP_AI_INTEGRATION.md) para el modelo de confianza.

### Backup y reseteo

DBFlux no tiene un comando dedicado de backup/restore, pero como todo vive en un
único archivo, ambas operaciones son sencillas.

#### Hacer un backup

Copia el único archivo de base de datos mientras DBFlux está cerrado:

```
~/.local/share/dbflux/dbflux.db        # Linux (ajusta según la plataforma)
```

Ese archivo contiene tus perfiles, historial, saved charts/queries y audit log.
Tus **secretos no están en él** — permanecen en el keyring del sistema operativo
— así que una base de datos copiada en otra máquina hará referencia a entradas
de keyring que no existen ahí hasta que reintroduzcas los secretos.

#### Reseteo completo

Para borrar los datos de DBFlux:

1. Elimina el **directorio de datos** (`~/.local/share/dbflux/` en Linux) —
   elimina la base de datos, los archivos de sesión, el token de auth de IPC y
   los known-hosts de SSH.
2. **Solo versiones antiguas:** elimina el directorio de configuración legado
   (`~/.config/dbflux/` en Linux) si todavía existe — las versiones actuales ya
   no lo usan.
3. **Borra las entradas del keyring manualmente.** Los secretos bajo el servicio
   `dbflux` permanecen en tu keyring del sistema operativo después de eliminar
   los directorios; elimínalos con la herramienta de keyring de tu plataforma si
   quieres un borrado completo.

> Eliminar el directorio de datos es irreversible. Haz un backup de `dbflux.db`
> primero si podrías querer recuperar tus perfiles o tu historial.

## El sitio web y la documentación

`dbflux.dev` y `docs.dbflux.dev` son sitios estáticos construidos desde este
repositorio. Estos sitios:

- no usan cookies, ni propias ni de terceros, y solo guardan una cosa en tu
  navegador: el tema que elijas (automático, claro u oscuro), que queda en el
  almacenamiento local y nunca se envía a ningún sitio;
- no cargan scripts de terceros de analítica, publicidad ni seguimiento;
- sirven sus fuentes, recursos y scripts desde el mismo host, así que una
  visita no contacta con ningún otro dominio;
- no mantienen ningún registro por visitante en el servidor que el proyecto
  pueda leer.

La búsqueda de la documentación se ejecuta en tu navegador contra un archivo
de índice descargado del mismo host. La consulta nunca sale de la página.

## Medición de uso del sitio web

> **Estado: no activa.** Esta sección describe la medición antes de que se
> publique. La versión que la active lo anunciará en sus notas de versión, y
> esta línea cambiará en el mismo commit.

Para saber qué páginas se leen y cuánto tardan en cargar, cada visita a una
página envía un pequeño informe anónimo. El script, el colector y el schema
que define cada campo aceptado están en este repositorio.

### Qué contiene un informe

| Campo | Ejemplo | De dónde sale |
|-------|---------|---------------|
| Host | `site` o `docs` | La página |
| Página | La ruta, como `/docs/usage/`. Nunca la query string ni el fragmento. | La página, comprobada contra la lista de páginas del build |
| Versión de la documentación e idioma de la página | `v0.7`, `es` | La página |
| Idioma del navegador | `es`, solo el idioma principal | El navegador |
| Tipo de pantalla | `mobile`, `tablet` o `desktop` | El navegador |
| Origen de la visita | `none`, `internal`, `search`, `github`, `social` u `other`. Nunca la dirección. | El navegador |
| Tiempos de carga | Tiempo hasta el primer byte, DOM listo, carga completa y largest contentful paint, en milisegundos | El navegador |
| Tiempo en la página | Solo el tiempo visible, en milisegundos | El navegador |
| Profundidad de lectura | Posición de scroll máxima en pasos del 25 %, y tiempo visible de cada encabezado de sección | El navegador |
| País | Código de dos letras, como `AR` | Cloudflare, a partir de la petición, antes de reenviarla |
| Navegador y sistema operativo | Familia y versión mayor, como Firefox 131 en Linux | Derivados del User-Agent antes de reenviar; la cadena completa se descarta |

Cada campo de texto acepta solo una lista fija de valores o un patrón
estricto. El colector rechaza cualquier otra cosa, así que un informe no puede
llevar texto libre.

### Qué no se recopila nunca

- La dirección IP. El Worker de Cloudflare que recibe un informe construye una
  petición nueva que contiene solo los campos anteriores, así que el servidor
  del proyecto nunca recibe la dirección del visitante.
- La cadena User-Agent completa, la dirección de referencia completa, las
  query strings ni los fragmentos.
- Cookies, almacenamiento del navegador, huellas digitales del navegador ni
  identificadores de ningún tipo: la medición no lee ni escribe ninguno de
  ellos. Dos informes de la misma persona no se pueden relacionar, y el
  proyecto no cuenta visitantes únicos.
- Movimientos del ratón, clics, pulsaciones de teclas, datos de formularios ni
  contenido de la página.

### Cómo desactivarla

El script no envía nada cuando el navegador indica Global Privacy Control o Do
Not Track, y el Worker descarta cualquier informe que llegue con alguna de
esas señales. Bloquear el script con un bloqueador de contenido también
funciona; las páginas se comportan igual sin él.

### Dónde se guardan los datos

Los informes se guardan en un servidor que el proyecto alquila a OVHcloud en la
Unión Europea, no en un servicio de analítica. Los informes sin procesar se
conservan 90 días; los totales diarios derivados de ellos se conservan de forma
indefinida. Solo el mantenedor los lee, a través de una red privada que el
proyecto gestiona por su cuenta. Las copias de seguridad se cifran antes de
salir del servidor y se guardan en Cloudflare R2, que conserva la copia cifrada
pero no la clave.

### Eliminación de datos

Un informe no contiene nada que identifique a una persona, así que no hay
ningún registro que buscar para un visitante concreto. Si crees que un informe
llevó algo que no debía, infórmalo de forma privada en
[privacy@dbflux.dev](mailto:privacy@dbflux.dev) o a través de
[GitHub Security Advisories](https://github.com/0xErwin1/dbflux/security/advisories/new)
en lugar de en un issue público. Los datos afectados se eliminan del
almacenamiento y de las copias de seguridad que los contengan.

## Proveedores de infraestructura

Estos servicios se sitúan entre el proyecto y tú, o guardan datos en nombre
del proyecto. Ninguno se usa para identificar visitantes individuales.

| Proveedor | Función | Qué ve |
|-----------|---------|--------|
| Cloudflare | Aloja el sitio web, la documentación y el endpoint MCP de documentación en `mcp.dbflux.dev`. Ejecuta el Worker que reenvía los informes de uso y guarda en R2 las copias de seguridad cifradas de esos informes. | Cada petición HTTP a esos hosts, incluyendo la dirección IP y el user agent, como cualquier host, y el contenido de un informe de uso mientras lo reenvía. Cloudflare expone al proyecto recuentos de tráfico agregados. No expone registros por visitante, y el proyecto no ha activado ninguna función que lo haga. En R2 solo guarda copias de seguridad cifradas. |
| OVHcloud | Aloja el servidor que guarda los informes de uso del sitio web, en un centro de datos de la Unión Europea. | Los informes guardados, como operador de la máquina en la que están. Nunca recibe la dirección IP ni el User-Agent de un visitante, porque los informes llegan al servidor sin ellos. No tiene ningún papel en la aplicación. |
| Google Search Console | Informa de cómo aparece el sitio en los resultados de búsqueda de Google. | Solo lo que el rastreador y los resultados de Google ya conocen. Ninguna página carga scripts de Google. |
| Fastmail | Aloja los buzones de las direcciones de correo de `dbflux.dev`. | Los mensajes que decidas enviar a esas direcciones, incluida tu dirección de correo. No interviene en la aplicación ni en el sitio web. |

El tratamiento que Cloudflare hace de los datos de las peticiones se describe
en la [política de privacidad de Cloudflare](https://www.cloudflare.com/privacypolicy/).

## El endpoint MCP de documentación

`mcp.dbflux.dev` permite a un cliente de IA buscar en la documentación. Una
sesión dura lo que dura una conexión y solo contiene los mensajes
intercambiados en ella. No hay cuentas, no se almacenan consultas de forma
persistente y no queda ningún registro que vincule una sesión con un visitante
una vez termina.

## GitHub

Los issues, pull requests, discusiones y descargas de releases están en GitHub.
Todo lo que publiques allí es público y se rige por la
[declaración de privacidad de GitHub](https://docs.github.com/site-policy/privacy-policies/github-general-privacy-statement).

## Cambios en esta política

Este archivo se versiona junto con el código fuente. El historial de commits de
`PRIVACY.md` es el registro de cambios. Cualquier cambio que haga que la
aplicación o el sitio web recopilen algo que hoy no recopilan se anunciará en
las notas de la versión que lo introduzca.

## Contacto

Las preguntas van a un issue en este repositorio con el prefijo `[privacy]` en
el título. Para cualquier cosa que no deba ser pública, escribe a
[privacy@dbflux.dev](mailto:privacy@dbflux.dev) o usa
[GitHub Security Advisories](https://github.com/0xErwin1/dbflux/security/advisories/new)
en su lugar.

## Relacionado

- [Settings & Hooks](SETTINGS.md) — los controles de General/Audit/Storage
  referenciados aquí.
- [Connecting → Advanced Setup](CONNECTIONS.md) — dónde se introducen los
  secretos.
- [Audit](AUDIT.md) — el schema completo de eventos de auditoría y los detalles
  de redacción.
