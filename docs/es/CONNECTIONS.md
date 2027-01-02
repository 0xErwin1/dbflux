# Conectar a una base de datos — Configuración avanzada

Esta guía cubre todo lo que hay en el Connection Manager más allá del formulario
básico de "host, port, user, password": llegar a una base de datos a través de
un túnel SSH, un proxy o AWS SSM; autenticarse con Auth Profiles gestionados por
un provider (AWS SSO); y obtener valores de campos individuales desde un secret
manager o parameter store en lugar de escribirlos directamente.

Para un primer recorrido (crear una conexión, explorar el schema, ejecutar
queries) consulta [Primeros pasos](GETTING_STARTED.md). Este documento empieza
por abrir el Connection Manager y elegir un driver, y luego cubre la pestaña
**Access** y los selectores de fuente de valores.

---

## Abrir el Connection Manager

Abre el Connection Manager para crear o editar conexiones:

- Pulsa `Ctrl+Shift+N` (`Cmd+Shift+N` en macOS).
- Desde el sidebar, pulsa `c`.
- O usa el command palette (`Ctrl+Shift+P` / `Cmd+Shift+P` en macOS) y ejecuta
  **Open connection manager**.

## Elegir un driver

El Connection Manager muestra un selector de drivers. Los drivers disponibles
dependen de los features con los que se compiló el binario; el build estándar
incluye SQLite, PostgreSQL, MySQL/MariaDB, Microsoft SQL Server, Amazon
Redshift, ClickHouse, Trino, Presto, TursoDB, DuckDB, MongoDB, DynamoDB, Redis, InfluxDB, CloudWatch
Logs, Amazon S3 y AWS Secrets. El selector agrupa los drivers por categoría:
Relacional, Documentos, Clave-valor, Series temporales y logs, Almacenamiento de
objetos, y Almacenes de secretos.
Los drivers RPC registrados externamente también aparecen aquí cuando están
configurados (ver `docs/RPC_SERVICES_CONFIG.md`).

Usa `/` para filtrar la lista de drivers, `j`/`k` (o las flechas) para moverte,
y `Enter` para seleccionar.

Cada driver ofrece su propio formulario de conexión. El formulario es dinámico:
solo muestra los campos que ese driver realmente necesita. Los drivers
respaldados por archivo, como SQLite, usan un formulario de ruta de archivo. La
mayoría de los drivers relacionales también aceptan una única cadena de
conexión; ver [Modo formulario vs. URI directa](#modo-formulario-vs-uri-directa).

La sección **Seguridad** al final de la pestaña Main contiene el interruptor
**Solo lectura**. Cuando está activado, DBFlux bloquea los cambios hechos desde la
grilla de datos, el constructor visual de consultas y la comparación de esquemas en
esa conexión, rechaza las sentencias del editor de consultas que cambiarían datos o
esquema, y deniega las llamadas MCP por encima de la clase `read` (ver
[Conexiones de solo lectura](MCP_AI_INTEGRATION.md#conexiones-de-solo-lectura)).
Las sentencias de lectura se siguen ejecutando. En la app, activar el ajuste se aplica
de inmediato a una conexión abierta, mientras que desactivarlo surte efecto al reconectar.
MCP toma cualquiera de los dos cambios en su siguiente llamada. El editor clasifica cada sentencia por
su texto, así que una función con efectos secundarios llamada desde un `SELECT`, como
`setval` de PostgreSQL, se sigue ejecutando: las credenciales de solo lectura en la
base de datos siguen siendo el límite más fuerte.

La pestaña Main también tiene un selector **Entorno** (Desarrollo, Staging,
Producción, **Ninguno** o un entorno personalizado) y una fila **Regla de
seguridad** que por defecto muestra **Usar la regla del entorno**. La regla del
entorno decide qué hace DBFlux antes de ejecutar una sentencia que cambia datos, y
una regla de la conexión solo puede hacerla más estricta. Ver
[Entornos y reglas de seguridad](ENVIRONMENTS.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/connections/driver-picker-dark.webp">
  <img src="../images/connections/driver-picker-light.webp" alt="El selector de drivers del Connection Manager, con los drivers agrupados en relacionales, de documentos, clave-valor, series temporales y almacenamiento de objetos">
</picture>

---

## La pestaña Access: cómo llega DBFlux a la base de datos

Cada conexión usa exactamente **un** método de acceso, elegido en el desplegable
**Access Method**. Cambiar de método borra la configuración de los demás — una
conexión es Direct, SSH, Proxy o SSM, nunca una combinación.

| Método                  | Qué hace                                                                                                                                                                                            |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Direct**              | Conecta directamente al host/port de la pestaña Main. Puede seguir resolviendo fuentes de valores por campo (ver [Fuentes de valores](#value-sources-secret-manager-parameter-store-auth-session)). |
| **SSH Tunnel**          | Abre un port-forward local a través de un host SSH, y conecta a través de él.                                                                                                                       |
| **Proxy**               | Enruta la conexión a través de un proxy SOCKS5 o HTTP/HTTPS.                                                                                                                                        |
| **SSM Port Forwarding** | Usa AWS Systems Manager para hacer port-forward a una instancia y conecta a través del túnel. Requiere el build feature `aws`.                                                                      |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/connections/access-tab-dark.webp">
  <img src="../images/connections/access-tab-light.webp" alt="La pestaña Access de una conexión PostgreSQL con la lista Access Method abierta en Direct, SSH Tunnel, Proxy y SSM Port Forwarding">
</picture>

### Qué ocurre cuando pulsas Connect

DBFlux ejecuta un pipeline pre-connect fijo antes de que el driver abra un
socket:

1. **Authenticating** — valida o refresca la sesión del Auth Profile
   seleccionado (aquí puede ocurrir un login por navegador de AWS SSO).
2. **Resolving values** — resuelve cada fuente de valores por campo (secret
   manager, parameter store, variable de entorno, campo de auth-session) y las
   aplica a la configuración.
3. **Opening access** — establece el túnel SSH, el proxy o la sesión SSM (o
   nada, en el caso de Direct).
4. **Driver connect + schema fetch** — el driver conecta y DBFlux carga el
   schema superficial.

Los **hooks** de conexión (si tienes alguno vinculado) se ejecutan en las fases
PreConnect, PostConnect, PreDisconnect y PostDisconnect alrededor de este
pipeline. Ver [Settings & Hooks](SETTINGS.md#connection-hooks).

---

## Cuando una conexión falla

Si un intento de conexión falla, el error aparece en un toast y la fila de la
conexión conserva un ícono de error rojo. Pasa el puntero sobre el ícono para
leer el error. Elige **Reintentar** en el menú contextual de la fila, o presiona `Enter`
sobre la fila, para volver a conectar. La marca se borra cuando empieza un nuevo
intento, cuando la conexión tiene éxito o cuando editas la conexión.

Para saber qué paso falló y por qué, ejecuta **Diagnosticar** desde el menú contextual de la fila (**Diagnosticar…**) o desde el toast del error. Consulta [Diagnóstico de conexión](CONNECTION_DIAGNOSTICS.md).

## Desconectar con una consulta en ejecución

Desconectar una conexión que todavía tiene una consulta en ejecución pregunta
primero: **Cancelar consulta** detiene la consulta y mantiene la conexión
abierta, **Seguir esperando** no toca ninguna de las dos, y **Desconectar de
todos modos** cancela la consulta y desconecta. `Enter` elige **Cancelar
consulta** y `Escape` elige **Seguir esperando**. Cerrar la ventana de DBFlux
mientras hay una consulta en ejecución en cualquier conexión hace la misma
pregunta, nombrando las conexiones, con **Salir de todos modos** en lugar de
**Desconectar de todos modos**.

---

## Modos TLS y verificación del servidor

Cifrar una conexión no demuestra por sí solo qué servidor respondió. Qué hace cada modo:

| Driver | Cifrado, comprueba certificado y nombre del host | Comprueba el certificado, no el nombre del host | No comprueba el servidor ni garantiza cifrado | Sin cifrar |
|---|---|---|---|---|
| PostgreSQL, Redshift | `verify-full` | `verify-ca` | `allow`, `prefer`, `require` | `disable` |
| MySQL, MariaDB | `verify-identity` | `verify-ca` | `preferred`, `required` | `disabled` |
| SQL Server | `required (validate cert)` | — | `off`, `on (accept self-signed)` | — |
| MongoDB, Redis | `verify` | — | `on` | `off` |

`allow`, `prefer` y `preferred` pasan a texto plano cuando no se puede negociar TLS. En SQL Server, `off` solo cifra el inicio de sesión, salvo que el servidor obligue a cifrar. Una conexión nueva en el Connection Manager empieza en `prefer` (PostgreSQL, Redshift), `preferred` (MySQL, MariaDB), `on` (SQL Server) u `off` (MongoDB, Redis). Las conexiones guardadas, importadas y por URI conservan el modo que tenían. Un SQL Server que no ofrece cifrado rechaza `on` con "Server does not allow the requested encryption level"; elige `off` para él.

Cuando el host no es este equipo y el modo elegido no comprueba ambas cosas, el Connection Manager lo indica debajo de **Modo SSL** y nombra el modo que sí lo hace. No cambia el modo por ti. La línea no aparece en el modo URI de conexión, con una fuente de valor distinta de Literal para el host, ni a través de un túnel SSH, un proxy o SSM, porque ahí el formulario no puede saber qué verificará el driver.

## Túneles SSH

Puedes usar un túnel SSH de dos formas:

- **Referenciar un túnel guardado** — elige un perfil de túnel que gestiones de
  forma centralizada en **Settings → SSH Tunnels**. Recomendado cuando
  reutilizas el mismo bastion en varias conexiones.
- **Inline** — rellena los campos SSH directamente en la pestaña Access. Más
  adelante puedes pulsar **Save as tunnel** para convertirlo en un perfil
  reutilizable.

### Campos SSH

| Campo                            | Notas                                                                                                              |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| **Host** / **Port**              | El servidor SSH. El puerto suele ser `22`.                                                                         |
| **Username**                     | Usuario SSH.                                                                                                       |
| **Auth method**                  | **Private Key** o **Password**.                                                                                    |
| **Key path** (Private Key)       | Ruta a la clave privada. **Déjalo vacío para usar tu SSH agent o las claves por defecto** (`~/.ssh/id_rsa`, etc.). |
| **Key passphrase** (Private Key) | Opcional; se guarda en el keyring del sistema operativo al marcar **Save**.                                        |
| **Password** (Password auth)     | Se guarda en el keyring del sistema operativo al marcar **Save**.                                                  |

No existe una opción separada de "SSH agent" — la autenticación basada en agente
es lo que obtienes al elegir **Private Key** y dejar la ruta de la clave vacía.

**Test SSH** verifica el túnel sin guardar la conexión.

### Referenciar un host de tu configuración SSH

El desplegable **SSH config host** lista cada `Host` que define tu
`~/.ssh/config`, con el usuario, el nombre de host y el puerto a los que
resuelve cada uno. Al elegir uno se guarda el alias y no los valores a los que
resuelve, de modo que una edición posterior de tu configuración SSH se aplica
en la siguiente conexión sin tocar el perfil. Mientras hay un alias
seleccionado, los campos **Host**, **Port** y **Username** no muestran nada y
quedan deshabilitados —el alias es el destino—, y una ruta de clave vacía toma
el `IdentityFile` que ese host indique, o el SSH agent y las claves por defecto
si no indica ninguna. `Include`, `Match` y los tokens `%h`, `%r` y `%d` dentro
de un `IdentityFile` se resuelven como los resuelve OpenSSH.

Los hosts cuya configuración usa `ProxyJump` se resuelven y conectan a través de
cada salto bastión (incluidas cadenas multisalto y `ProxyJump none`),
verificando la clave de host y las credenciales de cada salto. Un host cuya
configuración necesite `ProxyCommand` aparece en la lista con una marca: DBFlux
no puede alcanzarlo, y la conexión falla con ese motivo en lugar de conectar
directamente al destino. Las claves de host se
siguen verificando contra el almacén propio de DBFlux en su directorio de
datos, no contra tu `~/.ssh/known_hosts`, así que un host al que llevas años
llegando desde una terminal igual te pide confirmar su clave la primera vez.

### Claves de host registradas

Un túnel solo se conecta a un host cuya clave DBFlux haya fijado. **Settings →
Túneles SSH → Claves de host registradas** lista todas las claves en las que
este equipo confía, ordenadas por host y luego por puerto, con el total en la
cabecera (`· 1.284`).

- **Búsqueda** — el campo sobre la lista conserva las claves cuyo `host:puerto`
  o huella SHA256 contiene lo que escribes, sin distinguir mayúsculas; escribir
  `bastion.example.com:22` coincide con ese host y puerto tal cual. Mientras una
  consulta filtra, la cabecera dice `· 3 de 1.284`. **Esc** o **Quitar filtro**
  la vacía.
- **Listas largas** — la lista tiene su propia área de desplazamiento que crece
  con la ventana y dibuja solo las filas visibles, así que miles de claves van
  tan rápido como unas pocas.
- **Teclado** — **↑ ↓** mueven, **PgUp PgDn** saltan una página, **Enter**
  elimina la clave bajo el cursor y **↓** en el campo de búsqueda entra en la
  lista.
- **Desde una advertencia de clave cambiada** — **Open Settings** en el aviso de
  clave cambiada del Connection Manager abre esta lista ya filtrada por ese host
  y puerto. Al eliminar su clave se quita el filtro, ves de nuevo la lista
  completa y puedes probar el túnel para comparar la nueva huella.

Eliminar una clave hace que la próxima conexión a ese host lo rechace hasta que
vuelvas a confiar en él.

### Dónde viven los secretos SSH

Las passphrases y contraseñas se guardan en el **keyring del sistema
operativo**, nunca en la base de datos. La casilla **Save** solo aparece cuando
hay un keyring disponible; si no lo hay, los secretos no se persisten y tendrás
que reintroducirlos cada sesión. Ver [Datos y privacidad →
Secretos](PRIVACY.md#secretos-y-el-keyring-del-sistema-operativo).

---

## Proxies

Los proxies se gestionan en **Settings → Proxies**; la pestaña Access solo
*selecciona* un proxy guardado y muestra sus detalles. Si no tienes ninguno, la
pestaña te enlaza a Settings.

| Campo               | Notas                                                                                                                                                                                                              |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Type**            | `SOCKS5`, `HTTP` o `HTTPS`. Puerto por defecto: `1080` para SOCKS5, `8080` para HTTP/HTTPS.                                                                                                                        |
| **Host** / **Port** | El endpoint del proxy.                                                                                                                                                                                             |
| **Auth**            | `None`, o `Basic` con un usuario (la contraseña se guarda en el keyring).                                                                                                                                          |
| **No Proxy**        | Hosts/patrones separados por comas para omitir el proxy. Soporta `*` (todos), hosts exactos y coincidencias de sufijo (con o sin punto inicial), sin distinguir mayúsculas/minúsculas. **No soporta rangos CIDR.** |
| **Certificado de CA** | Solo `HTTPS`, opcional. La ruta de un archivo PEM (`.pem` o `.crt`, uno o varios certificados) para un proxy cuyo certificado emitió tu organización. Los certificados se suman a los del sistema para la conexión con ese proxy; la verificación nunca se desactiva. Un archivo que no se puede leer o que no contiene ningún certificado impide guardar, y hace fallar la conexión si se estropea después. Los paquetes exportados llevan la ruta, no el archivo. |
| **Enabled**         | Cuando un perfil de proxy está deshabilitado, la conexión recurre a una conexión **directa** (con un aviso) en lugar de fallar.                                                                                    |

> **Aviso:** un proxy deshabilitado, o un host remoto que coincide con **No
> Proxy**, resulta en una conexión directa silenciosa. Si esperabas que el
> tráfico pasara por el proxy y no fue así, revisa primero estos dos casos.

---

## Auth Profiles (AWS SSO y credenciales compartidas)

Los Auth Profiles contienen autenticación gestionada por un provider que DBFlux
resuelve en el momento de conectar. Se crean en **Settings → Auth Profiles** y
se seleccionan por conexión. En este build los providers integrados son **solo
AWS**:

| Provider                   | Para qué se usa                                                                                          |
| -------------------------- | -------------------------------------------------------------------------------------------------------- |
| **AWS SSO**                | Login de IAM Identity Center (SSO) que resuelve una cuenta + rol.                                        |
| **AWS SSO Session**        | Una sesión SSO reutilizable (Start URL + región + scopes) de la que pueden heredar los perfiles AWS SSO. |
| **AWS Shared Credentials** | Un perfil con nombre escrito en `~/.aws/credentials` (access key / secret / session token opcional).     |

Los providers de auth RPC registrados externamente pueden añadir más entradas
aquí; ver [RPC Services](RPC_SERVICES_CONFIG.md).

> Los perfiles AWS que DBFlux refleja en vivo desde tu `~/.aws/config` aparecen
> como **de solo lectura** — puedes seleccionarlos pero no editarlos aquí; edita
> los archivos de AWS directamente.

### PostgreSQL en Amazon RDS con IAM

En una compilación con PostgreSQL y AWS, activa **AWS RDS IAM** en **Main → Authentication**. Introduce el endpoint real de RDS, el puerto, la base de datos y el usuario de PostgreSQL habilitado para IAM. Deja la contraseña vacía. En **Access**, selecciona el perfil de AWS SSO o de credenciales compartidas para firmar el token. En una conexión directa sin perfil, el SDK de AWS usa su cadena predeterminada de credenciales.

Para un endpoint privado, selecciona **AWS SSM** en **Access** y usa el puerto de la base de datos como puerto remoto. El perfil de acceso SSM abre el túnel y firma el token, salvo que selecciones otro perfil para la base de datos o indiques `awsProfile` en la URI. DBFlux conecta al puerto local del túnel y usa el endpoint real para firmar el token y verificar el nombre de host TLS. IAM siempre verifica TLS. Selecciona **verify-full** para especificar el archivo de CA de RDS si lo necesitas. El SDK genera un token para cada conexión nueva. El túnel SSM sigue requiriendo la CLI de AWS y el complemento Session Manager.

En modo URI puedes usar el siguiente ejemplo. Omite `awsProfile` si seleccionas un perfil de autenticación de DBFlux. El parámetro opcional `awsRegion` indica la región de la base de datos. Si se omite, DBFlux busca la región en el nombre de host estándar de RDS, después en el perfil de autenticación seleccionado y, por último, en la cadena de regiones del SDK de AWS.

```text
postgresql://reader@instance.example.us-east-1.rds.amazonaws.com:5432/app?dbfluxAuth=rds-iam&awsRegion=us-east-1&sslrootcert=/path/to/rds-ca-bundle.pem
```

### MongoDB Atlas con AWS IAM

En una compilación compatible con MongoDB y AWS, selecciona **Connection URI** y acceso **Direct**. En **Access**, elige un perfil de AWS SSO o de credenciales compartidas, o deja el perfil vacío para usar la cadena de credenciales predeterminada del SDK de AWS. Deja vacíos el usuario y la contraseña. El controlador obtiene credenciales vigentes cada vez que se autentica.

```text
mongodb+srv://cluster.example.com/app?authMechanism=MONGODB-AWS&authSource=%24external&readPreference=secondaryPreferred
```

Las conexiones SRV usan TLS verificado de forma predeterminada. Para una lista de servidores `mongodb://`, incluye `tls=true`. Mantén el modo URI para conservar el mecanismo de autenticación y la preferencia de lectura. MongoDB IAM no admite acceso mediante SSH, proxy ni SSM.

### Crear un perfil AWS SSO

El formulario está guiado por el provider. Para AWS SSO rellenas:

| Campo             | Notas                                                                                                                                                 |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Profile name**  | p. ej. `dev`.                                                                                                                                         |
| **SSO session**   | Referencia opcional a un perfil **AWS SSO Session**. Al fijarla, el Start URL y la región se heredan y sus campos inline se deshabilitan visualmente. |
| **SSO Start URL** | La URL de tu portal de Identity Center (omítela si usas una sesión).                                                                                  |
| **Region**        | p. ej. `us-east-1`.                                                                                                                                   |
| **Endpoint URL**  | Opcional, p. ej. `http://localhost:4566` para LocalStack. Solo afecta a Secrets Manager y SSM, mediante una sección `[services]` en `~/.aws/config`. Los perfiles AWS Shared Credentials tienen el mismo campo. |
| **Account**       | Un desplegable que se rellena **después de iniciar sesión** — lista las cuentas a las que tu sesión SSO tiene acceso.                                 |
| **Role**          | Un desplegable que se rellena una vez elegida una cuenta.                                                                                             |

Los desplegables **Account** y **Role** son dinámicos: requieren una sesión SSO
activa y se refrescan cuando cambian sus dependencias. Si están vacíos, inicia
sesión primero (ver abajo).

El **SSO Wizard** ofrece el mismo flujo como un creador guiado, paso a paso:
introduce nombre, Start URL y región; te inicia sesión y luego lista las cuentas
y roles para que elijas.

### El flujo de login SSO

Cuando una conexión (o los desplegables Account/Role) necesita una sesión SSO,
DBFlux abre un modal de login:

- **Abre tu navegador automáticamente** en la URL de verificación.
- Si el navegador no se puede abrir, el modal muestra la URL con una acción
  **Copy URL** para que la abras manualmente.
- DBFlux continúa automáticamente en cuanto terminas de autenticarte en el
  navegador.
- **El login SSO expira a los 5 minutos.**

### Seleccionar un Auth Profile por conexión

- **Modo Direct** — el Auth Profile es *opcional*. Se usa para autenticarse en MongoDB Atlas, firmar tokens de RDS IAM o resolver
  fuentes de valores Secret/Parameter/Auth (siguiente sección).
- **Modo SSM** — el Auth Profile es **obligatorio**.
- Si algún campo usa una fuente de valores Secret/Parameter cuyo provider es un
  auth provider, se requiere un Auth Profile correspondiente o la conexión se
  rechaza antes de conectar.

Cada fila de perfil tiene botones **Manage**, **Login** y **Refresh**. **Login**
solo está habilitado cuando el perfil seleccionado realmente necesita iniciar
sesión.

---

## SSM Port Forwarding (acceso gestionado)

El acceso "gestionado" permite que un provider abra el camino hacia el host por
ti. La implementación incluida es **AWS SSM Port Forwarding** (requiere el
feature `aws`).

| Campo            | Notas                                                               |
| ---------------- | ------------------------------------------------------------------- |
| **Instance ID**  | Instancia EC2 de destino. Soporta un selector de fuente de valores. |
| **Region**       | Por defecto `us-east-1` si se deja en blanco.                       |
| **Remote Port**  | El puerto de la instancia al que se hace el forward.                |
| **Auth Profile** | **Obligatorio** — el perfil AWS usado para iniciar la sesión SSM.   |

El puerto **local** del túnel lo asigna automáticamente DBFlux y el sistema
operativo — solo el puerto remoto es configurable.

SSM necesita el AWS CLI y el plugin de Session Manager en el `PATH`. En macOS y
Linux, cuando DBFlux se abre fuera de una terminal (desde Finder, el Dock o una
entrada de escritorio), lee el `PATH` de tu shell de login al arrancar, así que
encuentra las herramientas instaladas con Homebrew o agregadas en la
configuración del shell. Si el shell tarda más de cinco segundos en iniciar,
DBFlux conserva el `PATH` con el que se abrió y registra una advertencia.

---

## Fuentes de valores: Secret Manager, Parameter Store, Auth Session

Cualquier campo individual de una conexión (host, password, etc.) puede obtener
su valor desde una fuente externa en lugar de un literal. Haz clic en el
selector de fuente junto a un campo y elige:

| Fuente                   | Qué hace                                                           |
| ------------------------ | ------------------------------------------------------------------ |
| **Literal**              | El valor que escribes (por defecto).                               |
| **Environment Variable** | Se lee de una variable de entorno por nombre.                      |
| **Dotenv File**          | Se lee una clave de un archivo `.env` tuyo, escrito como `ruta#CLAVE`. |
| **Secret File**          | Se lee un archivo tuyo completo, o una clave de un archivo JSON, escrito como `ruta` o `ruta#clave_json`. |
| **Secret Manager**       | Se obtiene de un secret provider (AWS Secrets Manager).            |
| **Parameter Store**      | Se obtiene de un parameter provider (AWS SSM Parameter Store).     |
| **Auth Session Field**   | Toma un campo de la sesión/credenciales resuelta del Auth Profile. |

Notas:

- Las fuentes Secret/Parameter pueden apuntar a una **clave JSON** dentro de un
  secreto JSON, de forma que un único documento JSON almacenado puede alimentar
  varios campos.
- Los valores resueltos desde referencias de Secret Manager y Parameter Store se
  cachean durante **5 minutos** para evitar volver a obtenerlos en cada
  reconexión. Los valores de variables de entorno, archivos dotenv y archivos de
  secretos se leen en cada uso.
- Las fuentes Secret/Parameter respaldadas por un auth provider **requieren un
  Auth Profile** en la conexión (se valida antes de conectar).
- Para llegar a LocalStack o a un endpoint de VPC, define **Endpoint URL** en el
  Auth Profile de AWS. El SDK de AWS también respeta
  `AWS_ENDPOINT_URL_SECRETS_MANAGER` y `AWS_ENDPOINT_URL_SSM`.

> **Atención:** DBFlux escribe el endpoint en una sección `[services]` a la que
> apunta el perfil, por lo que solo se aplica a Secrets Manager y SSM. Eso
> incluye los comandos `secretsmanager` y `ssm` del AWS CLI y el port
> forwarding de SSM que usen ese perfil. DynamoDB, S3 y CloudWatch mantienen sus
> endpoints por defecto. Una sección `[services]` compartida con otro perfil
> nunca se edita: DBFlux le da a este perfil su propia copia.

### Variables de entorno y archivos dotenv

Ambas fuentes se leen cada vez que DBFlux se conecta, así que un valor rotado se
usa en la siguiente conexión sin reiniciar DBFlux. DBFlux guarda solo la
referencia (el nombre de la variable, o la ruta del archivo y la clave), nunca
el valor, y ninguna de las dos fuentes se cachea.

| Entrada del campo | Fuente | Lee |
|-------------------|--------|-----|
| `DB_PASSWORD` | Environment Variable | `DB_PASSWORD` del entorno con el que se inició DBFlux |
| `~/.config/dbflux/prod.env#DB_PASSWORD` | Dotenv File | `DB_PASSWORD` de ese archivo |

Un archivo dotenv debe cumplir estas reglas; si no, la conexión falla con un
error que nombra el archivo y la clave pero nunca muestra un valor:

- La ruta es absoluta o empieza con `~/`.
- Es un archivo regular (se sigue un symlink a uno) de hasta 64 KiB y 1024
  entradas, codificado en UTF-8.
- En Linux y macOS, solo su dueño puede leerlo o escribirlo (`chmod 600`), y
  ese dueño es el usuario con el que se ejecuta DBFlux.
- Cada línea está vacía, es un comentario `#` o es `CLAVE=valor`, con un prefijo
  `export` opcional. Un valor puede ir sin comillas (se quita un ` # comentario`
  final), entre comillas simples (se toma tal cual) o entre comillas dobles (se
  interpretan `\n`, `\t`, `\"`, `\\` y `\$`). Los valores ocupan una línea y `${VAR}` no se expande.
  Si una clave aparece dos veces, gana la última definición.

| Problema | Error |
|----------|-------|
| Variable no definida | `Environment variable 'DB_PASSWORD' not set` |
| Variable definida como cadena vacía | `Environment variable 'DB_PASSWORD' is empty` |
| Archivo inexistente | `Dotenv file '~/prod.env' does not exist` |
| Archivo sin permiso de lectura | `Dotenv file '~/prod.env' cannot be read: permission denied` |
| Archivo abierto a otros usuarios | `Dotenv file '~/prod.env' can be read or changed by other users (mode 644); restrict it with chmod 600` |
| Archivo de otro usuario | `Dotenv file '~/prod.env' is owned by another user; DBFlux only reads files owned by the user it runs as` |
| Línea que no es una entrada | `Dotenv file '~/prod.env' has a malformed entry on line 4` |
| Clave ausente en el archivo | `Key 'DB_PASSWORD' is not defined in dotenv file '~/prod.env'` |
| Clave con valor vacío | `Key 'DB_PASSWORD' in dotenv file '~/prod.env' is empty` |

Una lectura fallida detiene la conexión. DBFlux nunca recurre a una contraseña
guardada en el keyring para ese campo.

> **Atención:** un lanzador de escritorio inicia DBFlux con el entorno de la
> sesión, no con el de tu shell. Una variable exportada solo en `~/.zshrc` o
> `~/.bashrc` no es visible para DBFlux abierto desde el menú de aplicaciones;
> usa un archivo dotenv, o define la variable en el entorno de tu sesión.

### Archivos de secretos

Una fuente Secret File lee un archivo que escribe otra herramienta, como un
secreto aprovisionado por sops-nix o por credenciales de systemd. DBFlux lee el
archivo en cada conexión, así que un archivo rotado con un rename atómico o un
cambio de symlink se usa en la siguiente conexión sin reiniciar DBFlux. Al
cambiar de base de datos en una conexión abierta, solo el campo de contraseña se
vuelve a leer de su archivo; los demás campos respaldados por archivos conservan
el valor resuelto al conectar. DBFlux guarda solo la referencia,
nunca el contenido del archivo:

```json
{"source": "file", "path": "~/.config/dbflux/db.json", "json_key": "password"}
```

| Entrada del campo | Valor |
|-------------------|-------|
| `/run/secrets/db_password` | El archivo completo, sin exactamente un salto de línea final (`\n` o `\r\n`) |
| `~/.config/dbflux/db.json#password` | El campo `password` de primer nivel de un objeto JSON, que debe ser una cadena, un número o un booleano |

La entrada se divide en su último `#`, y la parte de la clave es opcional.

Un archivo de secretos debe cumplir estas reglas; si no, la conexión falla con
un error que nombra el archivo y la clave pero nunca muestra su contenido:

- La ruta es absoluta o empieza con `~/`.
- Es un archivo regular (se sigue un symlink a uno; se rechazan directorios y
  FIFOs) de hasta 64 KiB, codificado en UTF-8.
- En Linux y macOS, solo su dueño puede leerlo o escribirlo. Se rechaza
  cualquier bit de lectura o escritura para el grupo u otros usuarios; los modos
  `0400` y `0600` funcionan.
- En Linux y macOS, su dueño es el usuario con el que se ejecuta DBFlux. Se
  rechaza un archivo de otro usuario, incluido root, aunque su modo permita
  leerlo.

| Problema | Error |
|----------|-------|
| Archivo inexistente | `Secret file '/run/secrets/db_password' does not exist` |
| Archivo sin permiso de lectura | `Secret file '/run/secrets/db_password' cannot be read: permission denied` |
| Directorio, FIFO u otro archivo no regular | `Secret file '/run/secrets/db_password' is not a regular file` |
| Archivo demasiado grande | `Secret file '/run/secrets/db_password' is larger than 64 KiB` |
| Contenido que no es UTF-8 | `Secret file '/run/secrets/db_password' is not valid UTF-8` |
| Archivo abierto a otros usuarios | `Secret file '/run/secrets/db_password' can be read or changed by other users (mode 440); restrict it with chmod 600` |
| Archivo de otro usuario | `Secret file '/run/secrets/db_password' is owned by another user; DBFlux only reads files owned by the user it runs as` |
| Archivo vacío | `Secret file '/run/secrets/db_password' is empty` |
| Clave indicada y contenido que no es JSON válido o no es un objeto | `Secret file '~/.config/dbflux/db.json' is not a valid JSON object, so key 'password' cannot be read` |
| Clave vacía después de `#` | `JSON key in secret file '~/.config/dbflux/db.json' is empty` |
| Clave ausente en el objeto | `Key 'password' is not defined in secret file '~/.config/dbflux/db.json'` |
| Clave con un objeto, un array o null | `Key 'password' in secret file '~/.config/dbflux/db.json' is not a string, number or boolean` |
| Clave con una cadena vacía | `Key 'password' in secret file '~/.config/dbflux/db.json' is empty` |

Un archivo inexistente, bloqueado o sin permiso detiene la conexión con un error
visible. DBFlux nunca recurre a una contraseña guardada en el keyring para ese
campo.

#### Archivos de sops-nix, secretspec y credenciales de systemd

DBFlux solo lee archivos. Estas herramientas son dueñas de los archivos y los
descifran; DBFlux nunca las ejecuta.

| Herramienta | Qué configurar |
|-------------|----------------|
| sops-nix (módulo de NixOS) | Los secretos aparecen en `/run/secrets/<nombre>`. Por defecto pertenecen a root, así que define el `owner` del secreto como tu usuario. Mantén el `mode = "0400"` por defecto: un modo legible por el grupo, como `0440`, se rechaza. |
| sops-nix (módulo de Home Manager) | Los secretos viven en `$XDG_RUNTIME_DIR/secrets.d` y se exponen con symlinks en `~/.config/sops-nix/secrets/`; apunta el campo al symlink. |
| secretspec | Escribe el secreto resuelto en un archivo tuyo con modo `0600` y apunta el campo a él. |
| Credenciales de systemd | Ver abajo. |

`LoadCredential=`, `LoadCredentialEncrypted=` y `SetCredential=` exponen
archivos en `$CREDENTIALS_DIRECTORY` solo a los procesos de esa unidad. El
directorio es privado del servicio: un DBFlux de escritorio iniciado fuera de esa
unidad no puede leerlo y no debe suponer que tiene acceso. Solo un DBFlux lanzado
dentro de la unidad, por ejemplo como servicio transitorio de
`systemd-run --user` con `LoadCredential=`, puede usar
`$CREDENTIALS_DIRECTORY/<nombre>`. DBFlux no expande variables de entorno en las
rutas, así que escribe la ruta absoluta ya expandida.

---

## Importar un paquete de conexiones

**Import connections** en el Connection Manager lee un archivo de paquete de
conexiones. Un paquete puede incluir hooks y referencias de valores, y ambos
actúan en tu máquina al conectar, así que la vista previa de la importación los
lista antes de guardar nada:

- Los **hooks** se listan por conexión con su fase y el comando y los argumentos
  que ejecutan (o el script o el código Lua). Si el script o el código Lua de un
  hook está en un archivo, la vista previa muestra la ruta del archivo, no su
  contenido: abre ese archivo y léelo antes de activar el hook. Un hook de un
  paquete siempre se importa **desactivado**, diga lo que diga el paquete. No se
  ejecuta nada hasta que lo leas y lo actives en la pestaña Hooks de la
  conexión.
- Las **referencias de valores** que leen fuera del paquete (`env`, `file`,
  `dotenv`, `secret`, `parameter` y `auth`) se listan por conexión con el campo
  que rellenan y lo que leen: la variable, la ruta del archivo, la clave de
  dotenv o el proveedor y el localizador. Una conexión permitida lee cada una en
  esta máquina al conectar, y la referencia que rellena la contraseña se envía
  al host que usa la conexión, que la vista previa muestra cuando el paquete lo
  fija.
- Los **campos que se ejecutan al conectar**, como Init SQL y el catálogo
  DuckLake de DuckDB, se listan con su texto, recortado si es largo. El
  controlador declara cuáles son.
- Los **valores que llegan a esta máquina o a sus credenciales** se listan con
  la forma en que lo hacen. Los declara cada controlador: una ruta de base de
  datos de DuckDB que no sea un archivo local común (`ducklake:`, `md:`,
  `https://`, `s3://`, un recurso compartido de red), una ruta de SQLite en un
  recurso compartido de red, RDS IAM de PostgreSQL (la casilla, o
  `dbfluxAuth=rds-iam` en una URI), el inicio de sesión `MONGODB-AWS`,
  `MONGODB-OIDC` y `GSSAPI` de MongoDB, y un endpoint personalizado de los
  controladores de DynamoDB, CloudWatch Logs, S3 y AWS Secrets Manager. Las
  rutas de certificados, claves y archivos de base de datos locales no se
  listan.
- Se listan los **perfiles de autenticación** que el paquete vincula por sí
  mismo: uno local nombrado en un campo de la conexión, en los ajustes de acceso
  o como referencia, y uno que trae el propio paquete, mostrado con su proveedor
  y sus ajustes, porque puede nombrar credenciales que ya están en esta máquina.
  El perfil del paquete se importa en ambos casos y no hace nada hasta que algo
  lo usa. Un perfil que eliges tú en el diálogo de importación no necesita otro
  permiso.

Debajo de cada lista, una casilla permite que esa conexión los use. Está
desmarcada por defecto. Una conexión que no permitas se importa igualmente, sin
ninguno de ellos, y el resultado lista lo que cambió: los campos que quedaron
vacíos, los campos que tomaron el valor predeterminado del controlador (como un
puerto) y las referencias que DBFlux no pudo leer. Completa lo que necesites en
el Connection Manager antes de conectar. Los valores literales de otros campos
no se ven afectados, salvo que el controlador los rechace sin los que se
dejaron fuera: entonces también quedan vacíos y se listan.

Una conexión cuyo controlador no está instalado no se importa.

Permite esto solo en paquetes de personas de confianza y lee la vista previa
antes de continuar.

---

## Modo formulario vs. URI directa

La mayoría de los drivers relacionales te permiten indicar los detalles de
conexión como campos individuales o como una única cadena de conexión. Un
interruptor **Use URI** en la pestaña Main alterna entre ambos.

- El modo URI está disponible para **PostgreSQL, MySQL/MariaDB, SQL Server,
  MongoDB y Redis**. SQLite, DynamoDB, CloudWatch e InfluxDB usan sus propios
  formularios basados en campos.
- Con el modo URI **activado**, el campo único de URI es la fuente de verdad y
  los campos individuales se ignoran; con él **desactivado**, se usan los
  campos.
- Una contraseña embebida en una URI se extrae y se guarda por separado (en el
  keyring al guardarla), no se conserva en el texto de la URI.
- En conexiones por túnel SSH, proxy o SSM, DBFlux usa los campos con el destino local del túnel. Con RDS IAM por SSM conserva el endpoint original de la URI o los campos para firmar el token y verificar TLS, y usa el puerto local solo para abrir el socket.

---

## Referencia rápida: problemas frecuentes

- **Un método de acceso por conexión.** Cambiar de método borra los demás.
- **Los secretos viven en el keyring del sistema operativo**, nunca en la base
  de datos de DBFlux. Si el keyring no está disponible, las casillas "Save"
  desaparecen y los secretos no se conservan.
- **Una contraseña sin guardar se pide al conectar.** Si la contraseña de una
  conexión no está guardada en el keyring ni proviene de una fuente de valor,
  DBFlux la pide antes de conectar, y cada base de datos que abre esa conexión
  la usa hasta que te desconectes. Déjala vacía para servidores que no piden
  contraseña. **Recordar hasta cerrar DBFlux** la guarda en memoria, nunca en
  el keyring, para que las siguientes conexiones no la vuelvan a pedir;
  Cancelar deja la conexión cerrada.
- **Un proxy deshabilitado o una coincidencia en No-Proxy conecta directamente
  de forma silenciosa.**
- **`No Proxy` no soporta CIDR** — lista hosts/sufijos, no rangos de IP.
- **SSM y las fuentes de valores respaldadas por auth requieren ambas un Auth
  Profile.**
- **Solo los providers de auth de AWS están integrados** (SSO, SSO Session,
  Shared Credentials). Otros providers vienen de servicios RPC externos.
- **El login SSO abre el navegador automáticamente y expira a los 5 minutos.**

## Relacionado

- [Primeros pasos](GETTING_STARTED.md) — el flujo básico de conectar/consultar/resultados.
- [Settings & Hooks](SETTINGS.md) — gestión de perfiles SSH/proxy/auth y hooks.
- [Entornos y reglas de seguridad](ENVIRONMENTS.md) — entornos, etiquetas y las reglas que controlan los cambios.
- [Datos y privacidad](PRIVACY.md#tus-datos-en-este-equipo) — dónde se almacenan las
  credenciales y los datos.
- [Diagnóstico de conexión](CONNECTION_DIAGNOSTICS.md) — un informe paso a paso de por qué falla una conexión.
- [RPC Services](RPC_SERVICES_CONFIG.md) — drivers externos y auth providers.
