# Diagnóstico de conexión

**Diagnosticar** explica por qué una conexión falla o está degradada. Ejecuta diez comprobaciones una tras otra, se detiene en la primera que falla y te dice qué paso se rompió, qué observó y qué puedes probar. Todas las comprobaciones son de solo lectura.

## Ruta rápida

1. Abre la conexión en el [Connection Manager](CONNECTIONS.md#abrir-el-connection-manager).
2. Pulsa **Diagnosticar** en el pie, junto a **Probar conexión**. Se abre la pestaña **Diagnóstico** y los pasos se ejecutan en orden.
3. Lee el banner superior. Nombra el paso que falla, dice **Conectado, con N cosas que revisar** cuando la ejecución está degradada, dice **Todas las comprobaciones compatibles pasaron** o dice **Diagnóstico detenido** cuando pulsaste **Detener**.
4. Pulsa **Copiar como Markdown** para pegar el informe en un ticket o en un chat.

## Diagnosticar o Probar conexión

|  | **Probar conexión** | **Diagnosticar** |
|---|---|---|
| Pregunta que responde | ¿Se abre la conexión? | ¿Dónde deja de funcionar y por qué? |
| Resultado | Éxito o un mensaje de error | Un informe de diez pasos, cada uno con un resultado, detalles y una corrección sugerida |
| También comprueba |  | Permisos, acceso a metadatos, una consulta segura y la latencia |

**Probar conexión** no cambia. Diagnosticar es una acción aparte y puedes usar cualquiera de las dos.

## Dónde abrirlo

- **Diagnosticar** en el pie del Connection Manager.
- La pestaña **Diagnóstico** del Connection Manager.
- **Diagnosticar…** en el menú de la barra lateral de una conexión que falló al conectar.
- **Diagnosticar** en el toast que informa de un fallo de conexión.

Las dos últimas abren el Connection Manager en la pestaña Diagnóstico.

## Los diez pasos

| # | Paso | Qué comprueba |
|---|---|---|
| 1 | Configuración | La configuración del perfil es válida. |
| 2 | DNS | El nombre de host se resuelve a una dirección. |
| 3 | Túnel y proxy | El túnel SSH o el proxy, si configuraste uno, está listo. |
| 4 | Alcance de red | DBFlux puede abrir una conexión a la dirección y al puerto. |
| 5 | TLS | La conexión negocia TLS, y con qué versión y cifrado. |
| 6 | Autenticación | El servidor acepta el usuario y las credenciales. |
| 7 | Selección de base de datos | La base de datos elegida existe y se puede usar. |
| 8 | Permisos básicos | Si el usuario puede escribir o es de solo lectura. |
| 9 | Acceso a metadatos | DBFlux puede listar los objetos de la base de datos. |
| 10 | Consulta segura | Una consulta trivial recibe respuesta, y cuánto tarda. |

En el panel los pasos se agrupan como **Llegar al servidor** y **Usar la base de datos**.

## Qué significa cada resultado

| Resultado | Significado | ¿Hace fallar el informe? |
|---|---|---|
| **Correcta** | La comprobación tuvo éxito. | No |
| **Aviso** | La comprobación funcionó, pero algo merece atención, como una respuesta lenta o una conexión sin cifrar. | No |
| **Limitada** | La comprobación funcionó con menos privilegios que un acceso completo. Se muestra aparte de los fallos graves. | No |
| **Fallida** | La comprobación no tuvo éxito. El panel muestra los detalles y una corrección sugerida. | Sí |
| **No compatible** | El driver no ofrece esta comprobación. | No |
| **Omitida** | La comprobación no se ejecutó. | No |

**Limitada**, **No compatible** y **Omitida** nunca hacen fallar el informe.

El banner resume la ejecución como **Correcto** (**Todas las comprobaciones compatibles pasaron**), **Degradado** (**Conectado, con N cosas que revisar**) o **Fallido** (**<paso> falló en el paso N de 10**). Una ejecución que terminas con **Detener** muestra **Diagnóstico detenido**: los pasos terminados conservan su resultado y los que no se alcanzaron dicen **Detenido antes de este paso**. Los contadores bajo el banner indican cuántos pasos terminaron en cada resultado.

## Qué hace Diagnosticar en tu base de datos

- Las comprobaciones son de solo lectura y de bajo impacto. Diagnosticar no modifica datos ni ejecuta consultas costosas.
- Los [hooks de conexión](SETTINGS.md#connection-hooks) no se ejecutan. El paso Configuration solo anota cuántos hooks tiene el perfil.
- **Detener** termina una ejecución antes de tiempo y conserva los pasos ya terminados.

## Copiar como Markdown

**Copiar como Markdown** pone el informe en el portapapeles como Markdown. La redacción es un mejor esfuerzo. DBFlux reemplaza por `[REDACTED]`:

- la contraseña de una URI (`esquema://usuario:contraseña@host`);
- el valor de un par `clave=valor` o `clave: valor` cuya clave contiene `password`, `passwd`, `pwd`, `secret`, `token`, `api_key`, `access_key`, `private_key` o `credential`, con o sin espacios alrededor del separador y con o sin comillas, incluidos los pares anidados en un valor entre comillas que se conserva. Un par unido al anterior por una coma forma parte del valor de ese par y no se examina: en `dsn='host=db,password=x'`, `password=x` se conserva. La clave también puede ir entre comillas, como en `{"authToken":"x"}` o `'token'='x'`. Una clave solo se reconoce si está formada por letras, dígitos, `_`, `-` y `.`: en `"password (primary)"=hunter2` la clave contiene un espacio y paréntesis, así que el valor se conserva;
- el valor de una cabecera `Authorization` o `Proxy-Authorization` que empieza por `Bearer`, `Basic`, `Digest`, `Negotiate` o `NTLM`, hasta el final de la línea;
- el token que sigue a un `Bearer` suelto, cuando contiene un dígito o uno de `- . _ ~ + / =`, o tiene al menos 20 caracteres. La comprobación solo se aplica a la primera secuencia de letras, dígitos y `- . _ ~ + / =`: en `bearer ab!cd1234` solo se evalúa `ab`, así que el valor se conserva. Solo se reemplaza esa primera secuencia, así que el resto puede quedar visible: `bearer abc123!secret` queda como `bearer [REDACTED]!secret`. Las palabras cortas formadas solo por letras, como "bearer of bad news", se conservan.

Un valor sin comillas termina en un espacio en blanco, en `;` o en un `&` seguido de un nuevo par `clave=`. DBFlux no puede saber dónde termina un valor sin comillas que contiene espacios: en `password=correct horse` solo se sustituye `correct` y `horse` permanece. Un `&` dentro de un valor, como en `password=alpha&omega`, forma parte de él.

Todo lo demás se copia tal cual, por ejemplo un secreto que aparece sin una de esas claves o dentro de una frase. Lee el informe y quita lo que no quieras compartir antes de pegarlo.

## Compatibilidad por driver

| Driver | Detalles de TLS y privilegios |
|---|---|
| PostgreSQL | Sí |
| MySQL y MariaDB | Sí. Los privilegios nunca se informan como **Limitada**, porque los grants no se analizan. |
| Cualquier otro driver | **No compatible** para los detalles de TLS y privilegios. Los demás pasos sí se ejecutan. |

## Límites conocidos

- **DNS** y **Network reachability** quedan **Omitida** en los perfiles configurados solo por URL, como ClickHouse, InfluxDB y el modo URI. DBFlux no tiene host ni puerto que probar ahí.
- Cuando falla el inicio de sesión, **TLS** queda **Omitida**, no **Correcta**. El inicio de sesión y TLS ocurren en la misma llamada al driver, así que DBFlux no puede saber si TLS funcionó.
- Un paso fallido hace que todos los pasos posteriores queden **Omitida**.
- DBFlux solo observa lo que alcanza. No diagnostica tu red más allá de estas comprobaciones ni repara credenciales.

## Relacionado

- [Conectar a una base de datos](CONNECTIONS.md) — el Connection Manager, túneles SSH, proxies y perfiles de autenticación.
- [Settings & Hooks](SETTINGS.md) — hooks de conexión, que Diagnosticar no ejecuta.
