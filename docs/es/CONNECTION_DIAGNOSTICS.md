# Diagnóstico de conexión

**Diagnose** explica por qué una conexión falla o está degradada. Ejecuta diez comprobaciones una tras otra, se detiene en la primera que falla y te dice qué paso se rompió, qué observó y qué puedes probar. Todas las comprobaciones son de solo lectura.

## Ruta rápida

1. Abre la conexión en el [Connection Manager](CONNECTIONS.md#abrir-el-connection-manager).
2. Pulsa **Diagnose** en el pie, junto a **Test connection**. Se abre la pestaña **Diagnostics** y los pasos se ejecutan en orden.
3. Lee el banner superior: nombra el paso que falla o indica que todas las comprobaciones compatibles pasaron.
4. Pulsa **Copy as Markdown** para pegar el informe en un ticket o en un chat.

## Diagnose o Test connection

|  | **Test connection** | **Diagnose** |
|---|---|---|
| Pregunta que responde | ¿Se abre la conexión? | ¿Dónde deja de funcionar y por qué? |
| Resultado | Éxito o un mensaje de error | Un informe de diez pasos, cada uno con un resultado, detalles y una corrección sugerida |
| También comprueba |  | Permisos, acceso a metadatos, una consulta segura y la latencia |

**Test connection** no cambia. Diagnose es una acción aparte y puedes usar cualquiera de las dos.

## Dónde abrirlo

- **Diagnose** en el pie del Connection Manager.
- La pestaña **Diagnostics** del Connection Manager.
- **Diagnose…** en el menú de la barra lateral de una conexión que falló al conectar.
- **Diagnose** en el toast que informa de un fallo de conexión.

Las dos últimas abren el Connection Manager en la pestaña Diagnostics.

## Los diez pasos

| # | Paso | Qué comprueba |
|---|---|---|
| 1 | Configuration | La configuración del perfil es válida. |
| 2 | DNS | El nombre de host se resuelve a una dirección. |
| 3 | Tunnel and proxy | El túnel SSH o el proxy, si configuraste uno, está listo. |
| 4 | Network reachability | DBFlux puede abrir una conexión a la dirección y al puerto. |
| 5 | TLS | La conexión negocia TLS, y con qué versión y cifrado. |
| 6 | Authentication | El servidor acepta el usuario y las credenciales. |
| 7 | Database selection | La base de datos elegida existe y se puede usar. |
| 8 | Basic permissions | Si el usuario puede escribir o es de solo lectura. |
| 9 | Metadata access | DBFlux puede listar los objetos de la base de datos. |
| 10 | Safe query | Una consulta trivial recibe respuesta, y cuánto tarda. |

En el panel los pasos se agrupan como **Reach the server** y **Use the database**.

## Qué significa cada resultado

| Resultado | Significado | ¿Hace fallar el informe? |
|---|---|---|
| **Passed** | La comprobación tuvo éxito. | No |
| **Warning** | La comprobación funcionó, pero algo merece atención, como una respuesta lenta o una conexión sin cifrar. | No |
| **Limited** | La comprobación funcionó con menos privilegios que un acceso completo. Se muestra aparte de los fallos graves. | No |
| **Failed** | La comprobación no tuvo éxito. El panel muestra los detalles y una corrección sugerida. | Sí |
| **Not supported** | El driver no ofrece esta comprobación. | No |
| **Skipped** | La comprobación no se ejecutó. | No |

**Limited**, **Not supported** y **Skipped** nunca hacen fallar el informe.

El banner resume la ejecución como **Passed**, **Degraded** (conectado, con cosas que revisar) o **Failed**. Los contadores bajo el banner indican cuántos pasos terminaron en cada resultado.

## Qué hace Diagnose en tu base de datos

- Las comprobaciones son de solo lectura y de bajo impacto. Diagnose no modifica datos ni ejecuta consultas costosas.
- Los [hooks de conexión](SETTINGS.md#connection-hooks) no se ejecutan. El paso Configuration solo anota cuántos hooks tiene el perfil.
- **Stop** termina una ejecución antes de tiempo y conserva los pasos ya terminados.

## Copy as Markdown

**Copy as Markdown** pone el informe en el portapapeles como Markdown. Las contraseñas, los tokens y las credenciales dentro de URIs se reemplazan por `[REDACTED]`, así que el texto es seguro de compartir.

## Compatibilidad por driver

| Driver | Detalles de TLS y privilegios |
|---|---|
| PostgreSQL | Sí |
| MySQL y MariaDB | Sí. Los privilegios nunca se informan como **Limited**, porque los grants no se analizan. |
| Cualquier otro driver | **Not supported** para los detalles de TLS y privilegios. Los demás pasos sí se ejecutan. |

## Límites conocidos

- **DNS** y **Network reachability** quedan **Skipped** en los perfiles configurados solo por URL, como ClickHouse, InfluxDB y el modo URI. DBFlux no tiene host ni puerto que probar ahí.
- Cuando falla el inicio de sesión, **TLS** queda **Skipped**, no **Passed**. El inicio de sesión y TLS ocurren en la misma llamada al driver, así que DBFlux no puede saber si TLS funcionó.
- Un paso fallido hace que todos los pasos posteriores queden **Skipped**.
- DBFlux solo observa lo que alcanza. No diagnostica tu red más allá de estas comprobaciones ni repara credenciales.

## Relacionado

- [Conectar a una base de datos](CONNECTIONS.md) — el Connection Manager, túneles SSH, proxies y perfiles de autenticación.
- [Settings & Hooks](SETTINGS.md) — hooks de conexión, que Diagnose no ejecuta.
