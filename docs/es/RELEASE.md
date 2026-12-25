# Proceso de Release

DBFlux usa **desarrollo trunk-based con release branches de corta duración**. Un
branch de larga duración (`main`) es el objetivo de integración; un branch
`release/vX.Y` se crea por cada minor durante la estabilización y se descarta
después de su EOL.

Este documento es la referencia orientada a humanos. El skill automatizado
`dbflux-release` (`skills/dbflux-release/SKILL.md`) sigue estas mismas reglas.

> Tras publicar los artefactos, **Sync release channels** abre PR para Nix y la web y actualiza AUR solo para versiones estables. Integra los PR normalmente; no apliques manualmente los cambios de la web de los ejemplos de corte y promoción. Las recetas manuales sirven para recuperación. Para reintentar sin recompilar, ejecuta `sync-release-channels.yml` desde `main` con `tag` y `channel` (`metadata`, `aur` o `all`). Configura `CHANNEL_PR_TOKEN` (escritura de contenido, PR y workflows; el workflow nightly también lo usa para hacer push del tag `nightly`), `AUR_SSH_PRIVATE_KEY` (mantenedor dedicado) y la variable `AUR_KNOWN_HOSTS` (clave del servidor verificada por separado). Homebrew conserva su propio job.

## Canales

| Canal (branch de origen)    | Patrón de tag       | GitHub release                       |
| --------------------------- | ------------------- | ------------------------------------ |
| **nightly** (`main` HEAD)   | `nightly` (rolling) | prerelease, construido por cron diario |
| **rc** (`release/vX.Y`)     | `vX.Y.Z-rc.N`       | prerelease, construido con push del tag |
| **stable** (`release/vX.Y`) | `vX.Y.Z`            | published, construido con push del tag |

El canal `-dev.N` está **retirado**. Nightly lo reemplaza. Los tags `-dev.N`
antiguos permanecen en GitHub pero no se crean nuevos.

## Modelo de Changelog

Dos artefactos, cada uno con una única fuente de autoría:

- **El `CHANGELOG.md` de este repositorio es el changelog de referencia, escrito
  a mano.** Lleva la prosa curada y orientada al usuario de cada release.
- **El cuerpo del release de GitHub se genera** en CI con
  [git-cliff](https://git-cliff.org) a partir de commits convencionales, para
  todos los canales. `cliff.toml` en la raíz del repositorio lo configura, y
  nunca se edita a mano.

Un mismo commit alimenta ambos: su type convencional decide qué sección usan
las release notes generadas, y el bullet escrito bajo `## [Unreleased]` decide
lo que dice el changelog del repositorio. No son copias uno del otro. El cuerpo
del release es lacónico (subject, número de PR, sección); el changelog del
repositorio es prosa.

### Changelog del repositorio (`CHANGELOG.md`)

- Cada cambio visible para el usuario (`feat`, `fix`, `perf`) agrega su bullet
  bajo `## [Unreleased]`, en el mismo commit del cambio, bajo `### Added`,
  `### Fixed` o `### Changed`. El checklist de la plantilla de PR lo pide.
- `[Unreleased]` acumula el trabajo que se publica como el próximo **minor**.
  Los tags rc y nightly son transparentes: no lo cierran.
- En la promoción a stable el heading se renombra **una sola vez**, a
  `## [X.Y.0] - <date>`, en el release branch, en el mismo commit que el bump
  de versión (ver Promoción a Stable abajo). `main` abre un `[Unreleased]`
  fresco cuando la sección publicada se lleva de vuelta a él.
- **Los patches son la excepción:** una sección `## [X.Y.Z]` para un patch
  release se genera en el release branch con `git-cliff --prepend`. Las
  secciones de patches no se curan.
- Nunca ejecutes `git-cliff -o CHANGELOG.md`. Una regeneración completa colapsa
  todas las secciones históricas en un único rango desde el último tag stable.
  Anteponer, o editar a mano, es la única escritura segura.

> **Transición a v0.7.0:** las secciones de patches las genera git-cliff desde
> v0.7.x. Las secciones `## [0.6.0]` y `## [0.6.0-dev.N]` son baselines escritas
> a mano, comiteadas en `CHANGELOG.md`. Nunca deben regenerarse — hacerlo las
> duplicaría o colapsaría.

### Cuerpo del release (GitHub)

- Compuesto por `.github/workflows/release.yml` a partir de la salida de
  git-cliff. Un commit `feat`, `fix` o `perf` aparece; un commit `chore`, `ci`,
  `docs`, `test`, `refactor` o `style` se descarta. Los cambios relevantes de
  seguridad usan `fix(security):` o un footer `Security:`. Los breaking changes
  (`feat!:`, `fix!:`, o un footer `BREAKING CHANGE:`) siempre aparecen.
- El cuerpo stable cubre cada commit visible para el usuario desde el último
  tag **stable**. Los tags rc y nightly son transparentes (`skip_tags` en
  `cliff.toml`).
- Editar el cuerpo publicado en la UI de GitHub está permitido, para una
  introducción editorial o una corrección. No toca `CHANGELOG.md`.
- Un tag stable cuya versión no tiene una sección `## [X.Y.Z]` en
  `CHANGELOG.md` hace fallar el job de release en lugar de publicar.

## Branches

| Branch         | Duración   | Acepta                                         | Tags producidos                       |
| -------------- | ---------- | ---------------------------------------------- | ------------------------------------- |
| `main`         | permanente | cada commit nuevo (features, fixes, refactors) | (ninguno — nightly rolling)           |
| `release/vX.Y` | hasta EOL  | solo fixes cherry-picked (sin features nuevas) | `vX.Y.Z-rc.N`, `vX.Y.Z`, `vX.Y.(Z+1)` |

### Reglas inviolables

- Un commit **nunca** se autoriza directamente en un release branch. Siempre
  aterriza primero en `main`, y luego se hace `git cherry-pick -x <sha>` hacia
  el release branch. Los únicos commits que se escriben ahí son los propios
  bumps de version-artifact del release, que llevan el renombre del heading de
  `CHANGELOG.md`, y las secciones de patches generadas.
- Un release branch **nunca** se hace merge de vuelta a `main`.
- **Sin features nuevas** en un release branch una vez creado. Solo bugfixes y
  los propios bumps de version-artifact del release.
- `main` siempre está abierto para desarrollo. Cada cambio visible para el
  usuario agrega su bullet `[Unreleased]` en el mismo commit que hace el cambio.

## Tags

Los tags deben ser anotados:

```bash
git tag -a vX.Y.Z[-suffix.N] -m "vX.Y.Z[-suffix.N]"
git push origin vX.Y.Z[-suffix.N]
```

El workflow de release (`.github/workflows/release.yml`) clasifica los tags
automáticamente:

| Patrón de tag (branch de origen permitido) | Tipo de GitHub release |
| ------------------------------------------ | ---------------------- |
| `vX.Y.Z-rc.N` desde `release/vX.Y`          | prerelease             |
| `vX.Y.Z` desde `release/vX.Y`               | stable (published)     |
| cualquier otro (red de seguridad)           | draft                  |

## Reglas de Versionado

La versión del workspace (`Cargo.toml` `[workspace.package].version`) es la
fuente de verdad. Todos los demás manifiestos deben mantenerse sincronizados.

**En `main`:**

La versión del manifiesto es `X.(Y+1).0-dev.0`, donde `X.Y` es el minor que se
está estabilizando actualmente en `release/vX.Y`. Este marcador se fija cuando
se crea `release/vX.Y` y permanece en `main` durante toda la ventana de
estabilización y más allá, hasta el siguiente corte. Es solo un marcador de
desarrollo — nunca se publican releases `-dev.N`. El workflow de nightly deriva
`X.(Y+1).0-nightly+<sha>` a partir de él, quitando el sufijo de pre-release y
agregando `-nightly+<short-sha>`.

**En `release/vX.Y`:**

- Próximo RC: si el último tag es `vX.Y.Z-rc.N` → `-rc.(N+1)`. Si no hay ninguno
  → `-rc.0`.
- Promover a stable: quitar el sufijo RC → `vX.Y.0`.
- Patch: incrementar `Z` → `vX.Y.(Z+1)`. Nunca subir el minor en un release
  branch.

## Ejemplo de Ciclo: `0.7.0`

1. Las features aterrizan en `main`, cada una agregando su bullet
   `## [Unreleased]` a `CHANGELOG.md` en el mismo commit.
2. Cuando está listo para estabilizar, se crea `release/v0.7` desde `main` HEAD.
   - En `release/v0.7`: subir cada artefacto versionado a `0.7.0-rc.0`. Commit y
     push.
   - En `main`: subir cada artefacto versionado a `0.8.0-dev.0`. Commit y push.
     `main` ahora apunta al siguiente minor.
   - En `main`: agregar `v0.7` a `web/versions.json`, sin marcarlo como
     current. El sitio sigue sirviendo `v0.6` en `/docs/`.
   - Tag `v0.7.0-rc.0` en el release branch. git-cliff renderiza el rango
     unreleased como el cuerpo del RC automáticamente.
3. Se encuentra un bug durante el RC:
   - Commitear el fix en `main`.
   - `git cherry-pick -x <sha>` hacia `release/v0.7`.
   - Subir a `v0.7.0-rc.1` y taggear.
4. Cuando está limpio, subir el release branch de `v0.7.0-rc.N` a `v0.7.0` y
   renombrar el heading superior de `CHANGELOG.md` a `## [0.7.0] - <date>` en
   ese mismo commit. Tag `v0.7.0`. git-cliff renderiza el rango completo desde
   `v0.6.0` como el cuerpo del release stable.
5. `main` ya está en `0.8.0-dev.0` — no se necesita más bump después de stable.
   Un commit cierra la sección `[Unreleased]` publicada y abre una nueva encima,
   y otro mueve `"current": true` en `web/versions.json` de `v0.6` a `v0.7`.
6. Los patches (`v0.7.1`, `v0.7.2`, …) vienen del mismo release branch vía
   cherry-picks desde `main`, y cada uno antepone a `CHANGELOG.md` una sección
   `## [0.7.N]` generada.

## Identidad y Firma de Artefactos

Distintas capas llevan la señal de "quién construyó esto":

| Capa | Qué cubre | Secret | Si falta |
|------|-----------|--------|----------|
| Firma GPG separada (`.asc`) y `.sha256` | El archivo descargado | `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE` | El build falla. Toda release va firmada. |
| Firma GPG separada (`SHA256SUMS.asc`) sobre `SHA256SUMS` | Los binarios del servidor headless `dbflux-server` y `dbflux-agent` | `RELEASE_SIGNING_KEY`, `RELEASE_SIGNING_KEY_PASSPHRASE` (una subclave de firma dedicada, no la clave anterior) y la variable `RELEASE_SIGNING_FINGERPRINT` | Un release por tag falla. El nightly publica sin los assets del servidor y avisa. Véase «Firma del servidor headless» más abajo. |
| Attestation de procedencia del build | La ejecución del workflow y el commit que produjo el artefacto | ninguno (OIDC sin clave) | Siempre activa. |
| Firma de código macOS en el `.app` | La identidad de la aplicación que miran el llavero y Gatekeeper | `MACOS_CERTIFICATE_P12`, `MACOS_CERTIFICATE_PASSWORD` | El bundle se firma ad-hoc con un warning. |
| Authenticode de Windows (estables y RC) | `dbflux.exe` dentro del ZIP portable y del instalador, más el ejecutable de instalación | `SIGNPATH_API_TOKEN` | Los builds estables y RC de Windows fallan; nightly no solicita firma Authenticode. |

### Firma GPG

La clave GPG de release la usa un solo job: `sign`, en `build.yml`. Los tres
jobs de build compilan y empaquetan, nunca reciben `GPG_PRIVATE_KEY` ni
`GPG_PASSPHRASE`, y suben artefactos `unsigned-<platform>`. `sign` descarga esos
archivos, rechaza que falte o sobre alguno, los firma y los sube como
`<platform>`, los artefactos que publican `release.yml` y `nightly.yml`. No
compila nada; en Linux solo instala `rpm` y `debsigs` de la distribución.

Los paquetes `.deb` y `.rpm` llevan además una firma embebida, que los
reescribe, así que el job calcula sus archivos `.sha256` y las copias con nombre
estable después de firmar. Antes de subir nada, verifica cada `.asc` y cada firma
embebida solo con la clave pública y, en el repositorio canónico, exige que el
firmante sea la clave fijada en `scripts/install.sh`. Por eso, reemplazar la
clave de release implica actualizar también esa huella.

### Firma de código en Windows

Los builds estables y RC de Windows usan [SignPath](https://docs.signpath.io/trusted-build-systems/github)
con la organización `963ebe33-9db3-4a84-9eea-f726ca65dd9c`, el proyecto `dbflux`
y la política `release-signing`. Guarda un token con permiso de envío como secret
de Actions del repositorio, con el nombre `SIGNPATH_API_TOKEN`. La configuración
de artefactos predeterminada debe aceptar un único archivo PE
(`<pe-file><authenticode-sign /></pe-file>`); configura en el portal de SignPath
las restricciones de producto y versión exigidas por SignPath Foundation.

Hasta que SignPath Foundation importe el certificado de producción en
`release-signing`, el `SIGNPATH_SIGNING_POLICY` del job vale `test-signing`, que
firma con el certificado de prueba autofirmado del proyecto. Windows no confía en
ese certificado, así que esos builds siguen mostrando el aviso de editor
desconocido; el paso de verificación acepta el resultado no confiable solo para
esa política y ese certificado. Cambia la variable a `release-signing` cuando el
certificado de producción sea válido.

El workflow envía dos solicitudes: primero `dbflux.exe` y después el ejecutable
de instalación construido con esa aplicación firmada. Cada solicitud espera hasta
una hora por aprobación manual en SignPath. Un token ausente, una solicitud
rechazada, un timeout, una firma inválida o un timestamp ausente hacen fallar el
build; no se publica una alternativa estable ni RC sin firma. Las firmas GPG y los
checksums SHA256 cubren los paquetes finales firmados. La publicación selecciona
solo los artefactos de plataforma y excluye los uploads intermedios sin firma.

Nightly mantiene sus firmas GPG y checksums existentes sin Authenticode, porque
se construye sin supervisión y no hay nadie disponible para aprobarlo.
Este flujo no firma con Authenticode el desinstalador de Inno Setup. Una firma
válida identifica al publicador, pero no garantiza que SmartScreen suprima todos
los avisos de reputación. La firma de releases requiere el repositorio canónico y
runners alojados por GitHub; no está disponible con `act`.

### Firma de código en macOS

macOS ata un permiso del llavero a la firma de la aplicación que lo pidió.
Una firma ad-hoc cambia con cada build, así que sin una identidad estable cada
actualización obliga al usuario a introducir de nuevo su contraseña de login
antes de que DBFlux pueda leer las contraseñas de base de datos guardadas.
Firmar cada release con un mismo certificado hace que ese aviso aparezca una
sola vez.

Un certificado autofirmado basta para el llavero. **No** satisface a
Gatekeeper: la app sigue siendo "no identificada" en el primer arranque hasta
que el proyecto tenga un certificado Developer ID de pago y notarización, que
los mismos dos secrets llevarían.

Crea el certificado una vez, en cualquier máquina con OpenSSL:

```bash
scripts/macos-signing-cert.sh ~/secure/dbflux-signing
```

El script imprime los dos secrets del repositorio a configurar. Guarda el
`.p12` y su contraseña en un lugar duradero: emitir un certificado nuevo más
adelante hace que todos los usuarios vuelvan a autorizar el llavero una vez.
El certificado es válido diez años.

El bundle se firma en `build.yml` antes de crear el DMG. El job importa el
certificado en un llavero temporal, lo marca como de confianza para firma de
código en el runner, firma, verifica con `codesign --verify --deep --strict`
y borra el llavero.

### Identidad del ejecutable de Windows

`crates/dbflux/build.rs` embebe el icono del channel y un bloque
`VERSIONINFO` en `dbflux.exe` en tiempo de build, así que el Explorador, la
barra de tareas y el diálogo Abrir con muestran el icono de DBFlux y
Propiedades muestra el nombre del producto y la versión. Los iconos están
commiteados bajo `packaging/icons/` (`dbflux.ico`, `dbflux-nightly.ico`), y
los mismos archivos alimentan el zip portable y los accesos directos del
instalador. Regenéralos desde `resources/branding/<channel>/` cuando cambie
el arte:

```bash
scripts/branding/generate-icons.sh
```

El script renderiza 48 px o más desde `mark.svg` (el icono completo) y 32 px
o menos desde `mark-small.svg` (el glifo). También reconstruye los archivos
`.icns` de macOS que están al lado (`dbflux.icns`, `dbflux-nightly.icns`,
añadiendo los tamaños 512 y 1024), que llegan al bundle como `AppIcon.icns`,
los PNG de hicolor bajo `packaging/icons/<size>/apps/`, los PNG de la app y el
`wordmark.svg` del lockup en cada directorio de channel, y las copias del sitio
en `web/public/brand/`. Se vuelve a ejecutar dentro de una shell de Nix cuando
faltan `rsvg-convert`, `icotool`, `png2icns` o Python con `fonttools` y
`uharfbuzz`.

### Información de actualización externa del AppImage

Los AppImage stable y nightly embeben información de actualización externa y
se publican con un sidecar `.zsync` generado, junto a la imagen final firmada.
Stable resuelve a través del release `latest` de GitHub y nightly a través del
tag rodante `nightly`; cada canal solo anuncia su propio tag, así que una
actualización nunca mueve una instalación entre canales. Los releases RC no
embeben información de actualización y siguen siendo manuales. El sidecar y la
cadena embebida se generan con appimagetool (`-u`) durante el build y se
verifican de forma fail-closed en `build.yml`; la actualización la realiza una
herramienta externa como AppImageUpdate — DBFlux mismo no se autoactualiza.

### Nombres de descarga estables

Los paquetes `.deb` y `.rpm` llevan la versión en el nombre del archivo
(`dbflux_0.8.5_linux_amd64.deb`, `dbflux-0.8.5-1.x86_64.rpm`), así que un
enlace `releases/latest/download/` no puede apuntar a ellos. `build.yml`
publica además copias idénticas byte a byte llamadas `dbflux-linux-<arch>.deb`
y `dbflux-linux-<arch>.rpm`, cada una con su propio `.asc` y `.sha256`, y son
los nombres a los que enlaza [Instalación](INSTALL.md).

Antes de publicar, `release.yml` y `nightly.yml` ejecutan
`scripts/check_release_links.py` sobre los artefactos descargados. Un enlace
`releases/latest/download/` en la documentación, sus traducciones o la sección
de instalación del sitio que nombre un archivo que el release no incluye hace
fallar el job en lugar de publicar un 404.

### Firma del servidor headless

`.github/workflows/build-server.yml`, invocado por `release.yml` y `nightly.yml`,
compila `dbflux-server` y `dbflux-agent` para Linux x86_64 y aarch64 (el
contenedor Ubuntu 22.04 en un runner nativo de cada arquitectura, `--locked`,
perfil release, la versión del workspace estampada como en el build de
escritorio, con el piso de glibc 2.35 comprobado) y publica, junto al resto de
los assets del release:

| Asset | Contenido |
|-------|-----------|
| `dbflux-server-linux-x86_64`, `dbflux-server-linux-aarch64` | el daemon |
| `dbflux-agent-linux-x86_64`, `dbflux-agent-linux-aarch64` | el reenviador del agente |
| `SHA256SUMS` | `sha256sum` de los cuatro binarios |
| `SHA256SUMS.asc` | la firma GPG separada y armadura ASCII de `SHA256SUMS` |

Los nombres no llevan versión, igual que los assets rodantes del nightly. El
workflow importa la subclave de firma desde el secreto de repositorio
`RELEASE_SIGNING_KEY` a un `GNUPGHOME` efímero, firma con
`--local-user <RELEASE_SIGNING_FINGERPRINT>!` (exactamente esa subclave), borra
ese directorio al terminar el paso y luego verifica el resultado con
`scripts/setup-headless-server.sh --verify-only` contra la clave pública
versionada en `packaging/keys/dbflux-release-signing.asc`, de modo que nunca se
publica una firma que nadie pueda verificar. Los usuarios la comprueban de la
misma manera ([Servidor headless](HEADLESS_SERVER.md#install)).

Una configuración ausente nunca es un éxito silencioso. En el repositorio
canónico un release por tag (o un dispatch manual de `release.yml`) **falla**
cuando `RELEASE_SIGNING_KEY` no está definido, cuando `RELEASE_SIGNING_FINGERPRINT`
no es una huella, cuando la clave importada no contiene esa subclave o cuando el
archivo de clave pública no está versionado. El nightly, en cambio, compila,
emite una advertencia y no publica los assets del servidor, para que una clave
ausente no detenga el nightly de escritorio. Un fork no tiene ese secreto y solo
recibe la advertencia.

| Subclave de firma actual | |
|---|---|
| Huella | `4349 5179 6B50 9651 132B  4AE4 B788 C43A 4EE5 2371` |
| Clave principal | `9128 684B D722 C1DF 5135  8B86 3B61 55AC B5D0 7E49` |
| Clave pública | `packaging/keys/dbflux-release-signing.asc` |
| Servidores de claves | `keyserver.ubuntu.com`, `keys.openpgp.org` (por huella) |

#### Crear la subclave de firma y cargar la configuración de CI (mantenedor)

Hazlo en tu propia máquina, nunca en CI ni en un host compartido. Nada en el
repositorio, en los workflows ni en un agente genera, lee o guarda la clave
privada.

1. Añade una subclave de firma dedicada a tu clave de release. Dale una
   caducidad que vayas a renovar (un año es un buen comienzo):

   ```bash
   gpg --quick-add-key <PRIMARY_FINGERPRINT> ed25519 sign 1y
   gpg --list-keys --with-subkey-fingerprints <PRIMARY_FINGERPRINT>   # anota la huella de la nueva subclave
   ```

2. Exporta solo esa subclave (el `!` selecciona exactamente esa; la clave
   primaria no se exporta) y dale a la copia exportada una contraseña propia:

   ```bash
   scratch="$(mktemp -d)"
   gpg --export-secret-subkeys --armor "<SUBKEY_FINGERPRINT>!" > "$scratch/subkey.asc"
   GNUPGHOME="$scratch/home" gpg --import "$scratch/subkey.asc"
   GNUPGHOME="$scratch/home" gpg --pinentry-mode loopback --change-passphrase "<SUBKEY_FINGERPRINT>"
   GNUPGHOME="$scratch/home" gpg --export-secret-subkeys --armor "<SUBKEY_FINGERPRINT>!" > "$scratch/ci-subkey.asc"
   ```

3. Carga los dos secretos de repositorio y la variable de repositorio (página de
   ajustes, o `gh`; sigue las convenciones de `gh` del repositorio para la
   cuenta) y luego elimina el directorio temporal:

   - secreto `RELEASE_SIGNING_KEY`: el contenido de `ci-subkey.asc`;
   - secreto `RELEASE_SIGNING_KEY_PASSPHRASE`: la contraseña del paso 2;
   - variable `RELEASE_SIGNING_FINGERPRINT`: la huella de la subclave.

4. Exporta la clave pública con solo esa subclave, súbela al repositorio y
   escribe la huella en la tabla de arriba, en el mismo pull request:

   ```bash
   gpg --armor --export "<SUBKEY_FINGERPRINT>!" > packaging/keys/dbflux-release-signing.asc
   gpg --show-keys --fingerprint packaging/keys/dbflux-release-signing.asc
   ```

   Publica además la huella en un lugar que una descarga no pueda alterar (las
   notas del release y el sitio web), para que los usuarios puedan compararla con
   el archivo versionado.

Hasta que se complete el paso 4, un release por tag falla por diseño y el script
de instalación rechaza un release firmado con un mensaje que indica dónde va la
clave.

#### Rotación y revocación

- **Rotación rutinaria (caducidad, una subclave nueva).** Crea la subclave nueva
  (pasos 1-3), versiona un archivo de clave pública que contenga **ambas**
  subclaves y luego actualiza `RELEASE_SIGNING_FINGERPRINT` a la nueva. Los
  releases firmados con la subclave anterior siguen siendo verificables desde el
  archivo versionado. Quita la subclave anterior del archivo solo cuando ningún
  release que sigas soportando haya sido firmado con ella.
- **Compromiso.** Revoca la subclave (`gpg --edit-key <PRIMARY_FINGERPRINT>`,
  luego `key N` y `revkey`), vuelve a exportar la clave pública para que lleve la
  revocación, súbela, elimina el secreto del repositorio y crea una subclave
  nueva. Una subclave revocada hace que `gpgv` rechace sus firmas, incluidas las
  de releases anteriores, así que vuelve a firmar el `SHA256SUMS` de cualquier
  release que deba seguir siendo instalable con la subclave nueva e indícalo en
  el aviso. Un servidor ya instalado conserva el archivo de digests que la unit
  comprueba en cada arranque; compáralo con el nuevo `SHA256SUMS` firmado.
- Quien haya fijado la huella anterior con `--signing-key-fingerprint` debe fijar
  la nueva.

## Procedimiento de Corte: `main` → `release/vX.Y`

1. Verifica que estás en `main`, árbol limpio, actualizado con `origin/main`.
2. Verifica que `.github/workflows/release.yml` en `main` contiene el job
   `Classify release`. Si falta, arréglalo en `main` primero — de lo contrario
   los tags stable se publicarán como drafts.
3. Crea el branch (usa un worktree dedicado si usas el layout de bare-repo para
   que `main` siga checked out):

   ```bash
   git worktree add ../release-vX.Y -b release/vX.Y main
   # o en un repo de checkout único:
   git checkout -b release/vX.Y
   ```

4. En `release/vX.Y`:
   - Sube cada artefacto versionado a `X.Y.0-rc.0` (ver [Archivos a
     Actualizar](#files-to-bump)).
   - No toques `CHANGELOG.md`. El branch lleva el bloque `[Unreleased]` que
     heredó de `main`, y los fixes cherry-picked dentro de él traen sus propios
     bullets. El heading se renombra en la promoción a stable, no aquí: un RC no
     es un release de referencia.
   - Commit: `chore(release): cut release/vX.Y at vX.Y.0-rc.0`.
   - Push: `git push -u origin release/vX.Y`.

5. De vuelta en `main`:
   - Sube cada artefacto versionado a `X.(Y+1).0-dev.0` (main ahora apunta al
     siguiente minor).
   - Commit: `chore(version): move main to X.(Y+1).0-dev.0 marker`.
   - Push.

6. Tag `vX.Y.0-rc.0` en el release branch y push del tag: `git push origin vX.Y.0-rc.0`.

7. Cuando ese tag se publique, el PR de metadatos registra el minor en la web. Revísalo e intégralo; un RC no pasa a ser la versión actual.

El cuerpo del release RC se genera automáticamente a partir de commits
convencionales, así que un RC no necesita ningún paso de CHANGELOG.

## Promoción a Stable: `release/vX.Y` → `vX.Y.0`

Ejecuta esto en `release/vX.Y` cuando el RC está limpio:

1. Sube cada artefacto versionado de `X.Y.0-rc.N` a `X.Y.0`.
2. Cierra la sección de changelog: renombra el heading `## [Unreleased]`
   superior de `CHANGELOG.md` a `## [X.Y.0] - <date>`, con la fecha de hoy. Los
   bullets acumulados en `main` y traídos por los cherry-picks ya son el
   contenido de este release; nada se genera en el archivo aquí.

   ```text
   ## [Unreleased]     ->     ## [X.Y.0] - 2026-07-31
   ```

   > **Advertencia:** no antepongas una sección generada, y NO uses
   > `git-cliff -o CHANGELOG.md`. El changelog del repositorio es curado; el
   > cuerpo del release se genera por separado.

3. Commit: `chore(release): promote release/vX.Y to vX.Y.0`.
4. Tag `vX.Y.0` en el release branch y push del branch + tag.
5. CI genera el cuerpo del release stable a partir de todos los commits
   visibles para el usuario desde el último tag stable.
6. Revisa el PR de metadatos que marca este minor como estable en la web.

El workflow de release se niega a publicar un tag stable cuya versión no tiene
una sección `## [X.Y.Z]` en `CHANGELOG.md`, así que el paso 2 no puede saltarse
en silencio.

## Próximo Ciclo de Desarrollo

`main` se sube a `X.(Y+1).0-dev.0` **cuando se crea `release/vX.Y`** (ver
Procedimiento de Corte, paso 5). No se requiere más bump a `main` después del
tag stable. Los builds de nightly continúan desde `main` HEAD automáticamente,
produciendo `X.(Y+1).0-nightly+<sha>` durante toda la ventana de estabilización.

Una vez hecho push del tag stable, `main` recibe un commit que cierra la sección
publicada de la misma manera (renombrar `## [Unreleased]` a
`## [X.Y.0] - <date>`) y abre un `[Unreleased]` fresco encima, para que el
changelog del repositorio conserve el historial publicado. `7a13aceb` es un
ejemplo de ese commit. El trabajo que aterrizó en `main` después del corte y no
se publicó pertenece al nuevo `[Unreleased]`, no a la sección publicada; esa
separación es el único ajuste a mano del modelo.

## Sitio Web

El sitio publica un conjunto de documentación por minor, listado en
`web/versions.json` (los campos están descritos en `web/src/data/versions.ts`).
No se actualiza en cada release: cambia en tres momentos de la vida de un
minor, siempre con un commit en `main`, porque el sitio se despliega desde
`main` (`.github/workflows/web.yml`).

| Evento | Cambio en `web/versions.json` | Commit |
|--------|-------------------------------|--------|
| Primer RC (`vX.Y.0-rc.0` publicado) | agregar `{ "id": "vX.Y", "ref": "release/vX.Y" }` justo después de `nightly` | PR de metadatos `chore: sync release metadata for vX.Y.0-rc.0`, abierto por **Sync release channels** |
| Stable (`vX.Y.0` publicado) | mover `"current": true` a `vX.Y` | PR de metadatos `chore: sync release metadata for vX.Y.0`, abierto por **Sync release channels** |
| EOL (antes de borrar `release/vX.Y`) | apuntar el `ref` de `vX.Y` a su último tag, p. ej. `vX.Y.Z` | `chore(web): pin vX.Y site docs to vX.Y.Z` |

- **El ref tiene que existir primero en origin.** `web/scripts/fetch-docs.ts`
  lee cada entrada desde su ref de git, y lo trae de `origin` cuando el clon no
  lo tiene. Un ref que no puede leer se salta solo con un warning, pero después
  el build falla al renderizar las páginas de esa versión
  (`No materialised documentation for version "vX.Y"`). Una entrada que
  aterriza antes de que se pushee su branch, o que sigue nombrando un branch
  borrado, rompe cada despliegue del sitio desde `main`.
- **La versión de producto no se escribe en ningún lado.** El sitio la lee del
  `Cargo.toml` de cada ref, así que sigue los bumps del release branch
  (`X.Y.0-rc.N`, después `X.Y.0`, después los patches) sin cambios en el sitio.
- **El texto del sitio para un minor nuevo espera al release stable.** Texto de
  la landing o de las páginas de comparación que describa features de `vX.Y` no
  debe llegar a `main` antes del commit que hace current a `vX.Y`; hasta
  entonces el sitio describe `vX.(Y-1)`.

## Archivos a Actualizar

Por cada release, actualiza todos los siguientes a exactamente la misma versión:

- `Cargo.toml` — `[workspace.package].version`. Los crates del workspace heredan
  vía `version.workspace = true`.
- `flake.nix`
- `resources/windows/installer.iss`
- Revisión manual (no hereda): `examples/custom_driver/Cargo.toml`.

Después de que se publican los artefactos del GitHub Release para el tag,
actualiza también:

- `nix/release-info.nix` — `version` + ambos `url`s y `hash`es del tarball
  prebuilt (ver [Nix](#nix-this-repos-flake) abajo). Este es un puntero de canal
  por branch. Requiere los artefactos publicados, así que aterriza como un
  commit de seguimiento una vez que el workflow de release termina.

`web/versions.json` no forma parte del bump de cada release; cambia en el
corte, la promoción a stable y el EOL de un minor (ver [Sitio Web](#sitio-web)).

El `PKGBUILD` de AUR vive en un **repositorio AUR externo**, no en este repo.
Solo se sube para tags stable.

El cask de Homebrew vive en el tap externo `0xErwin1/homebrew-dbflux`. El job
`homebrew-tap` lo actualiza automáticamente para los tags stable publicados;
comprueba que el job haya terminado bien (ver [Tap de Homebrew](#tap-de-homebrew)).

## Cómo Funciona Nightly

`.github/workflows/nightly.yml` corre diariamente a las 03:17 UTC:

1. Lee la versión del workspace desde `Cargo.toml`, quita cualquier sufijo de
   pre-release existente, y agrega `-nightly+<short-sha>` (p. ej.
   `0.8.0-nightly+abc1234` cuando `main` lleva `0.8.0-dev.0`). No se requiere
   commit de `Cargo.toml`. Como `main` rastrea el **siguiente** minor desde el
   momento en que se crea `release/vX.Y`, la versión nightly siempre está
   claramente por delante de la línea en estabilización.
2. Llama a `build.yml` con `channel: nightly`.
3. Calcula el hash SRI SHA256 de cada tarball de Linux y regenera
   `nix/nightly-info.nix` con los hashes reales y las URLs de release rolling.
4. Commitea el `nix/nightly-info.nix` actualizado encima del `main` HEAD actual.
   Este commit **no se hace push a `main`** — se convierte en el único destino
   del tag `nightly`.
5. Fuerza el movimiento del tag `nightly` al commit de pin y hace push del tag con `CHANNEL_PR_TOKEN`, porque `GITHUB_TOKEN` no puede hacer push de una ref cuyos archivos de workflow difieren del HEAD de `main`, como ocurre cuando se integra un cambio de workflow durante la compilación.
   Hacer push del tag es suficiente para que el commit sea alcanzable en el
   remoto; no se requiere push de branch.
6. Publica o actualiza el GitHub prerelease rolling `nightly` con los nuevos
   artefactos y un cuerpo generado por git-cliff cubriendo los commits desde el
   último tag stable. El tag del release apunta al commit de pin, así que
   `nix/nightly-info.nix` en la ref `nightly` siempre coincide con los
   artefactos publicados.

El tag nightly se fuerza (force-push) y el release se reemplaza en cada corrida.
Solo el repositorio canónico (`0xErwin1/dbflux`) ejecuta el schedule.

**Se salta cuando `main` no ha avanzado.** Una corrida programada primero
compara el `main` HEAD actual contra el commit desde el que se construyó el
último nightly (`git rev-parse nightly^`, el primer padre del commit de pin). Si
coinciden, la corrida se salta por completo: sin rebuild, sin mover el tag, sin
churn de release. Esto evita republicar un build idéntico bajo un hash fresco no
reproducible que rompería innecesariamente los pins de Nix. También se salta cuando todas las rutas
cambiadas desde el último nightly (`git diff nightly^..HEAD`) son prosa o
contenido del sitio (`web/`, `*.md`, `.github/workflows/web.yml`): el tag no se
mueve, así que el changelog del siguiente nightly sigue cubriendo esos commits.
Una corrida manual
`workflow_dispatch` siempre construye, incluso sin commits nuevos.

### Paquete Nix de Nightly

El workflow fija `nix/nightly-info.nix` en la ref `nightly` en cada corrida. Los
usuarios downstream obtienen el binario nightly prebuilt sin compilar desde el
código fuente:

```bash
# Ejecutar nightly directamente
nix run github:0xErwin1/dbflux/nightly#dbflux-nightly

# Instalar en un perfil
nix profile install github:0xErwin1/dbflux/nightly#dbflux-nightly
```

Un nightly desde el código fuente (sin fijación de hash requerida) también
funciona:

```bash
nix run github:0xErwin1/dbflux/nightly#dbflux-source
```

**No consumas `#dbflux-nightly` desde `main`.** En `main`,
`nix/nightly-info.nix` contiene hashes de placeholder que no van a fetch. Usa
siempre la ref `nightly` como se muestra arriba.

## Disciplina de Cherry-Pick

Un release branch nunca debería contener commits ausentes en `main`, excepto
commits exclusivos del release (`chore(release): ...`, `chore(version): ...`).

```bash
# En main: aterriza el fix.
git checkout main
# ...commit, push...

# En el release branch: cherry-pick con -x para registrar el SHA de origen.
git checkout release/vX.Y
git cherry-pick -x <sha>
```

Auditoría: cada commit que no sea de release en `release/vX.Y` desde el
branch-off debería mencionar `(cherry picked from commit ...)` en su mensaje.

```bash
git log --grep='cherry picked from' release/vX.Y
```

## Canales Downstream

| Tipo de tag (GitHub Release) | AUR         | Nix flake (este repo)                                      | nixpkgs (futuro) | Tap de Homebrew |
| ---------------------------- | ----------- | ---------------------------------------------------------- | ---------------- | ------------------------------------ |
| nightly (prerelease)         | se omite    | auto-fijado — `#dbflux-nightly` en la ref nightly          | se omite         | se omite |
| `-rc.N` (prerelease)         | se omite    | actualiza el `release-info` de la release branch y de main | se omite         | se omite |
| Stable `vX.Y.Z` (published)  | bump + push | actualiza el `release-info` de la release branch y de main | bump + PR        | automático — job `homebrew-tap` |

### AUR

`pkgver` de AUR no permite `-` (reservado para `pkgrel`). Para releases stable
la traducción es un no-op (`pkgver=X.Y.Z`). Para hipotéticos prereleases de AUR:

- `vX.Y.Z-rc.N` → `pkgver=X.Y.Z.rc.N`

### Nix (el flake de este repo)

El flake expone varios paquetes en Linux (x86_64 y aarch64):

| Paquete            | Qué provee                                                                   |
| ------------------ | ---------------------------------------------------------------------------- |
| `dbflux` (default) | Binario stable/rc prebuilt cuando está disponible, source en caso contrario  |
| `dbflux-bin`       | Prebuilt explícito desde `nix/release-info.nix`                              |
| `dbflux-source`    | Build desde source vía crane (todas las plataformas)                         |
| `dbflux-nightly`   | Nightly rolling prebuilt desde `nix/nightly-info.nix` (usa la ref `nightly`) |

**Stable / RC (`nix/release-info.nix`):** puntero de canal por branch. `main`
rastrea el tag publicado más reciente de cualquier tipo; cada `release/vX.Y`
rastrea el más reciente de su propia línea. Después de que se publican los
artefactos de un tag, refresca `release-info.nix` en cada branch cuyo canal ese
tag hace avanzar.

```bash
ver=X.Y.Z
for arch in amd64 arm64; do
  hex=$(curl -fsSL "https://github.com/0xErwin1/dbflux/releases/download/v$ver/dbflux-linux-$arch.tar.gz.sha256" | awk '{print $1}')
  nix-hash --to-sri --type sha256 "$hex"
done
```

Actualiza `version`, ambos `url`s, y ambos `hash`es en `nix/release-info.nix`.
Verifica localmente:

```bash
nix build .#dbflux-bin --no-link --print-out-paths
```

**Nightly (`nix/nightly-info.nix`):** auto-actualizado por el workflow de
nightly en la ref `nightly`. No actualices este archivo manualmente. Consúmelo
vía:

```bash
nix run github:0xErwin1/dbflux/nightly#dbflux-nightly
```

### Tap de Homebrew

El job `homebrew-tap` de `.github/workflows/release.yml` corre después del job
de release, solo para tags stable publicados (nunca para RC, nightly ni
drafts). Descarga los cuatro archivos `.sha256` del release (los dos DMG de
macOS y los dos tarballs de Linux), genera `Casks/dbflux.rb` con
`scripts/homebrew_cask.py` y lo sube a
[`0xErwin1/homebrew-dbflux`](https://github.com/0xErwin1/homebrew-dbflux).

| Caso | Comportamiento |
|------|----------------|
| Falta `HOMEBREW_TAP_TOKEN` | El job emite un warning y se omite; el tap conserva su versión anterior. |
| Token vencido o revocado | El job falla. Renueva el token, actualiza el secret y vuelve a ejecutar el job o actualiza el cask manualmente. |
| Tag más antiguo que la versión del tap (un patch de una línea anterior) | El cask no cambia y se emite un warning. El tap nunca retrocede. |

`HOMEBREW_TAP_TOKEN` es un personal access token fine-grained con
**Contents: read and write**, limitado a `0xErwin1/homebrew-dbflux`.

Para actualizar el cask manualmente tras un job fallido, descarga los cuatro
archivos `.sha256` del release en un directorio y ejecuta:

```bash
python3 scripts/homebrew_cask.py --version X.Y.Z \
  --checksums <directorio con los cuatro .sha256> \
  --output <checkout del tap>/Casks/dbflux.rb
```

Haz commit y push del cambio en el checkout del tap.

### nixpkgs (futuro)

Aún no está en upstream. Cuando lo esté, solo los tags stable recibirán un PR a
`NixOS/nixpkgs`. Convención de título de PR: `dbflux: A -> B`.

## Anti-Patrones (evita esto)

- Taggear `vX.Y.Z` o `vX.Y.Z-rc.N` mientras HEAD está en `main`.
- Taggear un RC mientras HEAD está en `main`.
- Hacer merge de `release/vX.Y` de vuelta a `main`.
- Crear features nuevas (commits que no sean fix) en un branch `release/*`.
- Subir el minor o major dentro de un branch `release/*`.
- Hacer push de un tag sin un árbol de trabajo limpio.
- Hacer push del bump de AUR con `pkgver` conteniendo un guion.
- Cortar `release/vX.Y` desde un `main` HEAD que no contiene el job `Classify
  release` en `release.yml`.
- Crear tags `-dev.N` nuevos (el canal está retirado; usa nightly en su lugar).
- Marcar un minor en RC con `"current": true` en `web/versions.json`, o dejar el
  minor anterior como current después de publicar `vX.Y.0`.
- Agregar una entrada a `web/versions.json` cuyo ref todavía no está en origin,
  o borrar un branch `release/vX.Y` al que una entrada sigue apuntando.

## Validación Local Antes de Etiquetar

```bash
cargo check --workspace
python3 scripts/lint.py fmt --check
python3 scripts/lint.py clippy
cargo test --workspace
```

`scripts/lint.py` solo cubre los crates propios bajo `crates/` y nunca analiza ni reformatea los crates de terceros bajo `vendor/`.

Estas suites rápidas no cubren las pruebas de integración en vivo de los drivers: suites específicas por driver, respaldadas por contenedores, archivos locales o un clúster de Redshift con credenciales, documentadas en [tests/driver-live/README.md](../../tests/driver-live/README.md). Ejecútalas antes de etiquetar un rc o stable. CI no ejecuta ninguna suite al publicar: `release.yml` compila y publica sin llamar a `tests.yml` ni a `style.yml`, y se apoya en los checks que ya corrieron en los pull requests. `main` no vuelve a ejecutar todos los checks: `tests.yml` y `style.yml` corren en un push a `main` solo cuando cambian el toolchain de Rust o los manifiestos de dependencias, además de una corrida programada semanal sobre `main`. Ningún canal de release está condicionado por pruebas, nightly incluido (`nightly.yml` llama a `build.yml` directamente).

## Relacionado

- `.github/workflows/release.yml` — lógica de clasificación y publicación de
  artefactos
- `.github/workflows/nightly.yml` — build nightly diario
- `.github/workflows/build.yml` — jobs de build reutilizables (llamados por
  release y nightly)
- `.github/release-template.md` — sección de instalación agregada a cada cuerpo
  de release
- `cliff.toml` — configuración de git-cliff para la generación de changelog
- `web/versions.json` — versiones de documentación que publica el sitio, y cuál
  es la actual
- `skills/dbflux-release/SKILL.md` — skill orientado a agentes que automatiza
  este proceso
