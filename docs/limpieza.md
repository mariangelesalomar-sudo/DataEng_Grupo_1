# Registro de limpieza

Qué se borró o se ordenó antes de la entrega y cómo volver atrás. **Todo lo de esta lista se puede recuperar.**

## 16/12/2026 · Juan Ignacio

### Ramas de GitHub borradas

**Ramas que ya estaban unidas a `main`.** Todo su contenido está en `main`, así que borrarlas no pierde código. Hay dos formas de recuperar una:

- Desde la página del pull request en GitHub, con el botón **Restore branch**.
- Desde la terminal: `git push origin <commit>:refs/heads/<rama>`, con el commit de la tabla.

| Rama | Último commit |
|---|---|
| `docs/aeropuertos-50` | `f026764419d6fefbe21a9dedebf33142f7454562` |
| `docs/arquitectura` | `46963fe1709127bc160fa2558d435e79be86832c` |
| `docs/decisiones-clima` | `dc81623f02b92814dd1899b4833ad15230f04216` |
| `docs/readme` | `8fb2a0f50b5a5f3916efc7cc48e6e181c78e3153` |
| `docs/skill-medallion` | `9979abeebd39911e6d06e5e25c4be60725566df5` |
| `feature/bronze-vuelos` | `111a6f64ec0c90faf3656522f50e6152cab60d10` |
| `feature/clima` | `a8ff5c14187c85d80cf483b67f0a57225edb3800` |
| `feature/gold-a` | `1f7812f52a6bf78d8afebbaf313ea9f4b54097f8` |
| `feature/gold-ml` | `3af8739f4309a72f9bb43f359474d3e63bd708dc` |
| `feature/silver-clima` | `63112e7e2b372c1e3815e556c71ac3304edd55fd` |
| `feature/silver-vuelos` | `3ddbd8e434242230b8f1d032bc6ea1b31e7d7313` |
| `fix/tests-spark-local` | `67503115c7ae8ce98a300bc11c6539666be99a9d` |

**`feature/estructura-inicial`** (paquete `flights_pipeline`, último commit `6a096ad7825aa6535d873ef2fa0752b99f1178b7`). El grupo la había descartado y nunca se unió a `main`. Queda guardada en dos lugares de la compu de Juan Ignacio:

- la rama local `feature/estructura-inicial` en su copia del repo;
- un archivo bundle de Git, `repos/respaldo/estructura-inicial.bundle`, verificado con `git bundle verify`.

Para recuperarla desde el bundle: `git fetch <ruta>/estructura-inicial.bundle feature/estructura-inicial:feature/estructura-inicial`.

### Archivo borrado del repo

- **`Notebooks/Exploracion_bronze.ipynb`:** el notebook con el que se cargó bronze al principio. Tenía el catálogo fijo y escribía con `overwrite`. Lo reemplazó `jobs/bronze_flights.py` (D19), y la consigna pide que el código no sea una colección de notebooks.
  Para recuperarlo: `git checkout 320612d322513fdeeb4bd8b6c4db4c2636914ba4 -- Notebooks/Exploracion_bronze.ipynb`.

### Docs al día

- `docs/arquitectura.md` decía que Gold B estaba pendiente: ya está cargado.
- `README.md` listaba la carpeta `Notebooks/`, que ya no existe.

### Fuera del repo (Google Drive del curso)

Se mandaron a la papelera de Google Drive dos carpetas viejas de la carpeta `19_Data Engineering`. Quedan ahí 30 días y se restauran desde la papelera de Drive.

- **`DataEng_Grupo_1`:** una copia del repo que quedó rota por la sincronización de Drive (Drive metía archivos `desktop.ini` dentro de `.git`). El repo se trabaja ahora fuera de Drive.
- **`tpi-vuelos`:** un esqueleto del 5/12, anterior a la estructura actual.

### Lo que no se tocó

- **`vuelos_grupo_1_old` en Databricks**, el respaldo del catálogo antes de la mudanza. Lo borra Mariángeles, que es la dueña, con confirmación del grupo. Es lo único que **no** tiene vuelta atrás.
- Nada en Databricks ni en Azure.
