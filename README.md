# TPI Vuelos Domésticos · Grupo 1

Pipeline **Medallion** (Bronze → Silver → Gold) en **Azure Databricks** sobre los vuelos domésticos de EE.UU. de 2015, enriquecidos con el clima por hora de cada aeropuerto.
Materia: Data Engineering (Austral, MEDGC).

- **Catálogo:** `vuelos_grupo_1` (esquemas `bronze`, `silver`, `gold`)
- **Fuentes:**
  - F1: vuelos de Kaggle 2015 (`flights.csv`, `airlines.csv`, `airports.csv`)
  - F2: clima de [Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api), archivo histórico ERA5
  - F3 (opcional): feriados de Nager.Date
- **Decisiones de diseño y su justificación:** [docs/decisiones.md](docs/decisiones.md)
- **Arquitectura e infraestructura** (Azure, Unity Catalog, flujo por capas, del repo al Job): [docs/arquitectura.md](docs/arquitectura.md)

---

## Arquitectura

```mermaid
flowchart LR
  F["Fuentes<br/>Kaggle CSV · Open-Meteo"] --> B["bronze<br/>copia fiel + linaje"]
  B --> S["silver<br/>tipado, claves, calidad"]
  S --> GA["Gold A<br/>modelo estrella"]
  S --> GB["Gold B<br/>dataset de ML"]
  R["GitHub<br/>este repo"] -. "código" .-> J["Lakeflow Job"]
  J -. "ejecuta" .-> B & S & GA & GB
```

Todo vive en un único Resource Group de Azure: el workspace de Databricks, una Storage Account ADLS Gen2 y la External Location de Unity Catalog donde se guarda el catálogo `vuelos_grupo_1`. Detalle, guía de infraestructura y evidencias: [docs/arquitectura.md](docs/arquitectura.md).

---

## Estado

| Parte | Estado | Tablas |
|---|---|---|
| Bronze vuelos (F1) | ✅ cargado con `jobs/bronze_flights.py` (D19): 14 aerolíneas, 322 aeropuertos, 5.819.079 vuelos | `bronze.flights`, `bronze.airlines`, `bronze.airports`, `bronze.ingestion_errors` |
| Clima: aeropuertos | ✅ ranking de 322 aeropuertos; la consigna usa el top 50 (`rank <= 50`) | `silver.weather_airports` |
| Bronze clima (F2) | ✅ 2015 completo, 0 errores | `bronze.weather_raw` (3.864 filas) |
| Silver clima | ✅ 2015 completo, 10 controles de calidad OK | `silver.weather_hourly` (2.820.414 filas), `silver.dq_results` |
| Silver vuelos | ✅ 2015 completo en Databricks, controles bloqueantes en 0 | `silver.flights` (5.817.981), `silver.flights_quarantine` (1.098), `silver.airport_code_map` (307) |
| Silver referencia (aerolíneas y aeropuertos) | ✅ cargado en Databricks (D20): 14 aerolíneas, 322 aeropuertos | `silver.airlines`, `silver.airports` |
| Gold A (estrella + 3 consultas) | ✅ cargado en Databricks (D21 a D25): 5.817.981 vuelos, controles bloqueantes en 0, las 3 consultas guardadas | `gold.fact_flights`, `gold.dim_date`, `gold.dim_airline`, `gold.dim_airport`, `gold.dim_weather`, `gold.q1_…` a `gold.q3_…` |
| Gold B (dataset de ML) | ✅ cargado en Databricks (D26 a D32): 4.636.251 vuelos (train 3.109.074 · validation 767.542 · test 759.635), controles bloqueantes en 0 | `gold.ml_flight_delay_training`, `gold.ml_flight_delay_training_dictionary`, `gold.ml_flight_delay_training_exclusions` |
| Feriados (F3, opcional) | ✅ cargado en Databricks (D34 a D36): 2014 a 2016, 14 feriados por año (10 nacionales), controles en 0. Gold A (`dim_date`) y Gold B usan los nacionales (D37), ya cargados en Databricks | `bronze.holidays_raw`, `silver.holidays` |
| Lakeflow Job desde el repo | ✅ desplegado con 11 tareas (D33, `tpi_vuelos_pipeline`). Corrida oficial del 16/12/2026: 6 min 24 s, todo OK al primer intento. *Repair run* demostrada: falla con `end_date` inválida (3 OK, 3 fallidas, 5 sin correr) y reparación de solo esas 8 tareas en 4 min 41 s | — |
| Dashboard | ✅ desplegado y publicado en Databricks AI/BI (D38), en `dashboard/`: "TPI Vuelos 2015 (Grupo 1)", 4 páginas, los números coinciden con el informe. Usa el SQL Warehouse `tpi-vuelos-dashboard` (2X-Small, serverless, se apaga a los 5 minutos). Se presenta en vivo | — |

### Próximos pasos

1. **Informe:** completar las marcas "A completar" que quedan (capturas y costo del Job en la 9.4) y exportarlo a PDF. Las decisiones están en [docs/decisiones.md](docs/decisiones.md).
2. **Lectura para la cátedra:** el `GRANT` sobre gold, cuando se sepa qué usuario usará (`reader_principal` en `config/base.toml`).
3. **Borrar `vuelos_grupo_1_old`**, el respaldo del catálogo antes de la mudanza, con confirmación del grupo.

---

## Estructura del repo

```
config/base.toml        parámetros (catálogo, fechas, API, límites, tablas); nada de esto va en el código
src/tpi_vuelos/         paquete Python
  config.py             carga de config con overrides por parámetro
  spark.py              sesión Spark (Databricks Connect en local, la del cluster en el Job)
  bronze/lineage.py     columnas de linaje comunes (_source, _source_file, _batch_id, _ingested_at)
  quality.py            controles de calidad comunes (error frena, warn registra) -> silver.dq_results
  weather/              lógica del clima: open_meteo.py (API), airports.py, bronze.py, silver.py
  bronze/errors.py      registro de errores de ingesta común (bronze.ingestion_errors)
  flights/              lógica de los vuelos: bronze.py (CSV tal cual + errores), silver.py (tipos, clave, octubre, cuarentena),
                        reference.py (silver.airlines y silver.airports)
  gold/                 star.py (modelo estrella y categorías de clima), queries.py y sql/ (las 3 consultas),
                        ml_training.py (tabla de ML, su diccionario y su registro de exclusiones)
  tables.py             escritura de tablas Delta y comentarios de Unity Catalog
  tasks/                tareas con argumentos (lo que corre el Job)
jobs/                   puntos de entrada finos de cada tarea (agregan src/ al path)
tests/                  tests unitarios (pytest), corren sin Databricks
dashboard/              dashboard de Databricks AI/BI: bundle aparte, generar.py arma el .json (ver su README)
docs/decisiones.md      decisiones de diseño, base del informe
docs/arquitectura.md    arquitectura, infraestructura de Azure y evidencias
docs/gold_b_diccionario.md  diccionario de datos de Gold B (anexo del informe; se genera del código)
docs/limpieza.md        qué se borró antes de la entrega y cómo recuperarlo
```

---

## Preparar la compu

Requisitos: Python 3.11 o más, VS Code con la **extensión de Databricks** conectada al workspace del grupo.

```bash
# desde la carpeta del repo
pip install -e ".[dev,connect]"
```

### Correr tareas desde la compu (Databricks Connect)

Las tareas corren en el cómputo **serverless** del workspace usando tu usuario. Hacen falta dos cosas en la terminal:

1. El `databricks.exe` de la extensión de VS Code en el PATH, porque la autenticación usa el CLI de Databricks.
2. La variable `DATABRICKS_SERVERLESS_COMPUTE_ID=auto`.

En Git Bash (ajustar la versión de la extensión a la que tengas instalada):

```bash
export PATH="$HOME/.vscode/extensions/databricks.databricks-<versión>-win32-x64/bin:$PATH"
export DATABRICKS_SERVERLESS_COMPUTE_ID=auto
export PYTHONIOENCODING=utf-8   # para que se vean bien los acentos en Windows
```

Permisos: para crear tablas hace falta `CREATE TABLE` sobre el catálogo; para leerlas, `SELECT`. Los da la dueña del catálogo (Mariangeles).

> ⚠️ **Crédito limitado (Azure, USD 100).** Antes de cargar algo, correr con `--dry-run` cuando la tarea lo tenga. No dejar clusters ni SQL Warehouses prendidos: usar el más chico y con apagado automático.

---

## Vuelos: bronze

Copia `airlines.csv`, `airports.csv` y `flights.csv` del volumen `/Volumes/vuelos_grupo_1/bronze/flights_raw` a bronze, todo como texto y con linaje. Cada tabla se reemplaza completa: se puede volver a correr sin duplicar.

```bash
python jobs/bronze_flights.py --dry-run     # revisa que los archivos existan y su encabezado; no escribe
python jobs/bronze_flights.py               # carga las 3 tablas
```

- Lo que no se puede ingestar (archivo faltante, encabezado distinto, filas mal formadas) queda en `bronze.ingestion_errors` y la tarea termina en error.
- `--max-bad-rows N` tolera hasta N filas mal formadas por archivo (por defecto 0, de `config/base.toml`). Ver D19.

---

## Gold A: modelo estrella y consultas

Lee solo de silver. Las dimensiones se reemplazan completas y la tabla de hechos por rango de fechas: se puede volver a correr sin duplicar. Si un control bloqueante falla (clave sin su dimensión, vuelo duplicado, filas distintas de silver), no escribe nada.

```bash
python jobs/silver_reference.py --dry-run   # silver.airlines y silver.airports: controles, no escribe
python jobs/silver_reference.py
python jobs/gold_star.py --dry-run          # arma la estrella y muestra los controles; no escribe
python jobs/gold_star.py                    # fact_flights + dim_date, dim_airline, dim_airport, dim_weather
python jobs/gold_queries.py --no-save       # las 3 consultas de la consigna, solo imprime
python jobs/gold_queries.py                 # además guarda el resultado en gold.q1_… a gold.q3_…
```

- Las consultas están en [src/tpi_vuelos/gold/sql/](src/tpi_vuelos/gold/sql/) y usan solo la tabla de hechos y las dimensiones.
- Clima: solo los 50 orígenes con más vuelos; el resto apunta al miembro "Sin dato" de `dim_weather`. Categorías y umbrales: D23.
- Lectura para la cátedra: completar `gold.reader_principal` en `config/base.toml` y correr `gold_star`.

---

## Gold B: tabla para machine learning

Lee solo de silver (no depende de Gold A). Una fila por vuelo completado de los 50 orígenes con clima, con el objetivo (llegada con 15 minutos o más de retraso), predictoras disponibles antes de la salida programada y la partición temporal (`split`). La tabla se reemplaza por rango de fechas: se puede volver a correr sin duplicar.

```bash
python jobs/gold_ml_training.py --dry-run   # embudo de exclusiones, filas por partición y controles; no escribe
python jobs/gold_ml_training.py             # la tabla, su diccionario y el registro de exclusiones
```

- **Sin fuga de información:** el historial usa solo vuelos de D-30 a D-2 y ninguna predictora usa la operación real del vuelo. Lo verifica un test que cambia todo lo posterior a la salida y comprueba que las predictoras no cambien (D29 y D31).
- **Cortes de la partición y ventana del historial:** `[gold_ml]` en `config/base.toml`.
- **Diccionario de datos:** se genera del código y llega a Unity Catalog (comentarios y `gold.ml_flight_delay_training_dictionary`) y al anexo [docs/gold_b_diccionario.md](docs/gold_b_diccionario.md). Si cambia una columna, regenerar el anexo (un test avisa si quedó viejo):

```bash
PYTHONPATH=src python -c "from tpi_vuelos.config import load_config; from tpi_vuelos.gold import ml_training as ml; print(ml.dictionary_markdown(ml.MlParams.from_config(load_config())), end='')" > docs/gold_b_diccionario.md
```

---

## Lakeflow Job

El Job está en [databricks.yml](databricks.yml) como Databricks Asset Bundle (D33). Corre las 11 tareas de `jobs/` en orden (9 del pipeline y 2 de feriados, F3), clonando la rama `main` de GitHub, con reintentos, tiempos límite, etiquetas de costo y trigger manual. No agrega lógica: los datos los procesan las mismas tareas de siempre.

```bash
databricks bundle validate                                        # revisa el archivo; no crea nada
databricks bundle deploy --var="notification_email=<tu correo>"   # crea o actualiza el Job; no lo corre
databricks bundle run tpi_vuelos_pipeline                         # lo corre: ⚠️ gasta crédito
```

- Hace falta el CLI de Databricks (el de la extensión de VS Code sirve) con un perfil que apunte al workspace, o `DATABRICKS_HOST`.
- **Parámetros:** `catalog`, `start_date` y `end_date`. Se cambian al lanzar una corrida, por ejemplo con *Run now with different parameters*.
- **Re-ejecutable:** correrlo dos veces deja las mismas tablas, sin duplicar filas. `bronze_weather` saltea los meses que ya están en bronze.
- Un test ([tests/test_job_bundle.py](tests/test_job_bundle.py)) verifica que el YAML coincida con el código: archivos, parámetros que acepta cada tarea y dependencias.
- **Repair run:** cómo provocar una falla controlada y reparar re-ejecutando solo lo necesario, en [docs/repair_run.md](docs/repair_run.md). Se demostró el 16/12/2026 (corrida 996394804003573): con `end_date = 2015-12-32`, la corrida falló en 33 min, con 3 tareas OK, 3 fallidas tras sus reintentos y 5 sin correr. La reparación, con la fecha corregida, volvió a correr solo esas 8 tareas en 4 min 41 s, contra 6 min 24 s de la corrida completa.

---

## Clima: cómo correr cada paso

Los tres pasos se pueden volver a correr sin duplicar datos.

```bash
# 1) Aeropuertos con clima -> silver.weather_airports
python jobs/weather_airports.py --dry-run               # top 50 (consigna): muestra la lista, no escribe
python jobs/weather_airports.py                         # top 50; con --top-n all, todos (así se cargó 2015)

# 2) Descarga de la API -> bronze.weather_raw (saltea lo ya cargado)
python jobs/bronze_weather.py --start-date 2015-01-01 --end-date 2015-04-30 --dry-run   # llamadas y peso
python jobs/bronze_weather.py --start-date 2015-01-01 --end-date 2015-04-30

# 3) Una fila por aeropuerto y hora local -> silver.weather_hourly (reemplaza el rango)
python jobs/silver_weather.py --start-date 2015-01-01 --end-date 2015-12-31
```

- **Límites de Open-Meteo:** 5.000 de peso por hora y 10.000 por día. 2015 completo para 322 aeropuertos se cargó en **3 tandas de 4 meses**, separadas por al menos 1 hora. La tarea se niega a correr si el plan supera el presupuesto diario.
- **Volver a pedir algo ya cargado:** `--force-reload`.
- **Parámetros comunes:** `--catalog` (por defecto, el de `config/base.toml`) y `--batch-id` (en el Job: `{{job.run_id}}`).
- **Ayuda de cada tarea:** `python jobs/<tarea>.py --help`.

### Columnas de `silver.weather_hourly`

| Columna | Qué es |
|---|---|
| `iata_code` | aeropuerto (clave junto con `weather_ts_local`) |
| `weather_ts_local` | hora del **reloj local** (con horario de verano): **usar esta para cruzar con vuelos** |
| `weather_date`, `weather_hour` | fecha y hora (0–23) locales, cómodas para joins y filtros |
| `weather_ts_utc` | la misma hora en UTC |
| `timezone` | zona horaria IANA del aeropuerto |
| `temperature_2m` | °C, instantánea |
| `precipitation` | mm acumulados en la **hora anterior** |
| `snowfall` | cm acumulados en la **hora anterior** |
| `wind_speed_10m` | km/h, instantáneo |
| `wind_gusts_10m` | km/h, máximo de la **hora anterior** |
| `cloud_cover` | %, instantánea |

---

## Feriados (F3, opcional): cómo correr cada paso

Nager.Date es gratis y sin API key. Para 2015 son 3 llamadas (2014, 2015 y 2016; ver D34).

```bash
# 1) Descarga de la API -> bronze.holidays_raw (saltea los años ya cargados)
python jobs/bronze_holidays.py --dry-run     # muestra qué años pediría, no llama ni escribe
python jobs/bronze_holidays.py

# 2) Un feriado por fila -> silver.holidays (reemplaza los años de la corrida)
python jobs/silver_holidays.py --dry-run     # conteos y controles, sin escribir
python jobs/silver_holidays.py
```

Para Gold se usan solo los feriados **nacionales** (`is_national = true`, D35).

---

## Tests

```bash
python -m pytest
```

Prueban la lógica sin conectarse a Databricks ni a la API: config, armado de llamadas y pesos, límites, selección de aeropuertos, conversión de horas (incluidos los cambios de horario de verano), estructura del SQL de Silver y Gold, y la ausencia de fuga en Gold B. Los tests marcados `spark` corren el SQL real con un Spark local (necesitan Java); si no hay, se saltean.

---

## Cómo trabajamos

- **Una rama por tarea**, creada desde `main` (`feature/...`, `docs/...`), y **pull request** a `main`.
- Antes de empezar: `git switch main` y `git pull`.
- Config en `config/base.toml`, nunca valores fijos en el código.
- Cada decisión nueva se anota en [docs/decisiones.md](docs/decisiones.md).
