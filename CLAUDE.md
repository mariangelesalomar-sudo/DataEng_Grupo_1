# CLAUDE.md

Contexto para Claude Code en este repo. Leer también `README.md` (estado y comandos) y `docs/decisiones.md` (decisiones y por qué).

## Proyecto

TPI "Vuelos Domésticos" de Data Engineering (Austral, MEDGC), Grupo 1. Pipeline Medallion en Azure Databricks, catálogo `vuelos_grupo_1` (esquemas `bronze`, `silver`, `gold`).
Fuentes: F1 son los vuelos de Kaggle 2015; F2 es el clima de Open-Meteo (ERA5, horario); F3 son los feriados de Nager, opcional.
La consigna está en `Documentacion/`, que es local y no se versiona: si no está, preguntar.

Entregables: Gold A (estrella con `fact_flights` y dimensiones, más 3 consultas SQL); Gold B (`ml_flight_delay_training`, sin leakage y con partición temporal); un Lakeflow Job desde el repo (parametrizado, re-ejecutable, con reintentos y una repair run demostrada); infraestructura (ADLS Gen2 y External Location); el repo (módulos, config separada, tests, README); y el informe.

## Reglas del grupo (importantes)

- **El crédito de Azure es limitado (USD 100).** No ejecutar nada contra Databricks ni la API (consultas, cargas, creación de tablas) sin el OK explícito de quien te está usando. Usar `--dry-run` primero cuando exista. No dejar cómputo prendido.
- **No hacer git commit, push, merge ni crear ramas sin pedirlo.** Flujo: una rama por tarea desde `main` y PR a `main`. No hay `gh` instalado; los PR se abren y unen en el navegador.
- No usar ni tocar la rama `feature/estructura-inicial` (paquete `flights_pipeline`): el grupo decidió descartarla.
- Responder en español.

## Código

- Paquete `src/tpi_vuelos/`. La lógica va en módulos (`weather/`, `bronze/`, ...), las tareas con argparse en `tasks/`, y los puntos de entrada finos en `jobs/`.
- Toda configuración va en `config/base.toml`. Las tareas aceptan parámetros que la pisan (`--catalog`, `--start-date`, `--end-date`, `--batch-id`).
- **Bronze:** datos crudos como texto más las columnas de linaje de `bronze/lineage.py` (`_source`, `_source_file`, `_batch_id`, `_ingested_at`). Re-ejecutable sin duplicar: MERGE por clave o reemplazo por rango.
- **Silver:** tipos, claves y controles de calidad. Los checks `error` frenan la escritura; los `warn` solo se registran en `silver.dq_results`.
- Separar la lógica pura (testeable sin Spark) de la parte Spark. Tests con pytest en `tests/` (`python -m pytest`). Ya hay tests por módulo: mantenerlos pasando y agregar los nuevos.
- Spark Connect (Databricks Connect, serverless) no acepta el modo de escritura `errorifexists`: usar el modo por defecto o `overwrite` con `replaceWhere`.

## Correr localmente contra Databricks

Necesita en el PATH el `databricks.exe` de la extensión de VS Code (`~/.vscode/extensions/databricks.databricks-<versión>-win32-x64/bin`), más `DATABRICKS_SERVERLESS_COMPUTE_ID=auto` y, en Windows, `PYTHONIOENCODING=utf-8`.

## Clima (F2), ya terminado para 2015

- Tablas:
  - `silver.weather_airports`: 322 aeropuertos.
  - `bronze.weather_raw`: un JSON por aeropuerto y mes; 3.864 filas.
  - `silver.weather_hourly`: una fila por aeropuerto y hora del reloj local; 2.820.414 filas.
  - `silver.dq_results`.
- Open-Meteo devuelve horas con un **desfase fijo, sin horario de verano**. Silver convierte de hora de la API a UTC y de ahí a hora local IANA. El 8/3 tiene 23 horas; el 1/11 se conserva la primera 01:00.
- Lluvia y nieve son el acumulado de la hora anterior; las ráfagas, el máximo de la hora anterior. Temperatura, viento y nubosidad son instantáneos.
- **La consigna pide clima SOLO para los 50 aeropuertos de origen con más vuelos.** Las tablas tienen los 322 porque se cargó con `--top-n all`, pero en Gold se usa `silver.weather_airports.rank <= 50`. Los demás vuelos van sin clima (nulo). El default de la config es 50.
- **Cruce con vuelos:** aeropuerto de origen + hora de salida programada local redondeada hacia abajo = `weather_ts_local`.
- Límites de la API: 600 por minuto, 5.000 por hora, 10.000 por día de peso. Cargar en tandas (3 de 4 meses para 322 aeropuertos) con al menos 1 hora entre tandas.
- Octubre 2015 en `flights.csv` trae códigos de aeropuerto numéricos del BTS: silver de vuelos los traduce a IATA (`silver.airport_code_map`, D15).

## Vuelos (F1), silver

- `silver.flights`: un vuelo programado por fila (incluye cancelados y desviados), clave (fecha, aerolínea, número, origen, salida programada), `flight_id` = xxhash64 de esa clave.
- `scheduled_departure_hour_local` (TIMESTAMP_NTZ) es la clave de unión con `silver.weather_hourly.weather_ts_local`.
- Lo que no pasa las reglas va a `silver.flights_quarantine` con `_quarantine_reason`; nunca se descarta en silencio.
- Controles comunes en `src/tpi_vuelos/quality.py`. Tests con Spark local en `tests/test_flights_silver_spark.py` (se saltean si no hay pyspark).

- `silver.airlines` y `silver.airports` (D20): referencias validadas, base de las dimensiones de Gold. Gold lee solo de silver.

## Gold A (modelo estrella)

- `gold.fact_flights` (un vuelo programado, incluye cancelados y desviados) y `dim_date`, `dim_airline`, `dim_airport` (roles origen y destino), `dim_weather` (48 combinaciones de categorías + "Sin dato").
- Claves: `date_key` yyyymmdd; las demás `xxhash64` del código; miembro `-1` en cada dimensión. Los vuelos fuera del top 50 van a `weather_key = -1`.
- Umbrales de clima en `config/base.toml` `[gold]` (D23). Las 3 consultas en `src/tpi_vuelos/gold/sql/` usan solo hechos y dimensiones.
- `dim_date` tiene los feriados nacionales (`is_holiday`, `holiday_name`, `days_to_nearest_holiday`, D37).

## Gold B (tabla de ML)

- `gold.ml_flight_delay_training`: un vuelo completado (ni cancelado ni desviado) de los 50 orígenes con clima; objetivo `label_arrival_delayed_15`; `split` temporal train/validation/test (cortes en `config/base.toml` `[gold_ml]`). Lee solo silver: no depende de Gold A.
- **Regla sin excepción:** ninguna predictora usa la operación real, el estado final ni las causas del propio vuelo (`OUTCOME_COLUMNS`). El historial usa vuelos de D-30 a D-2 (la config no acepta menos de 2). `tests/test_gold_ml_spark.py` tiene el test de perturbación: si se agrega una predictora, tiene que seguir pasando.
- El diccionario (`dictionary()` en `gold/ml_training.py`) es la fuente única: comentarios de UC, `gold.ml_flight_delay_training_dictionary` y `docs/gold_b_diccionario.md` (regenerar el anexo si cambia; un test lo exige). Una columna sin documentar hace fallar la tarea.
- Embudo de exclusiones en `gold.ml_flight_delay_training_exclusions` (una entrada por corrida). Decisiones D26 a D32.
- Cargado en Databricks el 16/12/2026 (lote `manual-gold-b-20261216`): 4.636.251 filas, controles bloqueantes en 0.

## Feriados (F3, opcional)

- `bronze.holidays_raw` (una respuesta JSON de Nager.Date por país y año, MERGE por `country_code`, `year`) y `silver.holidays` (un feriado por fila, clave `country_code`, `holiday_date`, `name`). Código en `src/tpi_vuelos/holidays/`, config `[holidays]`, decisiones D34 a D36.
- Se piden los años del rango más uno a cada lado (2014 a 2016), para la distancia al feriado más cercano en los bordes del año.
- **Gold usa solo los nacionales** (`is_national = true`), con un calendario común (`gold/holiday_calendar.py`, D37): `dim_date` y Gold B (`is_holiday`, `days_to_nearest_holiday`). Un control bloqueante frena Gold si falta el año anterior o el siguiente.
- `tables.replace_where` suma con `ALTER TABLE ... ADD COLUMNS` las columnas nuevas antes de reemplazar por rango (Delta no las acepta en ese modo).

## Infraestructura

- Resource Group `rg-datos-curso` (suscripción Azure for Students de Judith): workspace `adw-mcd2026daraengineering` (Brazil South, Premium, serverless), Storage Account ADLS Gen2 `lunamcdde` (Chile Central) con el contenedor `tp-vuelos-grupo1`, Access Connector `acd-luna`.
- Unity Catalog: External Location `el_tpi_vuelos` → `abfss://tp-vuelos-grupo1@lunamcdde.dfs.core.windows.net/`, con la credencial de `acd-luna`. El catálogo `vuelos_grupo_1` (dueña: Mariángeles) tiene su managed location ahí desde el 15/12/2026 (se mudó con `DEEP CLONE`; `vuelos_grupo_1_old` es el respaldo en el almacenamiento por defecto, a borrar).
- "File Events" falla en el Test connection: Event Grid no está registrado en la suscripción de estudiante. El pipeline no lo usa.
- Las External Locations `alomar-adls-class-practice` y la de `luna-practice` son de prácticas individuales: no son del TP.

## Dashboard

- Databricks AI/BI (D38), bundle aparte en `dashboard/`: se cambia en `generar.py` y se regenera el `.json` (no editarlo a mano ni desde la interfaz).
- Desplegado y publicado el 16/12/2026 con el SQL Warehouse `tpi-vuelos-dashboard` (ID `52b0ef381540e645`, 2X-Small, serverless, se apaga a los 5 minutos). Desplegar con `--var="warehouse_id=52b0ef381540e645"`.
- Se presenta en vivo: la cátedra no tiene acceso al dashboard, al warehouse ni al catálogo, y no hace falta dárselo.

## Pendiente

Lectura para la cátedra (`GRANT`, falta saber el usuario), borrar `vuelos_grupo_1_old` (con confirmación) e informe. El Lakeflow Job está terminado: corrida oficial y *repair run* del 16/12/2026.
