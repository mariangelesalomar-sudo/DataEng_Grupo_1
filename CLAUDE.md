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

## Pendiente

Silver de vuelos, categorías de clima, Gold A y B, Lakeflow Job, dashboard (Databricks AI/BI o Power BI, a decidir) e informe.
