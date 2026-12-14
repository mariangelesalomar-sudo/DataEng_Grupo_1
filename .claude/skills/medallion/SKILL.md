---
name: medallion
description: Receta del Grupo 1 para construir o modificar tablas del pipeline Medallion del TPI Vuelos (bronze, silver o gold en el catálogo vuelos_grupo_1) con las convenciones del repo, es decir, módulo en src/tpi_vuelos, tarea en tasks/, entrada en jobs/, config en config/base.toml, linaje, controles de calidad, escritura re-ejecutable, tests y docs/decisiones.md. Usala siempre que alguien pida crear, cargar, transformar o corregir una tabla o capa ("armá silver.flights", "pasá el bronze de vuelos a módulo", "hacé fact_flights", "agregá una dimensión", "la tabla de ML", "categorías de clima", "cruzar vuelos con clima", "qué hacemos con octubre"), aunque no diga "medallion" ni "skill".
---

# Medallion · TPI Vuelos (Grupo 1)

Esta receta existe para que cada tabla nueva salga con el mismo estilo que la del clima (F2), que ya está terminada y sirve de modelo. Es la que se va a evaluar: la cátedra mira el linaje, los controles de calidad, la re-ejecución sin duplicar, la config separada del código y los tests.

Antes de empezar, leé `CLAUDE.md` (reglas del grupo) y `docs/decisiones.md` (lo que ya se decidió). La consigna está en la carpeta de la materia de cada integrante, que no está en el repo. Si hace falta, pedila.

## Cómo trabajar con quien te pide la tarea

Las integrantes que más van a usar esta skill tienen poca experiencia con Databricks y git. Por eso:

1. **Primero proponé y después escribí.** Antes de tocar código, explicá en lenguaje simple qué tabla vas a armar, su grano (qué representa una fila), sus columnas, sus controles de calidad y las decisiones abiertas. Esperá el OK.
2. **El crédito de Azure es limitado (USD 100).** No ejecutes nada contra Databricks ni contra una API sin un OK explícito. Si la tarea tiene `--dry-run`, corré primero eso. Mostrá cuánto va a procesar o llamar.
3. **No hagas commit, push, merge ni crees ramas sin que te lo pidan.** El flujo del grupo es una rama por tarea creada desde `main` y un PR a `main`.
4. Al terminar, decí qué archivos cambiaste y cómo se prueba.

## Dónde va cada cosa

Cada tabla nueva toca estas piezas. Copiá la forma de su equivalente del clima:

| Pieza | Dónde | Modelo a copiar |
|---|---|---|
| Lógica: funciones puras arriba y la parte Spark abajo | `src/tpi_vuelos/<tema>/<capa>.py` (p. ej. `flights/silver.py`) | `src/tpi_vuelos/weather/silver.py` |
| Tarea con argparse (`--catalog`, `--start-date`, `--end-date`, `--batch-id`, `--dry-run` si gasta) | `src/tpi_vuelos/tasks/<capa>_<tema>.py` | `src/tpi_vuelos/tasks/silver_weather.py` |
| Punto de entrada fino para el Job | `jobs/<capa>_<tema>.py` | `jobs/silver_weather.py` |
| Parámetros (nombres de tabla, umbrales, fechas) | `config/base.toml`, en su propia sección | sección `[weather]` |
| Tests sin Spark ni red | `tests/test_<tema>_<capa>.py` | `tests/test_weather_silver.py` |
| Decisión y justificación | `docs/decisiones.md` | D1 a D12 |

Por qué está separado así:
- `jobs/` solo agrega `src/` al path y llama a `main`, porque el Job ejecuta archivos desde la Git folder.
- La lógica pura va aparte de Spark porque los tests corren en la compu de cada una, sin Databricks.
- Ningún valor (catálogo, tabla, umbral, fecha) queda fijo en el código. Se lee con `load_config(overrides=...)` (`src/tpi_vuelos/config.py`), y los parámetros del Job pisan la config.
- La sesión se obtiene con `get_spark()` (`src/tpi_vuelos/spark.py`). Funciona igual en el Job y desde la compu con Databricks Connect.

## Reglas por capa

### Bronze: copia fiel de la fuente

- Se guarda tal cual llega, **todo como texto** (un CSV sin inferir tipos, un JSON como string). Así se puede reprocesar sin volver a la fuente.
- Cada fila lleva las columnas de linaje de `src/tpi_vuelos/bronze/lineage.py`: `_source`, `_source_file`, `_batch_id` y `_ingested_at`. `_batch_id` es el `{{job.run_id}}` del Job, o `manual-…` si se corre a mano.
- La escritura es re-ejecutable sin duplicar: `MERGE` por la clave natural, o reemplazo completo o por rango.
- Lo que no se pudo ingestar se registra en `bronze.ingestion_errors` con el motivo (ver `weather/bronze.py`), y la tarea termina en error para que el Job lo muestre y se pueda hacer una repair run.
- La tabla y sus columnas llevan comentarios en Unity Catalog, con la fuente y su cita.

### Silver: la visión única, validada

- Tipos correctos, **una clave única por fila** y el grano declarado en el comentario de la tabla.
- Controles de calidad con el patrón de `weather/silver.py`:
  - Cada `Check` es una expresión SQL que es verdadera para las filas que **fallan**.
  - Severidad `error`: frena la tarea **sin escribir nada**, para no publicar un dato malo.
  - Severidad `warn`: solo se registra.
  - Siempre incluir un control de clave única.
  - Todos los resultados van a `silver.dq_results`, con `_batch_id`.

  Si una segunda tabla necesita esta lógica, proponé moverla a un módulo común (p. ej. `src/tpi_vuelos/quality.py`) en lugar de copiarla.
- Escritura por rango de fechas: `mode("overwrite")` con `replaceWhere` sobre el rango de la corrida. Así se puede reprocesar un mes sin tocar el resto. Spark Connect no acepta `errorifexists`.
- Las filas que no pasan las reglas de negocio se separan con su motivo (una tabla de cuarentena o una columna de motivo). Nunca se descartan en silencio: Gold B tiene que poder informar cuántas filas se excluyeron y por qué.

### Gold: productos para la consigna

- **Gold A (estrella):**
  - `fact_flights` con un vuelo programado por fila, **incluidos los cancelados y desviados**.
  - Dimensiones de fecha, aerolínea, aeropuerto (con dos roles: origen y destino) y clima en la salida.
  - Todo vuelo se tiene que poder unir con cada dimensión. Si falta el dato, se usa un miembro "desconocido" o "Sin dato".
  - Las 3 consultas SQL usan solo hechos y dimensiones.
  - Comentarios en Unity Catalog y permiso de lectura sobre `gold` para la cátedra.
- **Gold B (`ml_flight_delay_training`):**
  - Una fila por vuelo completado (ni cancelado ni desviado) con clima en el origen.
  - Variable objetivo: llegada con 15 minutos o más de retraso.
  - Partición train / validation / test **por fecha, nunca al azar**.
  - Diccionario de datos cargado en Unity Catalog (nombre, tipo, descripción, origen y momento en que se conoce cada columna).
  - Registro de cuántas filas entran, cuántas se excluyen y por qué.

## Reglas propias de este TP (fáciles de olvidar)

- **Clima solo para el top 50.** La consigna pide clima solo para los 50 aeropuertos de origen con más vuelos. Las tablas del clima tienen 322 aeropuertos, pero en Gold se cruza solo con `silver.weather_airports.rank <= 50`. Los demás vuelos quedan con el clima en nulo: en Gold A se conservan ("Sin dato") y en Gold B se excluyen.
- **Hora del cruce vuelo-clima:** se usa el aeropuerto de origen y la hora local de salida programada **redondeada hacia abajo** (14:35 → 14:00), contra `silver.weather_hourly.weather_ts_local`.
  - Lluvia y nieve son el acumulado de la hora anterior, así que ese dato ya ocurrió antes de la salida.
  - El horario de salida de `flights.csv` es HHMM en hora local del reloj, y `2400` significa medianoche: tratarlo explícitamente.
  - Ver D7 en `docs/decisiones.md`: Open-Meteo no usa horario de verano, y Silver del clima ya lo corrige.
- **Octubre 2015:** en `flights.csv`, sus 486.165 vuelos traen códigos numéricos del BTS en vez de IATA. Se resuelve en Silver de vuelos: o se traducen a IATA, o quedan en cuarentena con su motivo. Las dos opciones se anotan en `docs/decisiones.md`. Sin traducir, Gold A pierde un mes y la partición de validación de Gold B queda casi vacía.
- **Sin fuga de información en Gold B.** Ninguna predictora puede contener información posterior a la salida programada, ni derivar de una columna que la tenga. No pueden ser predictoras:
  - `DEPARTURE_TIME`, `DEPARTURE_DELAY`, `TAXI_OUT`, `WHEELS_OFF`, `ELAPSED_TIME`, `AIR_TIME`, `WHEELS_ON`, `TAXI_IN`, `ARRIVAL_TIME`, `ARRIVAL_DELAY`;
  - `DIVERTED`, `CANCELLED`, `CANCELLATION_REASON`;
  - las 5 causas de demora (`*_DELAY`).

  Las variables históricas (por ejemplo, la tasa de demoras de la aerolínea) se calculan solo con días **anteriores** al vuelo.

## Checklist antes de dar una tabla por terminada

- [ ] Grano, clave y columnas explicados y aprobados por quien pidió la tarea.
- [ ] Módulo en `src/tpi_vuelos/`, tarea en `tasks/` y entrada en `jobs/`.
- [ ] Parámetros en `config/base.toml`, sin valores fijos en el código.
- [ ] Bronze con linaje e `ingestion_errors`; Silver con controles en `dq_results`.
- [ ] Re-ejecutable sin duplicar: MERGE o `replaceWhere`. Correrla dos veces da el mismo resultado.
- [ ] Comentarios de tabla y columnas en Unity Catalog.
- [ ] Tests nuevos, y `python -m pytest` pasa completo.
- [ ] Decisión nueva en `docs/decisiones.md` con qué se hizo, las alternativas y por qué.
- [ ] `--dry-run` probado antes de gastar crédito; nada de cómputo prendido sin uso.
- [ ] Fila actualizada en la tabla "Estado" del `README.md`.
