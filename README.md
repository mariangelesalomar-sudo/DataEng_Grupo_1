# TPI Data Engineering · Vuelos domésticos EE.UU. 2015 (Grupo 1)

Pipeline Medallion en Azure Databricks que integra los vuelos de 2015 (Kaggle, CSV) con el clima horario
(Open-Meteo, API REST) y los feriados (Nager.Date, API REST, opcional), y publica dos productos Gold:

- **Gold A**: modelo estrella (`fact_flights` + dimensiones) para analizar cuándo, dónde y con qué clima se retrasan los vuelos.
- **Gold B**: `ml_flight_delay_training`, dataset para predecir si un vuelo llega con 15 min o más de retraso.

Todo corre desde un Job de Lakeflow Jobs que ejecuta el código de este repositorio.

## Arquitectura

```mermaid
flowchart LR
  subgraph Fuentes
    K[Kaggle CSV<br/>flights / airlines / airports]
    OM[Open-Meteo<br/>Historical API]
    NG[Nager.Date<br/>feriados]
  end
  subgraph Bronze
    BF[flights / airlines / airports]
    BW[weather_raw]
    BH[holidays_raw]
    BE[ingestion_errors · load_log]
  end
  subgraph Silver
    SF[flights + flights_quarantine]
    SR[airlines · airports]
    SW[weather_hourly]
    SH[holidays]
    DQ[dq_results]
  end
  subgraph Gold
    STAR[fact_flights + dim_date / dim_airline / dim_airport / dim_weather]
    ML[ml_flight_delay_training + diccionario + ml_population_log]
  end
  K -- Auto Loader --> BF
  OM -- requests + cuota --> BW
  NG --> BH
  BF --> SF & SR
  BW --> SW
  BH --> SH
  SF & SR & SW & SH --> STAR & ML
```

**DAG del Job** ([resources/tpi_vuelos_job.yml](resources/tpi_vuelos_job.yml)):

```
setup ─┬─ bronze_flights ───────────────────────┐
       ├─ bronze_airlines ─┐                    │
       ├─ bronze_airports ─┴─ silver_reference ─┴─ silver_flights ─ bronze_weather ─ silver_weather ─┐
       └─ bronze_holidays ─ silver_holidays ──────────────────────────────────────────────────────────┤
                                                              gold_star_schema ─ gold_analytics  ◄───┤
                                                              gold_ml_training                   ◄───┘
```

El clima depende de `silver_flights` porque el universo de aeropuertos (los 50 orígenes con más vuelos) se calcula sobre los vuelos ya validados.

## Estructura del repositorio

```
conf/pipeline.toml          Configuración (variables de clima, umbrales, cortes de partición, límites de API)
databricks.yml              Asset Bundle: variables y entornos (dev / prod)
resources/                  Definición del Job (tareas, dependencias, reintentos, trigger, tags)
notebooks/                  Puntos de entrada delgados, uno por tarea, organizados por capa
src/flights_pipeline/
  config.py                 Parámetros del Job + defaults
  setup.py                  Catálogo, esquemas, volumen, permisos
  common/                   Escritura Delta idempotente, auditoría, controles de calidad
  sources/                  Clientes HTTP de Open-Meteo y Nager.Date (sin Spark)
  bronze/ silver/ gold/     Lógica de cada capa
sql/analytics/              Las 3 consultas de negocio sobre el modelo estrella
tests/                      Pruebas unitarias (pytest; las de Spark corren con PySpark local)
docs/                       Guía de infraestructura
```

## Cómo desplegar y ejecutar

1. **Infraestructura** (una vez): Resource Group, Databricks, ADLS Gen2, Access Connector, Storage Credential y External Location. Ver [docs/infraestructura.md](docs/infraestructura.md).
2. **Git folder**: en el workspace, *Workspace → Create → Git folder* con la URL de este repo. Sirve para desarrollar; el Job no usa esa copia sino que clona la rama configurada (`git_source`) en cada corrida.
3. **Desplegar el Job** (Databricks CLI ≥ 0.230):
   ```bash
   databricks auth login --host https://adb-7405617241805135.15.azuredatabricks.net
   databricks bundle deploy -t dev \
     --var notification_email=<mail> \
     --var catalog_managed_location=abfss://<container>@<cuenta>.dfs.core.windows.net/grupo1 \
     --var gold_reader=<usuario-o-grupo-de-la-catedra>
   ```
4. **Primera corrida**: ejecutar solo la tarea `setup` (crea catálogo, esquemas y el volumen `bronze.landing`).
5. **Subir los CSV de Kaggle** (descarga manual, CC0) al volumen, uno por carpeta:
   `/Volumes/<catalogo>/bronze/landing/kaggle/flights/flights.csv`, `.../airlines/airlines.csv`, `.../airports/airports.csv`.
6. **Correr el Job completo**: `databricks bundle run -t dev tpi_vuelos_pipeline`.

### Parámetros del Job

| Parámetro | Default | Para qué |
|---|---|---|
| `catalog` | `grupo1_vuelos_dev` | Entorno: el mismo Job corre contra otro catálogo |
| `start_date` / `end_date` | 2015-01-01 / 2015-12-31 | Rango a procesar en Silver y Gold y a pedir a la API |
| `top_n_airports` | 50 | Universo de aeropuertos con clima |
| `force_reload` | false | Volver a pedir clima ya descargado |
| `fail_at_task` | vacío | Nombre de una tarea que debe fallar (demo de *repair run*) |

**Demo de repair run**: correr con `fail_at_task=silver_weather` → falla esa tarea y se saltean las que dependen de ella → *Repair run* con `fail_at_task` vacío → se re-ejecutan solo `silver_weather` y sus dependientes.

### Pruebas

```bash
pip install -r requirements-dev.txt   # Python 3.11+, Java 8/11/17
pytest
```

También corren en GitHub Actions en cada push ([.github/workflows/tests.yml](.github/workflows/tests.yml)).

## Decisiones

### Bronze

| Decisión | Elegido | Por qué / alternativa descartada |
|---|---|---|
| Ingesta de CSV | Auto Loader con `availableNow`, todo como string | El checkpoint evita re-cargar archivos (re-ejecución segura) y lo que no encaja queda en `_rescued_data`. `COPY INTO` también serviría; `spark.read` + overwrite pierde la incrementalidad |
| Trazabilidad | `_source_file`, `_ingested_at`, `_batch_id` (= run_id del Job) + `bronze.load_log` | Responde de dónde, cuándo y en qué lote |
| Lo que no se pudo ingerir | `bronze.ingestion_errors` (filas rescatadas, errores de API, aeropuertos sin coordenadas) | Una sola tabla para auditar todas las fuentes |
| Unidad de pedido a Open-Meteo | (grupo de 10 aeropuertos, mes) | Si una llamada falla, se reintenta solo ese mes; un re-run no gasta cuota en lo ya bajado |
| Cuota de la API | Peso estimado antes de llamar; tope por corrida (4.000) y por minuto (500); backoff ante 429 | La fórmula del blog se usa como cota superior con `max(1, ·)` por factor: 50 aeropuertos × 1 año ≈ 1.300 de 10.000 diarias |
| Crudo de la API | JSON completo en el volumen + `bronze.weather_raw` (una fila por aeropuerto y mes) | Permite reprocesar sin volver a llamar |

### Silver

| Decisión | Elegido | Por qué |
|---|---|---|
| Clave de vuelo | (fecha, aerolínea, nº de vuelo, origen, salida programada) + `flight_id` = xxhash64 | Determinística: re-procesar da los mismos IDs |
| Octubre 2015 | Los vuelos con códigos numéricos de aeropuerto van a `silver.flights_quarantine` | No se pueden unir con aeropuertos ni clima. **Pendiente de decidir en grupo**: mapearlos con la tabla `L_AIRPORT_ID` del BTS (fuente extra) |
| Hora del clima | Registro HH:00 de la hora local de salida programada | `precipitation`/`snowfall` del registro de las 14:00 suman 13–14 h: para una salida a las 14:35 es la última hora completa, sin mirar al futuro |
| Zona horaria | Hora local (`timezone=auto`) como `TIMESTAMP_NTZ` | Los horarios de flights.csv son locales del aeropuerto |
| Calidad | Controles declarativos → `silver.dq_results`; los `error` detienen el Job | Ej.: claves únicas, aerolínea existente, rangos físicos del clima, día de la semana coherente |
| Re-ejecución | `replaceWhere` por rango de fechas | Reprocesar un mes no toca el resto ni duplica |

### Gold A · modelo estrella

- **Grano**: un vuelo programado (incluye cancelados y desviados, con indicadores).
- **Claves**: subrogadas determinísticas (xxhash64 de la clave natural); `-1` = miembro desconocido en cada dimensión → integridad referencial total (verificada en cada corrida).
- **Dimensiones**: `dim_date` (con feriados), `dim_airline`, `dim_airport` (rol origen y destino), `dim_weather` (dimensión *junk* de categorías: precipitación, viento, temperatura, nieve).
- **Categorías de clima** (umbrales en `conf/pipeline.toml`): precipitación 0 / <2,5 / <7,6 / ≥7,6 mm/h; viento <20 / <40 / ≥40 km/h.
- **Vuelos sin clima** (orígenes fuera del top 50): quedan en la tabla de hechos con `weather_key = -1` ("Sin dato"); las medidas numéricas de clima quedan nulas.

### Gold B · dataset de ML

- **Población**: vuelos completados con clima en el origen. Las exclusiones y sus motivos se cuentan en `gold.ml_population_log`.
- **Predictoras**: calendario, ruta y programación, clima en el origen a la hora de salida y tasas históricas de demora (aerolínea, origen, ruta) en los 28 días **anteriores** al día del vuelo.
- **Fuga de información**: ninguna columna de operación real, estado final o causas de retraso; hay un test que lo verifica.
- **Partición temporal**: train < 2015-09-01 ≤ validation < 2015-11-01 ≤ test. Como octubre está en cuarentena, validación es en la práctica septiembre.
- **Desbalance**: se conserva la distribución real (la tasa de positivos por partición queda en `ml_population_log`); se maneja al entrenar, con pesos de clase calculados sobre train.
- **Nulos**: las históricas son nulas sin historia previa (primeros días de enero); se dejan nulas y documentadas.
- **Supuesto declarado**: pronóstico perfecto del clima en la hora de salida (son datos de reanálisis).

### Job

- **Cómputo**: serverless con `performance_target: STANDARD` (sin costo de clusters ociosos, arranque rápido; no hace falta runtime de ML).
- **Reintentos**: 3 con 5 min de espera en `bronze_weather` (cuota de la API); 1–2 en el resto. Límite de tiempo por tarea y 3 h por corrida; aviso por mail si supera 90 min o falla.
- **Trigger**: *file arrival* sobre `landing/kaggle/` (pausado en dev, activo en prod): el pipeline corre cuando llega un archivo nuevo.
- **Costos**: tags `proyecto`, `equipo`, `entorno`, `materia` en el Job.

## Pendientes

- [ ] Crear la infraestructura en Azure y el catálogo (ver [docs/infraestructura.md](docs/infraestructura.md)).
- [ ] Confirmar que el workspace tiene serverless para Jobs; si no, agregar un `job_cluster` en el YAML.
- [ ] Decidir el tratamiento de octubre (cuarentena vs. mapeo BTS).
- [ ] Definir el usuario o grupo de la cátedra (`gold_reader`).
- [ ] Opcional: modelo base con MLflow (requiere cluster clásico con runtime ML).

## Atribución

- Vuelos: U.S. Department of Transportation, *2015 Flight Delays and Cancellations* (Kaggle, CC0).
- Clima: Zippenfenig, P. (2023). *Open-Meteo.com Weather API* [Computer software]. Zenodo. Datos ERA5: Copernicus Climate Change Service (C3S).
- Feriados: Nager.Date.
