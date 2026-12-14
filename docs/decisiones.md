# Decisiones de diseño

Registro de las decisiones del pipeline y su justificación, como base para el informe.
Cada decisión dice **qué** se hizo, **qué alternativas** se consideraron y **por qué** se eligió.

---

## F2 · Clima (Open-Meteo)

### Resumen de lo construido

| Capa | Tabla | Grano | Filas (2015) |
|---|---|---|---|
| Silver | `silver.weather_airports` | un aeropuerto | 322 |
| Bronze | `bronze.weather_raw` | un aeropuerto × un mes (JSON crudo) | 3.864 |
| Bronze | `bronze.ingestion_errors` | una llamada fallida | 0 (no se creó) |
| Silver | `silver.weather_hourly` | un aeropuerto × una hora del reloj local | 2.820.414 |
| Silver | `silver.dq_results` | un control de calidad × una corrida | — |

Orden de las tareas: `weather_airports` → `bronze_weather` → `silver_weather` (→ Gold).
Código en `src/tpi_vuelos/weather/`, tareas en `src/tpi_vuelos/tasks/`, parámetros en `config/base.toml`.

---

### D1. Fuente: archivo histórico de Open-Meteo (ERA5)

- **Decisión:** usar `archive-api.open-meteo.com/v1/archive`, con datos **horarios**.
- **Por qué:** es gratuita, sin API key, cubre 2015 completo y da datos hora por hora, que es el grano que necesitamos para cruzar con la hora de salida de cada vuelo.
- **Limitación a declarar:** es un **dato modelado** (reanálisis ERA5, grilla de ~25 km), no la medición de la estación del aeropuerto. La API devuelve el punto de grilla más cercano a las coordenadas pedidas. Es una buena aproximación del clima de la zona, no el valor exacto de la pista.

### D2. Variables pedidas

`temperature_2m` (°C), `precipitation` (mm), `snowfall` (cm), `wind_speed_10m` (km/h), `wind_gusts_10m` (km/h), `cloud_cover` (%).

- **Por qué:** son las condiciones que plausiblemente afectan las demoras (lluvia, nieve, viento, ráfagas, nubosidad/visibilidad, frío extremo) y alcanzan para armar categorías de clima en Gold.
- **Semántica temporal** (importa para evitar *leakage*):
  - temperatura, viento y nubosidad son **instantáneos** a la hora indicada;
  - lluvia y nieve son el **acumulado de la hora anterior**;
  - las ráfagas son el **máximo de la hora anterior**.

  Por eso cada vuelo toma el clima de su hora de salida **redondeada hacia abajo** (un vuelo de las 14:35 usa el registro de las 14:00): todo ese dato ya ocurrió antes de la salida.

### D3. Qué aeropuertos: los 50 de origen con más vuelos

- **Consigna:** "el clima se pide **solo para los 50 aeropuertos de origen con más vuelos**. Los vuelos de otros orígenes siguen en el pipeline, sin variables de clima." El motivo es acotar llamadas y costo.
- **Decisión:** el pipeline trabaja con el **top 50**, que cubre el 81 % de los vuelos con código IATA. Es el valor por defecto en `config/base.toml` (`top_n_origin_airports = 50`), así que el Job corre con 50. En Gold, el clima se cruza **solo para esos 50** (`silver.weather_airports.rank <= 50`).
- **Vuelos de los otros orígenes:** siguen en el pipeline, con las variables de clima en nulo. Cómo se tratan en cada tabla Gold se decide y justifica allí.
- **Parámetro:** `--top-n` acepta un número N (los N con más vuelos) o `all` (todos los que tengan coordenadas). Ampliar o achicar el universo es cambiar un valor, sin tocar código.
- **Nota sobre la carga de 2015:** durante el desarrollo, la carga se corrió con `--top-n all` (322 aeropuertos) para probar que el pipeline escala, respetando los límites de la API (ver D5). Por eso Bronze y Silver del clima tienen los 322. No cambia el resultado del top 50: el ranking es el mismo y Gold filtra por `rank`.
- **Alternativa descartada, *por ciudad*:** agrupar los aeropuertos de una misma ciudad. El clima se pide por coordenadas y cada aeropuerto tiene las suyas; el análisis por ciudad puede hacerse después en Gold agregando.
- **Ranking:** se cuentan los vuelos por `ORIGIN_AIRPORT` en `bronze.flights`. Los empates se resuelven por código para que el resultado sea reproducible.

### D4. Coordenadas faltantes (ECP, PBG, UST)

- **Problema:** `airports.csv` no trae latitud/longitud para 3 de los 322 aeropuertos. Ninguno está en el top 50 (puestos 129, 303 y 313): solo importa al correr con `all`.
- **Decisión:** completarlas desde **OurAirports**, declaradas en `config/base.toml` (`[airport_coordinate_overrides]`) **con la URL de la fuente**.
- **Reglas:** un override **solo completa** coordenadas faltantes o inválidas, nunca pisa un dato de la fuente. La columna `coordinates_source` de `silver.weather_airports` indica de dónde salió cada coordenada (trazabilidad).
- **Alternativa descartada:** dejarlos sin clima. Con `all` el código igual los saltea y lo informa si no tienen coordenadas; con un N fijo falla, para no entregar menos aeropuertos de los pedidos sin avisar.

### D5. Cuidado de los límites de la API

Límites del plan gratuito: 600 por minuto, 5.000 por hora, 10.000 por día (medidos en "peso" de llamada).

- **Una llamada = 10 aeropuertos × 1 mes.** Para 322 aeropuertos y 4 meses son 132 llamadas, con peso estimado ~2.800.
- **Fórmula de peso conservadora:** `n_ubicaciones × max(1, días/14) × max(1, variables/10)`, que nunca subestima el costo.
- **Límites propios por debajo de los de la API:** 500 por minuto, 4.000 por hora, 8.000 de presupuesto diario. Antes de llamar, la tarea calcula el plan y **se niega a correr** si supera el presupuesto diario, sugiriendo partir el rango de fechas.
- **Carga de 2015 en 3 tandas de 4 meses**, separadas por al menos 1 hora (el limitador cuenta solo la corrida en curso, no las anteriores).
- **Reintentos** ante 429, errores 5xx y cortes de red, respetando `Retry-After` y con espera creciente.
- **`--dry-run`:** muestra el plan (llamadas y peso) sin llamar a la API ni escribir.

### D6. Bronze: el JSON tal cual, una fila por aeropuerto y mes

- **Decisión:** `bronze.weather_raw` guarda la respuesta de la API **sin transformar** (JSON como texto), con las columnas de linaje comunes al proyecto (`_source`, `_source_file`, `_batch_id`, `_ingested_at`).
- **Por qué:** si mañana cambia la lógica de Silver, se reprocesa desde Bronze **sin volver a llamar a la API**. Los datos son históricos y no cambian, así que se bajan una sola vez.
- **Re-ejecutable sin duplicar:** se escribe con `MERGE` por la clave (`iata_code`, `period_start`, `period_end`). Antes de llamar, la tarea **saltea los aeropuerto-mes ya cargados**; `--force-reload` obliga a pedirlos de nuevo.
- **Tolerante a cortes:** guarda cada 5 llamadas; si la corrida se interrumpe, lo traído no se pierde y la siguiente completa solo lo que falta.
- **Errores:** las llamadas que fallan tras los reintentos se registran en `bronze.ingestion_errors` con el motivo, y la tarea termina con error para que el Job lo muestre (y se pueda hacer *repair run*).

### D7. Silver: conversión a la hora del reloj local

Esta es la decisión más delicada del clima.

- **Problema:** con `timezone=auto`, Open-Meteo devuelve las horas con un **desfase fijo** (`utc_offset_seconds`) **sin horario de verano**. Verificado: Atlanta figura con −5 h (−18000 s) en julio, cuando en realidad está en −4 h, y el 8/3/2015 aparece la hora 02:00, que en el reloj no existió.
  En cambio, los horarios de los vuelos están en **hora local del reloj** (con horario de verano). Cruzarlos directo dejaría el clima corrido 1 hora durante ~8 meses del año.
- **Decisión:** convertir hora de la API → **UTC** (restando el desfase fijo) → **hora del reloj** con la zona horaria IANA del aeropuerto (`convert_timezone`). Se guardan las dos: `weather_ts_utc` y `weather_ts_local`.
- **Casos borde:**
  - **8 de marzo** (se adelanta el reloj): ese día tiene **23 horas** en los aeropuertos con horario de verano.
  - **1 de noviembre** (se atrasa el reloj): la 01:00 aparece **dos veces**; se conserva la primera (por UTC) para que la clave aeropuerto + hora local sea única.
  - **16 aeropuertos sin horario de verano** (Arizona, Hawái, Puerto Rico, Islas Vírgenes, Guam): tienen 24 horas todos los días.
- **Autoverificación:** antes de procesar, la tarea compara la conversión de Spark contra una implementación de referencia en Python (`zoneinfo`) en 9 casos fijos (invierno, verano, los dos cambios de hora, Phoenix, Honolulu, cambio de mes). Si alguno no coincide, **no escribe nada**.
- **Comprobación del resultado:** 322 × 365 × 24 = 2.820.720, menos 306 aeropuertos que pierden una hora el 8/3 = **2.820.414**, exactamente las filas obtenidas.
- **Alternativa descartada:** unir por la hora de la API sin corregir. Más simple, pero introduce un error sistemático de 1 hora en la mayor parte del año.

### D8. Silver: re-ejecutable por rango de fechas

- **Decisión:** `silver_weather` recibe `--start-date` / `--end-date` y **reemplaza solo ese rango** en la tabla (`replaceWhere`).
- **Por qué:** permite reprocesar un mes sin tocar el resto y volver a correr sin duplicar. Si hay dos versiones del mismo aeropuerto-hora en Bronze, se usa la ingestada más recientemente.
- Para que los bordes del rango queden bien después de convertir la hora, se lee de Bronze un día de margen a cada lado y luego se filtra por fecha local.

### D9. Controles de calidad

Cada corrida de Silver evalúa estos controles y guarda el resultado en `silver.dq_results`:

| Control | Severidad |
|---|---|
| Hora convertida (UTC y local no nulas) | error |
| Zona horaria presente | error |
| Temperatura entre −60 y 60 °C | error |
| Precipitación no negativa | error |
| Nieve no negativa | error |
| Viento y ráfagas no negativos | error |
| Nubosidad entre 0 y 100 % | error |
| Clave única (aeropuerto, hora local) | error |
| Variables sin nulos | warn |
| Días con 23 o 24 horas | warn |

- **error:** si falla, la tarea se detiene **sin escribir** Silver (no se publica un dato malo).
- **warn:** se registra pero no frena (un nulo aislado no invalida el resto).
- **Resultado 2015:** 0 fallas en los 10 controles sobre 2.820.414 filas.

### D10. Octubre fuera del cruce, por ahora

- **Problema:** en `flights.csv`, los vuelos de **octubre 2015** traen los aeropuertos con **códigos numéricos del BTS** en lugar de IATA (306 códigos de origen, 486.165 vuelos).
- **Decisión:** por ahora se dejan afuera del cálculo de aeropuertos. El clima de octubre **sí está cargado** para los 322 aeropuertos, así que si más adelante se traducen los códigos (tabla de equivalencias del BTS), esos vuelos se pueden cruzar sin volver a llamar a la API.

### D11. Configuración separada del código

- Todo lo que puede cambiar (catálogo, esquemas, rango de fechas, cantidad de aeropuertos, variables, límites, reintentos, overrides de coordenadas) está en `config/base.toml`.
- Las tareas aceptan parámetros que **pisan** la config, para que el Job de Databricks los pase (por ejemplo, `--catalog`, `--start-date`, `--batch-id {{job.run_id}}`).
- Una clave de config mal escrita en un override **da error**, en vez de ignorarse en silencio.

### D12. Reutilización con otros años

Como todo está parametrizado por fechas, la parte de clima sirve para cualquier período disponible en Open-Meteo (desde 1940 hasta unos días atrás) cambiando solo `--start-date` / `--end-date`. Para datos de vuelos actuales habría que reemplazar la fuente F1 por las descargas mensuales del BTS (otras columnas, pero ya con códigos IATA), que quedan fuera del alcance de este TP.

---

## Pendiente

- Cruce de clima con vuelos en Gold (aeropuerto de origen + hora de salida redondeada hacia abajo) cuando exista `silver.flights`.
- Categorías de clima para Gold (lluvia, nieve, viento fuerte).
- Visualización (dashboard de Databricks o Power BI): a decidir por el grupo.
