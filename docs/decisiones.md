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
- **Actualización:** Silver de vuelos traduce los códigos (ver **D15**). Octubre entra al cruce con el clima como cualquier otro mes. El ranking de aeropuertos se puede recalcular sobre `silver.flights`, aunque el top 50 no debería cambiar.

### D11. Configuración separada del código

- Todo lo que puede cambiar (catálogo, esquemas, rango de fechas, cantidad de aeropuertos, variables, límites, reintentos, overrides de coordenadas) está en `config/base.toml`.
- Las tareas aceptan parámetros que **pisan** la config, para que el Job de Databricks los pase (por ejemplo, `--catalog`, `--start-date`, `--batch-id {{job.run_id}}`).
- Una clave de config mal escrita en un override **da error**, en vez de ignorarse en silencio.

### D12. Reutilización con otros años

Como todo está parametrizado por fechas, la parte de clima sirve para cualquier período disponible en Open-Meteo (desde 1940 hasta unos días atrás) cambiando solo `--start-date` / `--end-date`. Para datos de vuelos actuales habría que reemplazar la fuente F1 por las descargas mensuales del BTS (otras columnas, pero ya con códigos IATA), que quedan fuera del alcance de este TP.

---

## F1 · Vuelos (Silver)

### Resumen de lo construido

| Capa | Tabla | Grano | Filas (2015) |
|---|---|---|---|
| Silver | `silver.flights` | un vuelo programado | 5.817.981 |
| Silver | `silver.flights_quarantine` | un vuelo que no pasó las reglas, con el motivo | 1.098 |
| Silver | `silver.airport_code_map` | un código BTS de octubre y su traducción | 307 |
| Silver | `silver.dq_results` | un control de calidad × una corrida | — |

Las cifras salen de ejecutar la transformación sobre los 5.819.079 vuelos reales con Spark local, antes de correrla en Databricks.
Código en `src/tpi_vuelos/flights/silver.py`, tarea en `src/tpi_vuelos/tasks/silver_flights.py`, parámetros en `config/base.toml` (`[flights]`).

### D13. Grano y clave de `silver.flights`

- **Grano:** un vuelo programado de 2015, **incluidos los cancelados y desviados**. Gold A los necesita: la consigna pide que `fact_flights` los incluya. Gold B los excluye después.
- **Clave de negocio:** fecha, aerolínea, número de vuelo, aeropuerto de origen y salida programada. Un mismo número de vuelo puede salir más de una vez por día (escalas o vuelos de ida y vuelta), por eso entran el origen y la hora.
- **`flight_id`:** clave subrogada determinística (`xxhash64` de la clave de negocio). Re-procesar da el mismo id, así Gold no pierde la referencia.
- **Alternativa descartada:** un id secuencial (`monotonically_increasing_id`). Cambia en cada corrida y rompe la re-ejecución sin duplicar.

### D14. Hora de salida programada para el cruce con el clima

- **Dato de origen:** `SCHEDULED_DEPARTURE` es HHMM en hora del **reloj** del aeropuerto de origen, sin ceros a la izquierda (`5` = 00:05).
- **Decisión:** `scheduled_departure_local` = fecha + hora (`TIMESTAMP_NTZ`, sin zona horaria, igual que `weather_ts_local`). `scheduled_departure_hour_local` la redondea **hacia abajo** a la hora: es la clave de unión con `silver.weather_hourly.weather_ts_local` (D2 y D7).
- **2400:** si aparece, es la medianoche del día siguiente. En 2015 no hay ninguno, pero el código lo contempla y tiene test.
- **Validación:** la conversión de Spark se prueba con un Spark local sobre casos conocidos (`tests/test_flights_silver_spark.py`) y contra la versión de referencia en Python (`scheduled_departure_local`).

### D15. Octubre: traducción de los códigos BTS a IATA

- **Problema:** en octubre de 2015, `flights.csv` trae los aeropuertos como códigos numéricos del BTS (307 códigos, 486.165 vuelos). Sin traducirlos, Gold A pierde un mes entero y la partición de validación de Gold B queda casi vacía.
- **Decisión:** inferir la traducción **con los mismos datos**. Un vuelo regular se repite mes a mes con la misma **aerolínea, número de vuelo, hora de salida programada y distancia**. Para cada firma de vuelo se toma el par (origen, destino) IATA de septiembre y noviembre, y cada código BTS de octubre "vota" por el IATA que le corresponde.
- **Reglas para aceptar una traducción** (`config/base.toml`):
  - al menos **5 vuelos** de evidencia;
  - al menos **90 %** de los votos coinciden en el mismo IATA;
  - el IATA no puede quedar asignado a **dos códigos BTS** distintos. Si pasa, ninguno se traduce: preferimos no traducir antes que traducir mal.
- **Resultado 2015:**
  - **300 de 307 códigos traducidos**. El menor acuerdo entre los traducidos es 99 %, y ningún IATA quedó repetido.
  - **485.068 de 486.165 vuelos de octubre recuperados (99,8 %)**.
  - 7 códigos sin ningún vuelo equivalente en la referencia: 1.097 vuelos que van a cuarentena (`untranslated_airport_code`).
- **Trazabilidad:** `silver.airport_code_map` guarda cada código con su traducción, su estado y la evidencia (vuelos que lo respaldan y porcentaje de acuerdo). `origin_airport_raw` y `destination_airport_raw` conservan el código original, y `airport_codes_translated` marca las filas traducidas.
- **Alternativas descartadas:**
  - *Dejar octubre afuera:* pierde el 8 % de los vuelos y un mes completo del análisis.
  - *Tabla oficial de equivalencias del BTS (`L_AIRPORT_ID`):* sería una cuarta fuente externa, con su propia descarga y licencia. La inferencia usa solo F1 y queda verificada con números.

### D16. Clave repetida: un solo caso en 2015

- **Problema:** el AA 803 del 29/8/2015 (St. Thomas → San Juan, 14:35) aparece dos veces con la misma clave: una cancelada y otra operada.
- **Decisión:** se conserva el vuelo **no cancelado** (y, a igualdad, el no desviado). El otro va a `silver.flights_quarantine` como `duplicate_key`. La regla es general y determinística, no un parche para este caso.
- **Por qué:** el vuelo operado tiene horarios y demora reales; el cancelado probablemente es un registro previo del mismo vuelo.

### D17. Cuarentena en vez de descartar

- Las filas que no se pueden usar **no se borran**: van a `silver.flights_quarantine` con el motivo en `_quarantine_reason`. Los motivos posibles son `invalid_date`, `missing_airline`, `missing_flight_number`, `invalid_scheduled_departure`, `untranslated_airport_code` y `duplicate_key`.
- **Por qué:** Gold B tiene que informar cuántas filas entran y cuántas se excluyen, y por qué. La cuarentena es la primera parte de ese registro. Además, si cambia una regla, se puede revisar qué quedó afuera.
- **Resultado 2015:** 1.098 filas (1.097 por códigos sin traducir y 1 duplicada).

### D18. Controles de calidad de vuelos

Se evalúan sobre las filas válidas y se guardan en `silver.dq_results` (mismo formato que el clima, D9). La lógica común está en `src/tpi_vuelos/quality.py` y la comparten el clima y los vuelos.

| Control | Severidad | Resultado 2015 |
|---|---|---|
| Clave única | error | 0 |
| La aerolínea existe en `airlines.csv` | error | 0 |
| Distancia positiva | error | 0 |
| Salida programada presente | error | 0 |
| Origen existe en `airports.csv` | warn | 0 |
| Destino existe en `airports.csv` | warn | 0 |
| Día de la semana coherente con la fecha | warn | 0 |
| Duración programada positiva | warn | 6 (sin dato) |
| Vuelo completado con demora de llegada | warn | 0 |
| Cancelado sin hora de llegada | warn | 0 |
| Matrícula del avión presente | warn | 14.720 (sin dato) |
| Filas en cuarentena | warn | 1.098 |

- La demora de llegada falta en 105.071 vuelos: son exactamente los cancelados (89.884) más los desviados (15.187). Por eso `is_arrival_delayed_15` es nulo para ellos.
- Las columnas de operación real, estado final y causas de demora se conservan en silver porque Gold A las necesita. **No pueden ser predictoras en Gold B**: describen lo que pasó después de la salida programada.

---

## F1 · Vuelos (Bronze)

### D19. Bronze de vuelos: los CSV tal cual, reemplazo completo y registro de errores

- **Qué:** `src/tpi_vuelos/flights/bronze.py` (tarea `jobs/bronze_flights.py`) reemplaza al notebook `Notebooks/Exploracion_bronze.ipynb` y genera **las mismas tablas con las mismas columnas**: `bronze.airlines`, `bronze.airports` y `bronze.flights`, con las columnas del CSV como texto más el linaje (`_source = F1-kaggle-2015-flights`, `_source_file` = ruta en el volumen, `_batch_id`, `_ingested_at`). Silver y `weather_airports` las leen sin cambios. Lo único distinto es `_batch_id`: ahora es el `{{job.run_id}}` del Job (o `manual-…`), igual que en el clima.
- **Re-ejecución:** cada tabla se **reemplaza completa**. Los archivos son estáticos y no tienen un rango de fechas que convenga cargar por partes; MERGE no aporta nada (no hay altas parciales) y costaría más. Correrla dos veces da el mismo resultado.
- **Encabezado:** se compara con el esperado (el contrato con silver, en el código). Si falta, sobra o cambia de orden una columna, el archivo **no se carga** y su tabla queda como estaba. No se infiere el esquema: se lee con un esquema fijo, todo texto.
- **Errores en `bronze.ingestion_errors`** (la misma tabla del clima; el esquema y la escritura pasaron a `src/tpi_vuelos/bronze/errors.py`, común a las dos fuentes):

  | `error_type` | Cuándo | Qué pasa con la tabla |
  |---|---|---|
  | `file_unreadable` | el archivo no existe o no se puede leer | no se toca |
  | `unexpected_header` | el encabezado no coincide | no se toca |
  | `malformed_row` | una fila con otra cantidad de campos (modo `PERMISSIVE` de Spark); el `payload` lleva la línea cruda | se carga sin esa fila, si no se supera el umbral |
  | `too_many_bad_rows` | más filas mal formadas que `flights.max_bad_rows` | no se toca |

  Si algún archivo no se cargó, la tarea **termina en error** para que el Job lo muestre y se pueda hacer una repair run.
- **Umbral `max_bad_rows` (config, por defecto 0):** con 0, una sola fila mal formada frena la carga de ese archivo. Alternativas: (a) cargar siempre las filas buenas y fallar igual, que deja el Job siempre en rojo si el archivo trae un defecto permanente; (b) ignorar las filas malas en silencio, que la consigna no permite. El umbral permite decidir, con el error ya registrado, tolerar unas pocas filas sin tocar el código (`--max-bad-rows`). Cuando se supera, **no se reemplaza** una tabla buena por una incompleta.
- **Detalle de Spark:** si una consulta sobre el CSV usa solo algunas columnas, Spark lee solo esas y **no detecta** las filas con campos de más o de menos. Por eso las filas malas se registran con la fila completa interpretada (lo que obliga a leer todas las columnas) y se cuentan después, desde `ingestion_errors`. Lo cubre `tests/test_flights_bronze_spark.py`.
- **Comentarios en Unity Catalog:** de tabla (con la cita de la fuente) y de cada columna.

---

### D20. Silver de referencia: aerolíneas y aeropuertos

- **Qué:** `silver.airlines` (una fila por `airline_code`) y `silver.airports` (una fila por `iata_code`, con coordenadas numéricas), desde `bronze.airlines` y `bronze.airports`. Código en `src/tpi_vuelos/flights/reference.py`, tarea `jobs/silver_reference.py`.
- **Por qué:** la consigna pide en silver "vuelos, aerolíneas, aeropuertos y clima validados", y Gold tiene que leer solo de silver. Hasta ahora aerolíneas y aeropuertos estaban solo en bronze (como texto).
- **Coordenadas:** las de `airports.csv` si son válidas; si no, la corrección de `[airport_coordinate_overrides]` (ECP, PBG, UST), la misma que usa el ranking del clima. `coordinates_source` dice de dónde salió cada una.
- **Controles:** código con formato válido y clave única (error); nombre y coordenadas presentes (aviso).
- **Re-ejecución:** reemplazo completo (14 y 322 filas). Se controlan las dos tablas antes de escribir: o se escriben las dos o ninguna.

---

## Gold A · Modelo estrella

### Resumen de lo construido

| Tabla | Grano | Clave | Filas (2015) |
|---|---|---|---|
| `gold.fact_flights` | un vuelo programado (incluye cancelados y desviados) | `flight_id` | 5.817.981 |
| `gold.dim_date` | un día | `date_key` (yyyymmdd) | 365 |
| `gold.dim_airline` | una aerolínea | `airline_key` | 14 + desconocida |
| `gold.dim_airport` | un aeropuerto (roles origen y destino) | `airport_key` | 322 + desconocido |
| `gold.dim_weather` | una combinación de categorías de clima | `weather_key` | 48 + "Sin dato" |

Tareas: `silver_reference` → `gold_star` → `gold_queries`. Código en `src/tpi_vuelos/gold/`; las 3 consultas en `src/tpi_vuelos/gold/sql/`.

### D21. Grano, medidas y dimensiones

- **Grano:** un vuelo programado de `silver.flights`, **incluidos cancelados y desviados** (la consigna lo pide). Un control bloqueante verifica que la tabla de hechos tenga exactamente las mismas filas que silver en el rango.
- **Medidas:** demoras de salida y llegada, rodajes, tiempo en el aire, duración real y programada, distancia y las 5 causas de demora, en minutos. **Indicadores:** cancelado, desviado, completado, salida y llegada con 15 minutos o más de retraso (nulos cuando no aplican: un vuelo cancelado no tiene "llegada a horario").
- **Dimensiones degeneradas:** número de vuelo, matrícula y los códigos de aerolínea y aeropuertos quedan en la tabla de hechos para leer sin joins; las consultas de la consigna usan las dimensiones.
- **`dim_airport` en dos roles** (origen y destino) en lugar de dos tablas iguales: una sola fuente de verdad. `has_weather` marca los orígenes con clima.
- **Alternativa descartada:** separar cancelados en otra tabla de hechos. Complica la tasa de cancelación y la consigna pide una sola tabla de vuelos programados.

### D22. Claves

- **`date_key` = yyyymmdd** (entero): es el estándar para fechas, se lee sin join y ordena bien.
- **Aerolínea, aeropuerto y clima: `xxhash64` de la clave natural** (como `flight_id` en silver). Es determinística: correr el pipeline de nuevo da las mismas claves, así la tabla de hechos se reemplaza por rango sin reconstruir todo. Un control verifica que no haya colisiones (clave subrogada única en cada dimensión).
- **Miembro -1 en cada dimensión** ("Desconocida", "Desconocido", "Sin dato"): todo vuelo se vincula con todas sus dimensiones (integridad referencial que pide la consigna) sin perder filas. Los vuelos que caen en -1 se cuentan como aviso.
- **Alternativa descartada:** claves secuenciales (`row_number`). Cambian si aparece un aeropuerto nuevo y obligarían a reescribir los hechos.
- **Controles bloqueantes:** toda clave de la tabla de hechos existe en su dimensión, `flight_id` único y filas iguales a silver. Se registran en `silver.dq_results`.

### D23. Categorías de clima

El clima de cada vuelo es el del **aeropuerto de origen a la hora de salida programada redondeada hacia abajo** (D14). Los umbrales están en `config/base.toml` `[gold]`:

| Variable | Categorías | Criterio |
|---|---|---|
| Precipitación de la hora anterior | Sin lluvia (< 0,1 mm) · Leve (< 2,5) · Moderada (2,5 a 7,6) · Fuerte (> 7,6) | Intensidad de lluvia del Servicio Meteorológico de EE.UU. (NWS) y del glosario de la AMS: 0,10 y 0,30 in/h. 0,1 mm es la resolución de Open-Meteo |
| Viento a 10 m | Leve (sostenido < 20 km/h) · Moderado (20 a 38) · **Fuerte** (sostenido 39 o más **o ráfagas de 74 km/h o más**) | Sostenido: **escala de Beaufort** (fuerza 0 a 3, 4 y 5, 6 en adelante). Ráfagas: criterio de ráfagas del aviso de viento (*Wind Advisory*) del NWS, 46 mph |
| Nieve | sí / no: **0,1 cm o más** en la hora anterior | ERA5 es modelado y trae valores mínimos (0,01 cm) que no son una nevada real |
| Helada | sí / no (temperatura bajo 0 °C) | |

- **`dim_weather` es una dimensión de categorías** (48 combinaciones fijas), no una fila por aeropuerto y hora: las preguntas son por condición ("¿con lluvia fuerte se demora más?"), y así la dimensión es chica y estable. Los valores numéricos quedan en silver y van a Gold B, que los necesita para el modelo.
- **Por qué el viento sostenido no usa los umbrales del NWS:** el aviso de viento del NWS empieza en unos 50 km/h sostenidos, pensado para alertar al público. Con datos de grilla de ERA5, que suavizan el viento, casi ninguna hora llegaría a ese valor y la categoría "Fuerte" quedaría vacía. Beaufort es una escala estándar que reparte mejor los casos. **Las ráfagas sí usan el criterio del NWS**, porque al despegar importan más las ráfagas que el promedio: con ráfagas de 74 km/h o más el viento es "Fuerte" aunque el sostenido sea bajo.
- **Nubosidad** no se categoriza en Gold A: con precipitación y viento alcanza para la consulta de la consigna, y agregar más ejes multiplica las combinaciones.

### D24. Vuelos sin clima

- **Qué:** los vuelos cuyo origen **no** está entre los 50 con más vuelos (`silver.weather_airports.rank <= 50`) **quedan en la tabla de hechos** con `weather_key = -1` ("Sin dato"). Lo mismo si un origen del top no tuviera la hora en `weather_hourly` (se cuenta como aviso: `origen_con_clima_sin_dato`).
- **Por qué:** la consigna dice que esos vuelos siguen en el pipeline. Excluirlos rompería las consultas 1 y 3, que no dependen del clima. La consulta 2 filtra `is_known`.
- **Las tablas de clima tienen 322 aeropuertos** (se cargaron con `--top-n all`), pero Gold usa solo los 50 que pide la consigna. El número está en config (`gold.weather_top_n`).

### D25. Las 3 consultas de la consigna

Archivos `.sql` en `src/tpi_vuelos/gold/sql/`, que usan **solo** la tabla de hechos y las dimensiones (un test lo verifica). La tarea `gold_queries` las ejecuta, imprime el resultado y lo guarda en `gold.q1_…`, `gold.q2_…` y `gold.q3_…` como evidencia.

| Consulta | Criterio elegido |
|---|---|
| 1. Tasa de llegada con 15 min o más, por aerolínea y mes | Denominador: vuelos completados, los únicos con llegada |
| 2. Retraso promedio de salida por precipitación y viento, top 10 orígenes | Top 10 por vuelos programados en la tabla de hechos; promedio sobre los vuelos que salieron y con clima conocido |
| 3. Top 10 rutas por retraso promedio de llegada, rutas con 1.000 vuelos o más | Ruta = par ordenado origen → destino; el mínimo de 1.000 se cuenta sobre los vuelos con llegada, los que entran en el promedio |

---

## Pendiente

- Gold B (`ml_flight_delay_training`): diseño propuesto, falta implementarlo.
- Visualización (dashboard de Databricks o Power BI): a decidir por el grupo.
