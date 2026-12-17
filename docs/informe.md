# Informe · TPI Vuelos Domésticos

**Data Engineering · Maestría en Ciencia de Datos (Austral) · Grupo 1**

| Integrante | Parte principal |
|---|---|
| Federico Spinelli | Estructura del proyecto; clima (F2) en bronze y silver; feriados (F3) |
| Mariángeles Alomar | Bronze inicial, Silver de vuelos, Gold A, Gold B; dueña del catálogo y su mudanza a la ADLS |
| Judith Luna | Infraestructura de Azure, Bronze de vuelos como módulo, arquitectura y Lakeflow Job |
| Juan Ignacio Cacchione | Informe |

> ⏳ **Antes de entregar:** confirmar nombres y reparto, completar las marcas "A completar" (todas son del Job, de las consultas y de las capturas) y exportar a PDF con el anexo A incluido.

Repositorio: `github.com/mariangelesalomar-sudo/DataEng_Grupo_1`. Workspace: `adw-mcd2026daraengineering`. Catálogo: `vuelos_grupo_1`.

---

## Índice

1. [Resumen](#1-resumen)
2. [Problema y alcance](#2-problema-y-alcance)
3. [Arquitectura e infraestructura](#3-arquitectura-e-infraestructura)
4. [Fuentes de datos](#4-fuentes-de-datos)
5. [Bronze](#5-bronze)
6. [Silver](#6-silver)
7. [Gold A: modelo estrella](#7-gold-a-modelo-estrella)
8. [Gold B: tabla para machine learning](#8-gold-b-tabla-para-machine-learning)
9. [Pipeline orquestado (Lakeflow Job)](#9-pipeline-orquestado-lakeflow-job)
10. [Repositorio](#10-repositorio)
11. [Supuestos y limitaciones](#11-supuestos-y-limitaciones)
12. [Trabajo futuro](#12-trabajo-futuro)
13. [Referencias](#13-referencias)
14. [Anexos](#14-anexos)

---

## 1. Resumen

Construimos en Azure Databricks un pipeline Medallion (bronze → silver → gold) sobre los 5,8 millones de vuelos domésticos de EE.UU. de 2015. Lo enriquecimos con el clima horario de Open-Meteo para los 50 aeropuertos de origen con más vuelos. El pipeline publica dos productos:

- **Gold A**, un modelo estrella (`fact_flights` y cuatro dimensiones), para responder **cuándo, dónde y con qué clima se retrasan los vuelos**. Tiene 5.817.981 vuelos programados, incluidos cancelados y desviados, y las 3 consultas de la consigna.
- **Gold B**, la tabla `ml_flight_delay_training`, para predecir **si un vuelo llegará con 15 minutos o más de retraso**. Tiene 4.636.251 vuelos completados, 42 predictoras disponibles antes de la salida programada y una partición temporal train / validation / test.

Las decisiones más importantes son estas:

- **Hora local del clima.** La API de clima devuelve las horas sin horario de verano. Las convertimos a la hora del reloj de cada aeropuerto para que el cruce con la salida del vuelo sea exacto (D7).
- **Octubre.** Ese mes trae los códigos de aeropuerto numéricos del BTS. Recuperamos el 99,8 % de sus vuelos infiriendo la traducción con los mismos datos (D15).
- **Gold B sin fuga de información.** Lo garantizamos de tres maneras: una lista cerrada de columnas, un historial que llega solo hasta D-2 y un test de perturbación que cambia todo lo posterior a la salida y comprueba que ninguna predictora se modifique (D29 y D31).

Cada decisión tiene un código (D1 a D32). El detalle, con las alternativas descartadas, está en [`docs/decisiones.md`](decisiones.md).

---

## 2. Problema y alcance

Una consultora quiere responder dos preguntas con los vuelos domésticos de 2015:

1. **Analítica:** ¿cuándo, dónde y con qué clima se retrasan los vuelos?
2. **Predictiva:** dado un vuelo programado, ¿llegará con 15 minutos o más de retraso?

El grupo actúa como equipo de ingeniería de datos: entrega el producto de datos que hace posibles las dos respuestas. Entrenar un modelo es opcional y no lo hicimos (ver sección 12).

**Universo de aeropuertos.** La consigna limita el clima a los 50 aeropuertos de origen con más vuelos, que concentran el 81 % de los vuelos. Los vuelos de los demás orígenes siguen en el pipeline, sin clima. En Gold A apuntan al miembro "Sin dato" de la dimensión de clima. En Gold B quedan fuera de la población, porque la consigna exige clima en el origen (D3 y D24).

---

## 3. Arquitectura e infraestructura

### 3.1 Recursos

Todo vive en un único Resource Group de Azure:

| Recurso | Nombre | Notas |
|---|---|---|
| Resource Group | `rg-datos-curso` | Suscripción Azure for Students |
| Workspace de Azure Databricks | `adw-mcd2026daraengineering` | Brazil South, Premium, cómputo serverless |
| Storage Account ADLS Gen2 | `lunamcdde` | *Hierarchical namespace* activado; contenedor `tp-vuelos-grupo1` |
| Access Connector | `acd-luna` | Identidad administrada con el rol Storage Blob Data Contributor sobre el storage |
| External Location | `el_tpi_vuelos` | `abfss://tp-vuelos-grupo1@lunamcdde.dfs.core.windows.net/` |
| Catálogo | `vuelos_grupo_1` | Esquemas `bronze`, `silver` y `gold`; *managed location* en la External Location |

```mermaid
flowchart LR
  REPO["GitHub<br/>DataEng_Grupo_1"] -- "el Job clona main" --> JOB
  subgraph RG["Azure · rg-datos-curso"]
    subgraph DBX["Workspace de Databricks"]
      JOB["Lakeflow Job<br/>serverless"]
      UC["Unity Catalog<br/>vuelos_grupo_1"]
    end
    AC["Access Connector"]
    ADLS[("ADLS Gen2<br/>lunamcdde")]
  end
  JOB -- "lee y escribe" --> UC
  UC -- "Storage Credential +<br/>External Location" --> AC
  AC --> ADLS
```

**Por qué así.** Unity Catalog gobierna el acceso con permisos por catálogo, esquema y tabla, y además da linaje y comentarios. Los datos quedan en un storage propio, no en el almacenamiento por defecto del workspace. El Access Connector permite entrar al storage **sin claves ni secretos**: en el repositorio no hay credenciales.

### 3.2 Mudanza del catálogo

El catálogo se había creado al principio sin ubicación propia (*Default Storage*). El 15/12/2026 lo mudamos así:

1. Renombramos el catálogo viejo a `vuelos_grupo_1_old`.
2. Creamos `vuelos_grupo_1` con la *managed location* en nuestra ADLS.
3. Copiamos las 11 tablas con `DEEP CLONE` y verificamos las filas tabla por tabla.
4. Copiamos aparte los comentarios de tabla, que `DEEP CLONE` no copia, junto con los CSV del volumen y los permisos.

No hizo falta volver a llamar a la API del clima. `vuelos_grupo_1_old` queda como respaldo hasta la entrega.

### 3.3 Observaciones

- **Regiones distintas.** El storage está en Chile Central y el workspace en Brazil South: reusamos una Storage Account que ya existía en el Resource Group. Con unos pocos GB, el costo de transferencia es bajo. En producción pondríamos los dos en la misma región.
- **File Events.** El *Test connection* de la External Location da verde en lectura, escritura, listado y borrado. Solo falla *File Events*, porque Event Grid no está registrado en la suscripción de estudiante. El pipeline no lo usa: sirve para ingestas por notificación de archivos (Auto Loader).
- **Guía para recrear la infraestructura desde cero:** [`docs/arquitectura.md`](arquitectura.md), sección 4.

### 3.4 Evidencias

**Resource Group.** Los tres recursos del TP están en `rg-datos-curso`: el workspace, la Storage Account y el Access Connector. El Resource Group tiene las etiquetas `proyecto=tpi-vuelos`, `equipo=grupo-1` y `materia=data-engineering`, que también tienen los tres recursos y el Job. Así el gasto del proyecto se puede filtrar en *Cost Management*.

![Resource Group rg-datos-curso: etiquetas y recursos](img/azure_rg_overview.png)

![Etiquetas del Resource Group](img/azure_rg_tags.png)

**Storage Account.** `lunamcdde` es ADLS Gen2: tiene *Hierarchical namespace* activado, que es lo que la distingue de un Blob Storage común y permite carpetas reales y permisos por carpeta. Es StorageV2 Standard con redundancia local (LRS), en Chile Central, y el acceso anónimo está deshabilitado.

![Storage Account lunamcdde con hierarchical namespace activado](img/azure_storage_hns.png)

**Acceso sin claves.** El Access Connector `acd-luna` es una identidad administrada de Azure. Tiene el rol **Storage Blob Data Contributor** sobre `lunamcdde`: lee, escribe y borra datos, y es el rol que usa la Storage Credential de Unity Catalog. Databricks entra al storage con esa identidad, sin claves ni secretos en el código ni en el workspace.

![Roles sobre lunamcdde: acd-luna con Storage Blob Data Contributor](img/azure_storage_iam.png)

**External Location.** `el_tpi_vuelos` apunta al contenedor `tp-vuelos-grupo1` de `lunamcdde` con la Storage Credential del Access Connector. El *Test connection* confirma que Unity Catalog puede leer, listar, escribir y borrar, y que el storage tiene *hierarchical namespace*. Solo falla *File Events Read*, porque Event Grid no está registrado en la suscripción de estudiante (ver 3.3). El pipeline no usa eventos de archivos.

![Test connection de la External Location el_tpi_vuelos](img/uc_external_location_test.png)

**Catálogo en nuestra ADLS.** `vuelos_grupo_1` es un catálogo administrado (`MANAGED_CATALOG`) cuyo *Storage Root* es `abfss://tp-vuelos-grupo1@lunamcdde.dfs.core.windows.net/vuelos_grupo_1`. Las tablas que crea el pipeline se guardan en nuestra Storage Account y no en el almacenamiento por defecto del workspace. Es el resultado de la mudanza de la sección 3.2. La captura es la pestaña *Details* del Catalog Explorer, que muestra lo mismo que `DESCRIBE CATALOG EXTENDED vuelos_grupo_1` sin prender cómputo.

![Detalles del catálogo vuelos_grupo_1: Storage Root en lunamcdde](img/uc_catalog_details.png)

**Lectura para la cátedra.** El pipeline da permiso de lectura sobre `gold` a quien se indique en `gold.reader_principal` (`config/base.toml`). Al correr `gold_star`, ejecuta:

```sql
GRANT USE CATALOG ON CATALOG vuelos_grupo_1 TO `<usuario>`;
GRANT USE SCHEMA, SELECT ON SCHEMA vuelos_grupo_1.gold TO `<usuario>`;
```

No lo aplicamos porque no tenemos el usuario de la cátedra en el workspace: `reader_principal` quedó vacío, y en ese caso no se otorga nada. Para darle acceso alcanza con completar ese valor y volver a correr el Job, sin tocar código.

---

## 4. Fuentes de datos

| Fuente | Qué aporta | Acceso | Estado |
|---|---|---|---|
| **F1** · Kaggle, *2015 Flight Delays and Cancellations* | `flights.csv` (5.819.079 filas), `airlines.csv` (14) y `airports.csv` (322) | Descarga manual y subida al volumen `bronze.flights_raw` | ✅ |
| **F2** · Open-Meteo Historical Weather API (ERA5) | Clima horario por coordenadas: temperatura, precipitación, nieve, viento, ráfagas y nubosidad | API REST, sin clave | ✅ |
| **F3** · Nager.Date (opcional) | Feriados de EE.UU. de 2014 a 2016; Gold usa los 10 nacionales | API REST, sin clave | ✅ |

**Datos de clima (D1 y D2).** Son de **reanálisis ERA5**, en una grilla de unos 25 km: aproximan el clima de la zona del aeropuerto, no lo que mide la estación. La precipitación y la nieve son la suma de la **hora anterior**, y las ráfagas, el máximo de la hora anterior. La temperatura, el viento y la nubosidad son de la hora en punto. Por eso cada vuelo toma el clima de su hora de salida programada **redondeada hacia abajo** (un vuelo de las 14:35 usa el registro de las 14:00): todo ese dato ya ocurrió antes de la salida.

**Límites de la API (D5).** El plan gratuito permite 600 llamadas por minuto, 5.000 por hora y 10.000 por día, medidas en peso de llamada.

- Usamos una **fórmula de peso conservadora**, `n_ubicaciones × max(1, días/14) × max(1, variables/10)`, que nunca subestima el costo.
- Pusimos **límites propios por debajo** de los de la API: 500 por minuto, 4.000 por hora y 8.000 por día.
- **Antes de llamar, la tarea calcula el plan y se niega a correr** si supera el presupuesto diario. Con `--dry-run` muestra el plan sin llamar.
- Ante un 429 o un error 5xx, **reintenta** respetando `Retry-After` y con espera creciente.

El año completo se cargó en 3 tandas de 4 meses, separadas por al menos una hora, con 0 errores.

---

## 5. Bronze

**Función:** guardar una copia fiel de cada fuente, para reprocesar y auditar sin volver a ella.

| Tabla | Contenido | Re-ejecución |
|---|---|---|
| `bronze.flights`, `bronze.airlines`, `bronze.airports` | Los CSV tal cual, todo como texto, con esquema fijo | Reemplazo completo: los archivos son estáticos (D19) |
| `bronze.weather_raw` | La respuesta JSON de la API, una fila por aeropuerto y mes (3.864 filas) | `MERGE` por aeropuerto y período. Saltea lo ya cargado; `--force-reload` lo vuelve a pedir (D6) |
| `bronze.ingestion_errors` | Lo que no se pudo ingestar y por qué: archivo ilegible, encabezado distinto, fila mal formada, llamada fallida | Se agrega como historial |

- **Linaje.** Todas las tablas llevan `_source`, `_source_file`, `_batch_id` (el `run_id` del Job) e `_ingested_at`: de dónde, de qué archivo, en qué lote y cuándo.
- **Ingesta defensiva.** Si el encabezado de un CSV no coincide con el esperado, el archivo no se carga y la tabla queda como estaba. Las filas mal formadas se registran con la línea cruda. Con el umbral configurable `max_bad_rows` (por defecto 0), la tarea no reemplaza una tabla buena por una incompleta. Si algo no se cargó, la tarea termina en error para que el Job lo muestre y se pueda reparar.
- **Clima.** Guardamos el JSON sin transformar porque los datos históricos no cambian: se bajan una sola vez. Si cambia la lógica de silver, se reprocesa desde bronze sin volver a llamar a la API.

---

## 6. Silver

**Función:** ser la visión única, validada y tipada, de la que se alimentan los dos productos Gold. **Gold lee solo de silver.**

### 6.1 Tablas

| Tabla | Grano | Filas (2015) |
|---|---|---|
| `silver.weather_airports` | Un aeropuerto, con su ranking por vuelos de origen | 322 |
| `silver.weather_hourly` | Un aeropuerto × una hora del reloj local | 2.820.414 |
| `silver.flights` | Un vuelo programado (incluye cancelados y desviados) | 5.817.981 |
| `silver.flights_quarantine` | Un vuelo que no pasó las reglas, con el motivo | 1.098 |
| `silver.airport_code_map` | Un código BTS de octubre y su traducción a IATA | 307 |
| `silver.airlines`, `silver.airports` | Referencias validadas | 14 y 322 |
| `silver.dq_results` | Un control de calidad × una corrida | historial |

### 6.2 Decisiones principales

**Hora del reloj en el clima (D7).** Open-Meteo devuelve las horas con un desfase fijo, **sin horario de verano**: Atlanta figura con −5 h en julio, cuando está en −4 h. Los horarios de los vuelos, en cambio, son de reloj. Si cruzáramos los datos directamente, el clima quedaría corrido una hora durante unos 8 meses del año. Por eso convertimos la hora de la API a UTC y de ahí a la hora local con la zona IANA de cada aeropuerto.

- El 8 de marzo tiene 23 horas. El 1 de noviembre, la 01:00 aparece dos veces y se conserva la primera.
- Antes de procesar, la tarea compara la conversión de Spark contra una implementación de referencia en Python en 9 casos fijos. Si alguno no coincide, no escribe.
- **Comprobación:** 322 × 365 × 24 = 2.820.720 horas, menos 306 aeropuertos que pierden una hora el 8/3, da **2.820.414**. Son exactamente las filas obtenidas.

**Clave de los vuelos (D13).** La clave de negocio es fecha, aerolínea, número de vuelo, origen y salida programada. Un mismo número de vuelo puede salir más de una vez por día, y por eso entran el origen y la hora. `flight_id` es el `xxhash64` de esa clave: es **determinístico**, así que reprocesar da el mismo id y Gold no pierde la referencia. Descartamos un id secuencial porque cambiaría en cada corrida.

**Octubre (D15).** En octubre, `flights.csv` trae los aeropuertos con códigos numéricos del BTS: 307 códigos y 486.165 vuelos. Inferimos la traducción **con los mismos datos**. Un vuelo regular repite aerolínea, número, hora y distancia mes a mes, así que cada código de octubre "vota" por el IATA que tiene esa misma firma en septiembre y noviembre.

- Una traducción se acepta con al menos 5 vuelos de evidencia, 90 % de acuerdo y sin dos códigos para el mismo IATA.
- **Resultado:** 300 de 307 códigos traducidos y **99,8 % de los vuelos de octubre recuperados**.
- Los 1.097 vuelos sin traducción van a cuarentena.
- Descartamos dos alternativas: dejar octubre afuera, que perdía el 8 % de los vuelos, y bajar la tabla oficial del BTS, que habría sido una cuarta fuente.

**Cuarentena (D16 y D17).** Las filas que no se pueden usar no se borran: van a `silver.flights_quarantine` con el motivo. Son 1.098: 1.097 por códigos sin traducir y 1 clave repetida (el AA 803 del 29/8, cancelado y operado a la vez; se conserva el operado).

### 6.3 Calidad de datos

Los controles comunes están en `src/tpi_vuelos/quality.py` y tienen dos severidades:

- **`error`:** si falla, la tarea se detiene **sin escribir** (no se publica un dato malo).
- **`warn`:** se registra en `silver.dq_results` y no frena.

| Tabla | Controles bloqueantes | Avisos | Resultado 2015 |
|---|---|---|---|
| `weather_hourly` | Hora convertida, zona horaria, rangos físicos de las 6 variables, clave única | Nulos, días de 23 o 24 h | 0 fallas en los 10 controles |
| `flights` | Clave única, aerolínea existente, distancia positiva, salida programada presente | Aeropuertos existentes, día de la semana coherente, duración, matrícula, cuarentena | 0 bloqueantes. Avisos: 14.720 vuelos sin matrícula, 6 sin duración programada, 1.098 en cuarentena |

---

## 7. Gold A: modelo estrella

### 7.1 Modelo

```mermaid
erDiagram
  fact_flights }o--|| dim_date : date_key
  fact_flights }o--|| dim_airline : airline_key
  fact_flights }o--|| dim_airport : "origin_airport_key"
  fact_flights }o--|| dim_airport : "destination_airport_key"
  fact_flights }o--|| dim_weather : weather_key
```

| Tabla | Grano | Clave | Filas |
|---|---|---|---|
| `fact_flights` | Un vuelo programado, incluidos cancelados y desviados | `flight_id` | 5.817.981 |
| `dim_date` | Un día, con los feriados nacionales (D37) | `date_key` (yyyymmdd) | 365 |
| `dim_airline` | Una aerolínea | `airline_key` | 14 + desconocida |
| `dim_airport` | Un aeropuerto, en los roles de origen y destino | `airport_key` | 322 + desconocido |
| `dim_weather` | Una combinación de categorías de clima | `weather_key` | 48 + "Sin dato" |

### 7.2 Decisiones

- **Grano y medidas (D21).** La tabla de hechos tiene una fila por vuelo programado, como pide la consigna.
  - **Medidas:** las demoras, los rodajes, los tiempos, la distancia y las 5 causas de demora.
  - **Indicadores:** cancelado, desviado, completado, y salida y llegada con 15 minutos o más de retraso.
  - Los indicadores de llegada quedan nulos cuando no aplican: un vuelo cancelado no "llega a horario".
  - Un control bloqueante verifica que la tabla de hechos tenga exactamente las filas de silver.
- **Claves (D22).**
  - `date_key` es yyyymmdd: se lee sin join y ordena bien.
  - Las demás claves son `xxhash64` de la clave natural: determinísticas, así que reprocesar no rompe la tabla de hechos.
  - Cada dimensión tiene un **miembro -1** ("Desconocida", "Sin dato"). Así todo vuelo se vincula con todas sus dimensiones sin perder filas: es la integridad referencial que pide la consigna. Un control bloqueante verifica que toda clave de la tabla de hechos exista en su dimensión.
- **`dim_airport` en dos roles** (*role-playing*): una sola tabla para origen y destino, una sola fuente de verdad.
- **Categorías de clima (D23).** `dim_weather` tiene una fila por combinación de categorías, no por aeropuerto y hora: las preguntas son por condición, y así la dimensión es chica y estable. Los valores numéricos quedan en silver y en Gold B.

| Variable | Categorías | Criterio |
|---|---|---|
| Precipitación de la hora anterior | Sin lluvia (< 0,1 mm) · Leve (< 2,5) · Moderada (2,5 a 7,6) · Fuerte (> 7,6) | Intensidad de lluvia del NWS de EE.UU. (0,10 y 0,30 in/h) |
| Viento | Leve (< 20 km/h) · Moderado (20 a 38) · Fuerte (39 o más, **o ráfagas de 74 km/h o más**) | Escala de Beaufort para el sostenido; criterio de ráfagas del *Wind Advisory* del NWS |
| Nieve | sí / no (0,1 cm o más en la hora anterior) | ERA5 trae trazas mínimas que no son nevadas reales |
| Helada | sí / no (temperatura bajo 0 °C) | |

Para el viento sostenido no usamos el umbral del NWS (unos 50 km/h): con datos de grilla, que suavizan el viento, la categoría "Fuerte" quedaría casi vacía. Los umbrales están en `config/base.toml`, sección `[gold]`.

- **Vuelos sin clima (D24).** Los vuelos de orígenes fuera del top 50 quedan en la tabla de hechos con `weather_key = -1`. Excluirlos habría roto las consultas 1 y 3, que no dependen del clima.
- **Feriados (D37).** `dim_date` marca los feriados nacionales de EE.UU. (F3) en su fecha observada, con su nombre y los días al feriado más cercano. Gold B usa el mismo calendario.

### 7.3 Las 3 consultas

Están en `src/tpi_vuelos/gold/sql/` y usan **solo** la tabla de hechos y las dimensiones; un test lo verifica. La tarea `gold_queries` las ejecuta y guarda el resultado en `gold.q1_…`, `gold.q2_…` y `gold.q3_…`.

| Consulta | Criterio |
|---|---|
| 1. Tasa de llegada con 15 min o más de retraso, por aerolínea y mes | Denominador: vuelos completados, los únicos que tienen llegada |
| 2. Retraso promedio de salida según precipitación y viento, top 10 orígenes | Top 10 por vuelos programados; promedio sobre los vuelos que salieron y tienen clima conocido |
| 3. Las 10 rutas con mayor retraso promedio de llegada (1.000 vuelos o más) | Ruta = par ordenado origen → destino; el mínimo de 1.000 se cuenta sobre los vuelos con llegada |

Los resultados que siguen son de la corrida completa del Job del 16/12/2026.

**Consulta 1. Tasa de llegada demorada por aerolínea y mes.** Es el porcentaje de vuelos completados que llegaron con 15 minutos o más de retraso. `gold.q1_arrival_delay_rate_by_airline_month` tiene 162 filas, una por aerolínea y mes, con los vuelos completados y los demorados; acá va pivoteada. Las aerolíneas están ordenadas por la tasa del año, que se calcula sobre todos los vuelos del año y no como promedio de los meses.

| Aerolínea | Ene | Feb | Mar | Abr | May | Jun | Jul | Ago | Sep | Oct | Nov | Dic | Año |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| NK · Spirit Air Lines | 27,2 | 32,8 | 24,9 | 24,6 | 37,2 | 47,4 | 30,3 | 35,1 | 22,6 | 21,4 | 23,9 | 29,9 | **29,7** |
| F9 · Frontier Airlines Inc. | 31,9 | 40,0 | 34,2 | 26,9 | 26,5 | 31,7 | 28,2 | 22,6 | 13,9 | 14,7 | 25,5 | 24,1 | **26,2** |
| B6 · JetBlue Airways | 24,1 | 35,8 | 26,6 | 18,9 | 14,9 | 20,8 | 22,6 | 25,0 | 19,6 | 18,5 | 16,4 | 29,4 | **22,6** |
| MQ · American Eagle Airlines Inc. | 34,5 | 37,5 | 26,8 | 20,0 | 19,7 | 25,7 | 19,1 | 16,9 | 13,7 | 10,6 | 14,0 | 16,0 | **21,7** |
| UA · United Air Lines Inc. | 22,5 | 24,1 | 20,5 | 19,7 | 22,4 | 31,7 | 25,5 | 20,3 | 13,4 | 11,9 | 15,2 | 20,4 | **20,6** |
| EV · Atlantic Southeast Airlines | 22,9 | 25,1 | 20,4 | 17,9 | 20,3 | 26,5 | 19,6 | 17,7 | 13,5 | 14,9 | 17,4 | 19,6 | **19,7** |
| VX · Virgin America | 16,3 | 20,7 | 19,8 | 16,2 | 23,4 | 19,0 | 22,8 | 19,0 | 13,4 | 16,2 | 15,4 | 28,1 | **19,2** |
| WN · Southwest Airlines Co. | 19,3 | 19,2 | 18,2 | 17,5 | 20,4 | 25,8 | 25,6 | 19,4 | 11,8 | 12,0 | 15,7 | 22,5 | **19,0** |
| US · US Airways Inc. | 18,5 | 23,1 | 18,8 | 17,8 | 14,7 | 20,5 | — | — | — | — | — | — | **18,8** |
| OO · Skywest Airlines Inc. | 24,3 | 23,3 | 16,4 | 15,4 | 16,7 | 20,8 | 19,8 | 18,8 | 13,9 | 13,7 | 17,5 | 24,5 | **18,7** |
| AA · American Airlines Inc. | 22,1 | 21,3 | 22,0 | 19,8 | 19,8 | 22,5 | 19,2 | 18,4 | 13,8 | 13,3 | 15,5 | 19,2 | **18,3** |
| DL · Delta Air Lines Inc. | 12,9 | 19,6 | 15,3 | 12,8 | 12,4 | 17,3 | 15,4 | 14,2 | 9,3 | 7,8 | 10,4 | 16,0 | **13,6** |
| AS · Alaska Airlines Inc. | 14,7 | 13,7 | 13,9 | 10,1 | 11,5 | 12,0 | 13,1 | 16,8 | 11,0 | 11,4 | 14,1 | 13,8 | **13,0** |
| HA · Hawaiian Airlines Inc. | 14,1 | 17,7 | 12,4 | 7,1 | 8,9 | 9,3 | 11,2 | 17,9 | 15,5 | 9,0 | 5,9 | 6,9 | **11,3** |
| **Todas** | 21,0 | 23,3 | 19,4 | 17,2 | 18,3 | 23,5 | 20,9 | 18,7 | 13,0 | 12,4 | 15,3 | 20,6 | **18,6** |

- **Aerolíneas.** Spirit (29,7 %) y Frontier (26,2 %), dos aerolíneas de bajo costo, tienen las tasas más altas. En el otro extremo están Hawaiian (11,3 %), Alaska (13,0 %) y Delta (13,6 %): menos de la mitad que Spirit. El peor mes de una aerolínea es junio de Spirit: 47,4 % de 9.325 vuelos.
- **Estacionalidad.** Hay dos picos, febrero (23,3 %) y junio (23,5 %), que coinciden con el invierno y con el comienzo de la temporada alta de verano. Septiembre y octubre son los meses más tranquilos (13,0 % y 12,4 %). El patrón se repite en casi todas las aerolíneas.
- **US Airways solo tiene vuelos de enero a junio.** Se fusionó con American Airlines y, en los datos, desde julio sus vuelos figuran como AA. Por eso los vuelos completados de AA pasan de 43.614 en junio a 80.650 en julio. No es un faltante del pipeline.

**Consulta 2. Retraso de salida según el clima, en los 10 orígenes con más vuelos.** Los 10 orígenes son ATL, ORD, DFW, DEN, LAX, SFO, IAH, PHX, LAS y MSP, todos dentro de los 50 con clima. Entran 2.102.214 vuelos que salieron con clima conocido. Son 11 combinaciones y no 12 porque ningún vuelo de estos aeropuertos salió con lluvia fuerte y viento fuerte a la vez.

| Precipitación | Viento | Vuelos que salieron | Retraso promedio de salida (min) | % con 15 min o más |
|---|---|---:|---:|---:|
| Sin lluvia | Leve | 1.779.613 | 9,1 | 18,7 |
| Sin lluvia | Moderado | 103.643 | 11,9 | 22,5 |
| Sin lluvia | Fuerte | 762 | 12,3 | 23,4 |
| Leve | Leve | 171.910 | 19,1 | 29,9 |
| Leve | Moderado | 28.228 | 22,5 | 30,5 |
| Leve | Fuerte | 594 | 39,8 | 46,8 |
| Moderada | Leve | 12.686 | 34,4 | 42,9 |
| Moderada | Moderado | 2.956 | 36,6 | 41,1 |
| Moderada | Fuerte | 280 | 95,5 | 69,6 |
| Fuerte | Leve | 1.140 | 32,5 | 40,4 |
| Fuerte | Moderado | 402 | 37,1 | 42,8 |

- **La lluvia pesa más que el viento.** Sin lluvia y con viento leve, que es el 85 % de los vuelos, la salida se demora 9,1 minutos en promedio. Con lluvia leve el promedio se duplica (19,1) y con lluvia moderada casi se cuadruplica (34,4). El viento fuerte sin lluvia apenas lo mueve (12,3).
- **Las combinaciones extremas tienen pocos vuelos.** El máximo, 95,5 minutos con lluvia moderada y viento fuerte, sale de solo 280 vuelos. La lluvia fuerte (32,5 y 37,1) no supera claramente a la moderada, pero también son pocos vuelos (1.140 y 402). Esas filas hay que leerlas con cuidado.
- **Es una asociación, no una causa.** El clima es el del origen a la hora programada de salida. La demora también depende del clima en el destino, del avión que llega tarde y de la congestión.

**Consulta 3. Las 10 rutas con más retraso promedio de llegada.**

| # | Ruta | Vuelos con llegada | Retraso promedio de llegada (min) |
|---:|---|---:|---:|
| 1 | DFW (Dallas-Fort Worth) → TYS (Knoxville) | 1.722 | 17,4 |
| 2 | RDU (Raleigh) → LGA (New York) | 1.762 | 17,3 |
| 3 | SBN (South Bend) → ORD (Chicago) | 1.206 | 17,2 |
| 4 | RIC (Richmond) → LGA (New York) | 1.519 | 16,7 |
| 5 | ORD (Chicago) → DEN (Denver) | 6.022 | 16,6 |
| 6 | IAH (Houston) → LAX (Los Angeles) | 4.798 | 16,0 |
| 7 | GSO (Greensboro) → LGA (New York) | 1.241 | 15,5 |
| 8 | PBI (West Palm Beach) → BOS (Boston) | 1.670 | 15,4 |
| 9 | TYS (Knoxville) → DFW (Dallas-Fort Worth) | 1.710 | 15,3 |
| 10 | MCO (Orlando) → JFK (New York) | 5.702 | 15,3 |

- **Muy por encima del promedio.** El retraso promedio de llegada de todos los vuelos completados es 4,4 minutos, contando los adelantos como negativos. Estas 10 rutas van de 15,3 a 17,4 minutos: entre 3 y 4 veces más.
- **Nueva York aparece en 4 de las 10**, como destino: tres veces LaGuardia y una JFK. Dallas–Knoxville aparece en los dos sentidos.
- **Son rutas medianas.** Siete tienen entre 1.200 y 1.800 vuelos en el año; solo ORD → DEN, MCO → JFK e IAH → LAX superan los 4.000. El mínimo de 1.000 vuelos evita que encabecen la lista rutas con pocos vuelos y un par de demoras enormes.

---

## 8. Gold B: tabla para machine learning

### 8.1 Definición del problema

- **Momento de predicción:** antes de la salida programada.
- **Objetivo:** `label_arrival_delayed_15`, que vale 1 si el vuelo llegó con 15 minutos o más de retraso.
- **Población:** vuelos completados (ni cancelados ni desviados) con clima en el origen.
- **Supuesto de pronóstico perfecto.** Tal como fija la consigna, el clima de la hora de salida se usa como si se conociera de antemano. En realidad es un dato de reanálisis, no un pronóstico. En producción habría que reemplazarlo por el pronóstico disponible al momento de predecir, que tiene error. Por eso las métricas de un modelo entrenado con esta tabla serían algo optimistas.

### 8.2 Registro de exclusiones (D26)

Cada motivo se guarda en `gold.ml_flight_delay_training_exclusions`, con una entrada por corrida. Un control bloqueante verifica que entrada = excluidas + incluidas: nada se pierde en silencio.

| Paso | Vuelos |
|---|---|
| Cuarentena de silver (no llegan a `silver.flights`) | 1.098 |
| Vuelos en `silver.flights` | 5.817.981 |
| − Cancelados | 89.882 |
| − Desviados | 15.185 |
| − Completados sin demora de llegada | 0 |
| − Origen fuera de los 50 con clima | 1.076.663 |
| − Origen con clima pero sin esa hora | 0 |
| **= Población** | **4.636.251 (80 %)** |

### 8.3 Partición temporal (D27)

| Partición | Fechas | Vuelos | % del total | % demorados |
|---|---|---|---|---|
| `train` | enero a agosto | 3.109.074 | 67 % | 20,8 % |
| `validation` | septiembre y octubre | 767.542 | 17 % | 12,9 % |
| `test` | noviembre y diciembre | 759.635 | 16 % | 18,3 % |

- **Por fecha y no al azar.** El modelo predeciría vuelos futuros con lo aprendido del pasado, y la partición imita eso. Una partición al azar mezclaría épocas del año y daría métricas optimistas. Además, el historial de un vuelo de validación usaría vuelos "de su futuro".
- **Meses completos.** La partición de prueba incluye las fiestas de fin de año, la época más difícil. Los cortes están en la configuración (`[gold_ml]`) y se cambian sin tocar código.
- **Limitación.** Con un solo año, cada partición cubre estaciones distintas: la tasa de demoras va del 24,3 % en junio al 12,6 % en octubre. Parte de la diferencia de desempeño entre particiones va a deberse a la estacionalidad y no al modelo. Lo informamos con el porcentaje de demorados de cada partición. Si se entrena un modelo, convendría además una validación *walk-forward* (entrenar hasta el mes M y validar con M+1, avanzando de a un mes).

### 8.4 Predictoras (D28)

| Grupo | Columnas | Por qué se conoce antes de la salida |
|---|---|---|
| Calendario | mes, día del mes, día de la semana, semana del año, fin de semana; feriado nacional y días al feriado más cercano (D37) | Fecha del vuelo; los feriados se publican con años de anticipación |
| Ruta y programación | aerolínea, origen, destino, ruta, distancia, duración programada, horas de salida y llegada programadas, si cruza la medianoche | Horario publicado |
| Congestión programada | salidas programadas desde el origen en esa hora y ese día | Horario publicado; incluye los vuelos que después se cancelaron, porque la cancelación se sabe recién después |
| Clima en el origen | las 6 variables y las 4 categorías de Gold A | Supuesto de pronóstico perfecto |
| Historial | proporción de demorados y cantidad de vuelos por aerolínea, origen, destino, ruta, origen y hora, y número de vuelo; retraso promedio de la ruta | Solo vuelos que ya aterrizaron (D-30 a D-2) |

Quedaron afuera tres candidatas:

- **La matrícula:** falta en algunos vuelos y el avión asignado puede cambiar el mismo día.
- **El número de vuelo como categoría:** son miles de valores, y su comportamiento ya entra por el historial.
- **La rotación del avión** (tramos previos del mismo avión ese día): es muy predictiva, pero supone saber de antemano qué avión vuela.

### 8.5 Historial sin mirar al futuro (D29)

Para un vuelo del día D, el historial usa los vuelos completados **de D-30 a D-2**. El cálculo usa una ventana SQL por días calendario (`RANGE BETWEEN 30 PRECEDING AND 2 PRECEDING`) sobre un resumen por clave y día. El mismo día y el anterior nunca entran.

**Por qué D-2 y no D-1.** Lo medimos sobre 2015, con 6 horas de margen por los husos horarios:

- **Con corte en D-1:** 2.090.139 vuelos (37 %) podrían seguir en el aire cuando sale el vuelo que se predice. Su demora todavía no se conoce, así que sería fuga de información.
- **Con corte en D-2:** quedan 34 de 5.712.914 (0,0006 %), solo vuelos con más de un día de demora. Lo aceptamos y lo declaramos.

La configuración no acepta un corte menor a 2.

Usamos las demoras de otros vuelos aunque `ARRIVAL_DELAY` esté prohibida como predictora. Lo prohibido es la operación **del propio vuelo**. Las demoras de vuelos que ya aterrizaron son el "comportamiento histórico previo" que pide la consigna. Su correlación con el objetivo es de 0,10 a 0,18 y es estable en las tres particiones; un valor cercano a 1 haría sospechar una fuga.

### 8.6 Nulos y desbalance (D30)

- **Clima:** la población exige clima, así que un nulo en las 6 variables sería un error de silver. Es un control bloqueante, no un dato a completar.
- **Historial vacío:** la proporción queda nula y la cantidad en 0. No inventamos valores: cómo completarlos lo decide quien entrena el modelo, y para eso tiene la cantidad y `hist_window_days`. Sin historial de ruta hay 25.896 filas (0,6 %) y sin historial del número de vuelo, 70.185 (1,5 %).
- **Desbalance:** alrededor del 19 % de los vuelos llegan demorados. **No rebalanceamos la tabla**, por dos razones:
  - Validación y prueba tienen que conservar la proporción real, la que el modelo vería en producción.
  - La forma de compensar depende del algoritmo.

  Recomendamos usar pesos por clase y medir con PR-AUC además de ROC-AUC. La exactitud no sirve con este desbalance: un modelo que siempre dice "a horario" acierta un 81 %.

### 8.7 Garantías contra la fuga (D31)

1. **Lista de columnas permitidas, no de prohibidas.** La tabla tiene exactamente las columnas del diccionario. Si aparece una columna sin documentar o con otro tipo, la tarea falla antes de escribir. Un test verifica que ninguna columna de operación real, estado final o causas del retraso esté en la tabla.
2. **Test de perturbación.** Cambia todo lo que se conoce después de la salida (demoras, tiempos reales, causas y estado final), del propio vuelo y de todos los vuelos de D-1 en adelante. Después verifica que **ninguna predictora cambie**. Lo validamos metiendo fugas a propósito, y en los dos casos el test falla:
   - una ventana de historial hasta D-1;
   - una predictora contaminada con el rodaje del propio vuelo.
3. **Tests de los bordes de la ventana.** D-31 no entra, D-30 sí, D-2 sí, D-1 no, el mismo día no y el siguiente tampoco.

### 8.8 Documentación (D32)

El diccionario de datos se escribe una sola vez en el código (`dictionary()` en `src/tpi_vuelos/gold/ml_training.py`). Tiene nombre, tipo, rol, descripción, origen y momento de disponibilidad de cada una de las 49 columnas, y de ahí salen tres cosas:

- los **comentarios de Unity Catalog** de cada columna;
- la tabla `gold.ml_flight_delay_training_dictionary`;
- el **anexo A** de este informe ([`docs/gold_b_diccionario.md`](gold_b_diccionario.md)). Un test falla si no coincide con el código.

---

## 9. Pipeline orquestado (Lakeflow Job)

### 9.1 Tareas y dependencias

Cada tarea es un `spark_python_task` que ejecuta un archivo de `jobs/` desde el repositorio (`git_source`, rama `main`). Las dependencias siguen la disponibilidad de los datos:

```mermaid
flowchart LR
  BF["bronze_flights"] --> WA["weather_airports"]
  WA --> BW["bronze_weather"]
  BW --> SW["silver_weather"]
  BF --> SF["silver_flights"]
  BF --> SR["silver_reference"]
  BH["bronze_holidays"] --> SH["silver_holidays"]
  SF & SW & SR & SH --> GS["gold_star"]
  GS --> GQ["gold_queries"]
  SF & SW & SH --> GM["gold_ml_training"]
```

- `weather_airports` depende de `bronze_flights`, porque el ranking de aeropuertos se calcula sobre los vuelos.
- Los feriados (`bronze_holidays` y `silver_holidays`) no dependen de nada: arrancan junto con `bronze_flights`.
- `gold_star` y `gold_ml_training` esperan a `silver_holidays`, porque `dim_date` y Gold B usan los feriados nacionales (D37).
- **Paralelismo:**
  - los feriados, la rama del clima y `silver_flights` corren a la vez;
  - `gold_ml_training` corre en paralelo con `gold_star`, porque las dos leen solo de silver.

### 9.2 Parametrización y re-ejecución

El Job está definido en el repo, en `databricks.yml` (Databricks Asset Bundle, D33). Tiene tres parámetros: `catalog`, `start_date` y `end_date`. Pisan los valores de `config/base.toml`, así que el mismo Job corre contra otro catálogo u otro rango de fechas sin tocar código. Cada tarea recibe solo los que usa:

| Tarea | Parámetros |
|---|---|
| `bronze_weather`, `silver_weather`, `silver_flights`, `gold_star`, `gold_ml_training` | catálogo, fechas y `--batch-id` (`{{job.run_id}}`) |
| `bronze_flights`, `silver_reference` | catálogo y `--batch-id`: sus fuentes son archivos estáticos que se reemplazan completos |
| `weather_airports` | catálogo y `--top-n all`, que mantiene los 322 aeropuertos cargados; Gold usa los 50 primeros |
| `gold_queries` | catálogo |

Un test (`tests/test_job_bundle.py`) verifica que el YAML coincida con el código: cada tarea acepta los parámetros que le pasa el Job, y las dependencias existen y no forman ciclos.

Correrlo de nuevo no duplica datos, porque cada tabla tiene su estrategia:

| Estrategia | Tablas |
|---|---|
| Reemplazo completo | bronze de vuelos, dimensiones de Gold A |
| `MERGE` por clave | `bronze.weather_raw` |
| `replaceWhere` por el rango de fechas de la corrida | silver de clima y vuelos, `fact_flights`, `ml_flight_delay_training` |

**Qué detiene la ejecución:**

- los controles de calidad `error` en silver y gold;
- los errores de ingesta en bronze;
- el presupuesto de llamadas de la API.

En todos los casos la tarea termina en error **sin escribir** la tabla afectada.

### 9.3 Decisiones del Job

| Decisión | Valor | Justificación y alternativas descartadas |
|---|---|---|
| Definición | `databricks.yml` en el repo, con `git_source` en la rama `main` | Queda versionada, se revisa en un PR y se recrea con un comando. **Descartado:** armarlo a mano en la interfaz, que no deja rastro en el repo |
| Cómputo | Serverless, sin bibliotecas extra | Se paga por uso y no por un cluster que espera a la API. No hace falta runtime de ML, y el paquete usa solo la biblioteca estándar. **Descartado:** un job cluster, que tarda minutos en arrancar y cobra todo el tiempo que está prendido |
| Reintentos | `bronze_weather`: 2, con 15 min de espera. Resto: 1, con 1 min | El límite de Open-Meteo se cuenta por hora, así que esperar sirve. En el resto, un reintento cubre cortes pasajeros; más no tienen sentido, porque un control de calidad que falla vuelve a fallar |
| Tiempos límite | 15 a 60 min por tarea; 3 h la corrida completa, con aviso a la 1,5 h | Una tarea colgada no sigue gastando crédito |
| Concurrencia | Una corrida a la vez, con cola | Dos corridas simultáneas escribirían las mismas tablas |
| Notificaciones | Correo ante un fallo o una demora | El correo se pasa al desplegar y no queda en el repo |
| Etiquetas de costo | `proyecto=tpi-vuelos`, `equipo=grupo-1`, `materia=data-engineering` | Las mismas que los recursos de Azure: el gasto del Job se puede atribuir |
| Trigger | Manual | El crédito es limitado. **En producción:** mensual, al publicarse los datos del mes, con las fechas de ese mes como parámetros |

Con esta configuración, una corrida completa de 2015 tarda unos 7 minutos (sección 9.4).

### 9.4 Evidencias

**El Job desplegado.** `databricks bundle deploy` creó `tpi_vuelos_pipeline` en el workspace a partir de `databricks.yml`. Databricks lo muestra como *Managed by Declarative Automation Bundles*: no se edita a mano en la interfaz, se cambia en el repo y se vuelve a desplegar. Cada tarea es un archivo de `jobs/` tomado de Git, y el DAG es el de la sección 9.1:

- `bronze_flights` alimenta tres ramas: el clima (`weather_airports`, `bronze_weather` y `silver_weather`), `silver_flights` y `silver_reference`.
- Los feriados (`bronze_holidays` y `silver_holidays`) arrancan en paralelo, sin depender de nada.
- `gold_star` espera a los cuatro silver, y `gold_queries` va después.
- `gold_ml_training` necesita `silver_flights`, `silver_weather` y `silver_holidays`: corre en paralelo con `gold_star`.

![DAG del Lakeflow Job tpi_vuelos_pipeline, con las 11 tareas](img/job_dag.png)

En la captura, Databricks dibuja `bronze_holidays` en la tercera columna para ordenar el gráfico, pero no depende de ninguna tarea: arranca junto con `bronze_flights`.

**Corrida completa.** El 16/12/2026 corrimos el Job completo, con las 11 tareas, sobre 2015 entero: todas terminaron bien, sin reintentos. Empezó a las 20:25 y terminó cerca de las 20:32: **unos 7 minutos**.

![Corrida completa: las 11 tareas en verde](img/job_run_ok_graph.png)

La línea de tiempo muestra el paralelismo del DAG:

![Línea de tiempo de la corrida completa](img/job_run_ok_timeline.png)

| Tarea | Duración |
|---|---|
| `bronze_flights` | 2 min 21 s |
| `bronze_holidays` | 36 s |
| `silver_holidays` | 28 s |
| `weather_airports` | 18 s |
| `bronze_weather` | 12 s (no llamó a la API: 2015 ya estaba en bronze) |
| `silver_weather` | 1 min 0 s |
| `silver_flights` | 57 s |
| `silver_reference` | 53 s |
| `gold_star` | 2 min 0 s |
| `gold_ml_training` | 2 min 10 s |
| `gold_queries` | 30 s |
| **Suma de las tareas** | **11 min 26 s** |

- **El paralelismo ahorra cerca del 40 %.** Las tareas suman 11,5 minutos, pero la corrida dura unos 7. Los feriados terminan antes de que `bronze_flights` acabe, `silver_flights` y `silver_reference` corren junto con la rama del clima, y `gold_star` y `gold_ml_training` corren a la vez.
- **El camino crítico** es `bronze_flights` → `weather_airports` → `bronze_weather` → `silver_weather` → `gold_star` → `gold_queries`. La tarea más larga es `bronze_flights`, que reescribe los 5,8 millones de vuelos desde el CSV.
- Los avisos de *Insights* que muestra Databricks en tres tareas son sugerencias de rendimiento, no errores.

> ⏳ **A completar:** el costo de la corrida, de Cost analysis o de `system.billing.usage`.

**Falla y reparación.** Simulamos un error de operador: lanzamos el Job con `end_date = 2015-12-32`, una fecha imposible. Se cambia solo ese parámetro, desde *Run now with different settings*; los demás quedan con su valor por defecto.

![Lanzamiento con end_date = 2015-12-32](img/repair_1_parametros.png)

Durante la corrida se ven los reintentos en acción:

- `bronze_holidays` y `silver_flights` ya fallaron en sus 2 intentos.
- `bronze_weather` está en *Waiting for retry*, la espera de 15 minutos de su política (D33).
- Las tareas que dependen de ellas quedan en espera (*Blocked*) o sin correr (*Upstream failed*).
- Las tres que no usan fechas terminaron bien.

![Corrida en curso: reintentos y tareas bloqueadas](img/repair_2a_reintentando.png)

La corrida termina en **Failed**:

- **3 tareas terminaron bien:** `bronze_flights`, `weather_airports` y `silver_reference`.
- **3 tareas fallaron:** `bronze_holidays` y `silver_flights` en 2 intentos, y `bronze_weather` en 3.
- **Las 5 restantes no llegaron a correr** (*Upstream failed*).

![Corrida fallida: estado final de cada tarea](img/repair_2_fallida_dag.png)

En la línea de tiempo, los bloques *idle* (14 y 15 minutos) son las esperas de `bronze_weather` entre reintentos. La corrida dura cerca de media hora, pero en esas esperas no hay cómputo prendido, así que no se paga. También se ve que reintentar no sirve para un error de parámetros: los tres intentos fallan igual.

![Línea de tiempo de la corrida fallida, con las esperas entre reintentos](img/repair_2_fallida_timeline.png)

El error de `silver_flights` muestra dos cosas:

- **Dónde falla:** en la línea que convierte `end_date` (`date.fromisoformat`), antes de cualquier lectura o escritura.
- **De dónde viene el código:** la ruta incluye el commit `3508ee8`, el de `main` en ese momento. El Job ejecutó exactamente el código del repositorio.

![Error de silver_flights: ValueError al convertir end_date](img/repair_3_error.png)

Para reparar, en *Repair run* se corrige `end_date` a `2015-12-31`. Databricks propone volver a correr **8 tareas**, las que fallaron y las que no llegaron a correr; las 3 que terminaron bien quedan afuera.

![Diálogo de Repair run: 8 tareas y end_date corregida](img/repair_4_dialogo.png)

**Resultado de la reparación.** La corrida terminó en verde. En la línea de tiempo, a partir de la reparación (la línea punteada), aparecen barras solo para las 8 tareas reparadas. `bronze_flights`, `weather_airports` y `silver_reference` no se volvieron a correr: conservan el resultado del primer intento.

![Línea de tiempo: la reparación corre solo 8 tareas](img/repair_5_reparada_timeline.png)

![Corrida reparada: las 11 tareas en verde](img/repair_5_reparada_dag.png)

| | Corrida completa | Reparación |
|---|---|---|
| Tareas que corren | 11 | 8 |
| Duración | unos 7 min | unos 4 min y medio |

- **La reparación ahorra tiempo y crédito**, porque no repite lo que ya estaba bien. Lo más largo que se evitó fue `bronze_flights`, que tarda 2,5 minutos.
- **Es seguro volver a correr lo que falló:** las tareas que fallaron no habían escrito nada, y las que se repararon reemplazan su rango sin duplicar (D33).
- En el DAG final, la cantidad de intentos (*attempts*) de cada tarea reparada suma los intentos fallidos y el que terminó bien.

El guion que seguimos está en [`docs/repair_run.md`](repair_run.md).

---

## 10. Repositorio

El repositorio está conectado al workspace como Git folder, y el Job ejecuta el código desde él. Un cambio llega a la ejecución así: PR unido a `main` → la próxima corrida del Job clona `main`.

| Carpeta | Contenido |
|---|---|
| `src/tpi_vuelos/<tema>/<capa>.py` | La lógica, en módulos importables: funciones puras (testeables sin Spark) y la parte Spark |
| `src/tpi_vuelos/tasks/` | Una tarea por tabla, con argumentos y `--dry-run` |
| `jobs/` | Puntos de entrada finos que ejecuta el Job |
| `config/base.toml` | Toda la configuración: catálogo, fechas, límites de la API, umbrales y cortes |
| `tests/` | 200 tests con pytest, que corren sin Databricks; los marcados `spark` usan un Spark local |
| `docs/` | Decisiones, arquitectura, diccionario de Gold B y este informe |

- **Configuración separada del código (D11).** No hay valores fijos en el código. Si un parámetro del Job pisa una clave mal escrita de la configuración, la tarea da error en vez de ignorarla.
- **Pruebas.** Cubren la configuración, el armado de llamadas y pesos de la API, la conversión de horas (incluidos los cambios de horario de verano), la traducción de octubre, los controles de calidad, la estructura de Gold A y la ausencia de fuga en Gold B.
- **Higiene.** No hay secretos (el storage se accede con el Access Connector) ni datos en el repositorio: los CSV y las respuestas de la API viven en Databricks, y `.gitignore` excluye `*.csv`, `*.parquet` y `data/`.
- **Forma de trabajo.** Una rama por tarea desde `main` y pull request para unir. La historia muestra commits de todos los integrantes.
- **Dependencias.** Están declaradas en `pyproject.toml`. pyspark y delta vienen con el runtime de Databricks; Databricks Connect es opcional, para correr tareas desde la computadora local.

---

## 11. Supuestos y limitaciones

| Tema | Detalle |
|---|---|
| Clima de reanálisis | ERA5, en una grilla de ~25 km, aproxima el clima de la zona, no lo que mide la estación del aeropuerto |
| Pronóstico perfecto | Gold B usa el clima real de la hora de salida como si fuera un pronóstico: las métricas de un modelo serían algo optimistas |
| Un solo año | La partición temporal cubre estaciones distintas, y la estacionalidad se mezcla con el desempeño del modelo |
| Historial en D-2 | 34 vuelos (0,0006 %) del historial podrían seguir en el aire; se acepta |
| Octubre | 7 códigos BTS sin traducción: 1.097 vuelos en cuarentena |
| `crosses_midnight` | Aproximada: compara relojes de husos horarios distintos |
| Universo con clima | Solo los 50 orígenes con más vuelos; el 19 % de los vuelos queda sin clima |
| Infraestructura | Storage y workspace en regiones distintas; *File Events* no disponible en la suscripción de estudiante |

---

## 12. Trabajo futuro

- **Modelo base (opcional):** entrenarlo con MLflow en un cluster clásico con runtime de ML, con pesos por clase, PR-AUC y ROC-AUC sobre `test`, y validación *walk-forward*.
- **Rotación del avión:** los tramos previos del mismo avión, si se puede suponer conocida la asignación.
- **Otros años:** el clima ya está parametrizado por fechas (D12). Para vuelos recientes habría que reemplazar F1 por las descargas mensuales del BTS.

---

## 13. Referencias

- Zippenfenig, P. (2023). *Open-Meteo.com Weather API* [Software]. Zenodo. https://doi.org/10.5281/zenodo.7970649
- Hersbach, H., Bell, B., Berrisford, P., et al. (2023). *ERA5 hourly data on single levels from 1940 to present*. Copernicus Climate Change Service (C3S) Climate Data Store (CDS). https://doi.org/10.24381/cds.adbb2d47
- U.S. Department of Transportation, Bureau of Transportation Statistics. *2015 Flight Delays and Cancellations*. Kaggle. https://www.kaggle.com/datasets/usdot/flight-delays (licencia CC0)
- National Weather Service y American Meteorological Society, *Glossary of Meteorology*: intensidad de lluvia y criterio de ráfagas del *Wind Advisory* (umbrales de D23).
- Escala de Beaufort (umbrales de viento sostenido de D23).
- OurAirports: coordenadas de ECP, PBG y UST (D4). https://ourairports.com

---

## 14. Anexos

- **A. Diccionario de datos de Gold B:** [`docs/gold_b_diccionario.md`](gold_b_diccionario.md). Al exportar el informe, incluirlo completo.
- **B. Decisiones de diseño D1 a D32**, con alternativas descartadas: [`docs/decisiones.md`](decisiones.md).
- **C. Arquitectura e infraestructura**, con la guía para recrearla: [`docs/arquitectura.md`](arquitectura.md).
