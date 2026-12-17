# Arquitectura

Cómo está armado el TPI: qué recursos de Azure usa, dónde se guardan los datos, cómo fluyen por las capas y cómo llega el código del repo a la ejecución. Las decisiones de cada capa y su justificación están en [decisiones.md](decisiones.md).

> **Estado de este documento.** La infraestructura real del grupo está en la sección 6 (completada el 15/12/2026): Judith administra la suscripción de Azure y Mariángeles es dueña del catálogo. La sección 4 queda como guía para recrearla desde cero.

---

## 1. En una mirada

La consigna pide **infraestructura propia en un único Resource Group**: un workspace de Azure Databricks, una Storage Account ADLS Gen2 y External Locations gobernadas por Unity Catalog. Sobre eso corre un pipeline Medallion (bronze → silver → gold) que ejecuta un Job de Lakeflow Jobs con el código de este repositorio.

```mermaid
flowchart LR
  subgraph GH["GitHub"]
    REPO["Repo DataEng_Grupo_1<br/>src/ · jobs/ · config/ · tests/"]
  end

  subgraph RG["Azure · Resource Group del grupo"]
    subgraph DBX["Workspace de Azure Databricks"]
      GIT["Git folder<br/>(copia del repo)"]
      JOB["Lakeflow Job<br/>cómputo serverless"]
      UC["Unity Catalog<br/>catálogo vuelos_grupo_1"]
    end
    AC["Access Connector<br/>(identidad administrada)"]
    ADLS[("Storage Account ADLS Gen2<br/>lunamcdde · contenedor tp-vuelos-grupo1")]
  end

  REPO -- "sincroniza" --> GIT
  REPO -- "el Job clona la rama" --> JOB
  JOB -- "lee y escribe tablas" --> UC
  UC -- "Storage Credential +<br/>External Location" --> AC
  AC -- "Storage Blob Data Contributor" --> ADLS
```

| Pieza | Qué es | Para qué la usamos |
|---|---|---|
| **Resource Group** | Carpeta de Azure que agrupa los recursos | Todo el TP en un solo lugar: se ve el costo junto y se borra junto |
| **Workspace de Azure Databricks** | Donde se ejecuta Spark y se administra Unity Catalog | Correr las tareas, el Job y las consultas |
| **Storage Account ADLS Gen2** | Almacenamiento de archivos de Azure con carpetas reales (*hierarchical namespace*) | Guardar físicamente las tablas Delta de bronze, silver y gold y el volumen con los CSV |
| **Access Connector** | Identidad administrada de Azure para Databricks | Que Unity Catalog acceda al storage **sin claves ni secretos** |
| **Storage Credential** | El Access Connector registrado en Unity Catalog | Decir *con qué identidad* se entra al storage |
| **External Location** | Una ruta `abfss://…` del storage + la credencial | Decir *a qué ruta* se puede entrar y quién puede usarla |
| **Catálogo `vuelos_grupo_1`** | Catálogo de Unity Catalog con su *managed location* en esa External Location | Un esquema por capa: `bronze`, `silver`, `gold` |

**Por qué así:** Unity Catalog gobierna el acceso a los datos (permisos por catálogo, esquema y tabla, linaje, comentarios) y los datos quedan en un storage **nuestro**, no en el almacenamiento por defecto del workspace. Así se pueden auditar, mover o borrar sin depender del workspace, y la cátedra puede leer `gold` con un simple `GRANT`.

---

## 2. Flujo de datos por capa

```mermaid
flowchart LR
  subgraph F["Fuentes"]
    K["F1 · Kaggle CSV<br/>flights · airlines · airports"]
    OM["F2 · Open-Meteo<br/>Historical API (ERA5)"]
    NG["F3 · Nager.Date<br/>feriados (opcional)"]
  end

  subgraph B["bronze · copia fiel + linaje"]
    VOL[/"volumen flights_raw<br/>(los 3 CSV)"/]
    BF["flights · airlines · airports"]
    BW["weather_raw<br/>JSON por aeropuerto y mes"]
    BE["ingestion_errors"]
  end

  subgraph S["silver · tipado y validado"]
    WA["weather_airports<br/>ranking de orígenes"]
    SF["flights"]
    SQ["flights_quarantine"]
    CM["airport_code_map<br/>(octubre BTS → IATA)"]
    SW["weather_hourly<br/>aeropuerto × hora local"]
    DQ["dq_results"]
  end

  subgraph G["gold · productos"]
    STAR["Gold A · fact_flights<br/>+ dim_date · dim_airline<br/>dim_airport · dim_weather"]
    ML["Gold B · ml_flight_delay_training"]
  end

  K -- "subida manual" --> VOL --> BF
  OM -- "API REST con control de cuota" --> BW
  BF --> WA
  WA -- "aeropuertos a consultar<br/>(se cargaron los 322)" --> BW
  BF --> SF & SQ & CM
  BW --> SW
  SF & SW -. controles .-> DQ
  BF & BW -. "lo que no se pudo ingestar" .-> BE
  SF --> STAR & ML
  SW -- "solo top 50 (rank ≤ 50)" --> STAR & ML
  NG -.-> STAR & ML
```

Las líneas punteadas son registros de control (errores de ingesta y resultados de calidad) y la fuente opcional F3. El clima se cargó para los 322 aeropuertos, pero Gold usa solo los 50 de origen con más vuelos (`rank <= 50`), como pide la consigna.

| Capa | Tablas | Re-ejecución | Detalle |
|---|---|---|---|
| **bronze** | `flights`, `airlines`, `airports`, `weather_raw`, `ingestion_errors` | Reemplazo completo (CSV) o `MERGE` por aeropuerto y mes (clima); los errores se agregan como historial | Todo como texto o JSON crudo, con `_source`, `_source_file`, `_batch_id`, `_ingested_at` |
| **silver** | `weather_airports`, `flights`, `flights_quarantine`, `airport_code_map`, `weather_hourly`, `airlines`, `airports`, `dq_results` | `overwrite` con `replaceWhere` sobre el rango de fechas de la corrida | Tipos, clave única, cuarentena con motivo, controles `error` (frenan) y `warn` (se registran) |
| **gold** | `fact_flights`, `dim_date`, `dim_airline`, `dim_airport`, `dim_weather`, resultados `q1_…` a `q3_…`; `ml_flight_delay_training` con su diccionario y su registro de exclusiones | Dimensiones y diccionario: reemplazo completo. Hechos y tabla de ML: `replaceWhere` por rango de fechas | Estrella con miembro -1 en cada dimensión; clima solo top 50 (D21 a D32) |

**Cruce vuelos-clima:** aeropuerto de origen + hora local de salida programada redondeada hacia abajo, contra `silver.weather_hourly.weather_ts_local`. Solo para los 50 aeropuertos de origen con más vuelos; el resto queda sin clima (ver D3, D7 y D14 en [decisiones.md](decisiones.md)).

---

## 3. Del repositorio a la ejecución

```mermaid
flowchart LR
  DEV["Cada integrante<br/>rama + PR"] --> MAIN["main en GitHub"]
  MAIN --> GITF["Git folder en el workspace<br/>(para desarrollar y mirar)"]
  MAIN --> JOBRUN["Corrida del Job<br/>clona main (git_source)"]
  JOBRUN --> T["Tareas spark_python_task<br/>jobs/*.py"]
  T --> PKG["src/tpi_vuelos<br/>(lógica)"]
  T --> CFG["config/base.toml<br/>+ parámetros del Job"]
```

- **Un cambio en el código llega a la ejecución así:** PR unido a `main` → la próxima corrida del Job clona `main` y ejecuta los archivos de `jobs/`. No hay copias pegadas en el workspace.
- **Organización del código**, que hace legible la arquitectura:

  | Carpeta | Qué tiene |
  |---|---|
  | `src/tpi_vuelos/<tema>/<capa>.py` | La lógica: funciones puras arriba (con tests) y la parte Spark abajo |
  | `src/tpi_vuelos/tasks/` | Una tarea por tabla, con argumentos (`--catalog`, `--start-date`, `--end-date`, `--batch-id`, `--dry-run`) |
  | `jobs/` | Puntos de entrada finos: agregan `src/` al path y llaman a la tarea. Es lo que ejecuta el Job |
  | `config/base.toml` | Toda la configuración (catálogo, tablas, fechas, límites de la API). Los parámetros del Job la pisan |
  | `tests/` | Pruebas con pytest que corren sin Databricks |

- **Parámetros de entorno:** el mismo Job corre contra otro catálogo con `--catalog` y otro rango con `--start-date` / `--end-date`.
- **Cómputo:** serverless. No hay clusters ociosos que paguen por estar prendidos y no hace falta runtime de ML. La justificación completa va con el diseño del Job.

---

## 4. Infraestructura: guía paso a paso

> ⚠️ **Crédito limitado (USD 100).** Antes de crear algo, revisar la sección 5: puede que ya exista. La Storage Account Standard LRS y el Access Connector cuestan muy poco (el storage se paga por GB guardado y por operación); lo que más gasta es el cómputo de Databricks. **No crear un segundo workspace.**

Se puede hacer desde el Portal de Azure o con la CLI (`az`). Los nombres son sugerencias: si ya hay recursos creados, usar los existentes y anotarlos en la tabla de la sección 6.

### 4.1 Recursos de Azure

```bash
RG=<a completar>          # Resource Group donde ya está el workspace
LOC=<a completar>         # la misma región del workspace (p. ej. eastus2)
SA=<a completar>          # Storage Account: minúsculas y números, sin guiones, única en Azure
CONT=lakehouse            # contenedor
AC=ac-dataeng-grupo1      # Access Connector

# Storage Account ADLS Gen2: --hns true activa el hierarchical namespace (eso la hace "Gen2")
az storage account create -n $SA -g $RG -l $LOC --sku Standard_LRS --kind StorageV2 --hns true
az storage container create --account-name $SA -n $CONT --auth-mode login

# Access Connector: la identidad con la que Unity Catalog entra al storage
az databricks access-connector create -n $AC -g $RG -l $LOC --identity-type SystemAssigned
```

Después, darle permiso al Access Connector sobre la Storage Account: *Storage Account → Access control (IAM) → Add role assignment →* rol **Storage Blob Data Contributor** *→ Managed identity →* el Access Connector.

**Etiquetas para el costo:** agregar a los tres recursos (y al Job) las mismas etiquetas, por ejemplo `proyecto=tpi-vuelos`, `equipo=grupo-1`, `materia=data-engineering`. La consigna pide poder atribuir el gasto.

### 4.2 Unity Catalog

Requiere permisos de administración del metastore (o `CREATE STORAGE CREDENTIAL` y `CREATE EXTERNAL LOCATION`).

1. **Storage Credential:** *Catalog Explorer → External data → Credentials → Create credential →* tipo *Azure Managed Identity*, pegando el **Resource ID** del Access Connector. Nombre sugerido: `sc_grupo1`.
2. **External Location:**

   ```sql
   CREATE EXTERNAL LOCATION IF NOT EXISTS el_grupo1_lakehouse
     URL 'abfss://<contenedor>@<storage-account>.dfs.core.windows.net/'
     WITH (STORAGE CREDENTIAL sc_grupo1)
     COMMENT 'Lakehouse del TPI Vuelos - Grupo 1';
   ```

   En *Catalog Explorer*, el botón **Test connection** de la External Location confirma que los permisos están bien.
3. **Catálogo con ubicación propia** (si todavía no existe así; ver sección 5):

   ```sql
   CREATE CATALOG IF NOT EXISTS vuelos_grupo_1
     MANAGED LOCATION 'abfss://<contenedor>@<storage-account>.dfs.core.windows.net/vuelos_grupo_1';
   CREATE SCHEMA IF NOT EXISTS vuelos_grupo_1.bronze;
   CREATE SCHEMA IF NOT EXISTS vuelos_grupo_1.silver;
   CREATE SCHEMA IF NOT EXISTS vuelos_grupo_1.gold;
   CREATE VOLUME IF NOT EXISTS vuelos_grupo_1.bronze.flights_raw;
   ```

### 4.3 Permisos

- **Grupo:** `USE CATALOG` y `CREATE TABLE` / `MODIFY` / `SELECT` sobre los esquemas, para las integrantes que corren tareas.
- **Cátedra, lectura de `gold`:** no se aplica, porque el TP se presenta en vivo (decidido el 16/12/2026). Si hiciera falta, `gold_star` lo otorga al completar `gold.reader_principal` en la config:

  ```sql
  GRANT USE CATALOG ON CATALOG vuelos_grupo_1 TO `<cátedra>`;
  GRANT USE SCHEMA, SELECT ON SCHEMA vuelos_grupo_1.gold TO `<cátedra>`;
  ```

- **GitHub:** el repo se muestra en la presentación.

---

## 5. Cómo verificar lo que ya existe

El catálogo `vuelos_grupo_1` y el volumen `bronze.flights_raw` ya existen. Lo que falta saber es **dónde guardan los datos**. Estas consultas son de metadatos y no procesan datos (igual necesitan un cómputo prendido unos segundos):

```sql
-- ¿El catálogo tiene ubicación propia? Mirar "Storage Root" / "Storage Location".
-- Si está vacío o apunta al almacenamiento por defecto del metastore, NO usa nuestra ADLS.
DESCRIBE CATALOG EXTENDED vuelos_grupo_1;

-- External Locations y credenciales existentes
SHOW EXTERNAL LOCATIONS;
SHOW STORAGE CREDENTIALS;

-- Dónde está el volumen con los CSV
DESCRIBE VOLUME vuelos_grupo_1.bronze.flights_raw;
```

- **Si `Storage Root` apunta a `abfss://…` de una Storage Account del grupo:** la infraestructura está. Solo falta completar la sección 6 y sacar las capturas de la sección 7.
- **Si no:** hay que crear lo de la sección 4. Cambiar la ubicación de un catálogo que ya tiene tablas implica **volver a cargarlas** en un catálogo nuevo; como todo el pipeline es re-ejecutable y se parametriza con `--catalog`, se puede hacer corriendo las tareas contra el catálogo nuevo. Esa decisión se toma en grupo, considerando el crédito.

---

## 6. Inventario de la infraestructura del grupo

| Recurso | Nombre | Notas |
|---|---|---|
| Suscripción | Azure for Students (de Judith) | |
| Resource Group | `rg-datos-curso` | todos los recursos del TP |
| Workspace de Databricks | `adw-mcd2026daraengineering` | Brazil South, Premium, tipo serverless |
| Storage Account (ADLS Gen2) | `lunamcdde` | Chile Central, Standard LRS, *hierarchical namespace* activado; contenedor `tp-vuelos-grupo1` (el TP, separado de la práctica) |
| Access Connector | `acd-luna` | identidad administrada del sistema; rol Storage Blob Data Contributor sobre `lunamcdde` |
| Storage Credential | `luna-azure-containar-class-practice_azuremanagedidentity_1794669142992` | apunta a `acd-luna`; dueña Judith |
| External Location | `el_tpi_vuelos` | `abfss://tp-vuelos-grupo1@lunamcdde.dfs.core.windows.net/`; dueña Judith, ALL PRIVILEGES para Mariángeles |
| Catálogo | `vuelos_grupo_1` | dueña Mariángeles; managed location `abfss://tp-vuelos-grupo1@lunamcdde.dfs.core.windows.net/vuelos_grupo_1` |
| Volumen de CSV | `vuelos_grupo_1.bronze.flights_raw` | |
| Lectura para la cátedra | no se otorga | el TP se presenta en vivo |

**Decisiones y observaciones:**

- **Se reusó la Storage Account `lunamcdde`**, que ya estaba en el Resource Group del workspace, en lugar de crear otra. Está en **Chile Central** y el workspace en **Brazil South**: cada lectura y escritura cruza de región (algo más de latencia y costo de transferencia). Con el volumen del TP (unos pocos GB) el costo es bajo; en producción se pondría el storage en la misma región que el workspace.
- **Mudanza del catálogo (15/12/2026).** El catálogo se había creado sin ubicación propia (Storage Root vacío: "Default Storage"). Se renombró a `vuelos_grupo_1_old`, se creó `vuelos_grupo_1` con la managed location de arriba y se copiaron las 11 tablas con `DEEP CLONE` (mismas filas, verificado tabla por tabla), los CSV del volumen y los permisos. No se volvió a llamar a la API del clima. `DEEP CLONE` no copia el comentario de la tabla (sí los de columnas): se copiaron aparte. El renombre se hizo con la API (`databricks catalogs update --new-name`), porque el SQL no lo admite.
- **Test connection de `el_tpi_vuelos`:** Read, List, Write, Delete, Path Exists y Hierarchical Namespace en verde. **File Events Read** falla porque Event Grid no está registrado en la suscripción de estudiante; sirve para ingestas por notificación de archivos (Auto Loader), que el pipeline no usa.

No anotar acá claves, tokens ni secretos: con el Access Connector no hacen falta.

---

## 7. Evidencias para el informe

- [x] Captura del Resource Group con sus recursos (workspace, Storage Account, Access Connector) y sus etiquetas: `docs/img/azure_rg_overview.png` y `docs/img/azure_rg_tags.png`, en la sección 3.4 del informe.
- [x] Captura de la Storage Account con *hierarchical namespace* activado: `docs/img/azure_storage_hns.png`.
- [x] Captura del rol asignado al Access Connector sobre la Storage Account: `docs/img/azure_storage_iam.png`.
- [x] Captura de la External Location con **Test connection** OK: `docs/img/uc_external_location_test.png`.
- [x] Ubicación del catálogo en nuestra ADLS (pestaña *Details*, equivalente a `DESCRIBE CATALOG EXTENDED vuelos_grupo_1`): `docs/img/uc_catalog_details.png`.
- [x] El Job toma el código de GitHub (`git_source`), no de un Git folder del workspace. La ruta con el commit de `main` se ve en el error de `docs/img/repair_3_error.png`.
- [x] Los `GRANT` a la cátedra: no se aplicaron, porque el TP se presenta en vivo. El mecanismo está listo (`gold.reader_principal` en la config y `gold_star`), explicado en la sección 3.4 del informe.
- [x] El DAG del Job: `docs/img/job_dag.png`, en la sección 9.4 del informe.
- [x] Corrida completa (16/12/2026, 6 min 24 s): `docs/img/job_run_ok_graph.png` y `docs/img/job_run_ok_timeline.png`.
- [x] Falla a propósito y *repair run*: `docs/img/repair_*.png`, con el guion en `docs/repair_run.md`.
- [ ] Costo de la corrida (Cost analysis o `system.billing.usage`).
