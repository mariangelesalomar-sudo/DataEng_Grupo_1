# Dashboard del TPI (Databricks AI/BI)

Un dashboard de Databricks con 4 páginas. Lee las tablas de Gold y `silver.dq_results`: no escribe ninguna tabla. La decisión de usar AI/BI está en [D38](../docs/decisiones.md).

| Página | Qué muestra | De dónde sale |
|---|---|---|
| **Demoras** | Vuelos, % que llega tarde y retraso medio de llegada, por mes y por aerolínea. Filtros por aerolínea, aeropuerto de origen y feriado | Consulta 1, sobre `gold.fact_flights` y sus dimensiones |
| **Clima** | Retraso de salida según la lluvia y el viento, en los 10 aeropuertos más grandes | Consulta 2, el mismo `.sql` que corre el Job |
| **Rutas** | Las 10 rutas con más retraso de llegada, con 1.000 vuelos o más | Consulta 3, el mismo `.sql` que corre el Job |
| **Gold B y calidad** | Filas y % de atrasos de cada parte (entrenar, validar, probar). Controles de calidad de la última corrida | `gold.ml_flight_delay_training`, `silver.dq_results` |

## Archivos

- `tpi_vuelos.lvdash.json`: el dashboard. **No se edita a mano** y **no se edita desde la interfaz de Databricks**: el próximo deploy pisa esos cambios.
- `generar.py`: arma el `.json`. Las consultas 2 y 3 salen de `src/tpi_vuelos/gold/sql/`, así que el dashboard muestra lo mismo que el informe.
- `databricks.yml`: el bundle del dashboard. Es aparte del Job, así que si el dashboard falla no frena el despliegue del Job.

## Cambiar algo

1. Editar `generar.py`.
2. Correr `python dashboard/generar.py`.
3. Hacer commit de los dos archivos.

El test `tests/test_dashboard.py` falla si el `.json` quedó viejo.

## Desplegarlo (gasta crédito: pedir OK al grupo antes)

1. **Elegir un SQL Warehouse:** en Databricks, SQL Warehouses. Usar el más chico (2X-Small), serverless y con apagado automático a los 5 minutos. Copiar su ID, que está en Overview, "Name and ID".
2. **Desplegar:**

   ```bash
   cd dashboard
   databricks bundle validate --var="warehouse_id=<id>"
   databricks bundle deploy   --var="warehouse_id=<id>"
   ```

   El deploy solo crea el dashboard: no corre nada. **Gasta solo el warehouse, mientras alguien mira el dashboard.** Las 4 páginas leen unos 6 millones de filas, así que tarda segundos.
3. **Abrir y publicar:** abrirlo en Dashboards, "TPI Vuelos 2015 (Grupo 1)". Para la cátedra, usar Publish. Cada persona ve los datos con sus propios permisos (`embed_credentials: false`), así que la cátedra necesita lectura sobre `vuelos_grupo_1` y permiso de uso del warehouse.

Si al abrirlo un gráfico no carga, el error de la consulta aparece en el mismo widget. El SQL se probó en un Spark local con datos de prueba, pero el formato del `.json` recién se valida al desplegar. Si hay que ajustarlo, el arreglo va en `generar.py`.
