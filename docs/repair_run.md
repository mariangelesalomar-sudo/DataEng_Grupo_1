# Guion de la *repair run*

Cómo demostrar que el Job se repara re-ejecutando solo lo necesario. Es una evidencia de la sección 9.4 del informe.

## La idea

Lanzamos una corrida con un error de operador: una **fecha de fin imposible** (`2015-12-32`). Es el error más realista de un Job parametrizado, porque alguien escribe mal una fecha al lanzarlo.

- **Las tareas que usan fechas fallan en la primera línea**, al convertir la fecha (`date.fromisoformat`). Fallan **antes de leer o escribir** cualquier tabla: no queda nada a medio escribir.
- **Las tareas que no usan fechas terminan bien**: `bronze_flights`, `weather_airports` y `silver_reference`.
- Después se **repara** la corrida con la fecha corregida. Databricks vuelve a correr **solo** las tareas que fallaron y las que quedaron sin correr por depender de ellas. **No repite las tres que ya terminaron bien.**

## Antes de empezar

1. El Job desplegado tiene que ser la **versión final** (con los feriados en Gold): `databricks bundle deploy` después de unir todo a `main`.
2. Primero, la **corrida oficial completa** (todo en verde), que da la duración y el costo. La reparación se hace después, sobre la misma versión del Job.
3. **Costo:** la corrida fallida gasta poco (las tres tareas que terminan bien). La reparación cuesta parecido a una corrida completa sin esas tres, porque vuelve a correr silver y Gold.

## Paso 1: la corrida que falla

1. En **Jobs & Pipelines**, abrí `tpi_vuelos_pipeline`.
2. En la flecha al lado de **Run now**, elegí **Run now with different parameters**.
3. Cambiá **`end_date`** a **`2015-12-32`**. Dejá `catalog` y `start_date` como están.
4. 📸 **Captura 1:** el diálogo con `end_date = 2015-12-32`.
5. Hacé clic en **Run**.

### Qué va a pasar

| Tarea | Resultado | Por qué |
|---|---|---|
| `bronze_flights` | ✅ Succeeded | No usa fechas |
| `weather_airports` | ✅ Succeeded | No usa fechas |
| `silver_reference` | ✅ Succeeded | No usa fechas |
| `bronze_holidays`, `silver_flights` | ❌ Failed | Fecha inválida. Lo reintentan 1 vez al minuto y vuelven a fallar |
| `bronze_weather` | ❌ Failed | Fecha inválida. Lo reintenta 2 veces, **con 15 minutos de espera** entre cada una |
| `silver_weather`, `silver_holidays`, `gold_star`, `gold_queries`, `gold_ml_training` | ⊘ Upstream failed | No corren, porque una tarea de la que dependen falló |

- **La corrida tarda unos 30 minutos en terminar.** `bronze_weather` espera 15 minutos antes de cada reintento, por la política para los límites de la API (D33).
  - Esa espera **no gasta crédito**: no hay cómputo prendido.
  - Además, muestra los reintentos funcionando, y que reintentar no arregla un error de parámetros. Es justo lo que explica D33.
- La corrida termina en estado **Failed**.

### Capturas

- 📸 **Captura 2:** el DAG de la corrida fallida, con las tareas en verde, rojo y gris.
- 📸 **Captura 3:** el error de una tarea, por ejemplo `silver_flights`. Hacé clic en la tarea y bajá hasta el error. Tiene que decir algo como `ValueError: day is out of range for month`.

## Paso 2: la reparación

1. En la página de la corrida fallida, arriba a la derecha, hacé clic en **Repair run**.
2. En el diálogo, Databricks ya marca las tareas que fallaron y las que dependen de ellas. Las tres que terminaron bien **no** están marcadas.
3. En los parámetros del diálogo, corregí **`end_date`** a **`2015-12-31`**.
4. 📸 **Captura 4:** el diálogo de *Repair run*, con las tareas elegidas y la fecha corregida.
5. Hacé clic en **Repair run**.

Si el diálogo no deja cambiar los parámetros, la alternativa es el CLI, con el número de la corrida fallida:

```bash
databricks jobs repair-run <run_id> --rerun-all-failed-tasks --json '{"job_parameters": {"end_date": "2015-12-31"}}'
```

## Paso 3: el resultado

1. La misma corrida ahora muestra **dos intentos**: el original y la reparación. Arriba de la corrida hay un selector para pasar de uno a otro.
2. En la reparación, las 8 tareas que se repararon terminan en ✅. Las 3 que ya estaban bien **no se volvieron a correr**: conservan el resultado del primer intento.
3. 📸 **Captura 5:** el DAG de la reparación, todo en verde, con el estado final de la corrida (*Succeeded*).
4. Anotá la **duración de la reparación**, para compararla con la corrida completa.

## Qué decir en la defensa

- **Re-ejecución parcial:** el *repair* no repite lo que ya estaba bien. Ahorra tiempo y crédito.
- **Es seguro reparar:** las tareas que fallaron no escribieron nada, y las que se vuelven a correr reemplazan su rango sin duplicar (MERGE, reemplazo completo o `replaceWhere`). Correr dos veces deja el mismo resultado.
- **Por qué no alcanzan los reintentos:** un error de parámetros no se arregla reintentando. Por eso hay pocos reintentos, y el arreglo es una reparación con el parámetro corregido.
