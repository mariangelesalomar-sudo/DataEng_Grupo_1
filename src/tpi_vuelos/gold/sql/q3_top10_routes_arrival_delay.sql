-- Consigna, consulta 3: las 10 rutas (origen y destino) con mayor retraso promedio de llegada,
-- considerando solo rutas con al menos 1.000 vuelos.
-- Usa solo la tabla de hechos y sus dimensiones.
-- - Ruta = par ordenado (origen, destino): ATL -> LGA y LGA -> ATL son rutas distintas.
-- - "Al menos 1.000 vuelos" se cuenta sobre los vuelos con llegada (completados), que son los que
--   entran en el promedio: así cada promedio se apoya en 1.000 observaciones o más.
-- Para correrla en el SQL editor, reemplazar {fact_flights} y {dim_airport} por las tablas de
-- vuelos_grupo_1.gold.
WITH routes AS (
  SELECT
    f.origin_airport_key,
    f.destination_airport_key,
    count(*) AS scheduled_flights,
    count(f.arrival_delay) AS arrived_flights,
    avg(f.arrival_delay) AS avg_arrival_delay
  FROM {fact_flights} f
  WHERE f.origin_airport_key <> -1 AND f.destination_airport_key <> -1
  GROUP BY f.origin_airport_key, f.destination_airport_key
  HAVING count(f.arrival_delay) >= 1000
)
SELECT
  o.iata_code AS origin,
  o.city AS origin_city,
  d.iata_code AS destination,
  d.city AS destination_city,
  r.scheduled_flights,
  r.arrived_flights,
  round(r.avg_arrival_delay, 2) AS avg_arrival_delay_min
FROM routes r
JOIN {dim_airport} o ON o.airport_key = r.origin_airport_key
JOIN {dim_airport} d ON d.airport_key = r.destination_airport_key
ORDER BY r.avg_arrival_delay DESC, o.iata_code, d.iata_code
LIMIT 10
