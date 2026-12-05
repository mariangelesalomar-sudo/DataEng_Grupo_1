-- Q3. Las 10 rutas (origen-destino) con mayor retraso promedio de llegada,
-- solo rutas con al menos 1.000 vuelos programados.
-- Ejecutar después de: USE CATALOG <catalogo>;
SELECT
  o.airport_code                  AS origen,
  de.airport_code                 AS destino,
  SUM(f.flight_count)             AS vuelos,
  ROUND(AVG(f.arrival_delay), 2)  AS retraso_llegada_promedio_min
FROM gold.fact_flights f
JOIN gold.dim_airport o  ON f.origin_airport_key = o.airport_key
JOIN gold.dim_airport de ON f.destination_airport_key = de.airport_key
WHERE f.origin_airport_key <> -1 AND f.destination_airport_key <> -1
GROUP BY o.airport_code, de.airport_code
HAVING SUM(f.flight_count) >= 1000
ORDER BY retraso_llegada_promedio_min DESC
LIMIT 10
