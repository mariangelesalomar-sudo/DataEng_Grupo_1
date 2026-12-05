-- Q2. Retraso promedio de salida según precipitación y viento,
-- para los 10 aeropuertos de origen con más vuelos.
-- Ejecutar después de: USE CATALOG <catalogo>;
WITH top10 AS (
  SELECT origin_airport_key, SUM(flight_count) AS vuelos
  FROM gold.fact_flights
  WHERE origin_airport_key <> -1
  GROUP BY origin_airport_key
  ORDER BY vuelos DESC
  LIMIT 10
)
SELECT
  o.airport_code                    AS origen,
  w.precipitation_category,
  w.wind_category,
  COUNT(f.departure_delay)          AS vuelos_con_salida,
  ROUND(AVG(f.departure_delay), 2)  AS retraso_salida_promedio_min
FROM gold.fact_flights f
JOIN top10 t             ON f.origin_airport_key = t.origin_airport_key
JOIN gold.dim_airport o  ON f.origin_airport_key = o.airport_key
JOIN gold.dim_weather w  ON f.weather_key = w.weather_key
GROUP BY o.airport_code, t.vuelos, w.precipitation_category, w.wind_category
ORDER BY t.vuelos DESC, origen, w.precipitation_category, w.wind_category
