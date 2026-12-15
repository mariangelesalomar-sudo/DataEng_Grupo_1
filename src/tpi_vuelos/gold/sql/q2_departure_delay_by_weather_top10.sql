-- Consigna, consulta 2: retraso promedio de salida según condiciones de precipitación y de viento,
-- para los 10 aeropuertos de origen con más vuelos.
-- Usa solo la tabla de hechos y sus dimensiones.
-- - Los 10 aeropuertos se eligen por vuelos programados en la tabla de hechos (empate: código IATA).
-- - El promedio es sobre los vuelos que salieron (departure_delay no nulo) y con clima conocido.
-- Para correrla en el SQL editor, reemplazar {fact_flights}, {dim_airport} y {dim_weather} por las
-- tablas de vuelos_grupo_1.gold.
WITH top_origins AS (
  SELECT f.origin_airport_key, count(*) AS scheduled_flights
  FROM {fact_flights} f
  JOIN {dim_airport} o ON o.airport_key = f.origin_airport_key
  WHERE f.origin_airport_key <> -1
  GROUP BY f.origin_airport_key, o.iata_code
  ORDER BY scheduled_flights DESC, o.iata_code
  LIMIT 10
)
SELECT
  w.precipitation_category,
  w.wind_category,
  count(*) AS departed_flights,
  round(avg(f.departure_delay), 2) AS avg_departure_delay_min,
  round(100 * count_if(f.is_departure_delayed_15) / count(*), 2) AS departure_delayed_rate_pct
FROM {fact_flights} f
JOIN top_origins t ON t.origin_airport_key = f.origin_airport_key
JOIN {dim_weather} w ON w.weather_key = f.weather_key
WHERE w.is_known AND f.departure_delay IS NOT NULL
GROUP BY w.precipitation_category, w.precipitation_order, w.wind_category, w.wind_order
ORDER BY w.precipitation_order, w.wind_order
