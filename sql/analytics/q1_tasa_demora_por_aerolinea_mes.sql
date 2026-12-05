-- Q1. Tasa de vuelos con llegada demorada 15 minutos o más, por aerolínea y mes.
-- Denominador: vuelos completados (is_arrival_delayed_15 es null en cancelados y desviados).
-- Ejecutar después de: USE CATALOG <catalogo>;
SELECT
  a.airline_code,
  a.airline_name,
  d.year,
  d.month,
  SUM(f.flight_count)                                   AS vuelos_programados,
  COUNT(f.is_arrival_delayed_15)                        AS vuelos_completados,
  SUM(CAST(f.is_arrival_delayed_15 AS INT))             AS vuelos_demorados_15,
  ROUND(AVG(CAST(f.is_arrival_delayed_15 AS DOUBLE)), 4) AS tasa_demora_15
FROM gold.fact_flights f
JOIN gold.dim_airline a ON f.airline_key = a.airline_key
JOIN gold.dim_date d    ON f.date_key = d.date_key
GROUP BY a.airline_code, a.airline_name, d.year, d.month
ORDER BY a.airline_code, d.year, d.month
