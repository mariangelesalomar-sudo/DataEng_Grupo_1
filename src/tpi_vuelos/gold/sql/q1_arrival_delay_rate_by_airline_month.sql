-- Consigna, consulta 1: tasa de vuelos con llegada demorada 15 minutos o más, por aerolínea y mes.
-- Usa solo la tabla de hechos y sus dimensiones.
-- Denominador: vuelos completados (ni cancelados ni desviados), los únicos que tienen llegada.
-- Para correrla en el SQL editor, reemplazar {fact_flights}, {dim_airline} y {dim_date} por
-- vuelos_grupo_1.gold.fact_flights, vuelos_grupo_1.gold.dim_airline y vuelos_grupo_1.gold.dim_date.
SELECT
  a.airline_code,
  a.airline_name,
  d.year,
  d.month,
  d.month_name,
  count(*) AS completed_flights,
  count_if(f.is_arrival_delayed_15) AS delayed_flights,
  round(100 * count_if(f.is_arrival_delayed_15) / count(*), 2) AS delayed_rate_pct
FROM {fact_flights} f
JOIN {dim_airline} a ON a.airline_key = f.airline_key
JOIN {dim_date} d ON d.date_key = f.date_key
WHERE f.is_completed
GROUP BY a.airline_code, a.airline_name, d.year, d.month, d.month_name
ORDER BY a.airline_code, d.year, d.month
