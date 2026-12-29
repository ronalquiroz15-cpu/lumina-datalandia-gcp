CREATE OR REPLACE VIEW `project-ea8d593a-1749-4fa5-b8d.lumina_gold.vw_kpi_movilidad_condados` AS
SELECT
  z.condado_nombre,
  z.prioridad_primera_ultima_milla,
  z.pct_adultos_mayores,
  z.pct_jovenes_sin_auto,
  t.descripcion_franja,
  v.tipo_vehiculo,
  COUNT(f.trip_id) AS total_viajes,
  ROUND(AVG(f.distancia_km), 2) AS distancia_promedio_km,
  ROUND(AVG(f.costo_por_km), 2) AS costo_promedio_usd_km,
  ROUND(AVG(f.velocidad_promedio_kmh), 1) AS velocidad_promedio_kmh
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fact_viajes_multimodales` f
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_zona_censo` z ON f.zona_key = z.zona_key
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_tiempo_trafico` t ON f.franja_key = t.franja_key
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_vehiculo_sensor` v ON f.sensor_key = v.sensor_key
GROUP BY 1, 2, 3, 4, 5, 6;

CREATE OR REPLACE VIEW `project-ea8d593a-1749-4fa5-b8d.lumina_gold.vw_kpi_mantenimiento_oart` AS
SELECT
  v.sensor_key AS sensor_id,
  z.condado_nombre,
  v.estado_alerta_oart,
  v.accion_mantenimiento,
  COUNT(f.trip_id) AS lecturas_registradas,
  ROUND(MAX(f.vibracion_hz), 1) AS vibracion_maxima_hz,
  ROUND(AVG(f.vibracion_hz), 1) AS vibracion_promedio_hz
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fact_viajes_multimodales` f
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_vehiculo_sensor` v ON f.sensor_key = v.sensor_key
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_zona_censo` z ON f.zona_key = z.zona_key
GROUP BY 1, 2, 3, 4;
