-- =========================================================================
-- 1. MODELADO ANALÍTICO: ESQUEMA ESTRELLA EN CAPA GOLD (lumina_gold)
-- =========================================================================

-- Dimensión 1: Geografía y Demografía de los 8 Condados (Censo INE)
CREATE OR REPLACE TABLE `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_zona_censo` AS
SELECT DISTINCT
  zona_origen AS zona_key,
  condado_nombre,
  poblacion_total,
  pct_adultos_mayores,
  pct_jovenes_sin_auto,
  CASE 
    WHEN (pct_adultos_mayores + pct_jovenes_sin_auto) > 55 THEN 'PRIORIDAD_ALTA_ALIMENTADOR'
    ELSE 'DEMANDA_ESTANDAR'
  END AS prioridad_primera_ultima_milla
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_silver.viajes_multimodales_silver`;

-- Dimensión 2: Franjas Horarias y Congestión (Uber Movement)
CREATE OR REPLACE TABLE `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_tiempo_trafico` AS
SELECT DISTINCT
  franja_horaria AS franja_key,
  CASE 
    WHEN franja_horaria LIKE 'Punta%' THEN 'Hora Punta (Congestión Crítica)'
    WHEN franja_horaria = 'Valle_Tarde' THEN 'Hora Valle (Flujo Moderado)'
    ELSE 'Horario Nocturno (Baja Demanda)'
  END AS descripcion_franja,
  IF(franja_horaria LIKE 'Punta%', TRUE, FALSE) AS es_hora_punta
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_silver.viajes_multimodales_silver`;

-- Dimensión 3: Flota y Telemetría de Sensores IoT (Array of Things / OART)
CREATE OR REPLACE TABLE `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_vehiculo_sensor` AS
SELECT DISTINCT
  sensor_id AS sensor_key,
  tipo_vehiculo,
  estado_alerta_oart,
  IF(estado_alerta_oart = 'CRITICA_MANTENIMIENTO', 'Requiere Revisión Taller OART', 'Operativo') AS accion_mantenimiento
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_silver.viajes_multimodales_silver`;

-- Tabla de Hechos Central (Fact Table) Clusterizada por Zona y Franja
CREATE OR REPLACE TABLE `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fact_viajes_multimodales`
CLUSTER BY zona_key, franja_key AS
SELECT
  trip_id,
  pasajero_id,
  tarjeta_hash,
  zona_origen AS zona_key,
  franja_horaria AS franja_key,
  sensor_id AS sensor_key,
  distancia_km,
  tarifa_usd,
  costo_por_km,
  velocidad_promedio_kmh,
  vibracion_hz
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_silver.viajes_multimodales_silver`;

-- =========================================================================
-- 2. GOBIERNO DE DATOS: ENMASCARAMIENTO PII Y REGLAS DE CALIDAD
-- =========================================================================

-- Función de enmascaramiento para proteger Identidad y Tarjeta del Pasajero (PII)
CREATE OR REPLACE FUNCTION `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fn_enmascarar_pii`(valor STRING)
RETURNS STRING AS (
  CONCAT(SPLIT(valor, '-')[SAFE_OFFSET(0)], '-******')
);

-- Vista Segura de Consumo Analítico (Data Domain: Movilidad Ciudadana)
CREATE OR REPLACE VIEW `project-ea8d593a-1749-4fa5-b8d.lumina_gold.vw_analitica_segura_lumina` AS
SELECT
  f.trip_id,
  `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fn_enmascarar_pii`(f.pasajero_id) AS pasajero_enmascarado,
  `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fn_enmascarar_pii`(f.tarjeta_hash) AS tarjeta_enmascarada,
  z.condado_nombre,
  z.prioridad_primera_ultima_milla,
  t.descripcion_franja,
  v.tipo_vehiculo,
  v.accion_mantenimiento,
  f.distancia_km,
  f.tarifa_usd,
  f.costo_por_km,
  f.velocidad_promedio_kmh
FROM `project-ea8d593a-1749-4fa5-b8d.lumina_gold.fact_viajes_multimodales` f
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_zona_censo` z ON f.zona_key = z.zona_key
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_tiempo_trafico` t ON f.franja_key = t.franja_key
JOIN `project-ea8d593a-1749-4fa5-b8d.lumina_gold.dim_vehiculo_sensor` v ON f.sensor_key = v.sensor_key;
