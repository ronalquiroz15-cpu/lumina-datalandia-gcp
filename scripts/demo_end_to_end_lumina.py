import json
from datetime import datetime, timezone
from google.cloud import pubsub_v1, bigquery

PROJECT_ID = "project-ea8d593a-1749-4fa5-b8d"
TOPIC_ID = "lumina-eventos-streaming"
SUB_ID = "lumina-eventos-sub"
TABLE_RT = f"{PROJECT_ID}.lumina_silver.eventos_telemetria_realtime"

print("=================================================================")
print("🚀 INICIANDO DEMO END-TO-END: SISTEMA INTELIGENTE LUMINA (GCP)")
print("=================================================================")

# ETAPA 1: INGESTA STREAMING (CLOUD PUB/SUB)
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
ts_tag = datetime.now().strftime("%H%M%S")

eventos_demo = [
    {"evento_id": f"DEMO-{ts_tag}-01", "vehiculo_id": "TREN-OART-01", "tipo_unidad": "Tren_OART", "zona_actual": "Zona_1", "velocidad_kmh": 61.2, "vibracion_hz": 89.5},
    {"evento_id": f"DEMO-{ts_tag}-02", "vehiculo_id": "BUS-ALIM-108", "tipo_unidad": "Bus_Alimentador", "zona_actual": "Zona_4", "velocidad_kmh": 22.4, "vibracion_hz": 38.0},
    {"evento_id": f"DEMO-{ts_tag}-03", "vehiculo_id": "TREN-OART-09", "tipo_unidad": "Tren_OART", "zona_actual": "Zona_7", "velocidad_kmh": 54.8, "vibracion_hz": 81.2}
]

print("\n[1/4] 📡 Publicando eventos en vivo hacia Cloud Pub/Sub...")
for ev in eventos_demo:
    publisher.publish(topic_path, json.dumps(ev).encode("utf-8")).result()
    print(f"   -> Enviado: {ev['evento_id']} | {ev['vehiculo_id']} | Vibracion: {ev['vibracion_hz']} Hz")

# ETAPA 2: PROCESAMIENTO Y REGLAS DE NEGOCIO EN BAJA LATENCIA
print("\n[2/4] ⚙️ Consumiendo y aplicando reglas de alerta predictiva...")
subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(PROJECT_ID, SUB_ID)
response = subscriber.pull(request={"subscription": sub_path, "max_messages": 10}, timeout=10)

filas_bq, ack_ids = [], []
for msg in response.received_messages:
    data = json.loads(msg.message.data.decode("utf-8"))
    data["alerta_operativa"] = "CRITICA_MANTENIMIENTO_OART" if data["vibracion_hz"] > 75.0 else "OPERACION_NORMAL"
    data["timestamp_ingesta"] = datetime.now(timezone.utc).isoformat()
    filas_bq.append(data)
    ack_ids.append(msg.ack_id)

# ETAPA 3: PERSISTENCIA EN BIGQUERY (DATA WAREHOUSE)
bq_client = bigquery.Client(project=PROJECT_ID)
if filas_bq:
    bq_client.insert_rows_json(TABLE_RT, filas_bq)
    subscriber.acknowledge(request={"subscription": sub_path, "ack_ids": ack_ids})
    print(f"[3/4] 💾 {len(filas_bq)} registros insertados en BigQuery ({TABLE_RT}).")

# ETAPA 4: EXPOSICION DE CONSUMO (CONSULTA API / KPI CAPA GOLD)
print("\n[4/4] 📊 Exponiendo indicadores de Capa Gold (vw_kpi_movilidad_condados):")
query = f"""
SELECT condado_nombre, prioridad_primera_ultima_milla, SUM(total_viajes) AS viajes,
       ROUND(AVG(costo_promedio_usd_km), 2) AS costo_usd_km, ROUND(AVG(velocidad_promedio_kmh), 1) AS vel_kmh
FROM `{PROJECT_ID}.lumina_gold.vw_kpi_movilidad_condados`
GROUP BY 1, 2 ORDER BY viajes DESC LIMIT 5
"""
resultados = [dict(row) for row in bq_client.query(query).result()]
print(json.dumps(resultados, indent=2, ensure_ascii=False))
print("\n✅ ¡DEMO END-TO-END COMPLETADA CON EXITO!")
