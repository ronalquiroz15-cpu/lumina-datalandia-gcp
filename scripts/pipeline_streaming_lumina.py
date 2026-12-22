import json
from datetime import datetime, timezone
from google.cloud import pubsub_v1, bigquery

PROJECT_ID = "project-ea8d593a-1749-4fa5-b8d"
TOPIC_ID = "lumina-eventos-streaming"
SUB_ID = "lumina-eventos-sub"
TABLE_ID = f"{PROJECT_ID}.lumina_silver.eventos_telemetria_realtime"

# 1. Crear tabla destino en BigQuery para eventos en tiempo real
bq_client = bigquery.Client(project=PROJECT_ID)
schema = [
    bigquery.SchemaField("evento_id", "STRING"),
    bigquery.SchemaField("vehiculo_id", "STRING"),
    bigquery.SchemaField("tipo_unidad", "STRING"),
    bigquery.SchemaField("zona_actual", "STRING"),
    bigquery.SchemaField("velocidad_kmh", "FLOAT"),
    bigquery.SchemaField("vibracion_hz", "FLOAT"),
    bigquery.SchemaField("alerta_operativa", "STRING"),
    bigquery.SchemaField("timestamp_ingesta", "TIMESTAMP"),
]
table = bigquery.Table(TABLE_ID, schema=schema)
bq_client.create_table(table, exists_ok=True)

# 2. Publicar flujo de eventos en vivo hacia Cloud Pub/Sub
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

eventos_vivo = [
    {"evento_id": "EVT-9001", "vehiculo_id": "BUS-ALIM-101", "tipo_unidad": "Bus_Alimentador", "zona_actual": "Zona_1", "velocidad_kmh": 21.5, "vibracion_hz": 34.2},
    {"evento_id": "EVT-9002", "vehiculo_id": "TREN-OART-04", "tipo_unidad": "Tren_OART", "zona_actual": "Zona_1", "velocidad_kmh": 58.0, "vibracion_hz": 86.4},
    {"evento_id": "EVT-9003", "vehiculo_id": "BUS-ALIM-205", "tipo_unidad": "Bus_Alimentador", "zona_actual": "Zona_3", "velocidad_kmh": 19.8, "vibracion_hz": 41.0},
    {"evento_id": "EVT-9004", "vehiculo_id": "TREN-OART-07", "tipo_unidad": "Tren_OART", "zona_actual": "Zona_5", "velocidad_kmh": 62.3, "vibracion_hz": 29.5},
    {"evento_id": "EVT-9005", "vehiculo_id": "BUS-ALIM-312", "tipo_unidad": "Bus_Alimentador", "zona_actual": "Zona_2", "velocidad_kmh": 23.1, "vibracion_hz": 79.8},
    {"evento_id": "EVT-9006", "vehiculo_id": "TREN-OART-02", "tipo_unidad": "Tren_OART", "zona_actual": "Zona_6", "velocidad_kmh": 55.4, "vibracion_hz": 31.0},
]

for ev in eventos_vivo:
    publisher.publish(topic_path, json.dumps(ev).encode("utf-8")).result()
print(f"📡 {len(eventos_vivo)} eventos publicados en tiempo real en Pub/Sub.")

# 3. Consumir desde la suscripcion, enriquecer alerta en baja latencia e insertar en BigQuery
subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(PROJECT_ID, SUB_ID)
response = subscriber.pull(request={"subscription": sub_path, "max_messages": 10}, timeout=10)

filas_bq = []
ack_ids = []
for msg in response.received_messages:
    data = json.loads(msg.message.data.decode("utf-8"))
    alerta = "CRITICA_MANTENIMIENTO_OART" if data["vibracion_hz"] > 75.0 else "OPERACION_NORMAL"
    data["alerta_operativa"] = alerta
    data["timestamp_ingesta"] = datetime.now(timezone.utc).isoformat()
    filas_bq.append(data)
    ack_ids.append(msg.ack_id)

if filas_bq:
    errors = bq_client.insert_rows_json(TABLE_ID, filas_bq)
    if not errors:
        subscriber.acknowledge(request={"subscription": sub_path, "ack_ids": ack_ids})
        print(f"✅ {len(filas_bq)} eventos Streaming procesados e insertados en BigQuery en tiempo real.")
