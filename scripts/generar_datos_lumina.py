import csv, random

random.seed(42)

# 1. Dataset NYC TLC (Viajes de Taxis/Buses) - Incluye registros sucios para validar calidad
with open("nyc_tlc_viajes.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["trip_id", "pasajero_id", "tarjeta_hash", "zona_origen", "franja_horaria", "distancia_millas", "tarifa_usd", "tipo_vehiculo"])
    zonas = [f"Zona_{i}" for i in range(1, 9)]
    franjas = ["Punta_Manana", "Valle_Tarde", "Punta_Noche", "Madrugada"]
    for i in range(1, 501):
        dist = round(random.uniform(0.8, 15.0), 2)
        tarifa = round(dist * random.uniform(1.8, 2.5), 2)
        if i % 50 == 0:
            dist = 0.0
            tarifa = -5.0
        w.writerow([f"TRP-{i:04d}", f"USR-{random.randint(1000,9999)}", f"CARD-{random.randint(100000,999999)}",
                    random.choice(zonas), random.choice(franjas), dist, tarifa, random.choice(["Bus_Alimentador", "Taxi_Compartido"])])

# 2. Dataset Uber Movement (Velocidades promedio y congestion por zona/franja)
with open("uber_movement_trafico.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["zona_origen", "franja_horaria", "velocidad_promedio_kmh", "tiempo_traslado_min"])
    for z in [f"Zona_{i}" for i in range(1, 9)]:
        for fr in ["Punta_Manana", "Valle_Tarde", "Punta_Noche", "Madrugada"]:
            vel = round(random.uniform(18.0, 26.0), 1) if "Punta" in fr else round(random.uniform(32.0, 48.0), 1)
            w.writerow([z, fr, vel, round(60 / vel * 10, 1)])

# 3. Dataset Array of Things (Sensores IoT / Trenes OART)
with open("iot_sensores_oart.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["sensor_id", "zona_origen", "franja_horaria", "temperatura_c", "vibracion_hz", "estado_alerta"])
    for i in range(1, 161):
        vib = round(random.uniform(15.0, 95.0), 1)
        alerta = "CRITICA_MANTENIMIENTO" if vib > 75.0 else "NORMAL"
        w.writerow([f"OART-SNS-{i:03d}", f"Zona_{(i%8)+1}", random.choice(["Punta_Manana", "Valle_Tarde", "Punta_Noche", "Madrugada"]),
                    round(random.uniform(22.0, 68.0), 1), vib, alerta])

# 4. Dataset Censo INE (Poblacion y necesidad de primera/ultima milla)
with open("censo_ine_poblacion.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["zona_origen", "condado_nombre", "poblacion_total", "pct_adultos_mayores", "pct_jovenes_sin_auto"])
    condados = ["Central", "Norte", "Sur", "Este", "Oeste", "Bahia", "Industrial", "Valle"]
    for idx, c in enumerate(condados, 1):
        w.writerow([f"Zona_{idx}", f"Condado_{c}", random.randint(800000, 1500000),
                    round(random.uniform(14.0, 28.0), 1), round(random.uniform(25.0, 45.0), 1)])

print("✅ 4 Datasets generados localmente.")
