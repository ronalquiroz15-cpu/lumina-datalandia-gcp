import csv
import io
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

PROJECT_ID = "project-ea8d593a-1749-4fa5-b8d"
BUCKET = "lumina-datalandia-ea8d593a"

class ParseCSV(beam.DoFn):
    def __init__(self, headers):
        self.headers = headers
    def process(self, line):
        row = next(csv.reader([line]))
        if row and row[0] != self.headers[0]:
            yield dict(zip(self.headers, row))

class ValidarYEnriquecer(beam.DoFn):
    def process(self, element, uber_dict, censo_dict, iot_dict):
        dist_millas = float(element["distancia_millas"])
        tarifa = float(element["tarifa_usd"])
        
        # Regla de Calidad de Datos: descartar distancia <= 0 o tarifa <= 0
        if dist_millas <= 0 or tarifa <= 0:
            return
        
        dist_km = round(dist_millas * 1.60934, 2)
        costo_km = round(tarifa / dist_km, 2)
        zona = element["zona_origen"]
        franja = element["franja_horaria"]
        llave_zf = f"{zona}|{franja}"
        
        uber = uber_dict.get(llave_zf, {"velocidad_promedio_kmh": 24.0, "tiempo_traslado_min": 25.0})
        censo = censo_dict.get(zona, {"condado_nombre": "Desconocido", "poblacion_total": 0, "pct_adultos_mayores": 0.0, "pct_jovenes_sin_auto": 0.0})
        iot = iot_dict.get(llave_zf, {"sensor_id": "OART-GEN", "vibracion_hz": 30.0, "estado_alerta": "NORMAL"})
        
        yield {
            "trip_id": element["trip_id"],
            "pasajero_id": element["pasajero_id"],
            "tarjeta_hash": element["tarjeta_hash"],
            "zona_origen": zona,
            "condado_nombre": censo["condado_nombre"],
            "franja_horaria": franja,
            "tipo_vehiculo": element["tipo_vehiculo"],
            "distancia_km": dist_km,
            "tarifa_usd": tarifa,
            "costo_por_km": costo_km,
            "velocidad_promedio_kmh": float(uber["velocidad_promedio_kmh"]),
            "poblacion_total": int(censo["poblacion_total"]),
            "pct_adultos_mayores": float(censo["pct_adultos_mayores"]),
            "pct_jovenes_sin_auto": float(censo["pct_jovenes_sin_auto"]),
            "sensor_id": iot["sensor_id"],
            "vibracion_hz": float(iot["vibracion_hz"]),
            "estado_alerta_oart": iot["estado_alerta"]
        }

def run():
    options = PipelineOptions(
        project=PROJECT_ID,
        region="us-central1",
        temp_location=f"gs://{BUCKET}/temp",
        runner="DirectRunner"
    )
    
    with beam.Pipeline(options=options) as p:
        # Leer tablas de referencia (Side Inputs)
        uber_side = (
            p
            | "LeerUber" >> beam.io.ReadFromText(f"gs://{BUCKET}/bronze/uber_movement_trafico.csv")
            | "ParseUber" >> beam.ParDo(ParseCSV(["zona_origen", "franja_horaria", "velocidad_promedio_kmh", "tiempo_traslado_min"]))

            | "KeyUber" >> beam.Map(lambda r: (f"{r['zona_origen']}|{r['franja_horaria']}", r))
        )
        
        censo_side = (
            p
            | "LeerCenso" >> beam.io.ReadFromText(f"gs://{BUCKET}/bronze/censo_ine_poblacion.csv")
            | "ParseCenso" >> beam.ParDo(ParseCSV(["zona_origen", "condado_nombre", "poblacion_total", "pct_adultos_mayores", "pct_jovenes_sin_auto"]))
            | "KeyCenso" >> beam.Map(lambda r: (r["zona_origen"], r))
        )
        
        iot_side = (
            p
            | "LeerIoT" >> beam.io.ReadFromText(f"gs://{BUCKET}/bronze/iot_sensores_oart.csv")
            | "ParseIoT" >> beam.ParDo(ParseCSV(["sensor_id", "zona_origen", "franja_horaria", "temperatura_c", "vibracion_hz", "estado_alerta"]))

            | "KeyIoT" >> beam.Map(lambda r: (f"{r['zona_origen']}|{r['franja_horaria']}", r))
        )
        
        # Flujo principal de viajes NYC TLC
        viajes_limpios = (
            p
            | "LeerViajes" >> beam.io.ReadFromText(f"gs://{BUCKET}/bronze/nyc_tlc_viajes.csv")
            | "ParseViajes" >> beam.ParDo(ParseCSV(["trip_id", "pasajero_id", "tarjeta_hash", "zona_origen", "franja_horaria", "distancia_millas", "tarifa_usd", "tipo_vehiculo"]))
            | "LimpiarYCruzar4Fuentes" >> beam.ParDo(
                ValidarYEnriquecer(),
                uber_dict=beam.pvalue.AsDict(uber_side),
                censo_dict=beam.pvalue.AsDict(censo_side),
                iot_dict=beam.pvalue.AsDict(iot_side)
            )
        )
        
        # Salida 1: Guardar respaldo en Capa Silver (Cloud Storage)
        viajes_limpios | "GuardarSilverGCS" >> beam.io.WriteToText(
            f"gs://{BUCKET}/silver/viajes_multimodales_limpios",
            file_name_suffix=".json"
        )
        
        # Salida 2: Cargar directo a BigQuery (Capa Silver)
        bq_schema = (
            "trip_id:STRING,pasajero_id:STRING,tarjeta_hash:STRING,zona_origen:STRING,"
            "condado_nombre:STRING,franja_horaria:STRING,tipo_vehiculo:STRING,distancia_km:FLOAT,"
            "tarifa_usd:FLOAT,costo_por_km:FLOAT,velocidad_promedio_kmh:FLOAT,poblacion_total:INTEGER,"
            "pct_adultos_mayores:FLOAT,pct_jovenes_sin_auto:FLOAT,sensor_id:STRING,vibracion_hz:FLOAT,"
            "estado_alerta_oart:STRING"
        )
        
        viajes_limpios | "CargarBigQuerySilver" >> beam.io.WriteToBigQuery(
            table=f"{PROJECT_ID}:lumina_silver.viajes_multimodales_silver",
            schema=bq_schema,
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        )

if __name__ == "__main__":
    run()
    print("✅ ¡PIPELINE BATCH APACHE BEAM COMPLETADO Y CARGADO EN BIGQUERY!")
