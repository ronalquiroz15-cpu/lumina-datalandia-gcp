# Sistema de Transporte Inteligente "Lumina" (DataLandia Metropolitan)

Arquitectura Big Data híbrida (**Batch + Streaming**) implementada en **Google Cloud Platform (GCP)** bajo enfoque **Open-Core** (Apache Beam, Cloud Storage, Pub/Sub y BigQuery).

## Estructura del Repositorio
* `scripts/generar_datos_lumina.py`: Generación de datasets simulados (NYC TLC, Uber Movement, Array of Things IoT, Censo INE) hacia la capa `bronze/`.
* `scripts/pipeline_batch_lumina.py`: Pipeline unificado en **Apache Beam** para limpieza de calidad, conversión métrica y cruce por `Zona_1..Zona_8` y `Franja_Horaria` hacia `lumina_silver`.
* `scripts/pipeline_streaming_lumina.py`: Ingesta de telemetría GPS y alertas de vibración OART en tiempo real vía **Cloud Pub/Sub** hacia BigQuery.
* `sql/modelado_y_gobierno_lumina.sql`: Modelado dimensional en **Esquema Estrella** (`lumina_gold`), políticas de calidad y enmascaramiento dinámico de datos sensibles (PII).

## Autor
* **Ronald Miguel Quiroz Hernández** — Curso: Data Engineering (Universidad Científica del Sur)
