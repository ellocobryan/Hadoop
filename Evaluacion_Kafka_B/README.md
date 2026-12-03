# Evaluación Final Práctica — Apache Kafka y Spark Structured Streaming (Forma B)

- **Estudiante:** Bryan Jesús Carrasco Loyola
- **Usuario GitHub:** `ellocobryan`
- **Asignatura:** Big Data — INACAP
- **Fuente de datos:** API REST CityBikes (`[https://api.citybik.es/gbfs/2/bicing/station_status.json](https://api.citybik.es/gbfs/2/bicing/station_status.json)`)
- **Dashboard público (Looker Studio):** [https://datastudio.google.com/reporting/a7616eab-d6fc-4d23-b66b-444a50f1d850](https://datastudio.google.com/reporting/a7616eab-d6fc-4d23-b66b-444a50f1d850)

---

## 1. Arquitectura y flujo implementado

1. **Ingestión (`productor_citybikes.py`):** Consulta periódicamente la API de Bicing Barcelona y publica cada estación como un mensaje JSON independiente en el tópico `bicing_abastecimiento_ellocobryan` (3 particiones, factor de replicación 1) utilizando `station_id` como clave de particionamiento.
2. **Procesamiento NRT (`procesamiento_spark.py` — Fase 1):** Consume el tópico en tiempo casi real mediante **Spark Structured Streaming** (`readStream`), aplica un esquema explícito (`StructType`) y persiste los microbatches en JSON utilizando un checkpoint exclusivo (`/tmp/checkpoint_bicing_bryan`).
3. **Cálculo analítico y deduplicación (`procesamiento_spark.py` — Fase 2):** Deduplica por `station_id` conservando exclusivamente la observación más reciente según `last_reported` mediante una función de ventana (`Window.partitionBy("station_id").orderBy(col("last_reported").desc())`), calcula los indicadores de abastecimiento y exporta el resultado a `resultados/indicadores.json`.

---

## 2. Instrucciones de ejecución

### Crear el tópico en Kafka
```bash
docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --create --topic bicing_abastecimiento_ellocobryan --partitions 3 --replication-factor 1'

docker exec -it spark-master bash -lc '/spark/bin/spark-submit --master "local[1]" --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py'
docker run --rm --network hadoop_net_pet \
  -v $(pwd)/Evaluacion_Kafka_B:/app -w /app \
  -e KAFKA_BOOTSTRAP_HOST=kafka:9092 \
  -e KAFKA_TOPIC=bicing_abastecimiento_ellocobryan \
  python:3.11-slim bash -lc 'pip install -q requests kafka-python && python productor_citybikes.py'
```
---

## 3. Resultados obtenidos (Corte `2026-12-03 18:48:15 UTC`)

- **Total de estaciones analizadas:** `547`
- **Estaciones sin bicicletas (`num_bikes_available == 0`):** `71`
- **Estaciones con bicicletas (`num_bikes_available > 0`):** `476`
- **Porcentaje de estaciones sin bicicletas:** `12.98%`
