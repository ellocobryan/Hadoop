import os
import time
from datetime import datetime
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, from_json, row_number
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, DoubleType

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_ellocobryan")
CHECKPOINT = "/tmp/checkpoint_bicing_bryan"
RUTA_STREAM = "/tmp/bicing_stream_bryan"
RUTA_SALIDA_JSON = "/tmp/bicing_indicadores_bryan"
SEGUNDOS_STREAMING = int(os.getenv("SEGUNDOS_STREAMING", "35"))

spark = (SparkSession.builder
    .master("local[1]")
    .appName("Bicing_Barcelona_FormaB")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True)
])

print("=== FASE 1: INICIANDO SPARK STRUCTURED STREAMING ===")
entrada = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPICO)
    .option("startingOffsets", "earliest")
    .load())

estaciones_stream = (entrada
    .select(from_json(col("value").cast("string"), esquema).alias("data"))
    .select("data.*")
    .filter(col("station_id").isNotNull()))

consulta_json = (estaciones_stream.writeStream
    .format("json")
    .outputMode("append")
    .option("path", RUTA_STREAM)
    .option("checkpointLocation", CHECKPOINT)
    .start())

consulta_consola = (estaciones_stream.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 5)
    .option("checkpointLocation", CHECKPOINT + "_console")
    .start())

print("Capturando microbatches desde Kafka durante {} segundos...".format(SEGUNDOS_STREAMING))
time.sleep(SEGUNDOS_STREAMING)

consulta_json.stop()
consulta_consola.stop()
print("=== FASE 1 FINALIZADA ===")

print("\n=== FASE 2: CALCULO ANALITICO DE INDICADORES (ULTIMA OBSERVACION POR ESTACION) ===")
registros = spark.read.json(RUTA_STREAM)

ventana = Window.partitionBy("station_id").orderBy(
    col("last_reported").desc(),
    col("num_bikes_available").asc(),
    col("num_docks_available").asc()
)

ultima_obs = (registros
    .withColumn("rn", row_number().over(ventana))
    .filter(col("rn") == 1)
    .drop("rn"))

total_estaciones = ultima_obs.count()
fecha_calculo = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

if total_estaciones == 0:
    estaciones_sin_bicicletas = 0
    estaciones_con_bicicletas = 0
    porcentaje_sin_bicicletas = None
else:
    estaciones_sin_bicicletas = ultima_obs.filter(col("num_bikes_available") == 0).count()
    estaciones_con_bicicletas = ultima_obs.filter(col("num_bikes_available") > 0).count()
    porcentaje_sin_bicicletas = round((float(estaciones_sin_bicicletas) / float(total_estaciones)) * 100.0, 2)

datos_resultado = [(
    fecha_calculo,
    int(total_estaciones),
    int(estaciones_sin_bicicletas),
    int(estaciones_con_bicicletas),
    porcentaje_sin_bicicletas
)]

esquema_salida = StructType([
    StructField("fecha_calculo", StringType(), True),
    StructField("total_estaciones", IntegerType(), True),
    StructField("estaciones_sin_bicicletas", IntegerType(), True),
    StructField("estaciones_con_bicicletas", IntegerType(), True),
    StructField("porcentaje_estaciones_sin_bicicletas", DoubleType(), True)
])

df_indicadores = spark.createDataFrame(datos_resultado, schema=esquema_salida)

print("Registros totales capturados en stream: {}".format(registros.count()))
print("Estaciones unicas evaluadas (ultima observacion): {}".format(total_estaciones))
df_indicadores.show(truncate=False)

df_indicadores.coalesce(1).write.mode("overwrite").json(RUTA_SALIDA_JSON)
spark.stop()
