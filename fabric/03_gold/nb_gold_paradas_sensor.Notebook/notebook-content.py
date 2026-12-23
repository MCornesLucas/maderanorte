# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

%run nb_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# minutos de parada que midió el sensor contra los que se anotaron en el parte, por día y línea.
# lh_bronze.estado_linea es un acceso directo (shortcut) a la tabla de eh_madera: no copia datos.
# Está en shortcuts.metadata.json de lh_bronze: un notebook no tiene permiso para crearlo.
inicio = time.time()
MIN_TURNO = 960                                            # dos turnos de 8 horas
COBERTURA_MIN = 0.8                                        # días con menos señal no se comparan
spark.sql("CREATE TABLE IF NOT EXISTS lh_gold.paradas_sensor (fecha DATE, linea STRING, min_medidos INT, "
          "cobertura DOUBLE, min_parada_sensor INT, min_parada_parte INT, min_sin_registrar INT) USING DELTA")

if not existe("lh_bronze.estado_linea"):                   # workspace sin tiempo real
    log_run("nb_gold_paradas_sensor", "omitido", 0, "falta el acceso directo lh_bronze.estado_linea", inicio)
    salir(estado="omitido")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# un minuto cuenta como parada si el sensor informó "parada" en ese minuto; el día es el de Uruguay (UTC-3)
local = F.col("ts") - F.expr("INTERVAL 3 HOURS")
sensor = (spark.read.table("lh_bronze.estado_linea")
          .withColumn("fecha", F.to_date(local)).withColumn("minuto", F.date_trunc("minute", local))
          .filter(F.hour("minuto").between(6, 21))
          .groupBy("fecha", "linea", "minuto").agg(F.max(F.expr("int(estado = 'parada')")).alias("parada"))
          .groupBy("fecha", "linea").agg(F.count("*").cast("int").alias("min_medidos"),
                                         F.sum("parada").cast("int").alias("min_parada_sensor"))
          .withColumn("cobertura", F.round(F.col("min_medidos") / MIN_TURNO, 3))
          .filter(F.col("cobertura") >= COBERTURA_MIN))
parte = (spark.read.table("lh_silver.paradas").groupBy("fecha", "linea")
         .agg(F.sum("minutos").cast("int").alias("min_parada_parte")))
# solo días con parte cargado: si todavía no llegó, no son minutos sin registrar
dias_parte = spark.read.table("lh_silver.trozas").select("fecha", "linea").distinct()
salida = (sensor.join(dias_parte, ["fecha", "linea"]).join(parte, ["fecha", "linea"], "left")
          .fillna({"min_parada_parte": 0})
          .withColumn("min_sin_registrar", F.col("min_parada_sensor") - F.col("min_parada_parte"))
          .select("fecha", "linea", "min_medidos", "cobertura", "min_parada_sensor", "min_parada_parte",
                  "min_sin_registrar"))
n = merge_delta(salida, "lh_gold.paradas_sensor", ["fecha", "linea"])
display(salida)
log_run("nb_gold_paradas_sensor", "ok", n, "", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(filas=n)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
