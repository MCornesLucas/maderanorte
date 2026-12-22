# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_silver",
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

# paradas de línea, secado, paquetes, pedidos y reclamos
inicio = time.time()
total = 0

# Paradas: el origen no trae clave; se arma con un hash de las columnas que la identifican
pa = (spark.read.table("lh_bronze.paradas")
      .withColumn("parada_id", F.sha2(F.concat_ws("|", "fecha", "linea", "turno", "motivo", "minutos"), 256)))
pa = ultimo_por_clave(pa, ["parada_id"]).drop("_origen", "_archivo")
total += merge_delta(pa, "lh_silver.paradas", ["parada_id"])

# Secado: una fila por carga de cámara
se = spark.read.table("lh_bronze.secado")
ok = (F.col("fin") > F.col("inicio")) & F.col("ch_final").between(3, 40) & (F.col("volumen_m3") > 0)
registrar_errores(se.filter(~ok), "lh_silver.secado", "fechas o humedad inconsistentes")
se = (ultimo_por_clave(se.filter(ok), ["carga_id"]).drop("_origen", "_archivo")
      .withColumn("horas", F.round((F.unix_timestamp("fin") - F.unix_timestamp("inicio")) / 3600, 1)))
total += merge_delta(se, "lh_silver.secado", ["carga_id"])

# Paquetes: la lista de rodales pasa de texto "R001;R007" a array
pq = (ultimo_por_clave(spark.read.table("lh_bronze.paquetes"), ["paquete_id"]).drop("_origen", "_archivo")
      .withColumn("rodales", F.split("rodales", ";")))
total += merge_delta(pq, "lh_silver.paquetes", ["paquete_id"])

pe = ultimo_por_clave(spark.read.table("lh_bronze.pedidos"), ["pedido_id"]).drop("_origen", "_archivo")
total += merge_delta(pe, "lh_silver.pedidos", ["pedido_id"])

# Reclamos: texto limpio para la IA
rc = (spark.read.table("lh_bronze.reclamos")
      .dropDuplicates(["reclamo_id"])
      .withColumn("fecha", F.to_date("fecha"))
      .withColumn("texto", F.regexp_replace(F.trim("texto"), r"\s+", " "))
      .filter(F.length("texto") > 5)
      .drop("_origen", "_archivo"))
total += merge_delta(rc, "lh_silver.reclamos", ["reclamo_id"])

log_run("nb_silver_operacion", "ok", total, "", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(filas=total)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
