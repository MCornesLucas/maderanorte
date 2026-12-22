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

# productos con historia de precios (SCD tipo 2)
inicio = time.time()
SEGUIDAS = ["descripcion", "especie", "espesor_mm", "ancho_mm", "grado", "precio_usd_m3"]
DESTINO = "lh_silver.productos_hist"

nuevos = (spark.read.table("lh_bronze.productos")
          .select("producto_id", *SEGUIDAS, F.to_date("vigente_desde").alias("vigente_desde"))
          .withColumn("producto_id", F.upper(F.trim("producto_id")))
          .withColumn("_hash", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in SEGUIDAS]), 256)))

if not existe(DESTINO):
    (nuevos.withColumnRenamed("vigente_desde", "valido_desde")
           .withColumn("valido_hasta", F.lit(None).cast("date"))
           .withColumn("es_actual", F.lit(True))
           .write.format("delta").saveAsTable(DESTINO))
else:
    actual = spark.read.table(DESTINO).filter("es_actual")
    cambios = (nuevos.alias("n").join(actual.select("producto_id", "_hash").alias("a"), "producto_id", "left")
               .filter("a._hash IS NULL OR a._hash <> n._hash").select("n.*"))
    # una copia cierra la versión vieja (merge_key = id); la otra inserta la nueva (merge_key nulo)
    cerrar = cambios.withColumn("merge_key", F.col("producto_id"))
    insertar = (cambios.join(actual.select("producto_id"), "producto_id")
                .withColumn("merge_key", F.lit(None).cast("string")))
    (DeltaTable.forName(spark, DESTINO).alias("t")
       .merge(cerrar.unionByName(insertar).alias("s"), "t.producto_id = s.merge_key AND t.es_actual = true")
       .whenMatchedUpdate(condition="t._hash <> s._hash",
                          set={"es_actual": "false", "valido_hasta": "date_sub(s.vigente_desde, 1)"})
       .whenNotMatchedInsert(values={**{c: f"s.{c}" for c in ["producto_id", "_hash", *SEGUIDAS]},
                                     "valido_desde": "s.vigente_desde",
                                     "valido_hasta": "CAST(NULL AS DATE)",
                                     "es_actual": "true"})
       .execute())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# rodales, clientes y cámaras: SCD tipo 1 (se sobrescribe)
for t, k in [("rodales", ["rodal_id"]), ("clientes", ["cliente_id"]), ("camaras", ["camara_id"])]:
    df = spark.read.table(f"lh_bronze.{t}").drop("_ingesta_ts", "_origen", "_archivo")
    merge_delta(df, f"lh_silver.{t}", k, borrar_faltantes=True)

geo = spark.read.table("lh_bronze.rodales_geo").drop("_ingesta_ts", "_origen", "_archivo")
merge_delta(geo, "lh_silver.rodales_geo", ["rodal_id"], borrar_faltantes=True)
log_run("nb_silver_maestros", "ok", nuevos.count(), "", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
