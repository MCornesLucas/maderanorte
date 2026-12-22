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

# PARAMETERS CELL ********************

reprocesar_todo = False

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# trozas medidas por el escáner
inicio = time.time()

def nuevas_de_bronze(bronze: str, destino: str):
    """Solo lo que entró a bronze después de la última carga de silver."""
    b = spark.read.table(bronze)
    if existe(destino) and not reprocesar_todo:
        desde = spark.sql(f"SELECT MAX(_ingesta_ts) FROM {destino}").first()[0]
        if desde:
            b = b.filter(F.col("_ingesta_ts") > F.lit(desde))
    return b

t = (nuevas_de_bronze("lh_bronze.trozas", "lh_silver.trozas")
     .withColumn("rodal_id", F.upper(F.trim("rodal_id")))
     .withColumn("especie", F.lower(F.trim("especie"))))

regla_ok = (F.col("troza_id").isNotNull() & F.col("rodal_id").isNotNull()
            & (F.col("volumen_m3") > 0) & (F.col("diam_punta_fina_cm") > 0) & (F.col("largo_m") > 0))
n_err = registrar_errores(t.filter(~regla_ok), "lh_silver.trozas", "clave nula o medida no positiva")

t = (ultimo_por_clave(t.filter(regla_ok), ["troza_id"])
     .drop("_origen", "_archivo")
     .withColumn("conicidad_cm_m", F.round((F.col("diam_punta_gruesa_cm") - F.col("diam_punta_fina_cm"))
                                           / F.col("largo_m"), 2))
     .withColumn("clase_diametrica", F.concat(                       # clases de 5 cm: "25-29"
         (F.floor(F.col("diam_punta_fina_cm") / 5) * 5).cast("int").cast("string"), F.lit("-"),
         (F.floor(F.col("diam_punta_fina_cm") / 5) * 5 + 4).cast("int").cast("string"))))
n1 = merge_delta(t, "lh_silver.trozas", ["troza_id"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# producción de tablas por troza y producto
p = nuevas_de_bronze("lh_bronze.produccion", "lh_silver.produccion")
ok_p = (F.col("volumen_verde_m3") >= 0) & F.col("producto_id").isNotNull()
n_err += registrar_errores(p.filter(~ok_p), "lh_silver.produccion", "volumen negativo o producto nulo")
p = ultimo_por_clave(p.filter(ok_p), ["troza_id", "producto_id"]).drop("_origen", "_archivo")
n2 = merge_delta(p, "lh_silver.produccion", ["troza_id", "producto_id"])

log_run("nb_silver_trozas", "ok", n1 + n2, f"errores={n_err}", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(trozas=n1, produccion=n2, errores=n_err)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
