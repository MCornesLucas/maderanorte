# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

origen = "trozas"        # maestros | trozas | produccion | paradas | secado | paquetes | pedidos | reclamos
mover_procesados = True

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

inicio = time.time()
ESQUEMAS = {
    "trozas": "troza_id STRING, fecha DATE, turno INT, linea STRING, rodal_id STRING, especie STRING, "
              "diam_punta_fina_cm DOUBLE, diam_punta_gruesa_cm DOUBLE, largo_m DOUBLE, "
              "curvatura_mm_m DOUBLE, rajadura_punta BOOLEAN, volumen_m3 DOUBLE",
    "produccion": "troza_id STRING, fecha DATE, linea STRING, producto_id STRING, piezas INT, "
                  "volumen_verde_m3 DOUBLE",
    "paradas": "fecha DATE, linea STRING, turno INT, minutos INT, motivo STRING, planificada BOOLEAN",
    "secado": "carga_id STRING, camara_id STRING, inicio TIMESTAMP, fin TIMESTAMP, especie STRING, "
              "espesor_mm INT, volumen_m3 DOUBLE, ch_inicial DOUBLE, ch_final DOUBLE, "
              "defectos_pct DOUBLE, vapor_t DOUBLE",
    "paquetes": "paquete_id STRING, fecha_produccion DATE, linea STRING, producto_id STRING, "
                "volumen_m3 DOUBLE, rodales STRING, contenedor_id STRING",
    "pedidos": "pedido_id STRING, fecha DATE, cliente_id STRING, producto_id STRING, volumen_m3 DOUBLE, "
               "precio_usd_m3 DOUBLE, fecha_prometida DATE, fecha_embarque DATE, contenedor_id STRING",
}
MAESTROS = ["rodales", "productos", "clientes", "camaras"]
ruta = ruta_files("lh_bronze", f"landing/{origen}")
try:
    archivos = [f for f in notebookutils.fs.ls(ruta) if not f.isDir]
except Exception as e:                            # la carpeta no existe: no llegó nada
    archivos, aviso = [], str(e)[:300]
else:
    aviso = ""
if not archivos:
    log_run("nb_bronze_archivos", "sin_archivos", 0, f"{origen} {ruta} {aviso}", inicio)
    salir(filas=0, origen=origen)

try:
    if origen == "maestros":
        filas = 0
        for nombre in MAESTROS:                       # foto completa: se reemplaza
            df = con_auditoria(spark.read.option("header", True).option("inferSchema", True)
                               .csv(f"{ruta}/{nombre}.csv"), nombre)
            sobrescribir(df, f"lh_bronze.{nombre}")
            filas += df.count()
        geo = (spark.read.option("multiLine", True).json(f"{ruta}/rodales.geojson")
               .select(F.explode("features").alias("f"))
               .select(F.col("f.properties.rodal_id").alias("rodal_id"),
                       F.col("f.properties.area_ha").alias("area_ha"),
                       F.to_json("f.geometry").alias("geometria_json")))
        sobrescribir(con_auditoria(geo, "rodales_geo"), "lh_bronze.rodales_geo")
    elif origen == "reclamos":
        df = con_auditoria(spark.read.json(f"{ruta}/*.jsonl"), origen)
        df.write.format("delta").mode("append").saveAsTable("lh_bronze.reclamos")
        filas = df.count()
    else:
        df = (spark.read.option("header", True).schema(ESQUEMAS[origen])
              .option("mode", "PERMISSIVE").csv(f"{ruta}/*.csv"))
        df = con_auditoria(df, origen)
        df.write.format("delta").mode("append").saveAsTable(f"lh_bronze.{origen}")
        filas = df.count()

    if mover_procesados and origen != "maestros":
        for f in notebookutils.fs.ls(ruta):
            notebookutils.fs.mv(f.path, f.path.replace("/landing/", "/procesado/"), True)
    log_run("nb_bronze_archivos", "ok", filas, origen, inicio)
except Exception as e:
    log_run("nb_bronze_archivos", "error", 0, f"{origen}: {e}", inicio)
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(filas=filas, origen=origen)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
