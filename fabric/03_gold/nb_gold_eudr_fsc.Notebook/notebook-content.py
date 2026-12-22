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

# PARAMETERS CELL ********************

dias = 60                    # contenedores embarcados en los últimos N días (y los pendientes)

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

# paquete de geolocalización por contenedor para la declaración de debida diligencia (EUDR)
inicio = time.time()
geo = spark.read.table("lh_silver.rodales_geo")
rod = spark.read.table("lh_gold.dim_rodal").select("rodal_id", "predio", "superficie_ha")
ue = spark.read.table("lh_gold.dim_cliente").filter("requiere_eudr").select("cliente_id", "pais")

por_cont = (spark.read.table("lh_gold.fact_trazabilidad").join(ue, "cliente_id")
    .filter(F.col("fecha_embarque").isNull()
            | (F.col("fecha_embarque") >= F.date_sub(F.current_date(), dias)))
    .select("contenedor_id", "pedido_id", "cliente_id", "pais", "fecha_embarque", "rodal_id").distinct()
    .join(rod, "rodal_id", "left").join(geo, "rodal_id", "left"))

def feature(r) -> dict:
    return {"type": "Feature",
            "properties": {"ProductionPlace": f"{r.predio} - {r.rodal_id}", "ProducerCountry": "UY",
                           "Area": float(r.area_ha)},
            "geometry": json.loads(r.geometria_json)}

filas = []
for cont, grupo in por_cont.toPandas().groupby("contenedor_id"):
    con_geo = grupo[grupo.geometria_json.notna()]
    faltan = sorted(grupo.loc[grupo.geometria_json.isna(), "rodal_id"])
    ruta = ruta_files("lh_gold", f"eudr/{cont}.geojson")
    coleccion = {"type": "FeatureCollection", "features": [feature(r) for r in con_geo.itertuples()]}
    notebookutils.fs.put(ruta, json.dumps(coleccion), True)
    filas.append((cont, grupo.pedido_id.iloc[0], grupo.cliente_id.iloc[0], grupo.pais.iloc[0],
                  len(grupo), ", ".join(faltan), float(con_geo.area_ha.sum()), "Incompleto" if faltan else "Completo", ruta))

eudr = spark.createDataFrame(filas, "contenedor_id STRING, pedido_id STRING, cliente_id STRING, pais STRING, "
                             "rodales INT, rodales_sin_poligono STRING, area_ha DOUBLE, completo STRING, "
                             "archivo_geojson STRING")
sobrescribir(eudr, "lh_gold.eudr_contenedores")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# control de volumen FSC: entrada de trozas contra salida de tablas, por mes y especie
balance = spark.sql("""
    SELECT date_format(t.fecha, 'yyyy-MM') AS anio_mes, t.especie,
           ROUND(SUM(t.volumen_m3), 1)                              AS m3_trozas,
           ROUND(SUM(t.volumen_tablas_m3), 1)                       AS m3_tablas,
           ROUND(SUM(t.volumen_tablas_m3) / SUM(t.volumen_m3), 4)   AS factor_conversion
    FROM lh_gold.fact_trozas t
    GROUP BY 1, 2""")
vendido = spark.sql("""
    SELECT date_format(p.fecha_produccion, 'yyyy-MM') AS anio_mes, pr.especie,
           ROUND(SUM(p.volumen_m3), 1) AS m3_vendidos_fsc
    FROM lh_silver.paquetes p JOIN lh_gold.dim_producto pr ON p.producto_id = pr.producto_id
    WHERE p.contenedor_id IS NOT NULL
    GROUP BY 1, 2""")
fsc = (balance.join(vendido, ["anio_mes", "especie"], "left").fillna({"m3_vendidos_fsc": 0.0})
       .withColumn("ok_volumen", F.col("m3_vendidos_fsc") <= F.col("m3_tablas")))
sobrescribir(fsc, "lh_gold.fsc_balance_mensual")
log_run("nb_gold_eudr_fsc", "ok", len(filas), f"incompletos={sum(1 for f in filas if f[7] == 'Incompleto')}", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(contenedores=len(filas))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
