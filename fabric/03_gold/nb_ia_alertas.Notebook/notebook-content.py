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

version_prompt = "alertas_v1"
fecha_proceso = ""          # vacío = último día con producción; "2026-11-21" para practicar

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

%run nb_lib_ia

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# candidatas calculadas por reglas (la IA no decide qué es una alerta)
inicio = time.time()
vl = notebookutils.variableLibrary.getLibrary("vl_madera")
UMBRAL, MAX_POR_TIPO = float(vl.umbral_desvio_rend), int(vl.ia_max_por_tipo)
CH_MIN, CH_MAX = float(vl.ch_min), float(vl.ch_max)
hoy = (date.fromisoformat(fecha_proceso) if fecha_proceso
       else spark.sql("SELECT MAX(fecha) FROM lh_gold.fact_trozas").first()[0])
d = lambda n: F.lit(hoy - timedelta(days=n))

# 1. Rendimiento por debajo de lo esperado para la materia prima (últimos 3 días)
usd_m3_tabla = spark.sql("SELECT SUM(valor_usd) / SUM(volumen_verde_m3) FROM lh_gold.fact_produccion").first()[0]
par = (spark.read.table("lh_silver.paradas")
       .filter(~F.col("planificada") & F.col("fecha").between(d(2), F.lit(hoy)))
       .groupBy("linea").agg(F.sum("minutos").alias("min_paradas"),
                             F.max_by("motivo", "minutos").alias("parada_mas_larga")))
rend = (spark.read.table("lh_gold.desvio_rendimiento_turno").filter(F.col("fecha").between(d(2), F.lit(hoy)))
        .groupBy("linea").agg(F.sum("m3_trozas").alias("m3_trozas"), F.sum("m3_tablas").alias("m3_tablas"),
                              F.sum(F.col("rend_esperado") * F.col("m3_trozas")).alias("_esp"),
                              F.sum(F.when(F.col("desvio") < -UMBRAL, 1).otherwise(0)).alias("turnos_bajo"),
                              F.count("*").alias("turnos"))
        .withColumn("rend_real", F.round(F.col("m3_tablas") / F.col("m3_trozas"), 3))
        .withColumn("rend_esperado", F.round(F.col("_esp") / F.col("m3_trozas"), 3))
        .withColumn("desvio_puntos", F.round(100 * (F.col("rend_real") - F.col("rend_esperado")), 1))
        .filter(F.col("desvio_puntos") < -100 * UMBRAL)
        .join(par, "linea", "left")
        .select(F.lit("rendimiento").alias("tipo"), F.col("linea").alias("objeto"), "rend_real",
                "rend_esperado", "desvio_puntos", "turnos_bajo", "turnos", "min_paradas", "parada_mas_larga",
                F.round(F.col("m3_trozas") * (F.col("rend_esperado") - F.col("rend_real")), 1)
                 .alias("m3_perdidos"),
                F.round(F.col("m3_trozas") * (F.col("rend_esperado") - F.col("rend_real")) * usd_m3_tabla)
                 .alias("importe_usd")))

# 2. Cámaras de secado con cargas fuera del rango de humedad (últimos 30 días)
sec = (spark.read.table("lh_gold.fact_secado").filter(F.to_date("fin").between(d(29), F.lit(hoy)))
       .groupBy("camara_id").agg(
           F.count("*").alias("cargas"),
           F.sum(F.when((F.col("ch_final") > CH_MAX + 0.5) | (F.col("ch_final") < CH_MIN - 0.5), 1)
                 .otherwise(0)).alias("cargas_fuera"),
           F.round(F.avg("ch_final"), 1).alias("ch_final_prom"),
           F.round(F.avg("defectos_pct"), 1).alias("defectos_pct_prom"),
           F.round(F.sum("volumen_m3")).alias("m3_secados"))
       .filter("cargas_fuera >= 2")
       .select(F.lit("secado").alias("tipo"), F.col("camara_id").alias("objeto"), "cargas", "cargas_fuera",
               "ch_final_prom", "defectos_pct_prom", "m3_secados",
               F.lit(f"{CH_MIN:g}-{CH_MAX:g} %").alias("rango_objetivo")))

# 3. Pedidos sin embarcar que vencen en 14 días o ya vencieron, contra el stock seco del producto
stock = (spark.read.table("lh_gold.fact_stock").filter("estado = 'seco'")
         .groupBy("producto_id").agg(F.sum("volumen_m3").alias("stock_seco_m3")))
ped = (spark.read.table("lh_gold.fact_pedidos")
       .filter((F.col("fecha_embarque").isNull() | (F.col("fecha_embarque") > F.lit(hoy)))
               & (F.col("fecha") <= F.lit(hoy)) & (F.col("fecha_prometida") <= d(-14)))
       .join(spark.read.table("lh_gold.dim_cliente").select("cliente_id", "pais", "mercado"), "cliente_id")
       .join(stock, "producto_id", "left").fillna({"stock_seco_m3": 0.0})
       .select(F.lit("pedido").alias("tipo"), F.col("pedido_id").alias("objeto"), "cliente_id", "pais",
               "mercado", "producto_id", "volumen_m3", F.round("stock_seco_m3", 1).alias("stock_seco_m3"),
               F.col("fecha_prometida").cast("string").alias("fecha_prometida"),
               (F.col("fecha_prometida") < F.lit(hoy)).alias("atrasado"),
               F.round("valor_usd").alias("importe_usd")))

# 4. Contenedores para la UE con rodales sin polígono (EUDR)
sin_geo = spark.read.table("lh_gold.dim_rodal").filter("tiene_poligono = 'Sin_poligono'").select("rodal_id")
eudr = (spark.read.table("lh_gold.fact_trazabilidad").join(sin_geo, "rodal_id")
        .join(spark.read.table("lh_gold.dim_cliente").filter("requiere_eudr")
              .select("cliente_id", "pais"), "cliente_id")
        .filter(F.col("fecha_embarque") >= d(30))
        .groupBy("contenedor_id", "pedido_id", "pais")
        .agg(F.collect_set("rodal_id").alias("rodales_sin_poligono"),
             F.round(F.sum("volumen_m3"), 1).alias("m3_afectados"))
        .select(F.lit("eudr").alias("tipo"), F.col("contenedor_id").alias("objeto"), "pedido_id", "pais",
                F.array_join("rodales_sin_poligono", ", ").alias("rodales_sin_poligono"), "m3_afectados"))

# Top N por tipo: que 40 pedidos no tapen una falla de la línea
w = Window.partitionBy("tipo").orderBy(F.col("importe_usd").desc_nulls_last())
candidatas = (rend.unionByName(sec, allowMissingColumns=True).unionByName(ped, allowMissingColumns=True)
              .unionByName(eudr, allowMissingColumns=True)
              .withColumn("_n", F.row_number().over(w)).filter(F.col("_n") <= MAX_POR_TIPO).drop("_n"))
alertas = [{k: v for k, v in r.asDict().items() if v is not None} for r in candidatas.collect()]
print(len(alertas), "alertas candidatas")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# caché, llamada a AI Functions y escritura
for a in alertas:
    a["_clave"] = clave_cache(a, version_prompt)
ya = set()
if existe("lh_control.ia_cache"):
    ya = {r.clave for r in spark.read.table("lh_control.ia_cache").select("clave").collect()}
nuevas = [a for a in alertas if a["_clave"] not in ya]
usar_ia = ia_habilitada(vl)
modelo_ia = configurar_ia(vl)

ESQ = "clave STRING, tipo STRING, objeto STRING, importe_usd DOUBLE, datos STRING"
pend = spark.createDataFrame(
    [(a["_clave"], a["tipo"], a["objeto"], float(a.get("importe_usd") or 0),
      json.dumps({k: v for k, v in a.items() if k != "_clave"}, ensure_ascii=False, default=str))
     for a in nuevas], ESQ)

t0 = time.time()
if nuevas and usar_ia:
    res = generar(pend, PROMPT_ALERTA, ALERTA, "alerta_ia")
else:                                              # IA apagada en la Variable Library: quedan las reglas
    res = pend
    for k in ALERTA:
        res = res.withColumn(k, F.lit(None).cast("string"))
    res = res.withColumn("ok", F.lit(False)).withColumn("error", F.lit("ia_deshabilitada"))
res = (res.withColumn("fecha_proceso", F.lit(hoy))
          .select("fecha_proceso", "clave", "tipo", "objeto", "importe_usd", "datos", *ALERTA, "ok", "error")
          .cache())
n = res.count()
if n:
    res.write.format("delta").mode("append").saveAsTable("lh_gold.alertas_ia")
    (res.filter("ok").select("clave", F.current_timestamp().alias("ts"))
        .write.format("delta").mode("append").saveAsTable("lh_control.ia_cache"))
errores = res.filter("NOT ok").count() if usar_ia else 0
if n and usar_ia:
    (spark.createDataFrame([(hoy, n, errores, None, None, round((time.time() - t0) / n, 2),
                             modelo_ia, version_prompt)],
                           "fecha_proceso DATE, llamadas BIGINT, errores BIGINT, tokens_in BIGINT, "
                           "tokens_out BIGINT, seg_prom DOUBLE, modelo STRING, version_prompt STRING")
          .write.format("delta").mode("append").saveAsTable("lh_control.ia_log"))

log_run("nb_ia_alertas", "ok" if errores == 0 else "parcial", n, f"errores={errores} ia={usar_ia}", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(alertas=n, errores=errores)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
