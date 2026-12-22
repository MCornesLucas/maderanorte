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

# dimensiones
inicio = time.time()
dim_fecha = (spark.sql("SELECT explode(sequence(DATE'2025-01-01', DATE'2028-12-31', "
                       "INTERVAL 1 DAY)) AS fecha")
    .withColumn("fecha_key", F.date_format("fecha", "yyyyMMdd").cast("int"))
    .withColumn("anio", F.year("fecha"))
    .withColumn("mes", F.month("fecha"))
    .withColumn("anio_mes", F.date_format("fecha", "yyyy-MM"))
    .withColumn("semana", F.weekofyear("fecha"))
    .withColumn("dia_semana", F.dayofweek("fecha")))          # 1 = domingo
sobrescribir(dim_fecha, "lh_gold.dim_fecha")

sobrescribir(spark.read.table("lh_silver.productos_hist").filter("es_actual")
             .drop("_hash", "valido_desde", "valido_hasta", "es_actual"), "lh_gold.dim_producto")
geo = spark.read.table("lh_silver.rodales_geo").select("rodal_id", F.lit("Con_poligono").alias("tiene_poligono"))
sobrescribir(spark.read.table("lh_silver.rodales").join(geo, "rodal_id", "left")
             .fillna({"tiene_poligono": "Sin_poligono"}), "lh_gold.dim_rodal")
sobrescribir(spark.read.table("lh_silver.clientes"), "lh_gold.dim_cliente")
sobrescribir(spark.read.table("lh_silver.camaras"), "lh_gold.dim_camara")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# producción valorizada con el precio vigente a la fecha (join por rango con SCD2)
hist = spark.read.table("lh_silver.productos_hist").select(
    "producto_id", "grado", "precio_usd_m3", "valido_desde",
    F.coalesce("valido_hasta", F.lit("9999-12-31").cast("date")).alias("hasta"))
p = spark.read.table("lh_silver.produccion")
fact_produccion = (p.join(hist, (p.producto_id == hist.producto_id)
                          & p.fecha.between(hist.valido_desde, hist.hasta), "left")
    .select(p.troza_id, p.fecha, p.linea, p.producto_id, hist.grado, p.piezas, p.volumen_verde_m3,
            F.round(p.volumen_verde_m3 * hist.precio_usd_m3, 2).alias("valor_usd")))
sobrescribir(fact_produccion, "lh_gold.fact_produccion")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# una fila por troza: rendimiento en volumen y en valor
por_troza = fact_produccion.groupBy("troza_id").agg(
    F.sum("volumen_verde_m3").alias("volumen_tablas_m3"),
    F.sum(F.when(F.col("grado") != "Industrial", F.col("volumen_verde_m3")).otherwise(0))
     .alias("volumen_primera_m3"),
    F.sum("valor_usd").alias("valor_usd"))
fact_trozas = (spark.read.table("lh_silver.trozas").join(por_troza, "troza_id", "left")
    .fillna({"volumen_tablas_m3": 0.0, "volumen_primera_m3": 0.0, "valor_usd": 0.0})
    .withColumn("fecha_key", F.date_format("fecha", "yyyyMMdd").cast("int"))
    .withColumn("rendimiento", F.round(F.col("volumen_tablas_m3") / F.col("volumen_m3"), 4))
    .withColumn("valor_usd_m3_troza", F.round(F.col("valor_usd") / F.col("volumen_m3"), 2))
    .drop("_ingesta_ts"))
sobrescribir(fact_trozas, "lh_gold.fact_trozas")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# OEE diario por línea = disponibilidad x desempeño x calidad
CAPACIDAD_TROZAS_HORA = {"L1": 22, "L2": 20}                 # nominal del fabricante
MINUTOS_TURNO, TURNOS = 480, 2
cap = spark.createDataFrame(list(CAPACIDAD_TROZAS_HORA.items()), "linea STRING, trozas_hora INT")
par = spark.read.table("lh_silver.paradas").groupBy("fecha", "linea").agg(
    F.sum(F.when(F.col("planificada"), F.col("minutos")).otherwise(0)).alias("min_planificadas"),
    F.sum(F.when(~F.col("planificada"), F.col("minutos")).otherwise(0)).alias("min_no_planificadas"))
prod_dia = fact_trozas.groupBy("fecha", "linea").agg(
    F.count("*").alias("trozas"), F.sum("volumen_m3").alias("m3_trozas"),
    F.sum("volumen_tablas_m3").alias("m3_tablas"), F.sum("volumen_primera_m3").alias("m3_primera"),
    F.sum("valor_usd").alias("valor_usd"))
oee = (prod_dia.join(par, ["fecha", "linea"], "left").join(cap, "linea")
    .fillna({"min_planificadas": 0, "min_no_planificadas": 0})
    .withColumn("min_disponibles", F.lit(MINUTOS_TURNO * TURNOS) - F.col("min_planificadas"))
    .withColumn("min_operativos", F.col("min_disponibles") - F.col("min_no_planificadas"))
    .withColumn("disponibilidad", F.col("min_operativos") / F.col("min_disponibles"))
    .withColumn("desempeno", F.least(F.lit(1.0),
                F.col("trozas") / (F.col("trozas_hora") * F.col("min_operativos") / 60)))
    .withColumn("calidad", F.col("m3_primera") / F.col("m3_tablas"))
    .withColumn("oee", F.col("disponibilidad") * F.col("desempeno") * F.col("calidad"))
    .withColumn("rendimiento", F.col("m3_tablas") / F.col("m3_trozas"))
    .withColumn("fecha_key", F.date_format("fecha", "yyyyMMdd").cast("int")))
sobrescribir(oee, "lh_gold.fact_oee_diario")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# secado, pedidos y stock
CH_MIN, CH_MAX = 10.0, 12.0                                   # humedad final objetivo, % base seca
sobrescribir(spark.read.table("lh_silver.secado")
    .withColumn("fecha_key", F.date_format("fin", "yyyyMMdd").cast("int"))
    .withColumn("en_rango", F.col("ch_final").between(CH_MIN, CH_MAX))
    .withColumn("vapor_t_m3", F.round(F.col("vapor_t") / F.col("volumen_m3"), 3))
    .drop("_ingesta_ts"), "lh_gold.fact_secado")

ped = spark.read.table("lh_silver.pedidos")
fact_pedidos = (ped.join(hist, (ped.producto_id == hist.producto_id)
                         & ped.fecha.between(hist.valido_desde, hist.hasta), "left")
    .select(ped["*"], F.coalesce(ped.precio_usd_m3, hist.precio_usd_m3).alias("precio_lista"))
    .drop("precio_usd_m3", "_ingesta_ts")
    .withColumn("valor_usd", F.round(F.col("volumen_m3") * F.col("precio_lista"), 2))
    .withColumn("estado", F.when(F.col("fecha_embarque").isNotNull(), "embarcado")
                           .when(F.col("fecha_prometida") < F.current_date(), "atrasado")
                           .otherwise("pendiente"))
    .withColumn("dias_atraso", F.when(F.col("fecha_embarque").isNotNull(),
                F.greatest(F.lit(0), F.datediff("fecha_embarque", "fecha_prometida"))))
    .withColumn("fecha_key", F.date_format("fecha", "yyyyMMdd").cast("int")))
sobrescribir(fact_pedidos, "lh_gold.fact_pedidos")

# Stock: paquetes sin contenedor; seco si ya pasaron los días de secado
DIAS_SECADO = 12
pq = spark.read.table("lh_silver.paquetes")
sobrescribir(pq.filter(F.col("contenedor_id").isNull())
    .withColumn("estado", F.when(F.datediff(F.current_date(), "fecha_produccion") >= DIAS_SECADO, "seco")
                           .otherwise("en proceso"))
    .groupBy("producto_id", "estado").agg(F.round(F.sum("volumen_m3"), 1).alias("volumen_m3"),
                                          F.count("*").alias("paquetes"),
                                          F.min("fecha_produccion").alias("mas_antiguo")),
    "lh_gold.fact_stock")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# trazabilidad: contenedor -> paquete -> rodal (base de EUDR y FSC)
traz = (pq.filter(F.col("contenedor_id").isNotNull())
    .join(ped.select("contenedor_id", "pedido_id", "cliente_id", "fecha_embarque"), "contenedor_id", "left")
    .select("contenedor_id", "pedido_id", "cliente_id", "fecha_embarque", "paquete_id", "producto_id",
            "fecha_produccion", "linea", "volumen_m3", F.explode("rodales").alias("rodal_id")))
sobrescribir(traz, "lh_gold.fact_trazabilidad")

log_run("nb_gold_modelo", "ok", fact_trozas.count(), "", inicio)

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
