# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_control",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

fecha_control = ""          # vacío = último día recibido en bronze; "2026-12-12" para practicar
version_prompt = "vigia_v1"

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

# controles: cada uno dice si la falla es del DATO o del PROCESO
inicio = time.time()
b = spark.read.table("lh_bronze.trozas")
dia = (date.fromisoformat(fecha_control) if fecha_control
       else b.agg(F.max("fecha")).first()[0])
res = []

def control(nombre, objeto, origen, ok, valor, esperado, evidencia):
    res.append((dia, nombre, objeto, origen, bool(ok), str(valor), str(esperado), evidencia))

# Historia diaria por línea, contando trozas únicas tal como llegaron (bronze no se corrige)
diaria = (b.groupBy("fecha", "linea")
          .agg(F.countDistinct("troza_id").alias("trozas"), F.avg("diam_punta_fina_cm").alias("diam"))
          .filter(F.col("fecha").between(F.lit(dia - timedelta(days=42)), F.lit(dia))).toPandas())
for linea in ["L1", "L2"]:
    h = diaria[diaria.linea == linea]
    hoy, antes = h[h.fecha == dia], h[h.fecha < dia].sort_values("fecha").tail(28)
    # 1. Frescura (DATO): ¿llegó el día?
    control("frescura", linea, "DATO", len(hoy) == 1, len(hoy), 1,
            f"última fecha recibida de {linea}: {h.fecha.max()}")
    if hoy.empty or antes.empty:
        continue
    n, prom = int(hoy.trozas.iloc[0]), float(antes.trozas.mean())
    # 2. Volumen (DATO): entre 50 % y 150 % del promedio de 28 días hábiles
    control("volumen", linea, "DATO", 0.5 * prom <= n <= 1.5 * prom, n, round(prom),
            f"{n} trozas recibidas; promedio de 28 días: {prom:.0f}")
    # 3. Distribución (DATO): diámetro medio dentro de 3 desvíos de lo habitual
    d, m, s = float(hoy.diam.iloc[0]), float(antes.diam.mean()), float(antes.diam.std())
    control("distribucion_diametro", linea, "DATO", abs(d - m) <= 3 * s, round(d, 1),
            f"{m:.1f} ± {3 * s:.1f}", f"diámetro medio {d:.1f} cm contra {m:.1f} cm habitual")

# 4. Rangos y nulos (DATO): filas del día con medidas imposibles o sin rodal
malas = b.filter((F.col("fecha") == F.lit(dia)) & (F.col("rodal_id").isNull() | (F.col("volumen_m3") <= 0)
                 | ~F.col("diam_punta_fina_cm").between(10, 80))).count()
total = b.filter(F.col("fecha") == F.lit(dia)).count()
control("rangos_y_nulos", "trozas", "DATO", malas <= 0.01 * max(total, 1), malas, "≤ 1 %",
        f"{malas} de {total} filas sin rodal o con medidas imposibles")

# 5. Reconciliación (PROCESO): todo id que entró a bronze está en silver o en errores
ids_b = b.filter(F.col("fecha") == F.lit(dia)).select("troza_id").distinct()
ids_s = spark.read.table("lh_silver.trozas").filter(F.col("fecha") == F.lit(dia)).select("troza_id")
ids_e = (spark.read.table("lh_control.dq_errores").filter("tabla = 'lh_silver.trozas'")
         .select(F.get_json_object("registro", "$.troza_id").alias("troza_id")))
perdidas = ids_b.join(ids_s, "troza_id", "left_anti").join(ids_e, "troza_id", "left_anti").count()
control("reconciliacion_bronze_silver", "trozas", "PROCESO", perdidas == 0, perdidas, 0,
        f"{perdidas} trozas en bronze que no están en silver ni en lh_control.dq_errores")

n_s = ids_s.count()
n_g = spark.read.table("lh_gold.fact_trozas").filter(F.col("fecha") == F.lit(dia)).count()
control("reconciliacion_silver_gold", "trozas", "PROCESO", n_s == n_g, n_g, n_s,
        f"silver {n_s} trozas, gold {n_g}")

# 6. Balance físico (PROCESO o medición): una troza no puede dar más tablas que su volumen
imposibles = (spark.read.table("lh_gold.fact_trozas")
              .filter((F.col("fecha") == F.lit(dia))
                      & (F.col("volumen_tablas_m3") > F.col("volumen_m3"))).count())
control("balance_fisico", "fact_trozas", "PROCESO", imposibles == 0, imposibles, 0,
        f"{imposibles} trozas con más m³ de tablas que de troza")

# 7. Ejecución (PROCESO): notebooks con error en las últimas 24 horas
errores = (spark.read.table("lh_control.run_log")
           .filter((F.col("estado") == "error")
                   & (F.col("ts") >= F.expr("current_timestamp() - INTERVAL 24 HOURS")))
           .select("notebook", "detalle").collect())
control("ejecucion", "pipeline", "PROCESO", not errores, len(errores), 0,
        "; ".join(f"{r.notebook}: {r.detalle[:80]}" for r in errores) or "sin errores")

resultados = spark.createDataFrame(res, "fecha_control DATE, control STRING, objeto STRING, "
                                        "origen_falla STRING, ok BOOLEAN, valor STRING, esperado STRING, "
                                        "evidencia STRING")
(resultados.withColumn("ts", F.current_timestamp())
           .write.format("delta").mode("append").saveAsTable("lh_control.dq_resultados"))
hallazgos = [r.asDict() for r in resultados.filter("NOT ok").collect()]
display(resultados)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# diagnóstico redactado por la IA (solo si hay hallazgos)
vl = notebookutils.variableLibrary.getLibrary("vl_madera")
diag = None
if hallazgos and ia_habilitada(vl):
    configurar_ia(vl)
    entrada = spark.createDataFrame([(json.dumps(hallazgos, ensure_ascii=False, default=str),)],
                                    "hallazgos STRING")
    r = generar(entrada, PROMPT_VIGIA, DIAGNOSTICO, "diagnostico_vigia").first()
    if r.ok:
        diag = {k: r[k] for k in DIAGNOSTICO}
if hallazgos and diag is None:                     # sin IA o con error: diagnóstico armado por reglas
    origenes = {h["origen_falla"] for h in hallazgos}
    tipo = "dato_y_proceso" if len(origenes) > 1 else origenes.pop().lower()
    diag = {"titulo": f"{len(hallazgos)} controles con falla"[:80], "tipo": tipo,
            "resumen": " | ".join(h["evidencia"] for h in hallazgos)[:400],
            "avisar_a": "responsable del origen" if tipo == "dato" else "equipo de datos",
            "accion": "Revisar la evidencia en lh_control.dq_resultados"}
if not hallazgos:
    diag = {"titulo": "Sin observaciones", "tipo": "dato", "resumen": "Todos los controles pasaron.",
            "avisar_a": "equipo de datos", "accion": "Ninguna"}

(spark.createDataFrame([(dia, len(hallazgos), version_prompt, *diag.values())],
                       "fecha_control DATE, hallazgos INT, version_prompt STRING, titulo STRING, "
                       "tipo STRING, resumen STRING, avisar_a STRING, accion STRING")
      .withColumn("ts", F.current_timestamp())
      .write.format("delta").mode("append").saveAsTable("lh_control.vigia_diagnosticos"))
log_run("nb_ctl_vigia", "ok", len(hallazgos), diag["titulo"], inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(hallazgos=len(hallazgos), tipo=diag["tipo"] if hallazgos else "ninguno")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
