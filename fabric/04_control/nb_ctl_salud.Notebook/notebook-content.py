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

# CELL ********************

%run nb_utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# falla a propósito si algo no está bien, para que avise pl_master
problemas = []

# 1. Frescura: la producción del último día hábil está cargada
ult = spark.sql("SELECT MAX(fecha) FROM lh_gold.fact_trozas").first()[0]
habiles = 2 if datetime.now().weekday() == 0 else 1          # lunes: el último hábil es el sábado
if ult is None or (datetime.now().date() - ult).days > habiles:
    problemas.append(f"fact_trozas desactualizada: última fecha {ult}")

# 2. Volumen: trozas del último día contra el promedio de 28 días por línea
vol = spark.sql("""
  WITH d AS (SELECT fecha, linea, COUNT(*) AS trozas FROM lh_gold.fact_trozas GROUP BY ALL)
  SELECT linea, MAX_BY(trozas, fecha) AS ultimo,
         AVG(CASE WHEN fecha >= date_sub((SELECT MAX(fecha) FROM d), 28) THEN trozas END) AS prom
  FROM d GROUP BY linea""").collect()
for r in vol:
    if r.prom and r.ultimo < 0.5 * r.prom:
        problemas.append(f"{r.linea}: {r.ultimo} trozas contra {r.prom:.0f} de promedio")

# 3. Balance: la producción no puede superar el volumen de trozas
malas = spark.sql("SELECT COUNT(*) FROM lh_gold.fact_trozas WHERE rendimiento > 0.85").first()[0]
if malas:
    problemas.append(f"{malas} trozas con rendimiento mayor a 85 %: revisar mediciones")

# 4. Errores de calidad del día y tasa de error de la IA
n_dq = spark.sql("SELECT COUNT(*) FROM lh_control.dq_errores WHERE ts >= current_date()").first()[0]
if n_dq > 500:
    problemas.append(f"{n_dq} errores de calidad hoy")
if existe("lh_control.ia_log"):
    ia = spark.sql("SELECT SUM(errores) AS e, SUM(llamadas) AS l FROM lh_control.ia_log "
                   "WHERE fecha_proceso >= date_sub(current_date(), 1)").first()
    if ia.l and ia.e / ia.l > 0.05:
        problemas.append(f"IA con {ia.e}/{ia.l} errores")

log_run("nb_ctl_salud", "ok" if not problemas else "alerta", len(problemas), " | ".join(problemas))
if problemas:
    raise Exception("Chequeo de salud: " + " | ".join(problemas))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
