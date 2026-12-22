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

# precisión del modelo de rendimiento con las trozas de la última semana
inicio = time.time()
spark.sql("""CREATE TABLE IF NOT EXISTS lh_control.ml_metricas
             (fecha_calculo DATE, modelo STRING, mae_7d DOUBLE, trozas BIGINT) USING DELTA""")
spark.sql("""
  INSERT INTO lh_control.ml_metricas
  SELECT current_date(), 'rendimiento', AVG(ABS(t.rendimiento - p.rend_esperado)), COUNT(*)
  FROM lh_gold.pred_rendimiento p JOIN lh_gold.fact_trozas t ON t.troza_id = p.troza_id
  WHERE t.fecha BETWEEN date_sub(current_date(), 7) AND date_sub(current_date(), 1)""")
# Si el MAE semanal supera en más de 20 % al de la validación (0,034 en la prueba): reentrenar y
# revisar si cambió el origen de las trozas (nuevos rodales, otro diámetro medio).

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# mantenimiento: compactar y limpiar versiones viejas
# No se hace VACUUM corto sobre fact_trazabilidad ni eudr_contenedores: son evidencia para EUDR y FSC.
for t in ["lh_silver.trozas", "lh_silver.produccion", "lh_gold.fact_trozas", "lh_gold.fact_produccion", "lh_control.run_log"]:
    if existe(t):
        spark.sql(f"OPTIMIZE {t}")
        spark.sql(f"VACUUM {t} RETAIN 168 HOURS")
log_run("nb_ctl_semanal", "ok", 0, "", inicio)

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
