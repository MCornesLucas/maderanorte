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

contaminacion = 0.03        # proporción esperada de cargas raras (3 %)
dias_alerta = 30            # se informan las anomalías de los últimos N días
fecha_proceso = ""          # vacío = última carga terminada; "2026-11-21" para practicar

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

# entrenar, puntuar y explicar en el mismo notebook (unas cientos de cargas: pandas alcanza)
import numpy as np
from sklearn.ensemble import IsolationForest       # viene preinstalado en Fabric

inicio = time.time()
s = (spark.read.table("lh_gold.fact_secado")
     .select("carga_id", "camara_id", "especie", "espesor_mm", "inicio", "fin", "horas",
             "ch_inicial", "ch_final", "defectos_pct", "vapor_t_m3")
     .toPandas())

# Las horas y el vapor dependen de la especie y el espesor: se comparan contra la mediana de su grupo
grupo = s.groupby(["especie", "espesor_mm"])
s["horas_rel"] = s.horas / grupo.horas.transform("median")
s["vapor_rel"] = s.vapor_t_m3 / grupo.vapor_t_m3.transform("median")
VARS = ["horas_rel", "vapor_rel", "ch_inicial", "ch_final", "defectos_pct"]

modelo = IsolationForest(n_estimators=200, contamination=contaminacion, random_state=42)
modelo.fit(s[VARS])
s["score"] = -modelo.score_samples(s[VARS])                 # más alto = más raro
s["anomala"] = modelo.predict(s[VARS]) == -1

# Explicación simple: la variable que más se aleja de lo normal en esa carga (en desvíos)
z = (s[VARS] - s[VARS].median()) / s[VARS].std()
s["variable_principal"] = z.abs().idxmax(axis=1)
s["desvio_z"] = z.abs().max(axis=1).round(1)
s["valor"] = [round(float(s.at[i, v]), 2) for i, v in s.variable_principal.items()]
s["mediana"] = [round(float(s[v].median()), 2) for v in s.variable_principal]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# guardar y resumir
hoy = date.fromisoformat(fecha_proceso) if fecha_proceso else s.fin.max().date()
s["fecha_proceso"] = hoy
recientes = s[(s.fin.dt.date > hoy - timedelta(days=dias_alerta)) & (s.fin.dt.date <= hoy)]

cols = ["fecha_proceso", "carga_id", "camara_id", "especie", "espesor_mm", "fin", "score", "anomala",
        "variable_principal", "valor", "mediana", "desvio_z"]
sobrescribir(spark.createDataFrame(s[cols]), "lh_gold.anomalias_secado")

resumen = (recientes[recientes.anomala].groupby("camara_id")
           .agg(cargas_raras=("carga_id", "count"), score_max=("score", "max"),
                variable=("variable_principal", lambda v: v.mode().iloc[0]))
           .sort_values("cargas_raras", ascending=False))
print(f"{int(s.anomala.sum())} cargas raras en total; {int(recientes.anomala.sum())} "
      f"en los últimos {dias_alerta} días")
print(resumen.head(5).to_string())
log_run("nb_ds_anomalias_secado", "ok", int(recientes.anomala.sum()), "", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(anomalias=int(recientes.anomala.sum()),
      camaras=",".join(resumen.index[:3]) if len(resumen) else "")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
