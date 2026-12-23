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

reentrenar = "auto"         # auto = los lunes; "si" / "no" para forzar
semanal = "auto"            # mantenimiento y métricas del modelo: auto = los lunes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# todo el proceso diario en una sola sesión de Spark (runMultiple)
import json
from datetime import datetime, timedelta, timezone

lunes = datetime.now(timezone(timedelta(hours=-3))).weekday() == 0      # hora de Uruguay
reentrenar_b = lunes if reentrenar == "auto" else reentrenar == "si"
semanal_b = lunes if semanal == "auto" else semanal == "si"

ORIGENES = ["maestros", "trozas", "produccion", "paradas", "secado", "paquetes", "pedidos", "reclamos"]
bronze = [f"bronze_{o}" for o in ORIGENES]

def act(nombre, notebook, dependencias=(), args=None, reintentos=0):
    a = {"name": nombre, "path": notebook, "timeoutPerCellInSeconds": 1800,
         "dependencies": list(dependencias), "retry": reintentos, "retryIntervalInSeconds": 60}
    # los hijos tienen otro lakehouse por defecto: usan el del orquestador (lh_gold)
    a["args"] = {"useRootDefaultLakehouse": True, **(args or {})}
    return a

# fase 1, datos: simulación del envío diario (si simular_datos), bronze, silver, gold y modelos
actividades = [act("generar_incremental", "nb_generar_incremental")]
actividades += [act(f"bronze_{o}", "nb_bronze_archivos", ["generar_incremental"], {"origen": o})
                for o in ORIGENES]
actividades += [
    act("silver_maestros", "nb_silver_maestros", bronze, reintentos=1),
    act("silver_trozas", "nb_silver_trozas", bronze + ["silver_maestros"], reintentos=1),
    act("silver_operacion", "nb_silver_operacion", bronze + ["silver_maestros"], reintentos=1),
    act("gold_modelo", "nb_gold_modelo", ["silver_trozas", "silver_operacion"]),
    act("ds_rendimiento", "nb_ds_rendimiento", ["gold_modelo"], {"reentrenar": reentrenar_b}),
    act("gold_eudr_fsc", "nb_gold_eudr_fsc", ["gold_modelo"]),
    act("ds_anomalias_secado", "nb_ds_anomalias_secado", ["gold_modelo"]),
    act("gold_paradas_sensor", "nb_gold_paradas_sensor", ["silver_trozas", "silver_operacion"]),
]
DAG_DATOS = {"activities": actividades, "timeoutInSeconds": 7200, "concurrency": 4}

# fase 2, IA y control: si falla, el modelo se refresca igual (los datos ya están en gold)
actividades_ia = [
    act("ia_alertas", "nb_ia_alertas", reintentos=1),
    act("ia_reclamos", "nb_ia_reclamos", reintentos=1),
    act("ctl_vigia", "nb_ctl_vigia", ["ia_alertas", "ia_reclamos"]),
]
if semanal_b:
    actividades_ia.append(act("ctl_semanal", "nb_ctl_semanal", ["ctl_vigia"]))
DAG_IA = {"activities": actividades_ia, "timeoutInSeconds": 3600, "concurrency": 2}
# el chequeo de salud (nb_ctl_salud) corre al final, después del refresh del modelo

for dag in (DAG_DATOS, DAG_IA):
    notebookutils.notebook.validateDAG(dag)
print(f"reentrenar={reentrenar_b} semanal={semanal_b}, {len(actividades)} + {len(actividades_ia)} actividades")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# tablas de control que escriben varios notebooks a la vez: se crean antes de arrancar
spark.sql("CREATE TABLE IF NOT EXISTS lh_control.run_log (run_id STRING, notebook STRING, estado STRING, "
          "filas BIGINT, detalle STRING, ts TIMESTAMP, segundos DOUBLE) USING DELTA")
spark.sql("CREATE TABLE IF NOT EXISTS lh_control.dq_errores (tabla STRING, regla STRING, registro STRING, "
          "ts TIMESTAMP) USING DELTA")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# fase 1: si falla, el notebook falla, no se refresca el modelo y el pipeline avisa
fallas = []
resultado = notebookutils.notebook.runMultiple(DAG_DATOS)
for nombre, r in resultado.items():
    print(f"{nombre:22} {str(r.get('exitVal'))[:90]}")

# fase 2: la falla se guarda y se informa al final, después del refresh y del chequeo de salud
try:
    resultado = notebookutils.notebook.runMultiple(DAG_IA)
    for nombre, r in resultado.items():
        print(f"{nombre:22} {str(r.get('exitVal'))[:90]}")
except Exception as e:
    fallas.append(f"IA y control: {str(e)[:500]}")
    print("Falló la fase de IA y control; se sigue con el refresh del modelo.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# refrescar el modelo semántico del informe (Import) en ESTE workspace: DEV refresca DEV y PROD refresca PROD
import time
import sempy.fabric as fabric

MODELO = "informe_madera"
cliente = fabric.FabricRestClient()
ws_id = fabric.get_workspace_id()

# 1) sincronizar el SQL endpoint de lh_gold para que el Import lea las filas recién escritas
sql = fabric.list_items(type="SQLEndpoint")
sql_id = sql.loc[sql["Display Name"] == "lh_gold", "Id"].iloc[0]
r = cliente.post(f"/v1/workspaces/{ws_id}/sqlEndpoints/{sql_id}/refreshMetadata", json={})
print("sync SQL endpoint:", r.status_code)
if r.status_code == 200:                       # respuesta inmediata con el estado de cada tabla
    sin_sync = [t["tableName"] for t in r.json().get("value", []) if t.get("status") != "Success"]
    if sin_sync:
        raise RuntimeError(f"No se sincronizaron estas tablas del SQL endpoint: {sin_sync}")
elif r.status_code == 202:                       # operación larga: esperar a que termine
    url = r.headers.get("Location")
    for _ in range(60):
        time.sleep(5)
        e = cliente.get(url)
        if e.status_code == 200 and e.json().get("status") in ("Succeeded", "Failed", None):
            print("sync:", e.json().get("status"))
            break
elif r.status_code >= 400:
    raise RuntimeError(f"Falló la sincronización del SQL endpoint: {r.status_code} {r.text[:300]}")

# 2) refresh completo del modelo y esperar el resultado
req = fabric.refresh_dataset(dataset=MODELO, refresh_type="full")
for _ in range(120):                           # hasta 20 minutos
    time.sleep(10)
    estado = fabric.get_refresh_execution_details(dataset=MODELO, refresh_request_id=req).status
    if estado not in ("Unknown", "NotStarted", "InProgress"):
        break
print("refresh del modelo:", estado)
if estado != "Completed":
    raise RuntimeError(f"El refresh de {MODELO} terminó en estado {estado}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# chequeo de salud al final: el informe ya está actualizado; si algo no está bien, falla y el pipeline avisa
try:
    notebookutils.notebook.run("nb_ctl_salud", 1800, {"useRootDefaultLakehouse": True})
except Exception as e:
    fallas.append(f"Chequeo de salud: {str(e)[:500]}")
if fallas:
    raise Exception(" | ".join(fallas))
print("pl_diario OK")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
