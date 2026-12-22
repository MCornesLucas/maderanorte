# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# nb_utils: funciones comunes. Los demás notebooks lo cargan con %run nb_utils
import json, time, uuid
from datetime import date, datetime, timedelta, timezone
from pyspark.sql import functions as F, DataFrame, Window
from delta.tables import DeltaTable

# Medallion en cuatro lakehouses del mismo workspace: lh_bronze, lh_silver, lh_gold y lh_control.
# Las tablas se nombran siempre <lakehouse>.<tabla>, así el código no depende del lakehouse por defecto.
WS_ID = notebookutils.runtime.context["currentWorkspaceId"]
_LH_IDS = {}

def ruta_files(lakehouse: str, sub: str = "") -> str:
    """Ruta OneLake absoluta a Files/<sub> de un lakehouse del workspace."""
    if lakehouse not in _LH_IDS:
        _LH_IDS[lakehouse] = notebookutils.lakehouse.get(lakehouse).id
    return f"abfss://{WS_ID}@onelake.dfs.fabric.microsoft.com/{_LH_IDS[lakehouse]}/Files/{sub}"

def con_auditoria(df: DataFrame, origen: str) -> DataFrame:
    return (df.withColumn("_ingesta_ts", F.current_timestamp())
              .withColumn("_origen", F.lit(origen))
              .withColumn("_archivo", F.col("_metadata.file_path")))

def existe(tabla: str) -> bool:
    return spark.catalog.tableExists(tabla)

def ultimo_por_clave(df: DataFrame, claves: list[str], orden: str = "_ingesta_ts") -> DataFrame:
    w = Window.partitionBy(*claves).orderBy(F.col(orden).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

def merge_delta(df: DataFrame, tabla: str, claves: list[str], borrar_faltantes=False) -> int:
    """Upsert idempotente por clave de negocio."""
    if not existe(tabla):
        df.write.format("delta").saveAsTable(tabla)
        return df.count()
    cond = " AND ".join(f"t.{c} <=> s.{c}" for c in claves)
    m = (DeltaTable.forName(spark, tabla).alias("t")
         .merge(df.alias("s"), cond)
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll())
    if borrar_faltantes:
        m = m.whenNotMatchedBySourceDelete()
    m.execute()
    return df.count()

def sobrescribir(df: DataFrame, tabla: str, particion: str = None):
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", True)
    (w.partitionBy(particion) if particion else w).saveAsTable(tabla)

def log_run(notebook: str, estado: str, filas: int = 0, detalle: str = "", inicio: float = None):
    fila = [(str(uuid.uuid4()), notebook, estado, int(filas), detalle[:4000],
             datetime.now(timezone.utc), round(time.time() - inicio, 1) if inicio else None)]
    (spark.createDataFrame(fila, "run_id STRING, notebook STRING, estado STRING, filas BIGINT, "
                                 "detalle STRING, ts TIMESTAMP, segundos DOUBLE")
          .write.format("delta").mode("append").saveAsTable("lh_control.run_log"))

def registrar_errores(df_err: DataFrame, tabla: str, regla: str) -> int:
    n = df_err.count()
    if n:
        (df_err.select(F.lit(tabla).alias("tabla"), F.lit(regla).alias("regla"),
                       F.to_json(F.struct(*df_err.columns)).alias("registro"),
                       F.current_timestamp().alias("ts"))
               .write.format("delta").mode("append").saveAsTable("lh_control.dq_errores"))
    return n

def salir(estado="ok", **kw):
    notebookutils.notebook.exit(json.dumps({"estado": estado, **kw}, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
