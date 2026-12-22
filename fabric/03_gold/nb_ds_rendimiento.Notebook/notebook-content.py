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

reentrenar = True          # el orquestador lo pone en True los lunes; si no hay modelo, entrena igual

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

%run nb_lib_rendimiento

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# entrenar o cargar el modelo, puntuar y guardar
import mlflow, mlflow.lightgbm
inicio = time.time()
MODELO = "mdl_rendimiento_maderanorte"

trozas = (spark.read.table("lh_gold.fact_trozas")
          .join(spark.read.table("lh_gold.dim_rodal").select("rodal_id", "podado"), "rodal_id")
          .filter(F.col("fecha") >= F.date_sub(F.current_date(), 400))
          .select("troza_id", "fecha", "linea", "turno", "especie", "clase_diametrica", "podado",
                  "diam_punta_fina_cm", "conicidad_cm_m", "largo_m", "curvatura_mm_m",
                  "rajadura_punta", "volumen_m3", "volumen_tablas_m3", "rendimiento")
          .toPandas())
df = preparar(trozas)

modelo = None
if not reentrenar:
    try:
        modelo = mlflow.lightgbm.load_model(f"models:/{MODELO}/latest")
    except Exception as e:                        # primera corrida: todavía no hay modelo registrado
        print("Sin modelo registrado, se entrena:", str(e)[:120])
if modelo is None:
    mlflow.set_experiment("exp_rendimiento_maderanorte")
    with mlflow.start_run(run_name=f"lgbm_{datetime.now():%Y%m%d}"):
        modelo, metricas = entrenar(df)
        mlflow.log_params(modelo.get_params())
        mlflow.log_metrics(metricas)
        mlflow.lightgbm.log_model(modelo.booster_, artifact_path="modelo",          # booster nativo
                                  registered_model_name=MODELO)
    print(metricas)

pred = esperado(modelo, df)
sobrescribir(spark.createDataFrame(pred[["troza_id", "rend_esperado"]]), "lh_gold.pred_rendimiento")
desv = desvio_por_turno(pred)
sobrescribir(spark.createDataFrame(desv).withColumn("fecha", F.to_date("fecha")),
             "lh_gold.desvio_rendimiento_turno")
log_run("nb_ds_rendimiento", "ok", len(pred), f"reentrenar={reentrenar}", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(filas=len(pred))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
