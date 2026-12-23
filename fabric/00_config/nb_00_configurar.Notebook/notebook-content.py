# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# se corre UNA vez en cada workspace, después de sincronizar con Git
# Asocia a cada notebook el lakehouse de su capa como lakehouse por defecto.
# Después: Source control → Commit, para que Git guarde la asociación (parameter.yml la adapta a PROD).
CAPAS = {
    "lh_bronze": ["nb_generar_datos", "nb_generar_incremental", "nb_bronze_archivos"],
    "lh_silver": ["nb_silver_maestros", "nb_silver_trozas", "nb_silver_operacion"],
    "lh_gold": ["nb_gold_modelo", "nb_gold_eudr_fsc", "nb_ds_rendimiento", "nb_ds_anomalias_secado",
                "nb_ia_alertas", "nb_ia_reclamos", "nb_orquestador",
                "nb_gold_paradas_sensor"],
    "lh_control": ["nb_ctl_vigia", "nb_ctl_semanal", "nb_ctl_salud"],
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ws_id = notebookutils.runtime.context["currentWorkspaceId"]
pendientes = []
for lakehouse, notebooks in CAPAS.items():
    lh_id = notebookutils.lakehouse.get(lakehouse).id
    for nombre in notebooks:
        try:
            contenido = notebookutils.notebook.getDefinition(nombre)
            notebookutils.notebook.updateDefinition(name=nombre, content=contenido, defaultLakehouse=lh_id,
                                                    defaultLakehouseWorkspace=ws_id)
            print(f"OK    {nombre:24} → {lakehouse}")
        except Exception as e:
            pendientes.append((nombre, lakehouse))
            print(f"ERROR {nombre:24} {str(e)[:120]}")

if pendientes:
    print("\nAsociar a mano (abrir el notebook → Explorer → Add data items → lakehouse):", pendientes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
