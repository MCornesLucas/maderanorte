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

%run nb_lib_ia

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# clasificar, extraer y proponer respuesta con AI Functions (PySpark)
inicio = time.time()
vl = notebookutils.variableLibrary.getLibrary("vl_madera")
if str(vl.ia_habilitada).lower() != "true":
    log_run("nb_ia_reclamos", "omitido", 0, "ia_deshabilitada", inicio)
    salir(reclamos=0)
configurar_ia(vl)                               # modelo y razonamiento de vl_madera

rc = spark.read.table("lh_silver.reclamos")
if existe("lh_gold.reclamos_ia"):               # solo los que todavía no se procesaron
    rc = rc.join(spark.read.table("lh_gold.reclamos_ia").select("reclamo_id"), "reclamo_id", "left_anti")
rc = rc.join(spark.read.table("lh_gold.dim_cliente").select("cliente_id", "pais", "mercado"), "cliente_id")

# 1. Tipo de defecto (las categorías son las que usa planta para buscar la causa)
rc = rc.ai.classify(
    labels=["rajadura de punta", "alabeo", "humedad alta", "medida fuera de tolerancia",
            "mancha azul", "colapso", "atraso de embarque", "documentación de origen", "otro"],
    input_col="texto", output_col="defecto", error_col="err_defecto")

# 2. Datos que vienen en el texto (una columna por etiqueta)
rc = rc.ai.extract(labels=["pedido", "contenedor", "piezas_afectadas", "medida_reclamada"],
                   input_col="texto")

# 3. Gravedad, área responsable y respuesta en el idioma del cliente
rc = rc.ai.generate_response(
    prompt=("Reclamo de un cliente de madera aserrada de {pais}, tipo {defecto}: {texto}. "
            "Devolvé gravedad, el área de la planta que debe revisar la causa y una respuesta "
            "breve y profesional en el mismo idioma del reclamo. No prometas descuentos."),
    is_prompt_template=True,
    output_col="respuesta_json",
    error_col="err_respuesta",
    response_format={
        "type": "json_schema",
        "json_schema": {
            "name": "respuesta_reclamo", "strict": True,
            "schema": {
                "type": "object",
                "properties": {
                    "gravedad": {"type": "string", "enum": ["alta", "media", "baja"]},
                    "area": {"type": "string",
                             "enum": ["aserrado", "secado", "clasificacion", "logistica", "forestal"]},
                    "respuesta": {"type": "string"}},
                "required": ["gravedad", "area", "respuesta"],
                "additionalProperties": False}}})

salida = (rc.withColumn("r", F.from_json("respuesta_json", "gravedad STRING, area STRING, respuesta STRING"))
            .select("reclamo_id", "fecha", "cliente_id", "pais", "mercado", "pedido_id", "texto", "defecto",
                    "pedido", "contenedor", "piezas_afectadas", "medida_reclamada",
                    "r.gravedad", "r.area", "r.respuesta", F.current_timestamp().alias("procesado_ts")))
salida = salida.cache()
n = salida.count()
if n:
    salida.write.format("delta").mode("append").saveAsTable("lh_gold.reclamos_ia")
log_run("nb_ia_reclamos", "ok", n, "", inicio)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(reclamos=n)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
