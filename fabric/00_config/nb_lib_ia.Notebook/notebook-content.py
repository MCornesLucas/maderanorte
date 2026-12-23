# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# nb_lib_ia: instrucciones y formatos de salida para AI Functions de Fabric.
# Usa el modelo incluido en Fabric que dice vl_madera (ia_modelo, ia_razonamiento). Se cobra en la capacidad:
# sin recurso de Azure ni claves.
import hashlib
import synapse.ml.spark.aifunc as aifunc  # registra df.ai en los DataFrames de Spark

def formato(nombre: str, propiedades: dict) -> dict:
    """Salida JSON estricta: el modelo solo puede devolver estos campos."""
    return {"type": "json_schema",
            "json_schema": {"name": nombre, "strict": True,
                            "schema": {"type": "object", "properties": propiedades,
                                       "required": list(propiedades), "additionalProperties": False}}}

def generar(df: DataFrame, prompt: str, propiedades: dict, nombre: str) -> DataFrame:
    """Una llamada por fila. Agrega una columna por campo, ok (respuesta válida) y error."""
    r = df.ai.generate_response(prompt=prompt, is_prompt_template=True, output_col="_respuesta",
                                error_col="_error", response_format=formato(nombre, propiedades))
    r = r.withColumn("_r", F.from_json("_respuesta", ", ".join(f"{k} STRING" for k in propiedades)))
    ok = F.col("_error").isNull() & F.col("_r").isNotNull()
    for k, p in propiedades.items():
        r = r.withColumn(k, F.col(f"_r.{k}"))
        ok = ok & (F.col(k).isin(p["enum"]) if "enum" in p else F.col(k).isNotNull())
    return (r.withColumn("ok", F.coalesce(ok, F.lit(False)))
             .withColumn("error", F.col("_error").cast("string"))
             .drop("_respuesta", "_r", "_error"))

def configurar_ia(vl) -> str:
    """Fija modelo y razonamiento para todas las llamadas de la sesión. Devuelve el texto para ia_log."""
    aifunc.default_conf.set_deployment_name(vl.ia_modelo)
    aifunc.default_conf.set_reasoning_effort(vl.ia_razonamiento)
    return f"{vl.ia_modelo} {vl.ia_razonamiento} (AI Functions)"

def ia_habilitada(vl) -> bool:
    return str(vl.ia_habilitada).lower() == "true"

def clave_cache(alerta: dict, version_prompt: str) -> str:
    return hashlib.sha256((version_prompt + json.dumps(alerta, sort_keys=True,
                                                       default=str)).encode()).hexdigest()

# ---------- alertas de planta (nb_ia_alertas) ----------
ALERTA = {
    "prioridad": {"type": "string", "enum": ["alta", "media", "baja"]},
    "titulo": {"type": "string", "description": "Máximo 80 caracteres"},
    "accion": {"type": "string", "enum": [
        "revisar_sierra_y_alineacion", "revisar_clasificacion_trozas", "calibrar_sensores_camara",
        "reprogramar_secado", "reasignar_stock_a_pedido", "avisar_cliente_atraso",
        "completar_geolocalizacion", "sin_accion"]},
    "mensaje": {"type": "string", "description": "Instrucción para el responsable, máximo 300 caracteres"},
    "justificacion": {"type": "string", "description": "Por qué, usando solo los datos recibidos"},
}
PROMPT_ALERTA = """Sos analista de planta de un aserradero de Uruguay con una línea de eucalipto,
una de pino, cámaras de secado y ventas de exportación. Recibís UNA alerta calculada por reglas, en JSON.
No cambies cantidades ni montos. Asigná prioridad: alta si importe_usd supera 5000 en una alerta de
rendimiento, si un pedido ya está atrasado o si un contenedor para la Unión Europea no tiene la
geolocalización completa de sus rodales. Elegí la acción más conveniente y redactá un mensaje claro
y breve, en español rioplatense, para el responsable del área. Usá solo los datos del JSON.

Alerta: {datos}"""

# ---------- diagnóstico del vigía (nb_ctl_vigia) ----------
DIAGNOSTICO = {
    "titulo": {"type": "string", "description": "Máximo 80 caracteres"},
    "tipo": {"type": "string", "enum": ["dato", "proceso", "dato_y_proceso"]},
    "resumen": {"type": "string", "description": "Qué pasó, en 2 oraciones como máximo"},
    "avisar_a": {"type": "string",
                 "enum": ["responsable del origen", "equipo de datos", "mantenimiento de planta"]},
    "accion": {"type": "string", "description": "Siguiente paso concreto, máximo 150 caracteres"},
}
PROMPT_VIGIA = """Sos el vigía de calidad de un aserradero. Recibís controles que fallaron, ya
clasificados en origen_falla DATO (lo que llegó del origen) o PROCESO (lo que hicimos con el dato).
No cambies esa clasificación ni los números. Redactá un diagnóstico breve en español rioplatense,
citando la evidencia.

Controles con falla: {hallazgos}"""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
