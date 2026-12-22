# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import numpy as np
import pandas as pd
import lightgbm as lgb

# Solo variables de la materia prima: el modelo estima cuánto "debería" rendir cada troza.
# Si la línea rinde menos que lo esperado, la causa está en la máquina o en el proceso, no en la troza.
FEATS = ["diam_punta_fina_cm", "conicidad_cm_m", "largo_m", "curvatura_mm_m",
         "rajadura", "podado", "es_pino"]

def preparar(trozas: pd.DataFrame) -> pd.DataFrame:
    """trozas: una fila por troza con las medidas del escáner, podado (del rodal) y rendimiento."""
    df = trozas.copy()
    df["fecha"] = pd.to_datetime(df["fecha"])
    df["rajadura"] = df["rajadura_punta"].astype(int)
    df["podado"] = df["podado"].astype(int)
    df["es_pino"] = (df["especie"] == "pino").astype(int)
    return df

def linea_base(tr: pd.DataFrame, te: pd.DataFrame) -> np.ndarray:
    """Lo que se usa sin modelo: rendimiento medio por especie y clase diamétrica."""
    media = tr.groupby(["especie", "clase_diametrica"])["rendimiento"].mean()
    return te.join(media.rename("base"), on=["especie", "clase_diametrica"])["base"].fillna(
        tr["rendimiento"].mean()).to_numpy()

def entrenar(df: pd.DataFrame, dias_test: int = 28):
    corte = df.fecha.max() - pd.Timedelta(days=dias_test)
    tr, te = df[df.fecha <= corte], df[df.fecha > corte]
    modelo = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.05, num_leaves=31,
                               min_child_samples=200, verbose=-1)
    modelo.fit(tr[FEATS], tr.rendimiento)
    mae = float(np.abs(te.rendimiento - modelo.predict(te[FEATS])).mean())
    mae_base = float(np.abs(te.rendimiento - linea_base(tr, te)).mean())
    return modelo, {"mae": round(mae, 4), "mae_linea_base": round(mae_base, 4),
                    "mejora_pct": round(100 * (1 - mae / mae_base), 1), "filas_train": len(tr)}

def esperado(modelo, df: pd.DataFrame) -> pd.DataFrame:
    out = df[["troza_id", "fecha", "linea", "turno", "volumen_m3", "volumen_tablas_m3"]].copy()
    out["rend_esperado"] = modelo.predict(df[FEATS]).clip(0, 1)
    return out

def desvio_por_turno(pred: pd.DataFrame) -> pd.DataFrame:
    """Rendimiento real vs esperado, ponderado por volumen de troza."""
    p = pred.assign(tablas_esperadas=pred.volumen_m3 * pred.rend_esperado)
    g = p.groupby(["fecha", "linea", "turno"], as_index=False).agg(
        trozas=("troza_id", "count"), m3_trozas=("volumen_m3", "sum"),
        m3_tablas=("volumen_tablas_m3", "sum"), m3_esperado=("tablas_esperadas", "sum"))
    g["rend_real"] = g.m3_tablas / g.m3_trozas
    g["rend_esperado"] = g.m3_esperado / g.m3_trozas
    g["desvio"] = g.rend_real - g.rend_esperado
    return g.drop(columns="m3_esperado")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
