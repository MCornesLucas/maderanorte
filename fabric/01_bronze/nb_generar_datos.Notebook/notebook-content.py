# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

desde = "2026-01-05"
hasta = ""                  # vacío = ayer (el chequeo de salud espera datos del último día hábil)
raiz = "/lakehouse/default/Files"   # carpeta Files del lakehouse por defecto (lh_madera)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_lib_generador

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# escribir los archivos en Files/landing (una sola vez: si ya hay datos, no hace nada)
from datetime import date, timedelta
from pathlib import Path
desde_d = date.fromisoformat(desde)
hasta_d = date.fromisoformat(hasta) if hasta else date.today() - timedelta(days=1)
out = Path(raiz) / "landing"
if (Path(raiz) / "procesado").exists() or (out / "trozas").exists():
    print("Ya hay datos en landing o procesado: no se generan de nuevo.")
    notebookutils.notebook.exit(json.dumps({"estado": "omitido"}))

for sub in ["maestros", "trozas", "produccion", "paradas", "secado", "paquetes", "pedidos", "reclamos"]:
    (out / sub).mkdir(parents=True, exist_ok=True)
rod, geo = rodales()
rod.to_csv(out / "maestros/rodales.csv", index=False)
(out / "maestros/rodales.geojson").write_text(json.dumps(geo), encoding="utf-8")
productos().to_csv(out / "maestros/productos.csv", index=False)
(Path(raiz) / "practica").mkdir(parents=True, exist_ok=True)   # lista de precios nueva, para practicar SCD2
productos(precios_julio=True).to_csv(Path(raiz) / "practica/productos_2026-07.csv", index=False)
clientes().to_csv(out / "maestros/clientes.csv", index=False)
cams = camaras(); cams.to_csv(out / "maestros/camaras.csv", index=False)

tr, pr, pa, pq = produccion(desde_d, hasta_d, rod)
tr.loc[tr.sample(25, random_state=1).index, "volumen_m3"] *= -1
tr.loc[tr.sample(15, random_state=2).index, "rodal_id"] = None
tr = pd.concat([tr, tr.sample(200, random_state=4)])
for nombre, df in (("trozas", tr), ("produccion", pr)):
    df["mes"] = pd.to_datetime(df.fecha).dt.strftime("%Y-%m")
    for mes, g in df.groupby("mes"):
        g.drop(columns="mes").to_csv(out / f"{nombre}/{nombre}_{mes}.csv", index=False)
pa.to_csv(out / "paradas/paradas.csv", index=False)
secado(desde_d, hasta_d, cams).to_csv(out / "secado/cargas.csv", index=False)
peds, pq = pedidos_y_embarques(desde_d, hasta_d, pq)
peds.to_csv(out / "pedidos/pedidos.csv", index=False)
pq.to_csv(out / "paquetes/paquetes.csv", index=False)
with open(out / "reclamos/reclamos.jsonl", "w", encoding="utf-8") as f:
    for r in reclamos(peds, hasta_d):
        f.write(json.dumps(r, ensure_ascii=False) + "\n")
print(f"OK: {len(tr)} trozas, {len(pr)} filas de producción, {len(pq)} paquetes, {len(peds)} pedidos, "
      f"del {desde_d} al {hasta_d}")
notebookutils.notebook.exit(json.dumps({"estado": "ok", "trozas": len(tr)}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
