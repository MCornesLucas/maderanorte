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

hasta = ""                  # vacío = ayer (hora de Uruguay); "2026-12-19" para practicar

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

%run nb_lib_generador

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# simula el envío diario de los sistemas de planta: deja en lh_bronze/Files/landing los archivos de cada
# día hábil que falta, desde el último día cargado en bronze hasta ayer. Sin errores sembrados.
# Se apaga con la variable simular_datos de vl_madera (el día que haya un origen real).
inicio = time.time()
vl = notebookutils.variableLibrary.getLibrary("vl_madera")
if not vl.simular_datos:
    log_run("nb_generar_incremental", "omitido", 0, "simular_datos = false", inicio)
    salir(estado="omitido")
if not existe("lh_bronze.trozas"):
    log_run("nb_generar_incremental", "omitido", 0, "sin carga inicial: correr nb_generar_datos", inicio)
    salir(estado="omitido")

hoy_uy = datetime.now(timezone(timedelta(hours=-3))).date()
hasta_d = date.fromisoformat(hasta) if hasta else hoy_uy - timedelta(days=1)
ult = spark.sql("SELECT MAX(fecha) FROM lh_bronze.trozas").first()[0]
dias = list(dias_habiles(ult + timedelta(days=1), hasta_d))
if not dias:
    log_run("nb_generar_incremental", "ok", 0, f"al día: último día {ult}", inicio)
    salir(filas=0, ultimo=ult)

def ultimo_numero(tabla: str, col: str, prefijo: str) -> int:
    n = spark.sql(f"SELECT MAX(CAST(substr({col}, {len(prefijo) + 1}) AS INT)) FROM {tabla} "
                  f"WHERE {col} LIKE '{prefijo}%'").first()[0]
    return n or 0

def escribir(origen: str, df: pd.DataFrame, columnas: list[str], etiqueta: str) -> int:
    """Un CSV por origen y corrida, con las columnas en el orden del esquema de nb_bronze_archivos."""
    if df.empty:
        return 0
    ruta = ruta_files("lh_bronze", f"landing/{origen}/{origen}_{etiqueta}.csv")
    notebookutils.fs.put(ruta, df[columnas].to_csv(index=False), True)
    return len(df)

etiqueta = f"{dias[0]:%Y%m%d}_{dias[-1]:%Y%m%d}"
COLS = {
    "trozas": ["troza_id", "fecha", "turno", "linea", "rodal_id", "especie", "diam_punta_fina_cm",
               "diam_punta_gruesa_cm", "largo_m", "curvatura_mm_m", "rajadura_punta", "volumen_m3"],
    "produccion": ["troza_id", "fecha", "linea", "producto_id", "piezas", "volumen_verde_m3"],
    "paradas": ["fecha", "linea", "turno", "minutos", "motivo", "planificada"],
    "secado": ["carga_id", "camara_id", "inicio", "fin", "especie", "espesor_mm", "volumen_m3",
               "ch_inicial", "ch_final", "defectos_pct", "vapor_t"],
    "paquetes": ["paquete_id", "fecha_produccion", "linea", "producto_id", "volumen_m3", "rodales",
                 "contenedor_id"],
    "pedidos": ["pedido_id", "fecha", "cliente_id", "producto_id", "volumen_m3", "precio_usd_m3",
                "fecha_prometida", "fecha_embarque", "contenedor_id"],
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1. Trozas, producción, paradas y paquetes de cada día (semilla por fecha: cada día es distinto)
rod = spark.read.table("lh_bronze.rodales").select("rodal_id", "especie", "podado").toPandas()
n_troza = ultimo_numero("lh_bronze.trozas", "troza_id", "T")
n_paq = ultimo_numero("lh_bronze.paquetes", "paquete_id", "P")
partes = {"trozas": [], "produccion": [], "paradas": [], "paquetes": []}
for d in dias:
    semilla = int(f"{d:%Y%m%d}")
    rng = np.random.default_rng(semilla)          # las funciones de nb_lib_generador usan rng y random
    random.seed(semilla)
    tr, pr, pa, pq = produccion(d, d, rod, n_troza, n_paq)
    n_troza += len(tr)
    n_paq += len(pq)
    for nombre, df in (("trozas", tr), ("produccion", pr), ("paradas", pa), ("paquetes", pq)):
        partes[nombre].append(df)
nuevos = {k: pd.concat(v, ignore_index=True) for k, v in partes.items()}
nuevos["paquetes"]["contenedor_id"] = None

# 2. Secado: cada cámara sigue desde el día siguiente al fin de su última carga
cams = spark.read.table("lh_bronze.camaras").select("camara_id", "capacidad_m3", "tipo").toPandas()
fines = {r.camara_id: r.fin for r in spark.sql(
    "SELECT camara_id, MAX(fin) AS fin FROM lh_bronze.secado GROUP BY camara_id").collect()}
inicios = {c: (fines[c].date() + timedelta(days=1)) if c in fines else dias[0] for c in cams.camara_id}
rng = np.random.default_rng(int(f"{hasta_d:%Y%m%d}"))
random.seed(int(f"{hasta_d:%Y%m%d}"))
cargas = secado(None, hasta_d + timedelta(days=1), cams, inicios,
                ultimo_numero("lh_bronze.secado", "carga_id", "S"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 3. Pedidos nuevos de cada día y embarque de los pedidos abiertos cuya fecha ya llegó.
# Se reenvían el pedido y sus paquetes con el contenedor: silver los actualiza por clave (MERGE).
ult_ped = spark.sql("SELECT MAX(fecha) FROM lh_bronze.pedidos").first()[0]
n_ped = ultimo_numero("lh_bronze.pedidos", "pedido_id", "PE")
n_cont = ultimo_numero("lh_bronze.pedidos", "contenedor_id", "CONT")
cli, pesos = [c[0] for c in CLIENTES], [3, 2, 1, 1, 3, 2, 2, 1, 1, 1]
pedidos_nuevos = []
d = ult_ped + timedelta(days=1)
while d <= hasta_d:
    rng = np.random.default_rng(int(f"{d:%Y%m%d}") + 1)
    random.seed(int(f"{d:%Y%m%d}") + 1)
    for _ in range(int(rng.poisson(1.3))):
        n_ped += 1
        pedidos_nuevos.append({
            "pedido_id": f"PE{n_ped:05d}", "fecha": d, "cliente_id": random.choices(cli, weights=pesos)[0],
            "producto_id": random.choice([p[0] for p in PRODUCTOS if p[4] != "Industrial"]),
            "volumen_m3": round(float(rng.uniform(40, 62)), 1), "precio_usd_m3": None,
            "fecha_prometida": d + timedelta(days=int(rng.integers(20, 45))),
            "fecha_embarque": None, "contenedor_id": None})
    d += timedelta(days=1)

# estado actual en bronze (última versión de cada pedido y paquete) más lo generado hoy
abiertos = (ultimo_por_clave(spark.read.table("lh_bronze.pedidos"), ["pedido_id"])
            .filter("contenedor_id IS NULL AND fecha_embarque IS NULL")
            .select(*COLS["pedidos"]).toPandas())
abiertos = pd.concat([abiertos, pd.DataFrame(pedidos_nuevos, columns=COLS["pedidos"])], ignore_index=True)
libres = (ultimo_por_clave(spark.read.table("lh_bronze.paquetes"), ["paquete_id"])
          .filter("contenedor_id IS NULL").select(*COLS["paquetes"]).toPandas())
def solo_fecha(df: pd.DataFrame, columnas: list[str]) -> pd.DataFrame:
    for c in columnas:                                    # toPandas puede traer fechas como datetime64
        df[c] = pd.to_datetime(df[c]).dt.date.where(df[c].notna(), None)
    return df

abiertos = solo_fecha(abiertos, ["fecha", "fecha_prometida", "fecha_embarque"])
libres = solo_fecha(pd.concat([libres, nuevos["paquetes"]], ignore_index=True), ["fecha_produccion"])
libres = libres.sort_values(["fecha_produccion", "paquete_id"])

rng = np.random.default_rng(int(f"{hasta_d:%Y%m%d}") + 2)
embarcados, paquetes_asignados = [], []
usados = set()
ventana = dias[0]                                         # los embarques caen dentro de los días generados
for p in abiertos.sort_values("fecha_prometida").itertuples(index=False):
    if p.fecha_prometida > hasta_d or p.fecha_prometida < ventana - timedelta(days=30):
        continue                                          # futuro, o atrasado hace más de un mes: sigue abierto
    real = max(ventana, p.fecha_prometida + timedelta(days=int(max(0, rng.normal(-1, 4)))))
    if real > hasta_d:                                    # todavía no salió: se reintenta otro día
        continue
    cand = libres[(libres.producto_id == p.producto_id) & ~libres.paquete_id.isin(usados)
                  & (libres.fecha_produccion <= p.fecha_prometida - timedelta(days=12))]
    elegidos, acum = [], 0.0
    for q in cand.itertuples(index=False):
        if acum >= p.volumen_m3:
            break
        elegidos.append(q); acum += q.volumen_m3
    if acum < p.volumen_m3 * 0.95:                        # no alcanza el stock: queda abierto
        continue
    n_cont += 1
    cont = f"CONT{n_cont:05d}"
    embarcados.append({**p._asdict(), "fecha_embarque": real, "contenedor_id": cont})
    for q in elegidos:
        usados.add(q.paquete_id)
        paquetes_asignados.append({**q._asdict(), "contenedor_id": cont})

ids_emb = {e["pedido_id"] for e in embarcados}
pedidos_out = pd.DataFrame([x for x in pedidos_nuevos if x["pedido_id"] not in ids_emb] + embarcados,
                           columns=COLS["pedidos"])
asignados = pd.DataFrame(paquetes_asignados, columns=COLS["paquetes"])
paquetes_out = pd.concat([nuevos["paquetes"][~nuevos["paquetes"].paquete_id.isin(usados)], asignados],
                         ignore_index=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 4. Escribir en landing: nb_bronze_archivos los toma en la misma corrida de pl_diario
try:
    filas = {o: escribir(o, df, COLS[o], etiqueta) for o, df in (
        ("trozas", nuevos["trozas"]), ("produccion", nuevos["produccion"]), ("paradas", nuevos["paradas"]),
        ("secado", cargas), ("paquetes", paquetes_out), ("pedidos", pedidos_out))}
except Exception as e:
    log_run("nb_generar_incremental", "error", 0, str(e), inicio)
    raise
detalle = f"{dias[0]} a {dias[-1]}: " + ", ".join(f"{k}={v}" for k, v in filas.items())
log_run("nb_generar_incremental", "ok", filas["trozas"], detalle, inicio)
print(detalle, f"| pedidos embarcados={len(embarcados)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

salir(filas=filas["trozas"], desde=dias[0], hasta=dias[-1], embarcados=len(embarcados))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
