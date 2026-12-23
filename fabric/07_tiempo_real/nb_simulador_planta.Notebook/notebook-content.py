# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.11"
# META   },
# META   "dependencies": {}
# META }

# PARAMETERS CELL ********************

minutos = 30                # cuánto dura la simulación en vivo; 0 = no simular en vivo
seg = 10                    # segundos entre envíos
camara_falla = "K07"        # cámara que no llega a temperatura; "" = sin falla
parar_linea = "L1"          # línea que se detiene; "" = sin parada
falla_desde = 5             # minuto en que empiezan las fallas
falla_hasta = 15            # minuto en que se recuperan
reproducir_dia = ""         # "ultimo" o "2026-12-22": manda además la señal de las líneas de ese día completo

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# nb_simulador_planta: hace de PLC y escáner de planta. Manda a es_planta (Eventstream) las lecturas de 12
# cámaras de secado y el estado de las 2 líneas. Es un notebook Python, sin Spark: consume mucho menos.
# La clave del custom endpoint se pide a la API de Fabric en cada corrida: no queda guardada en ningún lado.
%pip install azure-eventhub --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import json, random, time
from datetime import date, datetime, timedelta, timezone

CAMARAS = [f"K{i:02d}" for i in range(1, 13)]
PROGRAMA = {"temp_bs": 62.0, "temp_bh": 52.0}        # temperatura de la etapa de secado (°C)
TROZAS_HORA = {"L1": 19, "L2": 16}                   # el ritmo real de la planta: 300 y 260 trozas en 16 horas
UY = timezone(timedelta(hours=-3))

def evento(tipo: str, id_: str, ts: datetime, valores: dict) -> dict:
    return {"tipo": tipo, "id": id_, "ts": ts.astimezone(timezone.utc).isoformat(), "valores": valores}

def lectura_camara(camara: str, ts: datetime, falla: bool) -> dict:
    bs = PROGRAMA["temp_bs"] + random.gauss(0, 0.8) - (9 if falla else 0)
    bh = min(bs - 1, PROGRAMA["temp_bh"] + random.gauss(0, 0.6) - (5 if falla else 0))
    hr = min(99.0, max(5.0, 100 - 5.5 * (bs - bh) + random.gauss(0, 1)))
    return evento("camara", camara, ts, {"temp_bs": round(bs, 1), "temp_bh": round(bh, 1), "hr": round(hr, 1),
                                         "ch_est": round(random.uniform(14, 30), 1)})

def estado_linea(linea: str, ts: datetime, parada: bool, segundos: float) -> dict:
    """Señal periódica de la línea. diam_cm solo viene cuando pasó una troza por el escáner."""
    hay_troza = not parada and random.random() < TROZAS_HORA[linea] * segundos / 3600
    return evento("linea", linea, ts, {
        "estado": "parada" if parada else "marcha",
        "velocidad_m_min": 0.0 if parada else round(random.uniform(85, 110), 1),
        "diam_cm": round(random.gauss(30, 5), 1) if hay_troza else None})

def ciclo(minuto: float, ts: datetime) -> list[dict]:
    falla = falla_desde <= minuto < falla_hasta
    return ([lectura_camara(c, ts, falla and c == camara_falla) for c in CAMARAS]
            + [estado_linea(li, ts, falla and li == parar_linea, seg) for li in TROZAS_HORA])

def dia_completo(dia: date, partes: list[tuple[str, int]]) -> list[dict]:
    """Señal por minuto de 6 a 22 h: las paradas del parte y algunas cortas que nadie anotó.
    La semilla es la fecha: reproducir dos veces el mismo día da lo mismo."""
    random.seed(dia.toordinal())
    inicio = datetime(dia.year, dia.month, dia.day, 6, tzinfo=UY)
    eventos = []
    for linea in TROZAS_HORA:
        duraciones = [m for li, m in sorted(partes) if li == linea]
        duraciones += [random.randint(2, 6) for _ in range(random.randint(3, 6))]     # sin registrar
        random.shuffle(duraciones)
        libres = 960 - sum(duraciones)                     # se reparten sin superponerse
        cortes = sorted(random.sample(range(1, libres), len(duraciones)))
        parados, corrido = set(), 0
        for corte, dur in zip(cortes, duraciones):
            parados.update(range(corte + corrido, corte + corrido + dur))
            corrido += dur
        eventos += [estado_linea(linea, inicio + timedelta(minutes=m), m in parados, 60) for m in range(960)]
    return eventos

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# conexión con el custom endpoint de es_planta, en este mismo workspace
import requests
from azure.eventhub import EventData, EventHubProducerClient

WS = notebookutils.runtime.context["currentWorkspaceId"]
API = f"https://api.fabric.microsoft.com/v1/workspaces/{WS}"
CAB = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}

def pedir(ruta: str) -> dict:
    r = requests.get(API + ruta, headers=CAB, timeout=60)
    r.raise_for_status()
    return r.json()

# OneLake availability de estado_linea: la deja también como tabla Delta, para leerla desde lh_bronze.
# Git no guarda esta política; repetirla no cambia nada.
base = next(b for b in pedir("/kqlDatabases")["value"] if b["displayName"] == "eh_madera")
r = requests.post(base["properties"]["queryServiceUri"] + "/v1/rest/mgmt", timeout=60,
                  headers={"Authorization": f"Bearer {notebookutils.credentials.getToken('kusto')}"},
                  json={"db": base["id"], "csl": ".alter-merge table estado_linea policy mirroring "
                        "dataformat=parquet with (IsEnabled=true, TargetLatencyInMinutes=5)"})
r.raise_for_status()

es_id = next(e["id"] for e in pedir("/eventstreams")["value"] if e["displayName"] == "es_planta")
fuente = next(s["id"] for s in pedir(f"/eventstreams/{es_id}/topology")["sources"] if s["name"] == "planta")
con = pedir(f"/eventstreams/{es_id}/sources/{fuente}/connection")
productor = EventHubProducerClient.from_connection_string(
    con["accessKeys"]["primaryConnectionString"], eventhub_name=con["eventHubName"])

def enviar(eventos: list[dict]):
    lote = productor.create_batch()
    for e in eventos:
        dato = EventData(json.dumps(e))
        try:
            lote.add(dato)
        except ValueError:                                 # lote lleno: se manda y se abre otro
            productor.send_batch(lote)
            lote = productor.create_batch()
            lote.add(dato)
    productor.send_batch(lote)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# señal de un día pasado, para compararla con el parte de paradas (nb_gold_paradas_sensor)
if reproducir_dia:
    import pandas as pd
    sql = notebookutils.data.connect_to_artifact("lh_silver")          # SQL analytics endpoint
    paradas = sql.query("SELECT fecha, linea, minutos FROM dbo.paradas")
    paradas["fecha"] = pd.to_datetime(paradas.fecha).dt.date
    dia = max(paradas.fecha) if reproducir_dia == "ultimo" else date.fromisoformat(reproducir_dia)
    partes = [(r.linea, int(r.minutos)) for r in paradas[paradas.fecha == dia].itertuples()]
    eventos = dia_completo(dia, partes)
    enviar(eventos)
    print(f"{dia}: {len(eventos)} eventos enviados, {len(partes)} paradas en el parte")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# simulación en vivo: abrir la página "En vivo" del informe mientras corre
random.seed()
fin, inicio, enviados = time.time() + minutos * 60, time.time(), 0
try:
    while time.time() < fin:
        t0 = time.time()
        minuto = (t0 - inicio) / 60
        lote = ciclo(minuto, datetime.now(timezone.utc))
        enviar(lote)
        enviados += len(lote)
        if enviados % (len(lote) * 6) == 0:
            print(f"{datetime.now(UY):%H:%M:%S} minuto {minuto:.0f}: {enviados} eventos")
        time.sleep(max(0, seg - (time.time() - t0)))
finally:
    productor.close()
print("Fin de la simulación:", enviados, "eventos en vivo")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
