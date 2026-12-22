"""simulador_planta.py - Envía lecturas de 12 cámaras de secado y eventos de 2 líneas al custom endpoint
de Eventstream. Uso:  export ES_CONN="<connection string del custom endpoint>"
                      python simulador_planta.py --camara-falla K07 --parar-linea L1 --desde-min 20
"""
import argparse, json, os, random, time
from datetime import datetime, timezone

CAMARAS = [f"K{i:02d}" for i in range(1, 13)]
PROGRAMA = {"temp_bs": 62.0, "temp_bh": 52.0}       # set point de la etapa actual (°C)

def lectura_camara(cid: str, falla: bool) -> dict:
    bs = PROGRAMA["temp_bs"] + random.gauss(0, 0.8) - (9 if falla else 0)   # falla: no llega a temperatura
    bh = PROGRAMA["temp_bh"] + random.gauss(0, 0.6)
    return {"tipo": "camara", "id": cid, "ts": datetime.now(timezone.utc).isoformat(),
            "valores": {"temp_bs": round(bs, 1), "temp_bh": round(bh, 1),
                        "hr": round(min(99, 100 - 5.5 * (bs - bh) + random.gauss(0, 1)), 1),
                        "ch_est": round(random.uniform(14, 30), 1)}}

def evento_linea(lid: str, parada: bool) -> dict:
    return {"tipo": "linea", "id": lid, "ts": datetime.now(timezone.utc).isoformat(),
            "valores": {"estado": "parada" if parada else "marcha",
                        "velocidad_m_min": 0.0 if parada else round(random.uniform(85, 110), 1),
                        "diam_cm": None if parada else round(random.gauss(30, 5), 1)}}

def ciclo(minuto: int, a) -> list[dict]:
    eventos = [lectura_camara(c, c == a.camara_falla and minuto >= a.desde_min) for c in CAMARAS]
    for lid in ("L1", "L2"):
        parada = lid == a.parar_linea and minuto >= a.desde_min
        eventos += [evento_linea(lid, parada) for _ in range(1 if parada else 6)]   # ~6 trozas por 10 s
    return eventos

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--camara-falla", default="K07")
    ap.add_argument("--parar-linea", default="L1")
    ap.add_argument("--desde-min", type=int, default=20)
    ap.add_argument("--seg", type=int, default=10, help="segundos entre envíos")
    a = ap.parse_args()
    from azure.eventhub import EventData, EventHubProducerClient
    productor = EventHubProducerClient.from_connection_string(os.environ["ES_CONN"])
    t0 = time.time()
    with productor:
        while True:
            minuto = int((time.time() - t0) // 60)
            lote = productor.create_batch()
            for e in ciclo(minuto, a):
                lote.add(EventData(json.dumps(e)))
            productor.send_batch(lote)
            print(f"{datetime.now():%H:%M:%S} minuto {minuto}: enviados {len(lote)} eventos")
            time.sleep(a.seg)
