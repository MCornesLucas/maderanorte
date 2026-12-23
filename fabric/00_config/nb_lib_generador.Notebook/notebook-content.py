# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# nb_lib_generador: funciones del generador del caso MaderaNorte (%run nb_lib_generador).
# Las usan nb_generar_datos (carga inicial) y nb_generar_incremental (un archivo por día).
# generador del caso MaderaNorte (aserradero ficticio en Rivera)
# Valores inspirados en estudios publicados (rendimiento, humedad, conicidad); no son datos de ninguna empresa.
# Errores sembrados a propósito: 25 volúmenes negativos, 15 trozas sin rodal, 200 duplicados,
# sierra desalineada en L1 (16 al 21/11/2026), cámara K07 con humedad alta (15/10 al 20/11/2026)
# y los rodales R041 y R052 sin polígono (EUDR).
import json, math, random, shutil
from datetime import date, timedelta
from pathlib import Path
import numpy as np
import pandas as pd

rng = np.random.default_rng(7)
random.seed(7)

# ---------- maestros ----------
def rodales(n=60):
    filas, feats = [], []
    for i in range(1, n + 1):
        especie = "eucalipto" if i <= 36 else "pino"
        lat0, lon0 = -31.0 - rng.uniform(0, 0.5), -55.3 - rng.uniform(0, 0.6)
        ha = round(float(rng.uniform(12, 90)), 1)
        lado = math.sqrt(ha * 10000) / 111_000            # grados aprox. de un cuadrado de esa área
        poligono = [[round(lon0, 6), round(lat0, 6)], [round(lon0 + lado, 6), round(lat0, 6)],
                    [round(lon0 + lado, 6), round(lat0 - lado, 6)], [round(lon0, 6), round(lat0 - lado, 6)],
                    [round(lon0, 6), round(lat0, 6)]]
        filas.append({"rodal_id": f"R{i:03d}", "predio": f"Predio {1 + (i - 1) // 6}",
                      "especie": especie, "anio_plantacion": int(rng.integers(2000, 2012)),
                      "superficie_ha": ha,
                      "podado": bool(rng.random() < (0.8 if especie == "eucalipto" else 0.5)),
                      "certificacion": "FSC 100%", "lat_centro": round(lat0 - lado / 2, 6),
                      "lon_centro": round(lon0 + lado / 2, 6)})
        if i not in (41, 52):                             # 2 rodales sin polígono: brecha para EUDR
            feats.append({"type": "Feature", "properties": {"rodal_id": f"R{i:03d}", "area_ha": ha},
                          "geometry": {"type": "Polygon", "coordinates": [poligono]}})
    return pd.DataFrame(filas), {"type": "FeatureCollection", "features": feats}

PRODUCTOS = [  # producto_id, especie, espesor, ancho, grado, precio USD/m3
    ("EG25100C", "eucalipto", 25, 100, "Clear", 610), ("EG25100S", "eucalipto", 25, 100, "Select", 430),
    ("EG38150C", "eucalipto", 38, 150, "Clear", 650), ("EG38150S", "eucalipto", 38, 150, "Select", 450),
    ("EGIND", "eucalipto", 25, 75, "Industrial", 250),
    ("PT25150C", "pino", 25, 150, "Clear", 460), ("PT50100N1", "pino", 50, 100, "No.1", 310),
    ("PT25100N2", "pino", 25, 100, "No.2", 210), ("PTIND", "pino", 22, 75, "Industrial", 170)]

def productos(precios_julio=False):
    filas = []
    for pid, esp, e, a, g, p in PRODUCTOS:
        if precios_julio and esp == "eucalipto" and g != "Industrial":
            p = round(p * 0.95)                           # baja de precio tras aranceles en EE. UU.
        filas.append({"producto_id": pid, "descripcion": f"{esp.capitalize()} {e}x{a} {g}",
                      "especie": esp, "espesor_mm": e, "ancho_mm": a, "grado": g, "precio_usd_m3": p,
                      "vigente_desde": "2026-07-01" if precios_julio else "2026-01-01"})
    return pd.DataFrame(filas)

CLIENTES = [("C01", "Holz Import BV", "Países Bajos", "UE"), ("C02", "Legnami Nord", "Italia", "UE"),
            ("C03", "Maderas Ibéricas", "España", "UE"), ("C04", "Timber Trade UK", "Reino Unido", "Otros"),
            ("C05", "Gulf Lumber Inc", "Estados Unidos", "EEUU"),
            ("C06", "Pacific Moulding", "Estados Unidos", "EEUU"),
            ("C07", "Xiamen Wood", "China", "Asia"), ("C08", "Saigon Furniture", "Vietnam", "Asia"),
            ("C09", "Barraca Local", "Uruguay", "Local"), ("C10", "Nordic Joinery", "Alemania", "UE")]

def clientes():
    return pd.DataFrame([{"cliente_id": c, "nombre": n, "pais": p, "mercado": m,
                          "requiere_eudr": m == "UE"} for c, n, p, m in CLIENTES])

def camaras(n=12):
    return pd.DataFrame({"camara_id": [f"K{i:02d}" for i in range(1, n + 1)],
                         "capacidad_m3": [120 if i <= 8 else 90 for i in range(1, n + 1)],
                         "tipo": ["vapor" if i <= 10 else "deshumidificación" for i in range(1, n + 1)]})

# ---------- producción ----------
def dias_habiles(desde, hasta):
    d = desde
    while d <= hasta:
        if d.weekday() < 6:                               # lunes a sábado
            yield d
        d += timedelta(days=1)

def rendimiento_base(esp, dpf, curv, rajada, podado, horas_sierra, falla_l1):
    r = (0.40 if esp == "eucalipto" else 0.47) + 0.0045 * (dpf - 18)
    r -= 0.012 * curv + (0.06 if rajada else 0) - (0.02 if podado else 0)
    r -= 0.004 * max(0, horas_sierra - 3)                 # sierra gastada
    r -= 0.07 if falla_l1 else 0                          # sierra desalineada (semana de noviembre)
    return float(np.clip(r + rng.normal(0, 0.035), 0.18, 0.68))

def produccion(desde, hasta, rod, n_troza=0, n_paq=0):
    """n_troza y n_paq: último número usado (para continuar la numeración en cargas incrementales)."""
    euc = rod[rod.especie == "eucalipto"]
    pin = rod[rod.especie == "pino"]
    precios = {p[0]: p for p in PRODUCTOS}
    trozas, prod, paradas, paquetes = [], [], [], []
    for d in dias_habiles(desde, hasta):
        for linea, esp, base_rod, n_dia in (("L1", "eucalipto", euc, 300), ("L2", "pino", pin, 260)):
            hoy_rod = base_rod.sample(3, random_state=int(rng.integers(1e9)))
            falla = linea == "L1" and date(2026, 11, 16) <= d <= date(2026, 11, 21)
            vol_prod = {}
            for turno in (1, 2):
                horas_sierra = 0.0
                # paradas del turno (planificadas y no planificadas)
                for h in range(8):
                    if h in (4,):
                        paradas.append({"fecha": d, "linea": linea, "turno": turno, "minutos": 15,
                                        "motivo": "cambio de sierra", "planificada": True})
                        horas_sierra = 0
                    if rng.random() < 0.10:
                        paradas.append({"fecha": d, "linea": linea, "turno": turno,
                                        "minutos": int(rng.integers(5, 45)),
                                        "motivo": random.choice(["atasco en transportador",
                                                                 "falla eléctrica", "falta de trozas",
                                                                 "ajuste de escáner"]),
                                        "planificada": False})
                    for _ in range(n_dia // 16):
                        n_troza += 1
                        r = hoy_rod.iloc[int(rng.integers(0, 3))]
                        dpf = float(np.clip(rng.normal(30 if esp == "eucalipto" else 27, 5.5), 16, 52))
                        largo = random.choice([2.4, 3.0, 3.6, 4.2] if esp == "eucalipto" else [3.0, 3.9, 4.8])
                        conic = float(np.clip(rng.normal(1.0, 0.25), 0.3, 2.0))          # cm por metro
                        dpg = dpf + conic * largo
                        vol = math.pi / 4 * ((dpf / 100) ** 2 + (dpg / 100) ** 2) / 2 * largo   # Smalian
                        curv = float(np.clip(rng.gamma(2, 1.2), 0, 12))                    # mm por metro
                        rajada = esp == "eucalipto" and rng.random() < 0.12
                        rend = rendimiento_base(esp, dpf, curv, rajada, bool(r.podado),
                                                horas_sierra + _ * 0.05, falla)
                        tid = f"T{n_troza:07d}"
                        trozas.append({"troza_id": tid, "fecha": d, "turno": turno, "linea": linea,
                                       "rodal_id": r.rodal_id, "especie": esp,
                                       "diam_punta_fina_cm": round(dpf, 1),
                                       "diam_punta_gruesa_cm": round(dpg, 1),
                                       "largo_m": largo, "curvatura_mm_m": round(curv, 1),
                                       "rajadura_punta": rajada, "volumen_m3": round(vol, 4)})
                        # reparto en grados: más Clear en trozas gruesas y podadas
                        p_clear = np.clip(0.15 + 0.012 * (dpf - 20) + (0.12 if r.podado else 0)
                                          - (0.08 if rajada else 0), 0.02, 0.7)
                        p_ind = np.clip(0.35 - 0.006 * (dpf - 20) + 0.02 * curv, 0.1, 0.7)
                        reparto = np.array([p_clear, 1 - p_clear - p_ind, p_ind])
                        reparto = reparto.clip(0.01) / reparto.clip(0.01).sum()
                        opciones = ([("EG25100C", "EG38150C"), ("EG25100S", "EG38150S"), ("EGIND",)]
                                    if esp == "eucalipto"
                                    else [("PT25150C",), ("PT50100N1",), ("PT25100N2", "PTIND")])
                        for frac, grupo in zip(reparto, opciones):
                            pid = random.choice(grupo)
                            v = round(vol * rend * frac, 4)
                            e, a = precios[pid][2], precios[pid][3]
                            prod.append({"troza_id": tid, "fecha": d, "linea": linea, "producto_id": pid,
                                         "piezas": max(1, round(v / (e * a * 3.0 / 1e6))),
                                         "volumen_verde_m3": v})
                            vol_prod[pid] = vol_prod.get(pid, 0) + v
            # paquetes del día: mezclan los rodales procesados (lo que exige la trazabilidad)
            for pid, v in vol_prod.items():
                while v > 0.5:
                    n_paq += 1
                    vv = min(v, 5.0)
                    paquetes.append({"paquete_id": f"P{n_paq:07d}", "fecha_produccion": d, "linea": linea,
                                     "producto_id": pid, "volumen_m3": round(vv, 3),
                                     "rodales": ";".join(sorted(hoy_rod.rodal_id))})
                    v -= vv
    return (pd.DataFrame(trozas), pd.DataFrame(prod), pd.DataFrame(paradas), pd.DataFrame(paquetes))

def secado(desde, hasta, cams, inicios=None, n=0):
    """inicios: {camara_id: fecha} para seguir desde la última carga de cada cámara; n: último número usado."""
    cargas = []
    for _, c in cams.iterrows():
        d = inicios[c.camara_id] if inicios else desde + timedelta(days=int(rng.integers(0, 3)))
        while d < hasta:
            n += 1
            esp = "eucalipto" if rng.random() < 0.6 else "pino"
            esp_mm = random.choice([25, 38]) if esp == "eucalipto" else random.choice([22, 25, 50])
            horas = (150 + 4.0 * esp_mm if esp == "eucalipto" else 60 + 1.6 * esp_mm) * rng.uniform(0.9, 1.15)
            ch_ini = rng.normal(105, 8) if esp == "eucalipto" else rng.normal(120, 12)
            ch_fin = rng.normal(11.2, 0.7)
            if c.camara_id == "K07" and date(2026, 10, 15) <= d <= date(2026, 11, 20):
                ch_fin += 3.5                             # sensor de humedad descalibrado
            defectos = max(0.0, rng.normal(3.0 if esp == "eucalipto" else 1.5, 1.2) + max(0, 9.5 - ch_fin))
            ini = pd.Timestamp(d) + pd.Timedelta(hours=7)
            fin = ini + pd.Timedelta(hours=float(horas))
            cargas.append({"carga_id": f"S{n:05d}", "camara_id": c.camara_id, "inicio": ini.round("min"),
                           "fin": fin.round("min"), "especie": esp, "espesor_mm": esp_mm,
                           "volumen_m3": round(float(c.capacidad_m3 * rng.uniform(0.85, 1.0)), 1),
                           "ch_inicial": round(float(ch_ini), 1), "ch_final": round(float(ch_fin), 1),
                           "defectos_pct": round(float(defectos), 1),
                           "vapor_t": round(float(horas * rng.uniform(0.9, 1.1) * 0.35), 1)})
            d = fin.date() + timedelta(days=1)          # un día de descarga y carga
    return pd.DataFrame(cargas)

def pedidos_y_embarques(desde, hasta, paq):
    peds, cli = [], [c[0] for c in CLIENTES]
    pesos = [3, 2, 1, 1, 3, 2, 2, 1, 1, 1]
    paq = paq.sort_values("fecha_produccion").copy()
    paq["contenedor_id"] = None
    libres = {pid: list(g.index) for pid, g in paq.groupby("producto_id")}
    n, n_cont = 0, 0
    d = desde + timedelta(days=20)
    while d <= hasta:
        for _ in range(int(rng.poisson(1.3))):
            n += 1
            c = random.choices(cli, weights=pesos)[0]
            pid = random.choice([p[0] for p in PRODUCTOS if p[4] != "Industrial"])
            vol = round(float(rng.uniform(40, 62)), 1)
            prometida = d + timedelta(days=int(rng.integers(20, 45)))
            # asignar paquetes producidos antes de la fecha prometida - 7 (secado)
            elegidos, acum = [], 0.0
            for idx in libres.get(pid, []):
                if paq.at[idx, "fecha_produccion"] <= prometida - timedelta(days=12) and acum < vol:
                    elegidos.append(idx); acum += paq.at[idx, "volumen_m3"]
            real = None
            if acum >= vol * 0.95 and prometida <= hasta:
                n_cont += 1
                cont = f"CONT{n_cont:05d}"
                for idx in elegidos:
                    paq.at[idx, "contenedor_id"] = cont
                    libres[pid].remove(idx)
                atraso = int(max(0, rng.normal(-1, 4)))
                real = prometida + timedelta(days=atraso)
            else:
                cont = None
            peds.append({"pedido_id": f"PE{n:05d}", "fecha": d, "cliente_id": c, "producto_id": pid,
                         "volumen_m3": vol, "precio_usd_m3": None, "fecha_prometida": prometida,
                         "fecha_embarque": real, "contenedor_id": cont})
        d += timedelta(days=1)
    return pd.DataFrame(peds), paq

TEXTOS_ES = [
    "Llegaron tablas con rajaduras en las puntas en el pedido {p}, aprox. {n} piezas.",
    "Contenedor {c}: varias tablas alabeadas, no sirven para molduras.",
    "La humedad medida en destino está entre 15 y 17 %, por encima de lo acordado. Pedido {p}.",
    "Medidas fuera de tolerancia: espesor de 23 mm en lugar de 25 mm, pedido {p}.",
    "Hay manchas azules en el pino del pedido {p}.",
    "Se ven tablas con colapso, superficie ondulada, en el contenedor {c}.",
    "El embarque {c} llegó con 9 días de atraso y nos paró la producción.",
    "Faltan los documentos de origen del contenedor {c} que pide nuestro importador.",
]
TEXTOS_EN = [
    "Several boards in order {p} show end splits, around {n} pieces affected.",
    "Moisture content at arrival is 16-18%, above the agreed 12%. Container {c}.",
    "Boards are warped (bow and twist), container {c}. Not usable for joinery.",
    "Blue stain on pine boards from order {p}.",
    "Thickness out of tolerance, 23 mm instead of 25 mm, order {p}.",
    "Shipment {c} arrived late and we are missing the geolocation data for the EUDR due diligence.",
]

def reclamos(peds, hasta):
    emb = peds[peds.contenedor_id.notna()]
    filas = []
    for i, r in enumerate(emb.sample(min(160, len(emb)), random_state=3).itertuples(), start=1):
        en = r.cliente_id in ("C01", "C04", "C05", "C06", "C07", "C08", "C10")
        t = random.choice(TEXTOS_EN if en else TEXTOS_ES)
        llegada = r.fecha_embarque + timedelta(days=int(rng.integers(25, 50)))
        piezas = int(rng.integers(10, 80))
        if llegada > hasta:                               # todavía no llegó: no puede haber reclamo
            continue
        filas.append({"reclamo_id": i, "fecha": str(llegada),
                      "cliente_id": r.cliente_id, "pedido_id": r.pedido_id,
                      "texto": t.format(p=r.pedido_id, c=r.contenedor_id, n=piezas)})
    return filas

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
