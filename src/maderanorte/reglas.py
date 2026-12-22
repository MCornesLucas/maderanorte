"""Reglas de negocio del aserradero: Python puro, sin Spark ni Fabric, se testean en segundos."""
import math


def volumen_smalian(d_fina_cm: float, d_gruesa_cm: float, largo_m: float) -> float:
    """Volumen de troza en m3: promedio de las áreas de las dos puntas por el largo."""
    area = lambda d: math.pi / 4 * (d / 100) ** 2
    return (area(d_fina_cm) + area(d_gruesa_cm)) / 2 * largo_m


def rendimiento(m3_tablas: float, m3_trozas: float) -> float:
    if m3_trozas <= 0:
        raise ValueError("el volumen de trozas debe ser positivo")
    return m3_tablas / m3_trozas


def clase_diametrica(d_cm: float, ancho: int = 5) -> str:
    base = int(d_cm // ancho * ancho)
    return f"{base}-{base + ancho - 1}"


def oee(min_disponibles: float, min_no_planificadas: float, trozas: int, trozas_hora: float,
        m3_primera: float, m3_tablas: float) -> dict:
    operativos = min_disponibles - min_no_planificadas
    disp = operativos / min_disponibles
    desem = min(1.0, trozas / (trozas_hora * operativos / 60)) if operativos > 0 else 0.0
    cal = m3_primera / m3_tablas if m3_tablas else 0.0
    return {"disponibilidad": disp, "desempeno": desem, "calidad": cal, "oee": disp * desem * cal}


def humedad_en_rango(ch_final: float, minimo: float = 10.0, maximo: float = 12.0) -> bool:
    return minimo <= ch_final <= maximo


def factor_conversion(m3_salida: float, m3_entrada: float) -> float:
    """Definición FSC: salida dividida entrada del proceso de transformación."""
    return round(m3_salida / m3_entrada, 4)
