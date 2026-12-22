import pytest

from maderanorte.reglas import (
    clase_diametrica,
    factor_conversion,
    humedad_en_rango,
    oee,
    rendimiento,
    volumen_smalian,
)


def test_smalian_cilindro():
    # con puntas iguales es un cilindro: pi/4 * 0,3^2 * 3
    assert volumen_smalian(30, 30, 3) == pytest.approx(0.2121, abs=1e-4)


def test_smalian_crece_con_la_conicidad():
    assert volumen_smalian(30, 34, 3) > volumen_smalian(30, 30, 3)


def test_rendimiento():
    assert rendimiento(0.44, 1.0) == pytest.approx(0.44)
    with pytest.raises(ValueError):
        rendimiento(1, 0)


@pytest.mark.parametrize("d,esperado", [(24.9, "20-24"), (25, "25-29"), (31.2, "30-34")])
def test_clase_diametrica(d, esperado):
    assert clase_diametrica(d) == esperado


def test_oee():
    r = oee(min_disponibles=900, min_no_planificadas=90, trozas=270, trozas_hora=22,
            m3_primera=60, m3_tablas=100)
    assert r["disponibilidad"] == pytest.approx(0.9)
    assert r["desempeno"] == pytest.approx(270 / (22 * 13.5))
    assert r["oee"] == pytest.approx(r["disponibilidad"] * r["desempeno"] * 0.6)


def test_humedad_y_factor():
    assert humedad_en_rango(11.2) and not humedad_en_rango(12.6)
    assert factor_conversion(441.7, 1000) == 0.4417
