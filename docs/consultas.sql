-- Consultas para revisar el proceso. Correr en el SQL analytics endpoint de lh_gold
-- (los nombres de tres partes leen también lh_control, del mismo workspace).

-- Estado de los notebooks, últimos 7 días
SELECT notebook, estado, COUNT(*) AS corridas, ROUND(AVG(segundos), 0) AS seg_prom, MAX(ts) AS ultima
FROM lh_control.dbo.run_log
WHERE ts >= DATEADD(day, -7, GETDATE())
GROUP BY notebook, estado
ORDER BY notebook;

-- Alertas de planta del último día procesado
SELECT tipo, objeto, prioridad, titulo, accion, mensaje, importe_usd
FROM lh_gold.dbo.alertas_ia
WHERE fecha_proceso = (SELECT MAX(fecha_proceso) FROM lh_gold.dbo.alertas_ia)
ORDER BY CASE prioridad WHEN 'alta' THEN 1 WHEN 'media' THEN 2 ELSE 3 END, importe_usd DESC;

-- Turnos de L1 que rindieron menos de lo esperado (falla sembrada: 16 al 21/11/2026)
SELECT fecha, turno, ROUND(rend_real, 3) AS real, ROUND(rend_esperado, 3) AS esperado,
       ROUND(100 * desvio, 1) AS desvio_puntos
FROM lh_gold.dbo.desvio_rendimiento_turno
WHERE linea = 'L1' AND desvio < -0.03
ORDER BY fecha, turno;

-- Contenedores a la UE con geolocalización incompleta (EUDR)
SELECT contenedor_id, pais, pedido_id, rodales_sin_poligono, area_ha
FROM lh_gold.dbo.eudr_contenedores
WHERE completo = 'Incompleto'
ORDER BY contenedor_id;

-- Cargas de secado raras (Apéndice E; falla sembrada en K07, 15/10 al 20/11/2026)
SELECT carga_id, camara_id, fin, ROUND(score, 3) AS score, variable_principal, valor, mediana
FROM lh_gold.dbo.anomalias_secado
WHERE anomala = 1
ORDER BY score DESC;

-- Vigía (Apéndice D): controles con falla y diagnóstico
SELECT fecha_control, control, objeto, origen_falla, valor, esperado, evidencia
FROM lh_control.dbo.dq_resultados WHERE ok = 0 ORDER BY ts DESC;

SELECT TOP 5 fecha_control, hallazgos, titulo, tipo, resumen, avisar_a, accion
FROM lh_control.dbo.vigia_diagnosticos ORDER BY ts DESC;

-- Uso de la IA por día
SELECT fecha_proceso, modelo, SUM(llamadas) AS llamadas, SUM(errores) AS errores
FROM lh_control.dbo.ia_log GROUP BY fecha_proceso, modelo ORDER BY fecha_proceso DESC;
