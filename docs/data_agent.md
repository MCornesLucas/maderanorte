# Data Agent `da_madera` (opcional)

1. En `ws_madera_dev`: **New item → Data agent** → `da_madera`.
2. Fuentes: `lh_gold` (todas las tablas) y `lh_control` (`dq_resultados`, `vigia_diagnosticos`, `run_log`,
   `dq_errores`). Cuando exista el modelo semántico, agregarlo también.
3. **Agent instructions**:

```text
Sos el asistente de planta de MaderaNorte (aserradero en Rivera, línea L1 de eucalipto y L2 de pino).
Respondé en español rioplatense, con volúmenes en m3, porcentajes con un decimal y montos en USD.
"Rendimiento" = m3 de tablas / m3 de trozas, siempre ponderado por volumen.
"Desvío" = rendimiento real menos esperado para esas trozas (tabla desvio_rendimiento_turno).
Para alertas usá lh_gold.alertas_ia; para trazabilidad, lh_gold.eudr_contenedores y lh_gold.fact_trazabilidad.
Humedad final en rango = entre 10 % y 12 %.
Para preguntas sobre fallas o números raros usá lh_control.dq_resultados y lh_control.vigia_diagnosticos.
origen_falla = DATO significa que el problema vino del origen; PROCESO, que ocurrió en el pipeline.
Citá siempre el control, la fecha y la evidencia.
Si la pregunta no se puede responder con estas tablas, decilo.
```

4. **Example queries**: copiar las de `docs/consultas.sql` con su pregunta.
5. **Publish**. Preguntas de prueba: "¿falló algo ayer?", "¿qué turnos de L1 rindieron menos de lo
   esperado en noviembre?", "¿qué contenedores a la UE tienen la geolocalización incompleta?".

Después: *Source control → Commit* para guardarlo en Git. Para publicarlo en PROD, agregar
`"DataAgent"` a `item_type_in_scope` en `scripts/deploy.py`.
