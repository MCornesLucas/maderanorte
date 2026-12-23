# MaderaNorte en Microsoft Fabric

Caso de práctica: aserradero ficticio en Rivera (línea L1 eucalipto, L2 pino, 12 cámaras de secado,
exportación). Datos generados por `nb_generar_datos`; no son datos de ninguna empresa.

## Estructura
- `fabric/`: ítems en formato Git de Fabric, en carpetas por capa (`01_bronze` … `07_tiempo_real`).
  Workspace DEV conectado a `main`, carpeta `fabric`.
- `fabric/*.Notebook/notebook-content.py`: celdas separadas por `# CELL` / `# PARAMETERS CELL`.
- `src/maderanorte/`: reglas de negocio puras (sin Spark), con tests en `tests/`.
- `azure-pipelines.yml`: CI (lint, tests y Best Practice Analyzer del modelo). No publica.
- PROD se publica con el deployment pipeline `dp_maderanorte` (DEV → PROD). `scripts/deploy.py` queda como alternativa, sin uso.

## Arquitectura
- Medallion en cuatro lakehouses: `lh_bronze`, `lh_silver`, `lh_gold` y `lh_control`.
- Tablas siempre con nombre `<lakehouse>.<tabla>`; archivos con `ruta_files(lakehouse, sub)` de `nb_utils`.
- `pl_diario` → `nb_orquestador` (runMultiple, una sola sesión Spark) → bronze, silver, gold, modelos,
  IA, vigía y `nb_ctl_salud`, que falla a propósito si algo no está bien.
- IA: solo AI Functions de Fabric (`df.ai.generate_response` con salida JSON estricta). Sin claves. Modelo y
  razonamiento en `vl_madera` (`ia_modelo`, `ia_razonamiento`), aplicados con `configurar_ia(vl)`.
- Tiempo real (`07_tiempo_real`): `nb_simulador_planta` → `es_planta` (Eventstream) → `eh_madera` (Eventhouse).
  El informe lee las funciones `pbi_*` por DirectQuery. `lh_bronze.estado_linea` es un acceso directo a `eh_madera`.
  `ac_planta` (Activator) avisa por Teams; las condiciones van con *becomes*, para avisar una vez por falla.
- Valores por entorno: Variable Library `vl_madera` (value set PROD para producción).

## Convenciones
- Notebooks `nb_<capa>_<tema>`; tablas y columnas snake_case; columnas técnicas con prefijo `_`.
- Unidades en el nombre: `_m3`, `_cm`, `_pct`, `_usd`.
- Cada notebook: `%run nb_utils`, escribe en `lh_control.run_log` y termina con `salir(...)`.
- Silver con MERGE por clave de negocio: reejecutar no duplica.

## Git
- Nunca trabajar directo en `main`: una rama por cambio (`feature/<tema>`), pull request a `main` y merge cuando el CI pasa.
- Guía: `docs/ramas_y_pr.md`.

## Comandos
- Tests: `pytest -q` · Lint: `ruff check src tests scripts`

## Revisión de código
- Máximo 5 hallazgos, ordenados por gravedad, una línea cada uno: `archivo:línea — problema — corrección`.
- Sin introducción ni resumen. Sin hallazgos: responder solo "Sin observaciones".
- Revisar: MERGE por clave; esquema explícito en hechos (sin inferSchema); IDs, URLs o secretos fijos en
  el código (usar `vl_madera`); `notebookutils.notebook.exit()` dentro de try/except; porcentajes
  ponderados por volumen o minutos; `collect()`/`toPandas()` sobre tablas grandes; IA sin salida
  estructurada o calculando volúmenes y montos.

## Power BI (fabric/06_reporte/informe_madera)
- Proyecto PBIP con TMDL y PBIR. Origen: SQL analytics endpoint de `lh_gold`, esquema `dbo`, modo Import. Solo las tablas `vivo_*` usan DirectQuery, a `eh_madera`.
- Las tablas `vivo_*` se conectan con los parámetros `ClusterKQL` y `BaseKQL`.
- Conexión solo con los parámetros `Servidor` y `BaseDatos` (`Sql.Database(Servidor, BaseDatos)`). Nunca escribir el servidor fijo en una tabla.
- Modelo estrella. Dimensiones: `dim_fecha` (tabla de fechas), `dim_linea` (calculada), `dim_producto`, `dim_rodal`, `dim_cliente`, `dim_camara`.
- Relaciones muchos a uno, filtro simple. Sin relaciones automáticas ni Auto date/time.
- Medidas solo en la tabla `Medidas`, con `displayFolder` y `formatString`. Porcentajes ponderados por volumen o minutos, nunca promedio de porcentajes.
- `fact_trazabilidad` tiene una fila por paquete y rodal: los volúmenes se suman por `paquete_id` distinto.
- Cambios al modelo con el MCP `powerbi-modeling` y Desktop abierto. Páginas y visuales en los archivos PBIR con Desktop cerrado.
- Un commit por cambio. No hacer push hasta que el modelo abra y refresque bien en Desktop.
- Toda tabla, columna y medida nueva lleva descripción (`///` en TMDL) y una fila en la tabla `Diccionario` del modelo.
- Formatos: porcentajes `#,0.0%;-#,0.0%;#,0.0%`, enteros `#,0`. Columnas numéricas con `summarizeBy: none`; claves foráneas y columnas que ya tienen medida, ocultas; claves primarias con `isKey`.
- El CI corre Best Practice Analyzer. Una regla que no aplica se excluye con la anotación `BestPracticeAnalyzer_IgnoreRules` (en el modelo o en el objeto), nunca ignorándola sin dejar registro.
