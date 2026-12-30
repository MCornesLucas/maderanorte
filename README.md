# MaderaNorte: analítica de un aserradero en Microsoft Fabric

**Español** · [English](README.en.md)

Prueba de concepto de punta a punta: desde los archivos de planta hasta un informe Power BI con modelos de
machine learning, IA, tiempo real y control de calidad de datos, publicada con DEV, PROD y CI/CD.

> La empresa es ficticia y los datos se generan dentro del proyecto. No son datos de ninguna empresa real.

### ▶ [Abrir el informe interactivo](https://app.powerbi.com/view?r=eyJrIjoiMmQwMjFkYmYtNWRiZi00MDVhLTk3NWYtZjg4Y2JkMjE2MjlmIiwidCI6IjA1ZGU0MTBjLWYxM2EtNGJhYi05YWNhLWQ3NDc3ZDE2MDA1YiIsImMiOjR9)

[![Página Resumen del informe](docs/img/resumen.png)](https://app.powerbi.com/view?r=eyJrIjoiMmQwMjFkYmYtNWRiZi00MDVhLTk3NWYtZjg4Y2JkMjE2MjlmIiwidCI6IjA1ZGU0MTBjLWYxM2EtNGJhYi05YWNhLWQ3NDc3ZDE2MDA1YiIsImMiOjR9)

## El problema

Un aserradero exportador tiene dos líneas (eucalipto y pino) y 12 cámaras de secado. La gerencia necesita saber:

- si el **rendimiento** de cada turno es bajo por la operación o por la materia prima que entró;
- qué **cámaras de secado** se están comportando raro;
- qué está pasando **ahora** en las cámaras y las líneas, con aviso si algo falla;
- qué **pedidos** van a salir tarde;
- qué **contenedores a la Unión Europea** no cumplen con la geolocalización que exige la EUDR;
- si puede **confiar en los datos** de hoy.

## Arquitectura

```mermaid
flowchart LR
  A[Archivos de planta<br/>8 orígenes] --> B[(lh_bronze)]
  B --> C[(lh_silver<br/>limpieza, MERGE, SCD2)]
  C --> D[(lh_gold<br/>modelo estrella)]
  D --> E[LightGBM e<br/>Isolation Forest]
  D --> F[AI Functions<br/>alertas y reclamos]
  E --> D
  F --> D
  D --> G[Modelo semántico<br/>Import]
  G --> H[Informe Power BI]
  D --> I[Data Agent]
  S[Sensores<br/>simulados] --> T[Eventstream] --> K[(Eventhouse<br/>KQL)]
  K -- DirectQuery --> G
  K -- acceso directo --> B
  K --> N[Activator<br/>avisos por Teams]
  J[(lh_control<br/>corridas, calidad, vigía)] --> G
  J --> I
```

`pl_diario` ejecuta `nb_orquestador`, que corre todo el proceso en una sola sesión de Spark. Si algo falla, manda un correo.

| Capa | Contenido |
|---|---|
| `lh_bronze` | Datos tal como llegan |
| `lh_silver` | Datos limpios, sin duplicados, con historia de los maestros |
| `lh_gold` | Dimensiones, hechos y resultados de los modelos y la IA |
| `lh_control` | Corridas, errores de calidad, controles del vigía y uso de la IA |

## Automatizaciones

| Qué se automatiza | Herramienta | Cómo se conecta con el tablero |
|---|---|---|
| Proceso diario completo: carga, modelos, IA y actualización del informe | Pipeline `pl_diario` + `nb_orquestador` | Una sola ejecución; al final refresca el modelo de Power BI |
| Aviso por correo si el proceso falla | Actividad de Outlook en `pl_diario` | Las corridas y los errores se ven en *Calidad de datos* |
| Aviso si una cámara se enfría o una línea se detiene | Activator (`ac_planta`) + Teams | Usa los mismos sensores que la página *En vivo* |
| Redacción de alertas y clasificación de reclamos | AI Functions de Fabric | Página *IA*. Las respuestas a clientes son borradores |
| Controles de datos, con diagnóstico si algo falla | `nb_ctl_vigia` + IA | Página *Calidad de datos* |
| Validación de cada cambio | Azure DevOps: tests y Best Practice Analyzer | Revisa el modelo semántico antes de aceptar el cambio |

## El informe

Proyecto PBIP con 32 tablas, 34 relaciones y 126 medidas DAX. Tiene 10 páginas principales, 3 de detalle
(drill through) y un tooltip. Incluye un diccionario de datos dentro del modelo.

**Producción y rendimiento.** Compara el rendimiento real con el que el modelo esperaba para esas trozas. En noviembre
la línea L1 cae y el modelo no: el problema es de operación, no de materia prima.

![Producción y rendimiento](docs/img/produccion.png)

**EUDR y FSC.** Muestra qué contenedores no pueden declararse y qué rodales lo causan.

![EUDR y FSC](docs/img/eudr.png)

**En vivo.** Lee por DirectQuery los sensores de las cámaras y las líneas (Eventstream → Eventhouse) y se actualiza sola.
Compara además las paradas que midió el sensor con las que se anotaron en el parte. Esta página está en el proyecto, no en
el informe interactivo publicado: solo tiene datos con la capacidad de Fabric encendida.

![En vivo](docs/img/en_vivo.png)

**Avisos.** Activator manda un mensaje de Teams cuando una cámara baja más de 5 °C de su programa o una línea lleva
3 minutos detenida. Avisa una vez por falla, no en cada lectura.

**Calidad de datos.** Controles diarios que separan las fallas del origen de las fallas del proceso.

![Calidad de datos](docs/img/calidad.png)

## La IA, en dos niveles

**En la solución**
- **LightGBM** estima el rendimiento esperado de cada troza. **Isolation Forest** marca cargas de secado anómalas.
- **AI Functions de Fabric** redactan alertas, clasifican reclamos y proponen un borrador de respuesta en el idioma del
  cliente, para que lo revise una persona: no se envía nada.
  Usan `gpt-5-mini` con razonamiento `medium`, configurable por ambiente.
  Las reglas deciden qué es una alerta; la IA no calcula volúmenes ni montos.
- **Vigía**: cuando un control falla, la IA redacta un diagnóstico con la evidencia.
- **Data Agent** para preguntar en lenguaje natural sobre `lh_gold` y `lh_control`.

![Alertas y reclamos con IA](docs/img/ia.png)

**En el desarrollo**
- Notebooks, modelo semántico, informe y documentación hechos con **Claude**, con el servidor MCP de Power BI y VS Code.
- `CLAUDE.md` fija la arquitectura, las convenciones y las reglas de revisión que la IA tiene que respetar.

## CI/CD

- Una rama por cambio y pull request a `main`.
- El CI corre lint, tests y **Best Practice Analyzer** sobre el modelo semántico. Si algo falla, no se puede mergear.
- PROD se publica con un deployment pipeline de Fabric (DEV → PROD).

El desarrollo se hizo en Azure DevOps. Este repo es la copia pública, sin IDs de workspace, servidores ni credenciales.

## Estructura del repo

| Carpeta | Contenido |
|---|---|
| `fabric/` | Lakehouses, 23 notebooks, pipeline, Eventhouse, Eventstream, Activator, informe, modelo semántico y Data Agent |
| `src/`, `tests/` | Reglas de negocio en Python puro y sus tests |
| `docs/` | [Instalación](docs/instalacion.md), [tiempo real](docs/tiempo_real.md), [ramas y pull requests](docs/ramas_y_pr.md), [Data Agent](docs/data_agent.md), SQL de control y enmascaramiento |
| `opcional/` | Consultas y alertas KQL de ejemplo, y revisión de pull requests con Claude |

## Tecnologías

Microsoft Fabric (Data Engineering, Real-Time Intelligence, Activator) · Power BI (DAX, TMDL, PBIP) · PySpark · Delta Lake · SQL · KQL · Python · MLflow · Azure DevOps · Git

## Autor

**Marcelo Cornes Lucas** · BI y datos · Rivera, Uruguay · [LinkedIn](https://www.linkedin.com/in/lic-marcelo-cornes-lucas)
