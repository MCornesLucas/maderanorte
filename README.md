# MaderaNorte en Microsoft Fabric

Proyecto completo del manual *Fabric, Python y SQL – Industria de la madera*: aserradero ficticio en
Rivera, datos generados dentro de Fabric, medallion, modelos, IA, vigía de calidad y CI/CD a PROD.

## Qué hay en el repo

| Carpeta / archivo | Contenido |
|---|---|
| `fabric/` | Ítems de Fabric en carpetas por capa: 4 lakehouses, `vl_madera`, 19 notebooks y `pl_diario` |
| `fabric/parameter.yml` | Cambios de DEV a PROD para fabric-cicd |
| `src/`, `tests/` | Reglas de negocio puras y sus tests |
| `scripts/deploy.py`, `azure-pipelines.yml` | Publicación en PROD desde Azure DevOps |
| `docs/` | Consultas de control y Data Agent |
| `opcional/` | Tiempo real (cap. 14) y revisión de PR con Claude (Apéndice C) |
| `CLAUDE.md` | Contexto y reglas para Claude Code y para la revisión de código |

## Estructura medallion

| Carpeta del workspace | Lakehouse | Notebooks |
|---|---|---|
| `01_bronze` | `lh_bronze`: `Files/landing` y tablas tal como llegan | `nb_generar_datos`, `nb_bronze_archivos` |
| `02_silver` | `lh_silver`: tablas limpias, sin duplicados, SCD2 | `nb_silver_maestros`, `nb_silver_trozas`, `nb_silver_operacion` |
| `03_gold` | `lh_gold`: dimensiones, hechos, modelos e IA | `nb_gold_*`, `nb_ds_*`, `nb_ia_*` |
| `04_control` | `lh_control`: log de corridas, errores de calidad, vigía, uso de IA | `nb_ctl_vigia`, `nb_ctl_semanal`, `nb_ctl_salud` |
| `05_orquestacion` | | `nb_orquestador`, `pl_diario` |
| `00_config` | | `nb_00_configurar`, `nb_utils`, `nb_lib_*`, `vl_madera` |

El código nombra las tablas `<lakehouse>.<tabla>` (por ejemplo `lh_silver.trozas`), así cada notebook lee
y escribe en la capa que corresponde sin depender de su lakehouse por defecto.

## Flujo diario

`pl_diario` → `nb_orquestador`, que corre todo en **una sola sesión Spark** (runMultiple):

bronze (8 orígenes) → silver → gold → rendimiento (LightGBM) + EUDR/FSC + anomalías de secado
(Apéndice E) → alertas y reclamos con IA → vigía (Apéndice D) → mantenimiento (lunes) → `nb_ctl_salud`.

Si algo falla, falla el pipeline y avisa (paso 7).

## Paso a paso

### 1. Azure: capacidad
1. Portal de Azure → **Microsoft Fabric** → **Create**: grupo `rg-maderanorte`, nombre `capmaderanorte`,
   región **Brazil South**, tamaño **F2**, administrador: tu cuenta.
2. Pausarla siempre que no se use (**Pause** en el recurso). Pausada no cobra cómputo.

### 2. Fabric: configuración del tenant
**Admin portal → Tenant settings**, habilitar:
- *Users can create Fabric items*
- *Users can use Copilot and other features powered by Azure OpenAI* (AI Functions)
- Si la IA da error de región: *Data sent to Azure OpenAI can be processed outside your capacity's
  geographic region*
- *Users can synchronize workspace items with their Git repositories*
- *Service principals can use Fabric APIs* (para el paso 9)

### 3. Workspaces
Crear `ws_madera_dev` y `ws_madera_prod`, ambos con la capacidad `capmaderanorte`
(*Workspace settings → License info*).

### 4. Conectar DEV a Git
`ws_madera_dev` → *Workspace settings → Git integration → Azure DevOps*:
organización `<tu-organización>`, proyecto `MaderaNorte`, repo `MaderaNorte`, rama `main`,
**Git folder `fabric`** → **Connect and sync**. Se crean el lakehouse, la Variable Library,
los notebooks y el pipeline.

### 5. Asociar los lakehouses (una vez)
1. Abrir `nb_00_configurar` → **Run all** (unos 10 minutos). Asocia a cada notebook el lakehouse de su capa.
2. **Source control → Commit** con el mensaje "Asociar lakehouses".

### 6. Datos y primera corrida
1. `nb_generar_datos` → **Run all** (unos minutos): ~160 000 trozas del 05/01/2026 a ayer.
2. `pl_diario` → **Run**. La primera vez entrena el modelo.
3. Revisar con `docs/consultas.sql` en el SQL analytics endpoint de `lh_gold`.

Resultados esperados: desvío de L1 de unos −7 puntos del 16 al 21/11; K07 entre las cargas de secado
raras; contenedores a la UE con R041 y R052 sin polígono; el vigía en "Sin observaciones".

### 7. Aviso de error y horario (opcional, con la capacidad encendida)
1. En `pl_diario`: agregar una actividad **Teams** (o **Office 365 Outlook**) conectada con
   **On fail** a `nb_orquestador`. Mensaje:
   `Falló @{pipeline().PipelineName}: @{activity('nb_orquestador').error.message}`
2. **Schedule**: lunes a sábado 06:30, (UTC-03:00) Montevideo.
3. Commit. Sin schedule, el pipeline solo corre cuando lo ejecutás.

### 8. Apagar
Pausar `capmaderanorte` en Azure. El presupuesto `presupuesto-mensual` avisa al 50/80/100 % de USD 30.

### 9. CI/CD a PROD
1. **Entra ID → App registrations → New**: `sp-maderanorte-cicd`. Crear un secreto
   (*Certificates & secrets*) y copiarlo.
2. Agregar `sp-maderanorte-cicd` como **Admin** de `ws_madera_prod` (*Manage access*).
3. Azure DevOps → **Pipelines → Library → + Variable group** `maderanorte-cicd`:
   `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` (candado: secreto) y
   `WORKSPACE_ID_PROD` (el GUID de la URL de `ws_madera_prod`).
4. **Pipelines → Environments → New** `maderanorte-prod` → *Approvals and checks* → aprobación tuya.
5. **Pipelines → New pipeline → Azure Repos Git → MaderaNorte → Existing YAML** → `/azure-pipelines.yml`.
6. Cada cambio en `main`: tests → aprobación → publicación en `ws_madera_prod`.
7. En PROD, la primera vez: `nb_generar_datos` → Run all, y `pl_diario` → Run.

Si en PROD un notebook queda sin lakehouse, correr ahí `nb_00_configurar` (pasa si se publicó antes
del commit del paso 5).

## Opcionales
- **Data Agent**: `docs/data_agent.md`.
- **Tiempo real** (cap. 14): Eventhouse `eh_madera` + Eventstream `es_planta`, scripts en
  `opcional/tiempo_real/`. Consume capacidad mientras recibe eventos.
- **Revisión de PR con Claude** (Apéndice C): `opcional/revision_claude/revision-claude.yml`. Necesita una
  clave de la API de Anthropic, o Claude en Microsoft Foundry.
- **Informe Power BI**: documento aparte (Import desde el SQL endpoint).

## Diferencias con el manual
- Orquestación con `runMultiple` en un solo notebook, en vez de `pl_master` + actividades sueltas:
  una sola sesión Spark, menos capacidad.
- IA solo con AI Functions (gpt-5-mini integrado): sin Azure OpenAI, Key Vault ni claves.
  `ia_habilitada = false` en `vl_madera` apaga las llamadas.
- Sin Environment propio: LightGBM, scikit-learn y MLflow vienen en el runtime de Fabric.

## Desarrollo local
```bash
pip install -r requirements-dev.txt
pytest -q
ruff check src tests scripts
```
