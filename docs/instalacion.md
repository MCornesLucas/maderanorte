# Instalación

Los IDs de workspace, lakehouses y conexiones de este repo están en ceros: se completan en los pasos 5, 7 y 9.

## 1. Azure: capacidad
1. Portal de Azure → **Microsoft Fabric** → **Create**: grupo `rg-maderanorte`, nombre `capmaderanorte`,
   región **Brazil South**, tamaño **F2**, administrador: tu cuenta.
2. Pausarla siempre que no se use (**Pause** en el recurso). Pausada no cobra cómputo.

## 2. Fabric: configuración del tenant
**Admin portal → Tenant settings**, habilitar:
- *Users can create Fabric items*
- *Users can use Copilot and other features powered by Azure OpenAI* (AI Functions)
- Si la IA da error de región: *Data sent to Azure OpenAI can be processed outside your capacity's
  geographic region*
- *Users can synchronize workspace items with their Git repositories*
- *Service principals can use Fabric APIs* (solo si se usa `scripts/deploy.py`)

## 3. Workspaces
Crear `ws_madera_dev` y `ws_madera_prod`, ambos con la capacidad `capmaderanorte`
(*Workspace settings → License info*).

## 4. Conectar DEV a Git
Copiar este repo a Azure DevOps y después, en `ws_madera_dev` → *Workspace settings → Git integration → Azure DevOps*:
organización `<tu-organización>`, proyecto `MaderaNorte`, repo `MaderaNorte`, rama `main`,
**Git folder `fabric`** → **Connect and sync**. Se crean los lakehouses, la Variable Library,
los notebooks y el pipeline.

## 5. Asociar los lakehouses (una vez)
1. Abrir `nb_00_configurar` → **Run all** (unos 10 minutos). Asocia a cada notebook el lakehouse de su capa.
2. **Source control → Commit** con el mensaje "Asociar lakehouses".

## 6. Datos y primera corrida
1. `nb_generar_datos` → **Run all** (unos minutos): ~160 000 trozas del 05/01/2026 a ayer.
2. `pl_diario` → **Run**. La primera vez entrena el modelo.
3. Revisar con `docs/consultas.sql` en el SQL analytics endpoint de `lh_gold`.

Resultados esperados: desvío de L1 de unos −7 puntos del 16 al 21/11; K07 entre las cargas de secado
raras; contenedores a la UE con R041 y R052 sin polígono; el vigía en "Sin observaciones".

## 7. Aviso de error y horario (con la capacidad encendida)
1. En `pl_diario`, actividad *Aviso de falla*: elegir tu conexión de **Office 365 Outlook** y poner el destinatario
   (en este repo figuran una conexión en ceros y `usuario@dominio.com`).
2. **Schedule**: lunes a sábado 06:30, (UTC-03:00) Montevideo.
3. Commit. Sin schedule, el pipeline solo corre cuando lo ejecutás.

## 8. Apagar
Pausar `capmaderanorte` en Azure. El presupuesto `presupuesto-mensual` avisa al 50/80/100 % de USD 30.

## 9. Informe Power BI
1. Abrir `fabric/06_reporte/informe_madera.pbip` en Power BI Desktop.
2. *Transform data → Edit parameters* → `Servidor`: el SQL connection string de `lh_gold`.
3. **Refresh**.

## 10. CI/CD a PROD
1. CI: *Pipelines → New pipeline → Existing YAML* → `/azure-pipelines.yml`. Valida cada pull request
   (lint, tests y Best Practice Analyzer). No publica. Detalle en `docs/ramas_y_pr.md`.
2. *Deployment pipelines → New pipeline* `dp_maderanorte`: Development = `ws_madera_dev`,
   Production = `ws_madera_prod`. PROD se publica desde ahí.
3. En PROD, la primera vez: `nb_00_configurar` → `nb_generar_datos` → `pl_diario`.

`scripts/deploy.py` y `fabric/parameter.yml` quedan como alternativa por código con fabric-cicd.

## Opcionales
- **Data Agent**: `docs/data_agent.md`.
- **Tiempo real**: Eventhouse `eh_madera` + Eventstream `es_planta`, scripts en
  `opcional/tiempo_real/`. Consume capacidad mientras recibe eventos.
- **Revisión de PR con Claude**: `opcional/revision_claude/revision-claude.yml`. Necesita una
  clave de la API de Anthropic, o Claude en Microsoft Foundry.
