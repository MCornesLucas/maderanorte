# MaderaNorte: sawmill analytics on Microsoft Fabric

[Español](README.md) · **English**

End-to-end proof of concept: from plant files to a Power BI report with machine learning models, AI, real time
and data quality control, released through DEV, PROD and CI/CD.

> The company is fictitious and the data is generated inside the project. It does not come from any real company.
> The report, the code and the rest of the documentation are in Spanish.

### ▶ [Open the interactive report (Spanish)](https://app.powerbi.com/view?r=eyJrIjoiMmQwMjFkYmYtNWRiZi00MDVhLTk3NWYtZjg4Y2JkMjE2MjlmIiwidCI6IjA1ZGU0MTBjLWYxM2EtNGJhYi05YWNhLWQ3NDc3ZDE2MDA1YiIsImMiOjR9)

[![Summary page of the report](docs/img/resumen.png)](https://app.powerbi.com/view?r=eyJrIjoiMmQwMjFkYmYtNWRiZi00MDVhLTk3NWYtZjg4Y2JkMjE2MjlmIiwidCI6IjA1ZGU0MTBjLWYxM2EtNGJhYi05YWNhLWQ3NDc3ZDE2MDA1YiIsImMiOjR9)

## The problem

An exporting sawmill has two lines (eucalyptus and pine) and 12 drying kilns. Management needs to know:

- whether a shift's low **yield** comes from the operation or from the raw material that came in;
- which **drying kilns** are behaving oddly;
- what is happening **right now** in the kilns and lines, with an alert if something fails;
- which **orders** will ship late;
- which **containers to the European Union** lack the geolocation that the EUDR requires;
- whether today's **data can be trusted**.

## Architecture

```mermaid
flowchart LR
  A[Plant files<br/>8 sources] --> B[(lh_bronze)]
  B --> C[(lh_silver<br/>cleansing, MERGE, SCD2)]
  C --> D[(lh_gold<br/>star schema)]
  D --> E[LightGBM and<br/>Isolation Forest]
  D --> F[AI Functions<br/>alerts and claims]
  E --> D
  F --> D
  D --> G[Semantic model<br/>Import]
  G --> H[Power BI report]
  D --> I[Data Agent]
  S[Simulated<br/>sensors] --> T[Eventstream] --> K[(Eventhouse<br/>KQL)]
  K -- DirectQuery --> G
  K -- shortcut --> B
  K --> N[Activator<br/>Teams alerts]
  J[(lh_control<br/>runs, quality, watchdog)] --> G
  J --> I
```

`pl_diario` runs `nb_orquestador`, which executes the whole process in a single Spark session. If anything fails, it sends an email.

| Layer | Content |
|---|---|
| `lh_bronze` | Data as it arrives |
| `lh_silver` | Clean, deduplicated data, with master data history |
| `lh_gold` | Dimensions, facts, and model and AI results |
| `lh_control` | Runs, quality errors, watchdog checks and AI usage |

## Automations

| What is automated | Tool | How it connects to the dashboard |
|---|---|---|
| Full daily process: load, models, AI and report refresh | `pl_diario` pipeline + `nb_orquestador` | A single run; it refreshes the Power BI model at the end |
| Email notice if the process fails | Outlook activity in `pl_diario` | Runs and errors are shown on *Data quality* (*Calidad de datos*) |
| Alert if a kiln cools down or a line stops | Activator (`ac_planta`) + Teams | Uses the same sensors as the *Live* page (*En vivo*) |
| Writing alerts and classifying claims | Fabric AI Functions | *AI* page (*IA*). Replies to customers are drafts |
| Data checks, with a diagnosis if one fails | `nb_ctl_vigia` + AI | *Data quality* page |
| Validation of every change | Azure DevOps: tests and Best Practice Analyzer | Checks the semantic model before the change is accepted |

## The report

PBIP project with 32 tables, 34 relationships and 126 DAX measures. It has 10 main pages, 3 drill-through pages
and a tooltip page, plus a data dictionary inside the model.

**Production and yield.** Compares actual yield with what the model expected for those logs. In November line L1
drops and the model does not: the problem is the operation, not the raw material.

![Production and yield](docs/img/produccion.png)

**EUDR and FSC.** Shows which containers cannot be declared and which forest stands cause it.

![EUDR and FSC](docs/img/eudr.png)

**Live.** Reads the kiln and line sensors through DirectQuery (Eventstream → Eventhouse) and refreshes itself.
It also compares the stoppages measured by the sensor with those written down in the shift report. This page is in
the project but not in the published interactive report: it only has data while the Fabric capacity is on.

![Live](docs/img/en_vivo.png)

**Alerts.** Activator sends a Teams message when a kiln falls more than 5 °C below its program or a line has been
stopped for 3 minutes. It alerts once per failure, not on every reading.

**Data quality.** Daily checks that separate source failures from process failures.

![Data quality](docs/img/calidad.png)

## AI at two levels

**In the solution**
- **LightGBM** estimates the expected yield of each log. **Isolation Forest** flags anomalous drying loads.
- **Fabric AI Functions** write alerts, classify claims and propose a draft reply in the customer's language for a
  person to review: nothing is sent. They use `gpt-5-mini` with `medium` reasoning, configurable per environment.
  Rules decide what counts as an alert; AI does not calculate volumes or amounts.
- **Watchdog**: when a check fails, AI writes a diagnosis with the evidence.
- **Data Agent** to ask natural-language questions about `lh_gold` and `lh_control`.

![AI alerts and claims](docs/img/ia.png)

**In development**
- Notebooks, semantic model, report and documentation built with **Claude**, using the Power BI MCP server and VS Code.
- `CLAUDE.md` sets the architecture, conventions and review rules that the AI has to follow.

## CI/CD

- One branch per change and a pull request to `main`.
- CI runs lint, tests and **Best Practice Analyzer** on the semantic model. If anything fails, the change cannot be merged.
- PROD is released through a Fabric deployment pipeline (DEV → PROD).

Development took place in Azure DevOps. This repo is the public copy, without workspace IDs, servers or credentials.

## Repo structure

| Folder | Content |
|---|---|
| `fabric/` | Lakehouses, 23 notebooks, pipeline, Eventhouse, Eventstream, Activator, report, semantic model and Data Agent |
| `src/`, `tests/` | Business rules in plain Python and their tests |
| `docs/` | [Installation](docs/instalacion.md), [real time](docs/tiempo_real.md), [branches and pull requests](docs/ramas_y_pr.md), [Data Agent](docs/data_agent.md), control and masking SQL (in Spanish) |
| `opcional/` | Sample KQL queries and alerts, and pull request review with Claude |

## Technologies

Microsoft Fabric (Data Engineering, Real-Time Intelligence, Activator) · Power BI (DAX, TMDL, PBIP) · PySpark · Delta Lake · SQL · KQL · Python · MLflow · Azure DevOps · Git

## Author

**Marcelo Cornes Lucas** · BI and data · Rivera, Uruguay · [LinkedIn](https://www.linkedin.com/in/lic-marcelo-cornes-lucas)
