# Ramas y pull requests en MaderaNorte

## Configuración (una vez, en Azure DevOps)
1. **Pipelines → New pipeline → Azure Repos Git → MaderaNorte → Existing YAML** → `/azure-pipelines.yml`.
   Si ya existe, editarlo para que use el YAML nuevo. El variable group `maderanorte-cicd` y el environment
   `maderanorte-prod` ya no hacen falta.
2. **Repos → Branches → main → ⋯ → Branch policies**:
   - *Require a minimum number of reviewers*: 1, con **Allow requestors to approve their own changes** (trabajás solo).
   - *Check for linked work items*: Off.
   - *Build validation* → **+** → el pipeline de `azure-pipelines.yml`, **Required**.
3. Desde ahí, `main` no acepta push directo: todo entra por pull request.

## Flujo de cada cambio
1. `git switch main` y `git pull`: partir de `main` actualizado.
2. `git switch -c feature/<tema>`: crear la rama.
3. Trabajar y hacer commits en la rama (uno por cambio).
4. `git push -u origin feature/<tema>`: subir la rama.
5. Azure DevOps → **Repos → Pull requests → New pull request**: `feature/<tema>` → `main`.
6. Corre el CI (lint, tests, BPA). Revisar, aprobar y **Complete** (Squash merge, borrar la rama).
7. `ws_madera_dev` → **Source control → Update all**: DEV toma lo nuevo de `main`.
8. Probar en DEV y publicar a PROD con `dp_maderanorte`.
9. Local: `git switch main`, `git pull` y `git branch -d feature/<tema>`.
