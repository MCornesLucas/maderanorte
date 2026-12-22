# Revisión de pull requests con Claude (Apéndice C, opcional)

1. Clave: crear una en platform.claude.com y guardarla en Azure DevOps como variable secreta
   `ANTHROPIC_API_KEY` del pipeline.
2. Permiso: *Project settings → Repositories → MaderaNorte → Security →* `MaderaNorte Build Service` →
   **Contribute to pull requests** = *Allow*.
3. Pipeline: **Pipelines → New pipeline → Existing YAML** → `/opcional/revision_claude/revision-claude.yml`.
4. Política de rama: *Repos → Branches → main → Branch policies → Build validation* → agregar el
   pipeline como **Optional** (comenta, no bloquea).

Usa las reglas de revisión de `CLAUDE.md`. Límite por corrida: 3 turnos y USD 0,50.
