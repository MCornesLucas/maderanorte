# Tiempo real (cap. 14, opcional)

1. En `ws_madera_dev`: **New item → Eventhouse** `eh_madera`.
2. En su base KQL: correr `01_crear_tablas.kql`, un comando por vez.
3. **New item → Eventstream** `es_planta`: origen **Custom endpoint**, destino `eh_madera` → tabla
   `eventos_raw` (formato JSON).
4. En tu PC: `pip install azure-eventhub`, copiar la connection string del custom endpoint y:
   ```bash
   set ES_CONN=<connection string>
   python simulador_planta.py --camara-falla K07 --parar-linea L1 --desde-min 20
   ```
5. Consultas: `02_consultas.kql`. Alertas: `03_alertas.kql` (a los 20 minutos aparecen K07 y L1).

Consume capacidad mientras recibe eventos: cortar el simulador y pausar la capacidad al terminar.
