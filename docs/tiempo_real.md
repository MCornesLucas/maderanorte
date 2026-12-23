# Tiempo real: instalación y uso

1. `eh_madera`, `es_planta`, `nb_simulador_planta` y `ac_planta` se crean solos al sincronizar con Git.
2. `eh_madera` → copiar **Query URI** → parámetro `ClusterKQL` del modelo semántico (distinto en DEV y PROD).
3. Modelo semántico → **Settings → Data source credentials**: iniciar sesión en la conexión de `eh_madera`.
4. **Admin portal → Capacity settings → `capmaderanorte` → Power BI workloads**: *Minimum refresh interval* en
   10 segundos, que es lo que pide la página. Por defecto son 5 minutos.
5. `lh_bronze` → **Tables**: tiene que estar el acceso directo `estado_linea`. Si falta, correr una vez el simulador y
   crearlo: **New shortcut → Microsoft OneLake → `eh_madera` → `estado_linea`**. Un notebook no tiene permiso para eso.
6. Correr `nb_simulador_planta` y abrir la página **En vivo**. A los 5 minutos falla K07 y se detiene L1; a los 15
   se recuperan. Con `reproducir_dia = "ultimo"` manda además un día completo para comparar con el parte.
7. Al terminar, parar el notebook y pausar la capacidad.

## Avisos por Teams: `ac_planta` (Activator)

| Regla | Mira | Avisa cuando |
|---|---|---|
| `Camara fuera de programa` | `temp_bs` de cada cámara | baja de 57 °C (el programa es 62) |
| `Linea detenida` | minutos seguidos sin marcha de cada línea | llega a 3 |

1. Abrir `ac_planta`. En cada regla, cambiar el destinatario: en este repo figura `usuario@dominio.com`.
2. **Start** en las dos reglas (vienen detenidas) y correr `nb_simulador_planta`. Tiene que llegar un aviso por falla.
3. Al terminar, **Stop** en las dos. La consulta sigue corriendo cada minuto mientras la capacidad esté encendida.
