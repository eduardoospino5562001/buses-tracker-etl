# Buses Tracker ETL

Pipeline en tiempo real que simula 5 buses moviéndose por Villavicencio y guarda sus posiciones GPS.

## Stack

- **Kafka** — mensajería en tiempo real
- **MySQL 8** — almacenamiento
- **Docker** — contenedores
- **Python** — producer + consumer

## Arranque

```bash
docker-compose up -d
```

## Ver datos

```bash
docker exec buses_etl-mysql-1 mysql -uroot -proot123 -e "SELECT * FROM buses.posiciones_bus LIMIT 10;"
```

## Detener

```bash
docker-compose down
```

## Power BI

1. Abre Power BI Desktop → **Obtener datos** → **MySQL database**
2. Conecta con:

| Dato | Valor |
|---|---|
| Servidor | `127.0.0.1:3307` |
| Base de datos | `buses` |
| Usuario | `root` |
| Contraseña | `root123` |

3. Usa las vistas predefinidas desde `db/views.sql`:
   - `posiciones_bus` — datos crudos
   - `v_ultima_posicion` — última posición de cada bus
   - `v_resumen_ruta` — velocidad promedio por ruta
   - `v_actividad_minuto` — mensajes por minuto
