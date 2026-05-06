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
