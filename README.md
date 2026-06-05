# Instrucciones de despliegue

Requisitos: Docker, Docker Compose, WSL2/Linux o macOS.

---

## 1. Clonar el repositorio

```shell
git clone https://github.com/joseebelloo/PRACTICA-CREATIVA-PREDICT-FLIGHTS.git
cd PRACTICA-CREATIVA-PREDICT-FLIGHTS
```

Descarga el código de la práctica y entra en la carpeta del proyecto. Todos los comandos siguientes se ejecutan desde esa carpeta (donde está `docker-compose.yml`).

---

## 2. Descargar datos

```shell
bash resources/download_data.sh
```

Descarga `origin_dest_distances.jsonl` y `simple_flight_delay_features.jsonl.bz2` en la carpeta `data/`.

---

## 3. Modelos

```shell
ls models/arrival_bucketizer_2.0.bin/metadata/part-00000
```

Comprueba si existen los modelos MLlib. Si el fichero no existe:

- Copia la carpeta `models/` de un entrenamiento previo, **o**
- Tras un `docker compose down` sin `-v`, MinIO conserva los modelos y Airflow los sincroniza al hacer `up`, **o**
- Entrena con el paso 6.

---

## 4. Levantar el stack

```shell
docker compose pull
docker compose up --build -d
```

Descarga imágenes y construye/arranca todos los servicios (MinIO, Iceberg, Cassandra, Kafka, Spark, Airflow, MLflow, streaming, Flask).

Primera vez o tras cambiar `Dockerfile` / `docker-compose.yml`. En arranques posteriores:

```shell
docker compose up -d
```

Solo reinicia contenedores ya construidos.

---

## 5. Comprobar el arranque

```shell
docker compose ps -a
```

Lista todos los contenedores y su estado. Los init deben estar **Exited (0)**; el resto **Up**.

```shell
docker compose logs lakehouse-ingest --tail 20
```

Muestra el log de la ingesta Iceberg. Debe aparecer *Ingesta Iceberg completada*.

```shell
docker compose exec cassandra cqlsh -e "SELECT distance FROM flightdata.origin_dest_distances WHERE origin='ATL' AND dest='SFO';"
```

Consulta en Cassandra que las distancias se cargaron (p. ej. ATL→SFO = 2139).

```shell
curl -s -o /dev/null -w "web=%{http_code}\n" http://localhost:5001/
```

Comprueba que Flask responde (código 200 o 302).

---

## 6. Entrenar (solo si no hay `models/`)

```shell
docker compose exec airflow airflow dags trigger flight_delay_train_mlflow
```

Lanza el DAG de entrenamiento en Airflow manualmente.

```shell
docker compose logs airflow -f
```

Sigue los logs en tiempo real. Salir con `Ctrl+C`.

```shell
docker compose logs airflow --tail 80 | grep -iE "Accuracy|MLflow|SUCCESS"
```

Filtra el log buscando la métrica de accuracy y el resultado del DAG.

```shell
ls -la models/
```

Comprueba que los artefactos MLlib se guardaron en `./models/`.

Alternativa por UI: http://localhost:8090 (`admin` / `admin`) → DAG `flight_delay_train_mlflow` → **Trigger DAG**.

---

## 7. Predicción

Abrir en el navegador:

```
http://localhost:5001/flights/delays/predict_kafka
```

Rellenar el formulario (ej.: `DepDelay=5`, fecha `2016-12-25`, carrier `AA`, ATL→SFO, vuelo `1519`) y enviar. La respuesta llega por WebSocket.

```shell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic flight-delay-ml-response \
  --from-beginning
```

Lee los mensajes JSON del topic de respuesta Kafka.

```shell
docker compose exec cassandra cqlsh -e "SELECT uuid, payload FROM flightdata.ml_prediction_by_uuid LIMIT 3;"
```

Comprueba que Spark guardó predicciones en Cassandra.

---

## 8. Parar

```shell
docker compose down
```

Para contenedores conservando datos en volúmenes.

```shell
docker compose down -v
```

Para contenedores y borra volúmenes (empezar de cero).

---
