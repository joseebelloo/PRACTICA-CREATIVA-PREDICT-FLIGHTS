#!/usr/bin/env python3
"""Carga origin_dest_distances.jsonl en Cassandra (punto 2 rúbrica)."""
import json
import os
import time

from cassandra.cluster import Cluster

HOSTS = [h.strip() for h in os.environ.get("CASSANDRA_HOSTS", "cassandra").split(",") if h.strip()]
KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "flightdata")
TABLE = "origin_dest_distances"
JSONL = os.environ.get("DISTANCES_JSONL", "/import/origin_dest_distances.jsonl")


def wait_cluster():
    for i in range(90):
        try:
            c = Cluster(
                HOSTS,
                connect_timeout=15,
                control_connection_timeout=60,
            )
            s = c.connect()
            s.execute("SELECT release_version FROM system.local")
            c.shutdown()
            return
        except Exception as e:
            print(f"Esperando Cassandra ({i + 1}/90): {e}")
            time.sleep(2)
    raise SystemExit("No se pudo conectar a Cassandra")


def main():
    wait_cluster()
    cluster = Cluster(
        HOSTS,
        connect_timeout=30,
        control_connection_timeout=120,
    )
    session = cluster.connect()

    session.execute(
        f"""
        CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};
        """
    )
    # Esquema completo siempre (idempotente). Si solo actualizas el init y el contenedor
    # ya había salido con éxito antes, `docker compose run --rm cassandra-init` recrea
    # tablas que falten sin volver a importar distancias.
    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.{TABLE} (
            origin text,
            dest text,
            distance double,
            PRIMARY KEY ((origin), dest)
        );
        """
    )
    # Respuestas ML (punto 3 rúbrica): Spark escribe aquí; JSON en payload (text).
    session.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.ml_prediction_by_uuid (
            uuid text PRIMARY KEY,
            payload text
        );
        """
    )
    print(f"Esquema listo: {KEYSPACE}.{TABLE}, {KEYSPACE}.ml_prediction_by_uuid")
    session.set_keyspace(KEYSPACE)
    time.sleep(2)

    existing = list(session.execute(f"SELECT origin FROM {TABLE} LIMIT 1"))
    if existing:
        print(f"{KEYSPACE}.{TABLE} ya tiene datos; omitiendo carga.")
        cluster.shutdown()
        return

    print(f"Cargando {JSONL} en {KEYSPACE}.{TABLE} ...")
    insert = session.prepare(
        f"INSERT INTO {TABLE} (origin, dest, distance) VALUES (?, ?, ?)"
    )
    batch = []
    n = 0
    with open(JSONL, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            o = json.loads(line)
            batch.append(
                (o["Origin"], o["Dest"], float(o["Distance"]))
            )
            if len(batch) >= 100:
                for row in batch:
                    session.execute(insert, row)
                n += len(batch)
                batch = []
        for row in batch:
            session.execute(insert, row)
        n += len(batch)
    print(f"Insertadas {n} filas.")
    cluster.shutdown()


if __name__ == "__main__":
    main()
