FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir "cassandra-driver>=3.28,<4"
COPY docker/cassandra-init/load_distances.py /load_distances.py
ENTRYPOINT ["python", "/load_distances.py"]
