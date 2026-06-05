FROM python:3.9-slim-bookworm

WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY resources/web /app/web
WORKDIR /app/web

ENV PYTHONUNBUFFERED=1
EXPOSE 5001

# Werkzeug (app.run) no hace bien el upgrade WebSocket → "Invalid frame header" en el navegador.
# Gunicorn + gevent es lo que recomienda flask-sock fuera del servidor de desarrollo.
# --timeout 0: no matar workers con conexiones WebSocket largas.
CMD ["sh", "-c", "exec gunicorn -w 1 -b 0.0.0.0:${PORT:-5001} -k gevent --timeout 0 predict_flask:app"]
