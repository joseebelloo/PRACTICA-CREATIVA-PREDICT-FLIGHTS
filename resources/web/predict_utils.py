import sys, os, re
import pymongo
import datetime, iso8601

# Distancias: Cassandra (punto 2 rúbrica). Sesión perezosa.
_cassandra_cluster = None
_cassandra_session = None
_cassandra_prepared = None

def process_search(results):
  """Process elasticsearch hits and return flights records"""
  records = []
  total = 0
  if results['hits'] and results['hits']['hits']:
    total = results['hits']['total']
    hits = results['hits']['hits']
    for hit in hits:
      record = hit['_source']
      records.append(record)
  return records, total

def get_navigation_offsets(offset1, offset2, increment):
  """Calculate offsets for fetching lists of flights from MongoDB"""
  offsets = {}
  offsets['Next'] = {'top_offset': offset2 + increment, 'bottom_offset':
  offset1 + increment}
  offsets['Previous'] = {'top_offset': max(offset2 - increment, 0),
 'bottom_offset': max(offset1 - increment, 0)} # Don't go < 0
  return offsets

def strip_place(url):
  """Strip the existing start and end parameters from the query string"""
  try:
    p = re.match('(.+)\?start=.+&end=.+', url).group(1)
  except AttributeError as e:
    return url
  return p

def _cassandra_distance_session():
  """Conexión reutilizable a Cassandra (solo para distancias)."""
  global _cassandra_cluster, _cassandra_session, _cassandra_prepared
  if _cassandra_session is not None:
    return _cassandra_session, _cassandra_prepared
  from cassandra.cluster import Cluster

  hosts = [
    h.strip()
    for h in os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra").split(",")
    if h.strip()
  ]
  port = int(os.environ.get("CASSANDRA_PORT", "9042"))
  keyspace = os.environ.get("CASSANDRA_KEYSPACE", "flightdata")
  _cassandra_cluster = Cluster(hosts, port=port, connect_timeout=10)
  _cassandra_session = _cassandra_cluster.connect(keyspace)
  _cassandra_prepared = _cassandra_session.prepare(
    "SELECT distance FROM origin_dest_distances WHERE origin = ? AND dest = ?"
  )
  return _cassandra_session, _cassandra_prepared


def get_flight_distance(client, origin, dest):
  """Distancia entre aeropuertos leída desde Cassandra (no desde Mongo)."""
  _ = client  # Firma histórica; la rúbrica exige leer desde Cassandra.
  session, prepared = _cassandra_distance_session()
  row = session.execute(prepared, (origin, dest)).one()
  if row is None:
    raise ValueError("No hay distancia en Cassandra para %s-%s" % (origin, dest))
  return row.distance

def get_regression_date_args(iso_date):
  """Given an ISO Date, return the day of year, day of month, day of week as the API expects them."""
  dt = iso8601.parse_date(iso_date)
  day_of_year = dt.timetuple().tm_yday
  day_of_month = dt.day
  day_of_week = dt.weekday()
  return {
    "DayOfYear": day_of_year,
    "DayOfMonth": day_of_month,
    "DayOfWeek": day_of_week,
  }

def get_current_timestamp():
  iso_now = datetime.datetime.now().isoformat()
  return iso_now
