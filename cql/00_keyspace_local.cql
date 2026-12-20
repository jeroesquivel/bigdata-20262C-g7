-- Keyspace para el Cassandra local en Docker (plan B de la demo, D32; infra/docker-compose.yml).
-- En AstraDB no se usa: el keyspace `cpa` se crea desde el portal, porque AstraDB no acepta CREATE KEYSPACE por CQL.
-- Un solo nodo, así que replication_factor 1. src/cpa/serving.py lo ejecuta antes del esquema.
CREATE KEYSPACE IF NOT EXISTS cpa
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
