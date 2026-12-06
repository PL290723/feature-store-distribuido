INSERT INTO entities (name, join_key, value_type)
VALUES ('user', 'user_id', 'STRING')
    ON CONFLICT (name) DO NOTHING;

INSERT INTO feature_views (name, version, entity_name, ttl_seconds, schema_json)
VALUES (
           'user_tx_metrics',
           1,
           'user',
           900,
           '{
              "source_topic": "raw-events",
              "window": "15m",
              "features": [
                {"name": "tx_count_15m",   "dtype": "DOUBLE", "description": "Transacciones en los últimos 15 minutos"},
                {"name": "sum_amount_15m", "dtype": "DOUBLE", "description": "Monto total en los últimos 15 minutos"},
                {"name": "avg_amount_15m", "dtype": "DOUBLE", "description": "Monto promedio en los últimos 15 minutos"}
              ]
            }'::jsonb
       )
    ON CONFLICT (name, version) DO NOTHING;