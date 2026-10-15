SELECT 1 FROM information_schema.columns
WHERE table_schema = 'nowcast_registry'
  AND table_name   = 'model_artifacts'
  AND column_name  = 'geo_types'
