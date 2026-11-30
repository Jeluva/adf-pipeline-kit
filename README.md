# adf-pipeline-kit

Proyecto de práctica: una CLI en Python (solo librería estándar) para trabajar con pipelines de **Azure Data Factory** en formato JSON, sin necesitar una suscripción de Azure.

## Qué hace
- `generate`: arma un pipeline de actividades *Copy* (Azure SQL → Parquet/CSV) a partir de una spec chica en JSON, con reintentos y timeout.
- `lint`: revisa un pipeline: actividades duplicadas, dependencias a actividades inexistentes, ciclos, falta de reintentos, timeouts por defecto de 7 días. Devuelve código 1 si hay errores.
- `plan`: muestra las capas de ejecución (las de una misma capa corren en paralelo).
- `summary`: resumen en JSON (tipos de actividad, datasets, cantidad de capas).

## Cómo correrlo
```bash
python3 -m adfkit generate examples/spec.json -o pipeline.json
python3 -m adfkit lint pipeline.json
python3 -m adfkit plan pipeline.json
python3 -m adfkit summary pipeline.json
python3 -m adfkit lint examples/malo.json   # ejemplo con errores
python3 -m unittest discover tests
```

## Limitaciones (honesto)
- No está desplegado ni probado contra un Azure Data Factory real: crear la factory requiere una cuenta de Azure con tarjeta, así que no la usé. Solo se genera y analiza el JSON del pipeline.
- Cubre un subconjunto del formato (actividades Copy, `dependsOn`, `policy`); no valida contra el esquema oficial completo.
