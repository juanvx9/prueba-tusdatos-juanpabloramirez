# ETL local de listas de sanciones

Este proyecto construye un pipeline local para descargar, normalizar y consolidar fuentes de sanciones en DuckDB. Tambien incluye una estrategia base de matching masivo contra terceros.

## Ejecucion

```powershell
python -m pip install -r requirements.txt
python run_pipeline.py --env local
```

La salida principal queda en:

- Base DuckDB: `data/processed/sanciones.duckdb`
- Reportes: `data/reports/ingesta_<run_id>.json` y `.md`
- Descargas crudas: `data/raw/<fuente>/`

## Prueba rapida

```powershell
python run_pipeline.py --env local --limit-per-source 10 --fcpa-max-pages 1
```

Cuando se usa `--limit-per-source`, la salida va a `data/processed/sanciones_sample.duckdb` para no reemplazar la base completa.

## Matching opcional

El pipeline acepta un CSV de terceros durante la corrida ETL:

```powershell
python run_pipeline.py --env local --third-party-csv data\terceros.csv --match-threshold 0.88
```

Tambien se puede ejecutar solo el motor de matching contra la base DuckDB existente:

```powershell
python run_pipeline.py --matching-only --ground-truth-csv synthetic_data\matches_documentados.csv
```

Columnas esperadas en `data/terceros.csv`:

- `id_tercero`
- `tipo_sujeto`
- `nombres`
- `apellidos`
- `fecha_nacimiento`
- `nacionalidad`
- `numero_documento`
- `tipo_documento`
- `pais_residencia`

Reportes generados:

- `data/reports/alertas_matching.csv`
- `data/reports/metricas_matching.json`
- `data/reports/evaluacion_matching.json`
- `data/reports/reporte_matching.md`

Configuracion principal:

- `--match-threshold`: umbral fuzzy minimo. Default `0.88`.
- `--review-threshold`: inicio de zona gris. Default `0.88`.
- `--auto-match-threshold`: desde este score no se exige revision por score. Default `0.94`.
- `--max-candidates`: candidatos fuzzy maximos por tercero. Default `60`.
- `--max-fuzzy-alerts-per-tercero`: maximo de alertas fuzzy conservadas por tercero. Default `4`.
- `--max-document-frequency`: frecuencia maxima de un documento en listas para usarlo como match exacto. Default `20`.
- `--paco-fuzzy-threshold`: umbral fuzzy minimo para `PACO_DISC`. Default `0.88`.
- `--short-name-fuzzy-threshold`: umbral fuzzy minimo para nombres de dos tokens o menos. Default `0.92`.
- `--partial-country-boost-score`: score para nombre parcial con pais/nacionalidad compatible. Default `0.93`.
- `--disable-partial-country-boost`: desactiva la regla de nombre parcial con pais compatible.

El motor usa documento exacto, nombre exacto, alias exacto y fuzzy por nombre. El score fuzzy combina Token Sort Ratio de RapidFuzz y Jaro-Winkler. La configuracion por defecto filtra documentos ambiguos, descarta documentos demasiado repetidos, mantiene un umbral alto para nombres cortos y recupera nombres parciales cuando tambien hay compatibilidad de pais/nacionalidad. Para priorizar recall se pueden subir `--max-candidates` y `--max-fuzzy-alerts-per-tercero`, aceptando mas falsos positivos.

## Calidad, monitoreo y actualizacion

La Parte 3 se ejecuta al final de `run_pipeline.py` y reutiliza el mismo `run_id`. Genera:

- `data/reports/calidad_datos.json`
- `data/reports/reporte_calidad.md`
- `data/reports/cambios_<run_id>.json`
- `data/reports/metricas_monitoreo.json`
- `data/reports/alertas_operacionales.jsonl`
- `data/reports/eventos_notificacion.jsonl`
- `data/reports/linaje_alertas.jsonl`
- `data/state/source_manifest.json`

Reglas de calidad implementadas:

- `DQ_SOURCE_REQUIRED` (`CRITICAL`): `fuente` no puede ser nula o vacia.
- `DQ_ACTIVE_SOURCE_EMPTY` (`CRITICAL`): una fuente activa no debe producir cero registros.
- `DQ_ALIASES_VALID_LIST` (`ERROR`): `aliases` debe ser lista de strings no vacios y sin duplicados normalizados.
- `DQ_SANCTION_DATE_NOT_FUTURE` (`ERROR`): `fecha_sancion` no puede ser futura.
- `DQ_CONTENT_HASH_CONSISTENCY` (`ERROR`): `fuente + source_record_id` no puede tener hashes conflictivos.
- `DQ_SOURCE_RECORD_ID_REQUIRED` (`ERROR`): se conserva el identificador original de fuente.
- `DQ_MATCH_REFERENTIAL_INTEGRITY` (`CRITICAL`): las alertas deben referenciar tercero, lista, fuente, tipo de match y score validos.

Politica de severidad: una falla `CRITICAL` marca calidad como `FAILED`; fallas `ERROR` o `WARNING` generan `SUCCESS_WITH_WARNINGS`. Si calidad queda `FAILED`, el pipeline termina con codigo `2` y no marca el estado como ultima ejecucion exitosa.

Frecuencia por fuente:

- OFAC, EU y WORLD_BANK: diaria.
- UN, FCPA, PACO_DISC y PACO_PENAL: semanal.

La deteccion de version guarda por fuente hash de archivo crudo, tamano, modificacion local, hash canonico, conteo de registros y estado. La deteccion de cambios clasifica `NEW`, `UPDATED`, `UNCHANGED` y `REMOVED`; el plan incremental marca `NEW + UPDATED` como elegibles para matching y `REMOVED` como alertas a inactivar.

Alertas operacionales locales (`CONSOLE,FILE`):

- `OPS_SOURCE_STALE`
- `OPS_SOURCE_ZERO_RECORDS`
- `OPS_SOURCE_VOLUME_DROP`
- `OPS_MATCH_RATE_SPIKE`
- `OPS_PIPELINE_SLOW`
- `OPS_DATA_QUALITY_FAILURE_RATE`
- `OPS_REVIEW_QUEUE_HIGH`
- `OPS_AVERAGE_SCORE_ANOMALY`

Las notificaciones locales detectan transiciones `CLEAN -> MATCHED` y escriben eventos en JSONL. El linaje permite rastrear cada alerta hasta `id_registro_original`, hash canonico, archivo fuente, version de normalizacion y version del motor de matching.

Para simular una segunda carga, ejecuta dos veces el pipeline con la misma configuracion; la segunda corrida reutiliza `data/state/source_manifest.json` para comparar volumen, staleness, cambios y nuevos matches.

## Generar base sintetica

```powershell
python synthetic_data/generate_syn.py
```

Salidas:

- `synthetic_data/synthetic.csv`: 10.000 terceros.
- `data/terceros.csv`: copia usada por defecto por el motor de matching.
- `synthetic_data/matches_documentados.csv`: trazabilidad de los 800 matches deliberados.
- `synthetic_data/variation_base_200.csv`: los 200 registros sancionados usados para variaciones tipograficas.
- `synthetic_data/generation_summary.json`: parametros y conteos de generacion.

La distribucion generada es deterministica con seed fija:

- 9.200 registros limpios.
- 200 matches exactos de nombre.
- 200 matches con variacion tipografica.
- 200 matches con nombre parcial.
- 100 matches por alias.
- 100 matches por documento.

## Verificar la base DuckDB

```powershell
@'
import duckdb

conn = duckdb.connect("data/processed/sanciones.duckdb", read_only=True)

print(conn.execute("""
SELECT fuente, COUNT(*)
FROM sanctions_current
GROUP BY fuente
ORDER BY fuente
""").fetchall())
'@ | python -
```

## Notebook

El notebook guia la exploracion y las decisiones:

`notebooks/01_etl_sanciones_y_matching.ipynb`

## Decisiones

Las decisiones de mapeo, limpieza, limitaciones y matching estan documentadas en:

`DECISIONES.md`

## Tests

```powershell
python -m unittest discover -s tests -v
```

Las pruebas cubren normalizacion, exactos, alias, fuzzy, consolidacion, evaluacion, calidad, cambios, monitoreo, notificaciones y linaje.
