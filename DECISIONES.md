# Decisiones del pipeline ETL de sanciones

Este documento explica las decisiones de modelado, normalizacion, carga y matching. El lenguaje se mantiene impersonal para que pueda usarse como soporte tecnico del ejercicio.

## 1. Esquema canonico

El pipeline consolida todas las fuentes en `sanctions_current` con estos campos:

| Campo | Decision |
| --- | --- |
| `id_registro` | Se genera de forma deterministica con `fuente + source_record_id` y SHA1 corto. La llave se mantiene estable entre cargas. |
| `fuente` | Usa uno de: `OFAC`, `UN`, `EU`, `FCPA`, `PACO_DISC`, `PACO_PENAL`, `WORLD_BANK`. |
| `tipo_sujeto` | Se normaliza a `PERSONA_NATURAL` o `PERSONA_JURIDICA` cuando la fuente lo permite. |
| `nombres` / `apellidos` | Se guardan en mayusculas, sin tildes y con caracteres especiales reducidos a espacios. |
| `aliases` | Se almacena como JSON array porque un sujeto puede tener multiples nombres alternos. |
| `fecha_nacimiento` | Se normaliza a ISO 8601. Cuando la fuente solo trae anio, se conserva `YYYY` para no inventar dia/mes. |
| `nacionalidad` | Se almacena como JSON array. Se prefiere ISO 3166 alpha-2 cuando la fuente lo trae o cuando el mapeo local lo reconoce. |
| `numero_documento` | Se normaliza quitando espacios, guiones y simbolos. |
| `tipo_sancion` | Se compone con los campos de programa, regulacion, causa, delito o razon disponibles en cada fuente. |
| `fecha_sancion` | Usa la fecha de listado, entrada en vigencia, acto, archivo o inicio de debarment segun disponibilidad. |
| `fecha_vencimiento` | Se calcula o lee cuando la fuente expone una vigencia. Si no existe, queda nula. |
| `activo` | Es `true` si no hay vencimiento o si el vencimiento es posterior a la fecha de corrida. |
| `fecha_ingesta` | Timestamp UTC de procesamiento. |
| `hash_contenido` | SHA256 del registro normalizado excluyendo `fecha_ingesta`, `hash_contenido` y `raw_payload`. |

## 2. Identidad y deteccion de cambios

El pipeline no usa el hash como llave primaria. La llave primaria se basa en el identificador fuente porque un cambio de nombre o sancion no debe crear un sujeto nuevo.

La deteccion de cambios compara la tabla `sanctions_current` anterior contra la carga nueva:

- `NEW`: el `id_registro` aparece en la carga nueva y no existia antes.
- `MODIFIED`: el `id_registro` existe, pero cambia el `hash_contenido`.
- `DELETED`: el `id_registro` existia antes y ya no aparece en la fuente nueva.

Los cambios se guardan en `sanctions_history` y la foto vigente reemplaza `sanctions_current`.

## 3. Decisiones por fuente

| Fuente | Decision de mapeo | Limitacion relevante |
| --- | --- | --- |
| OFAC | Se descarga la pagina original para auditoria y se usa el XML oficial de Treasury `ofac/downloads/sdn.xml` para datos. `uid` es `source_record_id`. | La pagina indicada es una SPA y sus endpoints internos devolvieron 403 desde este entorno. El XML basico no trae fecha original de inclusion por sujeto. |
| UN | `DATAID` es `source_record_id`. Individuos y entidades se separan por nodo XML. | En nombres internacionales no siempre existe separacion confiable entre nombres y apellidos; el pipeline conserva el nombre completo en `nombres` cuando separar agregaria ruido. |
| EU | `logicalId` es `source_record_id`. `subjectType` define persona natural o juridica. | El endpoint primario devolvio 403; se usa el fallback con token publico observado para el mismo recurso XML. |
| FCPA | Se usa `efts.sec.gov/LATEST/search-index` con query `"Foreign Corrupt Practices Act"`. `display_names` alimenta razon social. | La fuente SEC/EDGAR es un buscador documental, no una lista curada de sancionados. En produccion debe reemplazarse o complementarse con enforcement actions curadas DOJ/SEC. |
| PACO_DISC | El ZIP contiene un TXT/CSV sin encabezados. Se define un encabezado local de 28 columnas a partir de la estructura observada. | Existen multiples filas por persona y sancion/instancia; se preservan como registros separados para no colapsar decisiones disciplinarias distintas. |
| PACO_PENAL | El CSV trae delito, municipio y anio; no trae nombre ni documento. Se carga como referencia de riesgo no nominal. | No debe generar alertas por matching nominal porque no identifica terceros. |
| WORLD_BANK | El HTML se descarga y desde ahi se descubre el API JSON que usa la grilla Kendo del sitio. `SUPP_ID` es `source_record_id`. | La pagina observada no trae filas HTML ni configuracion `pageable`; carga todos los datos en cliente. Por eso el reporte documenta el metodo real y no inventa paginas. |

## 4. Limpieza y normalizacion

El pipeline estandariza nombres con estas reglas:

- Convierte a mayusculas.
- Remueve tildes y marcas diacriticas.
- Convierte `&` en `AND`.
- Reemplaza caracteres no alfanumericos por espacios.
- Colapsa espacios multiples.

Esta decision favorece recall en screening porque evita que diferencias de acentos, puntuacion o casing bloqueen una alerta.

Los paises se normalizan a ISO 3166 alpha-2 cuando la fuente lo trae o cuando el diccionario local lo reconoce. Si una descripcion no esta en el diccionario, se conserva normalizada para no perder informacion. En produccion deberia agregarse `pycountry` o una tabla maestra ISO completa.

## 5. Matching masivo

El matching evita un producto cartesiano entre terceros y listas:

1. Ejecuta match exacto por `numero_documento` normalizado. Documentos vacios nunca coinciden.
2. Ejecuta match exacto por nombre normalizado.
3. Ejecuta match exacto contra aliases normalizados.
4. Genera candidatos fuzzy con blocking por tipo de sujeto, tokens compartidos, primer token util y par primer/ultimo token.
5. Evalua fuzzy solo contra los candidatos seleccionados.
6. Deduplica por `id_tercero + id_registro + fuente`.

La prioridad de deduplicacion es:

1. `EXACTO_DOCUMENTO`
2. `EXACTO_NOMBRE`
3. `ALIAS`
4. `FUZZY_NOMBRE`

El score fuzzy se calcula con RapidFuzz:

`score = 0.55 * token_sort_ratio + 0.45 * jaro_winkler`

Jaro-Winkler se usa porque captura sustituciones, omisiones y transposiciones cortas. Token Sort Ratio se usa porque reduce el impacto del orden de nombres y apellidos. Los scores se normalizan a `0.0 - 1.0`.

Umbrales iniciales:

- `score < 0.88`: no genera alerta fuzzy.
- `0.88 <= score < 0.94`: genera alerta y `requiere_revision = true`.
- `score >= 0.94`: genera alerta sin revision por score.
- Para `PACO_DISC`, el umbral fuzzy minimo por defecto queda en `0.88`, pero los nombres cortos siguen protegidos por `short_name_fuzzy_threshold = 0.92`. Esta combinacion recupera variaciones tipograficas en nombres largos de PACO sin abrir todos los nombres parciales comunes.
- Para nombres de dos tokens o menos, el umbral fuzzy minimo por defecto sube a `0.92` porque nombres como `JUAN PENA` o `OSCAR MARIN` generan demasiadas coincidencias parciales contra listas grandes.

Para nombres parciales, se aplica un refuerzo controlado (`0.91`) cuando los tokens de un nombre son subconjunto del otro y existen al menos dos tokens. Esto mejora el recall de casos con primer nombre + primer apellido, pero aumenta falsos positivos en nombres comunes.

Adicionalmente, se aplica un refuerzo auditable (`partial_country_boost_score = 0.93`) cuando el tercero es persona natural, el nombre del tercero tiene exactamente dos tokens, el primer token coincide con el primer token de la lista, el segundo token aparece dentro del nombre de la lista y existe compatibilidad entre nacionalidad/pais de residencia del tercero y nacionalidad del registro sancionado. Esta regla recupera nombres parciales sin aceptar todos los subconjuntos de tokens.

El matching por documento descarta valores vacios, valores sin digitos, codigos no identificatorios observados en OFAC (`MALE`, `FEMALE`, `SUBJECTTOSECONDARYSANCTIONS`) y textos regulatorios como referencias a `SECTION` o `EXECUTIVE ORDER`. Tambien excluye del indice de documentos los valores que aparecen en mas de `20` registros de listas, porque no identifican un sujeto de forma confiable.

El blocking excluye tokens demasiado frecuentes (`max_block_token_frequency = 750`) para reducir ruido en nombres comunes. Tambien limita a `max_candidates = 60` candidatos fuzzy por tercero y conserva hasta `4` alertas fuzzy por tercero antes de consolidar. La calibracion comparo caps de 3, 4, 5 y 6 alertas fuzzy, y `max_candidates` de 60, 80, 100 y 120. Se eligio `4/60` porque sube precision y F1 frente al perfil de alto recall sin perder demasiado recall.

Limitaciones observadas:

- PACO disciplinario contiene muchas filas por la misma persona/documento y muchos nombres comunes; esto genera multiples alertas validas operacionalmente pero penaliza la precision estricta contra un ground truth de una sola pareja.
- La evaluacion estricta se calcula por `id_tercero + id_registro`, como exige el enunciado. Por eso alertas adicionales contra registros duplicados de la lista cuentan como falsos positivos aunque compartan documento o nombre.
- La configuracion hiperpermisiva favorecia recall: detectaba 733 de 800 plantados (`recall = 0.91625`) pero generaba 12.088 alertas y precision estricta de `0.060639`.
- La configuracion estricta reducia ruido: generaba 1.424 alertas, detectaba 570 de 800 plantados (`recall = 0.7125`) y subia la precision estricta a `0.400281`, pero perdia demasiados nombres parciales.
- La configuracion balanceada inicial genero 3.229 alertas, detecto 720 de 800 plantados (`recall = 0.90`) y obtuvo precision estricta de `0.222979`.
- La configuracion de alto recall uso `PACO_DISC = 0.88`, `max_candidates = 120` y `max_fuzzy_alerts_per_tercero = 5`; genero 3.303 alertas, detecto 729 de 800 plantados (`recall = 0.91125`) y obtuvo precision estricta de `0.220708`.
- La configuracion actual orientada a precision moderada mantiene `PACO_DISC = 0.88`, pero usa `max_candidates = 60` y `max_fuzzy_alerts_per_tercero = 4`; genero 3.056 alertas, detecto 714 de 800 plantados (`recall = 0.8925`) y obtuvo precision estricta de `0.233639`. Frente al perfil de alto recall, reduce 232 falsos positivos y sacrifica 15 verdaderos positivos.
- Con mas tiempo se calibrarian umbrales por fuente/tipo de sujeto, se agregarian claves foneticas multilingues, se separaria calibracion/evaluacion, se modelarian duplicados intralista, se construiria una cola de revision humana y se agregaria una metrica adicional por identidad canonica para no castigar duplicados intralista como falsos positivos estrictos.

## 6. Base analitica local

DuckDB se usa porque el ejercicio exige ejecucion local, lectura analitica eficiente y trazabilidad simple sin levantar un servidor. La base queda en:

`data/processed/sanciones.duckdb`

Tablas:

- `sanctions_current`: foto canonica vigente.
- `sanctions_history`: eventos `NEW`, `MODIFIED`, `DELETED`.
- `ingestion_runs`: metadatos de ejecucion.

## 7. Reporte

Cada corrida genera:

- `data/reports/ingesta_<run_id>.json`
- `data/reports/ingesta_<run_id>.md`

El reporte incluye registros por fuente, cambios, errores no bloqueantes, rutas crudas, metadatos de fuente y tiempos por etapa.

## 8. Base sintetica de terceros

El generador `synthetic_data/generate_syn.py` usa una semilla fija (`20260626`) para que la muestra sea reproducible. La seleccion de registros sancionados base se ordena por un hash estable de `seed + categoria + id_registro`; por eso los 200 casos de variacion tipografica siempre usan los mismos 200 registros mientras la base de sanciones de entrada no cambie.

La distribucion generada es:

- 9.200 terceros limpios sin coincidencia deliberada.
- 200 matches exactos de nombre.
- 200 matches con variacion tipografica.
- 200 matches por nombre parcial.
- 100 matches por alias.
- 100 matches por numero de documento.

Las variaciones tipograficas se generan con tres operadores simples: reemplazo de un caracter, transposicion de caracteres adyacentes y eliminacion de un caracter. Cada aplicacion usa un generador pseudoaleatorio derivado del `id_registro`, por lo que el ruido tambien es reproducible.

La trazabilidad queda en `synthetic_data/matches_documentados.csv`; el subconjunto especifico de los 200 registros usados para variacion queda en `synthetic_data/variation_base_200.csv`.

## 9. Calidad, monitoreo y actualizacion

Diagnostico de componentes existentes:

- Ya existia `run_id` unico por corrida, hashing canonico, `sanctions_history`, reportes de ingesta, metricas de matching y evaluacion `precision/recall/F1`.
- La deteccion de cambios existia a nivel agregado (`NEW`, `MODIFIED`, `DELETED`), pero no habia reporte detallado por registro ni estado local para comparar ejecuciones.
- No existian reglas estructuradas de calidad, alertas operacionales, eventos de notificacion ni linaje de alertas.

Reglas de calidad implementadas:

- `DQ_SOURCE_REQUIRED` (`CRITICAL`): la fuente es obligatoria para trazabilidad.
- `DQ_ACTIVE_SOURCE_EMPTY` (`CRITICAL`): una fuente activa con cero registros indica fallo de descarga, parser o cambio de esquema salvo que este deshabilitada.
- `DQ_ALIASES_VALID_LIST` (`ERROR`): `aliases` debe ser lista real de strings; no se aceptan strings planos, valores no string, vacios ni duplicados normalizados.
- `DQ_SANCTION_DATE_NOT_FUTURE` (`ERROR`): una fecha futura puede indicar parsing incorrecto o dato fuente inconsistente.
- `DQ_CONTENT_HASH_CONSISTENCY` (`ERROR`): `fuente + source_record_id` no puede asociarse a hashes distintos dentro de una misma carga.
- `DQ_SOURCE_RECORD_ID_REQUIRED` (`ERROR`): se conserva el identificador original para trazabilidad y actualizacion.
- `DQ_MATCH_REFERENTIAL_INTEGRITY` (`CRITICAL`): valida `id_tercero`, `id_registro`, fuente, tipo de match permitido, score `0-1` y duplicados de alerta.

Politica de severidad:

- Una falla `CRITICAL` marca calidad como `FAILED` y el proceso retorna codigo `2` cuando se ejecuta desde `run_pipeline.py`.
- Fallas `ERROR` o `WARNING` producen `SUCCESS_WITH_WARNINGS`.
- Reglas `SKIPPED` deben indicar causa, por ejemplo ausencia de reporte de matching.

Estado y actualizacion:

- El estado local queda en `data/state/source_manifest.json`.
- No se marca una corrida como ultima exitosa cuando calidad queda `FAILED`.
- Por fuente se guarda frecuencia, conteo, hash canonico, archivos crudos, hash de archivo, tamano, fecha local de modificacion y metadata disponible.
- Frecuencias: OFAC, EU y WORLD_BANK diarias; UN, FCPA, PACO_DISC y PACO_PENAL semanales.
- Nuevas versiones se detectan por hash de archivo crudo, tamano, fecha local de modificacion y hash del contenido canonico. `ETag` y `Last-Modified` quedan modelados, pero no se fuerzan porque el downloader actual no los persiste.

Deteccion de cambios:

- Se compara contra el estado anterior usando `id_registro` y `hash_contenido`.
- Se clasifica en `NEW`, `UPDATED`, `UNCHANGED` y `REMOVED`.
- El reporte `data/reports/cambios_<run_id>.json` incluye `fuente`, `id_registro`, `id_registro_original`, hashes anterior/actual, fecha y `execution_id`.
- Los registros removidos no se pierden: quedan en el reporte de cambios y en el plan de inactivacion.

Matching incremental:

- El motor de matching no se reescribio. Se genera un plan incremental con `NEW + UPDATED` como `records_to_match` y `REMOVED` como `records_to_inactivate`.
- La ejecucion actual conserva matching completo cuando se solicita desde CLI; el plan deja la base funcional para evitar reprocesar `UNCHANGED` en una orquestacion posterior.
- Reprocesamiento total requerido: cambio de version del motor, cambio de normalizacion, umbrales, blocking o esquema.

Notificaciones:

- Se implemento canal local `FILE` en `data/reports/eventos_notificacion.jsonl`.
- Se emite `THIRD_PARTY_NEW_MATCH` cuando un tercero no aparecia alertado en el estado anterior y ahora aparece con alerta activa.
- No se envian correos ni webhooks reales; existen stubs para email y webhook.

Metricas y monitoreo:

- Se reutilizan `records_by_source`, tiempos de ingesta, cambios agregados, metricas de matching, `precision`, `recall`, `F1`, distribucion de scores y alertas en revision.
- Se agregan `average_match_score`, `source_change_rate`, conteos `NEW/UPDATED/UNCHANGED/REMOVED`, `quality_failure_rate`, alertas por tipo/fuente y referencias a reportes existentes.

Alertas operacionales:

- `OPS_SOURCE_STALE`: fuente desactualizada frente a `max_staleness_hours`.
- `OPS_SOURCE_ZERO_RECORDS`: fuente activa con cero registros.
- `OPS_SOURCE_VOLUME_DROP`: caida abrupta de volumen por fuente.
- `OPS_MATCH_RATE_SPIKE`: incremento abrupto de tasa de matches frente a historico.
- `OPS_PIPELINE_SLOW`: tiempo de ejecucion mayor al umbral.
- `OPS_DATA_QUALITY_FAILURE_RATE`: tasa de fallas de calidad mayor al umbral.
- `OPS_REVIEW_QUEUE_HIGH`: cola de revision manual mayor al umbral.
- `OPS_AVERAGE_SCORE_ANOMALY`: cambio abrupto de score promedio.

Canales:

- `CONSOLE`: imprime solo alertas operacionales activadas.
- `FILE`: escribe todas las evaluaciones en `data/reports/alertas_operacionales.jsonl`.

Linaje:

- `data/reports/linaje_alertas.jsonl` vincula cada alerta con `id_tercero`, `id_registro`, `source_record_id`, fuente, hash de payload fuente, hash canonico, archivo crudo, timestamp de ingesta, version de normalizacion, version de matching, regla y score.

Supuestos y shortcuts:

- El estado local se guarda en JSON por simplicidad; para produccion convendria una tabla transaccional.
- `ETag` y `Last-Modified` no se usan aun porque la capa de descarga no persiste headers.
- El matching incremental queda como plan auditable; el motor actual sigue optimizado para corridas completas locales.
- En una primera corrida sin estado previo, todos los registros se clasifican como `NEW` y los eventos de match se consideran transiciones desde `CLEAN`.

Con mas tiempo:

- Se integraria Airflow o Dagster para scheduling, Prometheus/Grafana para metricas, OpenLineage para linaje estandar, Slack/Teams para notificaciones reales, una cola de eventos, CDC sobre terceros, data contracts, retries/backoff observables y validaciones con Great Expectations o Soda.

# Parte 4 — Preguntas de criterio técnico

## 4.1 Algoritmo de matching

### Decisión

IMPLEMENTADO ACTUALMENTE: El motor usa una estrategia por etapas en `pipeline/matching/engine.py`: primero match exacto por documento normalizado, luego nombre exacto, luego alias exacto y finalmente fuzzy por nombre. El fuzzy combina `Token Sort Ratio` de RapidFuzz y `Jaro-Winkler` con los pesos definidos en `pipeline/matching/config.py`: `0.55 * token_sort_ratio + 0.45 * jaro_winkler`. Los umbrales actuales son `fuzzy_threshold = 0.88`, `review_threshold = 0.88`, `auto_match_threshold = 0.94`, `short_name_fuzzy_threshold = 0.92`, `PACO_DISC = 0.88`, `max_candidates = 60` y `max_fuzzy_alerts_per_tercero = 4`.

### Justificación

Se usan varias reglas porque ningun algoritmo unico cubre todos los casos de screening. El documento exacto es la evidencia mas fuerte y por eso se evalua primero; ademas evita costos fuzzy innecesarios. El nombre exacto y alias exacto capturan casos triviales y auditables. Jaro-Winkler es util para errores tipograficos cortos, omisiones y transposiciones; Token Sort Ratio reduce el impacto del orden de tokens, por ejemplo cuando nombres y apellidos llegan invertidos. RapidFuzz se eligio por rendimiento local y porque sus scores son explicables. Frente a Levenshtein puro, la combinacion maneja mejor orden de tokens y errores cerca del inicio del nombre. Frente a embeddings, mantiene trazabilidad: se puede explicar que alerta se produjo por documento, alias, token compartido o similitud nominal; no se depende de similitud semantica opaca.

Las metricas reales de `data/reports/evaluacion_matching.json` muestran `true_positives = 714`, `false_positives = 2342`, `false_negatives = 86`, `precision = 0.233639`, `recall = 0.8925` y `f1_score = 0.370332`. Esto indica que el motor favorece detectar la mayoria de casos plantados, pero todavia genera una carga alta de revision. La causa tecnica principal es PACO disciplinario: contiene muchos nombres comunes y multiples filas por persona o documento, por lo que una coincidencia nominal puede producir varias alertas que el ground truth estricto cuenta como falsos positivos.

### Riesgos y escenarios de falla

El algoritmo falla como falso positivo en nombres comunes, nombres de uno o dos tokens y coincidencias parciales. Ejemplos reales aparecen en `false_positive_pairs_sample`, como terceros limpios contra multiples registros `PACO_DISC` con nombres parciales comunes. Tambien puede fallar por personas distintas con el mismo nombre, empresas con sufijos societarios removidos, fuentes con baja calidad y registros duplicados intralista.

El algoritmo falla como falso negativo cuando el blocking no trae el candidato, cuando el nombre tiene un error fuerte al inicio, cuando hay transliteraciones entre alfabetos, variantes foneticas no capturadas, aliases no relacionados linguisticamente, documentos incompletos, ceros a la izquierda o registros sin documento. En los falsos negativos reales se observan `TYPO_VARIATION` y `PARTIAL_NAME`; por tipo de plantado se detectaron `171/200` variaciones tipograficas, `154/200` nombres parciales, `100/100` aliases, `200/200` exactos de nombre y `89/100` documentos.

### Implementación actual

El blocking evita el producto cartesiano. Usa tipo de sujeto, tokens compartidos, primer token util, par primer/ultimo token, frecuencia maxima de token (`max_block_token_frequency = 750`) y limite de candidatos por tercero. Los documentos se normalizan y se filtran valores no identificatorios como textos regulatorios de OFAC (`SECTION`, `EXECUTIVE ORDER`, `SUBJECTTOSECONDARYSANCTIONS`) y documentos demasiado repetidos (`max_document_frequency = 20`). Las alertas se deduplican por `id_tercero + id_registro + fuente`, con prioridad `EXACTO_DOCUMENTO`, `EXACTO_NOMBRE`, `ALIAS`, `FUZZY_NOMBRE`.

| Componente | Implementacion actual | Propuesta para 10 millones |
| --- | --- | --- |
| Matching exacto | Diccionarios en memoria por documento, nombre y alias | Joins columnarizados en DuckDB/Polars/Spark, indices persistentes por documento normalizado y particion por tipo/fuente |
| Matching fuzzy | RapidFuzz sobre candidatos bloqueados | Indices invertidos persistentes, particiones por entidad/pais, ejecucion distribuida y cache de candidatos |
| Blocking | Tokens, primer token, borde primer/ultimo, tipo de sujeto | Tokens, prefijos, n-gramas, claves foneticas, pais, tipo documento, longitud aproximada y LSH si el volumen lo justifica |
| Persistencia | DuckDB local y CSV/JSON de reportes | Parquet particionado, tablas historicas de candidatos, indices versionados y snapshots reproducibles |
| Procesamiento | Batch local contra 10.000 terceros | Batch distribuido por particion, paralelizacion por bloque, colas de cambios e idempotencia |
| Actualizacion | Plan incremental en `pipeline/calidad/change_detector.py` | Matching solo para terceros y listas `NEW/UPDATED`, invalidacion de alertas `REMOVED` y reproceso total solo por cambio de algoritmo/esquema |

### Propuesta de evolución

PROPUESTA PARA PRODUCCION O MAYOR ESCALA: Para 10 millones de terceros, no se debe ejecutar `terceros x registros_lista`. Con 10 millones y 72.016 registros activos de listas, el producto cartesiano seria de cientos de miles de millones de comparaciones. Se requiere separar exactos e indices: documentos por hash map o join columnar; nombres/aliases exactos por llaves normalizadas; fuzzy solo sobre candidatos generados por indices invertidos. Los candidatos se persistirian en Parquet por `tipo_sujeto`, pais, token y fuente, y el motor correria incrementalmente sobre terceros `NEW/UPDATED` o registros de listas `NEW/UPDATED`. Tambien se versionaria `matching_engine_version` y la configuracion para forzar reprocesamiento completo cuando cambien normalizacion, umbrales, blocking o scoring.

## 4.2 Evolución del esquema

### Decisión

IMPLEMENTADO ACTUALMENTE: El esquema canonico conserva campos normalizados en `sanctions_current` y guarda `raw_payload` para no perder metadata especifica de fuente. En OFAC, `parse_ofac_xml` en `run_pipeline.py` usa `uid` como `source_record_id`, extrae nombres, aliases, nacionalidad, fecha de nacimiento, documentos y programas. El `hash_contenido` se calcula con `content_hash`, excluyendo `fecha_ingesta`, `hash_contenido` y `raw_payload`, para evitar cambios por timestamps o metadata cruda.

### Justificación

Si OFAC agrega un campo nuevo, el pipeline no debe romperse ni descartar datos. Un campo nuevo puede ser util para el modelo canonico, especifico de OFAC, de auditoria o sin uso actual. La decision correcta es conservar el XML crudo en `data/raw/ofac/sdn.xml`, registrar hash de archivo y version en monitoreo, preservar el dato en `raw_payload` cuando sea relevante y solo promoverlo al esquema canonico si aporta valor transversal o de matching.

### Riesgos y escenarios de falla

Un cambio compatible es agregar un nodo opcional. En ese caso, el parser debe ignorar campos desconocidos sin fallar, registrar el campo detectado y conservar la carga. Un cambio incompatible ocurre si OFAC renombra `uid`, cambia namespaces, mueve nodos, cambia tipos, elimina identificadores o modifica la estructura de aliases. En esos casos hay riesgo de crear ids inestables, perder historicos, duplicar sujetos o cargar cero registros. La regla `DQ_ACTIVE_SOURCE_EMPTY`, el reporte de errores por fuente y las alertas `OPS_SOURCE_ZERO_RECORDS` y `OPS_SCHEMA_CHANGE_DETECTED` conceptual deben proteger contra sobrescribir el ultimo estado valido.

### Implementación actual

El parser no depende de posiciones fijas; usa busqueda por nombre de nodo mediante helpers como `descendants` y `child_text`. La zona raw existe en `data/raw/` y el monitoreo de Parte 3 registra hash, tamano, ruta y conteo por fuente en `data/reports/metricas_monitoreo.json`. El estado queda en `data/state/source_manifest.json`. El linaje en `data/reports/linaje_alertas.jsonl` relaciona alerta, `source_record_id`, hash canonico, hash de payload fuente, archivo crudo y version de normalizacion.

### Propuesta de evolución

PROPUESTA PARA PRODUCCION O MAYOR ESCALA: Agregar `schema_version`, `parser_version`, `normalization_version` y `source_version` como metadata explicita de cada carga. Ante un campo nuevo util, se agregaria al canonico como opcional, con valor nulo para historicos, pruebas de regresion y documentacion. Si el campo es solo OFAC, se conservaria en `raw_payload` o tabla extension `source_attributes` sin forzar a UN, EU o PACO a producirlo. Ante cambios incompatibles, la fuente debe fallar de forma controlada, generar alerta operacional, conservar la ultima foto exitosa, permitir que otras fuentes continuen y requerir actualizacion del parser con pruebas sobre XML historico y nuevo.

## 4.3 Falsos positivos frente a falsos negativos

### Decisión

IMPLEMENTADO ACTUALMENTE: El motor se calibro para priorizar recall sin dejar la precision completamente fuera de control. En compliance, un falso negativo suele ser mas critico porque implica no detectar a un sancionado, pero una precision demasiado baja vuelve inoperable la cola de revision. Por eso se mantiene zona gris (`0.88 <= score < 0.94`), umbral alto para nombres cortos (`0.92`), limites de candidatos y maximo de alertas fuzzy por tercero.

### Justificación

Un falso negativo puede generar incumplimiento regulatorio, multas, relacion comercial prohibida y dano reputacional. Un falso positivo genera bloqueo innecesario, demoras, mala experiencia, costo operacional y fatiga de alertas. La metrica actual (`recall = 0.8925`, `precision = 0.233639`) indica que se detecta la mayoria de plantados, pero se generan `2342` falsos positivos sobre `3056` alertas. Operativamente, esto exige revision humana y priorizacion; tecnicamente, el costo viene de nombres comunes, duplicados intralista y coincidencias parciales.

### Riesgos y escenarios de falla

Si se baja mucho el umbral fuzzy, sube recall pero tambien la cola de analistas. En pruebas anteriores del proyecto, una configuracion hiperpermisiva detectaba mas plantados pero generaba demasiadas alertas. Si se sube demasiado, mejora precision pero se pierden nombres parciales, typos o registros sin documento. Un unico umbral global no es suficiente: documento exacto, alias, persona juridica, persona natural, nombres cortos, fuentes ruidosas como PACO_DISC y casos con nacionalidad requieren politicas distintas.

### Implementación actual

| Score o regla | Accion |
| ---: | --- |
| Documento exacto valido | Match prioritario, score `1.0`, sin revision por score |
| Nombre exacto | Alerta exacta, score `1.0` |
| Alias exacto | Alerta por alias, score `1.0` |
| Score fuzzy `< 0.88` | Sin alerta |
| Score fuzzy `0.88 - 0.94` | Alerta con `requiere_revision = true` |
| Score fuzzy `>= 0.94` | Alerta sin revision por score |
| Nombre corto | Umbral minimo `0.92` |
| PACO_DISC | Umbral fuente `0.88`, controlado por nombre corto y cap fuzzy |

La calibracion deberia separarse en conjunto de calibracion y evaluacion. En este proyecto la evaluacion actual se calcula sobre `synthetic_data/matches_documentados.csv`, con resultados en `data/reports/evaluacion_matching.json`; por eso se documenta el riesgo de sobreajuste y se evita ocultar falsos positivos.

### Propuesta de evolución

PROPUESTA PARA PRODUCCION O MAYOR ESCALA: Implementar una cola de revision con estados `PENDING_REVIEW`, `CONFIRMED_MATCH`, `FALSE_POSITIVE`, `ESCALATED` y `CLOSED`. Cada decision debe guardar analista, fecha, justificacion, evidencias y nivel de riesgo. La prioridad debe considerar documento exacto, fuente critica, score alto, tipo de tercero, nombre comun, match parcial y alias. Para evitar revisar repetidamente el mismo falso positivo, se usarian decisiones historicas, listas de exclusion controladas, reglas de supresion con expiracion y reapertura cuando cambien datos o fuente. La retroalimentacion humana debe recalibrar umbrales y reglas por cohortes, no modificar manualmente resultados individuales.

## 4.4 Acceso a los datos

### Decisión

IMPLEMENTADO ACTUALMENTE: No existe un modulo de autorizacion de acceso externo. El repositorio produce listas normalizadas, reportes de matching, linaje, calidad y datos sinteticos locales. Aunque las fuentes originales sean publicas, el dataset derivado agrega normalizacion, hashes, scores, alertas, relacion con terceros, metadata operacional y linaje interno. Por tanto, no se entregaria acceso completo de forma automatica.

### Justificación

Se deben diferenciar datos publicos de origen de datos generados por el pipeline. Datos publicos: nombre publicado, alias, fuente, identificador original, fecha de sancion cuando existe y URL/fuente. Datos generados: nombre normalizado, `hash_contenido`, alertas, scores, `requiere_revision`, eventos `CLEAN -> MATCHED`, rutas locales, decisiones de monitoreo, datos sinteticos, linaje y potencialmente relacion con clientes o terceros. La clasificacion, licencia y proposito de uso no son equivalentes solo porque la fuente original sea publica.

### Riesgos y escenarios de falla

Entregar todo puede exponer rutas internas, reglas de riesgo, configuracion, hashes operacionales, datos personales no requeridos, relacion entre terceros y listas o informacion que facilite evadir controles. Tambien puede violar restricciones de licencia de una fuente, condiciones de uso o normas de privacidad aplicables. No se debe afirmar redistribucion libre sin revisar fuente por fuente.

### Implementación actual

Los artefactos que requieren mayor cuidado son `data/reports/alertas_matching.csv`, `data/reports/linaje_alertas.jsonl`, `data/reports/eventos_notificacion.jsonl`, `data/state/source_manifest.json` y cualquier CSV de terceros. Las listas canonicas en DuckDB combinan datos publicos con normalizacion y hashes internos. No hay credenciales ni canales externos, pero si hay rutas locales y metadata operacional.

### Propuesta de evolución

PROPUESTA PARA PRODUCCION O MAYOR ESCALA: El request debe pasar por identificacion del solicitante, proposito, alcance, revision legal/gobierno de datos, licencias, privacidad, minimizacion, periodo de acceso, terminos de uso, aprobacion, auditoria y revocacion. La respuesta recomendada es no entregar acceso completo inmediato. Se entregaria solo el subconjunto minimo aprobado: vista de solo lectura, exportacion limitada, dataset sin terceros, agregados estadisticos, ambiente controlado, API con limites o clean room si aplica. Debe registrarse quien solicito, quien aprobo, campos entregados, version, fecha, proposito, expiracion, restricciones y hash del archivo entregado.

## 4.5 Frecuencia frente a costo operacional

### Decisión

IMPLEMENTADO ACTUALMENTE: La Parte 3 define frecuencias por fuente: OFAC, EU y WORLD_BANK diarias; UN, FCPA, PACO_DISC y PACO_PENAL semanales. El pipeline completo descarga, normaliza, carga, detecta cambios, ejecuta matching si se entrega `--third-party-csv`, corre calidad y monitoreo. Tambien existe estado local y deteccion de cambios para construir matching incremental, aunque la ejecucion CLI actual sigue siendo batch completo cuando se solicita matching.

### Justificación

OFAC puede cambiar con alta frecuencia, pero consultar si cambio no debe costar lo mismo que descargar, normalizar y matchear todo. La frescura reduce riesgo de datos desactualizados, pero el costo incluye red, CPU, almacenamiento, matching fuzzy y carga de analistas. El balance correcto es desacoplar consulta liviana de metadata, descarga, normalizacion, deteccion de cambios, matching incremental y notificacion.

### Riesgos y escenarios de falla

Si se ejecuta matching completo cada vez que se consulta OFAC, el costo crece innecesariamente y puede saturar analistas por alertas repetidas. Si se consulta con poca frecuencia, aumenta el riesgo de operar con listas desactualizadas. Si una corrida falla y sobrescribe estado, se pueden perder registros vigentes. Si no hay locks, dos ejecuciones simultaneas pueden pisar artefactos o estado. Si el servidor no entrega `ETag` o `Last-Modified`, depender solo de fecha local puede ser insuficiente.

### Implementación actual

El sistema ya guarda archivos crudos en `data/raw/`, calcula hash de archivo en monitoreo, calcula `hash_contenido`, compara contra estado anterior y genera `data/reports/cambios_<run_id>.json`. Tambien conserva ultimo estado exitoso en `data/state/source_manifest.json` y no lo marca exitoso si calidad queda `FAILED`. Las alertas operacionales cubren fuente desactualizada, cero registros, caida de volumen y tiempo excesivo. Los retries y timeouts existen en `request_with_retries` dentro de `run_pipeline.py`.

### Propuesta de evolución

PROPUESTA PARA PRODUCCION O MAYOR ESCALA:

```text
Consulta liviana de metadata
        |
        v
Cambio en ETag, Last-Modified, version o hash?
        |-- No --> finalizar sin reprocesar
        |
        v
Descargar nueva version y validar calidad
        |
        v
Calcular hash_contenido y detectar NEW/UPDATED/REMOVED
        |
        v
Matching incremental sobre cambios
        |
        v
Notificar nuevos matches y actualizar estado exitoso
```

| Nivel | Comportamiento |
| --- | --- |
| Consulta de metadata | Frecuente y barata, especialmente para OFAC |
| Descarga | Solo si hay cambios o si metadata no es confiable |
| Normalizacion | Sobre la nueva version validada |
| Matching | Incremental para `NEW` y `UPDATED` |
| Matching completo | Solo por cambio de algoritmo, normalizacion, esquema, umbrales, perdida de estado o auditoria |
| Notificacion | Inmediata para nuevos matches relevantes |

La operacion deberia agregar descarga condicional, backoff, circuit breaker, locks, preservacion del ultimo estado valido, dead-letter de errores, metricas por etapa y alertas por staleness, cero registros, variacion anomala y calidad. Para OFAC, la propuesta es revisar metadata con mas frecuencia que otras fuentes, descargar solo ante cambio y ejecutar matching incremental; no establecer una frecuencia oficial sin SLA y evidencia operacional.
