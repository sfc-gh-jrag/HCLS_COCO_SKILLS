# Snowflake Features & Performance — FHIR to OMOP Pipeline

## Handling Large FHIR Bundles (VARIANT Size Limit)

Snowflake's `VARIANT` column has a **maximum size of up to 128 MB of uncompressed data** per value. Very large FHIR bundles (e.g., full longitudinal patient records with thousands of entries) can approach this limit.

### Strategy: Entry-Level Ingestion (Not Bundle-Level)

The pipeline **explodes the bundle at load time** using `FLATTEN` on the `entry` array:

```sql
COPY INTO FHIR_TO_OMOP.PIPELINE.fhir_raw (bundle_id, resource_type, resource_id, resource_data, source_file)
FROM (
    SELECT
        $1:id::VARCHAR,
        entry.value:resource:resourceType::VARCHAR,
        entry.value:resource:id::VARCHAR,
        entry.value:resource,
        METADATA$FILENAME
    FROM @FHIR_TO_OMOP.PIPELINE.fhir_stage,
         LATERAL FLATTEN(input => $1:entry) entry
)
FILE_FORMAT = (TYPE = JSON)
ON_ERROR = 'CONTINUE';
```

Each row stores **one FHIR resource** (Patient, Condition, Observation, etc.) typically **1-50 KB**, well within the 128 MB VARIANT limit.

### Edge Cases for Extremely Large Individual Resources

| Approach | How |
|---|---|
| **Strip large fields at load** | Exclude base64-encoded attachments (`content.data`) during COPY INTO |
| **STRIP_OUTER_ARRAY** | Use file format option to handle pre-flattened NDJSON |
| **Streaming ingestion** | Use Snowpipe or Openflow to ingest resources one-at-a-time from Kafka/API feeds |

---

## Snowflake Features Utilized

### 1. Entry-Level VARIANT Ingestion
```sql
COPY INTO fhir_raw (bundle_id, resource_type, resource_id, resource_data, source_file)
FROM (SELECT ..., entry.value:resource FROM @fhir_stage, LATERAL FLATTEN(input => $1:entry) entry)
```

### 2. Dynamic Tables for Declarative ETL
```sql
CREATE DYNAMIC TABLE condition_occurrence
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, condition_start_date)
AS SELECT ... FROM fhir_coded_resources WHERE omop_domain = 'Condition';
```

### 3. Two-Hop Vocabulary Lookup (VIEW)
```sql
LEFT JOIN concept src_c ON code = src_c.concept_code AND src_c.vocabulary_id = vm.omop_vocabulary_id
LEFT JOIN concept_relationship cr ON src_c.concept_id = cr.concept_id_1 AND cr.relationship_id = 'Maps to'
LEFT JOIN concept std_c ON cr.concept_id_2 = std_c.concept_id AND std_c.standard_concept = 'S'
```

### 4. Clustering for Query Performance
```sql
CLUSTER BY (person_id, condition_start_date)
```

### 5. Search Optimization Service (Optional)
```sql
ALTER TABLE concept ADD SEARCH OPTIMIZATION ON EQUALITY(concept_id, concept_code);
```

---

## Performance Optimization

1. **CLUSTER BY** on frequently filtered columns (person_id, date columns)
2. **Search Optimization Service** for point lookups on concept IDs
3. **Separate warehouses** for ETL vs. analytics workloads
4. **Load data in time order** for optimal micro-partition pruning

### Monitoring Dynamic Tables

```sql
SELECT * FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
    NAME => 'FHIR_TO_OMOP.OMOP_CDM.PERSON'
))
ORDER BY REFRESH_END_TIME DESC LIMIT 10;

SELECT * FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
    NAME_PREFIX => 'FHIR_TO_OMOP.OMOP_CDM.',
    ERROR_ONLY => TRUE
));

SELECT name, target_lag_sec, scheduling_state
FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_GRAPH_HISTORY())
WHERE database_name = 'FHIR_TO_OMOP'
ORDER BY name;
```
