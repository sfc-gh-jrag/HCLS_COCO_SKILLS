/*
 * ╔══════════════════════════════════════════════════════════════════════╗
 * ║  ⚠️  ALPHA / EXPERIMENTAL — NOT PRODUCTION READY                   ║
 * ║                                                                     ║
 * ║  This script is a REFERENCE IMPLEMENTATION for learning and         ║
 * ║  prototyping only. It has NOT been validated for clinical,          ║
 * ║  regulatory, or production use. Do NOT use with real patient data   ║
 * ║  without independent validation by qualified informaticists.        ║
 * ║  Expect breaking changes, incomplete mappings, and unhandled        ║
 * ║  edge cases. Use in a sandbox/dev environment ONLY.                 ║
 * ╚══════════════════════════════════════════════════════════════════════╝
 *
 * FHIR to OMOP CDM v5.4 — Universal Transformation Pipeline
 * Snowflake-Optimized ETL using Dynamic Tables
 *
 * ARCHITECTURE: Vocabulary-Driven Domain Routing
 * - Tier 1: Universal entry-level ingestion (any FHIR resource)
 * - Tier 2: Standard concept mapping with two-hop vocabulary lookup
 * - Tier 3: Domain-routed Dynamic Tables (vocabulary domain_id determines target)
 * - Tier 4: Catch-all staging for unmapped resources + DQ monitoring
 *
 * VOCABULARY IS OPTIONAL but RECOMMENDED:
 * - With vocabulary: concept_id populated, domain routing active
 * - Without vocabulary: concept_id = 0, source codes preserved, domain defaults by resource_type
 */

-- ============================================================================
-- SECTION 1: DATABASE AND SCHEMA SETUP
-- ============================================================================

CREATE DATABASE IF NOT EXISTS FHIR_TO_OMOP;

CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.PIPELINE
    COMMENT = 'Raw FHIR ingestion, code resolution, and domain routing';

CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.OMOP_CDM
    COMMENT = 'Final OMOP CDM v5.4 clinical tables';

CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.VOCABULARY
    COMMENT = 'OHDSI Athena vocabulary tables (optional but recommended)';

CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.DQ
    COMMENT = 'Data quality monitoring and unmapped resource staging';

-- ============================================================================
-- SECTION 2: UNIVERSAL ENTRY-LEVEL INGESTION
-- ============================================================================

USE SCHEMA FHIR_TO_OMOP.PIPELINE;

CREATE OR REPLACE FILE FORMAT json_format
    TYPE = JSON
    STRIP_OUTER_ARRAY = FALSE
    COMPRESSION = AUTO;

CREATE OR REPLACE STAGE fhir_stage
    FILE_FORMAT = (FORMAT_NAME = 'json_format')
    COMMENT = 'Stage for FHIR bundle JSON files';

CREATE TABLE IF NOT EXISTS fhir_raw (
    bundle_id VARCHAR(100),
    resource_type VARCHAR(100),
    resource_id VARCHAR(200),
    resource_data VARIANT,
    source_file VARCHAR(500),
    loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (resource_type, loaded_at)
COMMENT = 'Raw FHIR resources — one row per resource, entry-level flattened';

/*
 * LOAD COMMAND (run after uploading files to stage):
 *
 * -- Step 1: Load raw bundles into a temporary staging table
 * CREATE TEMPORARY TABLE IF NOT EXISTS fhir_bundle_raw (
 *     raw_data VARIANT,
 *     source_file VARCHAR(500)
 * );
 *
 * COPY INTO fhir_bundle_raw (raw_data, source_file)
 * FROM (
 *     SELECT $1, METADATA$FILENAME
 *     FROM @FHIR_TO_OMOP.PIPELINE.fhir_stage
 * )
 * FILE_FORMAT = (TYPE = JSON)
 * ON_ERROR = 'CONTINUE';
 *
 * -- Step 2: Flatten bundle entries into fhir_raw
 * INSERT INTO FHIR_TO_OMOP.PIPELINE.fhir_raw (bundle_id, resource_type, resource_id, resource_data, source_file)
 * SELECT
 *     b.raw_data:id::VARCHAR,
 *     entry.value:resource:resourceType::VARCHAR,
 *     COALESCE(
 *         entry.value:resource:id::VARCHAR,
 *         REPLACE(entry.value:fullUrl::VARCHAR, 'urn:uuid:', '')
 *     ),
 *     entry.value:resource,
 *     b.source_file
 * FROM fhir_bundle_raw b,
 *      LATERAL FLATTEN(input => b.raw_data:entry) entry;
 *
 * DROP TABLE IF EXISTS fhir_bundle_raw;
 */

-- ============================================================================
-- SECTION 3: FHIR CODE SYSTEM → OMOP VOCABULARY MAPPING
-- ============================================================================

USE SCHEMA FHIR_TO_OMOP.VOCABULARY;

CREATE TABLE IF NOT EXISTS concept (
    concept_id NUMBER(38,0) NOT NULL,
    concept_name VARCHAR(255) NOT NULL,
    domain_id VARCHAR(20) NOT NULL,
    vocabulary_id VARCHAR(20) NOT NULL,
    concept_class_id VARCHAR(20) NOT NULL,
    standard_concept VARCHAR(1),
    concept_code VARCHAR(50) NOT NULL,
    valid_start_date DATE NOT NULL,
    valid_end_date DATE NOT NULL,
    invalid_reason VARCHAR(1)
)
CLUSTER BY (vocabulary_id, concept_code)
COMMENT = 'OMOP CDM v5.4 — Standard vocabulary concepts (load from Athena)';

CREATE TABLE IF NOT EXISTS concept_relationship (
    concept_id_1 NUMBER(38,0) NOT NULL,
    concept_id_2 NUMBER(38,0) NOT NULL,
    relationship_id VARCHAR(20) NOT NULL,
    valid_start_date DATE NOT NULL,
    valid_end_date DATE NOT NULL,
    invalid_reason VARCHAR(1)
)
CLUSTER BY (relationship_id, concept_id_1)
COMMENT = 'OMOP CDM v5.4 — Relationships between concepts';

CREATE TABLE IF NOT EXISTS vocabulary (
    vocabulary_id VARCHAR(20) NOT NULL,
    vocabulary_name VARCHAR(255) NOT NULL,
    vocabulary_reference VARCHAR(255),
    vocabulary_version VARCHAR(255),
    vocabulary_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 — Vocabulary metadata';

CREATE TABLE IF NOT EXISTS concept_ancestor (
    ancestor_concept_id NUMBER(38,0) NOT NULL,
    descendant_concept_id NUMBER(38,0) NOT NULL,
    min_levels_of_separation NUMBER(38,0) NOT NULL,
    max_levels_of_separation NUMBER(38,0) NOT NULL
)
CLUSTER BY (ancestor_concept_id)
COMMENT = 'OMOP CDM v5.4 — Concept hierarchy';

CREATE TABLE IF NOT EXISTS concept_synonym (
    concept_id NUMBER(38,0) NOT NULL,
    concept_synonym_name VARCHAR(1000) NOT NULL,
    language_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 — Concept synonyms';

CREATE TABLE IF NOT EXISTS drug_strength (
    drug_concept_id NUMBER(38,0) NOT NULL,
    ingredient_concept_id NUMBER(38,0) NOT NULL,
    amount_value NUMBER(38,6),
    amount_unit_concept_id NUMBER(38,0),
    numerator_value NUMBER(38,6),
    numerator_unit_concept_id NUMBER(38,0),
    denominator_value NUMBER(38,6),
    denominator_unit_concept_id NUMBER(38,0),
    box_size NUMBER(38,0),
    valid_start_date DATE NOT NULL,
    valid_end_date DATE NOT NULL,
    invalid_reason VARCHAR(1)
)
COMMENT = 'OMOP CDM v5.4 — Drug strength information';

CREATE TABLE IF NOT EXISTS domain (
    domain_id VARCHAR(20) NOT NULL,
    domain_name VARCHAR(255) NOT NULL,
    domain_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 — Domain definitions';

CREATE TABLE IF NOT EXISTS concept_class (
    concept_class_id VARCHAR(20) NOT NULL,
    concept_class_name VARCHAR(255) NOT NULL,
    concept_class_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 — Concept class definitions';

CREATE TABLE IF NOT EXISTS relationship (
    relationship_id VARCHAR(20) NOT NULL,
    relationship_name VARCHAR(255) NOT NULL,
    is_hierarchical VARCHAR(1) NOT NULL,
    defines_ancestry VARCHAR(1) NOT NULL,
    reverse_relationship_id VARCHAR(20) NOT NULL,
    relationship_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 — Relationship definitions';

-- FHIR code system URI → OMOP vocabulary_id mapping
CREATE OR REPLACE TABLE fhir_code_system_map (
    fhir_system VARCHAR(500),
    omop_vocabulary_id VARCHAR(20),
    description VARCHAR(255)
)
COMMENT = 'Maps FHIR code system URIs to OMOP vocabulary IDs';

INSERT INTO fhir_code_system_map
SELECT * FROM (
    SELECT 'http://snomed.info/sct' AS fhir_system, 'SNOMED' AS omop_vocabulary_id, 'SNOMED CT' AS description
    UNION ALL SELECT 'http://loinc.org', 'LOINC', 'LOINC'
    UNION ALL SELECT 'http://hl7.org/fhir/sid/icd-10-cm', 'ICD10CM', 'ICD-10-CM'
    UNION ALL SELECT 'http://hl7.org/fhir/sid/icd-10', 'ICD10', 'ICD-10'
    UNION ALL SELECT 'http://www.nlm.nih.gov/research/umls/rxnorm', 'RxNorm', 'RxNorm'
    UNION ALL SELECT 'http://hl7.org/fhir/sid/cvx', 'CVX', 'CVX Vaccines'
    UNION ALL SELECT 'http://hl7.org/fhir/sid/ndc', 'NDC', 'National Drug Code'
    UNION ALL SELECT 'http://www.ama-assn.org/go/cpt', 'CPT4', 'CPT-4'
    UNION ALL SELECT 'http://www.cms.gov/Medicare/Coding/HCPCSReleaseCodeSets', 'HCPCS', 'HCPCS'
    UNION ALL SELECT 'urn:oid:2.16.840.1.113883.6.90', 'ICD10CM', 'ICD-10-CM (OID)'
    UNION ALL SELECT 'urn:oid:2.16.840.1.113883.6.96', 'SNOMED', 'SNOMED CT (OID)'
    UNION ALL SELECT 'urn:oid:2.16.840.1.113883.6.1', 'LOINC', 'LOINC (OID)'
    UNION ALL SELECT 'urn:oid:2.16.840.1.113883.6.88', 'RxNorm', 'RxNorm (OID)'
    UNION ALL SELECT 'urn:oid:2.16.840.1.113883.6.12', 'CPT4', 'CPT-4 (OID)'
) src
WHERE NOT EXISTS (SELECT 1 FROM fhir_code_system_map WHERE fhir_system = src.fhir_system);

-- Default domain mapping when vocabulary is not loaded
CREATE OR REPLACE TABLE fhir_resource_default_domain (
    fhir_resource_type VARCHAR(100),
    default_omop_domain VARCHAR(20)
)
COMMENT = 'Fallback domain routing when vocabulary is not available';

INSERT INTO fhir_resource_default_domain
SELECT * FROM (
    SELECT 'Condition' AS fhir_resource_type, 'Condition' AS default_omop_domain
    UNION ALL SELECT 'Procedure', 'Procedure'
    UNION ALL SELECT 'MedicationRequest', 'Drug'
    UNION ALL SELECT 'MedicationAdministration', 'Drug'
    UNION ALL SELECT 'MedicationDispense', 'Drug'
    UNION ALL SELECT 'Immunization', 'Drug'
    UNION ALL SELECT 'Observation', 'Observation'
    UNION ALL SELECT 'DiagnosticReport', 'Measurement'
    UNION ALL SELECT 'AllergyIntolerance', 'Observation'
    UNION ALL SELECT 'CarePlan', 'Observation'
    UNION ALL SELECT 'Goal', 'Observation'
    UNION ALL SELECT 'FamilyMemberHistory', 'Observation'
    UNION ALL SELECT 'Device', 'Device'
    UNION ALL SELECT 'Specimen', 'Specimen'
    UNION ALL SELECT 'DocumentReference', 'Note'
    UNION ALL SELECT 'ServiceRequest', 'Procedure'
    UNION ALL SELECT 'NutritionOrder', 'Drug'
    UNION ALL SELECT 'Claim', 'Cost'
    UNION ALL SELECT 'ExplanationOfBenefit', 'Cost'
    UNION ALL SELECT 'Coverage', 'Payer'
) src
WHERE NOT EXISTS (SELECT 1 FROM fhir_resource_default_domain WHERE fhir_resource_type = src.fhir_resource_type);

-- ============================================================================
-- SECTION 4: VOCABULARY-DRIVEN CODE RESOLUTION & DOMAIN ROUTING
-- ============================================================================

USE SCHEMA FHIR_TO_OMOP.PIPELINE;

/*
 * NOTE: This VIEW uses OUTER => TRUE in LATERAL FLATTEN, which is valid for VIEWs.
 * Do NOT convert this to a Dynamic Table without refactoring — Dynamic Tables
 * do NOT support OUTER => TRUE. Use the CTE + LEFT JOIN pattern instead.
 */
CREATE OR REPLACE VIEW fhir_coded_resources AS
WITH flattened AS (
    SELECT
        r.bundle_id,
        r.resource_type,
        r.resource_id,
        r.resource_data,
        r.source_file,
        r.loaded_at,
        coding.value:system::VARCHAR AS code_system,
        coding.value:code::VARCHAR AS source_code,
        coding.value:display::VARCHAR AS source_display,
        REPLACE(
            SPLIT_PART(
                COALESCE(
                    r.resource_data:subject:reference::VARCHAR,
                    r.resource_data:patient:reference::VARCHAR
                ), '/', -1
            ), 'urn:uuid:', ''
        ) AS patient_reference_id,
        REPLACE(
            SPLIT_PART(
                COALESCE(
                    r.resource_data:encounter:reference::VARCHAR,
                    r.resource_data:context:reference::VARCHAR
                ), '/', -1
            ), 'urn:uuid:', ''
        ) AS encounter_reference_id,
        COALESCE(
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:effectiveDateTime::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:onsetDateTime::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:recordedDate::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:authoredOn::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:occurrenceDateTime::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:performedDateTime::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:issued::VARCHAR),
            TRY_TO_TIMESTAMP_NTZ(r.resource_data:period:start::VARCHAR)
        ) AS clinical_datetime,
        TRY_TO_NUMBER(r.resource_data:valueQuantity:value::VARCHAR) AS value_as_number,
        COALESCE(
            r.resource_data:valueString::VARCHAR,
            r.resource_data:valueCodeableConcept:text::VARCHAR,
            r.resource_data:valueCodeableConcept:coding[0]:display::VARCHAR
        ) AS value_as_string,
        r.resource_data:valueQuantity:unit::VARCHAR AS unit_source_value
    FROM FHIR_TO_OMOP.PIPELINE.fhir_raw r,
         LATERAL FLATTEN(input =>
             COALESCE(
                 r.resource_data:code:coding,
                 r.resource_data:medicationCodeableConcept:coding,
                 r.resource_data:vaccineCode:coding,
                 ARRAY_CONSTRUCT()
             ), OUTER => TRUE
         ) coding
    WHERE r.resource_type NOT IN ('Patient', 'Encounter')
)
SELECT
    f.bundle_id,
    f.resource_type,
    f.resource_id,
    f.resource_data,
    f.source_file,
    f.loaded_at,
    f.code_system,
    f.source_code,
    f.source_display,
    COALESCE(src_c.concept_id, 0) AS source_concept_id,
    COALESCE(src_c.concept_name, f.source_display) AS source_concept_name,
    COALESCE(std_c.concept_id, src_c.concept_id, 0) AS standard_concept_id,
    COALESCE(std_c.concept_name, src_c.concept_name, f.source_display) AS standard_concept_name,
    COALESCE(
        std_c.domain_id,
        src_c.domain_id,
        dd.default_omop_domain,
        'Unmapped'
    ) AS omop_domain,
    COALESCE(vm.omop_vocabulary_id, 'Unknown') AS resolved_vocabulary_id,
    f.patient_reference_id,
    f.encounter_reference_id,
    f.clinical_datetime,
    f.value_as_number,
    f.value_as_string,
    f.unit_source_value
FROM flattened f
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.fhir_code_system_map vm
    ON f.code_system = vm.fhir_system
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.concept src_c
    ON f.source_code = src_c.concept_code
    AND src_c.vocabulary_id = vm.omop_vocabulary_id
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.concept_relationship cr
    ON src_c.concept_id = cr.concept_id_1
    AND cr.relationship_id = 'Maps to'
    AND cr.invalid_reason IS NULL
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.concept std_c
    ON cr.concept_id_2 = std_c.concept_id
    AND std_c.standard_concept = 'S'
    AND std_c.invalid_reason IS NULL
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.fhir_resource_default_domain dd
    ON f.resource_type = dd.fhir_resource_type
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY f.resource_id, f.source_code
    ORDER BY
        CASE WHEN std_c.concept_id IS NOT NULL THEN 0 ELSE 1 END,
        f.loaded_at DESC
) = 1;

-- ============================================================================
-- SECTION 5: OMOP CDM v5.4 — PERSON (from Patient)
-- ============================================================================

USE SCHEMA FHIR_TO_OMOP.OMOP_CDM;

CREATE OR REPLACE DYNAMIC TABLE person
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id)
    COMMENT = 'OMOP CDM v5.4 — Person table from FHIR Patient (Dynamic Table compatible — no OUTER FLATTEN or correlated subqueries)'
AS
WITH patient_data AS (
    SELECT resource_id, resource_data,
        ROW_NUMBER() OVER (PARTITION BY resource_id ORDER BY loaded_at DESC) AS rn
    FROM FHIR_TO_OMOP.PIPELINE.fhir_raw
    WHERE resource_type = 'Patient'
),
patient_race AS (
    SELECT p.resource_id,
        ext.value:valueCoding:code::VARCHAR AS race_code,
        ext.value:valueCoding:display::VARCHAR AS race_display
    FROM patient_data p,
         LATERAL FLATTEN(input => p.resource_data:extension) ext
    WHERE p.rn = 1
      AND ext.value:url::VARCHAR = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-race'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.resource_id ORDER BY ext.index) = 1
),
patient_ethnicity AS (
    SELECT p.resource_id,
        ext.value:valueCoding:code::VARCHAR AS ethnicity_code,
        ext.value:valueCoding:display::VARCHAR AS ethnicity_display
    FROM patient_data p,
         LATERAL FLATTEN(input => p.resource_data:extension) ext
    WHERE p.rn = 1
      AND ext.value:url::VARCHAR = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.resource_id ORDER BY ext.index) = 1
),
patient_identifiers AS (
    SELECT p.resource_id,
        id.value:value::VARCHAR AS identifier_value
    FROM patient_data p,
         LATERAL FLATTEN(input => p.resource_data:identifier) id
    WHERE p.rn = 1
      AND id.value:system::VARCHAR LIKE '%us-ssn%'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.resource_id ORDER BY id.index) = 1
)
SELECT
    ABS(HASH(p.resource_id)) AS person_id,
    CASE p.resource_data:gender::VARCHAR
        WHEN 'male' THEN 8507
        WHEN 'female' THEN 8532
        WHEN 'other' THEN 8521
        WHEN 'unknown' THEN 8551
        ELSE 0
    END AS gender_concept_id,
    YEAR(TRY_TO_DATE(p.resource_data:birthDate::VARCHAR)) AS year_of_birth,
    MONTH(TRY_TO_DATE(p.resource_data:birthDate::VARCHAR)) AS month_of_birth,
    DAY(TRY_TO_DATE(p.resource_data:birthDate::VARCHAR)) AS day_of_birth,
    TRY_TO_TIMESTAMP_NTZ(p.resource_data:birthDate::VARCHAR) AS birth_datetime,
    COALESCE(rc.concept_id, 0) AS race_concept_id,
    COALESCE(ec.concept_id, 0) AS ethnicity_concept_id,
    NULL AS location_id,
    NULL AS provider_id,
    NULL AS care_site_id,
    COALESCE(pi.identifier_value, p.resource_id) AS person_source_value,
    p.resource_data:gender::VARCHAR AS gender_source_value,
    0 AS gender_source_concept_id,
    pr.race_display AS race_source_value,
    0 AS race_source_concept_id,
    pe.ethnicity_display AS ethnicity_source_value,
    0 AS ethnicity_source_concept_id,
    p.resource_id AS _source_resource_id,
    'Patient' AS _source_resource_type
FROM patient_data p
LEFT JOIN patient_race pr ON p.resource_id = pr.resource_id
LEFT JOIN patient_ethnicity pe ON p.resource_id = pe.resource_id
LEFT JOIN patient_identifiers pi ON p.resource_id = pi.resource_id
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.concept rc
    ON pr.race_code = rc.concept_code AND rc.vocabulary_id = 'Race' AND rc.standard_concept = 'S'
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.concept ec
    ON pe.ethnicity_code = ec.concept_code AND ec.vocabulary_id = 'Ethnicity' AND ec.standard_concept = 'S'
WHERE p.rn = 1;

-- ============================================================================
-- SECTION 6: OMOP CDM v5.4 — VISIT_OCCURRENCE (from Encounter)
-- ============================================================================

CREATE OR REPLACE DYNAMIC TABLE visit_occurrence
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, visit_start_date)
    COMMENT = 'OMOP CDM v5.4 — Visit occurrences from FHIR Encounter'
AS
WITH encounter_data AS (
    SELECT resource_id, resource_data,
        ROW_NUMBER() OVER (PARTITION BY resource_id ORDER BY loaded_at DESC) AS rn
    FROM FHIR_TO_OMOP.PIPELINE.fhir_raw
    WHERE resource_type = 'Encounter'
)
SELECT
    ABS(HASH(e.resource_id)) AS visit_occurrence_id,
    ABS(HASH(REPLACE(SPLIT_PART(e.resource_data:subject:reference::VARCHAR, '/', -1), 'urn:uuid:', ''))) AS person_id,
    CASE UPPER(COALESCE(e.resource_data:class:code::VARCHAR, e.resource_data:"class"::VARCHAR))
        WHEN 'AMB' THEN 9202
        WHEN 'IMP' THEN 9201
        WHEN 'EMER' THEN 9203
        WHEN 'OBSENC' THEN 9201
        WHEN 'WELLNESS' THEN 9202
        WHEN 'OUTPATIENT' THEN 9202
        WHEN 'INPATIENT' THEN 9201
        WHEN 'EMERGENCY' THEN 9203
        WHEN 'HH' THEN 581476
        WHEN 'VR' THEN 5083
        ELSE 0
    END AS visit_concept_id,
    TRY_TO_DATE(e.resource_data:period:start::VARCHAR) AS visit_start_date,
    TRY_TO_TIMESTAMP_NTZ(e.resource_data:period:start::VARCHAR) AS visit_start_datetime,
    COALESCE(
        TRY_TO_DATE(e.resource_data:period:"end"::VARCHAR),
        TRY_TO_DATE(e.resource_data:period:start::VARCHAR)
    ) AS visit_end_date,
    COALESCE(
        TRY_TO_TIMESTAMP_NTZ(e.resource_data:period:"end"::VARCHAR),
        TRY_TO_TIMESTAMP_NTZ(e.resource_data:period:start::VARCHAR)
    ) AS visit_end_datetime,
    44818518 AS visit_type_concept_id,
    NULL AS provider_id,
    NULL AS care_site_id,
    COALESCE(e.resource_data:class:code::VARCHAR, e.resource_data:"class"::VARCHAR) AS visit_source_value,
    0 AS visit_source_concept_id,
    0 AS admitted_from_concept_id,
    NULL AS admitted_from_source_value,
    0 AS discharged_to_concept_id,
    NULL AS discharged_to_source_value,
    NULL AS preceding_visit_occurrence_id,
    e.resource_id AS _source_resource_id,
    'Encounter' AS _source_resource_type
FROM encounter_data e
WHERE e.rn = 1
  AND e.resource_data:subject:reference IS NOT NULL;

-- ============================================================================
-- SECTION 7: OMOP CDM v5.4 — DOMAIN-ROUTED CLINICAL TABLES
-- All tables source from fhir_coded_resources, routed by omop_domain
-- ============================================================================

-- CONDITION_OCCURRENCE — domain = 'Condition'
CREATE OR REPLACE DYNAMIC TABLE condition_occurrence
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, condition_start_date)
    COMMENT = 'OMOP CDM v5.4 — Condition occurrences (domain-routed, any FHIR resource)'
AS
SELECT
    ABS(HASH(cr.resource_id || '-' || COALESCE(cr.source_code, 'none'))) AS condition_occurrence_id,
    ABS(HASH(cr.patient_reference_id)) AS person_id,
    cr.standard_concept_id AS condition_concept_id,
    cr.clinical_datetime::DATE AS condition_start_date,
    cr.clinical_datetime AS condition_start_datetime,
    TRY_TO_DATE(cr.resource_data:abatementDateTime::VARCHAR) AS condition_end_date,
    TRY_TO_TIMESTAMP_NTZ(cr.resource_data:abatementDateTime::VARCHAR) AS condition_end_datetime,
    32817 AS condition_type_concept_id,
    0 AS condition_status_concept_id,
    NULL AS stop_reason,
    NULL AS provider_id,
    ABS(HASH(cr.encounter_reference_id)) AS visit_occurrence_id,
    NULL AS visit_detail_id,
    cr.source_code AS condition_source_value,
    cr.source_display AS condition_source_value_name,
    cr.source_concept_id AS condition_source_concept_id,
    cr.resource_data:clinicalStatus:coding[0]:code::VARCHAR AS condition_status_source_value,
    cr.resource_id AS _source_resource_id,
    cr.resource_type AS _source_resource_type
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources cr
WHERE cr.omop_domain = 'Condition'
  AND cr.patient_reference_id IS NOT NULL;

-- MEASUREMENT — domain = 'Measurement'
CREATE OR REPLACE DYNAMIC TABLE measurement
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, measurement_date)
    COMMENT = 'OMOP CDM v5.4 — Measurements (domain-routed, any FHIR resource)'
AS
SELECT
    ABS(HASH(cr.resource_id || '-' || COALESCE(cr.source_code, 'none'))) AS measurement_id,
    ABS(HASH(cr.patient_reference_id)) AS person_id,
    cr.standard_concept_id AS measurement_concept_id,
    cr.clinical_datetime::DATE AS measurement_date,
    cr.clinical_datetime AS measurement_datetime,
    NULL AS measurement_time,
    32856 AS measurement_type_concept_id,
    0 AS operator_concept_id,
    cr.value_as_number,
    0 AS value_as_concept_id,
    0 AS unit_concept_id,
    TRY_TO_NUMBER(cr.resource_data:referenceRange[0]:low:value::VARCHAR) AS range_low,
    TRY_TO_NUMBER(cr.resource_data:referenceRange[0]:high:value::VARCHAR) AS range_high,
    NULL AS provider_id,
    ABS(HASH(cr.encounter_reference_id)) AS visit_occurrence_id,
    NULL AS visit_detail_id,
    cr.source_code AS measurement_source_value,
    cr.source_display AS measurement_source_value_name,
    cr.source_concept_id AS measurement_source_concept_id,
    cr.unit_source_value,
    0 AS unit_source_concept_id,
    cr.resource_data:valueQuantity:value::VARCHAR AS value_source_value,
    NULL AS measurement_event_id,
    0 AS meas_event_field_concept_id,
    cr.resource_id AS _source_resource_id,
    cr.resource_type AS _source_resource_type
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources cr
WHERE cr.omop_domain = 'Measurement'
  AND cr.patient_reference_id IS NOT NULL;

-- OBSERVATION — domain = 'Observation'
CREATE OR REPLACE DYNAMIC TABLE observation
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, observation_date)
    COMMENT = 'OMOP CDM v5.4 — Observations (domain-routed, any FHIR resource)'
AS
SELECT
    ABS(HASH(cr.resource_id || '-' || COALESCE(cr.source_code, 'none'))) AS observation_id,
    ABS(HASH(cr.patient_reference_id)) AS person_id,
    cr.standard_concept_id AS observation_concept_id,
    cr.clinical_datetime::DATE AS observation_date,
    cr.clinical_datetime AS observation_datetime,
    32817 AS observation_type_concept_id,
    cr.value_as_number,
    cr.value_as_string,
    0 AS value_as_concept_id,
    0 AS qualifier_concept_id,
    0 AS unit_concept_id,
    NULL AS provider_id,
    ABS(HASH(cr.encounter_reference_id)) AS visit_occurrence_id,
    NULL AS visit_detail_id,
    cr.source_code AS observation_source_value,
    cr.source_display AS observation_source_value_name,
    cr.source_concept_id AS observation_source_concept_id,
    cr.unit_source_value,
    NULL AS qualifier_source_value,
    NULL AS value_source_value,
    NULL AS observation_event_id,
    0 AS obs_event_field_concept_id,
    cr.resource_id AS _source_resource_id,
    cr.resource_type AS _source_resource_type
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources cr
WHERE cr.omop_domain = 'Observation'
  AND cr.patient_reference_id IS NOT NULL;

-- DRUG_EXPOSURE — domain = 'Drug'
CREATE OR REPLACE DYNAMIC TABLE drug_exposure
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, drug_exposure_start_date)
    COMMENT = 'OMOP CDM v5.4 — Drug exposures (domain-routed, any FHIR resource)'
AS
SELECT
    ABS(HASH(cr.resource_id || '-' || COALESCE(cr.source_code, 'none'))) AS drug_exposure_id,
    ABS(HASH(cr.patient_reference_id)) AS person_id,
    cr.standard_concept_id AS drug_concept_id,
    cr.clinical_datetime::DATE AS drug_exposure_start_date,
    cr.clinical_datetime AS drug_exposure_start_datetime,
    NULL AS drug_exposure_end_date,
    NULL AS drug_exposure_end_datetime,
    NULL AS verbatim_end_date,
    CASE cr.resource_type
        WHEN 'Immunization' THEN 32818
        WHEN 'MedicationDispense' THEN 38000177
        ELSE 32838
    END AS drug_type_concept_id,
    NULL AS stop_reason,
    NULL AS refills,
    TRY_TO_NUMBER(cr.resource_data:dispenseRequest:quantity:value::VARCHAR) AS quantity,
    TRY_TO_NUMBER(cr.resource_data:dispenseRequest:expectedSupplyDuration:value::VARCHAR) AS days_supply,
    NULL AS sig,
    0 AS route_concept_id,
    cr.resource_data:lotNumber::VARCHAR AS lot_number,
    NULL AS provider_id,
    ABS(HASH(cr.encounter_reference_id)) AS visit_occurrence_id,
    NULL AS visit_detail_id,
    cr.source_code AS drug_source_value,
    cr.source_display AS drug_source_value_name,
    cr.source_concept_id AS drug_source_concept_id,
    NULL AS route_source_value,
    NULL AS dose_unit_source_value,
    cr.resource_id AS _source_resource_id,
    cr.resource_type AS _source_resource_type
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources cr
WHERE cr.omop_domain = 'Drug'
  AND cr.patient_reference_id IS NOT NULL;

-- PROCEDURE_OCCURRENCE — domain = 'Procedure'
CREATE OR REPLACE DYNAMIC TABLE procedure_occurrence
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, procedure_date)
    COMMENT = 'OMOP CDM v5.4 — Procedures (domain-routed, any FHIR resource)'
AS
SELECT
    ABS(HASH(cr.resource_id || '-' || COALESCE(cr.source_code, 'none'))) AS procedure_occurrence_id,
    ABS(HASH(cr.patient_reference_id)) AS person_id,
    cr.standard_concept_id AS procedure_concept_id,
    cr.clinical_datetime::DATE AS procedure_date,
    cr.clinical_datetime AS procedure_datetime,
    NULL AS procedure_end_date,
    NULL AS procedure_end_datetime,
    32817 AS procedure_type_concept_id,
    0 AS modifier_concept_id,
    NULL AS quantity,
    NULL AS provider_id,
    ABS(HASH(cr.encounter_reference_id)) AS visit_occurrence_id,
    NULL AS visit_detail_id,
    cr.source_code AS procedure_source_value,
    cr.source_display AS procedure_source_value_name,
    cr.source_concept_id AS procedure_source_concept_id,
    NULL AS modifier_source_value,
    cr.resource_id AS _source_resource_id,
    cr.resource_type AS _source_resource_type
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources cr
WHERE cr.omop_domain = 'Procedure'
  AND cr.patient_reference_id IS NOT NULL;

-- DEVICE_EXPOSURE — domain = 'Device'
CREATE OR REPLACE DYNAMIC TABLE device_exposure
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id, device_exposure_start_date)
    COMMENT = 'OMOP CDM v5.4 — Device exposures (domain-routed)'
AS
SELECT
    ABS(HASH(cr.resource_id || '-' || COALESCE(cr.source_code, 'none'))) AS device_exposure_id,
    ABS(HASH(cr.patient_reference_id)) AS person_id,
    cr.standard_concept_id AS device_concept_id,
    cr.clinical_datetime::DATE AS device_exposure_start_date,
    cr.clinical_datetime AS device_exposure_start_datetime,
    NULL AS device_exposure_end_date,
    NULL AS device_exposure_end_datetime,
    32817 AS device_type_concept_id,
    NULL AS unique_device_id,
    NULL AS production_id,
    NULL AS quantity,
    NULL AS provider_id,
    ABS(HASH(cr.encounter_reference_id)) AS visit_occurrence_id,
    NULL AS visit_detail_id,
    cr.source_code AS device_source_value,
    cr.source_concept_id AS device_source_concept_id,
    NULL AS unit_concept_id,
    NULL AS unit_source_value,
    0 AS unit_source_concept_id,
    cr.resource_id AS _source_resource_id,
    cr.resource_type AS _source_resource_type
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources cr
WHERE cr.omop_domain = 'Device'
  AND cr.patient_reference_id IS NOT NULL;

-- DEATH — from FHIR Patient.deceasedDateTime
CREATE OR REPLACE DYNAMIC TABLE death
    TARGET_LAG = '1 hour'
    WAREHOUSE = FHIR_ETL_WH
    CLUSTER BY (person_id)
    COMMENT = 'OMOP CDM v5.4 — Death records from Patient.deceasedDateTime'
AS
SELECT
    ABS(HASH(r.resource_id)) AS person_id,
    TRY_TO_DATE(r.resource_data:deceasedDateTime::VARCHAR) AS death_date,
    TRY_TO_TIMESTAMP_NTZ(r.resource_data:deceasedDateTime::VARCHAR) AS death_datetime,
    32817 AS death_type_concept_id,
    0 AS cause_concept_id,
    NULL AS cause_source_value,
    0 AS cause_source_concept_id,
    r.resource_id AS _source_resource_id
FROM FHIR_TO_OMOP.PIPELINE.fhir_raw r
WHERE r.resource_type = 'Patient'
  AND (
      r.resource_data:deceasedDateTime IS NOT NULL
      OR r.resource_data:deceasedBoolean::BOOLEAN = TRUE
  )
QUALIFY ROW_NUMBER() OVER (PARTITION BY r.resource_id ORDER BY r.loaded_at DESC) = 1;

-- ============================================================================
-- SECTION 8: CATCH-ALL STAGING FOR UNMAPPED RESOURCES
-- ============================================================================

USE SCHEMA FHIR_TO_OMOP.DQ;

CREATE OR REPLACE DYNAMIC TABLE unmapped_resources
    TARGET_LAG = '1 day'
    WAREHOUSE = FHIR_ETL_WH
    COMMENT = 'Resources not routed to any OMOP CDM table — available for future mapping'
AS
SELECT
    r.resource_type,
    r.resource_id,
    r.resource_data,
    r.bundle_id,
    r.source_file,
    r.loaded_at
FROM FHIR_TO_OMOP.PIPELINE.fhir_raw r
LEFT JOIN FHIR_TO_OMOP.VOCABULARY.fhir_resource_default_domain dd
    ON r.resource_type = dd.fhir_resource_type
WHERE r.resource_type NOT IN ('Patient', 'Encounter')
  AND dd.fhir_resource_type IS NULL;

-- ============================================================================
-- SECTION 9: DATA QUALITY & MONITORING VIEWS
-- ============================================================================

CREATE OR REPLACE VIEW FHIR_TO_OMOP.DQ.v_etl_row_counts AS
SELECT 'fhir_raw' AS table_name, COUNT(*) AS row_count FROM FHIR_TO_OMOP.PIPELINE.fhir_raw
UNION ALL SELECT 'person', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.person
UNION ALL SELECT 'visit_occurrence', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.visit_occurrence
UNION ALL SELECT 'condition_occurrence', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.condition_occurrence
UNION ALL SELECT 'measurement', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.measurement
UNION ALL SELECT 'observation', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.observation
UNION ALL SELECT 'drug_exposure', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.drug_exposure
UNION ALL SELECT 'procedure_occurrence', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.procedure_occurrence
UNION ALL SELECT 'device_exposure', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.device_exposure
UNION ALL SELECT 'death', COUNT(*) FROM FHIR_TO_OMOP.OMOP_CDM.death
UNION ALL SELECT 'unmapped_resources', COUNT(*) FROM FHIR_TO_OMOP.DQ.unmapped_resources;

CREATE OR REPLACE VIEW FHIR_TO_OMOP.DQ.v_concept_mapping_coverage AS
SELECT 'CONDITION' AS domain, COUNT(*) AS total,
    SUM(CASE WHEN condition_concept_id > 0 THEN 1 ELSE 0 END) AS mapped,
    ROUND(100.0 * SUM(CASE WHEN condition_concept_id > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1) AS pct_mapped
FROM FHIR_TO_OMOP.OMOP_CDM.condition_occurrence
UNION ALL
SELECT 'MEASUREMENT', COUNT(*),
    SUM(CASE WHEN measurement_concept_id > 0 THEN 1 ELSE 0 END),
    ROUND(100.0 * SUM(CASE WHEN measurement_concept_id > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1)
FROM FHIR_TO_OMOP.OMOP_CDM.measurement
UNION ALL
SELECT 'OBSERVATION', COUNT(*),
    SUM(CASE WHEN observation_concept_id > 0 THEN 1 ELSE 0 END),
    ROUND(100.0 * SUM(CASE WHEN observation_concept_id > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1)
FROM FHIR_TO_OMOP.OMOP_CDM.observation
UNION ALL
SELECT 'DRUG', COUNT(*),
    SUM(CASE WHEN drug_concept_id > 0 THEN 1 ELSE 0 END),
    ROUND(100.0 * SUM(CASE WHEN drug_concept_id > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1)
FROM FHIR_TO_OMOP.OMOP_CDM.drug_exposure
UNION ALL
SELECT 'PROCEDURE', COUNT(*),
    SUM(CASE WHEN procedure_concept_id > 0 THEN 1 ELSE 0 END),
    ROUND(100.0 * SUM(CASE WHEN procedure_concept_id > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1)
FROM FHIR_TO_OMOP.OMOP_CDM.procedure_occurrence
UNION ALL
SELECT 'DEVICE', COUNT(*),
    SUM(CASE WHEN device_concept_id > 0 THEN 1 ELSE 0 END),
    ROUND(100.0 * SUM(CASE WHEN device_concept_id > 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1)
FROM FHIR_TO_OMOP.OMOP_CDM.device_exposure;

CREATE OR REPLACE VIEW FHIR_TO_OMOP.DQ.v_unmapped_codes AS
SELECT omop_domain, source_code, source_display, resolved_vocabulary_id, resource_type, COUNT(*) AS cnt
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources
WHERE standard_concept_id = 0
  AND source_code IS NOT NULL
GROUP BY 1, 2, 3, 4, 5
ORDER BY cnt DESC;

CREATE OR REPLACE VIEW FHIR_TO_OMOP.DQ.v_resource_type_distribution AS
SELECT resource_type, COUNT(*) AS cnt
FROM FHIR_TO_OMOP.PIPELINE.fhir_raw
GROUP BY resource_type
ORDER BY cnt DESC;

CREATE OR REPLACE VIEW FHIR_TO_OMOP.DQ.v_domain_routing_summary AS
SELECT omop_domain, resource_type, COUNT(*) AS cnt
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources
GROUP BY 1, 2
ORDER BY cnt DESC;

CREATE OR REPLACE VIEW FHIR_TO_OMOP.VOCABULARY.v_vocabulary_status AS
SELECT 'concept' AS table_name, COUNT(*) AS row_count FROM FHIR_TO_OMOP.VOCABULARY.concept
UNION ALL SELECT 'vocabulary', COUNT(*) FROM FHIR_TO_OMOP.VOCABULARY.vocabulary
UNION ALL SELECT 'concept_relationship', COUNT(*) FROM FHIR_TO_OMOP.VOCABULARY.concept_relationship
UNION ALL SELECT 'concept_ancestor', COUNT(*) FROM FHIR_TO_OMOP.VOCABULARY.concept_ancestor;

/*
 * ============================================================================
 * USAGE NOTES
 * ============================================================================
 *
 * ARCHITECTURE: Vocabulary-Driven Domain Routing
 * - The vocabulary domain_id determines which OMOP table a record goes to
 * - NOT the FHIR resource type (a FHIR Observation can route to MEASUREMENT,
 *   OBSERVATION, or CONDITION depending on the code's domain)
 * - Two-hop standard concept mapping: source_code → source_concept → Maps to → standard_concept
 *
 * VOCABULARY IS OPTIONAL:
 * - Without vocabulary: fhir_resource_default_domain table provides fallback routing
 * - concept_id fields will be 0 for unmapped codes
 * - Source codes always preserved in *_source_value columns
 *
 * ADDING NEW FHIR RESOURCES:
 * - If the vocabulary covers the resource's codes: automatic routing, no code changes
 * - If not: INSERT into fhir_resource_default_domain for fallback routing
 *
 * MONITORING:
 * - DQ.v_etl_row_counts: Row counts across all pipeline layers
 * - DQ.v_concept_mapping_coverage: Mapping coverage percentage per domain
 * - DQ.v_unmapped_codes: Codes missing vocabulary mappings
 * - DQ.v_domain_routing_summary: How resources are routed across domains
 * - DQ.unmapped_resources: FHIR resources not routed to any OMOP table
 * ============================================================================
 */
