/*
 * Vocabulary Loading Script for OMOP CDM
 * Load OHDSI Athena vocabulary files into Snowflake
 * 
 * Prerequisites:
 * 1. Download vocabulary files from https://athena.ohdsi.org/
 * 2. Place CSV files in a local directory
 * 3. Update file paths below
 */

USE SCHEMA FHIR_TO_OMOP.VOCABULARY;

-- Create stage for vocabulary files
CREATE OR REPLACE STAGE vocab_stage
    FILE_FORMAT = (
        TYPE = CSV
        SKIP_HEADER = 1
        FIELD_OPTIONALLY_ENCLOSED_BY = '"'
        NULL_IF = ('', 'NULL')
        EMPTY_FIELD_AS_NULL = TRUE
    );

-- Upload vocabulary files (run from SnowSQL or Snowsight)
-- PUT file:///path/to/vocabulary/*.csv @vocab_stage;

-- ============================================================================
-- VOCABULARY TABLE DEFINITIONS
-- ============================================================================

CREATE OR REPLACE TABLE vocabulary (
    vocabulary_id VARCHAR(20) NOT NULL,
    vocabulary_name VARCHAR(255) NOT NULL,
    vocabulary_reference VARCHAR(255),
    vocabulary_version VARCHAR(255),
    vocabulary_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 - Vocabulary metadata';

CREATE OR REPLACE TABLE domain (
    domain_id VARCHAR(20) NOT NULL,
    domain_name VARCHAR(255) NOT NULL,
    domain_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 - Domain definitions';

CREATE OR REPLACE TABLE concept_class (
    concept_class_id VARCHAR(20) NOT NULL,
    concept_class_name VARCHAR(255) NOT NULL,
    concept_class_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 - Concept class definitions';

CREATE OR REPLACE TABLE relationship (
    relationship_id VARCHAR(20) NOT NULL,
    relationship_name VARCHAR(255) NOT NULL,
    is_hierarchical VARCHAR(1) NOT NULL,
    defines_ancestry VARCHAR(1) NOT NULL,
    reverse_relationship_id VARCHAR(20) NOT NULL,
    relationship_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 - Relationship types';

CREATE OR REPLACE TABLE concept (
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
CLUSTER BY (vocabulary_id, domain_id)
COMMENT = 'OMOP CDM v5.4 - Standard vocabulary concepts from Athena';

CREATE OR REPLACE TABLE concept_relationship (
    concept_id_1 NUMBER(38,0) NOT NULL,
    concept_id_2 NUMBER(38,0) NOT NULL,
    relationship_id VARCHAR(20) NOT NULL,
    valid_start_date DATE NOT NULL,
    valid_end_date DATE NOT NULL,
    invalid_reason VARCHAR(1)
)
CLUSTER BY (relationship_id, concept_id_1)
COMMENT = 'OMOP CDM v5.4 - Relationships between concepts';

CREATE OR REPLACE TABLE concept_ancestor (
    ancestor_concept_id NUMBER(38,0) NOT NULL,
    descendant_concept_id NUMBER(38,0) NOT NULL,
    min_levels_of_separation NUMBER(38,0) NOT NULL,
    max_levels_of_separation NUMBER(38,0) NOT NULL
)
CLUSTER BY (ancestor_concept_id)
COMMENT = 'OMOP CDM v5.4 - Concept ancestry hierarchy';

CREATE OR REPLACE TABLE concept_synonym (
    concept_id NUMBER(38,0) NOT NULL,
    concept_synonym_name VARCHAR(1000) NOT NULL,
    language_concept_id NUMBER(38,0) NOT NULL
)
COMMENT = 'OMOP CDM v5.4 - Concept synonyms';

CREATE OR REPLACE TABLE drug_strength (
    drug_concept_id NUMBER(38,0) NOT NULL,
    ingredient_concept_id NUMBER(38,0) NOT NULL,
    amount_value FLOAT,
    amount_unit_concept_id NUMBER(38,0),
    numerator_value FLOAT,
    numerator_unit_concept_id NUMBER(38,0),
    denominator_value FLOAT,
    denominator_unit_concept_id NUMBER(38,0),
    box_size NUMBER(38,0),
    valid_start_date DATE NOT NULL,
    valid_end_date DATE NOT NULL,
    invalid_reason VARCHAR(1)
)
COMMENT = 'OMOP CDM v5.4 - Drug strength information';

-- ============================================================================
-- LOAD VOCABULARY DATA
-- ============================================================================

COPY INTO vocabulary FROM @vocab_stage/VOCABULARY.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO domain FROM @vocab_stage/DOMAIN.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO concept_class FROM @vocab_stage/CONCEPT_CLASS.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO relationship FROM @vocab_stage/RELATIONSHIP.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO concept FROM @vocab_stage/CONCEPT.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO concept_relationship FROM @vocab_stage/CONCEPT_RELATIONSHIP.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO concept_ancestor FROM @vocab_stage/CONCEPT_ANCESTOR.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO concept_synonym FROM @vocab_stage/CONCEPT_SYNONYM.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

COPY INTO drug_strength FROM @vocab_stage/DRUG_STRENGTH.csv
    FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
    ON_ERROR = 'CONTINUE';

-- ============================================================================
-- VERIFY LOAD
-- ============================================================================

SELECT 'vocabulary' AS table_name, COUNT(*) AS row_count FROM vocabulary
UNION ALL SELECT 'domain', COUNT(*) FROM domain
UNION ALL SELECT 'concept_class', COUNT(*) FROM concept_class
UNION ALL SELECT 'relationship', COUNT(*) FROM relationship
UNION ALL SELECT 'concept', COUNT(*) FROM concept
UNION ALL SELECT 'concept_relationship', COUNT(*) FROM concept_relationship
UNION ALL SELECT 'concept_ancestor', COUNT(*) FROM concept_ancestor
UNION ALL SELECT 'concept_synonym', COUNT(*) FROM concept_synonym
UNION ALL SELECT 'drug_strength', COUNT(*) FROM drug_strength
ORDER BY table_name;

-- ============================================================================
-- OPTIONAL: SEARCH OPTIMIZATION FOR CONCEPT LOOKUPS
-- ============================================================================

-- Enable Search Optimization Service for fast concept lookups
-- This incurs additional storage costs but improves point lookup performance

-- ALTER TABLE concept ADD SEARCH OPTIMIZATION 
--     ON EQUALITY(concept_id, concept_code, vocabulary_id);

-- ALTER TABLE concept_relationship ADD SEARCH OPTIMIZATION
--     ON EQUALITY(concept_id_1, concept_id_2, relationship_id);
