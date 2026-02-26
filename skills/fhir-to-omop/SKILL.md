---
name: fhir-to-omop
description: "[ALPHA/EXPERIMENTAL — NOT PRODUCTION READY] Reference pipeline to ingest FHIR R4 JSON bundles and transform them into OMOP CDM v5.4. Intended for learning, prototyping, and proof-of-concept only. Uses vocabulary-driven domain routing, two-hop standard concept mapping, Snowflake Dynamic Tables, entry-level ingestion, and CLUSTER BY optimization. Expect breaking changes. Triggers include FHIR to OMOP, healthcare ETL, Synthea to OMOP, clinical data transformation, OHDSI pipeline, real-world evidence, healthcare analytics, FHIR ingestion Snowflake."
---

# FHIR to OMOP ETL Pipeline — Universal Vocabulary-Driven Domain Routing

> **⚠️ ALPHA / EXPERIMENTAL — NOT PRODUCTION READY**
>
> This skill is an **early-stage reference implementation** for learning and prototyping only.
> It has **NOT** been validated for clinical, regulatory, or production use.
> Expect breaking changes, incomplete mappings, and unhandled edge cases.
> **Do NOT use this to make clinical decisions or in any production data pipeline.**

Reference pipeline for ingesting **any** FHIR R4 resource and transforming it into OMOP CDM v5.4 using **vocabulary-driven domain routing**. The OMOP vocabulary `domain_id` determines which OMOP table each record goes to — not the FHIR resource type.

## Architecture Diagram

> **Interactive visual:** [Open in Excalidraw](https://excalidraw.com/#json=POWZq6CEM3c2VYhMdpKnh,7d7J-dpU6P1K8ItwXcTx2w)

```
FHIR Bundle JSON
     │
     ▼ COPY INTO + LATERAL FLATTEN($1:entry) — entry-level ingestion
PIPELINE.fhir_raw  (one FHIR resource per row, any type)
     │
     ├── Patient ────────────────► OMOP_CDM.person
     ├── Encounter ──────────────► OMOP_CDM.visit_occurrence
     │   (deceased patients) ────► OMOP_CDM.death
     │
     ▼ (all other resources)
PIPELINE.fhir_coded_resources  (VIEW with two-hop standard concept mapping)
     │
     │  source_code → concept → concept_relationship(Maps to) → standard_concept
     │                                                              │
     │                                              standard_concept.domain_id
     │                                                              │
     ├── domain_id = 'Condition'   ──► OMOP_CDM.condition_occurrence
     ├── domain_id = 'Measurement' ──► OMOP_CDM.measurement
     ├── domain_id = 'Observation' ──► OMOP_CDM.observation
     ├── domain_id = 'Drug'        ──► OMOP_CDM.drug_exposure
     ├── domain_id = 'Procedure'   ──► OMOP_CDM.procedure_occurrence
     ├── domain_id = 'Device'      ──► OMOP_CDM.device_exposure
     └── unknown resource type     ──► DQ.unmapped_resources

Monitoring: DQ.v_etl_row_counts, DQ.v_concept_mapping_coverage, DQ.v_unmapped_codes
```

### Key Design Principles

> **For a detailed walkthrough**, see [references/pipeline_deep_dive.md](references/pipeline_deep_dive.md).
> **For large bundle handling and Snowflake feature details**, see [references/snowflake_features.md](references/snowflake_features.md).

1. **Vocabulary-driven domain routing** — A FHIR `Observation` with a LOINC code in the Measurement domain routes to `MEASUREMENT`, not `OBSERVATION`. The vocabulary determines correctness.
2. **Two-hop standard concept mapping** — Non-standard codes (ICD10CM, NDC) are mapped to standard concepts via `concept_relationship` with `relationship_id = 'Maps to'`.
3. **Entry-level ingestion** — Each FHIR resource is one row. Bundles are flattened at load time, staying well within the 128 MB VARIANT limit.
4. **Universal resource coverage** — Any FHIR resource with a `code.coding` array is automatically routed. No code changes needed to add new resource types.
5. **Fallback routing** — When vocabulary is not loaded, `fhir_resource_default_domain` provides resource-type-based defaults.

## CRITICAL: Experimental Status & Limitations

> **This skill is NOT production ready.** It is an alpha/experimental reference implementation intended solely for:
> - Learning FHIR-to-OMOP transformation patterns on Snowflake
> - Prototyping and proof-of-concept demonstrations
> - Evaluating the vocabulary-driven domain routing approach
>
> **It must NEVER be used in production, for clinical decision-making, or with real patient data without independent validation by qualified informaticists.**

### Known Limitations (Non-Exhaustive)

- Mapping coverage is incomplete — many FHIR resource types and edge cases are not handled
- `ABS(HASH(...))` for surrogate keys may produce collisions at scale
- No incremental/CDC logic — full refresh only
- No unit testing or integration test suite included
- Error handling in the Python script is minimal
- OMOP CDM conformance has NOT been validated with OHDSI tools (Achilles, DQD)
- Temporal relationships (e.g., era tables, visit detail) are not implemented

### If You Want to Use This in a Real Project

1. Treat this as a **starting point only** — not a finished solution
2. Engage OMOP/OHDSI domain experts to validate mappings
3. Build comprehensive test suites before any deployment
4. Implement proper CDC/incremental loading
5. Run OHDSI Data Quality Dashboard (DQD) and Achilles for conformance
6. Replace `ABS(HASH(...))` with deterministic, collision-resistant key generation

### Environment Guardrails

- When the skill asks for a target Snowflake connection/account, **always provide a sandbox/dev environment**
- All generated `CREATE` statements use `IF NOT EXISTS` for idempotent re-runs
- Dynamic Table `TARGET_LAG` is set to `'1 hour'` — adjust as needed for your sandbox
- **Warehouse name:** The SQL script uses a placeholder warehouse. Update `WAREHOUSE = FHIR_ETL_WH` to match your environment's warehouse before execution.

---

## Prerequisites

### OHDSI Vocabulary Tables (Optional but Recommended)

**Without vocabularies:** Pipeline works — concept_id = 0, domain routing uses `fhir_resource_default_domain` fallback, source codes preserved in `*_source_value`.

**With vocabularies:** Two-hop standard concept mapping active, vocabulary-driven domain routing, enables OHDSI tools (ATLAS, Achilles).

```sql
SELECT * FROM FHIR_TO_OMOP.VOCABULARY.v_vocabulary_status;
```

If you want to add vocabulary mappings, see [Vocabulary Setup](#vocabulary-setup-optional) below.

---

## Workflow

> **IMPORTANT:** Always run against a **Dev/QA environment** first.

### Step 1: Gather Information

**Ask** the user for:
- Snowflake connection name (Dev/QA environment)
- Path to FHIR bundle file(s) or directory
- Warehouse name to use for Dynamic Tables (default: `FHIR_ETL_WH`)
- Whether OHDSI vocabulary tables are already loaded

### Step 2: Set Up Infrastructure

```sql
CREATE DATABASE IF NOT EXISTS FHIR_TO_OMOP;
CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.PIPELINE;
CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.OMOP_CDM;
CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.VOCABULARY;
CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.DQ;

CREATE WAREHOUSE IF NOT EXISTS FHIR_ETL_WH
    WAREHOUSE_SIZE = 'MEDIUM'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;
```

**⚠️ MANDATORY STOPPING POINT**: Present the infrastructure that will be created and get user confirmation before executing.

### Step 3: Load FHIR Data (Entry-Level)

```sql
CREATE OR REPLACE STAGE FHIR_TO_OMOP.PIPELINE.fhir_stage
    FILE_FORMAT = (TYPE = JSON);

-- Upload files
-- PUT file:///path/to/fhir_bundles/*.json @FHIR_TO_OMOP.PIPELINE.fhir_stage;

-- Two-step load: bundle → temp table → flatten entries into fhir_raw
-- See scripts/snowflake_fhir_to_omop.sql Section 2 for full load command
```

**⚠️ MANDATORY STOPPING POINT**: Confirm data was loaded correctly. Run:
```sql
SELECT resource_type, COUNT(*) FROM FHIR_TO_OMOP.PIPELINE.fhir_raw GROUP BY 1 ORDER BY 2 DESC;
```
Present the resource distribution to the user before proceeding.

### Step 4: Run Full ETL Script

Update the warehouse name in `scripts/snowflake_fhir_to_omop.sql` to match the user's warehouse, then execute:

```bash
snowsql -f scripts/snowflake_fhir_to_omop.sql
```

**⚠️ MANDATORY STOPPING POINT**: This creates Dynamic Tables and views. Present the list of objects that will be created (9 Dynamic Tables + views) and confirm before executing.

### Step 5: Verify Results

```sql
SELECT * FROM FHIR_TO_OMOP.DQ.v_etl_row_counts;
SELECT * FROM FHIR_TO_OMOP.DQ.v_concept_mapping_coverage;
SELECT * FROM FHIR_TO_OMOP.DQ.v_domain_routing_summary;
SELECT * FROM FHIR_TO_OMOP.DQ.v_unmapped_codes LIMIT 20;
```

Present results to user and confirm pipeline health.

---

## Vocabulary Setup (Optional)

### Download from OHDSI Athena

1. Go to https://athena.ohdsi.org/
2. Select vocabularies: **SNOMED, LOINC, RxNorm, ICD10CM, CPT4** (required); **NDC, HCPCS, CVX, ATC** (recommended)
3. Download ZIP (~2-4 GB), extract tab-delimited CSVs

### Load Vocabularies

**⚠️ MANDATORY STOPPING POINT**: Vocabulary loading replaces existing vocabulary tables. Confirm with user before proceeding.

```bash
snowsql -f scripts/load_vocabularies.sql
```

| File | Table | Rows |
|------|-------|------|
| CONCEPT.csv | concept | ~6.3M |
| CONCEPT_RELATIONSHIP.csv | concept_relationship | ~39M |
| CONCEPT_ANCESTOR.csv | concept_ancestor | ~76M |
| CONCEPT_SYNONYM.csv | concept_synonym | ~2.7M |
| DRUG_STRENGTH.csv | drug_strength | ~3M |

---

## Schemas & Tables

| Schema | Purpose |
|--------|---------|
| `PIPELINE` | Raw FHIR ingestion, code resolution view (`fhir_coded_resources`), code system mapping |
| `OMOP_CDM` | Final OMOP CDM v5.4 clinical tables (Dynamic Tables) |
| `VOCABULARY` | OHDSI Athena vocabulary tables + FHIR code system mapping |
| `DQ` | Data quality monitoring views and unmapped resource staging |

| OMOP Table | Source | Type |
|------------|--------|------|
| `person` | Patient resources | Dynamic Table |
| `visit_occurrence` | Encounter resources | Dynamic Table |
| `condition_occurrence` | domain_id = 'Condition' | Dynamic Table |
| `measurement` | domain_id = 'Measurement' | Dynamic Table |
| `observation` | domain_id = 'Observation' | Dynamic Table |
| `drug_exposure` | domain_id = 'Drug' | Dynamic Table |
| `procedure_occurrence` | domain_id = 'Procedure' | Dynamic Table |
| `device_exposure` | domain_id = 'Device' | Dynamic Table |
| `death` | Patient.deceasedDateTime | Dynamic Table |

## FHIR Code System Mapping

| FHIR Code System | OMOP Vocabulary |
|------------------|-----------------|
| `http://snomed.info/sct` | SNOMED |
| `http://loinc.org` | LOINC |
| `http://www.nlm.nih.gov/research/umls/rxnorm` | RxNorm |
| `http://hl7.org/fhir/sid/icd-10-cm` | ICD10CM |
| `http://www.ama-assn.org/go/cpt` | CPT4 |
| `http://www.cms.gov/Medicare/Coding/HCPCSReleaseCodeSets` | HCPCS |
| `http://hl7.org/fhir/sid/ndc` | NDC |
| `http://hl7.org/fhir/sid/cvx` | CVX |

OID-based URIs are also mapped in `VOCABULARY.fhir_code_system_map`.

---

## Tools

### Script: snowflake_fhir_to_omop.sql

**Description**: Complete DDL + domain-routed transformation SQL for the entire pipeline.

**Usage:**
```bash
snowsql -f <SKILL_DIR>/scripts/snowflake_fhir_to_omop.sql
```

**Before running:** Update `WAREHOUSE = FHIR_ETL_WH` to match target environment warehouse.

### Script: fhir_to_omop_etl.py

**Description**: Python ETL orchestration — analyzes FHIR files, loads data, triggers Dynamic Table refreshes, generates quality reports.

**Usage:**
```bash
uv run --project <SKILL_DIR> python <SKILL_DIR>/scripts/fhir_to_omop_etl.py <input_path> [options]
```

**Arguments:**
- `input_path`: Path to FHIR bundle file or directory (positional, required)
- `--connection`: Snowflake connection name (default: `$SNOWFLAKE_CONNECTION_NAME`)
- `--analyze-only`: Only analyze files, do not load
- `--refresh-only`: Only refresh dynamic tables
- `--report-only`: Only generate quality report
- `--coverage`: Show concept mapping coverage
- `--unmapped`: Show unmapped codes

### Script: load_vocabularies.sql

**Description**: Creates vocabulary table DDL and loads OHDSI Athena CSV files from stage.

**Usage:**
```bash
snowsql -f <SKILL_DIR>/scripts/load_vocabularies.sql
```

---

## Stopping Points

- ✋ **Step 1**: Gather user inputs (connection, paths, warehouse name)
- ✋ **Step 2**: Confirm infrastructure creation before executing DDL
- ✋ **Step 3**: Verify FHIR data load (resource distribution) before proceeding
- ✋ **Step 4**: Confirm Dynamic Table creation before running full ETL
- ✋ **Step 5**: Present verification results
- ✋ **Vocabulary Setup**: Confirm before replacing vocabulary tables

**Resume rule:** Upon user approval, proceed directly to next step without re-asking.

---

## Best Practices

- **Data Lineage**: Every OMOP table includes `_source_resource_id` and `_source_resource_type`
- **Missing Codes**: Default concept_id = 0; source preserved in `*_source_value`
- **Date Handling**: `TRY_TO_TIMESTAMP_NTZ` for null-safe parsing, `TIMESTAMP_NTZ` for no timezone ambiguity
- **TARGET_LAG**: Real-time `'1 minute'`, near real-time `'15 minutes'`, batch `'1 day'`
- **New FHIR Resources**: If vocabulary covers the codes, routing is automatic. Otherwise: `INSERT INTO fhir_resource_default_domain`

---

## Troubleshooting

### All concept_ids are 0
**Cause:** Vocabulary tables not loaded. **Fix:** Follow [Vocabulary Setup](#vocabulary-setup-optional).

### Dynamic Table Refresh Failing
```sql
SELECT * FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
    NAME_PREFIX => 'FHIR_TO_OMOP.OMOP_CDM.', ERROR_ONLY => TRUE
));
```

### Dynamic Table SQL Compatibility (CRITICAL)

| Pattern | Status | Alternative |
|---------|--------|-------------|
| `LATERAL FLATTEN(..., OUTER => TRUE)` | **Not supported in DT** | CTE with inner LATERAL FLATTEN + LEFT JOIN |
| `LATERAL FLATTEN` with `ON` clause | **Not supported in DT** | Use WHERE instead of ON |
| Correlated subqueries in SELECT | **Not supported in DT** | CTE + LEFT JOIN |
| `PIVOT` / `UNPIVOT` | **Not supported in DT** | CASE expressions |

> **Note:** `OUTER => TRUE` IS used in the `fhir_coded_resources` VIEW (not a Dynamic Table). This is intentional — VIEWs support `OUTER => TRUE` while Dynamic Tables do not. If converting to a Dynamic Table, refactor using the CTE + LEFT JOIN pattern.

### Resources Not Appearing in OMOP Tables
1. Check `DQ.v_domain_routing_summary` — is the domain being routed?
2. Check `DQ.v_unmapped_codes` — is the code recognized?
3. Check `DQ.unmapped_resources` — is the resource type registered?

---

## File Structure

```
fhir-to-omop/
├── SKILL.md                              # This file
├── pyproject.toml                        # Python dependencies
├── scripts/
│   ├── snowflake_fhir_to_omop.sql       # Complete DDL + transformation SQL
│   ├── fhir_to_omop_etl.py              # Python ETL orchestration
│   └── load_vocabularies.sql            # Vocabulary loading
└── references/
    ├── pipeline_deep_dive.md            # Architecture deep dive
    ├── snowflake_features.md            # Snowflake features, large bundle handling, performance
    ├── fhir_omop_mapping.md             # Domain routing and mapping reference
    └── concept_id_reference.md          # Common OMOP concept IDs
```

## Output

- Snowflake database `FHIR_TO_OMOP` with 4 schemas
- 9 Dynamic Tables in `OMOP_CDM` schema
- Data quality monitoring views in `DQ` schema
- Version-controllable SQL and Python artifacts (reference/prototype quality)

## Additional Resources

- [OHDSI OMOP CDM Documentation](https://ohdsi.github.io/CommonDataModel/)
- [HL7 FHIR R4 Specification](https://hl7.org/fhir/R4/)
- [Snowflake Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables-intro)
- [OHDSI Athena Vocabulary Download](https://athena.ohdsi.org/)
