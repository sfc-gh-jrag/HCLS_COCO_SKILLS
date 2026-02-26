# FHIR to OMOP Pipeline — Architecture Deep Dive

Detailed walkthrough of every section in `scripts/snowflake_fhir_to_omop.sql`, explaining **what** each component does, **why** it exists, and **how** the pipeline scales to handle any FHIR resource type.

## The Core Challenge

FHIR and OMOP are fundamentally different data models:

- **FHIR** is document-oriented. Data arrives as JSON bundles containing nested resources (Patient, Encounter, Observation, Condition, MedicationRequest, etc.). Each resource is self-describing — it carries its own codes, references, and structure. There are 140+ resource types.

- **OMOP CDM** is relational/analytical. It has fixed target tables (`person`, `condition_occurrence`, `measurement`, `drug_exposure`, etc.) where records are classified by standardized vocabulary concepts. A record's destination table is determined by the **vocabulary domain** of its code — not by which FHIR resource it came from.

**Key insight:** A FHIR `Observation` might be a Measurement, a Condition, or an Observation in OMOP — depending on its code. You cannot hardcode "FHIR Observation → OMOP observation table." The vocabulary must decide.

---

## Section 1: Database & Schema Setup

Creates 4 schemas mirroring the pipeline tiers:

| Schema | Purpose |
|---|---|
| `PIPELINE` | Raw ingestion + code resolution (the "engine room") |
| `OMOP_CDM` | Final OMOP v5.4 tables (what analysts query) |
| `VOCABULARY` | OHDSI Athena vocabulary tables (the "Rosetta Stone") |
| `DQ` | Data quality monitoring + unmapped resource catch-all |

Separating schemas gives clean access control — data engineers work in PIPELINE, analysts query OMOP_CDM, vocabulary managers maintain VOCABULARY.

---

## Section 2: Universal Entry-Level Ingestion

Takes any FHIR bundle JSON and explodes it into one row per resource in `fhir_raw`.

A FHIR bundle looks like:
```json
{
  "resourceType": "Bundle",
  "id": "bundle-123",
  "entry": [
    {"resource": {"resourceType": "Patient", "id": "abc", ...}},
    {"resource": {"resourceType": "Condition", "id": "def", ...}},
    {"resource": {"resourceType": "Observation", "id": "ghi", ...}}
  ]
}
```

### Two-Step Load Process

Snowflake's `COPY INTO` only supports simple `SELECT $1, $2, ...` from stage — no `LATERAL FLATTEN`, no joins, no complex subqueries. The workaround:

1. **COPY INTO** a temporary table — loads the entire bundle as one VARIANT row
2. **INSERT INTO ... SELECT** with `LATERAL FLATTEN(input => raw_data:entry)` — explodes the `entry` array into individual rows

Each row in `fhir_raw` gets: `bundle_id`, `resource_type`, `resource_id`, `resource_data` (full VARIANT JSON), `source_file`, `loaded_at`.

### How It Scales

This is resource-type-agnostic. Whether the bundle has 10 resources or 10 million, whether it contains Patient, Observation, ImagingStudy, or any of the 140+ FHIR types — they all land in the same table. The `resource_type` column and the `CLUSTER BY (resource_type, loaded_at)` enable efficient downstream filtering.

### The `urn:uuid:` Handling

Synthea (and other systems) generate `fullUrl: "urn:uuid:4acd333b..."` but sometimes omit `resource.id`. The load command uses `COALESCE(entry.value:resource:id, REPLACE(fullUrl, 'urn:uuid:', ''))` to ensure every resource gets a clean UUID.

---

## Section 3: Vocabulary Infrastructure

Sets up two critical mapping layers.

### Layer A: OHDSI Athena Vocabulary Tables

These are the standard OMOP vocabulary tables — `concept`, `concept_relationship`, `vocabulary`, `concept_ancestor`, etc. They come from [Athena](https://athena.ohdsi.org/) and contain millions of rows mapping codes across terminologies.

The key table is `concept`:
```
concept_id | concept_code | vocabulary_id | domain_id    | standard_concept
-----------|-------------|---------------|-------------|------------------
    312327 | 49436004    | SNOMED        | Condition   | S
  36714927 | J06.9       | ICD10CM       | Condition   | NULL
```

- `concept_code` = the actual code string (e.g., SNOMED code `49436004`)
- `vocabulary_id` = which terminology it belongs to (`SNOMED`, `LOINC`, `RxNorm`, etc.)
- `domain_id` = which OMOP table this code belongs to (`Condition`, `Measurement`, `Drug`, etc.)
- `standard_concept = 'S'` = this is the canonical/standard version of this concept

### Layer B: `fhir_code_system_map`

The Rosetta Stone between FHIR and OMOP. FHIR uses URIs for code systems; OMOP uses short vocabulary IDs:

| FHIR `system` URI | OMOP `vocabulary_id` |
|---|---|
| `http://snomed.info/sct` | SNOMED |
| `http://loinc.org` | LOINC |
| `http://www.nlm.nih.gov/research/umls/rxnorm` | RxNorm |
| `http://hl7.org/fhir/sid/icd-10-cm` | ICD10CM |
| `http://hl7.org/fhir/sid/cvx` | CVX |

When a FHIR Condition has `code.coding[0].system = "http://snomed.info/sct"`, this table tells us to look up the code in OMOP's `vocabulary_id = 'SNOMED'`.

### Layer C: `fhir_resource_default_domain`

The fallback when vocabulary isn't loaded. It hardcodes: "if we see a FHIR Condition resource, default it to OMOP domain 'Condition'." This lets the pipeline run even without Athena vocabulary — you just won't get standard concept mapping.

---

## Section 4: The Two-Hop Mapping — `fhir_coded_resources` VIEW

**This is the heart of the pipeline.** It takes every non-Patient, non-Encounter resource and resolves its codes through the vocabulary.

### Step 1: Flatten Codes Out of the JSON (CTE `flattened`)

Every FHIR clinical resource carries its codes in a nested array. But different resources store codes in different places:

| FHIR Resource | Code Location |
|---|---|
| Condition | `code.coding[]` |
| Observation | `code.coding[]` |
| MedicationRequest | `medicationCodeableConcept.coding[]` |
| Immunization | `vaccineCode.coding[]` |

The `COALESCE(r.resource_data:code:coding, r.resource_data:medicationCodeableConcept:coding, r.resource_data:vaccineCode:coding, ARRAY_CONSTRUCT())` handles all these locations universally. `LATERAL FLATTEN(..., OUTER => TRUE)` ensures resources with no codes still produce a row (they'll have NULL code fields).

This CTE also extracts:
- **`patient_reference_id`** — who this event is about (strips `urn:uuid:` prefix)
- **`encounter_reference_id`** — which visit this happened during
- **`clinical_datetime`** — when it happened (tries 8 different FHIR date fields via COALESCE)
- **`value_as_number` / `value_as_string`** — the result value (for Observations/Measurements)

### Step 2: Two-Hop Vocabulary Lookup

For each flattened code, two JOINs resolve it to a standard concept:

```
Hop 1: source_code + vocabulary_id → source_concept (concept table)
Hop 2: source_concept → "Maps to" → standard_concept (concept_relationship + concept)
```

#### Concrete Example

A FHIR Condition with `code.coding[0] = {system: "http://hl7.org/fhir/sid/icd-10-cm", code: "J06.9"}`:

**Hop 1 — Find the source concept:**
```
fhir_code_system_map: "http://hl7.org/fhir/sid/icd-10-cm" → omop_vocabulary_id = 'ICD10CM'
concept: concept_code = 'J06.9' AND vocabulary_id = 'ICD10CM'
  → concept_id = 36714927, domain_id = 'Condition'
```

**Hop 2 — Find the standard concept:**
```
concept_relationship: concept_id_1 = 36714927 AND relationship_id = 'Maps to'
  → concept_id_2 = 312327
concept: concept_id = 312327 AND standard_concept = 'S'
  → SNOMED 49436004, domain_id = 'Condition'
```

**Why two hops?** OMOP requires that all analytical queries use standard concepts (typically SNOMED for conditions, LOINC for measurements, RxNorm for drugs). But source data arrives in ICD-10, CPT, NDC, etc. The two-hop pattern:
1. Finds the source code in its own vocabulary
2. Follows the "Maps to" relationship to find the equivalent standard concept

This is critical for interoperability — two hospitals using ICD-10 and SNOMED respectively will both end up with the same standard `concept_id`, enabling cross-site analysis.

### The Domain Routing Decision

```sql
COALESCE(
    std_c.domain_id,        -- Priority 1: standard concept's domain
    src_c.domain_id,        -- Priority 2: source concept's domain
    dd.default_omop_domain, -- Priority 3: resource type default
    'Unmapped'              -- Priority 4: catch-all
) AS omop_domain
```

The vocabulary's `domain_id` is the authority — not the FHIR resource type. This is why a FHIR `Observation` with a LOINC code whose domain is `Measurement` correctly routes to the `measurement` table, not the `observation` table.

### How It Scales to ALL FHIR Resources

You don't need to add code for new FHIR resource types:
1. If the vocabulary covers the codes → the vocabulary's `domain_id` routes automatically
2. If not → `fhir_resource_default_domain` fallback routes it
3. If neither → it goes to `unmapped_resources` (Section 8)

The only resource types that get special handling are `Patient` (→ `person`) and `Encounter` (→ `visit_occurrence`), because they have unique structures.

---

## Section 5: PERSON Dynamic Table

Maps FHIR `Patient` resources to OMOP `person`. Resource-specific because Patient has a unique structure:

- **Demographics:** `gender`, `birthDate` → `gender_concept_id`, `year_of_birth`
- **US Core Extensions:** Race and ethnicity are buried in FHIR extensions (nested JSON arrays), not top-level fields
- **Identifiers:** SSN extracted from the `identifier[]` array

### Dynamic Table Compatibility

The CTE pattern extracts each nested array separately (`patient_race`, `patient_ethnicity`, `patient_identifiers`) using `LATERAL FLATTEN` in comma-join syntax, then `LEFT JOIN`s them back. This ensures patients without race/ethnicity/SSN still appear (with NULLs) while remaining compatible with Dynamic Table restrictions (no `OUTER => TRUE`, no correlated subqueries).

`person_id = ABS(HASH(resource_id))` — deterministic numeric ID from the FHIR UUID. This is the foreign key that links person to all clinical tables.

---

## Section 6: VISIT_OCCURRENCE Dynamic Table

Maps FHIR `Encounter` resources to OMOP `visit_occurrence`. Resource-specific because:

- Visit type mapping: FHIR `class.code` (AMB, IMP, EMER, etc.) → OMOP concept IDs (9202, 9201, 9203)
- Period extraction: `period.start` / `period.end`
- The `REPLACE(..., 'urn:uuid:', '')` ensures `person_id` matches the PERSON table

---

## Section 7: Domain-Routed Clinical Tables

Six Dynamic Tables + one death table, each filtering `fhir_coded_resources` by `omop_domain`:

| Dynamic Table | Filter | Typical FHIR Sources |
|---|---|---|
| `condition_occurrence` | `omop_domain = 'Condition'` | Condition, Observation (if domain=Condition) |
| `measurement` | `omop_domain = 'Measurement'` | Observation (lab/vitals), DiagnosticReport |
| `observation` | `omop_domain = 'Observation'` | Observation (social-history/survey), AllergyIntolerance |
| `drug_exposure` | `omop_domain = 'Drug'` | MedicationRequest, Immunization, MedicationDispense |
| `procedure_occurrence` | `omop_domain = 'Procedure'` | Procedure, ServiceRequest |
| `device_exposure` | `omop_domain = 'Device'` | Device |
| `death` | N/A (reads `fhir_raw` directly) | Patient.deceasedDateTime |

These tables don't care which FHIR resource type produced the row — they only care about the vocabulary-determined domain. A single FHIR Observation could produce rows in `measurement` OR `observation` OR `condition_occurrence` depending on its LOINC/SNOMED code.

---

## Section 8: Catch-All for Unmapped Resources

Any resource type not in `Patient`, `Encounter`, or `fhir_resource_default_domain` lands in `DQ.unmapped_resources`. This is the "inbox" for new FHIR resource types that need mapping rules.

---

## Section 9: Data Quality Monitoring

Five monitoring views:

| View | Purpose |
|---|---|
| `v_etl_row_counts` | Row counts across all tables (quick health check) |
| `v_concept_mapping_coverage` | What % of records have `concept_id > 0` per domain |
| `v_unmapped_codes` | Which source codes didn't map to standard concepts |
| `v_resource_type_distribution` | What FHIR resource types are in the data |
| `v_domain_routing_summary` | How resources got routed across domains |

---

## Scalability Summary

| Scenario | How the Pipeline Handles It |
|---|---|
| New FHIR resource types | No code changes if vocabulary covers the codes. Add a row to `fhir_resource_default_domain` for fallback. |
| New code systems | Add a row to `fhir_code_system_map`. The two-hop lookup handles the rest. |
| Volume growth | Dynamic Tables with `TARGET_LAG` auto-refresh. `CLUSTER BY` on `person_id` + date columns optimizes queries. |
| Incremental loads | New bundles inserted into `fhir_raw` propagate through the Dynamic Table DAG within the target lag window. |
| Multiple data sources | All bundles land in the same `fhir_raw` table regardless of source. `source_file` column tracks provenance. |

---

## Known Snowflake Compatibility Considerations

These patterns caused errors during initial testing and are documented for future reference:

| Pattern | Issue | Resolution |
|---|---|---|
| `LATERAL FLATTEN(..., OUTER => TRUE)` on left side of `LEFT JOIN` | Snowflake error: "Lateral View cannot be on the left side of join" | Move LATERAL FLATTEN into a CTE, then LEFT JOIN vocabulary tables against the CTE |
| `TRY_TO_DATE()` on `TIMESTAMP_NTZ` column | `TRY_CAST` cannot convert `TIMESTAMP_NTZ` to `DATE` | Use `::DATE` cast instead |
| `COPY INTO` with `LATERAL FLATTEN` in subquery | Only simple `SELECT $1, $2, ...` supported | Two-step: COPY INTO temp table, then INSERT INTO with LATERAL FLATTEN |
| `SPLIT_PART(reference, '/', -1)` on `urn:uuid:` references | Returns full `urn:uuid:...` string (no `/` delimiter in URN format) | Wrap with `REPLACE(..., 'urn:uuid:', '')` |
| `LATERAL FLATTEN(..., OUTER => TRUE)` in Dynamic Table definitions | Not supported in Dynamic Tables | Use CTE with inner LATERAL FLATTEN + LEFT JOIN back |
| `FILE_FORMAT = format_name` in CREATE STAGE | May not resolve in session context | Use `FILE_FORMAT = (FORMAT_NAME = 'format_name')` |
