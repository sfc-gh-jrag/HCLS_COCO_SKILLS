# FHIR to OMOP Mapping Reference — Vocabulary-Driven Domain Routing

This document describes how FHIR R4 resources are transformed into OMOP CDM v5.4 tables using **vocabulary-driven domain routing**. The OMOP vocabulary `domain_id` — not the FHIR resource type — determines which OMOP table receives each record.

## Architecture Overview

```
FHIR Bundle JSON
     │
     ▼ LATERAL FLATTEN($1:entry) at COPY INTO
PIPELINE.fhir_raw  (one resource per row)
     │
     ├─ Patient ────────────► OMOP_CDM.person
     ├─ Encounter ──────────► OMOP_CDM.visit_occurrence
     │
     ▼ (all other resources)
PIPELINE.fhir_coded_resources  (two-hop standard concept mapping)
     │
     ├─ domain_id = 'Condition'   ► OMOP_CDM.condition_occurrence
     ├─ domain_id = 'Measurement' ► OMOP_CDM.measurement
     ├─ domain_id = 'Observation' ► OMOP_CDM.observation
     ├─ domain_id = 'Drug'        ► OMOP_CDM.drug_exposure
     ├─ domain_id = 'Procedure'   ► OMOP_CDM.procedure_occurrence
     ├─ domain_id = 'Device'      ► OMOP_CDM.device_exposure
     └─ unrecognized resource type ► DQ.unmapped_resources
```

## Two-Hop Standard Concept Mapping

```sql
source_code ──► concept (source_concept_id)
                    │
                    ▼  concept_relationship WHERE relationship_id = 'Maps to'
               concept (standard_concept WHERE standard_concept = 'S')
                    │
                    ▼  domain_id determines target table
```

- **Source concept**: Matched via `concept_code` + `vocabulary_id` (resolved from FHIR code system URI)
- **Standard concept**: Reached via `concept_relationship` with `relationship_id = 'Maps to'`
- **Domain routing**: `standard_concept.domain_id` determines which OMOP table the record goes to

## Patient → PERSON (Direct, No Domain Routing)

| FHIR Patient Element | OMOP PERSON Column | Transformation |
|---------------------|-------------------|----------------|
| `id` | `person_source_value` | Direct copy (fallback if no SSN) |
| `identifier[us-ssn].value` | `person_source_value` | Preferred identifier |
| `birthDate` | `year_of_birth` | `YEAR(birthDate)` |
| `birthDate` | `month_of_birth` | `MONTH(birthDate)` |
| `birthDate` | `day_of_birth` | `DAY(birthDate)` |
| `gender` | `gender_concept_id` | `male`→8507, `female`→8532, `other`→8521, `unknown`→8551 |
| `deceasedDateTime` | *routes to* `DEATH` table | Separate Dynamic Table |

## Encounter → VISIT_OCCURRENCE (Direct, No Domain Routing)

| FHIR Encounter Element | OMOP VISIT_OCCURRENCE Column | Transformation |
|-----------------------|----------------------------|----------------|
| `id` | `visit_occurrence_id` | `ABS(HASH(id))` |
| `subject.reference` | `person_id` | Extract Patient ID, hash |
| `class.code` | `visit_concept_id` | See mapping below |
| `period.start` | `visit_start_date` | `TRY_TO_DATE(period.start)` |
| `period.end` | `visit_end_date` | `TRY_TO_DATE(period.end)` |

### Visit Class Mapping

| FHIR class.code | visit_concept_id | Description |
|-----------------|-----------------|-------------|
| AMB | 9202 | Outpatient Visit |
| IMP | 9201 | Inpatient Visit |
| EMER | 9203 | Emergency Room Visit |
| HH | 581476 | Home Visit |
| VR | 5083 | Telehealth |

## Domain-Routed Tables (Any FHIR Resource → domain_id)

All tables below are populated from `PIPELINE.fhir_coded_resources`, filtered by `omop_domain`.

### Condition Domain → CONDITION_OCCURRENCE

Typical sources: Condition, but also any resource whose code maps to a Condition-domain standard concept.

| Column | Source |
|--------|--------|
| `condition_concept_id` | `standard_concept_id` |
| `condition_start_date` | `clinical_datetime` (resolved from onsetDateTime, recordedDate, effectiveDateTime) |
| `condition_end_date` | `resource_data:abatementDateTime` |
| `condition_type_concept_id` | 32817 (EHR) |
| `condition_source_value` | `source_code` |
| `condition_source_concept_id` | `source_concept_id` |

### Measurement Domain → MEASUREMENT

Typical sources: Observation (laboratory, vital-signs), DiagnosticReport.

| Column | Source |
|--------|--------|
| `measurement_concept_id` | `standard_concept_id` |
| `measurement_date` | `clinical_datetime` |
| `measurement_type_concept_id` | 32856 (Lab result) |
| `value_as_number` | `resource_data:valueQuantity:value` |
| `unit_source_value` | `resource_data:valueQuantity:unit` |
| `range_low` / `range_high` | `resource_data:referenceRange[0]` |

### Observation Domain → OBSERVATION

Typical sources: Observation (social-history, survey), AllergyIntolerance, CarePlan, Goal, FamilyMemberHistory.

| Column | Source |
|--------|--------|
| `observation_concept_id` | `standard_concept_id` |
| `observation_date` | `clinical_datetime` |
| `observation_type_concept_id` | 32817 (EHR) |
| `value_as_number` | `value_as_number` |
| `value_as_string` | `value_as_string` |

### Drug Domain → DRUG_EXPOSURE

Typical sources: MedicationRequest, MedicationAdministration, MedicationDispense, Immunization, NutritionOrder.

| Column | Source |
|--------|--------|
| `drug_concept_id` | `standard_concept_id` |
| `drug_exposure_start_date` | `clinical_datetime` (authoredOn, occurrenceDateTime) |
| `drug_type_concept_id` | 32838 (EHR prescription), 32818 (Immunization), 38000177 (Dispensing) |
| `quantity` | `resource_data:dispenseRequest:quantity:value` |
| `days_supply` | `resource_data:dispenseRequest:expectedSupplyDuration:value` |

### Procedure Domain → PROCEDURE_OCCURRENCE

Typical sources: Procedure, ServiceRequest.

| Column | Source |
|--------|--------|
| `procedure_concept_id` | `standard_concept_id` |
| `procedure_date` | `clinical_datetime` (performedDateTime) |
| `procedure_type_concept_id` | 32817 (EHR) |

### Device Domain → DEVICE_EXPOSURE

Typical sources: Device.

| Column | Source |
|--------|--------|
| `device_concept_id` | `standard_concept_id` |
| `device_exposure_start_date` | `clinical_datetime` |
| `device_type_concept_id` | 32817 (EHR) |

### Death → DEATH

Source: Patient resources with `deceasedDateTime` or `deceasedBoolean = true`.

| Column | Source |
|--------|--------|
| `person_id` | `ABS(HASH(resource_id))` |
| `death_date` | `resource_data:deceasedDateTime` |
| `death_type_concept_id` | 32817 (EHR) |

## FHIR Code System → OMOP Vocabulary Mapping

| FHIR `system` URI | OMOP `vocabulary_id` |
|-------------------|---------------------|
| `http://snomed.info/sct` | SNOMED |
| `http://loinc.org` | LOINC |
| `http://www.nlm.nih.gov/research/umls/rxnorm` | RxNorm |
| `http://hl7.org/fhir/sid/icd-10-cm` | ICD10CM |
| `http://hl7.org/fhir/sid/icd-10` | ICD10 |
| `http://www.ama-assn.org/go/cpt` | CPT4 |
| `http://www.cms.gov/Medicare/Coding/HCPCSReleaseCodeSets` | HCPCS |
| `http://hl7.org/fhir/sid/ndc` | NDC |
| `http://hl7.org/fhir/sid/cvx` | CVX |

OID-based URIs (e.g., `urn:oid:2.16.840.1.113883.6.96`) are also mapped in `fhir_code_system_map`.

## Fallback Domain Routing (Without Vocabulary)

When vocabulary is not loaded, `fhir_resource_default_domain` provides resource-type-based fallback:

| FHIR Resource Type | Default OMOP Domain |
|--------------------|-------------------|
| Condition | Condition |
| Procedure | Procedure |
| MedicationRequest | Drug |
| Immunization | Drug |
| Observation | Observation |
| DiagnosticReport | Measurement |
| AllergyIntolerance | Observation |
| Device | Device |
| ServiceRequest | Procedure |
| *unregistered type* | → DQ.unmapped_resources |

## Type Concept IDs

| OMOP Table | type_concept_id | Description |
|------------|-----------------|-------------|
| CONDITION_OCCURRENCE | 32817 | EHR |
| DRUG_EXPOSURE | 32838 | EHR prescription |
| DRUG_EXPOSURE (Immunization) | 32818 | Claim-derived |
| MEASUREMENT | 32856 | Lab result |
| OBSERVATION | 32817 | EHR |
| PROCEDURE_OCCURRENCE | 32817 | EHR |
| VISIT_OCCURRENCE | 44818518 | Visit derived from EHR |
| DEVICE_EXPOSURE | 32817 | EHR |
| DEATH | 32817 | EHR |

## Snowflake Functions Used

```sql
TRY_TO_DATE(element::VARCHAR)
TRY_TO_TIMESTAMP_NTZ(element::VARCHAR)
TRY_TO_NUMBER(element::VARCHAR)
ABS(HASH(resource_id))
SPLIT_PART(subject:reference::VARCHAR, '/', -1)
LATERAL FLATTEN(input => resource_data:code:coding, OUTER => TRUE)
COALESCE(resource_data:code:coding, resource_data:medicationCodeableConcept:coding, ...)
```
