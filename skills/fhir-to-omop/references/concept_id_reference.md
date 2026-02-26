# Common OMOP Concept ID Reference

Quick reference for commonly used OMOP concept IDs in FHIR to OMOP transformations.

## Gender Concepts

| Concept Name | concept_id | concept_code | vocabulary_id |
|--------------|------------|--------------|---------------|
| MALE | 8507 | M | Gender |
| FEMALE | 8532 | F | Gender |
| Other | 8521 | -- | Gender |
| Unknown | 8551 | -- | Gender |
| No matching concept | 0 | -- | -- |

## Visit Type Concepts

| Concept Name | concept_id | Description |
|--------------|------------|-------------|
| Inpatient Visit | 9201 | Hospital admission |
| Outpatient Visit | 9202 | Clinic/office visit |
| Emergency Room Visit | 9203 | ER visit |
| Emergency Room and Inpatient Visit | 262 | ER leading to admission |
| Long Term Care Visit | 42898160 | Nursing home, etc. |
| Home Visit | 581476 | Home healthcare |
| Telehealth | 5083 | Virtual visit |

## Visit Type (Type) Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| Visit derived from EHR record | 44818518 | Default for EHR-sourced visits |
| Visit derived from encounter on claim | 44818517 | Claims data |

## Condition Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| EHR | 32817 | Electronic Health Record |
| EHR Chief Complaint | 32862 | Chief complaint |
| EHR Episode Entry | 32824 | Episode of care |
| Claim | 32020 | Insurance claim |
| Referral record | 32840 | Referral |

## Drug Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| EHR prescription | 32838 | Prescription from EHR |
| EHR medication list | 32833 | Medication list |
| EHR dispensing record | 38000177 | Dispensed medication |
| Claim | 32020 | Insurance claim |
| Claim-derived (Immunization) | 32818 | Administered immunization |
| Physician administered drug | 38000179 | Administered drug |

## Measurement Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| Lab result | 32856 | Laboratory test result |
| From physical examination | 32857 | Vital signs, physical exam |
| Patient reported value | 32865 | Self-reported |
| EHR | 32817 | Generic EHR source |

## Observation Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| EHR | 32817 | Electronic Health Record |
| Survey | 32879 | Patient survey |
| Case Report Form | 32809 | Clinical trial CRF |

## Procedure Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| EHR | 32817 | Electronic Health Record |
| Primary Procedure | 44786630 | Primary surgical procedure |
| Secondary Procedure | 44786631 | Secondary procedure |

## Device Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| EHR | 32817 | Electronic Health Record |
| Patient Self-Reported Device | 32879 | Self-reported |

## Death Type Concepts

| Concept Name | concept_id | Usage |
|--------------|------------|-------|
| EHR | 32817 | Electronic Health Record |
| Death Certificate | 32885 | Vital records |
| US Social Security Death Master File | 32886 | SSA death records |

## Race Concepts (US)

| Concept Name | concept_id |
|--------------|------------|
| White | 8527 |
| Black or African American | 8516 |
| Asian | 8515 |
| American Indian or Alaska Native | 8657 |
| Native Hawaiian or Other Pacific Islander | 8557 |
| Other Race | 8522 |
| Unknown | 0 |

## Ethnicity Concepts (US)

| Concept Name | concept_id |
|--------------|------------|
| Hispanic or Latino | 38003563 |
| Not Hispanic or Latino | 38003564 |
| Unknown | 0 |

## OMOP Domains and Target Tables

| Domain | domain_id | OMOP Table | Typical FHIR Resources |
|--------|-----------|------------|----------------------|
| Condition | Condition | CONDITION_OCCURRENCE | Condition |
| Drug | Drug | DRUG_EXPOSURE | MedicationRequest, MedicationAdministration, MedicationDispense, Immunization |
| Measurement | Measurement | MEASUREMENT | Observation (laboratory, vital-signs), DiagnosticReport |
| Observation | Observation | OBSERVATION | Observation (social-history, survey), AllergyIntolerance, CarePlan, Goal |
| Procedure | Procedure | PROCEDURE_OCCURRENCE | Procedure, ServiceRequest |
| Device | Device | DEVICE_EXPOSURE | Device |
| Visit | Visit | VISIT_OCCURRENCE | Encounter |
| Specimen | Specimen | SPECIMEN | Specimen |
| Note | Note | NOTE | DocumentReference |

## Common Vocabularies

| vocabulary_id | Name | FHIR Code System |
|---------------|------|------------------|
| SNOMED | SNOMED CT | `http://snomed.info/sct` |
| LOINC | LOINC | `http://loinc.org` |
| RxNorm | RxNorm | `http://www.nlm.nih.gov/research/umls/rxnorm` |
| ICD10CM | ICD-10-CM | `http://hl7.org/fhir/sid/icd-10-cm` |
| ICD10PCS | ICD-10-PCS | `http://www.cms.gov/Medicare/Coding/ICD10` |
| CPT4 | CPT | `http://www.ama-assn.org/go/cpt` |
| HCPCS | HCPCS | `https://www.cms.gov/Medicare/Coding/HCPCSReleaseCodeSets` |
| NDC | National Drug Code | `http://hl7.org/fhir/sid/ndc` |
| CVX | CVX Vaccines | `http://hl7.org/fhir/sid/cvx` |

## SQL Helper: Two-Hop Standard Concept Mapping

```sql
SELECT
    c1.concept_id AS source_concept_id,
    c1.concept_code AS source_code,
    c1.vocabulary_id AS source_vocab,
    c2.concept_id AS standard_concept_id,
    c2.concept_name AS standard_concept_name,
    c2.domain_id AS standard_domain,
    c2.vocabulary_id AS standard_vocab
FROM FHIR_TO_OMOP.VOCABULARY.concept c1
JOIN FHIR_TO_OMOP.VOCABULARY.concept_relationship cr
    ON c1.concept_id = cr.concept_id_1
    AND cr.relationship_id = 'Maps to'
    AND cr.invalid_reason IS NULL
JOIN FHIR_TO_OMOP.VOCABULARY.concept c2
    ON cr.concept_id_2 = c2.concept_id
    AND c2.standard_concept = 'S'
    AND c2.invalid_reason IS NULL
WHERE c1.vocabulary_id = 'ICD10CM'
  AND c1.concept_code = 'J06.9';
```

## SQL Helper: Find Standard Concept for Any Code

```sql
SELECT concept_id, concept_name, domain_id, vocabulary_id, standard_concept
FROM FHIR_TO_OMOP.VOCABULARY.concept
WHERE vocabulary_id = 'SNOMED'
  AND concept_code = '386661006'
  AND standard_concept = 'S';
```

## SQL Helper: Verify Domain Routing

```sql
SELECT omop_domain, resource_type, COUNT(*) AS cnt
FROM FHIR_TO_OMOP.PIPELINE.fhir_coded_resources
GROUP BY 1, 2
ORDER BY cnt DESC;
```
