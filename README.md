# HCLS CoCo Skills

Healthcare & Life Sciences Cortex Code Skills.

## Skill Inventory

| Skill | Description | Stage | Testers | Last Updated |
|-------|-------------|-------|---------|--------------|
| [fhir-to-omop](skills/fhir-to-omop/) | FHIR R4 to OMOP CDM v5.4 pipeline with vocabulary-driven domain routing | ![draft](https://img.shields.io/badge/stage-draft-lightgrey) | 0 | 2026-02-26 |

## Maturity Stages

Skills progress through four stages based on the [cortex-code-skills contributing guidelines](https://github.com/Snowflake-Solutions/cortex-code-skills/blob/main/CONTRIBUTING.md):

| Stage | Badge | Criteria |
|-------|-------|----------|
| **draft** | ![draft](https://img.shields.io/badge/stage-draft-lightgrey) | Initial development, basic SKILL.md |
| **review** | ![review](https://img.shields.io/badge/stage-review-yellow) | Complete SKILL.md, 1+ tester |
| **staging** | ![staging](https://img.shields.io/badge/stage-staging-blue) | 3+ testers, overlap check, 1+ customer (if customer-facing) |
| **production** | ![production](https://img.shields.io/badge/stage-production-green) | 5+ testers, best practices validated, 1+ customer (if customer-facing) |

## Repository Structure

```
HCLS_COCO_SKILLS/
├── README.md
└── skills/
    └── <skill-name>/
        ├── SKILL.md              # Main skill definition
        ├── skill_evidence.yaml   # Maturity tracking & testing evidence
        ├── pyproject.toml        # Python dependencies (if applicable)
        ├── scripts/              # SQL/Python automation
        └── references/           # Supporting documentation
```

## Using a Skill

```bash
cortex skill add /path/to/HCLS_COCO_SKILLS/skills/<skill-name>
cortex skill list
```

## Adding a New Skill

1. Create a directory under `skills/`
2. Add a `SKILL.md` with frontmatter (`name`, `description` with trigger phrases)
3. Add a `skill_evidence.yaml` starting at `promotion_stage: draft`
4. Update the Skill Inventory table in this README
