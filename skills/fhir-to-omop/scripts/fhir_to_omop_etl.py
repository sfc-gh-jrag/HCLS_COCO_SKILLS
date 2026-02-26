#!/usr/bin/env python3
"""
⚠️  ALPHA / EXPERIMENTAL — NOT PRODUCTION READY

This script is a REFERENCE IMPLEMENTATION for learning and prototyping only.
It has NOT been validated for clinical, regulatory, or production use.
Do NOT use with real patient data without independent validation.
Expect breaking changes, incomplete mappings, and unhandled edge cases.

FHIR to OMOP ETL Pipeline — Python Orchestration Script
Snowflake-optimized ETL for transforming FHIR R4 resources to OMOP CDM v5.4

Architecture: Vocabulary-Driven Domain Routing
- Tier 1: Entry-level ingestion (one FHIR resource per row)
- Tier 2: fhir_coded_resources view (two-hop standard concept mapping)
- Tier 3: Domain-routed Dynamic Tables
- Tier 4: Catch-all staging + DQ monitoring
"""

import os
import json
import glob
import hashlib
import tempfile
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Any, Optional

import snowflake.connector
from snowflake.connector import SnowflakeConnection


class FHIRToOMOPPipeline:

    def __init__(self, connection_name: str = None):
        self.connection_name = connection_name or os.getenv("SNOWFLAKE_CONNECTION_NAME", "default_connection_name")
        self.conn: Optional[SnowflakeConnection] = None
        self.database = "FHIR_TO_OMOP"

    def connect(self) -> SnowflakeConnection:
        if self.conn is None:
            self.conn = snowflake.connector.connect(
                connection_name=self.connection_name
            )
        return self.conn

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None

    def execute_sql(self, sql: str, params: tuple = None) -> List[Dict]:
        conn = self.connect()
        cursor = conn.cursor()
        try:
            if params:
                cursor.execute(sql, params)
            else:
                cursor.execute(sql)
            if cursor.description:
                columns = [col[0] for col in cursor.description]
                return [dict(zip(columns, row)) for row in cursor.fetchall()]
            return []
        finally:
            cursor.close()

    def setup_infrastructure(self):
        print("Setting up Snowflake infrastructure...")

        statements = [
            "CREATE DATABASE IF NOT EXISTS FHIR_TO_OMOP",
            "CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.PIPELINE",
            "CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.OMOP_CDM",
            "CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.VOCABULARY",
            "CREATE SCHEMA IF NOT EXISTS FHIR_TO_OMOP.DQ",
            """CREATE OR REPLACE FILE FORMAT FHIR_TO_OMOP.PIPELINE.json_format
                TYPE = JSON STRIP_OUTER_ARRAY = FALSE COMPRESSION = AUTO""",
            """CREATE OR REPLACE STAGE FHIR_TO_OMOP.PIPELINE.fhir_stage
                FILE_FORMAT = FHIR_TO_OMOP.PIPELINE.json_format""",
            """CREATE TABLE IF NOT EXISTS FHIR_TO_OMOP.PIPELINE.fhir_raw (
                bundle_id VARCHAR(100),
                resource_type VARCHAR(100),
                resource_id VARCHAR(200),
                resource_data VARIANT,
                source_file VARCHAR(500),
                loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
            ) CLUSTER BY (resource_type, loaded_at)""",
        ]

        for stmt in statements:
            self.execute_sql(stmt)

        print("Infrastructure setup complete.")

    def parse_fhir_bundle(self, file_path: str) -> Dict[str, Any]:
        with open(file_path, 'r') as f:
            bundle = json.load(f)

        if bundle.get('resourceType') != 'Bundle':
            raise ValueError(f"Expected FHIR Bundle, got {bundle.get('resourceType')}")

        resource_counts = {}
        for entry in bundle.get('entry', []):
            resource = entry.get('resource', {})
            resource_type = resource.get('resourceType', 'Unknown')
            resource_counts[resource_type] = resource_counts.get(resource_type, 0) + 1

        return {
            'bundle_id': bundle.get('id', hashlib.md5(file_path.encode()).hexdigest()[:36]),
            'bundle_type': bundle.get('type', 'collection'),
            'entry_count': len(bundle.get('entry', [])),
            'resource_counts': resource_counts,
            'file_path': file_path
        }

    def analyze_fhir_files(self, input_path: str) -> List[Dict]:
        print(f"Analyzing FHIR files in: {input_path}")

        if os.path.isfile(input_path):
            files = [input_path]
        else:
            files = glob.glob(os.path.join(input_path, '**/*.json'), recursive=True)

        results = []
        for file_path in files:
            try:
                analysis = self.parse_fhir_bundle(file_path)
                results.append(analysis)
                print(f"  {os.path.basename(file_path)}: {analysis['entry_count']} entries")
            except Exception as e:
                print(f"  ERROR parsing {file_path}: {e}")

        return results

    def load_fhir_entries(self, file_path: str) -> int:
        """Load FHIR bundle via stage-based PUT + COPY INTO (batch ingestion)."""
        with open(file_path, 'r') as f:
            bundle = json.load(f)

        entries = bundle.get('entry', [])
        if not entries:
            return 0

        tmp_fd, tmp_path = tempfile.mkstemp(suffix='.json')
        try:
            with os.fdopen(tmp_fd, 'w') as tmp_f:
                json.dump(bundle, tmp_f)

            self.execute_sql(
                f"PUT 'file://{tmp_path}' @FHIR_TO_OMOP.PIPELINE.fhir_stage AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
            )
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

        staged_filename = os.path.basename(tmp_path)

        self.execute_sql("""
            CREATE TEMPORARY TABLE IF NOT EXISTS FHIR_TO_OMOP.PIPELINE.fhir_bundle_staging (
                raw_data VARIANT,
                source_file VARCHAR(500)
            )
        """)
        self.execute_sql("TRUNCATE TABLE FHIR_TO_OMOP.PIPELINE.fhir_bundle_staging")

        self.execute_sql(f"""
            COPY INTO FHIR_TO_OMOP.PIPELINE.fhir_bundle_staging (raw_data, source_file)
            FROM (
                SELECT $1, METADATA$FILENAME
                FROM @FHIR_TO_OMOP.PIPELINE.fhir_stage/{staged_filename}
            )
            FILE_FORMAT = (TYPE = JSON)
            ON_ERROR = 'CONTINUE'
        """)

        result = self.execute_sql(f"""
            INSERT INTO FHIR_TO_OMOP.PIPELINE.fhir_raw
                (bundle_id, resource_type, resource_id, resource_data, source_file)
            SELECT
                b.raw_data:id::VARCHAR,
                entry.value:resource:resourceType::VARCHAR,
                COALESCE(
                    entry.value:resource:id::VARCHAR,
                    REPLACE(entry.value:fullUrl::VARCHAR, 'urn:uuid:', '')
                ),
                entry.value:resource,
                '{os.path.basename(file_path)}'
            FROM FHIR_TO_OMOP.PIPELINE.fhir_bundle_staging b,
                 LATERAL FLATTEN(input => b.raw_data:entry) entry
        """)

        try:
            self.execute_sql(f"REMOVE @FHIR_TO_OMOP.PIPELINE.fhir_stage/{staged_filename}")
        except Exception:
            pass

        loaded = len(entries)
        return loaded

    def load_fhir_files(self, input_path: str) -> Dict[str, int]:
        print(f"Loading FHIR files from: {input_path}")

        if os.path.isfile(input_path):
            files = [input_path]
        else:
            files = glob.glob(os.path.join(input_path, '**/*.json'), recursive=True)

        stats = {'files_loaded': 0, 'entries_loaded': 0, 'errors': 0}

        for file_path in files:
            try:
                entries = self.load_fhir_entries(file_path)
                stats['files_loaded'] += 1
                stats['entries_loaded'] += entries
                print(f"  Loaded: {os.path.basename(file_path)} ({entries} entries)")
            except Exception as e:
                stats['errors'] += 1
                print(f"  ERROR loading {file_path}: {e}")

        return stats

    def refresh_dynamic_tables(self):
        print("Triggering Dynamic Table refreshes...")

        dynamic_tables = [
            "FHIR_TO_OMOP.OMOP_CDM.person",
            "FHIR_TO_OMOP.OMOP_CDM.visit_occurrence",
            "FHIR_TO_OMOP.OMOP_CDM.condition_occurrence",
            "FHIR_TO_OMOP.OMOP_CDM.measurement",
            "FHIR_TO_OMOP.OMOP_CDM.observation",
            "FHIR_TO_OMOP.OMOP_CDM.drug_exposure",
            "FHIR_TO_OMOP.OMOP_CDM.procedure_occurrence",
            "FHIR_TO_OMOP.OMOP_CDM.device_exposure",
            "FHIR_TO_OMOP.OMOP_CDM.death",
            "FHIR_TO_OMOP.DQ.unmapped_resources",
        ]

        for table in dynamic_tables:
            try:
                self.execute_sql(f"ALTER DYNAMIC TABLE {table} REFRESH")
                print(f"  Refreshed: {table}")
            except Exception as e:
                print(f"  WARNING: Could not refresh {table}: {e}")

    def get_etl_quality_report(self) -> List[Dict]:
        print("Generating ETL quality report...")

        report_sql = """
        SELECT * FROM FHIR_TO_OMOP.DQ.v_etl_row_counts ORDER BY table_name
        """
        return self.execute_sql(report_sql)

    def get_mapping_coverage(self) -> List[Dict]:
        return self.execute_sql("SELECT * FROM FHIR_TO_OMOP.DQ.v_concept_mapping_coverage")

    def get_domain_routing_summary(self) -> List[Dict]:
        return self.execute_sql("SELECT * FROM FHIR_TO_OMOP.DQ.v_domain_routing_summary")

    def get_resource_type_distribution(self) -> List[Dict]:
        return self.execute_sql("SELECT * FROM FHIR_TO_OMOP.DQ.v_resource_type_distribution")

    def get_unmapped_codes(self, limit: int = 50) -> List[Dict]:
        return self.execute_sql(f"SELECT * FROM FHIR_TO_OMOP.DQ.v_unmapped_codes LIMIT {limit}")

    def run_full_pipeline(self, input_path: str):
        print("=" * 60)
        print("FHIR to OMOP ETL Pipeline — Vocabulary-Driven Domain Routing")
        print("=" * 60)

        self.setup_infrastructure()

        print("\n" + "-" * 40)
        analysis = self.analyze_fhir_files(input_path)

        total_resources = {}
        for a in analysis:
            for rt, count in a['resource_counts'].items():
                total_resources[rt] = total_resources.get(rt, 0) + count

        print(f"\nTotal files: {len(analysis)}")
        print("Resource distribution:")
        for rt, count in sorted(total_resources.items(), key=lambda x: -x[1]):
            print(f"  {rt}: {count}")

        print("\n" + "-" * 40)
        stats = self.load_fhir_files(input_path)
        print(f"\nLoad summary:")
        print(f"  Files loaded: {stats['files_loaded']}")
        print(f"  Entries loaded: {stats['entries_loaded']}")
        print(f"  Errors: {stats['errors']}")

        print("\n" + "-" * 40)
        self.refresh_dynamic_tables()

        print("\n" + "-" * 40)
        report = self.get_etl_quality_report()
        print("\nETL Row Counts:")
        print("-" * 50)
        print(f"{'Table':<35} {'Rows':>10}")
        print("-" * 50)
        for row in report:
            print(f"{row['TABLE_NAME']:<35} {row['ROW_COUNT']:>10,}")

        print("\n" + "-" * 40)
        coverage = self.get_mapping_coverage()
        if coverage:
            print("\nConcept Mapping Coverage:")
            print("-" * 50)
            print(f"{'Domain':<20} {'Total':>8} {'Mapped':>8} {'%':>6}")
            print("-" * 50)
            for row in coverage:
                print(f"{row['DOMAIN']:<20} {row['TOTAL']:>8,} {row['MAPPED']:>8,} {row.get('PCT_MAPPED', 0):>5.1f}%")

        print("\n" + "=" * 60)
        print("Pipeline completed successfully!")
        print("=" * 60)


def main():
    import argparse

    parser = argparse.ArgumentParser(
        description='FHIR to OMOP ETL Pipeline — Vocabulary-Driven Domain Routing'
    )
    parser.add_argument('input_path', help='Path to FHIR bundle file or directory')
    parser.add_argument(
        '--connection',
        default=os.getenv('SNOWFLAKE_CONNECTION_NAME', 'default_connection_name'),
        help='Snowflake connection name'
    )
    parser.add_argument('--analyze-only', action='store_true', help='Only analyze files, do not load')
    parser.add_argument('--refresh-only', action='store_true', help='Only refresh dynamic tables')
    parser.add_argument('--report-only', action='store_true', help='Only generate quality report')
    parser.add_argument('--coverage', action='store_true', help='Show concept mapping coverage')
    parser.add_argument('--unmapped', action='store_true', help='Show unmapped codes')

    args = parser.parse_args()

    pipeline = FHIRToOMOPPipeline(connection_name=args.connection)

    try:
        if args.analyze_only:
            analysis = pipeline.analyze_fhir_files(args.input_path)
            print(json.dumps(analysis, indent=2, default=str))
        elif args.refresh_only:
            pipeline.refresh_dynamic_tables()
        elif args.report_only:
            report = pipeline.get_etl_quality_report()
            print(json.dumps(report, indent=2))
        elif args.coverage:
            coverage = pipeline.get_mapping_coverage()
            print(json.dumps(coverage, indent=2))
        elif args.unmapped:
            codes = pipeline.get_unmapped_codes()
            print(json.dumps(codes, indent=2))
        else:
            pipeline.run_full_pipeline(args.input_path)
    finally:
        pipeline.close()


if __name__ == '__main__':
    main()
