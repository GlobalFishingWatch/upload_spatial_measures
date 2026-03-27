#!/usr/bin/env python3
"""Create spatial measures table in BigQuery."""

import argparse
import logging
import time

from google.cloud import bigquery
from google.cloud.exceptions import NotFound
from jinja2 import Environment, FileSystemLoader

logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

TEMPLATES = Environment(loader=FileSystemLoader("assets"))


def create_table_if_not_exists(client, table_id, schema_path="assets/spatial_measures_clustered_schema.json"):
    """Create clustered table if it doesn't exist, or truncate if it does."""
    import json
    
    try:
        client.get_table(table_id)
        logger.info(f"Table {table_id} exists, truncating...")
        client.query(f"TRUNCATE TABLE `{table_id}`").result()
    except NotFound:
        logger.info(f"Creating table {table_id}...")
        with open(schema_path) as f:
            columns = json.load(f)
        schema = [
            bigquery.SchemaField(c['name'], c['type'], mode=c['mode'], description=c['description'])
            for c in columns
        ]
        table = bigquery.Table(table_id, schema=schema)
        table.clustering_fields = ["gridcode"]
        client.create_table(table)
        logger.info(f"Created table {table_id}")


def run_query(client, query, destination):
    """Run query and write results to destination table."""
    job_config = bigquery.QueryJobConfig(
        destination=destination,
        write_disposition='WRITE_TRUNCATE',
        priority=bigquery.QueryPriority.BATCH,
    )
    
    logger.info(f"Running query -> {destination}")
    job = client.query(query, job_config=job_config)
    job.result()
    logger.info(f"Query complete: {job.total_bytes_processed / 1e9:.2f} GB processed")


def main():
    parser = argparse.ArgumentParser(description='Create spatial_measures table')
    parser.add_argument('-dfp', '--dist_from_port', required=True)
    parser.add_argument('-dfs', '--dist_from_shore', required=True)
    parser.add_argument('-bth', '--bathymetry', required=True)
    parser.add_argument('-lm', '--land_mask', default='world-fishing-827.gfw_research.land_mask_100')
    parser.add_argument('-lmnw', '--land_mask_nowater', default='world-fishing-827.gfw_research.land_mask_100_nowater')
    parser.add_argument('-o', '--destination_table', required=True)
    args = parser.parse_args()

    start = time.time()
    client = bigquery.Client()

    create_table_if_not_exists(client, args.destination_table)

    query = TEMPLATES.get_template('spatial_measures_clustered.sql.j2').render(
        distance_from_shore=args.dist_from_shore,
        distance_from_port=args.dist_from_port,
        bathymetry=args.bathymetry,
        land_mask=args.land_mask,
        land_mask_nowater=args.land_mask_nowater,
    )

    run_query(client, query, args.destination_table)

    logger.info(f"Done in {(time.time() - start) / 60:.1f} minutes")


if __name__ == "__main__":
    main()