from __future__ import annotations
from typing import Sequence, Optional, Union
from datetime import datetime, timezone
from itertools import combinations
import asyncio

from loguru import logger
from prefect import task
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.neo4j_client import Neo4jClient, Neo4jAsyncDriverManager


# Constants
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')


# -------- Helper Functions --------
def unique_pairs(user_ids: Sequence[str]) -> set[tuple[str, str]]:
    """
    Return unordered unique 2-combinations as sorted tuples (a,b) with a < b.
    Normalize & dedupe inputs.
    """
    # Normalize: strip whitespace, convert to lowercase, filter out empty/None
    normalized = set()
    for uid in user_ids:
        if uid:  # Skip None/empty
            cleaned = str(uid).strip()
            if cleaned:  # Skip whitespace-only
                normalized.add(cleaned)
    
    # Generate unique pairs
    pairs = set()
    for a, b in combinations(sorted(normalized), 2):
        pairs.add((a, b))
    
    return pairs


async def get_connected_users(user_id: str, neo4j: Neo4jAsyncDriverManager) -> set[str]:
    """
    Return uuids of users connected from `user_id`.
    Follows the pattern from the reference application.
    """
    async with Neo4jClient(driver=neo4j) as client:
        query = """
            MATCH (a:User {uuid: $user_uuid})-[c:CONNECTION]->(b:User)
            RETURN b.uuid AS connected_user_uuid
            ORDER BY c.startDate DESC
        """
        
        async def query_connected_users(tx):
            result = await tx.run(query, user_uuid=user_id)
            return await result.data()
        
        data = await client.query(query_connected_users)
        
        return {
            item["connected_user_uuid"]
            for item in data
            if item["connected_user_uuid"] != user_id
        }


async def ensure_mutual_connection(
    a: str, 
    b: str, 
    neo4j: Neo4jAsyncDriverManager, 
    source: str,
    now_iso: Optional[str] = None
) -> None:
    """
    MERGE a->b and b->a CONNECTION relationships; set startDate only on creation.
    Keep idempotent; do not overwrite existing timestamps.
    """
    if now_iso is None:
        now_iso = datetime.now(timezone.utc).isoformat()
    
    async with Neo4jClient(driver=neo4j) as client:
        query = """
            MERGE (u1:User {uuid: $a})
            MERGE (u2:User {uuid: $b})
            MERGE (u1)-[r1:CONNECTION]->(u2)
              ON CREATE SET r1.startDate = $now, r1.source = $source
            MERGE (u2)-[r2:CONNECTION]->(u1)
              ON CREATE SET r2.startDate = $now, r2.source = $source
        """
        
        async def write_connection(tx):
            return await tx.run(query, a=a, b=b, now=now_iso, source=source)
        
        await client.write(write_connection)


# -------- Prefect Tasks --------
@task(name="fetch_projects", retries=3, retry_delay_seconds=5)
def fetch_projects(
    project_id: Optional[Union[str, list[str]]] = None,
    only_active: bool = True,
    limit: Optional[int] = None
) -> list[dict]:
    """Fetch projects from MongoDB."""
    logger.info("Fetching projects from MongoDB...")
    
    with MongoDBClientManager() as client:
        Projects = client["v1"]["projects"]
        
        # Build filter
        filter_query = {}

        # Handle single project_id or list of project_ids
        if project_id is not None:
            if isinstance(project_id, str):
                filter_query["_id"] = project_id
            elif isinstance(project_id, list) and len(project_id) > 0:
                filter_query["_id"] = {"$in": project_id}

        if only_active:
            filter_query["isActive"] = True
            filter_query["isQA"] = False
        
        # Build projection - only get what we need
        projection = {
            "_id": 1,
            "team.metadata.assignedUserIds": 1,
            "isActive": 1,
            "title": 1
        }
        
        # Execute query
        cursor = Projects.find(filter_query, projection)
        if limit:
            cursor = cursor.limit(limit)
        
        projects = list(cursor)
        logger.success(f"Fetched {len(projects)} projects")
        return projects


@task(name="build_pairs_from_projects")
def build_pairs_from_projects(projects: list[dict]) -> list[tuple[str, str, str]]:
    """Extract user pairs from projects with source label."""
    logger.info("Building user pairs from projects...")
    
    pairs_with_source = []
    
    for project in projects:
        # Extract assigned users
        team = project.get("team", {})
        metadata = team.get("metadata", {})
        assigned_users = metadata.get("assignedUserIds", [])
        
        if isinstance(assigned_users, list) and len(assigned_users) > 1:
            # Generate pairs for this project
            project_pairs = unique_pairs(assigned_users)
            for pair in project_pairs:
                pairs_with_source.append((pair[0], pair[1], "project"))
    
    logger.success(f"Generated {len(pairs_with_source)} pairs from projects")
    return pairs_with_source


@task(name="write_pairs", retries=3, retry_delay_seconds=10)
async def write_pairs(
    pairs_with_source: list[tuple[str, str, str]],
    dry_run: bool,
    chunk_size: int,
    max_concurrency: int,
) -> dict:
    """Write connection pairs to Neo4j."""
    logger.info(f"Processing {len(pairs_with_source)} pairs (dry_run={dry_run})")
    
    if not pairs_with_source:
        return {"pairs_written": 0, "pairs_skipped": 0}
    
    if dry_run:
        # Log sample pairs
        sample_size = min(10, len(pairs_with_source))
        logger.info(f"DRY RUN: Would write {len(pairs_with_source)} pairs")
        logger.info(f"Sample pairs: {pairs_with_source[:sample_size]}")
        return {"pairs_written": 0, "pairs_skipped": len(pairs_with_source)}
    
    # Dedupe pairs by (a,b) keeping first source
    seen = set()
    unique_pairs_list = []
    for a, b, source in pairs_with_source:
        key = (min(a, b), max(a, b))
        if key not in seen:
            seen.add(key)
            unique_pairs_list.append((a, b, source))
    
    # Connect to Neo4j and build cache of existing connections
    async with Neo4jAsyncDriverManager() as neo4j:
        # Build cache of connected users
        cache = {}
        all_users = set()
        for a, b, _ in unique_pairs_list:
            all_users.add(a)
            all_users.add(b)
        
        logger.info(f"Building connection cache for {len(all_users)} users...")
        for user_id in all_users:
            cache[user_id] = await get_connected_users(user_id, neo4j)
        
        # Filter out already connected pairs
        pairs_to_write = []
        pairs_skipped = 0
        
        for a, b, source in unique_pairs_list:
            # Check if connection already exists in both directions
            if b not in cache.get(a, set()) or a not in cache.get(b, set()):
                pairs_to_write.append((a, b, source))
            else:
                pairs_skipped += 1
        
        logger.info(f"Found {len(pairs_to_write)} new pairs to write, {pairs_skipped} already connected")
        
        # Write in chunks with concurrency control
        pairs_written = 0
        semaphore = asyncio.Semaphore(max_concurrency)
        
        async def write_connection(a: str, b: str, source: str):
            async with semaphore:
                await ensure_mutual_connection(a, b, neo4j, source)
                return 1
        
        # Process in chunks
        for i in range(0, len(pairs_to_write), chunk_size):
            chunk = pairs_to_write[i:i + chunk_size]
            tasks = [write_connection(a, b, source) for a, b, source in chunk]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Count successful writes
            for result in results:
                if isinstance(result, int):
                    pairs_written += result
                else:
                    logger.error(f"Error writing connection: {result}")
        
        logger.success(f"Wrote {pairs_written} new connections")
        return {"pairs_written": pairs_written, "pairs_skipped": pairs_skipped}


# -------- Main Flow --------
@flow(name="sync_projects_networks", timeout_seconds=600, retries=1, retry_delay_seconds=60)
def sync_projects_networks(
    project_id: Optional[Union[str, list[str]]] = None,
    dry_run: bool = False,
    chunk_size: int = 200,
    max_concurrency: int = 8,
    limit: Optional[int] = None,
    only_active_projects: bool = True,
):
    """
    Synchronize Neo4j connections based on shared projects.
    
    This flow ensures that members who share a project are mutually
    connected in Neo4j. Connections are created idempotently using MERGE.
    
    Parameters:
    - project_id: Specific project ID(s) to process. Can be a single string or list of strings.
                  If None, processes all projects.
    - dry_run: If True, only log what would be done without writing
    - chunk_size: Number of pairs to write per transaction
    - max_concurrency: Maximum concurrent Neo4j writes
    - limit: Maximum documents to process (for testing)
    - only_active_projects: Only process active, non-QA projects
    
    Can be triggered via API with query parameters:
    - Single project: ?project_id=<id>
    - Multiple projects: ?project_id=<id1>&project_id=<id2>
    """
    logger.info(f"Starting sync_projects_networks flow on {CURRENT_ENV}")
    logger.info(f"Project ID: {project_id}, dry_run: {dry_run}, chunk_size: {chunk_size}")
    
    start_time = datetime.now(timezone.utc)

    # Step 1: Fetch projects
    projects = fetch_projects.submit(
        project_id=project_id,
        only_active=only_active_projects,
        limit=limit
    ).result()
    projects_scanned = len(projects)
    
    # Step 2: Build pairs from projects
    all_pairs = build_pairs_from_projects.submit(projects).result()
    
    # Step 3: Get unique users count
    unique_users = set()
    for a, b, _ in all_pairs:
        unique_users.add(a)
        unique_users.add(b)
    users_seen = len(unique_users)
    
    logger.info(f"Total pairs generated: {len(all_pairs)}")
    logger.info(f"Unique users seen: {users_seen}")
    
    # Step 4: Write connections
    write_results = asyncio.run(
        write_pairs(
            pairs_with_source=all_pairs,
            dry_run=dry_run,
            chunk_size=chunk_size,
            max_concurrency=max_concurrency,
        )
    )
    
    # Step 5: Calculate metrics
    end_time = datetime.now(timezone.utc)
    duration_seconds = (end_time - start_time).total_seconds()
    
    # Log summary
    logger.info("=" * 50)
    logger.info("FLOW SUMMARY:")
    logger.info(f"Projects scanned: {projects_scanned}")
    if project_id:
        logger.info(f"Project ID filter: {project_id}")
    logger.info(f"Users seen: {users_seen}")
    logger.info(f"Total pairs generated: {len(all_pairs)}")
    logger.info(f"Pairs already connected: {write_results['pairs_skipped']}")
    logger.info(f"New connections written: {write_results['pairs_written']}")
    logger.info(f"Duration: {duration_seconds:.2f} seconds")
    logger.info(f"Dry run: {dry_run}")
    logger.info("=" * 50)
    
    # Step 6: Save stub
    save_stub.submit(
        collection_name="network_syncs",
        source="mongodb:projects",
        target="neo4j:connections",
        source_total=projects_scanned,
        target_total=write_results['pairs_written'],
        data={
            "type": "projects",
            "project_id": project_id,
            "projects_scanned": projects_scanned,
            "users_seen": users_seen,
            "pairs_total": len(all_pairs),
            "pairs_skipped": write_results['pairs_skipped'],
            "pairs_written": write_results['pairs_written'],
            "duration_seconds": duration_seconds,
            "dry_run": dry_run,
            "parameters": {
                "chunk_size": chunk_size,
                "max_concurrency": max_concurrency,
                "only_active_projects": only_active_projects,
                "limit": limit
            }
        }
    ).result()
    
    return {
        "success": True,
        "metrics": {
            "projects_scanned": projects_scanned,
            "users_seen": users_seen,
            "pairs_written": write_results['pairs_written'],
            "duration_seconds": duration_seconds
        }
    }


def local():
    """Local testing function."""
    # Test with dry run first
    sync_projects_networks(
        project_id="ea3e5d44-75fc-463e-aee0-f998025826cd",  # Test with specific project
        dry_run=False,
        limit=10,
        chunk_size=50,
        max_concurrency=4,
        only_active_projects=False
    )


if __name__ == "__main__":
    local()