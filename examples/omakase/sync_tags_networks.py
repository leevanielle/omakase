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
@task(name="fetch_tags", retries=3, retry_delay_seconds=5)
def fetch_tags(
    tag_id: Optional[Union[str, list[str]]] = None,
    limit: Optional[int] = None
) -> list[dict]:
    """Fetch tags from MongoDB."""
    logger.info("Fetching tags from MongoDB...")
    
    with MongoDBClientManager() as client:
        Tags = client["v1"]["tags"]
        
        # Build filter
        filter_query = {}
        
        # Handle single tag_id or list of tag_ids
        if tag_id is not None:
            if isinstance(tag_id, str):
                filter_query["_id"] = tag_id
            elif isinstance(tag_id, list) and len(tag_id) > 0:
                filter_query["_id"] = {"$in": tag_id}
        
        # Build projection
        projection = {
            "_id": 1,
            "members": 1,
            "title": 1
        }
        
        # Execute query
        cursor = Tags.find(filter_query, projection)
        if limit:
            cursor = cursor.limit(limit)
        
        tags = list(cursor)
        logger.success(f"Fetched {len(tags)} tags")
        return tags


@task(name="build_pairs_from_tags")
def build_pairs_from_tags(tags: list[dict]) -> list[tuple[str, str, str]]:
    """Extract user pairs from tags with source label."""
    logger.info("Building user pairs from tags...")
    
    pairs_with_source = []
    
    for tag in tags:
        # Extract members
        members = tag.get("members", [])
        
        if isinstance(members, list) and len(members) > 1:
            # Generate pairs for this tag
            tag_pairs = unique_pairs(members)
            for pair in tag_pairs:
                pairs_with_source.append((pair[0], pair[1], "tag"))
    
    logger.success(f"Generated {len(pairs_with_source)} pairs from tags")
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
@flow(name="sync_tags_networks", timeout_seconds=600, retries=1, retry_delay_seconds=60)
def sync_tags_networks(
    tag_id: Optional[Union[str, list[str]]] = None,
    dry_run: bool = False,
    chunk_size: int = 200,
    max_concurrency: int = 8,
    limit: Optional[int] = None,
):
    """
    Synchronize Neo4j connections based on shared tags.
    
    This flow ensures that members who share a tag are mutually
    connected in Neo4j. Connections are created idempotently using MERGE.
    
    Parameters:
    - tag_id: Specific tag ID(s) to process. Can be a single string or list of strings.
              If None, processes all tags.
    - dry_run: If True, only log what would be done without writing
    - chunk_size: Number of pairs to write per transaction
    - max_concurrency: Maximum concurrent Neo4j writes
    - limit: Maximum documents to process (for testing)
    
    Can be triggered via API with query parameters:
    - Single tag: ?tag_id=<id>
    - Multiple tags: ?tag_id=<id1>&tag_id=<id2>
    """
    logger.info(f"Starting sync_tags_networks flow on {CURRENT_ENV}")
    logger.info(f"Tag ID: {tag_id}, dry_run: {dry_run}, chunk_size: {chunk_size}")
    
    start_time = datetime.now(timezone.utc)
    
    # Step 1: Fetch tags
    tags = fetch_tags.submit(
        tag_id=tag_id,
        limit=limit
    ).result()
    tags_scanned = len(tags)
    
    # Step 2: Build pairs from tags
    all_pairs = build_pairs_from_tags.submit(tags).result()
    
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
    logger.info(f"Tags scanned: {tags_scanned}")
    if tag_id:
        logger.info(f"Tag ID filter: {tag_id}")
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
        source="mongodb:tags",
        target="neo4j:connections",
        source_total=tags_scanned,
        target_total=write_results['pairs_written'],
        data={
            "type": "tags",
            "tag_id": tag_id,
            "tags_scanned": tags_scanned,
            "users_seen": users_seen,
            "pairs_total": len(all_pairs),
            "pairs_skipped": write_results['pairs_skipped'],
            "pairs_written": write_results['pairs_written'],
            "duration_seconds": duration_seconds,
            "dry_run": dry_run,
            "parameters": {
                "chunk_size": chunk_size,
                "max_concurrency": max_concurrency,
                "limit": limit
            }
        }
    ).result()
    
    return {
        "success": True,
        "metrics": {
            "tags_scanned": tags_scanned,
            "users_seen": users_seen,
            "pairs_written": write_results['pairs_written'],
            "duration_seconds": duration_seconds
        }
    }


def local():
    """Local testing function."""
    # Test with dry run first
    sync_tags_networks(
        tag_id="test-tag-id",  # Test with specific tag
        dry_run=True,
        limit=10,
        chunk_size=50,
        max_concurrency=4
    )


if __name__ == "__main__":
    local()