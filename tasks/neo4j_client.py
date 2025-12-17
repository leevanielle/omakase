from typing import Callable, Any
from loguru import logger
from tasks.manage_envs import get_omakase_env
from neo4j import AsyncGraphDatabase, AsyncDriver, AsyncSession


# Neo4j configuration - matching the reference naming convention
NEO4J_URI = get_omakase_env('NEO4J_URI', 'bolt://localhost:7687')
NEO4J_USER = get_omakase_env('NEO4J_USER', 'neo4j')
NEO4J_PASS = get_omakase_env('NEO4J_PASS')


class Neo4jClient:
    """
    Neo4j client wrapper that handles session and transaction management.
    Follows the pattern from the reference application.
    """
    
    def __init__(self, driver: AsyncDriver):
        self.driver = driver
        self.session: AsyncSession = None
    
    async def __aenter__(self):
        self.session = self.driver.session()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
    
    async def query(self, query_func: Callable):
        """Execute a query function within a read transaction."""
        return await self.session.execute_read(query_func)
    
    async def write(self, write_func: Callable):
        """Execute a write function within a write transaction."""
        return await self.session.execute_write(write_func)


class Neo4jAsyncDriverManager:
    """Context manager for Neo4j async driver lifecycle."""
    
    def __init__(self):
        self.uri = NEO4J_URI
        self.user = NEO4J_USER
        self.password = NEO4J_PASS
        self.driver = None

    async def __aenter__(self):
        try:
            self.driver = AsyncGraphDatabase.driver(
                self.uri,
                auth=(self.user, self.password),
                max_connection_lifetime=3000,
            )
        except Exception as e:
            logger.error(f"Failed to connect with Neo4j: {e}")
            raise
        else:
            logger.info("Connected to Neo4j ✅")
            return self.driver

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.driver:
            await self.driver.close()
            logger.info("Closed Neo4j connection")