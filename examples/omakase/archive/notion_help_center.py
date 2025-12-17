import time
import asyncio, uuid, os, re, requests
from typing import List, Optional
from datetime import datetime, timezone
from pydantic import BaseModel
from loguru import logger
from utils.flow_utils import flow
from prefect import task
from pymongo.collection import Collection
from langchain_openai.embeddings import OpenAIEmbeddings
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.llm import load_llm
from tasks.manage_envs import get_omakase_env


class NotionBlock(BaseModel):
    id: str
    type: str
    has_children: bool
    paragraph: Optional[dict] = None
    bulleted_list_item: Optional[dict] = None
    numbered_list_item: Optional[dict] = None
    heading_1: Optional[dict] = None
    heading_2: Optional[dict] = None
    heading_3: Optional[dict] = None

    def get_text(self) -> str:
        block_type = self.type
        block_data = getattr(self, block_type, None)
        if block_data and "rich_text" in block_data:
            text = " ".join(new_text["plain_text"] for new_text in block_data["rich_text"]).strip()
            if text:
                prefix = {
                    "heading_1": "# ",
                    "heading_2": "## ",
                    "heading_3": "### ",
                    "bulleted_list_item": "- ",
                    "numbered_list_item": "1. ",
                }.get(block_type, "")
                return f"{prefix}{text}\n"
        return ""

class NotionResponse(BaseModel):
    results: List[NotionBlock]
    has_more: bool
    next_cursor: Optional[str] = None

class NotionExtractor:
    def __init__(self, notion_token: str, embedding_model: OpenAIEmbeddings):
        self.notion_token = notion_token
        self.embedding_model = embedding_model
        self.extracted_text = ""
        self.chunks = []
        self.docs = []

    def fetch_blocks(self, block_id: str, cursor: Optional[str] = None) -> NotionResponse:
        url = f"https://api.notion.com/v1/blocks/{block_id}/children"
        if cursor:
            url += f"?start_cursor={cursor}"

        response = requests.get(
            url,
            headers={
                "Authorization": f"Bearer {self.notion_token}",
                "Notion-Version": "2022-06-28",
                "Content-Type": "application/json",
            },
        ).json()

        return NotionResponse(**response)

    def extract_markdown_text(self, block_id: str, cursor: Optional[str] = None) -> None:
        notion_response = self.fetch_blocks(block_id, cursor)
        for block in notion_response.results:
            self.extracted_text += block.get_text()
            if block.has_children:
                self.extract_markdown_text(block.id)
        if notion_response.has_more:
            self.extract_markdown_text(block_id, cursor=notion_response.next_cursor)

    def chunk_markdown_text(self) -> None:
        if not self.extracted_text:
            logger.error("No extracted text found. Run extract_markdown_text() first.")
            return

        chunks = []
        hierarchy = []
        for line in self.extracted_text.split("\n"):
            line = line.strip()
            if not line:
                continue
            match = re.match(r"^(#{1,3})\s+(.*)", line)
            if match:
                level, title = match.groups()
                level = len(level)
                if level == 1:
                    hierarchy = [title]
                elif level == 2:
                    hierarchy = [hierarchy[0], title] if hierarchy else [title]
                elif level == 3:
                    hierarchy = [hierarchy[0], hierarchy[1], title] if len(hierarchy) > 1 else [title]
                chunks.append({"title": " - ".join(filter(None, hierarchy)), "content": ""})
            elif chunks:
                chunks[-1]["content"] += line + " "
        for chunk in chunks:
            chunk["content"] = chunk["content"].strip()
        self.chunks = chunks

    def embed_chunked_text(self) -> None:
        if not self.chunks:
            logger.error("No chunks found. Run chunk_markdown_text() first.")
            return
        embeddings = [self.embedding_model.embed_query(chunk["title"] + " " + chunk["content"]) for chunk in self.chunks]
        self.docs = [
            {
                "_id": str(uuid.uuid4()),
                "type": "notion.help_center",
                "title": chunk["title"],
                "content": chunk["content"],
                "embedding": embedding,
                "timestamp": datetime.now(tz=timezone.utc),
            }
            for chunk, embedding in zip(self.chunks, embeddings)
        ]

    def process(self, block_id: str) -> None:
        self.extract_markdown_text(block_id)
        self.chunk_markdown_text()
        self.embed_chunked_text()

@task(name="run_notion_extraction")
def run_notion_extraction() -> List[dict]:
    NOTION_API_TOKEN = get_omakase_env('NOTION_API_TOKEN')
    NOTION_HELP_CENTER_DB_ID = "0b43fcaa90a3409eba52ec62568ff7a7" # Can be public, this is not private information.

    embedding_model: OpenAIEmbeddings = load_llm(model_name="text-embedding-3-small")
    notion_extractor = NotionExtractor(
        notion_token=NOTION_API_TOKEN,
        embedding_model=embedding_model,
    )

    notion_extractor.process(block_id=NOTION_HELP_CENTER_DB_ID)
    return notion_extractor.docs

@flow(name="notion_help_center")
def notion_help_center() -> None:
    logger.info("🎬 Starting Notion Help Center Deep Memory flow...")
    processing_start = time.time()

    docs = run_notion_extraction()
    logger.success("✅ Finished extracting Notion documents!")

    with MongoDBClientManager() as client:
        DeepMemories: Collection = client["v2"]["deepMemories"]

        DeepMemories.delete_many({"type": "notion.help_center"})
        logger.info("🧹 Deleted previous notion.help_center documents")

        if docs:
            result = DeepMemories.insert_many(docs)
            logger.success(f"✅ Inserted {len(result.inserted_ids)} documents!")

    processing_end = time.time()
    logger.info(f"⚙️ Processing took {processing_end - processing_start} seconds.")

    save_stub(
        collection_name="deepMemories",
        source="notion.help_center",
        target="v2/deepMemories",
        source_total=1,
        target_total=len(docs),
        data={"totalProcessingTime": processing_end - processing_start},
    )

def local():
    notion_help_center()

if __name__ == "__main__":
    local()
