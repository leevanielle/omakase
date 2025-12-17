from datetime import datetime, timezone
from typing import Optional, Union
from langchain_openai import ChatOpenAI, OpenAIEmbeddings
from langchain_groq import ChatGroq
from loguru import logger
from prefect import task
from tasks.manage_envs import get_omakase_env
import requests
import json

from tasks.mongodb_client import MongoDBClientManager


class Yuko:
    """Yuko API client for interacting with various Yuko endpoints"""
    # Class variables (static variables)
    def __init__(self):
        self.base_url = get_omakase_env('YUKO_BASE_URL')
        self.timeout = 30
        self.user_id = get_omakase_env("YUKO_USER_ID")
        self.auth_token = get_omakase_env("YUKO_AUTH_TOKEN")
        self._update_auth_token()

    def _update_auth_token(self):
        with MongoDBClientManager() as mongo:
            Users = mongo["v1"]["users"]
            
            try: 
                Users.update_one(
                    {"_id": self.user_id},
                    {"$set": {"services.resume.loginTokens": [
                        {
                            "hashedToken": self.auth_token,
                            "when": datetime.now(timezone.utc)
                        }
                    ]}}
                )
                logger.info(f"🎬 Yuko auth token updated")
            except Exception as e:
                logger.error(f"🎬 Yuko auth token update failed: {e}")
                raise e

    @task(name="ask_yuko")
    def ask(
        self,
        query: str,
        system: Optional[str] = None,
        json_mode: bool = False
    ) -> dict:
        """
        Ask Yuko a question via the /bot/api/v1/ask endpoint.
        
        Parameters:
        ----------
        query : str
            The question or message to ask Yuko.
        system : str, optional
            System prompt to set Yuko's behavior/personality.
        json_mode : bool
            Whether to enable JSON mode for structured responses.
        
        Returns:
        -------
        dict
            A dictionary containing:
                - answer (str): Yuko's response
                - feedback (dict): Good/bad feedback counts
                - timestamp (str): ISO timestamp of response
                - source (str): Source identifier ("yuko")
                - version (str): Yuko version number
                - metadata (dict): Additional metadata about the response
        """
        try:
            payload = {
                "system": system,
                "query": query,
                "jsonMode": json_mode
            }
            
            url = f"{self.base_url}/bot/api/v1/ask"
            response = requests.post(
                url,
                json=payload,
                headers={"Content-Type": "application/json"},
                timeout=self.timeout
            )
            response.raise_for_status()
            
            response_data = response.json()
            return response_data.get("answer", "I'm sorry, I couldn't process that request.")
            
        except Exception as e:
            return {"answer": f"I'm experiencing technical difficulties. Please try again later. Error: {str(e)}"}


@task(name="load_llm")
def load_llm(
    model_name: str = "llama-3.3-70b-versatile",
    temperature: float = 0.7,
    max_tokens: Optional[int] = None
) -> Union[ChatGroq, ChatOpenAI, OpenAIEmbeddings]:
    """
    Dynamically loads an LLM or embedding model based on the specified `model_name`.
    
    - If the model is an OpenAI chat or embedding model (e.g. `gpt-4o`, `text-embedding-3-small`),
      it returns an appropriate LangChain ChatOpenAI or OpenAIEmbeddings instance.
    
    - Otherwise, defaults to loading a Groq ChatGroq model.
    
    Parameters:
    ----------
    model_name : str
        The name of the model to load. Determines the provider and class used.
    temperature : float
        Sampling temperature for the model (ignored for embeddings).
    max_tokens : Optional[int]
        Optional max token limit for the response.
    
    Returns:
    -------
    Union[ChatGroq, ChatOpenAI, OpenAIEmbeddings]
        A ready-to-use LLM or embedding client compatible with LangChain.
    """
    openai_models = {"gpt-4o-mini", "text-embedding-3-small", "gpt-4o"}

    if model_name in openai_models:
        OPENAI_API_KEY = get_omakase_env("OPENAI_API_KEY")

        if model_name.startswith("text-embedding"):
            return OpenAIEmbeddings(
                api_key=OPENAI_API_KEY,
                model=model_name
            )

        return ChatOpenAI(
            api_key=OPENAI_API_KEY,
            model=model_name,
            temperature=temperature,
            max_tokens=max_tokens
        )

    GROQ_API_KEY = get_omakase_env("GROQ_API_KEY")

    return ChatGroq(
        api_key=GROQ_API_KEY,
        model_name=model_name,
        temperature=temperature,
        max_tokens=max_tokens
    )
