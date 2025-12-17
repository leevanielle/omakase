from loguru import logger
import requests
from tasks.manage_envs import get_omakase_env
from prefect import task


ODESERVER_BASE_URL = get_omakase_env("ODESERVER_BASE_URL")
YUKO_USER_ID = get_omakase_env("YUKO_USER_ID")
YUKO_AUTH_TOKEN = get_omakase_env("YUKO_AUTH_TOKEN")


class OdeServerClient:
    def __init__(self):
        self.base_url = ODESERVER_BASE_URL
        self.headers = {
            "Content-Type": "application/json",
            "x-user-id": YUKO_USER_ID,
            "x-auth-token": YUKO_AUTH_TOKEN
        }

    def get_odeserver_api(self, endpoint: str, version: int = 1, params: dict = None):
        url = f"{self.base_url}/api/v{version}/{endpoint}"
        response = requests.get(url, params=params, headers=self.headers)
        if response.ok:
            return {"ok": response.ok, "data": response.json()}
        
        return {"ok": response.ok, "data": response.content}
    
    def post_odeserver_api(self, endpoint: str, version: int = 1, data: dict = None, params: dict = None):
        url = f"{self.base_url}/api/v{version}/{endpoint}"
        response = requests.post(url, json=data, headers=self.headers, params=params)
        if response.ok:
            return {"ok": response.ok, "data": response.json()}
        
        return {"ok": response.ok, "data": response.content}
    
    def patch_odeserver_api(self, endpoint: str, version: int = 1, data: dict = None, params: dict = None):
        url = f"{self.base_url}/api/v{version}/{endpoint}"
        response = requests.put(url, json=data, headers=self.headers, params=params)
        if response.ok:
            return {"ok": response.ok, "data": response.json()}
        
        return {"ok": response.ok, "data": response.content}

    @staticmethod
    @task(name="Odeserver GET API", cache_policy=None)
    def get(endpoint: str, version: int = 1, params: dict = None):
        client = OdeServerClient()
        return client.get_odeserver_api(endpoint, version, params)

    @staticmethod
    @task(name="Odeserver POST API", cache_policy=None)
    def post(endpoint: str, version: int = 1, data: dict = None, params: dict = None):
        client = OdeServerClient()
        return client.post_odeserver_api(endpoint, version, data, params)

    @staticmethod
    @task(name="Odeserver Patch API", cache_policy=None)
    def patch(endpoint: str, version: int = 1, data: dict = None, params: dict = None):
        client = OdeServerClient()
        return client.patch_odeserver_api(endpoint, version, data, params)