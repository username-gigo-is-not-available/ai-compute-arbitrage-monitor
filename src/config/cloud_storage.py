from pydantic import BaseModel


class GCPCloudStorageConfig(BaseModel):
    bucket_name: str
