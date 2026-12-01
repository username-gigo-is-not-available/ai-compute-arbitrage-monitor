from pydantic import BaseModel


class GCPCloudRunConfig(BaseModel):
    project_id: str
    region_name: str
    job_name: str
