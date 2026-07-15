from typing import Annotated

from pydantic import BaseModel, Field, field_validator


PositiveUserId = Annotated[int, Field(strict=True, gt=0)]
CpuCount = Annotated[int, Field(strict=True, ge=1, le=32)]
RamSize = Annotated[int, Field(strict=True, ge=1, le=131_072)]
DiskSize = Annotated[int, Field(strict=True, ge=10)]


class CreateVDSRequest(BaseModel):
    user_id: PositiveUserId
    name: Annotated[str, Field(strict=True, min_length=1, max_length=64)]
    cpu: CpuCount
    ram: RamSize
    disk_size_gb: DiskSize

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class DiskResponse(BaseModel):
    id: int
    size_gb: int
    type: str
    status: str


class VDSResponse(BaseModel):
    id: int
    name: str
    status: str
    cpu: int
    ram: int
    disk: DiskResponse
