from pydantic import BaseModel
from datetime import datetime
from typing import Optional
from app.models.filesystem import FileType

class FileSystemBase(BaseModel):
    name: str
    path: str
    type: FileType
    size: Optional[int] = 0

class FileSystemCreate(FileSystemBase):
    user_id: int

class FileSystemUpdate(BaseModel):
    name: Optional[str] = None
    size: Optional[int] = None

class FileSystemResponse(FileSystemBase):
    id: int
    created_at: datetime
    updated_at: datetime
    
    class Config:
        from_attributes = True

class UserFileLinkResponse(BaseModel):
    id: int
    user_id: int
    filesystem_id: int
    created_at: datetime
    
    class Config:
        from_attributes = True