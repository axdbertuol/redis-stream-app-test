from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from typing import List
import json

from app.database import get_db
from app.redis_client import get_redis
from app.models.filesystem import FileSystem, FileType
from app.schemas.filesystem import FileSystemCreate, FileSystemUpdate, FileSystemResponse
from app.stream_producer import stream_producer
from app.services.filesystem_service import filesystem_service

router = APIRouter(prefix="/filesystem", tags=["filesystem"])

@router.post("/", response_model=FileSystemResponse, status_code=status.HTTP_201_CREATED)
async def create_filesystem_item(
    item: FileSystemCreate,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    if filesystem_service.file_exists(item.path):
        raise HTTPException(status_code=400, detail="Path already exists")
    
    success = False
    if item.type == FileType.file:
        success = filesystem_service.create_file(item.path)
    else:
        success = filesystem_service.create_folder(item.path)
    
    if not success:
        raise HTTPException(status_code=500, detail="Failed to create filesystem item")
    
    actual_size = filesystem_service.get_file_size(item.path) if item.type == FileType.file else 0
    
    db_item = FileSystem(
        name=item.name,
        path=item.path,
        type=item.type,
        size=actual_size
    )
    db.add(db_item)
    await db.commit()
    await db.refresh(db_item)
    
    await redis.set(f"filesystem:{db_item.id}", json.dumps({
        "id": db_item.id,
        "name": db_item.name,
        "path": db_item.path,
        "type": db_item.type.value
    }))
    
    await stream_producer.send_user_event("filesystem_created", {
        "filesystem_id": db_item.id,
        "user_id": item.user_id,
        "name": db_item.name,
        "path": db_item.path,
        "type": db_item.type.value
    })
    
    return db_item

@router.get("/", response_model=List[FileSystemResponse])
async def get_filesystem_items(
    skip: int = 0,
    limit: int = 100,
    db: AsyncSession = Depends(get_db)
):
    result = await db.execute(select(FileSystem).offset(skip).limit(limit))
    items = result.scalars().all()
    return items

@router.get("/{item_id}", response_model=FileSystemResponse)
async def get_filesystem_item(
    item_id: int,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    cached_item = await redis.get(f"filesystem:{item_id}")
    if cached_item:
        result = await db.execute(select(FileSystem).where(FileSystem.id == item_id))
        db_item = result.scalar_one_or_none()
        if db_item:
            return db_item
    
    result = await db.execute(select(FileSystem).where(FileSystem.id == item_id))
    item = result.scalar_one_or_none()
    if not item:
        raise HTTPException(status_code=404, detail="Filesystem item not found")
    
    await redis.set(f"filesystem:{item.id}", json.dumps({
        "id": item.id,
        "name": item.name,
        "path": item.path,
        "type": item.type.value
    }))
    
    return item

@router.put("/{item_id}", response_model=FileSystemResponse)
async def update_filesystem_item(
    item_id: int,
    item_update: FileSystemUpdate,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    result = await db.execute(select(FileSystem).where(FileSystem.id == item_id))
    item = result.scalar_one_or_none()
    if not item:
        raise HTTPException(status_code=404, detail="Filesystem item not found")
    
    update_data = item_update.model_dump(exclude_unset=True)
    for field, value in update_data.items():
        setattr(item, field, value)
    
    await db.commit()
    await db.refresh(item)
    
    await redis.delete(f"filesystem:{item_id}")
    await redis.set(f"filesystem:{item.id}", json.dumps({
        "id": item.id,
        "name": item.name,
        "path": item.path,
        "type": item.type.value
    }))
    
    await stream_producer.send_user_event("filesystem_updated", {
        "filesystem_id": item.id,
        "name": item.name,
        "path": item.path,
        "type": item.type.value
    })
    
    return item

@router.delete("/{item_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_filesystem_item(
    item_id: int,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    result = await db.execute(select(FileSystem).where(FileSystem.id == item_id))
    item = result.scalar_one_or_none()
    if not item:
        raise HTTPException(status_code=404, detail="Filesystem item not found")
    
    item_data = {
        "filesystem_id": item.id,
        "name": item.name,
        "path": item.path,
        "type": item.type.value
    }
    
    filesystem_service.delete_item(item.path, item.type)
    
    await db.delete(item)
    await db.commit()
    
    await redis.delete(f"filesystem:{item_id}")
    
    await stream_producer.send_user_event("filesystem_deleted", item_data)
    
    return None