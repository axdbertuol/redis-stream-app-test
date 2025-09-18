from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from typing import List
import json

from app.database import get_db
from app.redis_client import get_redis
from app.models.user import User
from app.schemas.user import UserCreate, UserUpdate, UserResponse
from app.stream_producer import stream_producer

router = APIRouter(prefix="/users", tags=["users"])

@router.post("/", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def create_user(
    user: UserCreate,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    db_user = User(**user.model_dump())
    db.add(db_user)
    await db.commit()
    await db.refresh(db_user)
    
    await redis.set(f"user:{db_user.id}", json.dumps({
        "id": db_user.id,
        "name": db_user.name,
        "email": db_user.email
    }))
    
    await stream_producer.user_created({
        "id": db_user.id,
        "name": db_user.name,
        "email": db_user.email
    })
    
    return db_user

@router.get("/", response_model=List[UserResponse])
async def get_users(
    skip: int = 0,
    limit: int = 100,
    db: AsyncSession = Depends(get_db)
):
    result = await db.execute(select(User).offset(skip).limit(limit))
    users = result.scalars().all()
    return users

@router.get("/{user_id}", response_model=UserResponse)
async def get_user(
    user_id: int,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    cached_user = await redis.get(f"user:{user_id}")
    if cached_user:
        cached_data = json.loads(cached_user)
        result = await db.execute(select(User).where(User.id == user_id))
        db_user = result.scalar_one_or_none()
        if db_user:
            return db_user
    
    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    await redis.set(f"user:{user.id}", json.dumps({
        "id": user.id,
        "name": user.name,
        "email": user.email
    }))
    
    return user

@router.put("/{user_id}", response_model=UserResponse)
async def update_user(
    user_id: int,
    user_update: UserUpdate,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    update_data = user_update.model_dump(exclude_unset=True)
    for field, value in update_data.items():
        setattr(user, field, value)
    
    await db.commit()
    await db.refresh(user)
    
    await redis.delete(f"user:{user_id}")
    await redis.set(f"user:{user.id}", json.dumps({
        "id": user.id,
        "name": user.name,
        "email": user.email
    }))
    
    await stream_producer.user_updated({
        "id": user.id,
        "name": user.name,
        "email": user.email
    })
    
    return user

@router.delete("/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_user(
    user_id: int,
    db: AsyncSession = Depends(get_db),
    redis = Depends(get_redis)
):
    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    user_data = {
        "id": user.id,
        "name": user.name,
        "email": user.email
    }
    
    await db.delete(user)
    await db.commit()
    
    await redis.delete(f"user:{user_id}")
    
    await stream_producer.user_deleted(user_data)
    
    return None