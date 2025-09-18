from sqlalchemy import Column, Integer, String, DateTime, Enum, BigInteger
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
import enum
from app.database import Base

class FileType(enum.Enum):
    file = "file"
    folder = "folder"

class FileSystem(Base):
    __tablename__ = "filesystem"
    
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False)
    path = Column(String, nullable=False, unique=True)
    type = Column(Enum(FileType), nullable=False)
    size = Column(BigInteger, default=0)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
    
    user_links = relationship("UserFileLink", back_populates="filesystem")