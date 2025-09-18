import os
import shutil
from pathlib import Path
from app.models.filesystem import FileType

class FileSystemService:
    def __init__(self, base_path: str = "./storage"):
        self.base_path = Path(base_path)
        self.base_path.mkdir(exist_ok=True)
    
    def create_file(self, path: str, content: str = "") -> bool:
        try:
            full_path = self.base_path / path
            full_path.parent.mkdir(parents=True, exist_ok=True)
            
            with open(full_path, 'w') as f:
                f.write(content)
            return True
        except Exception:
            return False
    
    def create_folder(self, path: str) -> bool:
        try:
            full_path = self.base_path / path
            full_path.mkdir(parents=True, exist_ok=True)
            return True
        except Exception:
            return False
    
    def delete_item(self, path: str, item_type: FileType) -> bool:
        try:
            full_path = self.base_path / path
            if item_type == FileType.file:
                full_path.unlink()
            else:
                shutil.rmtree(full_path)
            return True
        except Exception:
            return False
    
    def get_file_size(self, path: str) -> int:
        try:
            full_path = self.base_path / path
            return full_path.stat().st_size
        except Exception:
            return 0
    
    def file_exists(self, path: str) -> bool:
        full_path = self.base_path / path
        return full_path.exists()

filesystem_service = FileSystemService()