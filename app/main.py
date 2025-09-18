from fastapi import FastAPI
from contextlib import asynccontextmanager
import asyncio
import subprocess
import sys
import os

from app.database import init_db
from app.routers import users, filesystem

worker_process = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global worker_process
    
    await init_db()
    
    worker_process = subprocess.Popen([
        sys.executable, "-m", "app.worker"
    ])
    print(f"Worker started with PID: {worker_process.pid}")
    
    yield
    
    if worker_process:
        worker_process.terminate()
        worker_process.wait()
        print("Worker process terminated")

app = FastAPI(
    title="API Producer",
    description="API simples com FastAPI, Redis e PostgreSQL",
    version="1.0.0",
    lifespan=lifespan
)

app.include_router(users.router)
app.include_router(filesystem.router)

@app.get("/")
async def root():
    return {"message": "API Producer está funcionando!"}