
import os

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

DATABASE_URL = os.environ["DATABASE_URL"]
# 管理数据库连接入口和连接池
engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)
# 组织数据库读写与事务
SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
)
