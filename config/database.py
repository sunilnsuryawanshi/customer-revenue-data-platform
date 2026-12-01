from sqlalchemy import URL, create_engine

from config.settings import database_settings

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg",
    username=database_settings.username,
    password=database_settings.password.get_secret_value(),
    host=database_settings.host,
    port=database_settings.port,
    database=database_settings.database,
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)
