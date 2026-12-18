from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine


def create_database(url: str) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    # Let PostgreSQL abort contended statements before the driver's deadline.
    # Pool checkout and connection establishment have separate time budgets.
    engine = create_async_engine(
        url,
        pool_pre_ping=True,
        pool_timeout=3,
        hide_parameters=True,
        connect_args={
            "timeout": 3,
            "command_timeout": 5,
            "server_settings": {"lock_timeout": "1s", "statement_timeout": "4s"},
        },
    )
    return engine, async_sessionmaker(engine, expire_on_commit=False)
