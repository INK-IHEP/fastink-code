import time
import math
import threading
from functools import wraps
from sqlalchemy import create_engine, exc, text
from sqlalchemy.engine.base import Engine
from sqlalchemy.orm import sessionmaker, scoped_session
from sqlalchemy.pool import QueuePool
from typing import Optional

from fastink.common.config import get_config
from fastink.common.logger import logger

# Global session factory and engine
_ENGINE = None
_SESSION = None
_WRITE_STATE = threading.local()


class TransactionDeadlineExceeded(TimeoutError):
    """The caller's response deadline expired before the DB commit."""


def check_deadline(deadline):
    if deadline is not None and time.monotonic() >= deadline:
        raise TransactionDeadlineExceeded("transaction deadline exceeded")


def set_lock_wait_for_deadline(session, deadline):
    check_deadline(deadline)
    if deadline is not None:
        remaining = deadline - time.monotonic()
        # MySQL/MariaDB lock-wait timeout is integer seconds; cap waits to the
        # next whole second and always check the precise monotonic deadline again.
        seconds = max(1, math.ceil(remaining))
        if "_user_key_original_lock_wait" not in session.info:
            connection = session.connection()
            session.info["_user_key_original_lock_wait"] = session.execute(
                text("SELECT @@SESSION.innodb_lock_wait_timeout")
            ).scalar_one()
            session.info["_user_key_lock_wait_connection"] = connection
        session.execute(text(f"SET SESSION innodb_lock_wait_timeout = {seconds}"))


def _restore_lock_wait(session):
    original = session.info.pop("_user_key_original_lock_wait", None)
    retained = session.info.pop("_user_key_lock_wait_connection", None)
    if original is not None:
        try:
            # The transaction wrapper owns this Connection until restoration.
            dbapi_connection = retained.connection.driver_connection
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute(
                    f"SET SESSION innodb_lock_wait_timeout = {int(original)}"
                )
            finally:
                cursor.close()
        except Exception:
            logger.warning("Could not restore MySQL lock-wait timeout on session")
            if retained is not None:
                retained.invalidate(Exception("lock-wait restoration failed"))


# Get or initialize the database engine
def get_engine(
    pool_size: int = 20,
    max_overflow: int = 20,
    pool_timeout: int = 30,
    sql_connection: Optional[str] = None,
) -> Engine:
    """
    Get or initialize the database engine, supports only MySQL.

    :param sql_connection: Database connection string, e.g., "mysql+pymysql://user:password@host:port/database"
    :param pool_size: Connection pool size.
    :param max_overflow: Maximum overflow connections.
    :param pool_timeout: Timeout for retrieving connections from the pool.
    :return: SQLAlchemy Engine instance.
    """
    global _ENGINE, _SESSION
    host = get_config("database", "host")
    port = get_config("database", "port")
    user = get_config("database", "user")
    password = get_config("database", "password")
    database = get_config("database", "dbname", fallback="inkdb")
    if not sql_connection:
        sql_connection = f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}"
    if _ENGINE is None:
        engine = create_engine(
            sql_connection,
            poolclass=QueuePool,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_timeout=pool_timeout,
            pool_pre_ping=True,  # Enable MySQL connection keep-alive
        )

        # Configure thread-safe sessions
        session_factory = scoped_session(
            sessionmaker(
                bind=engine,
                autocommit=False,
                autoflush=True,
                expire_on_commit=True,
                future=True,
            )
        )
        try:
            from fastink.database.sqla.schema import validate_api_key_template_schema
            validate_api_key_template_schema(engine)
        except Exception:
            engine.dispose()
            raise
        _ENGINE, _SESSION = engine, session_factory
        logger.info("MySQL database engine initialized.")
    return _ENGINE


# Get a session
def get_session() -> scoped_session:
    """
    Retrieve the current scoped session, creating a new one if necessary.

    :return: A scoped session instance.
    """
    global _SESSION
    if not _SESSION:
        logger.warning("Session is not initialized. Initializing engine...")
        get_engine()  # Initialize engine and Session if not already initialized
    return _SESSION


# Decorator: Read-only session
def read_session(func):
    @wraps(func)
    def wrapper(*args, session=None, **kwargs):
        if session is not None:
            return func(*args, session=session, **kwargs)
        if getattr(_WRITE_STATE, "active", False):
            raise exc.InvalidRequestError(
                "read cannot run inside an active write transaction"
            )
        session_scoped = get_session()
        owned_session = session_scoped()
        owned_session.begin()
        _WRITE_STATE.active = True
        try:
            return func(*args, session=owned_session, **kwargs)
        finally:
            _WRITE_STATE.active = False
            session_scoped.remove()  # Release the thread-bound session

    return wrapper


# Decorator: Transactional session
def transactional_session(func):
    @wraps(func)
    def wrapper(*args, session=None, deadline=None, **kwargs):
        if session is not None:
            raise RuntimeError("nested write transaction is not supported")
        session_scoped = get_session()
        if getattr(_WRITE_STATE, "active", False):
            raise exc.InvalidRequestError(
                "transactional write cannot run inside an active session"
            )
        connection = get_engine().connect()
        owned_session = sessionmaker(
            bind=connection, autocommit=False, autoflush=True,
            expire_on_commit=True, future=True,
        )()
        owned_session.begin()
        _WRITE_STATE.active = True
        try:
            if deadline is not None:
                kwargs["deadline"] = deadline
            result = func(*args, session=owned_session, **kwargs)
            check_deadline(deadline)
            owned_session.commit()
            return result
        except Exception as e:
            owned_session.rollback()
            error_type = type(e)
            logger.error(
                "Transaction rolled back due to %s.%s",
                error_type.__module__,
                error_type.__qualname__,
            )
            raise
        finally:
            _restore_lock_wait(owned_session)
            owned_session.close()
            connection.close()
            _WRITE_STATE.active = False

    return wrapper


# Retry mechanism
def retrying(retries: int = 3, delay: int = 2):
    """
    Decorator for automatic retry on connection errors.

    :param retries: Maximum retry attempts.
    :param delay: Delay between retries (seconds).
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(retries):
                try:
                    return func(*args, **kwargs)
                except exc.DBAPIError as e:
                    if e.connection_invalidated:
                        logger.warning(
                            "Database connection invalidated, retrying (%d/%d)..."
                            % (attempt + 1, retries),
                        )
                        time.sleep(delay)
                    else:
                        raise
            logger.error("Exhausted all retry attempts.")
            raise RuntimeError("Failed to connect to the database.")

        return wrapper

    return decorator
