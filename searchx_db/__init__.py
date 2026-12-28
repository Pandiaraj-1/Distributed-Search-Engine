"""Lazy per-process PostgreSQL pool. Each lease owns one transaction."""
import os
from collections.abc import Iterator
from contextlib import contextmanager
from threading import BoundedSemaphore, Lock

import psycopg2
from psycopg2.extensions import connection, cursor


class PoolUnavailable(RuntimeError):
    """No connection can be provided within the checkout budget."""


class Database:
    def __init__(self, size: int, timeout: float = 0.5) -> None:
        self._slots = BoundedSemaphore(size)
        self._timeout = timeout
        self._idle: list[connection] = []
        self._lock = Lock()
        self._closed = False

    def _checkout(self) -> connection:
        with self._lock:
            if self._closed:
                raise PoolUnavailable("Database pool closed")
            while self._idle:
                conn = self._idle.pop()
                if not conn.closed:
                    return conn
        # Do not serialize independent network handshakes behind the pool lock.
        return psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            database=os.getenv("POSTGRES_DB", "searchdb"),
            user=os.getenv("POSTGRES_USER", "admin"),
            password=os.environ["POSTGRES_PASSWORD"],
            connect_timeout=3,
            options="-c statement_timeout=5000 -c lock_timeout=3000",
        )

    @contextmanager
    def transaction(self) -> Iterator[cursor]:
        if not self._slots.acquire(timeout=self._timeout):
            raise PoolUnavailable("Database pool busy")
        try:
            conn = self._checkout()
            discard = False
            try:
                with conn.cursor() as cur:
                    yield cur
                conn.commit()
            except BaseException as error:
                discard = isinstance(error, (psycopg2.InterfaceError, psycopg2.OperationalError))
                try:
                    if not conn.closed:
                        conn.rollback()
                except Exception:
                    discard = True
                raise
            finally:
                with self._lock:
                    discard = discard or self._closed or bool(conn.closed)
                    if not discard:
                        self._idle.append(conn)
                if discard:
                    conn.close()
        finally:
            self._slots.release()

    def close(self) -> None:
        """Close idle clients now. Active leases close on return."""
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
        for conn in idle:
            conn.close()
