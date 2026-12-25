from contextlib import contextmanager
from collections.abc import Iterator, Collection

import structlog
from orjson import loads, dumps
from sqlmodel import Session, SQLModel, create_engine
from sqlmodel.main import default_registry
from wolf.app import Application
from wolf.app.container import Phase, closing
from wolf.app.pluggability import Installable
from sqlalchemy.orm import registry
from sqlalchemy.engine import Engine


logger = structlog.get_logger("wolf_sql.service")


class SQLDatabase(Installable, Collection[registry]):
    __slots__ = ('_initialized', '_registries', 'engine')

    _initialized: bool
    _registries: frozenset[registry]

    def __init__(
            self,
            url: str, *,
            echo: bool = False,
            registries: Collection[registry] = (default_registry,)
    ):
        self.engine: Engine = create_engine(
            url,
            echo=echo,
            json_serializer=dumps,
            json_deserializer=loads
        )
        self._initialized = False
        self._registries = frozenset(registries)

    def __contains__(self, model: type[SQLModel]):
        return model in self._registries

    def __iter__(self):
        return iter(self._registries)

    def __len__(self):
        return len(self._registries)

    def install(self, app: Application):
        app.services.register_factory(Session, self.sqlsession)
        app.events.lifecycle.on_init.connect(self.initialize)

    def initialize(self, _=None, *, config: dict | None = None):
        if self._initialized:
            logger.error('Database is already initialized.')
            raise RuntimeError('Database is already initialized.')
        for registry in self:
            registry.metadata.create_all(self.engine)
        # Not after a failure: it can then be tried again.
        self._initialized = True
        logger.info(f'Database {self} has been initialized.')
        return self

    @closing(Phase.COMMIT)
    @contextmanager
    def sqlsession(self) -> Iterator[Session]:
        """The SQL session of a request, committed if nothing has failed."""
        # Closed for good: SQLAlchemy would otherwise open it again if a stream
        # uses it after the request, and nothing would give its connection back.
        with Session(self.engine, close_resets_only=False) as session:
            try:
                yield session
            except Exception:
                # maybe log.
                raise
            else:
                session.commit()
