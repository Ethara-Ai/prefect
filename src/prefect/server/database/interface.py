from collections.abc import Hashable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from typing_extensions import TypeAlias

from prefect.server.database import orm_models
from prefect.server.database.alembic_commands import alembic_downgrade, alembic_upgrade
from prefect.server.database.configurations import BaseDatabaseConfiguration
from prefect.server.utilities.database import get_dialect
from prefect.utilities.asyncutils import run_sync_in_worker_thread

if TYPE_CHECKING:
    from prefect.server.database.query_components import BaseQueryComponents

_UniqueKey: TypeAlias = tuple[Hashable, ...]


class DBSingleton(type):
    """Ensures that only one database interface is created per unique key"""

    _instances: dict[tuple[str, _UniqueKey, _UniqueKey, _UniqueKey], "DBSingleton"] = (
        dict()
    )

    def __call__(
        cls,
        *args: Any,
        database_config: BaseDatabaseConfiguration,
        query_components: "BaseQueryComponents",
        orm: orm_models.BaseORMConfiguration,
        **kwargs: Any,
    ) -> "DBSingleton":
        pass


class PrefectDBInterface(metaclass=DBSingleton):
    """
    An interface for backend-specific SqlAlchemy actions and ORM models.

    The REST API can be configured to run against different databases in order maintain
    performance at different scales. This interface integrates database- and dialect-
    specific configuration into a unified interface that the orchestration engine runs
    against.
    """

    def __init__(
        self,
        database_config: BaseDatabaseConfiguration,
        query_components: "BaseQueryComponents",
        orm: orm_models.BaseORMConfiguration,
    ):
        self.database_config = database_config
        self.queries = query_components
        self.orm = orm

    async def create_db(self) -> None:
        """Create the database"""
        pass

    async def drop_db(self) -> None:
        """Drop the database by removing all tables directly.

        This reflects the actual database schema and drops every table rather
        than running all Alembic downgrade migrations in reverse.  Running
        downgrades is fragile because individual migration downgrade steps may
        fail on real-world data (e.g. re-adding a foreign key constraint when
        orphaned references exist).  Dropping tables directly is both faster
        and more robust.

        Reflection is used instead of ``Base.metadata.drop_all()`` so that
        tables created by migrations but not tracked in the ORM (e.g.
        ``deployment_version``, ``alembic_version``) are also removed.
        """
        pass

    async def run_migrations_upgrade(self) -> None:
        """Run all upgrade migrations"""
        pass

    async def run_migrations_downgrade(self, revision: str = "-1") -> None:
        """Run all downgrade migrations"""
        pass

    async def is_db_connectable(self) -> bool:
        """
        Returns boolean indicating if the database is connectable.
        This method is used to determine if the server is ready to accept requests.
        """
        pass

    async def engine(self) -> AsyncEngine:
        """
        Provides a SqlAlchemy engine against a specific database.
        """
        pass

    async def session(self) -> AsyncSession:
        """
        Provides a SQLAlchemy session.
        """
        pass

    @asynccontextmanager
    async def session_context(
        self, begin_transaction: bool = False, with_for_update: bool = False
    ):
        """
        Provides a SQLAlchemy session and a context manager for opening/closing
        the underlying connection.

        Args:
            begin_transaction: if True, the context manager will begin a SQL transaction.
                Exiting the context manager will COMMIT or ROLLBACK any changes.
        """
        pass

    @property
    def dialect(self) -> type[sa.engine.Dialect]:
        pass

    @property
    def Base(self) -> type[orm_models.Base]:
        """Base class for orm models"""
        pass

    @property
    def Flow(self) -> type[orm_models.Flow]:
        """A flow orm model"""
        pass

    @property
    def FlowRun(self) -> type[orm_models.FlowRun]:
        """A flow run orm model"""
        pass

    @property
    def FlowRunState(self) -> type[orm_models.FlowRunState]:
        """A flow run state orm model"""
        pass

    @property
    def TaskRun(self) -> type[orm_models.TaskRun]:
        """A task run orm model"""
        pass

    @property
    def TaskRunState(self) -> type[orm_models.TaskRunState]:
        """A task run state orm model"""
        pass

    @property
    def Artifact(self) -> type[orm_models.Artifact]:
        """An artifact orm model"""
        pass

    @property
    def ArtifactCollection(self) -> type[orm_models.ArtifactCollection]:
        """An artifact collection orm model"""
        pass

    @property
    def TaskRunStateCache(self) -> type[orm_models.TaskRunStateCache]:
        """A task run state cache orm model"""
        pass

    @property
    def Deployment(self) -> type[orm_models.Deployment]:
        """A deployment orm model"""
        pass

    @property
    def DeploymentSchedule(self) -> type[orm_models.DeploymentSchedule]:
        """A deployment schedule orm model"""
        pass

    @property
    def SavedSearch(self) -> type[orm_models.SavedSearch]:
        """A saved search orm model"""
        pass

    @property
    def WorkPool(self) -> type[orm_models.WorkPool]:
        """A work pool orm model"""
        pass

    @property
    def Worker(self) -> type[orm_models.Worker]:
        """A worker process orm model"""
        pass

    @property
    def Log(self) -> type[orm_models.Log]:
        """A log orm model"""
        pass

    @property
    def ConcurrencyLimit(self) -> type[orm_models.ConcurrencyLimit]:
        """A concurrency model"""
        pass

    @property
    def ConcurrencyLimitV2(self) -> type[orm_models.ConcurrencyLimitV2]:
        """A v2 concurrency model"""
        pass

    @property
    def CsrfToken(self) -> type[orm_models.CsrfToken]:
        """A csrf token model"""
        pass

    @property
    def WorkQueue(self) -> type[orm_models.WorkQueue]:
        """A work queue model"""
        pass

    @property
    def Agent(self) -> type[orm_models.Agent]:
        """An agent model"""
        pass

    @property
    def BlockType(self) -> type[orm_models.BlockType]:
        """A block type model"""
        pass

    @property
    def BlockSchema(self) -> type[orm_models.BlockSchema]:
        """A block schema model"""
        pass

    @property
    def BlockSchemaReference(self) -> type[orm_models.BlockSchemaReference]:
        """A block schema reference model"""
        pass

    @property
    def BlockDocument(self) -> type[orm_models.BlockDocument]:
        """A block document model"""
        pass

    @property
    def BlockDocumentReference(self) -> type[orm_models.BlockDocumentReference]:
        """A block document reference model"""
        pass

    @property
    def Configuration(self) -> type[orm_models.Configuration]:
        """An configuration model"""
        pass

    @property
    def Variable(self) -> type[orm_models.Variable]:
        """A variable model"""
        pass

    @property
    def FlowRunInput(self) -> type[orm_models.FlowRunInput]:
        """A flow run input model"""
        pass

    @property
    def Automation(self) -> type[orm_models.Automation]:
        """An automation model"""
        pass

    @property
    def AutomationBucket(self) -> type[orm_models.AutomationBucket]:
        """An automation bucket model"""
        pass

    @property
    def AutomationRelatedResource(self) -> type[orm_models.AutomationRelatedResource]:
        """An automation related resource model"""
        pass

    @property
    def CompositeTriggerChildFiring(
        self,
    ) -> type[orm_models.CompositeTriggerChildFiring]:
        """A model capturing a composite trigger's child firing"""
        pass

    @property
    def AutomationEventFollower(self) -> type[orm_models.AutomationEventFollower]:
        """A model capturing one event following another event"""
        pass

    @property
    def Event(self) -> type[orm_models.Event]:
        """An event model"""
        pass

    @property
    def EventResource(self) -> type[orm_models.EventResource]:
        """An event resource model"""
        pass
