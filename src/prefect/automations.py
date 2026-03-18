from typing import TYPE_CHECKING, Optional, overload
from uuid import UUID

from pydantic import Field
from typing_extensions import Self

from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect.client.orchestration import get_client
from prefect.events.actions import (
    CallWebhook,
    CancelFlowRun,
    ChangeFlowRunState,
    DeclareIncident,
    DoNothing,
    PauseAutomation,
    PauseDeployment,
    PauseWorkPool,
    PauseWorkQueue,
    ResumeAutomation,
    ResumeDeployment,
    ResumeWorkPool,
    ResumeWorkQueue,
    RunDeployment,
    SendNotification,
    SuspendFlowRun,
)
from prefect.events.schemas.automations import (
    AutomationCore,
    CompositeTrigger,
    CompoundTrigger,
    EventTrigger,
    MetricTrigger,
    MetricTriggerOperator,
    MetricTriggerQuery,
    Posture,
    PrefectMetric,
    ResourceSpecification,
    ResourceTrigger,
    SequenceTrigger,
    Trigger,
)
from prefect.exceptions import PrefectHTTPStatusError

__all__ = [
    "AutomationCore",
    "EventTrigger",
    "ResourceTrigger",
    "Posture",
    "Trigger",
    "ResourceSpecification",
    "MetricTriggerOperator",
    "MetricTrigger",
    "PrefectMetric",
    "CompositeTrigger",
    "SequenceTrigger",
    "CompoundTrigger",
    "MetricTriggerQuery",
    # action types
    "DoNothing",
    "RunDeployment",
    "PauseDeployment",
    "ResumeDeployment",
    "CancelFlowRun",
    "ChangeFlowRunState",
    "PauseWorkQueue",
    "ResumeWorkQueue",
    "SendNotification",
    "CallWebhook",
    "PauseAutomation",
    "ResumeAutomation",
    "SuspendFlowRun",
    "PauseWorkPool",
    "ResumeWorkPool",
    "DeclareIncident",
]


class Automation(AutomationCore):
    id: Optional[UUID] = Field(default=None, description="The ID of this automation")

    async def acreate(self: Self) -> Self:
        """
        Asynchronously create a new automation.

        Examples:

        ```python
        auto_to_create = Automation(
            name="woodchonk",
            trigger=EventTrigger(
                expect={"animal.walked"},
                match={
                    "genus": "Marmota",
                    "species": "monax",
                },
                posture="Reactive",
                threshold=3,
                within=timedelta(seconds=10),
            ),
            actions=[CancelFlowRun()]
        )
        created_automation = await auto_to_create.acreate()
        ```
        """
        pass

    @async_dispatch(acreate)
    def create(self: Self) -> Self:
        """
        Create a new automation.

        Examples:

        ```python
        auto_to_create = Automation(
            name="woodchonk",
            trigger=EventTrigger(
                expect={"animal.walked"},
                match={
                    "genus": "Marmota",
                    "species": "monax",
                },
                posture="Reactive",
                threshold=3,
                within=timedelta(seconds=10),
            ),
            actions=[CancelFlowRun()]
        )
        created_automation = auto_to_create.create()
        ```
        """
        pass

    async def aupdate(self: Self) -> None:
        """
        Updates an existing automation.

        Examples:

        ```python
        auto = Automation.read(id=123)
        auto.name = "new name"
        auto.update()
        ```
        """
        pass

    @async_dispatch(aupdate)
    def update(self: Self):
        """
        Updates an existing automation.

        Examples:


        ```python
        auto = Automation.read(id=123)
        auto.name = "new name"
        auto.update()
        ```
        """
        pass

    @overload
    @classmethod
    async def aread(cls, id: UUID, name: Optional[str] = ...) -> Self: ...

    @overload
    @classmethod
    async def aread(cls, id: None = None, name: str = ...) -> Self: ...

    @classmethod
    async def aread(cls, id: Optional[UUID] = None, name: Optional[str] = None) -> Self:
        """
        Asynchronously read an automation by ID or name.

        Examples:

        ```python
        automation = await Automation.aread(name="woodchonk")
        ```

        ```python
        automation = await Automation.aread(id=UUID("b3514963-02b1-47a5-93d1-6eeb131041cb"))
        ```
        """
        pass

    @overload
    @classmethod
    async def read(cls, id: UUID, name: Optional[str] = ...) -> Self: ...

    @overload
    @classmethod
    async def read(cls, id: None = None, name: str = ...) -> Self: ...

    @classmethod
    @async_dispatch(aread)
    def read(cls, id: Optional[UUID] = None, name: Optional[str] = None) -> Self:
        """
        Read an automation by ID or name.

        Examples:

        ```python
        automation = Automation.read(name="woodchonk")
        ```

        ```python
        automation = Automation.read(id=UUID("b3514963-02b1-47a5-93d1-6eeb131041cb"))
        ```
        """
        pass

    async def adelete(self: Self) -> bool:
        """
        Asynchronously delete an automation.

        Examples:

        ```python
        auto = Automation.read(id = 123)
        await auto.adelete()
        ```
        """
        pass

    @async_dispatch(adelete)
    def delete(self: Self) -> bool:
        """
        Delete an automation.

        Examples:

        ```python
        auto = Automation.read(id = 123)
        auto.delete()
        ```
        """
        pass

    async def adisable(self: Self) -> bool:
        """
        Asynchronously disable an automation.

        Raises:
            ValueError: If the automation does not have an id
            PrefectHTTPStatusError: If the automation cannot be disabled

        Example:
        ```python
        auto = await Automation.aread(id = 123)
        await auto.adisable()
        ```
        """
        pass

    @async_dispatch(adisable)
    def disable(self: Self) -> bool:
        """
        Disable an automation.


        Raises:
            ValueError: If the automation does not have an id
            PrefectHTTPStatusError: If the automation cannot be disabled

        Example:
        ```python
        auto = Automation.read(id = 123)
        auto.disable()
        ```
        """
        pass

    async def aenable(self: Self) -> bool:
        """
        Asynchronously enable an automation.

        Raises:
            ValueError: If the automation does not have an id
            PrefectHTTPStatusError: If the automation cannot be enabled

        Example:
        ```python
        auto = await Automation.aread(id = 123)
        await auto.aenable()
        ```
        """
        pass

    @async_dispatch(aenable)
    def enable(self: Self) -> bool:
        """
        Enable an automation.

        Raises:
            ValueError: If the automation does not have an id
            PrefectHTTPStatusError: If the automation cannot be enabled

        Example:
        ```python
        auto = Automation.read(id = 123)
        auto.enable()
        ```
        """
        pass
