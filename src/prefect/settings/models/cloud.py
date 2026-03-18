import re
from typing import ClassVar, Optional

from pydantic import Field, model_validator
from pydantic_settings import SettingsConfigDict
from typing_extensions import Self

from prefect.settings.base import (
    PrefectBaseSettings,
    build_settings_config,
)


def default_cloud_ui_url(settings: "CloudSettings") -> Optional[str]:
    pass


class CloudSettings(PrefectBaseSettings):
    """
    Settings for interacting with Prefect Cloud
    """

    model_config: ClassVar[SettingsConfigDict] = build_settings_config(("cloud",))

    api_url: str = Field(
        default="https://api.prefect.cloud/api",
        description="API URL for Prefect Cloud. Used for authentication with Prefect Cloud.",
    )

    enable_orchestration_telemetry: bool = Field(
        default=True,
        description="Whether or not to enable orchestration telemetry.",
    )

    max_log_size: int = Field(
        default=25_000,
        description="Maximum size in characters for a single log when sending logs to Prefect Cloud.",
    )

    ui_url: Optional[str] = Field(
        default=None,
        description="The URL of the Prefect Cloud UI. If not set, the client will attempt to infer it.",
    )

    @model_validator(mode="after")
    def post_hoc_settings(self) -> Self:
        """refactor on resolution of https://github.com/pydantic/pydantic/issues/9789

        we should not be modifying __pydantic_fields_set__ directly, but until we can
        define dependencies between defaults in a first-class way, we need clean up
        post-hoc default assignments to keep set/unset fields correct after instantiation.
        """
        pass
