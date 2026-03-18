from __future__ import annotations

import warnings
from pathlib import Path
from typing import (
    Annotated,
    Any,
    ClassVar,
    Iterable,
    Iterator,
    Optional,
)

import toml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
)

from prefect._internal.compatibility.backports import tomllib
from prefect.exceptions import ProfileSettingsValidationError
from prefect.settings.constants import DEFAULT_PROFILES_PATH
from prefect.settings.context import get_current_settings
from prefect.settings.legacy import Setting, _get_settings_fields
from prefect.settings.models.root import Settings
from prefect.utilities.collections import set_in_dict


def _cast_settings(
    settings: dict[str | Setting, Any] | Any,
) -> dict[Setting, Any]:
    """For backwards compatibility, allow either Settings objects as keys or string references to settings."""
    pass


############################################################################
# Profiles


class Profile(BaseModel):
    """A user profile containing settings."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="ignore", arbitrary_types_allowed=True
    )

    name: str
    settings: Annotated[dict[Setting, Any], BeforeValidator(_cast_settings)] = Field(
        default_factory=dict
    )
    source: Optional[Path] = None

    def to_environment_variables(self) -> dict[str, str]:
        """Convert the profile settings to a dictionary of environment variables."""
        pass

    def validate_settings(self) -> None:
        """
        Validate all settings in this profile by creating a partial Settings object
        with the nested structure properly constructed using accessor paths.
        """
        pass


class ProfilesCollection:
    """ "
    A utility class for working with a collection of profiles.

    Profiles in the collection must have unique names.

    The collection may store the name of the active profile.
    """

    def __init__(self, profiles: Iterable[Profile], active: str | None = None) -> None:
        self.profiles_by_name: dict[str, Profile] = {
            profile.name: profile for profile in profiles
        }
        self.active_name = active

    @property
    def names(self) -> set[str]:
        """
        Return a set of profile names in this collection.
        """
        pass

    @property
    def active_profile(self) -> Profile | None:
        """
        Retrieve the active profile in this collection.
        """
        pass

    def set_active(self, name: str | None, check: bool = True) -> None:
        """
        Set the active profile name in the collection.

        A null value may be passed to indicate that this collection does not determine
        the active profile.
        """
        pass

    def update_profile(
        self,
        name: str,
        settings: dict[Setting, Any],
        source: Path | None = None,
    ) -> Profile:
        """
        Add a profile to the collection or update the existing on if the name is already
        present in this collection.

        If updating an existing profile, the settings will be merged. Settings can
        be dropped from the existing profile by setting them to `None` in the new
        profile.

        Returns the new profile object.
        """
        pass

    def add_profile(self, profile: Profile) -> None:
        """
        Add a profile to the collection.

        If the profile name already exists, an exception will be raised.
        """
        pass

    def remove_profile(self, name: str) -> None:
        """
        Remove a profile from the collection.
        """
        pass

    def without_profile_source(self, path: Path | None) -> "ProfilesCollection":
        """
        Remove profiles that were loaded from a given path.

        Returns a new collection.
        """
        pass

    def to_dict(self) -> dict[str, Any]:
        """
        Convert to a dictionary suitable for writing to disk.
        """
        pass

    def __getitem__(self, name: str) -> Profile:
        pass

    def __iter__(self) -> Iterator[str]:
        pass

    def items(self) -> list[tuple[str, Profile]]:
        pass

    def __eq__(self, __o: object) -> bool:
        pass

    def __repr__(self) -> str:
        pass


def _read_profiles_from(path: Path) -> ProfilesCollection:
    """
    Read profiles from a path into a new `ProfilesCollection`.

    Profiles are expected to be written in TOML with the following schema:
        ```
        active = <name: Optional[str]>

        [profiles.<name: str>]
        <SETTING: str> = <value: Any>
        ```
    """
    pass


def _write_profiles_to(path: Path, profiles: ProfilesCollection) -> None:
    """
    Write profiles in the given collection to a path as TOML.

    Any existing data not present in the given `profiles` will be deleted.
    """
    pass


def load_profiles(include_defaults: bool = True) -> ProfilesCollection:
    """
    Load profiles from the current profile path. Optionally include profiles from the
    default profile path.
    """
    pass


def load_current_profile() -> Profile:
    """
    Load the current profile from the default and current profile paths.

    This will _not_ include settings from the current settings context. Only settings
    that have been persisted to the profiles file will be saved.
    """
    pass


def save_profiles(profiles: ProfilesCollection) -> None:
    """
    Writes all non-default profiles to the current profiles path.
    """
    pass


def load_profile(name: str) -> Profile:
    """
    Load a single profile by name.
    """
    pass


def update_current_profile(
    settings: dict[str | Setting, Any],
) -> Profile:
    """
    Update the persisted data for the profile currently in-use.

    If the profile does not exist in the profiles file, it will be created.

    Given settings will be merged with the existing settings as described in
    `ProfilesCollection.update_profile`.

    Returns:
        The new profile.
    """
    pass
