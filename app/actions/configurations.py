from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions, OptionalStringType
from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration

# Druid's API host, as every Gundi v1 integration was set up with it. A connection's base URL,
# when set, takes its place.
DEFAULT_ENDPOINT = "https://www.ecotopiago.com"


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    username: str = Field(
        ...,
        title="Username",
        description="The username of the Ecotopia account the tags are registered to.",
    )
    password: SecretStr = Field(
        ...,
        title="Password",
        description="The password of the Ecotopia account.",
        format="password",
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["username", "password"],
    )

    @validator("username")
    def username_is_not_blank(cls, value: str) -> str:
        # Kept as typed otherwise: the username is part of Druid's password hash, so trimming
        # spaces inside it would change the hash.
        if not value.strip():
            raise ValueError("the username must not be blank")
        return value

    @validator("password")
    def password_is_not_blank(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("the password must not be blank")
        return value


class PullObservationsConfig(PullActionConfiguration):
    latest_fixes_for_new_devices: int = Field(
        250,
        title="Past fixes for new devices",
        ge=1,
        le=1000,
        description=(
            "The first time a device is seen, how many of its most recent GPS fixes, and as many "
            "ARGOS fixes, to bring in. After that, each run only fetches fixes newer than the last one received."
        ),
    )

    subject_type: OptionalStringType = Field(
        None,
        title="Subject type",
        description=(
            "The EarthRanger subject type given to birds and animals seen for the first time, for example "
            "cape_vulture or elephant. Leave empty to keep EarthRanger's default. Birds and animals already "
            "in EarthRanger keep their type."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "latest_fixes_for_new_devices", "subject_type"],
    )

    @validator("subject_type", pre=True)
    def _blank_subject_type_is_none(cls, value):
        # Only blank text means "no subject type"; anything else is left for the type to validate.
        if isinstance(value, str):
            return value.strip() or None
        return value
