import orjson
from fastapi import Body, Response
from jinja2.exceptions import TemplateSyntaxError

from prefect.server.utilities.server import PrefectRouter
from prefect.server.utilities.user_templates import (
    TemplateSecurityError,
    validate_user_template,
)

router: PrefectRouter = PrefectRouter(tags=["Automations"])


# deprecated and can be removed after the ui removes its dependency on it
# use /templates/validate instead
@router.post(
    "/automations/templates/validate",
    response_class=Response,
)
@router.post(
    "/templates/validate",
    response_class=Response,
)
def validate_template(template: str = Body(default="")) -> Response:
    pass
