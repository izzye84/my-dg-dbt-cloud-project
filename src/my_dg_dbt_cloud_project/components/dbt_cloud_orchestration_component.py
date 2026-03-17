"""dbt Cloud orchestration component with demo mode support.

This component uses Dagster to schedule runs/materializations of your dbt Cloud
assets, either on a cron schedule or based on upstream dependencies.
"""

from collections.abc import Mapping
from typing import Annotated, Any, Optional

import dagster as dg
from dagster.components.utils.translation import TranslationFn, TranslationFnResolver
from pydantic import field_validator
from dagster_dbt import (
    DagsterDbtTranslator,
    DbtCloudCredentials,
    DbtCloudWorkspace,
    build_dbt_cloud_polling_sensor,
    dbt_cloud_assets,
)


class _DbtCloudComponentTranslator(DagsterDbtTranslator):
    """Wrapper translator that applies a translation function to asset specs."""

    def __init__(self, translation_fn: Optional[TranslationFn[Mapping[str, Any]]] = None):
        self._translation_fn = translation_fn
        super().__init__()

    def get_asset_spec(self, manifest: Mapping[str, Any], unique_id: str, project) -> dg.AssetSpec:
        """Get asset spec, applying translation function if provided."""
        base_spec = super().get_asset_spec(manifest, unique_id, project)

        if self._translation_fn is None:
            return base_spec

        # Extract dbt node properties from manifest
        dbt_resource_props = manifest["nodes"].get(unique_id) or manifest["sources"].get(unique_id)

        return self._translation_fn(base_spec, dbt_resource_props)


class DbtCloudOrchestrationComponent(dg.Component, dg.Model, dg.Resolvable):
    """Component for dbt Cloud orchestration.

    In real mode, this component:
    - Creates materializable dbt Cloud assets
    - Triggers dbt Cloud jobs from Dagster
    - Applies automation conditions for scheduling
    - Provides a polling sensor to monitor job execution

    """

    account_id: int
    access_url: str = "https://cloud.getdbt.com"
    token: str = ""
    project_id: int
    environment_id: Optional[int] = None
    translation: Annotated[
        Optional[TranslationFn[Mapping[str, Any]]],
        TranslationFnResolver(template_vars_for_translation_fn=lambda data: {"node": data}),
    ] = None

    @field_validator("environment_id", mode="before")
    @classmethod
    def coerce_empty_string_to_none(cls, v):
        if v == "" or v is None:
            return None
        return v

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build real dbt Cloud orchestration definitions."""

        # Create credentials and workspace
        credentials = DbtCloudCredentials(
            account_id=int(self.account_id),
            token=dg.EnvVar("DBT_CLOUD_TOKEN") if self.token == "${DBT_CLOUD_TOKEN}" else self.token,
            access_url=self.access_url
        )

        workspace = DbtCloudWorkspace(
            credentials=credentials,
            project_id=int(self.project_id),
            environment_id=self.environment_id
        )

        # Create translator with translation function if provided
        translator = _DbtCloudComponentTranslator(translation_fn=self.translation)

        # Create dbt Cloud assets that can be materialized
        @dbt_cloud_assets(
            workspace=workspace,
            dagster_dbt_translator=translator,
            name="dbt_cloud_orchestrated_assets",
        )
        def dbt_cloud_orchestrated_assets(context: dg.AssetExecutionContext, dbt_cloud: DbtCloudWorkspace):
            """Materializable dbt Cloud assets triggered by Dagster."""
            yield from dbt_cloud.cli(args=["build"], context=context).wait()

        # Build polling sensor to monitor job execution
        dbt_cloud_sensor = build_dbt_cloud_polling_sensor(
            workspace=workspace,
        )

        return dg.Definitions(
            assets=[dbt_cloud_orchestrated_assets],
            resources={"dbt_cloud": workspace},
            sensors=[dbt_cloud_sensor]
        )
