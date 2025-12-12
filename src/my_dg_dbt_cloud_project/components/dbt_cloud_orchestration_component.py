"""dbt Cloud orchestration component with demo mode support.

This component uses Dagster to schedule runs/materializations of your dbt Cloud
assets, either on a cron schedule or based on upstream dependencies.
"""

from typing import Optional, Type

import dagster as dg
from dagster_dbt import (
    DagsterDbtTranslator,
    DbtCloudCredentials,
    DbtCloudWorkspace,
    build_dbt_cloud_polling_sensor,
    dbt_cloud_assets,
)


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
    environment_id: int
    translation: Optional[Type[DagsterDbtTranslator]] = None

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
            environment_id=int(self.environment_id)
        )

        # Instantiate the translator if a custom class is provided
        translator = None
        if self.translation is not None:
            translator = self.translation()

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