#from collections.abc import Mapping
#import os
#from typing import Any, Optional
#
#import dagster as dg
#from dagster_dbt.cloud_v2.asset_decorator import dbt_cloud_assets
#from dagster_dbt.cloud_v2.resources import DbtCloudCredentials, DbtCloudWorkspace
#from dagster_dbt.cloud_v2.sensor_builder import build_dbt_cloud_polling_sensor
#from dagster_dbt import DagsterDbtTranslator
#
#from pathlib import Path
#
#
## Define credentials
#creds = DbtCloudCredentials(
#    account_id=os.getenv("DBT_CLOUD_ACCOUNT_ID"),
#    access_url=os.getenv("DBT_CLOUD_ACCESS_URL"),
#    token=os.getenv("DBT_CLOUD_TOKEN"),
#)
#
## Define the worskpace
#workspace = DbtCloudWorkspace(
#    credentials=creds,
#    project_id=os.getenv("DBT_CLOUD_PROJECT_ID"),
#    environment_id=os.getenv("DBT_CLOUD_ENVIRONMENT_ID"),
#)
#
#class CustomDagsterDbtTranslator(DagsterDbtTranslator):
#    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> Optional[str]:
#        # Get the file path of the dbt model
#        file_path = dbt_resource_props.get("original_file_path", "")
#        
#        # Extract the directory name from the path
#        # For example: "models/staging/customers.sql" -> "staging"
#        path_parts = Path(file_path).parts
#        
#        # Skip 'models' directory and get the subdirectory
#        if len(path_parts) > 1 and path_parts[0] == "models":
#            if len(path_parts) > 2:
#                # Return the subdirectory as the group name
#                return path_parts[1]
#        
#        # Fallback to default behavior if path doesn't match expected structure
#        return super().get_group_name(dbt_resource_props)
#
#
## Builds your asset graph in a materializable way
#@dbt_cloud_assets(workspace=workspace,
#                  dagster_dbt_translator=CustomDagsterDbtTranslator())
#def my_dbt_cloud_assets(context: dg.AssetExecutionContext, dbt_cloud: DbtCloudWorkspace):
#    yield from dbt_cloud.cli(args=["build"], context=context).wait()
#
#defs = dg.Definitions(
#    assets=[my_dbt_cloud_assets],
#    resources={
#        "dbt_cloud": workspace,
#    },  
#)