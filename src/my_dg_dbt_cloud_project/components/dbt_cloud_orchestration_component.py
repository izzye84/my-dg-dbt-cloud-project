from collections.abc import Mapping
from dataclasses import replace
from functools import cached_property
from typing import Annotated, Any, Optional

import dagster as dg
from dagster.components.utils.translation import (
    ComponentTranslator,
    TranslationFn,
    TranslationFnResolver,
    create_component_translator_cls,
)
from dagster_dbt import DagsterDbtTranslator, DbtCloudComponent
from dagster_dbt.asset_utils import get_node


class DbtCloudOrchestrationComponent(DbtCloudComponent):
    """dbt Cloud component with Jinja2 translator support."""

    translation: Annotated[
        Optional[TranslationFn[Mapping[str, Any]]],
        TranslationFnResolver(template_vars_for_translation_fn=lambda data: {"node": data}),
    ] = None

    @cached_property
    def _base_translator(self) -> DagsterDbtTranslator:
        settings = replace(self.translation_settings, enable_code_references=False)
        return DagsterDbtTranslator(settings)

    def get_asset_spec(
        self, manifest: Mapping[str, Any], unique_id: str, project
    ) -> dg.AssetSpec:
        return self._base_translator.get_asset_spec(manifest, unique_id, project)

    def get_asset_check_spec(
        self, asset_spec: dg.AssetSpec, manifest: Mapping[str, Any], unique_id: str, project
    ) -> dg.AssetCheckSpec | None:
        return self._base_translator.get_asset_check_spec(asset_spec, manifest, unique_id, project)

    @cached_property
    def translator(self) -> DagsterDbtTranslator:
        settings = replace(self.translation_settings, enable_code_references=False)
        return DbtCloudOrchestrationComponentTranslator(self, settings)


class DbtCloudOrchestrationComponentTranslator(
    create_component_translator_cls(DbtCloudOrchestrationComponent, DagsterDbtTranslator),
    ComponentTranslator[DbtCloudOrchestrationComponent],
):
    def __init__(
        self,
        component: DbtCloudOrchestrationComponent,
        settings: Any,
    ):
        self._component = component
        super().__init__(settings)

    def get_asset_spec(
        self, manifest: Mapping[str, Any], unique_id: str, project
    ) -> dg.AssetSpec:
        base_spec = super().get_asset_spec(manifest, unique_id, project)
        if self.component.translation is None:
            return base_spec
        return self.component.translation(base_spec, get_node(manifest, unique_id))
