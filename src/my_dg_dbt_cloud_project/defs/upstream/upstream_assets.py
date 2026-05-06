import dagster as dg


@dg.asset(
    key=["RAW_DATA", "locations"],
    description="Mock upstream asset representing raw locations data loaded into the warehouse.",
    group_name="RAW_DATA",
    kinds={"python"},
)
def locations() -> None:
    """Placeholder for the raw locations ingestion pipeline that feeds into locations_cleaned."""
    pass
