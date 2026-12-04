import pandas as pd

from fetch_permits import clean_permits, merge_permits


def make_permit(permitnum, estprojectcost="1000", issueddate="2026-11-20T00:00:00.000"):
    """Build one fake permit row with every column the API sends that we keep."""
    return {
        "permitnum": permitnum,
        "statuscurrent": "Issued Permit",
        "applieddate": "2026-11-01T00:00:00.000",
        "issueddate": issueddate,
        "permittypemapped": "Building",
        "workclassgroup": "New",
        "communityname": "BRIDGELAND",
        "housingunits": "1",
        "estprojectcost": estprojectcost,
        "totalsqft": "1200",
    }


def test_removes_duplicate_permits():
    raw = pd.DataFrame([
        make_permit("BP1"),
        make_permit("BP1"),
        make_permit("BP2"),
    ])

    clean = clean_permits(raw)

    assert len(clean) == 2


def test_bad_cost_becomes_blank_and_good_cost_becomes_number():
    raw = pd.DataFrame([
        make_permit("BP1", estprojectcost="N/A"),
        make_permit("BP2", estprojectcost="2500"),
    ])

    clean = clean_permits(raw)

    assert pd.isna(clean["estprojectcost"].iloc[0])
    assert clean["estprojectcost"].iloc[1] == 2500.0


def test_dates_are_converted_to_real_dates():
    raw = pd.DataFrame([make_permit("BP1")])

    clean = clean_permits(raw)

    assert pd.api.types.is_datetime64_any_dtype(clean["issueddate"])


def test_keeps_only_selected_columns():
    row = make_permit("BP1")
    row["latitude"] = "51.05"
    raw = pd.DataFrame([row])

    clean = clean_permits(raw)

    assert "latitude" not in clean.columns


def test_merge_keeps_new_version_and_adds_new_permits():
    existing = clean_permits(pd.DataFrame([
        make_permit("BP1"),
        make_permit("BP2"),
    ]))
    existing["statuscurrent"] = "Issued Permit"

    new = clean_permits(pd.DataFrame([
        make_permit("BP2"),
        make_permit("BP3"),
    ]))
    new["statuscurrent"] = "Completed"

    combined = merge_permits(existing, new)

    assert len(combined) == 3
    bp2_status = combined.loc[combined["permitnum"] == "BP2", "statuscurrent"].iloc[0]
    assert bp2_status == "Completed"
