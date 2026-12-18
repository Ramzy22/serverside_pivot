"""Serve the flagship parity fixture through the product's AG Grid SSRM endpoints (local certification only).

    python scripts/ssrm_reference_backend.py [--port 8767]

Routes: ``POST /v1/ssrm/{flagship,edge}/rows`` and ``.../filter-values``. Point the reference app at them with
``REFERENCE_SSRM_BACKEND=http://127.0.0.1:8767/v1/ssrm/flagship`` (``reference/ag_grid_36_2``). ``/contract``
is a bare AG Grid page over the ``edge`` dataset (NULL and 2^53+1 group members, 18-digit decimals, a colId
that is not its field), configured exactly as ``transport/ssrm.py`` documents.
Binds to 127.0.0.1 with one local viewer principal: never expose it.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "data" / "flagship_parity_rows.json"
AG_GRID_UMD = ROOT / "reference" / "ag_grid_36_2" / "node_modules" / "ag-grid-enterprise" / "dist" / "ag-grid-enterprise.min.js"
CONTRACT_PAGE = Path(__file__).with_name("ssrm_contract_page.html")


def edge_table():
    from decimal import Decimal

    import pyarrow as pa

    return pa.table({
        "id": pa.array([1, 2, 3, 4, 5], pa.int64()),
        "region": pa.array(["N", None, None, "S", "S"], pa.string()),
        "big": pa.array([9007199254740993, 9007199254740993, 7, 7, 7], pa.int64()),
        "amount": pa.array([Decimal("1.123456789012345678"), Decimal("1.123456789012345679"), Decimal("2"),
                            Decimal("3"), Decimal("-4")], pa.decimal128(38, 18)),
        "signed": pa.array([-10, 1, 2, 5, -7], pa.int64()),
    })


def build_app():
    import pyarrow as pa
    from fastapi import FastAPI

    from pivot_engine import create_tanstack_adapter
    from pivot_engine.runtime import PivotRuntimeService, register_ssrm_api
    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.transport.ssrm import SsrmOptions

    rows = json.loads(FIXTURE.read_text(encoding="utf-8"))["rows"]
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("flagship", pa.Table.from_pylist(rows))
    adapter.controller.load_data_from_arrow("edge", edge_table())
    service = PivotRuntimeService(adapter_getter=lambda: adapter)

    class LocalViewer:
        id, attributes, role = "local-certification", {}, "viewer"

    async def current_user():
        return LocalViewer()

    app = FastAPI()
    register_ssrm_api(
        app, lambda: service, current_user_dependency=current_user,
        dataset_authorizer=RuntimeDatasetAuthorizer(
            {name: {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}} for name in ("flagship", "edge")}),
        # The reference grid: serverSidePivotResultFieldSeparator '|', pivotRowTotals 'after'.
        options=SsrmOptions(pivot_result_field_separator="|", pivot_row_total_label="Total",
                            record_keys={"edge": ("id",)},
                            column_fields={"edge": {"place": "region", "region": "amount"}}),
    )

    from fastapi.responses import FileResponse

    @app.get("/contract")
    def contract_page():
        return FileResponse(CONTRACT_PAGE, media_type="text/html")

    @app.get("/contract/ag-grid-enterprise.min.js")
    def contract_grid():
        return FileResponse(AG_GRID_UMD, media_type="text/javascript")

    return app


def main() -> None:
    import uvicorn

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8767)
    args = parser.parse_args()
    uvicorn.run(build_app(), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
