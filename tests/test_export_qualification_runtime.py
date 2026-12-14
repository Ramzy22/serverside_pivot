import asyncio
import os
from decimal import Decimal

import pytest

from pivot_engine.runtime.export_service import RuntimeExportService
from tests.export_qualification_fixture import (
    EXPECTED_ORDER,
    expected_export,
    qualification_response,
    qualification_state,
    read_csv_export,
    read_html_export,
    read_xlsx_export,
)


@pytest.mark.parametrize("requested, expected", [(None, "csv"), ("xls", "xlsx"), ("TSV", "tsv")])
def test_runtime_export_normalizes_supported_format(requested, expected):
    assert RuntimeExportService.normalize_export_format(requested) == expected


@pytest.mark.parametrize("requested", ["", 0, False, [], {}])
def test_runtime_export_rejects_supplied_falsy_non_formats(requested):
    with pytest.raises(ValueError, match="Unsupported export format"):
        RuntimeExportService.normalize_export_format(requested)


def test_runtime_export_rejects_unknown_format_without_creating_a_file():
    with pytest.raises(ValueError, match="Unsupported export format"):
        RuntimeExportService().build_export_payload(
            qualification_response(), qualification_state(), {"format": "pdf"}
        )


@pytest.mark.parametrize("export_format", ["csv", "tsv", "html", "xlsx"])
def test_runtime_exports_fixture_with_order_filter_totals_numeric_and_unicode(export_format):
    payload = RuntimeExportService().build_export_payload(
        qualification_response(),
        qualification_state(),
        {"format": export_format, "colIds": EXPECTED_ORDER},
    )
    try:
        if export_format == "csv":
            document = read_csv_export(payload["contentPath"])
        elif export_format == "tsv":
            document = read_csv_export(payload["contentPath"], delimiter="\t")
        elif export_format == "html":
            document = read_html_export(payload["contentPath"])
        else:
            document = read_xlsx_export(payload["contentPath"])
        assert document == expected_export(export_format)
    finally:
        if os.path.exists(payload["contentPath"]):
            os.remove(payload["contentPath"])


@pytest.mark.parametrize("paged", [False, True])
@pytest.mark.parametrize(("mode", "expected", "cell_type"), [
    (None, ("-1234567890123456.1234", "9007199254740993"), "s"),
    ("text", ("-1234567890123456.1234", "9007199254740993"), "s"),
    ("number", (-1234567890123460, 9007199254740990), "n"),
])
def test_runtime_xlsx_preserves_values_beyond_excel_numeric_precision(mode, expected, cell_type, paged):
    from openpyxl import load_workbook

    response = qualification_response()
    response.data = [{"_id": "Exact", "sales_sum": Decimal("-1234567890123456.1234"), "units_sum": 2**53 + 1}]
    request = {"format": "xlsx", "colIds": EXPECTED_ORDER, "style": {"decimalPlaces": 2}}
    if mode is not None:
        request["xlsxLargeNumbers"] = mode
    service = RuntimeExportService()
    if paged:
        async def pages():
            yield response

        payload = asyncio.run(service.build_paged_export(pages(), qualification_state(), request))
    else:
        payload = service.build_export_payload(response, qualification_state(), request)
    workbook = load_workbook(payload["contentPath"], read_only=True)
    try:
        label, sales, units = list(workbook.active.rows)[-1]
        assert label.value == "Exact"
        assert (sales.value, units.value) == expected
        assert sales.data_type == units.data_type == cell_type
        if mode == "number":
            assert sales.number_format == '#,##0.00'
    finally:
        workbook.close()
        os.remove(payload["contentPath"])
