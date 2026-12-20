"""The ready-made views of the taxi demo. Each is a set of ordinary pivot options."""

TRIPS = {"field": "trips", "agg": "sum", "label": "Trips", "format": "fixed:0"}
SPEED = {"field": "mph", "agg": "weighted_avg", "weightField": "minutes", "label": "Speed (mph)", "format": "fixed:1"}
TIP_RATE = {"field": "tip_rate", "agg": "weighted_avg", "weightField": "card_fare", "label": "Tip rate", "format": "percent"}
AVERAGE_TIP = {"field": "tip", "agg": "avg", "label": "Average tip", "format": "currency"}
PRICE = {"field": "total", "agg": "avg", "label": "Average price", "format": "currency"}
MINUTES = {"field": "minutes", "agg": "avg", "label": "Minutes", "format": "fixed:0"}
MILES = {"field": "miles", "agg": "avg", "label": "Miles", "format": "fixed:1"}

FIELDS = [
    "pickup_borough", "pickup_zone", "dropoff_borough", "dropoff_zone", "airport",
    "weekday", "hour", "day", "payment",
    "trips", "miles", "minutes", "mph", "fare", "tip", "total", "tip_rate",
]


def _where(field, operator, value):
    return {field: {"operator": "AND", "conditions": [{"type": operator, "value": value}]}}


def _pivot(*, rows, values, columns=(), look=None, **options):
    return {
        "row_fields": rows,
        "col_fields": list(columns),
        "val_configs": values,
        "availableFieldList": FIELDS,
        "showRowTotals": False,
        "fitToWidth": True,
        "style": {"height": "760px", "width": "100%"},
        **options,
        "viewState": {"sidebarOpen": False, "spacingMode": 0, **(look or {})},
    }


QUESTIONS = {
    "When is traffic worst?": {
        "slug": "traffic",
        "hint": "Average speed for every hour of the week. Thursday at 3 PM crawls at **8 mph**. "
                "On Tuesday at 4 AM the cabs go nearly three times faster.",
        "pivot": _pivot(
            rows=["hour"], columns=["weekday"], values=[SPEED], decimalPlaces=1,
            look={"colorScaleMode": "table", "colorPalette": "redGreen"},
        ),
    },
    "Who tips best?": {
        "slug": "tips",
        "hint": "Tips as a share of the fare, for card payments. The Upper East Side leads Manhattan. "
                "Expand a borough to see its neighborhoods.",
        "pivot": _pivot(
            rows=["pickup_borough", "pickup_zone"], values=[TIP_RATE, AVERAGE_TIP, TRIPS], decimalPlaces=1,
            filters=_where("payment", "eq", "Card"),
            sorting=[{"id": "tip_rate_weighted_avg", "desc": True}],
            expanded={"Manhattan": True},
            look={
                "colorScaleMode": "col", "colorScaleColumns": ["tip_rate_weighted_avg"],
                "dataBarsColumns": ["trips_sum"],
                "columnDecimalOverrides": {"trips_sum": 0, "tip_avg": 2},
            },
        ),
    },
    "What does the airport cost?": {
        "slug": "airport",
        "hint": "The average all-in price and ride time to each airport. JFK from Manhattan: **$96 and 54 minutes**.",
        "pivot": _pivot(
            rows=["pickup_borough", "pickup_zone"], columns=["airport"], values=[PRICE, MINUTES],
            filters=_where("airport", "ne", "Not an airport"),
            expanded={"Manhattan": True},
            look={"colorScaleMode": "col", "colorPalette": "greenRed"},
        ),
    },
    "How did September go?": {
        "slug": "september",
        "hint": "Trips per day to every neighborhood. The first dip, on September 7, is Labor Day.",
        "pivot": _pivot(
            rows=["dropoff_borough", "dropoff_zone"], columns=["day"], fitToWidth=False,
            values=[{**TRIPS, "sparkline": {"enabled": True, "type": "area", "displayMode": "trend"}}],
            expanded={"Manhattan": True},
        ),
    },
    "Build your own": {
        "slug": "own",
        "hint": "Drag fields into rows, columns and values. The server recomputes the pivot, and the app never reruns.",
        "pivot": _pivot(
            rows=["pickup_borough", "dropoff_borough"], columns=["payment"], values=[TRIPS],
            look={"sidebarOpen": True},
        ),
    },
}
