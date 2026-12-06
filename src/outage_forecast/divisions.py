"""US Census divisions by state FIPS code: the regional crew pools.

Regional mutual-assistance groups share crews across neighbouring states;
Census divisions are a neutral, public stand-in for those regions.
"""
DIVISIONS = {
    "New England": ["09", "23", "25", "33", "44", "50"],
    "Middle Atlantic": ["34", "36", "42"],
    "East North Central": ["17", "18", "26", "39", "55"],
    "West North Central": ["19", "20", "27", "29", "31", "38", "46"],
    "South Atlantic": ["10", "11", "12", "13", "24", "37", "45", "51", "54"],
    "East South Central": ["01", "21", "28", "47"],
    "West South Central": ["05", "22", "40", "48"],
    "Mountain": ["04", "08", "16", "30", "32", "35", "49", "56"],
    "Pacific": ["02", "06", "15", "41", "53"],
}
STATE_TO_DIVISION = {st: div for div, states in DIVISIONS.items() for st in states}
