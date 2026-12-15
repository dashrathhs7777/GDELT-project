"""GDELT 1.0 event schema (58 columns, tab-separated, no header).

Indices verified against a real file (20240101.export.CSV: 67,623 rows, 58 columns, unique IDs).
Only the fields we actually use are named here; the rest are kept positional.
"""

# Index -> name for the fields the project uses (GDELT 1.0 Event table)
USED = {
    0: "GLOBALEVENTID",
    1: "SQLDATE",          # YYYYMMDD
    5: "Actor1Code",       # full CAMEO actor code, e.g. "OPP", "ISRGOV"; verified 2024-04-01
    6: "Actor1Name",
    7: "Actor1CountryCode",   # verified on real data 2024-01-01 (6 is Actor1Name)
    15: "Actor2Code",      # verified 2024-04-01
    16: "Actor2Name",
    17: "Actor2CountryCode",  # verified (16 is Actor2Name)
    26: "EventCode",
    28: "EventRootCode",   # CAMEO root 01-20
    29: "QuadClass",       # 1 verbal coop, 2 material coop, 3 verbal conflict, 4 material conflict
    30: "GoldsteinScale",
    31: "NumMentions",
    33: "NumArticles",
    34: "AvgTone",
    50: "ActionGeo_FullName",  # e.g. "Delaware County, Pennsylvania, United States"; verified 2024-04-01
    51: "ActionGeo_CountryCode",
    56: "DATEADDED",        # YYYYMMDD; the date the event entered the daily file
    57: "SOURCEURL",
}

# All 58 column names of a GDELT 1.0 daily export, in file order (official codebook names).
ALL_COLUMNS = """GLOBALEVENTID SQLDATE MonthYear Year FractionDate Actor1Code Actor1Name Actor1CountryCode
Actor1KnownGroupCode Actor1EthnicCode Actor1Religion1Code Actor1Religion2Code Actor1Type1Code Actor1Type2Code
Actor1Type3Code Actor2Code Actor2Name Actor2CountryCode Actor2KnownGroupCode Actor2EthnicCode Actor2Religion1Code
Actor2Religion2Code Actor2Type1Code Actor2Type2Code Actor2Type3Code IsRootEvent EventCode EventBaseCode EventRootCode
QuadClass GoldsteinScale NumMentions NumSources NumArticles AvgTone Actor1Geo_Type Actor1Geo_FullName
Actor1Geo_CountryCode Actor1Geo_ADM1Code Actor1Geo_Lat Actor1Geo_Long Actor1Geo_FeatureID Actor2Geo_Type
Actor2Geo_FullName Actor2Geo_CountryCode Actor2Geo_ADM1Code Actor2Geo_Lat Actor2Geo_Long Actor2Geo_FeatureID
ActionGeo_Type ActionGeo_FullName ActionGeo_CountryCode ActionGeo_ADM1Code ActionGeo_Lat ActionGeo_Long
ActionGeo_FeatureID DATEADDED SOURCEURL""".split()  # noqa: SIM905  (one name per word reads better than a 58-item literal)
assert len(ALL_COLUMNS) == 58 and all(ALL_COLUMNS[i] == n for i, n in USED.items())

# Daily files contain late-reported events whose SQLDATE is far in the past (seen in the pilot:
# dates back to 2014). Keep only events with DATEADDED - SQLDATE <= MAX_LAG_DAYS. Decision logged
# in docs/project/decision-log.md; must be identical in Spark, MapReduce and local code.
MAX_LAG_DAYS = 7

# Project event groups (CAMEO root codes): 14 = protest, 15-20 = conflict/force, 03-08 = cooperation
PROTEST_ROOTS = {"14"}
CONFLICT_ROOTS = {"15", "16", "17", "18", "19", "20"}
COOPERATION_ROOTS = {"03", "04", "05", "06", "07", "08"}
GROUPS = ("protest", "conflict", "cooperation", "other")

# CAMEO root code -> short verb phrase (CAMEO codebook, top level)
ROOT_NAMES = {
    "01": "Make public statement", "02": "Appeal", "03": "Express intent to cooperate",
    "04": "Consult", "05": "Engage in diplomatic cooperation", "06": "Engage in material cooperation",
    "07": "Provide aid", "08": "Yield", "09": "Investigate", "10": "Demand", "11": "Disapprove",
    "12": "Reject", "13": "Threaten", "14": "Protest", "15": "Exhibit force posture",
    "16": "Reduce relations", "17": "Coerce", "18": "Assault", "19": "Fight",
    "20": "Use unconventional mass violence",
}

# Near-duplicates: GDELT often codes one real-world event several times, once per article,
# each with its own GLOBALEVENTID. Following Hong et al. (2025, Data 10(10):158), records with the
# same participants, event type and location within the same day are treated as one event.
# Those authors measured about 20% redundancy this way. The key, in this order:
NEAR_DUP_KEY = ("SQLDATE", "Actor1Code", "Actor2Code", "EventCode", "ActionGeo_FullName")
