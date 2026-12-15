import h3
import pandas as pd

from lightsout import viz


def test_build_map_writes_title_and_both_ranks(tmp_path):
    cell = h3.latlng_to_cell(40.7198, -73.9875, 10)
    ring = list(h3.grid_disk(cell, 1))
    cells = pd.DataFrame({"cell": ring, "borough": "MANHATTAN", "score": [5.0 - i * 0.5 for i in range(len(ring))],
                          "outage_nights": [100.0 + i for i in range(len(ring))]})
    cells["expected"] = cells["score"] * cells["outage_nights"] / 365
    ranked = pd.DataFrame({
        "unique_key": [1, 2], "created_ts": ["2025-11-26 11:19:00", "2026-11-04 18:04:00"], "days_open": [351, 8],
        "descriptor": "Street Light Out", "borough": "MANHATTAN", "incident_address": [None, "1 MAIN STREET"],
        "intersection_street_1": ["ESSEX STREET", None], "intersection_street_2": ["RIVINGTON STREET", None],
        "lat": [40.7198, 40.7198], "lon": [-73.9875, -73.9875], "score": [5.78, 4.97], "y": [34, 29],
        "rank_by_score": [1, 2], "rank_by_arrival": [2, 1],
    })
    out = viz.build_map(cells, ranked, tmp_path / "map.html", capture={"score_top10": 0.313, "arrival_top10": 0.092})
    page = out.read_text()
    assert "Which broken streetlights to fix first" in page
    assert "about <b>3 times as many</b>" in page and "<b>31%</b>" in page and "<b>9%</b>" in page
    # plain dots, no numbered pins and no grouping; the key's dot bar names the ranks each colour holds
    assert "lo-pin" not in page and "under this pin" not in page
    assert ('<button type="button" class="lo-band" data-band="0" aria-pressed="false"><span data-c="0"></span>1 to 2</button></div>'
            in page)
    # the dots keep one set of colours on every layer, and no layer's blocks share their orange
    assert page.count('"dots": ["#6f2b0e", "#c4501f", "#f1936f"]') == 1 and "#eb6834" not in page
    assert "fix-first list, by score" in page and "Place in line if fixed in the order reported" in page
    # two reports at the same spot become one dot and one popup, but keep a list row each
    assert '"n": "1, 2"' in page and "2 open 311 complaints at this corner" in page
    assert '<span class="lo-num" data-c="0">2</span>' in page and "same corner as" not in page
    assert "Essex Street and Rivington Street" in page and "Snapshot: <b>12 November 2026</b>" in page
    # street numbers read the way New Yorkers say them; 11 to 13 take "th"
    assert viz._where({"intersection_street_1": "8 AVENUE", "intersection_street_2": "WEST 112 STREET"}) \
        == "8th Avenue and West 112th Street"
    assert viz._where({"incident_address": "712 7 AVENUE"}) == "712 7th Avenue"
