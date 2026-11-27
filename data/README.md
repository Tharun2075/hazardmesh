# data/

`osm-segments-blr.csv`: named primary/secondary/tertiary roads in a Bengaluru box
(lat 12.900-12.990, lon 77.600-77.665: Koramangala, HSR Layout, Indiranagar), one row per OSM node
along each way. Columns: `way_id, seq, node_id, lat, lon, street_name, highway, oneway`.
Rows of different ways that share a `node_id` are road junctions.

Source: OpenStreetMap via the Overpass API, exported 27 Nov 2026, baked by
`tools/bake_osm_segments.py` (the query is in that file).
Only public road geometry is included; no landuse, military or other restricted features.

Map data (c) OpenStreetMap contributors, available under the Open Database License (ODbL) 1.0,
https://www.openstreetmap.org/copyright . This file is a derived database under the same licence.
