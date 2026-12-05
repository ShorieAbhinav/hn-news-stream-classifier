# Kibana evidence

- `kibana_01_*.jpg` through `kibana_04_*.jpg` are unaltered captures of the saved Lens chart on Sarah's localhost Kibana. UTC is recorded in the filenames. `kibana_captures.csv` gives Chicago time, actual elapsed time, source offsets, and the paired Elasticsearch snapshots.
- `kibana_top10_actual_2026-11-17_0803.png` is Sarah's original chart screenshot. `editor_lens_setup_actual_2026-11-17_0752.png` shows the earlier chart configuration.
- The captured Lens chart ranks `entity.keyword` by maximum cumulative `count`, with ten values and the Other bucket disabled. `config/kibana_saved_objects.ndjson` contains the actual Lens and data view definitions.
- The three pipeline PNGs are explanatory diagrams from the updated project package.
