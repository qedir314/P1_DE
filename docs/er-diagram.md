# Gold star schema

The grain of the fact table `gold.fact_earthquake` is one row per earthquake event.

```mermaid
erDiagram
    dim_date ||--o{ fact_earthquake : "date_key"
    dim_network ||--o{ fact_earthquake : "network_key"
    dim_magnitude_type ||--o{ fact_earthquake : "mag_type_key"
    dim_event_type ||--o{ fact_earthquake : "event_type_key"
    dim_earthquake ||--o| fact_earthquake : "earthquake_key, current version"
    fact_event_time ||--o| fact_earthquake : "event_id, event_time"

    fact_event_time {
        text event_id PK "one allowed event_time per event"
        timestamptz event_time UK "unique with event_id"
    }

    fact_earthquake {
        text event_id PK "degenerate dimension"
        bigint earthquake_key FK
        int date_key FK
        int network_key FK
        int mag_type_key FK
        int event_type_key FK
        timestamptz event_time PK "partition key"
        float8 latitude
        float8 longitude
        float8 depth_km "NULL"
        numeric magnitude "NUMERIC(4,2), NULL"
        int significance "NULL"
        int felt_reports "NULL"
        int station_count "NULL"
        numeric cdi "NUMERIC(4,2), NULL"
        numeric mmi "NUMERIC(4,2), NULL"
        float8 azimuthal_gap "NULL"
        float8 rms "NULL"
        timestamptz source_updated_at
        uuid run_id
        timestamptz loaded_at
    }

    dim_earthquake {
        bigint earthquake_key PK "identity, one per version"
        text event_id UK "unique with valid_from; one current row per event"
        text title "NULL"
        text place "NULL"
        text region
        text status
        text alert "NULL"
        boolean tsunami
        text url "NULL"
        timestamptz valid_from UK
        timestamptz valid_to "9999-12-31 for the current version"
        boolean is_current
        text record_hash
        uuid run_id
    }

    dim_date {
        int date_key PK "yyyymmdd"
        date full_date UK
        int year
        int quarter
        int month
        text month_name
        int day
        int day_of_week "1 Monday to 7 Sunday"
        boolean is_weekend
    }

    dim_network {
        int network_key PK "identity"
        text network_code UK
    }

    dim_magnitude_type {
        int mag_type_key PK "identity"
        text mag_type UK "includes unknown for NULL"
    }

    dim_event_type {
        int event_type_key PK "identity"
        text event_type UK
    }
```

- **SCD Type 2:** `dim_earthquake` keeps one row per version of an event (`valid_from` to `valid_to`,
  `is_current`). The fact points to the current version.
- **Type 1:** `dim_network`, `dim_magnitude_type` and `dim_event_type` get a new row for a new value;
  nothing is versioned.
- **Degenerate dimension:** `event_id` in the fact is the USGS id. It has no dimension table of its
  own. Since the fact is partitioned by year (migration 011), its primary key is
  `(event_id, event_time)`; `gold.fact_event_time` (migration 012) and the fact's foreign key to it
  keep `event_id` unique in the database (contract section 7).
- `dim_date` is filled once by migration 006 for 2000-01-01 to 2035-12-31.
