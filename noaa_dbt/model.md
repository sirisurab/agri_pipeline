```mermaid
erDiagram

    station_dt_facts }o--|| stations : has
    station_yr_facts }o--|| stations : has
    station_dt_facts }o--|| crops : "maps to"
    station_dt_facts }o--|| station_yr_facts : "maps to"
    regions ||--|{ region_states : "belongs to"
    stations }|--|| region_states : "belongs to"
    regions ||--o{ crop_region : "maps to"
    crop_region }o--|| crops : "maps to"

    station_dt_facts {
        station_id varchar
        date date
        tmax double
        tmin double
        year integer
    }

    station_yr_facts {
        station_id varchar
        year integer
        first_fall_frost_dt date
        last_spring_frost_dt date
    }

    stations {
        station_id varchar
        latitude double
        longitude double
        name varchar
        elevation double
        state varchar
        is_gsn boolean
        hcn_crn_flag varchar
        wmo_id integer
    }

    crops {
        crop_id integer
        name varchar
        base_temp double
        upper_cap double
        calc_method varchar
    }

    regions {
        region_id integer
        name varchar
    }

    crop_region {
        crop_id integer
        region_id integer
        planting_dt date
        season_start_dt date
        season_end_dt date
    }

    region_states {
        region_id integer
        state varchar
    }

```