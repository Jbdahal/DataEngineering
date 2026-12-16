-- QUESTION A: What are the demographic differences (e.g., age group distribution, household size) 
-- between the top 13 performing and lowest 13 performing LGAs based on estimated revenue per active listing
-- over the last 12 months? 

with lga_performance as (
    select
        l.lga_code,
        l.lga_name,
        count(distinct m.month_start) as months_observed,
        count(*) filter (where d.has_availability is true)
            as active_listing_months,
        count(*) filter (
            where d.has_availability is true and f.estimated_revenue is null
        ) as active_observations_missing_revenue,
        avg(f.estimated_revenue) filter (where d.has_availability is true)
            as average_estimated_revenue_per_active_listing
    from dbt_jdahal_gold.fct_listing_month as f
    join dbt_jdahal_gold.dim_listing as d on f.listing_key = d.listing_key
    join dbt_jdahal_gold.dim_lga as l on f.listing_lga_key = l.lga_key
    join dbt_jdahal_gold.dim_month as m on f.month_key = m.month_key
    where m.month_start >= date '2020-05-01'
      and m.month_start < date '2021-05-01'
    group by l.lga_code, l.lga_name
    having count(*) filter (where d.has_availability is true) > 0
       and avg(f.estimated_revenue) filter (where d.has_availability is true) is not null
),
ranked as (
    select
        lga_performance.*,
        -- Deterministic code tie-breaker yields exactly three LGAs in each group.
        row_number() over (
            order by average_estimated_revenue_per_active_listing desc, lga_code
        ) as top_rank,
        row_number() over (
            order by average_estimated_revenue_per_active_listing asc, lga_code
        ) as bottom_rank
    from lga_performance
),
selected_lgas as (
    select 'TOP 3' as performance_group, top_rank as group_rank, ranked.*
    from ranked where top_rank <= 3
    union all
    select 'BOTTOM 3', bottom_rank, ranked.*
    from ranked where bottom_rank <= 3
)
select
    s.performance_group,
    s.group_rank,
    s.lga_code,
    s.lga_name,
    s.months_observed,
    s.active_listing_months,
    s.active_observations_missing_revenue,
    round(s.average_estimated_revenue_per_active_listing, 2)
        as average_estimated_revenue_per_active_listing,
    g1.tot_p_p as census_total_population,
    round(100.0 * (g1.age_0_4_yr_p + g1.age_5_14_yr_p)
        / nullif(g1.tot_p_p, 0), 2) as population_age_0_14_pct,
    round(100.0 * (g1.age_15_19_yr_p + g1.age_20_24_yr_p
                  + g1.age_25_34_yr_p)
        / nullif(g1.tot_p_p, 0), 2) as population_age_15_34_pct,
    round(100.0 * (g1.age_35_44_yr_p + g1.age_45_54_yr_p
                  + g1.age_55_64_yr_p)
        / nullif(g1.tot_p_p, 0), 2) as population_age_35_64_pct,
    round(100.0 * (g1.age_65_74_yr_p + g1.age_75_84_yr_p + g1.age_85ov_p)
        / nullif(g1.tot_p_p, 0), 2) as population_age_65_plus_pct,
    g2.median_age_persons,
    g2.average_household_size,
    g2.median_tot_hhd_inc_weekly,
    g2.median_rent_weekly,
    g2.median_mortgage_repay_monthly,
    g1.census_year as g01_census_year,
    g2.census_year as g02_census_year
from selected_lgas as s
-- Preserve selected LGAs even if a Census record is unavailable.
left join dbt_jdahal_gold.ref_census_g01 as g1
    on s.lga_code = g1.lga_code and g1.census_year = 2016
left join dbt_jdahal_gold.ref_census_g02 as g2
    on s.lga_code = g2.lga_code and g2.census_year = 2016
order by
    case when s.performance_group = 'TOP 3' then 0 else 1 end,
    s.group_rank;


-- QUESTION B
-- Is there a correlation between Census median age and estimated revenue
-- per active listing in the corresponding neighbourhood?
WITH lga_revenue AS (
    SELECT
        l.lga_code,
        l.lga_name,
        COUNT(*) FILTER (WHERE d.has_availability IS TRUE) AS active_listing_months,
        COUNT(*) FILTER (WHERE d.has_availability IS TRUE AND f.estimated_revenue IS NULL) AS missing_revenue_observations,
        AVG(f.estimated_revenue) FILTER (WHERE d.has_availability IS TRUE) AS average_estimated_revenue
    FROM dbt_jdahal_gold.fct_listing_month AS f
    JOIN dbt_jdahal_gold.dim_listing AS d ON f.listing_key = d.listing_key
    JOIN dbt_jdahal_gold.dim_lga AS l ON f.listing_lga_key = l.lga_key
    JOIN dbt_jdahal_gold.dim_month AS m ON f.month_key = m.month_key
    WHERE m.month_start >= DATE '2020-05-01'
      AND m.month_start < DATE '2021-05-01'
    GROUP BY l.lga_code, l.lga_name
), paired_data AS (
    SELECT
        r.*,
        c.median_age_persons
    FROM lga_revenue AS r
    JOIN dbt_jdahal_gold.ref_census_g02 AS c
      ON r.lga_code = c.lga_code AND c.census_year = 2016
    WHERE r.average_estimated_revenue IS NOT NULL
      AND c.median_age_persons IS NOT NULL
)
SELECT
    COUNT(*) AS lgas_included,
    SUM(active_listing_months) AS active_listing_months_included,
    SUM(missing_revenue_observations) AS missing_revenue_observations,
    ROUND(CORR(median_age_persons::double precision, average_estimated_revenue::double precision)::numeric, 4) AS pearson_correlation
FROM paired_data;



-- QUESTION C
WITH active_observations AS (
    SELECT
        d.listing_neighbourhood,
        d.property_type,
        d.room_type,
        d.accommodates,
        f.listing_id,
        f.estimated_stays,
        f.estimated_revenue
    FROM dbt_jdahal_gold.fct_listing_month AS f
    JOIN dbt_jdahal_gold.dim_listing AS d ON f.listing_key = d.listing_key
    JOIN dbt_jdahal_gold.dim_month AS m ON f.month_key = m.month_key
    WHERE d.has_availability IS TRUE
      AND m.month_start >= DATE '2020-05-01'
      AND m.month_start < DATE '2021-05-01'
), neighbourhood_performance AS (
    SELECT
        listing_neighbourhood,
        AVG(estimated_revenue) AS average_estimated_revenue_per_active_listing
    FROM active_observations
    WHERE listing_neighbourhood IS NOT NULL
    GROUP BY listing_neighbourhood
    HAVING AVG(estimated_revenue) IS NOT NULL
), ranked_neighbourhoods AS (
    SELECT
        neighbourhood_performance.*,
        ROW_NUMBER() OVER (
            ORDER BY average_estimated_revenue_per_active_listing DESC, listing_neighbourhood
        ) AS neighbourhood_rank
    FROM neighbourhood_performance
),property_performance AS (
    SELECT
        n.neighbourhood_rank,
        n.listing_neighbourhood,
        n.average_estimated_revenue_per_active_listing AS neighbourhood_average_revenue,
        a.property_type,
        a.room_type,
        a.accommodates,
        COUNT(*) AS active_listing_months,
        COUNT(DISTINCT a.listing_id) AS distinct_listings,
        SUM(a.estimated_stays) AS total_estimated_stays,
        AVG(a.estimated_stays) AS average_stays_per_active_listing_month,
        AVG(a.estimated_revenue) AS property_average_revenue,
        COUNT(*) FILTER (WHERE a.estimated_stays IS NULL) AS missing_stay_observations
    FROM ranked_neighbourhoods AS n
    JOIN active_observations AS a ON n.listing_neighbourhood = a.listing_neighbourhood
    WHERE n.neighbourhood_rank <= 5
    GROUP BY
        n.neighbourhood_rank, n.listing_neighbourhood,
        n.average_estimated_revenue_per_active_listing,
        a.property_type, a.room_type, a.accommodates
), ranked_properties AS (SELECT
        property_performance.*,
        -- Keep all combinations tied for highest total estimated stays.
        DENSE_RANK() OVER (
            PARTITION BY listing_neighbourhood
            ORDER BY total_estimated_stays DESC NULLS LAST
        ) AS property_rank
    FROM property_performance
    WHERE total_estimated_stays IS NOT NULL
)
SELECT
    neighbourhood_rank,
    listing_neighbourhood,
    ROUND(neighbourhood_average_revenue, 2) AS neighbourhood_average_revenue,
    property_type,
    room_type,
    accommodates,
    distinct_listings,
    active_listing_months,
    total_estimated_stays,
    ROUND(average_stays_per_active_listing_month, 2) AS average_stays_per_active_listing_month,
    ROUND(property_average_revenue, 2) AS property_average_revenue,
    missing_stay_observations
FROM ranked_properties
WHERE property_rank = 1
ORDER BY neighbourhood_rank, property_type, room_type, accommodates;

-- QUESTION D
-- Are properties of multi-listing hosts concentrated in one LGA or distributed?

WITH host_portfolios AS (
    SELECT
        f.host_id,
        COUNT(DISTINCT f.listing_id) AS distinct_listings,
        COUNT(DISTINCT f.listing_lga_key) AS distinct_property_lgas,
        COUNT(*) FILTER (WHERE f.listing_lga_key IS NULL) AS observations_missing_lga,
        STRING_AGG(DISTINCT l.lga_name, ', ' ORDER BY l.lga_name) AS property_lga_names
    FROM dbt_jdahal_gold.fct_listing_month AS f
    JOIN dbt_jdahal_gold.dim_month AS m ON f.month_key = m.month_key
    LEFT JOIN dbt_jdahal_gold.dim_lga AS l ON f.listing_lga_key = l.lga_key
    WHERE m.month_start >= DATE '2020-05-01'
      AND m.month_start < DATE '2021-05-01'
      AND f.host_id IS NOT NULL
    GROUP BY f.host_id
    HAVING COUNT(DISTINCT f.listing_id) > 1
), classified AS (
    SELECT
        host_portfolios.*,
        CASE
            WHEN distinct_property_lgas > 1 THEN 'DISTRIBUTED ACROSS LGAS'
            WHEN observations_missing_lga > 0 OR distinct_property_lgas = 0 THEN 'UNKNOWN / INCOMPLETE GEOGRAPHY'
            ELSE 'CONCENTRATED IN ONE LGA'
        END AS portfolio_distribution
    FROM host_portfolios
)
SELECT
    portfolio_distribution,
    COUNT(*) AS multi_listing_hosts,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS percentage_of_multi_listing_hosts,
    ROUND(AVG(distinct_listings), 2) AS average_listings_per_host,
    ROUND(AVG(distinct_property_lgas), 2) AS average_distinct_lgas_per_host
FROM classified
GROUP BY portfolio_distribution
ORDER BY multi_listing_hosts DESC;

-- QUESTION E
-- For single-listing hosts, does estimated revenue over the 12 months cover
-- 12 times the property's LGA 2016 median monthly mortgage repayment?
WITH host_totals AS (
    SELECT
        f.host_id,
        COUNT(DISTINCT f.listing_id) AS distinct_listings,
        COUNT(DISTINCT f.month_key) AS months_observed,
        COUNT(DISTINCT f.listing_lga_key) AS distinct_property_lgas,
        MIN(f.listing_lga_key) AS property_lga_key,
        COUNT(*) FILTER (WHERE f.listing_lga_key IS NULL) AS observations_missing_lga,
        COUNT(*) FILTER (WHERE f.estimated_revenue IS NULL) AS observations_missing_revenue,
        SUM(f.estimated_revenue) AS period_estimated_revenue
    FROM dbt_jdahal_gold.fct_listing_month AS f
    JOIN dbt_jdahal_gold.dim_month AS m ON f.month_key = m.month_key
    WHERE m.month_start >= DATE '2020-05-01'
      AND m.month_start < DATE '2021-05-01'
      AND f.host_id IS NOT NULL
    GROUP BY f.host_id
    HAVING COUNT(DISTINCT f.listing_id) = 1
), assessed AS (
    SELECT
        h.*,
        CASE WHEN h.distinct_property_lgas = 1 AND h.observations_missing_lga = 0
             THEN l.lga_code END AS corresponding_lga_code,
        CASE WHEN h.distinct_property_lgas = 1 AND h.observations_missing_lga = 0
             THEN l.lga_name END AS corresponding_lga_name,
        CASE WHEN h.distinct_property_lgas = 1 AND h.observations_missing_lga = 0
             THEN c.median_mortgage_repay_monthly * 12 END AS annual_mortgage_benchmark,
        (h.distinct_property_lgas = 1
         AND h.observations_missing_lga = 0
         AND h.observations_missing_revenue = 0
         AND c.median_mortgage_repay_monthly > 0) IS TRUE AS is_assessable
    FROM host_totals AS h
    LEFT JOIN dbt_jdahal_gold.dim_lga AS l ON h.property_lga_key = l.lga_key
    LEFT JOIN dbt_jdahal_gold.ref_census_g02 AS c
      ON l.lga_code = c.lga_code AND c.census_year = 2016
), lga_results AS (
SELECT
        corresponding_lga_code AS lga_code,
        corresponding_lga_name AS lga_name,
        COUNT(*) AS single_listing_hosts,
        COUNT(*) FILTER (WHERE is_assessable) AS assessable_hosts,
        COUNT(*) FILTER (WHERE NOT is_assessable) AS excluded_hosts,
        COUNT(*) FILTER (WHERE months_observed < 12) AS hosts_observed_fewer_than_12_months,
        COUNT(*) FILTER (
            WHERE is_assessable AND period_estimated_revenue >= annual_mortgage_benchmark
        ) AS hosts_covering_mortgage,
        ROUND(100.0 * COUNT(*) FILTER (
            WHERE is_assessable AND period_estimated_revenue >= annual_mortgage_benchmark
        ) / NULLIF(COUNT(*) FILTER (WHERE is_assessable), 0), 2) AS percentage_covering_mortgage,
        MAX(annual_mortgage_benchmark) AS annual_mortgage_benchmark,
        ROUND(AVG(period_estimated_revenue) FILTER (WHERE is_assessable), 2)
            AS average_period_estimated_revenue
    FROM assessed
    GROUP BY corresponding_lga_code, corresponding_lga_name
)
SELECT *
FROM lga_results
ORDER BY percentage_covering_mortgage DESC NULLS LAST, assessable_hosts DESC, lga_name;
