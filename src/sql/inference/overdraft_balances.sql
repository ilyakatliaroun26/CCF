WITH base_temp AS (
    SELECT DISTINCT
        user_id,
        end_time AS reference_date
    FROM dbt.bp_overdraft_users
    WHERE end_time::date = last_day(date_add('month', -1, last_day(getdate())))::date -- reference date to change
      AND timeframe = 'day'
      AND od_enabled_flag = true
),

pu_first_row AS (
    SELECT
        user_id,
        MIN(created) AS min_rev_timestamp
    FROM pu_overdraft_history
    WHERE user_id IN (SELECT DISTINCT user_id FROM base_temp)
    GROUP BY 1
),

od_users AS (
    -- Include rows from Plutonium after the first populated date
    SELECT
        osa.user_id,
        osa.created AS rev_timestamp,
        COALESCE(
            LEAD(osa.created - INTERVAL '0.000001 second', 1)
                OVER (PARTITION BY osa.user_id ORDER BY osa.created),
            '2100-01-01'
        )::timestamp AS end_timestamp,
        osa.status,
        CASE WHEN osa.status = 'ENABLED' THEN 1 ELSE 0 END AS enabled,
        COALESCE(osa.amount_cents, 0)::numeric AS max_amount_cents
    FROM pu_overdraft_history AS osa
    INNER JOIN pu_first_row AS pfr USING (user_id)
    WHERE osa.created >= pfr.min_rev_timestamp

    UNION ALL

    -- Include rows from DDB before the first Plutonium populated date
    SELECT
        u.id AS user_id,
        osa.rev_timestamp AS rev_timestamp,
        osa.end_timestamp AS end_timestamp,
        NULL::varchar AS status,
        osa.enabled,
        COALESCE(osa.max_amount_cents, 0)::numeric AS max_amount_cents
    FROM ddb_overdraft_settings_aud AS osa
    INNER JOIN etl_reporting.cmd_users AS u USING (user_created)
    LEFT JOIN pu_first_row AS pfr
        ON u.id = pfr.user_id
    WHERE u.id IN (SELECT DISTINCT user_id FROM base_temp)
      AND osa.rev_timestamp < pfr.min_rev_timestamp -- Include only historical records before Plutonium migration
),

lag_table AS (
    SELECT
        *,
        LEAD(rev_timestamp) OVER (PARTITION BY user_id ORDER BY rev_timestamp) AS next_time_stamp
    FROM od_users
),

od_users_enabled_limits AS (
    SELECT
        user_id,
        rev_timestamp,
        status,
        CASE
            WHEN next_time_stamp IS NULL THEN end_timestamp
            ELSE LEAST(end_timestamp, next_time_stamp)
        END AS end_timestamp,
        enabled,
        CASE
            WHEN enabled = 1 THEN (max_amount_cents / 100)::float
            ELSE 0
        END AS max_amount_eur
    FROM lag_table
    WHERE rev_timestamp <= end_timestamp
),

overdrafts AS (
    SELECT
        user_id,
        MIN(rev_timestamp::timestamp)::timestamp AS creation_date
    FROM od_users_enabled_limits
    WHERE enabled = 1
    GROUP BY 1
),

base AS (
    SELECT
        b.user_id,
        b.reference_date,
        o.creation_date
    FROM base_temp b
    LEFT JOIN overdrafts o
           ON o.user_id = b.user_id
),

calendar AS (
    SELECT
        b.user_id,
        b.reference_date,
        b.creation_date,
        d.end_time::date AS day
    FROM base b
    JOIN dwh_cohort_dates d
      ON d.end_time::date <= b.reference_date::date
     AND d.end_time::date >= b.creation_date::date
),

daily_limits AS (
    SELECT
        c.user_id,
        c.reference_date,
        c.creation_date,
        c.day,
        COALESCE(u.outstanding_balance_eur, 0) AS bal,
        CASE
            WHEN COALESCE(el.enabled, CASE WHEN u.od_enabled_flag = 1 THEN 1 ELSE 0 END) = 1
            THEN 1
            ELSE 0
        END AS is_od_enabled,
        CASE
            WHEN COALESCE(el.enabled, CASE WHEN u.od_enabled_flag = 1 THEN 1 ELSE 0 END) = 1
            THEN COALESCE(
                NULLIF(el.max_amount_eur::float, 0),
                CASE WHEN u.od_enabled_flag = 1 THEN (u.max_amount_cents::float / 100.0)::float END,
                0.0
            )
            ELSE 0.0
        END AS max_amount_eur,
        ROW_NUMBER() OVER (
            PARTITION BY c.user_id, c.day
            ORDER BY el.rev_timestamp DESC NULLS LAST
        ) AS rn
    FROM calendar c
    LEFT JOIN dbt.bp_overdraft_users u
           ON c.user_id = u.user_id
          AND u.timeframe = 'day'
          AND u.end_time::date = c.day::date
    LEFT JOIN od_users_enabled_limits el
           ON el.user_id = c.user_id
          AND (c.day::timestamp + INTERVAL '1 day' - INTERVAL '0.000001 second')
              BETWEEN el.rev_timestamp::timestamp AND el.end_timestamp::timestamp
),

daily AS (
    SELECT
        user_id,
        reference_date,
        creation_date,
        day,
        bal,
        max_amount_eur,
        is_od_enabled AS od_enabled_flag,

        CASE
            WHEN is_od_enabled = 1 AND max_amount_eur > 0
            THEN bal / max_amount_eur
            ELSE NULL
        END AS util,

        is_od_enabled,
        CASE WHEN is_od_enabled = 1 AND bal > 0 THEN 1 ELSE 0 END AS is_active_od_draw,
        CASE WHEN is_od_enabled = 1 AND bal > 0 AND bal < max_amount_eur THEN 1 ELSE 0 END AS partial_repayment

    FROM daily_limits
    WHERE rn = 1
),

daily_feat AS (
    SELECT
        *,
        LAG(util) OVER (PARTITION BY user_id ORDER BY day) AS prev_util,

        CASE WHEN prev_util > 0 AND util = 0 THEN 1 ELSE 0 END AS is_full_repayment,
        CASE WHEN prev_util > util AND util > 0 THEN 1 ELSE 0 END AS is_partial_repayment,
        CASE WHEN util > 0 AND prev_util = 0 THEN 1 ELSE 0 END AS od_entry_event,
        CASE WHEN util = 0 AND prev_util > 0 THEN 1 ELSE 0 END AS od_exit_event,
        CASE WHEN util > 1 THEN 1 ELSE 0 END AS is_overlimit,

        EXTRACT(EPOCH FROM day)::double precision AS day_epoch
    FROM daily
),

streak_prep AS (
    SELECT
        *,
        -- start of active draw streak
        CASE
            WHEN is_active_od_draw = 1 AND COALESCE(LAG(is_active_od_draw) OVER (PARTITION BY user_id ORDER BY day), 0) = 0
            THEN 1
            ELSE 0
        END AS draw_start,
        -- start of overlimit streak
        CASE
            WHEN is_overlimit = 1 AND COALESCE(LAG(is_overlimit) OVER (PARTITION BY user_id ORDER BY day), 0) = 0
            THEN 1
            ELSE 0
        END AS overlimit_start
    FROM daily_feat
),

streaks AS (
    SELECT
        *,
        -- assign streak groups
        SUM(draw_start) OVER (PARTITION BY user_id ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS draw_streak_group,
        SUM(overlimit_start) OVER (PARTITION BY user_id ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS overlimit_streak_group
    FROM streak_prep
),

streak_lengths AS (
    SELECT
        *,

        COUNT(*) OVER (
            PARTITION BY user_id, draw_streak_group
            ORDER BY day
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS consecutive_draw_days,

        COUNT(*) OVER (
            PARTITION BY user_id, overlimit_streak_group
            ORDER BY day
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS consecutive_overlimit_days

    FROM streaks
),

features AS (
    SELECT
        user_id,
        reference_date,

        -- OD history length
        COALESCE(SUM(is_od_enabled), 0) AS od__history_length_days,
        COALESCE(MAX(is_od_enabled), 0) AS od__is_history,

        -- Average utilization (3m)
        AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END)
            AS ob__avg_util_3m,

        -- Avg change (last 30d - 61–90d)
        AVG(CASE WHEN day >= reference_date - INTERVAL '30 days' THEN util END)
- AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '90 days'
                                AND reference_date - INTERVAL '61 days'
                       THEN util END)
            AS ob__avg_util_change_3m,

        -- Max utilization
        MAX(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END)
            AS ob__max_util_3m,

        -- Max change
        MAX(CASE WHEN day >= reference_date - INTERVAL '30 days' THEN util END)
- MAX(CASE WHEN day BETWEEN reference_date - INTERVAL '90 days'
                                AND reference_date - INTERVAL '61 days'
                       THEN util END)
            AS ob__max_util_change_3m,

        -- Volatility
        STDDEV(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END)
            AS ob__std_util_3m,

        STDDEV(CASE WHEN day >= reference_date - INTERVAL '30 days' THEN util END)
- STDDEV(CASE WHEN day BETWEEN reference_date - INTERVAL '90 days'
                                  AND reference_date - INTERVAL '61 days'
                         THEN util END)
            AS ob__std_util_change_3m,

        -- Slope (3m)
        (
            AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' AND util IS NOT NULL THEN util * day_epoch END)
- AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' AND util IS NOT NULL THEN util END)
  - AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' AND util IS NOT NULL THEN day_epoch END)
        ) /
        NULLIF(
            AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' AND util IS NOT NULL THEN day_epoch * day_epoch END)
- POWER(AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' AND util IS NOT NULL THEN day_epoch END), 2),
            0
        ) AS ob__util_slope_3m,

        -- Range
        MAX(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END) -
        MIN(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END)
            AS ob__util_range_3m,

        -- OD entries / exits
        SUM(CASE WHEN od_entry_event = 1 AND day >= reference_date - INTERVAL '180 days'
                 THEN 1 ELSE 0 END) AS ob__num_od_entries_6m,

        SUM(CASE WHEN od_exit_event = 1 AND day >= reference_date - INTERVAL '180 days'
                 THEN 1 ELSE 0 END) AS ob__num_od_exits_6m,

        -- Over-limit + repayments
        SUM(CASE WHEN is_overlimit = 1 AND day >= reference_date - INTERVAL '180 days'
                 THEN 1 ELSE 0 END) AS ob__overlimit_days_6m,

        SUM(CASE WHEN is_full_repayment = 1 AND day >= reference_date - INTERVAL '180 days'
                 THEN 1 ELSE 0 END) AS ob__full_repayment_events_6m,

        -- Max consecutive OD draw days
        COALESCE(
            MAX(CASE WHEN is_active_od_draw = 1 THEN consecutive_draw_days END)::float
            / NULLIF(SUM(is_od_enabled), 0),
            0.0
        ) AS ob__max_consecutive_od_days_since_creation_ratio,

        -- No-drawer / Technical OD features
        SUM(CASE WHEN day >= reference_date - INTERVAL '180 days'
                  AND is_active_od_draw = 1 THEN 1 ELSE 0 END) AS ob__od_draw_days_6m,

        SUM(CASE WHEN day >= reference_date - INTERVAL '180 days'
                  AND is_od_enabled = 1 AND util = 0 THEN 1 ELSE 0 END)
            AS ob__od_enabled_zero_util_days_6m,

        -- Avg util in first 2 months after creation
        AVG(CASE WHEN day BETWEEN creation_date AND creation_date + INTERVAL '60 days'
                 THEN util END) AS ob__avg_util_first_2m_since_creation,

        -- Change in avg util since origination
        AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '60 days' AND reference_date
                 THEN util END)
- AVG(CASE WHEN day BETWEEN creation_date AND creation_date + INTERVAL '60 days'
                       THEN util END) AS ob__avg_util_change_last2m_to_first2m,

        -- Avg util 1 year ago
        AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '365 days'
                                AND reference_date - INTERVAL '305 days'
                 THEN util END) AS ob__avg_util_first2m_1y,

        -- Change in avg util over 1 year
        AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '60 days' AND reference_date
                 THEN util END)
- AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '365 days'
                                AND reference_date - INTERVAL '305 days'
                       THEN util END) AS ob__avg_util_change_last2m_to_first2m_1y,

        -- Max consecutive overlimit days
        COALESCE(
            MAX(CASE WHEN is_overlimit = 1 THEN consecutive_overlimit_days END)::float
            / NULLIF(SUM(is_od_enabled), 0),
            0.0
        ) AS ob__max_consecutive_overlimit_days_since_creation_ratio,

        -- Partial repayment patterns
        SUM(CASE WHEN is_partial_repayment = 1 AND day >= reference_date - INTERVAL '180 days'
                 THEN 1 ELSE 0 END)
            AS ob__partial_repayment_events_6m,

        -- Change in repayment behavior
        SUM(CASE WHEN day >= reference_date - INTERVAL '90 days'
                  AND day < reference_date THEN is_full_repayment END)
- SUM(CASE WHEN day >= reference_date - INTERVAL '180 days'
                        AND day < reference_date - INTERVAL '90 days'
                       THEN is_full_repayment END)
            AS ob__full_repayment_change_3m_vs_prev_3m,

        -- Liquidity ratios
        AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '60 days' AND reference_date
                 THEN util END)
        / NULLIF(
            AVG(CASE WHEN day BETWEEN creation_date AND creation_date + INTERVAL '60 days'
                         THEN util END),
            0
        ) AS ob__util_last2m_to_first2m_ratio,

        AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '60 days' AND reference_date
                 THEN util END)
        / NULLIF(
            AVG(CASE WHEN day BETWEEN reference_date - INTERVAL '365 days'
                                    AND reference_date - INTERVAL '335 days'
                         THEN util END),
            0
        ) AS ob__util_last2m_to_first2m_1y_ratio,

        MAX(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END)
        / NULLIF(
            AVG(CASE WHEN day >= reference_date - INTERVAL '90 days' THEN util END),
            0
        ) AS ob__max_to_avg_util_3m_ratio

    FROM streak_lengths
    GROUP BY 1, 2
)

SELECT *
FROM features