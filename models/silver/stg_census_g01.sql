-- Read the original 2016 Census demographic counts from Bronze.
with source_data as (

    select *
    from {{ source('bronze', 'raw_census_g01') }}

),

cleaned as (

    select
        -- Standardize the identifier: LGA10050 becomes 10050.
        nullif(
            regexp_replace(upper(trim(lga_code_2016)), '^LGA', ''),
            ''
        ) as lga_code,

        -- Reference year of the Census, independent of listing month.
        2016 as census_year,

        -- M = male, F = female, P = persons (the supplied total).
        -- Keep supplied totals; do not reconstruct them from M + F.
        -- Convert blanks to NULL before casting each count to integer.
        cast(nullif(trim(tot_p_m), '') as integer)
            as tot_p_m,

        cast(nullif(trim(tot_p_f), '') as integer)
            as tot_p_f,

        cast(nullif(trim(tot_p_p), '') as integer)
            as tot_p_p,

        cast(nullif(trim(age_0_4_yr_m), '') as integer)
            as age_0_4_yr_m,

        cast(nullif(trim(age_0_4_yr_f), '') as integer)
            as age_0_4_yr_f,

        cast(nullif(trim(age_0_4_yr_p), '') as integer)
            as age_0_4_yr_p,

        cast(nullif(trim(age_5_14_yr_m), '') as integer)
            as age_5_14_yr_m,

        cast(nullif(trim(age_5_14_yr_f), '') as integer)
            as age_5_14_yr_f,

        cast(nullif(trim(age_5_14_yr_p), '') as integer)
            as age_5_14_yr_p,

        cast(nullif(trim(age_15_19_yr_m), '') as integer)
            as age_15_19_yr_m,

        cast(nullif(trim(age_15_19_yr_f), '') as integer)
            as age_15_19_yr_f,

        cast(nullif(trim(age_15_19_yr_p), '') as integer)
            as age_15_19_yr_p,

        cast(nullif(trim(age_20_24_yr_m), '') as integer)
            as age_20_24_yr_m,

        cast(nullif(trim(age_20_24_yr_f), '') as integer)
            as age_20_24_yr_f,

        cast(nullif(trim(age_20_24_yr_p), '') as integer)
            as age_20_24_yr_p,

        cast(nullif(trim(age_25_34_yr_m), '') as integer)
            as age_25_34_yr_m,

        cast(nullif(trim(age_25_34_yr_f), '') as integer)
            as age_25_34_yr_f,

        cast(nullif(trim(age_25_34_yr_p), '') as integer)
            as age_25_34_yr_p,

        cast(nullif(trim(age_35_44_yr_m), '') as integer)
            as age_35_44_yr_m,

        cast(nullif(trim(age_35_44_yr_f), '') as integer)
            as age_35_44_yr_f,

        cast(nullif(trim(age_35_44_yr_p), '') as integer)
            as age_35_44_yr_p,

        cast(nullif(trim(age_45_54_yr_m), '') as integer)
            as age_45_54_yr_m,

        cast(nullif(trim(age_45_54_yr_f), '') as integer)
            as age_45_54_yr_f,

        cast(nullif(trim(age_45_54_yr_p), '') as integer)
            as age_45_54_yr_p,

        cast(nullif(trim(age_55_64_yr_m), '') as integer)
            as age_55_64_yr_m,

        cast(nullif(trim(age_55_64_yr_f), '') as integer)
            as age_55_64_yr_f,

        cast(nullif(trim(age_55_64_yr_p), '') as integer)
            as age_55_64_yr_p,

        cast(nullif(trim(age_65_74_yr_m), '') as integer)
            as age_65_74_yr_m,

        cast(nullif(trim(age_65_74_yr_f), '') as integer)
            as age_65_74_yr_f,

        cast(nullif(trim(age_65_74_yr_p), '') as integer)
            as age_65_74_yr_p,

        cast(nullif(trim(age_75_84_yr_m), '') as integer)
            as age_75_84_yr_m,

        cast(nullif(trim(age_75_84_yr_f), '') as integer)
            as age_75_84_yr_f,

        cast(nullif(trim(age_75_84_yr_p), '') as integer)
            as age_75_84_yr_p,

        cast(nullif(trim(age_85ov_m), '') as integer)
            as age_85ov_m,

        cast(nullif(trim(age_85ov_f), '') as integer)
            as age_85ov_f,

        cast(nullif(trim(age_85ov_p), '') as integer)
            as age_85ov_p,

        cast(nullif(trim(counted_census_night_home_m), '') as integer)
            as counted_census_night_home_m,

        cast(nullif(trim(counted_census_night_home_f), '') as integer)
            as counted_census_night_home_f,

        cast(nullif(trim(counted_census_night_home_p), '') as integer)
            as counted_census_night_home_p,

        cast(nullif(trim(count_census_nt_ewhere_aust_m), '') as integer)
            as count_census_nt_ewhere_aust_m,

        cast(nullif(trim(count_census_nt_ewhere_aust_f), '') as integer)
            as count_census_nt_ewhere_aust_f,

        cast(nullif(trim(count_census_nt_ewhere_aust_p), '') as integer)
            as count_census_nt_ewhere_aust_p,

        cast(nullif(trim(indigenous_psns_aboriginal_m), '') as integer)
            as indigenous_psns_aboriginal_m,

        cast(nullif(trim(indigenous_psns_aboriginal_f), '') as integer)
            as indigenous_psns_aboriginal_f,

        cast(nullif(trim(indigenous_psns_aboriginal_p), '') as integer)
            as indigenous_psns_aboriginal_p,

        cast(nullif(trim(indig_psns_torres_strait_is_m), '') as integer)
            as indig_psns_torres_strait_is_m,

        cast(nullif(trim(indig_psns_torres_strait_is_f), '') as integer)
            as indig_psns_torres_strait_is_f,

        cast(nullif(trim(indig_psns_torres_strait_is_p), '') as integer)
            as indig_psns_torres_strait_is_p,

        cast(nullif(trim(indig_bth_abor_torres_st_is_m), '') as integer)
            as indig_bth_abor_torres_st_is_m,

        cast(nullif(trim(indig_bth_abor_torres_st_is_f), '') as integer)
            as indig_bth_abor_torres_st_is_f,

        cast(nullif(trim(indig_bth_abor_torres_st_is_p), '') as integer)
            as indig_bth_abor_torres_st_is_p,

        cast(nullif(trim(indigenous_p_tot_m), '') as integer)
            as indigenous_p_tot_m,

        cast(nullif(trim(indigenous_p_tot_f), '') as integer)
            as indigenous_p_tot_f,

        cast(nullif(trim(indigenous_p_tot_p), '') as integer)
            as indigenous_p_tot_p,

        cast(nullif(trim(birthplace_australia_m), '') as integer)
            as birthplace_australia_m,

        cast(nullif(trim(birthplace_australia_f), '') as integer)
            as birthplace_australia_f,

        cast(nullif(trim(birthplace_australia_p), '') as integer)
            as birthplace_australia_p,

        cast(nullif(trim(birthplace_elsewhere_m), '') as integer)
            as birthplace_elsewhere_m,

        cast(nullif(trim(birthplace_elsewhere_f), '') as integer)
            as birthplace_elsewhere_f,

        cast(nullif(trim(birthplace_elsewhere_p), '') as integer)
            as birthplace_elsewhere_p,

        cast(nullif(trim(lang_spoken_home_eng_only_m), '') as integer)
            as lang_spoken_home_eng_only_m,

        cast(nullif(trim(lang_spoken_home_eng_only_f), '') as integer)
            as lang_spoken_home_eng_only_f,

        cast(nullif(trim(lang_spoken_home_eng_only_p), '') as integer)
            as lang_spoken_home_eng_only_p,

        cast(nullif(trim(lang_spoken_home_oth_lang_m), '') as integer)
            as lang_spoken_home_oth_lang_m,

        cast(nullif(trim(lang_spoken_home_oth_lang_f), '') as integer)
            as lang_spoken_home_oth_lang_f,

        cast(nullif(trim(lang_spoken_home_oth_lang_p), '') as integer)
            as lang_spoken_home_oth_lang_p,

        cast(nullif(trim(australian_citizen_m), '') as integer)
            as australian_citizen_m,

        cast(nullif(trim(australian_citizen_f), '') as integer)
            as australian_citizen_f,

        cast(nullif(trim(australian_citizen_p), '') as integer)
            as australian_citizen_p,

        cast(nullif(trim(age_psns_att_educ_inst_0_4_m), '') as integer)
            as age_psns_att_educ_inst_0_4_m,

        cast(nullif(trim(age_psns_att_educ_inst_0_4_f), '') as integer)
            as age_psns_att_educ_inst_0_4_f,

        cast(nullif(trim(age_psns_att_educ_inst_0_4_p), '') as integer)
            as age_psns_att_educ_inst_0_4_p,

        cast(nullif(trim(age_psns_att_educ_inst_5_14_m), '') as integer)
            as age_psns_att_educ_inst_5_14_m,

        cast(nullif(trim(age_psns_att_educ_inst_5_14_f), '') as integer)
            as age_psns_att_educ_inst_5_14_f,

        cast(nullif(trim(age_psns_att_educ_inst_5_14_p), '') as integer)
            as age_psns_att_educ_inst_5_14_p,

        cast(nullif(trim(age_psns_att_edu_inst_15_19_m), '') as integer)
            as age_psns_att_edu_inst_15_19_m,

        cast(nullif(trim(age_psns_att_edu_inst_15_19_f), '') as integer)
            as age_psns_att_edu_inst_15_19_f,

        cast(nullif(trim(age_psns_att_edu_inst_15_19_p), '') as integer)
            as age_psns_att_edu_inst_15_19_p,

        cast(nullif(trim(age_psns_att_edu_inst_20_24_m), '') as integer)
            as age_psns_att_edu_inst_20_24_m,

        cast(nullif(trim(age_psns_att_edu_inst_20_24_f), '') as integer)
            as age_psns_att_edu_inst_20_24_f,

        cast(nullif(trim(age_psns_att_edu_inst_20_24_p), '') as integer)
            as age_psns_att_edu_inst_20_24_p,

        cast(nullif(trim(age_psns_att_edu_inst_25_ov_m), '') as integer)
            as age_psns_att_edu_inst_25_ov_m,

        cast(nullif(trim(age_psns_att_edu_inst_25_ov_f), '') as integer)
            as age_psns_att_edu_inst_25_ov_f,

        cast(nullif(trim(age_psns_att_edu_inst_25_ov_p), '') as integer)
            as age_psns_att_edu_inst_25_ov_p,

        cast(nullif(trim(high_yr_schl_comp_yr_12_eq_m), '') as integer)
            as high_yr_schl_comp_yr_12_eq_m,

        cast(nullif(trim(high_yr_schl_comp_yr_12_eq_f), '') as integer)
            as high_yr_schl_comp_yr_12_eq_f,

        cast(nullif(trim(high_yr_schl_comp_yr_12_eq_p), '') as integer)
            as high_yr_schl_comp_yr_12_eq_p,

        cast(nullif(trim(high_yr_schl_comp_yr_11_eq_m), '') as integer)
            as high_yr_schl_comp_yr_11_eq_m,

        cast(nullif(trim(high_yr_schl_comp_yr_11_eq_f), '') as integer)
            as high_yr_schl_comp_yr_11_eq_f,

        cast(nullif(trim(high_yr_schl_comp_yr_11_eq_p), '') as integer)
            as high_yr_schl_comp_yr_11_eq_p,

        cast(nullif(trim(high_yr_schl_comp_yr_10_eq_m), '') as integer)
            as high_yr_schl_comp_yr_10_eq_m,

        cast(nullif(trim(high_yr_schl_comp_yr_10_eq_f), '') as integer)
            as high_yr_schl_comp_yr_10_eq_f,

        cast(nullif(trim(high_yr_schl_comp_yr_10_eq_p), '') as integer)
            as high_yr_schl_comp_yr_10_eq_p,

        cast(nullif(trim(high_yr_schl_comp_yr_9_eq_m), '') as integer)
            as high_yr_schl_comp_yr_9_eq_m,

        cast(nullif(trim(high_yr_schl_comp_yr_9_eq_f), '') as integer)
            as high_yr_schl_comp_yr_9_eq_f,

        cast(nullif(trim(high_yr_schl_comp_yr_9_eq_p), '') as integer)
            as high_yr_schl_comp_yr_9_eq_p,

        cast(nullif(trim(high_yr_schl_comp_yr_8_belw_m), '') as integer)
            as high_yr_schl_comp_yr_8_belw_m,

        cast(nullif(trim(high_yr_schl_comp_yr_8_belw_f), '') as integer)
            as high_yr_schl_comp_yr_8_belw_f,

        cast(nullif(trim(high_yr_schl_comp_yr_8_belw_p), '') as integer)
            as high_yr_schl_comp_yr_8_belw_p,

        cast(nullif(trim(high_yr_schl_comp_d_n_g_sch_m), '') as integer)
            as high_yr_schl_comp_d_n_g_sch_m,

        cast(nullif(trim(high_yr_schl_comp_d_n_g_sch_f), '') as integer)
            as high_yr_schl_comp_d_n_g_sch_f,

        cast(nullif(trim(high_yr_schl_comp_d_n_g_sch_p), '') as integer)
            as high_yr_schl_comp_d_n_g_sch_p,

        cast(nullif(trim(count_psns_occ_priv_dwgs_m), '') as integer)
            as count_psns_occ_priv_dwgs_m,

        cast(nullif(trim(count_psns_occ_priv_dwgs_f), '') as integer)
            as count_psns_occ_priv_dwgs_f,

        cast(nullif(trim(count_psns_occ_priv_dwgs_p), '') as integer)
            as count_psns_occ_priv_dwgs_p,

        cast(nullif(trim(count_persons_other_dwgs_m), '') as integer)
            as count_persons_other_dwgs_m,

        cast(nullif(trim(count_persons_other_dwgs_f), '') as integer)
            as count_persons_other_dwgs_f,

        cast(nullif(trim(count_persons_other_dwgs_p), '') as integer)
            as count_persons_other_dwgs_p

    from source_data

)

-- Preserve source rows; this model does not deduplicate them.
select *
from cleaned
