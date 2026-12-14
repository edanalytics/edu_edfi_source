-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{ config(materialized='table') }}

-- This model unnests diplomas from int_ef3__student_academic_records,
-- which already holds only the newest API year per student and school year, so no extra filter is needed here.
-- Extension columns are still looked up under the old staging model name, stg_ef3__student_academic_records__diplomas,
-- because implementations configure their extensions under that name.
with int_academic_records as (
    select * from {{ ref('int_ef3__student_academic_records') }}
),

flattened as (
    select
        tenant_code,
        api_year,
        k_student_academic_record,
        {{ extract_descriptor('value:diplomaTypeDescriptor::string') }} as diploma_type,
        value:diplomaAwardDate::date as diploma_award_date,
        value:diplomaDescription::string as diploma_description,
        {{ extract_descriptor('value:diplomaLevelDescriptor::string') }} as diploma_level_descriptor,
        {{ extract_descriptor('value:achievementCategoryDescriptor::string') }} as achievement_category_descriptor,
        value:achievementCategorySystem::string as achievement_category_system,
        value:achievementTitle::string as achievement_title,
        value:criteria::string as criteria,
        value:criteriaUrl::string as criteria_url,
        value:cteCompleter::boolean as is_cte_completer,
        value:diplomaAwardExpiresDate::date as diploma_award_expires_date,
        value:evidenceStatement::string as evidence_statement,
        value:imageURL::string as image_url,
        value:issuerName::string as issuer_name,
        value:issuerOriginURL::string as issuer_origin_url,
        -- edfi extensions
        value:_ext as v_ext
    from int_academic_records
        {{ json_flatten('v_diplomas') }}
),

-- pull out extensions from v_diplomas.v_ext to their own columns
extended as (
    select
        flattened.*
        {{ extract_extension(model_name='stg_ef3__student_academic_records__diplomas', flatten=True) }}

    from flattened
)

select * from extended
