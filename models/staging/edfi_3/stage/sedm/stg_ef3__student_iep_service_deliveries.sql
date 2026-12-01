-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with base_student_iep_service_deliveries as (
    select * from {{ ref('base_ef3__student_iep_service_deliveries') }}
),

keyed as (
    select
        {{ gen_skey('k_student_iep') }},
        -- The prescription reference is optional in Ed-Fi, so this key is null when a delivery has none.
        {{ gen_skey('k_student_iep_service_prescription') }},
        {{ gen_skey('k_student', alt_ref='student_iep_reference') }},
        {{ gen_skey('k_student_xyear', alt_ref='student_iep_reference') }},
        api_year as school_year,
        base_student_iep_service_deliveries.*
        {{ extract_extension(model_name=this.name, flatten=True) }}
    from base_student_iep_service_deliveries
),

-- No other resource references a delivery, so its key only needs to be unique within this model.
delivery_keyed as (
    select
        {{ dbt_utils.generate_surrogate_key(
            [
                'k_student_iep',
                'lower(iep_service_delivery_identifier)',
                'lower(service_delivery_date::string::date)',
                'lower(service_delivery)'
            ]
        ) }} as k_student_iep_service_delivery,
        keyed.*
    from keyed
),

deduped as (
    {{
        dbt_utils.deduplicate(
            relation='delivery_keyed',
            partition_by='k_student_iep_service_delivery',
            order_by='last_modified_timestamp desc, pull_timestamp desc'
        )
    }}
)

select * from deduped
where not is_deleted
