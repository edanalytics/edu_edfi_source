-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with candidate_educator_preparation_program_associations as (
    select * from {{ ref('base_tpdm__candidate_educator_preparation_program_associations') }}
),
keyed as (
    select
        {{ gen_skey('k_candidate') }},
        {{ gen_skey('k_educator_preparation_program') }},
        {{ gen_skey('k_application') }},
        candidate_educator_preparation_program_associations.api_year as school_year,
        candidate_educator_preparation_program_associations.*
        {{ extract_extension(model_name=this.name, flatten=True) }}
    from candidate_educator_preparation_program_associations
),
deduped as (
    {{
        dbt_utils.deduplicate(
            relation='keyed',
            partition_by='k_candidate,k_educator_preparation_program,begin_date',
            order_by='last_modified_timestamp desc, pull_timestamp desc'
        )
    }}
)
select * from deduped
where not is_deleted
