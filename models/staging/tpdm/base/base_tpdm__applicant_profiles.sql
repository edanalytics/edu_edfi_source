-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

with applicant_profiles as (
    {{ source_edfi3('applicant_profiles') }}
),
renamed as (
    select
        tenant_code,
        api_year,
        pull_timestamp,
        last_modified_timestamp,
        file_row_number,
        filename,
        is_deleted,

        v:id::string as record_guid,
        -- identity components
        v:applicantProfileIdentifier::string as applicant_profile_id,
        -- non-identity components
        v:firstName::string                         as first_name,
        v:lastSurname::string                       as last_name,
        v:middleName::string                        as middle_name,
        v:maidenName::string                        as maiden_name,
        v:generationCodeSuffix::string              as generation_code_suffix,
        v:personalTitlePrefix::string               as personal_title_prefix,
        v:preferredFirstName::string                as preferred_first_name,
        v:preferredLastSurname::string              as preferred_last_name,
        v:birthDate::date                           as birth_date,
        v:genderIdentity::string                    as gender_identity,
        v:hispanicLatinoEthnicity::boolean          as has_hispanic_latino_ethnicity,
        v:firstGenerationStudent::boolean           as is_first_generation_student,
        v:highlyQualifiedTeacher::boolean           as is_highly_qualified_teacher,
        v:yearsOfPriorProfessionalExperience::float as years_of_prior_professional_experience,
        v:yearsOfPriorTeachingExperience::float     as years_of_prior_teaching_experience,
        -- descriptors
        {{ extract_descriptor('v:sexDescriptor::string') }}                              as sex,
        {{ extract_descriptor('v:economicDisadvantageDescriptor::string') }}             as economic_disadvantage,
        {{ extract_descriptor('v:highestCompletedLevelOfEducationDescriptor::string') }} as highest_completed_level_of_education,
        -- unnested lists
        v:addresses                       as v_addresses,
        v:applicantCharacteristics        as v_applicant_characteristics,
        v:backgroundChecks                as v_background_checks,
        v:disabilities                    as v_disabilities,
        v:educatorPreparationProgramNames as v_educator_preparation_program_names,
        v:electronicMails                 as v_electronic_mails,
        v:gradePointAverages              as v_grade_point_averages,
        v:highlyQualifiedAcademicSubjects as v_highly_qualified_academic_subjects,
        v:identificationDocuments         as v_identification_documents,
        v:internationalAddresses          as v_international_addresses,
        v:languages                       as v_languages,
        v:personalIdentificationDocuments as v_personal_identification_documents,
        v:races                           as v_races,
        v:telephones                      as v_telephones,
        v:visas                           as v_visas,
        -- edfi extensions
        v:_ext as v_ext
    from applicant_profiles
)
select * from renamed
