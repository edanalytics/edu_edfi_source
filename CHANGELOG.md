# Unreleased

## New features
- Added `economic_disadvantage` and `gender_identity` to `stg_tpdm__candidates` to support DS 6.0+.
- Added support for additional TPDM fields available in DS 6.1 across the following models:
  - `stg_tpdm__candidates`: Tuition costs, previous careers, background checks, candidate characteristics, program degrees, indicators, and international addresses.
  - `stg_tpdm__applicant_profiles`: Personal information, demographics, professional and teaching experience, and educational background.
  - `stg_tpdm__applications`: Application dates, withdrawal information, employment status, academic subjects, recruitment and hiring information, and open staff position references.
  - `stg_tpdm__fieldwork_experiences`: Hours completed, co-teaching dates, and school references.
  - `stg_tpdm__certifications`: Certification dates and education organization references.
  - `stg_tpdm__certification_exams`: Education organization references.
  - `stg_tpdm__certification_exam_results`: Student assessment references.
  - `stg_tpdm__candidate_educator_preparation_program_associations`: Application references and candidate indicators.
  - `stg_tpdm__candidate_relationship_to_staff_associations`: Relationship end dates.
  - `stg_tpdm__evaluation_ratings`: Evaluation duration and comments.
## Changes
- Removed `is_economic_disadvantaged` and `gender` from `stg_tpdm__candidates` because their underlying Ed-Fi fields were renamed in DS 6.0. Use `economic_disadvantage` and `gender_identity` instead.
- Updated `min_rating` and `max_rating` to use the new DS 6.0 fields (`minNumericRating` and `maxNumericRating`) in the following models:
  - `stg_tpdm__evaluations`
  - `stg_tpdm__evaluation_objectives`
  - `stg_tpdm__evaluation_elements`
## Under the hood
## Fixes
- Updated `stg_tpdm__evaluation_element_ratings` to read rating results from the Ed-Fi `results` field, so they now come through in `v_results` (replacing `v_element_rating_results`). The rating value inside each result is `rating` on DS 5.x and `numericRating` on DS 6.0+.
- Removed the unused `v_objective_rating_results` column from `stg_tpdm__evaluation_objective_ratings`. Rating results continue to come through in `v_results`.
- Added `evaluation_objective_title` to `k_evaluation_element` in `stg_tpdm__evaluation_elements`, to match the Ed-Fi natural key and the `k_evaluation_element` foreign key built by `gen_skey`. `k_evaluation_element` on `stg_tpdm__evaluation_element_ratings` and `stg_tpdm__rubric_dimensions` now joins to `stg_tpdm__evaluation_elements`. The values of `k_evaluation_element` change with this release.
- Updated `gen_skey` to keep the time on `evaluationDate`, which is a date-time in Ed-Fi and part of the natural key for evaluation ratings. `k_evaluation_rating` on `stg_tpdm__evaluation_objective_ratings` and `k_evaluation_objective_rating` on `stg_tpdm__evaluation_element_ratings` now join to their parent models. The values of these two foreign keys change with this release.

# edu_edfi_source v0.7.4
## Changes
- Removed the `school_year` column from `stg_ef3__stu_program__program_participation_statuses`, so it matches the other program participation status models, which never had it. `fct_student_program_participation_status` in `edu_wh` does not use this column, but any custom models that select it will need to be updated.
## Under the hood
- Raised the minimum required dbt version to `1.10.8` and allowed dbt v2 (`require-dbt-version: [">=1.10.8", "<3.0.0"]`). Projects on dbt `1.10.5` to `1.10.7` need to upgrade dbt before installing this release.
- Bumped `dbt_utils` from `[">=1.0.0", "<=1.3.0"]` to `[">=1.3.2", "<2.0.0"]`, since `1.3.2` is the first `dbt_utils` release that allows dbt v2.
- Removed the deprecated `target-path` setting from `dbt_project.yml`. It was set to the default (`target`), so compiled output still goes to the same place.
- Consolidated the duplicated SQL in the student program association stage models (`student_program_associations`, `program_services`, `program_participation_statuses`) into shared macros in `macros/student_program_associations.sql`: `stg_student_program_associations`, `stg_student_program_services`, and `stg_student_program_participation_statuses`. This covers general program, CTE, homeless, language instruction, migrant education, neglected/delinquent, school food service, section 504, special education, and Title I Part A models.
- Added an `extra_columns` argument to `stg_student_program_services` that takes a list of full SQL expressions (e.g. `['value:cipCode::string as cip_code']`).
- Moved `v_providers` after `service_end_date` in the homeless, language instruction, neglected/delinquent, special education, and Title I Part A `*__program_services` models, to match the column order of the other program services models. The columns and their values are unchanged, so this only affects code that selects columns by position.

# edu_edfi_source v0.7.3
## Under the hood
- Update License to MPL 2.0
- Update the required minimum dbt version to `1.10.5`
- Nest generic test arguments under `arguments:` and test configs under `config:` to resolve `MissingArgumentsPropertyInGenericTestDeprecation` warnings
- Move YAML anchors from the custom `referential_integrity_tests` top-level key to the dbt-supported `anchors` key to resolve `CustomTopLevelKeyDeprecation` warnings
## Fixes
- Rename `models` key to `data_tests` in `_config_tests.yml` to allow test config to be applied correctly
- 
# edu_edfi_source v0.7.2
## New features
- Add base and stage models for `student_section_504_program_associations` and `student_neglected_or_delinquent_program_associations`. Disable these programs by setting `'src:program:section_504:enabled': False` and `'src:program:neglected_or_delinquent:enabled': False` if necessary
- Add `k_student_xyear` to `stg_ef3__grades` and `stg_ef3__survey_responses`
## Under the hood
- Added `k_discipline_incident` to `stg_ef3__discipline_actions__student_discipline_incident_behaviors`. It now uses the same incident key as `stg_ef3__discipline_incidents` and the incident association models, so downstream models can join on one consistent key instead of relying on `incident_id` and `school_id`.
- Made several updates to survey models for compatibility with new downstream dims & facts.
- Remove outer flatten records to remove unnecessary empty rows in `stg_ef3__stu_ed_org__characteristics`
## Fixes
- Fixed duplicate rows in `stg_ef3__discipline_actions__student_discipline_incident_behaviors` when both `studentDisciplineIncidentBehaviorAssociations` and the deprecated `studentDisciplineIncidentAssociations` are populated. We now use the deprecated reference only to fill in incidents that are missing from the current reference, rather than treating both as separate sources for the same incident.


# edu_edfi_source v0.7.1
## New features
- Add `k_staff_ed_org_assignment` to `stg_ef3__staff_education_organization_assignment_association`.
## Fixes
- Fix data type of `person_id` from int to string
- Make joins on `assessment_identfier` case-insensitive in `int_ef3__student_assessments__identify_subject.sql`

# edu_edfi_source v0.7.0
## Under the hood
 - Breaking change of grain in `stg_ef3__stu_ed_org__disabilities` and `stg_ef3__stu_spec_ed__disabilities` where double-flattening `designations` was multiplying rows per disability entry. Designations are now passed forward as `v_designations` (nested variant) instead.
 - Add missing columns to disability sub-tables: `school_year` on `stg_ef3__stu_ed_org__disabilities`; `api_year`, `school_year`, `k_student_program`, and `ed_org_id` on `stg_ef3__stu_spec_ed__disabilities`


# edu_edfi_source v0.6.5
## Fixes
 - Fixed the `program_service` column in `stg_ef3__stu_program__program_services`, which read the nonexistent `programServiceDescriptor` field and always resolved to null. It now reads `serviceDescriptor`, matching the actual Ed-Fi `services` collection.

# edu_edfi_source v0.6.4
## New features
 - Add base and staging models for EdFi finance domain resources: `balance_sheet_dimensions`, `chart_of_accounts`, `function_dimensions`, `fund_dimensions`, `object_dimensions`, `operational_unit_dimensions`, `program_dimensions`, `project_dimensions`, `source_dimensions`, `local_accounts`, `local_actuals`, `local_budgets`, `local_contracted_staffs`, `local_encumbrances`, `local_payrolls`
 - Add `k_student_program` surrogate key to all 8 student program association stage models and their dependent models. Key components: `tenant_code`, `api_year`, `student_unique_id`, `ed_org_id`, `program_ed_org_id`, `program_name`, `program_type`, `program_enroll_begin_date`.
 - Add new `program_participation_statuses` sub-tables for all 8 program association types, unpacking `v_program_participation_statuses` into flat rows with `participation_status`, `status_begin_date`, `designated_by`, and `status_end_date`.
 - Add new fields from Data Standard 5 to `student_education_organization_associations`: internet_access fields, primary_learning_device fields, and v_displaced_students collection
## Under the hood
 - Add missing `program_ed_org_id` extraction to `base_ef3__student_migrant_education_program_associations`.
 - Add `gen_skey` macro entries for finance domain surrogate key generation
 - Harden github action for release notes automation
## Fixes
 - Deduplication for all program association stage models now partitions by `k_student_program` instead of the previous `k_student, k_program, program_enroll_begin_date, school_year`. This is a more precise natural key that correctly includes `ed_org_id`.
 - Fix deduplication logic in `stg_ef3__calendars` to prefer _matching_ api_year (to school_year) rather than _latest_ api_year. Protects against accidental x-year imports.

# edu_edfi_source v0.6.3
## New features
 - Add fields to `course_transcripts` models, including `external_ed_org_name`
 - Add fields to `staff_education_organization_contact_associations`
 - Implement `derive_school_year` in `stg_ef3__student_school_associations`, allowing implementations to override null school years based on configuration.
## Under the hood
 - Move macro `derive_school_year` from `edu_wh` to here, and implement this macro in `stg_ef3__student_assessments` instead of downstream in wh
## Fixes
 - Fix datatype of `base_ef3__student_cte_program_associations.student_unique_id` to string, match other models
 - Fix datatype of `student_school_attendance_events.school_id` and `school_year` to explicit int, match other models

# edu_edfi_source v0.6.2
## Under the hood
- Update the following TPDM/EPDM base and stage models, to support new edu_wh models:
  - base_epdm__certification_exam_results
  - stg_epdm__certification_exams
  - stg_epdm__certification_exam_results
## Fixes
- Fix invalid reference for relationships test on `stg_ef3__student_program_evaluations`

# edu_edfi_source v0.6.1
## Under the hood
- `extract_descriptor()` macro now correctly handles descriptors in cases where the field name doesn't match the underlying descriptor code (e.g. birthCountryDescriptor -> countryDescriptor)

# edu_edfi_source v0.6.0
## New features
- Add base/stg models for new SEDM `student_ieps` and `iep_events`
- Add Ed-Fi Data Standard v5 special education base/stage models: `base_ef3__program_evaluations`, `base_ef3__student_program_evaluations`, `base_ef3__student_special_education_program_eligibility_associations`, `stg_ef3__program_evaluations`, `stg_ef3__student_program_evaluations`, `stg_ef3__student_special_education_program_eligibility_associations`
- Add columns to `base_ef3__student_special_education_program_associations` that are new in Ed-Fi Data Standard v5.2
- Add `stg_ef3__sections__programs`
- Add `k_person` to `stg_ef3__staffs` (useful for TPDM/EPDM domain links)
## Under the hood
- Breaking change if your project is using the TPDM/EPDM domain: The variable `edu:tpdm:enabled` has been renamed to `src:domain:tpdm:enabled` to remain consistent with the existing domain variables.
- Breaking changes if your project is using the TPDM/EPDM domain: removed `k_survey_response_person_target_association`, `k_candidate_educator_preparation_program_association` and renamed `k_educator_prep_program` to `k_educator_preparation_program`
## Fixes

# edu_edfi_source v0.5.3
## New features
- Add `stg_tpdm__candidates__other_names`, `stg_tpdm__candidate_races`, and modify `stg_tpdm__candidates` to support `dim_candidate` model
## Fixes
- Fix missing column from test `cfg_student_assessment_score_name_dupes`
- Minor fixes for Databricks compatibility

# edu_edfi_source v0.5.2
## New features
- Add `stg_ef3__student_academic_records__academic_honors` to capture academic honors from student academic records
- Updated `extract_extension.sql` macro to allow for extensions to be defined in the edu_edfi_source `dbt_project.yml` and enabled per project.
  - And added the tpdm/epdm predefined extension to `dbt_project.yml`
## Fixes
- To fix keys that were triggering faulty dbt test failures:
  - Updated `gen_skey.sql` macro. Changed the order of `k_survey_section` column list. Changed survey_section_title from snake case to camel case. 
  - Corrected `stg_ef3__survey_section_responses.sql` model `k_survey_section_response` variable. previously missing `survey_response_id` variable. 

# edu_edfi_source v0.5.1
## New features
- Add base/stage models `base_ef3__student_school_food_service_program_association`, `stg_ef3__student_school_food_service_program_association`, `stg_ef3__stu_school_food_service__program_services`
- Add base/stage models `base_ef3__student_migrant_education_program_associations`, `stg_ef3__student_migrant_education_program_associations`, `stg_ef3__stu_migrant_edu__program_services`
- Add `stg_ef3__students__other_names`
## Under the hood
- Add `k_assessment` to `stg_ef3__student_assessments__score_results` and `stg_ef3__student_assessments__performance_levels` for use downstream
## Fixes
- Fix deduplication logic of `stg_ef3__course_transcripts` to remove duplicates from across ODS years, by replacing `k_course` (tied to api_year) with `course_code, course_ed_org_id` in the deduplication key

# edu_edfi_source v0.5.0
## New features
- Add Databricks platform compatibility
  - The only potentially breaking change: `base_ef3__discipline_incidents.v:incidentTime` datatype switched from time to string.
- Add new optional fields in `student_education_organization_associations` and `student_school_associations` from Ed-Fi Data Standard v5:
  - stuEdOrg: `gender_identity`, `supporter_military_connection`
  - stuSchAssoc: `is_school_choice`, `school_choice_basis`, `enrollment_type`, `next_year_school_id`, `next_year_grade_level`

# edu_edfi_source v0.4.10
## New features
- Add base/stage model for `StudentCTEProgramAssociation`
- Add stage model `stg_ef3__stu_cte__program_services` to flatten program services list for `StudentCTEProgramAssociation`
## Fixes
- Add handling of multiple academic subjects per course for DS 5.0 compatibility; new `stg_ef3__courses__academic_subjects` model and new `v_academic_subjects` columns in `base_ef3__courses` and `stg_ef3__courses` models.
- Correctly cast minimum and maximum credits for courses to float instead of int.


# edu_edfi_source v0.4.9
## Fixes
- Update unique key of staff section association for DS 5.0 compatibility

# edu_edfi_source v0.4.8
## Fixes
- Fix unique key of `k_objective_assessment` to account for recent update to include obj assess subject.

# edu_edfi_source v0.4.7
## New features
- Add base/stage models for `staffEducationOrganizationContactAssociations`
- Add (optional) support for incremental materialization of most expensive stg models
## Fixes
- Fix unique key of `k_assessment` in `stg_ef3__objective_assessments`
- Fix unique key `k_student_assessment` in `stg_ef3__student_assessments` to include `student_unique_id` (relevant only where `student_assessment_identifier` is not on its own unique)
- Fix surrogate key generation for References that include Descriptors that utilize EDU's 'replace descriptor' functionality

# edu_edfi_source v0.4.6
## Fixes
- Fix deduplication logic in all stg models to handle deleted records correctly before removal. This brings EDU more in sync with ODS true state
- Fix unique key in `stg_ef3__student_objective_assessments` to include assessment_identifier to handle edge case duplicates

# edu_edfi_source v0.4.5
## New features
- Add base/stage models for `restraintEvents`
- Add partial support for TPDM Core and TPDM Community

# edu_edfi_source v0.4.4
## Fixes
- Handle invalid timestamp formatting in student_assessments
- Fix coalesce logic for academic subjects in `stg_ef3__objective_assessments` and `stg_ef3__student_objective_assessments` to hydrate correctly when populated in respective Ed-Fi element's `academicSubject` field

# edu_edfi_source v0.4.3
## Fixes
- Add missing `program_enroll_end_date` to every stg-stu-program `__program_services` + `stu_spec_ed__disabilities`

# edu_edfi_source v0.4.2
## Fixes
- Fix surrogate key creation for `stg_ef3__grading_periods` to properly hanlde lowering of alphanumeric column (grading_period_name) that is part of natural key

# edu_edfi_source v0.4.1
## Fixes
- Fix surrogate key creation for `stg_ef3__student_contact_associations` to properly hanlde lowering of alphanumeric columns that are part of natural keys

# edu_edfi_source v0.4.0
## New features
- Add `stg_ef3__stu_ed_org__cohort_years` tracking student cohort designations (flattens Ed-Fi collection `cohort_years` for easier downstream use)
- Add base/stage models for `contacts` and `student_contact_associations`, added due to the rename from parent to contact in Ed-Fi data standard v5.0.
- Rename `k_parent` to `k_contact` in `stg_ef3__survey_responses`.
- Add `gender_identity`, `preferred_first_name`, `preferred_last_name` columns to `staffs` (Ed-Fi Data Standard v5.0 additions)
- Add `section_type` descriptor column to `sections` (Ed-Fi Data Standard v5.0 addition)
- Add `responsible_teacher_staff_reference`, `v_programs`, `v_sections` columns to `course_transcripts` (Ed-Fi Data Standard v5.0 additions)
- Add `v_programs` column to `course_transcripts` (Ed-Fi Data Standard v5.0 addition)
## Under the hood
- Add columns to `base_ef3__parents` to allow data to be unioned into new `stg_ef3__contacts` model
- Update package dependency `dbt_utils` to 1.3.0, including alignment to renamed `generate_surrogate_key()` macro. Note, this change now treats nulls and empty strings as distinct values in surrogate key generation.
- Make package macro calls to `extract_descriptor` explicit so `flatten_arrays` can be used by outer packages
## Fixes
- Fix typo in column name `courses.maxCompletionsForCredit`
- Fix surrogate key creation for `stg_ef3__student_academic_records`, `stg_ef3__student_objective_assessments`, and `stg_ef3__students` to properly handle lowering of alphanumeric columns that are part of natural keys
- Rename `stg_ef3__staff__races` to `stg_ef3__staffs__races` for consistency with EDU naming conventions

# edu_edfi_source v0.3.6
## Fixes
- Fix data type on base_ef3__student_special_education_program_associations.student_unique_id

# edu_edfi_source v0.3.5
## Fixes
- Remove records deleted from Ed-Fi in `student_education_organization_associations` and `student_parent_associations`
## Under the hood
- Add `v_ext` handling in `discipline` and `student_academic_record` flattened models
- Add missing references/surrogate key generation for ed_orgs in `graduation_plans` and `courses`

# edu_edfi_source v0.3.4
## New features
- Add base/stage models for student_education_organization_responsibility_associations
- Add column `last_modified_timestamp` to every base table (via `source_edfi3` macro). This includes timestamps of Ed-Fi deletes, which is helpful for tracking down when deletes occurred.
## Under the hood
## Fixes
- Improve performance of `stg_ef3__student_assessments` by fixing a join in `int_ef3__student_assessments__identify_subject`. Also fixes edge case bug (only applicable where assessments were loaded incorrectly).

# edu_edfi_source v0.3.3
## New features
## Under the hood
- Add explicit namespacing for macro call: `edu_edfi_source.extract_descriptor()` within `gen_skey()` so `gen_skey()` can be used outside this package
## Fixes
- Force staff_unique_id and student_unique_id to lower in construction of `k_staff` and `k_student`. This is needed for keys to match foreign keys generated using `gen_skey()` macro.

# edu_edfi_source v0.3.2
## New features
- Add `base_ef3__staff_education_organization_employment_associations`
- Add `stg_ef3__staff_education_organization_employment_associations`
- Add `stg
# edu_edfi_source v0.3.2
## New features
- Add `base_ef3__staff_education_organization_employment_associations`
- Add `stg_ef3__staff_education_organization_employment_associations`
- Add `stg_ef3__staff__races`

# edu_edfi_source v0.3.1
## Fixes
- Fix to `stg_ef3__student_assessments`: remove deleted records


# edu_edfi_source v0.3.0
## New features
- Bring SEA and ESC in line with LEA by using abbreviated names and keys
## Fixes
- Fix spelling of `stg_ef3__stu_ed_org__disabilities.disability_designation`
- Fix unique key of `stg_ef3__student_school_attendance_events` and `stg_ef3__student_section_attendance_events` to correctly align with Ed-Fi key. This creates new records that are handled in edu_wh v0.3.0

# edu_edfi_source v0.2.15
## Under the hood
- add k_student_xyear to student assessment models
## Fixes
- Fix deduplication ordering in student academic records

# edu_edfi_source v0.2.14
## New features
- Add models for SEAs
## Under the hood
- Tag cohort models for easy disabling when not in use
## Fixes
- Fix typo on attendance durations

# edu_edfi_source v0.2.13
## New features
- Add base & stage models for learning standards, and stg_ef3__grades__learning_standards for student-learning standard-grades

# edu_edfi_source v0.2.12
## Fixes
- Fix a rare edge case in the grain of the discipline model against multi-year ODSes

# edu_edfi_source v0.2.11
## New features
- Add studentAcademicRecord diplomas model

# edu_edfi_source v0.2.10
## Under the hood
- On Assessment records, use timestamps without timezones for better compatibility

# edu_edfi_source v0.2.9
## Fixes
- Fix discipline-behavior grain
- Add missing model config for disabilities

# edu_edfi_source v0.2.8
## Fixes
- Handle single quotes in Descriptors when swapping from codeValue to shortDescription

# edu_edfi_source v0.2.7
## New features
- Allow for swapping descriptor codeValues for shortDescriptions or Descriptions
## Fixes
- Fix attribution of Objective Assessments to the correct Academic Subject

# edu_edfi_source v0.2.6
## New features
- Add models for the main components of the Survey domain
- Add model for disabilities on studentSpecialEducationProgramAssociation
## Under the hood
- Change the way foreign key generation works: optional references that are Null
    will now produce a Null key rather than a valid hash that doesn't join to anything

# edu_edfi_source v0.2.5
## Fixes
- Bugfix release: address inconsistent casing in deletes IDs in Ed-Fi deployments

# edu_edfi_source v0.2.4
## Fixes
- Bugfix release: correct typo

# edu_edfi_source v0.2.3
## Fixes
- Bugfix release: correct typo
- Add to default non-offender codes

# edu_edfi_source v0.2.2
## New features
- Add models for education service centers
- Add additional discipline/behavior models

## Under the hood
- Update `extract_extension` macro to handle multiple models
- Add school_year to staff ed org assignments

# edu_edfi_source v0.2.1
## Under the hood
- Standardize naming conventions across program models
- Add minimum dbt version requirement

# edu_edfi_source v0.2.0
## New features
- Add optional domain disabling to all non-core models, using vars in dbt_project.yml.
## Under the hood
- Add a single model properties file under each subdirectory, as per DBT recommendation.
## Fixes
- Remove unnecessary deduplication keys for program association staging models


# edu_edfi_source v0.1.3
## New features
- Add simplified `full_address` field to models containing addresses
## Under the hood
- Simplify `do_not_publish_indicator` to `do_not_publish`
## Fixes
- Fix incorrect indentation on cohort test


# edu_edfi_source v0.1.2
## New features
- Add models for studentLanguageInstructionProgramAssociations, studentHomelessProgramAssociations, and studentTitleIPartAProgramAssociations
- Add model for Special Education Program Services
- Add models for cohorts
- Add model for graduation plans
## Fixes
- Remove unnecessary deduplication keys for program association staging models


# edu_edfi_source v0.1.1
## New features
- Add models for descriptors
- Add model for student languages
- Add model for student telephone numbers
- Add model for Parents
- Add model for studentParentAssociations

## Under the hood
- Factor out handling of common sub-objects like addresses and phone numbers to macros

## Fixes

# edu_edfi_source v0.1.0
Initial release
