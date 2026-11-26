# Staging Projections Model: Methodology

## 1. Model purpose

The Staging Projections Model projects future cancer diagnoses by stage under alternative early diagnosis trajectories.

The model combines projected cancer incidence, observed stage distributions and assumptions about future early diagnosis performance. It is intended to support cancer planning, policy analysis and scenario modelling.

The outputs are scenario-based projections rather than precise forecasts.

## 2. Model scope

The model produces projections by:

- financial year;
- tumour group;
- stage at diagnosis; and
- projection scenario.

The model is designed to run in the NHS England Databricks environment using PySpark.

## 3. Model structure

The model consists of the following main stages:

1. Produce cancer incidence projections.
2. Load and process observed diagnoses by stage.
3. Load early diagnosis targets and policy assumptions.
4. construct projected early diagnosis trajectories.
5. translate the early diagnosis trajectories into diagnoses by stage.
6. produce the final projection outputs.
7. run quality assurance checks.

## 4. Cancer incidence projections

Cancer incidence projections provide the total number of diagnoses to be distributed across stages in each future financial year.

The model uses historical cancer incidence data and projected growth to produce future incidence estimates by tumour group.

These projections represent the expected total number of cancer diagnoses before the stage distribution is applied.

## 5. Observed diagnoses by stage

The model uses National Disease Registration Service full-registration data to establish historical diagnoses by stage.

The source data are processed to produce stage distributions by tumour group and time period.

The stage categories used in the model are:

- stage 1;
- stage 2;
- stage 3;
- stage 4; and
- unknown stage.

Stages 1 and 2 are treated as early-stage diagnoses. Stages 3 and 4 are treated as late-stage diagnoses.

## 6. Early diagnosis measure

The principal early diagnosis measure is the proportion of staged cancers diagnosed at stages 1 or 2.

This is calculated as:

**Early diagnosis proportion = diagnoses at stages 1 and 2 ÷ diagnoses at stages 1 to 4**

Diagnoses with an unknown stage are excluded from the denominator of this measure.

## 7. Projection scenarios

The model applies alternative assumptions about future early diagnosis performance.

These assumptions may include:

- continuation of existing trends;
- national early diagnosis targets;
- cancer-specific improvements;
- policy-related improvements; and
- alternative analytical scenarios.

Each scenario defines a future trajectory for the proportion of staged cancers diagnosed at stages 1 or 2.

Scenario assumptions should be reviewed and documented whenever the model is updated.

## 8. Projecting diagnoses by stage

The projected early diagnosis trajectory determines the future split between early-stage and late-stage diagnoses.

The model then distributes projected incidence across individual stages using assumptions derived from observed stage distributions.

The resulting projections estimate the number of diagnoses at:

- stage 1;
- stage 2;
- stage 3;
- stage 4; and
- unknown stage.

Projected stage volumes should sum to the corresponding total incidence projection for each tumour group, financial year and scenario.

## 9. Model outputs

The final outputs include projected diagnosis volumes and stage distributions by:

- financial year;
- tumour group;
- stage at diagnosis; and
- projection scenario.

Outputs may also include derived measures such as:

- the projected proportion diagnosed at stages 1 or 2;
- the projected number of early-stage diagnoses;
- differences between scenarios; and
- changes relative to a baseline projection.

Model outputs are not stored in this GitHub repository.

## 10. Quality assurance

The model includes quality assurance checks covering the principal input, intermediate and output datasets.

Checks should include:

- required fields are not null;
- projected diagnosis volumes are not negative;
- proportions remain between 0 and 1;
- expected tumour groups and financial years are present;
- stage-level projections sum to total projected incidence;
- early diagnosis measures can be reproduced from stage-level outputs; and
- all projection scenarios have complete outputs.

The model should not be used if any required QA check fails.

## 11. Assumptions

The model depends on assumptions about:

- future cancer incidence;
- future early diagnosis performance;
- the distribution of early-stage diagnoses between stages 1 and 2;
- the distribution of late-stage diagnoses between stages 3 and 4;
- the future proportion of diagnoses with an unknown stage; and
- the timing and scale of policy-related improvements.

The assumptions used in a model run should be documented alongside the resulting outputs.

## 12. Limitations

The projections are dependent on the quality and completeness of the underlying data.

Future incidence and stage distributions may differ from the assumptions used in the model. Results may also be affected by changes in registration completeness, staging practice, diagnostic activity, screening activity or cancer case mix.

The model does not predict individual patient outcomes.

Results should be interpreted as analytical scenarios and considered alongside the model assumptions and wider evidence.

## 13. Reproducibility

The model code is version-controlled in GitHub and designed to run in Databricks.

Source data are not included in the repository. Users must have authorised access to the relevant NHS England data and analytical environment.

Changes to code, assumptions, mappings or methodology should be:

1. made on a separate Git branch;
2. tested in Databricks;
3. reviewed through a pull request; and
4. documented in the repository.

## 14. Updating the methodology

This document should be updated whenever there is a material change to:

- the model structure;
- input data;
- tumour group mappings;
- projection methods;
- scenario assumptions;
- output definitions; or
- quality assurance requirements.
