# Staging Projections Model

The Staging Projections Model is a Databricks-based model developed by the NHS England Cancer Analysis and Insights Team (CAIT).

The model projects future cancer diagnoses by stage under alternative early diagnosis trajectories. It combines projected cancer incidence with observed stage distributions and assumptions about future early diagnosis performance.

## Purpose

The model provides a consistent framework for:

- projecting future cancer incidence;
- projecting future early diagnosis performance;
- applying policy and scenario assumptions;
- translating early diagnosis trajectories into diagnoses by stage; and
- comparing alternative projection scenarios.

The model is intended to support analytical and planning work. Its outputs are projections rather than precise forecasts of future cancer diagnoses.

## How the model works

The model is implemented in PySpark and run in Databricks.

The main stages of the model are:

1. Load and process cancer incidence projections.
2. Load observed cancer diagnoses and stage distributions.
3. Load early diagnosis targets and policy assumptions.
4. Construct projected early diagnosis trajectories.
5. Project the number of diagnoses by stage.
6. Produce model outputs.
7. Run quality assurance checks.

## Data

The model uses data including:

- cancer incidence projections;
- NDRS full-registration cancer data;
- observed diagnoses by stage;
- early diagnosis targets; and
- scenario-specific policy assumptions.

The underlying NHS England datasets are not included in this repository.

Users require appropriate access to the relevant NHS England analytical environment and source datasets to run the model.

## Running the model

The model is designed to run in the NHS England Databricks environment.

To run the model:

1. Clone or import this repository into Databricks.
2. Open the staging projections notebook.
3. Confirm that the required source datasets are available.
4. Review the projection parameters and scenario assumptions.
5. Run the notebook cells in order.
6. Review the QA checks before using the resulting projections.

## Outputs

The model produces projected cancer diagnoses by dimensions including:

- financial year;
- tumour group;
- stage at diagnosis; and
- projection scenario.

Model outputs are not stored in this repository.

## Quality assurance

The model includes QA checks to identify issues such as missing values, invalid projected values and inconsistencies in the projection outputs.

All QA checks should pass before model outputs are used.

## Limitations

The projections depend on the quality of the underlying data and the assumptions used to project future incidence, early diagnosis and diagnoses by stage.

Results should therefore be interpreted as scenario-based projections and considered alongside the assumptions used to generate them.

## Contributing

Changes to the model should be made through a separate Git branch and reviewed through a pull request before being merged into the main version.

## Contact

The Staging Projections Model is maintained by the NHS England Cancer Analysis and Insights Team (CAIT).

Questions or issues relating to the model can be raised through this GitHub repository.
