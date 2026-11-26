# Databricks notebook source
# DBTITLE 1,Import libs
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from itertools import chain
from pyspark.sql.window import Window
from pyspark.ml.regression import GeneralizedLinearRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.linalg import Vectors
from pyspark.sql import Row
from functools import reduce
import pandas as pd
from pyspark.sql import DataFrame
import numpy as np

# COMMAND ----------

# MAGIC %md
# MAGIC # CRUK Incidence Projections

# COMMAND ----------

# DBTITLE 1,Load CRUK incidence projections data and tumour groupings
# Load the CRUK incidence projections reference file from the CAIT lake.
# This is the raw projections table that we use as the starting point for the incidence build.
# Worth being explicit here - if a newer version has been supplied, it needs uploading to the lake first,
# otherwise everything downstream will still be using the old file.
CRUK_inc = (
    spark.read
    .option("header","true")
    .csv("abfss://analytics-projects@udalstdataanalysisprod.dfs.core.windows.net/CAIT/CAIT/Lookups/CRUK cancer incidence projections 2018.csv")
)

# Load the tumour mapping file used for this bit of the model.
# This is what lets us map the CRUK cancer site names onto the tumour groupings we want later on.
# Slight gotcha here: this is not the same mapping used in the Referral Growth model,
# so don't assume the groupings line up exactly across the two.
CRUK_mapping = (
    spark.read
    .option("header","true")
    .csv("abfss://analytics-projects@udalstdataanalysisprod.dfs.core.windows.net/CAIT/CAIT/Lookups/CRUK tumour type mapping STAGING TREATMENT DEMAND.csv")
)

# COMMAND ----------

# DBTITLE 1,Filter for England only, post-2012 and append tumour grouping
# First trim the CRUK projections down to just England and the years we care about.
# No point carrying the full file through the rest of the notebook when everything downstream is England-only and post-2011.
# Also keep just the few columns we need at this stage so the join below stays nice and tidy.

CRUK_inc = CRUK_inc.filter("Country = 'England' AND Year > 2011").select(
    "Year",
    "CancerSite",
    "Cases"
).join(
    CRUK_mapping,
    CRUK_inc.CancerSite == CRUK_mapping["CRUK mapping"],
    how="left"
)

# Then join on the tumour mapping so each CRUK cancer site can aggregate up into our cohort tumour groupings later on.
# Left join because we want to keep all incidence rows, even if a site is missing from the mapping file and needs checking.

# COMMAND ----------

# DBTITLE 1,Aggregate by tumour grouping and Year
# Aggregate the raw CRUK incidence rows up to tumour-group/year level.

# At this point the mapping join has already attached "New Mapping for Cohort tumours",
# so we can aggregate all contributing cancer sites into the cohort tumour grouping used downstream.

# We sum cases within each tumour group and calendar year to create a single annual total.

# Keeping this aggregated table tidy here makes the FY conversion in the next cell much simpler.

CRUK_inc = CRUK_inc.groupBy("New Mapping for Cohort tumours", "Year").agg(F.sum("Cases").alias("Total_Cases"))

display(CRUK_inc)


# COMMAND ----------

# DBTITLE 1,Convert to FY
# Build financial-year incidence from calendar-year CRUK projections.
#
# CRUK gives us annual calendar-year case counts by tumour group.
# Downstream, however, the model works in financial years (e.g. 2019-20).
#
# To convert calendar-year incidence into financial-year incidence, we use a
# simple weighted average across adjacent years:
#   FY cases = 75% of year N cases + 25% of year N+1 cases
#
# To do that, we first need visibility of the following year's case total within
# each tumour group, so we define a window ordered by Year inside each group.
#
# Create a window to get next year's cases for each tumour group

w = Window.partitionBy("New Mapping for Cohort tumours").orderBy("Year")

# Add next year's cases
CRUK_inc_with_next = CRUK_inc.withColumn(
    "Next_Year_Cases",
    F.lead("Total_Cases").over(w)
)

# Calculate FY cases
CRUK_inc_FY = (
    CRUK_inc_with_next
    .withColumn(
        "Financial_Year",
        F.concat_ws(
            "-",
            F.col("Year").cast("string"),
            (F.col("Year") + 1).cast("string").substr(3,2)
        )
    )
    .withColumn(
        "FY_Cases",
        F.col("Total_Cases") * 0.75 + F.col("Next_Year_Cases") * 0.25
    )
    .filter(F.col("Next_Year_Cases").isNotNull())
    .select(
        F.col("New Mapping for Cohort tumours").alias("Tumour_Group"),
        "Financial_Year",
        F.col("FY_Cases").alias("Total_Cases")
    )
)

display(CRUK_inc_FY)

# COMMAND ----------

# DBTITLE 1,Relative incidence (to 2019-20)
# Get the 2019-20 projected incidence for each tumour group.
# This is our baseline year for the relative incidence calc below.
# Everything gets scaled relative to 2019-20 so we can
# express later years as a multiple of that starting point.

cruk_2019_20 = CRUK_inc_FY.filter(F.col("Financial_Year") == "2019-20") \
    .select("Tumour_Group", F.col("Total_Cases").alias("Cases_2019_20"))

# Now join that 2019-20 baseline back onto the full FY incidence table.
# Once we've got both values side by side, we calculate relative incidence
# as projected cases in a given FY divided by the 2019-20 cases for that tumour group.
# So a value of 1 means flat vs baseline, above 1 means growth, below 1 means decline.
# After that we drop the helper baseline column because we don't need to carry it forward.

CRUK_inc_FY_rel = CRUK_inc_FY.join(
    cruk_2019_20, on="Tumour_Group", how="left"
).withColumn(
    "rel_inc", F.col("Total_Cases") / F.col("Cases_2019_20")
).drop("Cases_2019_20")

display(CRUK_inc_FY_rel)

# COMMAND ----------

# MAGIC %md
# MAGIC # NDRS Full Registration by Stage Data

# COMMAND ----------

# DBTITLE 1,Load NDRS Incidence by Stage Data
# Load the 2019 full-registration staging file from the lake.
# This gives us the observed stage split by cancer type that we use as the baseline shape for later projections.
# Worth keeping this bit explicit because everything downstream assumes this is the 2019 position.

incidence_data_2019 = (
    spark.read
    .option("header", "true")
    .csv("abfss://analytics-projects@udalstdataanalysisprod.dfs.core.windows.net/CAIT/CAIT/Lookups/NDRS_2019_staging.csv")
)

# The source file is wide, with one column per stage.
# To make the later calcs simpler, we reshape it into a long format with one row per cancer type / stage combo.
# We only want the stage columns here, which sit after the first identifier column.

stage_cols = incidence_data_2019.columns[1:6]

incidence_data_2019_long = incidence_data_2019.selectExpr(
    "`{}`".format(incidence_data_2019.columns[0]),
    "stack({}, {}) as (Stage, Cases)".format(
        len(stage_cols),
        ", ".join(["'{}', `{}`".format(col, col) for col in stage_cols])
    )
).withColumn("Cases", F.col("Cases").cast("double"))

# Then add each stage as a share of the total within cancer type.
# This means the proportions sum to 100% for each site, which is useful for QA and later checks.
# We partition by the cancer-type column so each site's percentages are worked out independently.

window_cancer = Window.partitionBy(incidence_data_2019.columns[0])
incidence_data_2019_long = incidence_data_2019_long.withColumn(
    "Percentage",
    (F.col("Cases") / F.sum("Cases").over(window_cancer))
)

display(incidence_data_2019_long)

# COMMAND ----------

# DBTITLE 1,Calculate 2019 ED rates
# We want the baseline ED position by cancer type from the 2019 staging file.
# For this, "early" means stage 1 + stage 2, and the denominator is all staged cases (1 to 4).
# So first we total up the early-stage cases for each cancer type.
# Then we total up all staged cases separately so we can divide one by the other.
# That gives us the current early diagnosis rate that gets carried through the later target calcs.

early_stages = incidence_data_2019_long.filter(F.col("Stage").isin(["1", "2"])) \
    .groupBy(incidence_data_2019_long.columns[0]) \
    .agg(F.sum("Cases").alias("early_cases"))

all_stages = incidence_data_2019_long.filter(F.col("Stage").isin(["1", "2", "3", "4"])) \
    .groupBy(incidence_data_2019_long.columns[0]) \
    .agg(F.sum("Cases").alias("all_cases"))

from pyspark.sql.functions import col

# Join the two totals back together by cancer type.
# Once both numerators and denominators are side by side, calculate the baseline ED rate.
# Keep the output tidy here because it gets joined straight onto the projected stage table later on.

ED_2019 = early_stages.join(all_stages, on=incidence_data_2019_long.columns[0]) \
    .withColumn("early_diagnosis_rate", col("early_cases") / col("all_cases")) \
    .select(
        col(incidence_data_2019_long.columns[0]).alias("Cancer_Type"),
        "early_diagnosis_rate"
    )

display(ED_2019)

# COMMAND ----------

# MAGIC %md
# MAGIC # Load ED targets, policy improvements, etc.

# COMMAND ----------

# DBTITLE 1,Load policy improvements (by cancer type and FY)
# Load the policy improvement table from the CAIT lake.
# This is the site-specific uplift input that gets added on top of the national improvement target later on.
# Worth keeping this separate and explicit here because it is one of the main policy levers in the model.
# We also tidy the key fields up straight away so the later join behaves as expected.
 
# Load the table from the CAIT Lake
Policy_imp = (
    spark.read
    .option("header","true")
    .csv("abfss://analytics-projects@udalstdataanalysisprod.dfs.core.windows.net/CAIT/CAIT/Lookups/Staging policy projections.csv")
).withColumn("Policy", F.col("Policy").cast("double")) \
 .withColumn("Financial_Year", F.concat_ws("-", F.col("Year").cast("string"), (F.col("Year") + 1).cast("string").substr(3,2)))

# Optional de-dupe correction at the very end of the load.
# Keep the original read/cast/FY logic exactly as-is above, then standardise to one row per
# Cancer type / Financial_Year in case the source file contains accidental duplicates.
#
# Policy values are additive uplifts used in a later join, so duplicate rows would otherwise
# duplicate-match and inflate downstream results. Taking the max Policy within each key pair is
# a conservative tidy-up here: exact duplicate rows collapse away, and if conflicting values ever
# appear for the same key, we retain the highest uplift rather than summing them.
Policy_imp = Policy_imp.groupBy("Cancer type", "Financial_Year").agg(
    F.max("Policy").alias("Policy")
)

display(Policy_imp)

# COMMAND ----------

# DBTITLE 1,Load all cancer trajectory
import pyspark.sql.functions as F

# Load the all-cancer ED trajectory table from the lake.
# This is the national trajectory input that later gets compared to the modelled baseline ED position
# Tidy up FY fields to match current format
 
# Load the table from the CAIT Lake
Trajectory = (
    spark.read
    .option("header","true")
    .csv("abfss://analytics-projects@udalstdataanalysisprod.dfs.core.windows.net/CAIT/CAIT/Lookups/All cancer ED trajectory.csv")
)

Trajectory = Trajectory.withColumn("Trajectory", F.col("Trajectory").cast("double")) \
    .withColumn("FY", F.regexp_replace(F.col("FY"), "/", "-"))

display(Trajectory)

# COMMAND ----------

# MAGIC %md
# MAGIC # Target projections

# COMMAND ----------

# DBTITLE 1,Multiply relative incidence by 2019 stage split
# Take the 2019 long staging table back to a wide format by cancer type.
# We want one row per cancer type here, with separate columns for stages 1 to 4 plus unstaged.
# This makes the later joins and projevted volumes calcs easier to follow.
# First sum cases by cancer type and stage, just to make sure we have a clean single value for each combi
# Then pivot stage values out into columns and fill any gaps with zero to prevemt later errors

inc_2019_wide = incidence_data_2019_long.groupBy(incidence_data_2019_long.columns[0], "Stage") \
    .agg(F.sum("Cases").alias("Cases")) \
    .groupBy(incidence_data_2019_long.columns[0]) \
    .pivot("Stage", ["1", "2", "3", "4", "Unstaged"]) \
    .sum("Cases") \
    .fillna(0)

# Join relative incidence table to wide stage table
rel_inc_stages = CRUK_inc_FY_rel.join(
    inc_2019_wide,
    CRUK_inc_FY_rel.Tumour_Group == inc_2019_wide[incidence_data_2019_long.columns[0]],
    "inner"
).select(
    CRUK_inc_FY_rel.Tumour_Group.alias("Cancer_Type"),
    CRUK_inc_FY_rel.Financial_Year,
    (F.col("1") * CRUK_inc_FY_rel.rel_inc).alias("Stage 1"),
    (F.col("2") * CRUK_inc_FY_rel.rel_inc).alias("Stage 2"),
    (F.col("3") * CRUK_inc_FY_rel.rel_inc).alias("Stage 3"),
    (F.col("4") * CRUK_inc_FY_rel.rel_inc).alias("Stage 4"),
    (F.col("Unstaged") * CRUK_inc_FY_rel.rel_inc).alias("Unknown")
)

# Join Current ED
result = rel_inc_stages.join(
    ED_2019,
    rel_inc_stages.Cancer_Type == ED_2019.Cancer_Type,
    "left"
).drop(ED_2019.Cancer_Type) \
 .withColumnRenamed("early_diagnosis_rate", "Current ED")

display(result)

# COMMAND ----------

# DBTITLE 1,Calculate ED shift relative to 2018/19
# Pull out the 2018-19 all-cancer trajectory value first.
# This is the baseline point we want to compare every other FY against.

trajectory_2018_19 = Trajectory.filter(F.col("FY") == "2018-19").select(F.col("Trajectory")).first()[0]

# Now add a relative-to-baseline version of the trajectory.
# This shows the absolute movement from 2018-19 rather than the raw trajectory itself.
# So the baseline year should come out as 0, later years above 0 if they increase,
# and below 0 if they ever sit under the starting point.

Trajectory_rel = Trajectory.withColumn(
    "Relative to 2018/19",
    F.col("Trajectory") - F.lit(trajectory_2018_19)
)

display(Trajectory_rel)

# COMMAND ----------

# DBTITLE 1,Calculate projected base ED
# Aggregate the site-level projected stage volumes up to all-cancer FY totals.
# We want one row per financial year here so we can compare the baseline projected ED
# against the national trajectory in the next step.
# This is just suming the projected counts across all tumour groups for each stage bucket,
# while keeping unknowns separate so we can still see the unstaged volume if we need it.
# The ED calc below still uses staged cases only, i.e. stages 1 to 4 in the denominator.
 
# Group by Financial_Year and sum stage columns
results_grouped = result.groupBy("Financial_Year").agg(
    F.sum("Stage 1").alias("Stage 1"),
    F.sum("Stage 2").alias("Stage 2"),
    F.sum("Stage 3").alias("Stage 3"),
    F.sum("Stage 4").alias("Stage 4"),
    F.sum("Unknown").alias("Unknown")
)

# Calculate Baseline_projected_ED
results_grouped = results_grouped.withColumn(
    "Baseline_projected_ED",
    (F.col("Stage 1") + F.col("Stage 2")) /
    (F.col("Stage 1") + F.col("Stage 2") + F.col("Stage 3") + F.col("Stage 4"))
).orderBy("Financial_Year")

display(results_grouped)

# COMMAND ----------

# DBTITLE 1,ED target improvements table
# Join the all-cancer trajectory to the projected baseline ED by FY.
# This puts the policy trajectory and the modelled baseline on the same row
# so we can work out the national improvement gap year by year.
# Using an inner join here because we only want FYs that exist in both inputs (should be all).

# Once both values are side by side, calculate the national improvement target.
# In practice this is just the gap between the trajectory and the baseline projected ED.
# Positive values mean the model needs extra improvement to hit trajectory.

# Keep the output neat and only carry the columns we need.
# Rename FY to Financial_Year here so the next join is straightforward.
# Then sort by FY just to make the table easier to read and sense-check.

ED_target_imps = Trajectory_rel.join(
    results_grouped.select("Financial_Year", F.col("Baseline_projected_ED")),
    Trajectory_rel.FY == results_grouped.Financial_Year,
    "inner"
).withColumn(
    "National_improvement_target",
    F.col("Trajectory") - F.col("Baseline_projected_ED")
).select(
    F.col("FY").alias("Financial_Year"),
    "Trajectory",
    "Relative to 2018/19",
    "Baseline_projected_ED",
    "National_improvement_target"
).orderBy("Financial_Year")

display(ED_target_imps)

# COMMAND ----------

# DBTITLE 1,Add National improvement target (all cancer) and policy uplift (site specific) to results table
from pyspark.sql.functions import when, coalesce

# Join on the two target inputs we need for the final ED build.
# First bring in the national improvement target by FY,
# then add the site-level policy uplift by cancer type / FY.
# Also make sure null or negative target inputs are just listed as zero.
# At the end we just want one row per Cancer_Type / Financial_Year,
# with the added target fields ready for the target ED calc.

# Join National_improvement_target by Financial_Year (not renaming cols)
result_with_nat_imp = result.join(
    ED_target_imps.select("Financial_Year", "National_improvement_target"),
    on="Financial_Year",
    how="left"
).withColumn(
    "National_improvement_target",
    when(
        (F.col("National_improvement_target").isNull()) | (F.col("National_improvement_target") < 0),
        F.lit(0)
    ).otherwise(F.col("National_improvement_target"))
)

# Join Policy by Cancer_Type/Financial_Year and remove repeated columns, set Policy=0 if null, order output
final_result = result_with_nat_imp.join(
    Policy_imp.select(
        F.col("Cancer type"),
        F.col("Financial_Year"),
        F.col("Policy")
    ),
    (result_with_nat_imp.Cancer_Type == Policy_imp["Cancer type"]) &
    (result_with_nat_imp.Financial_Year == Policy_imp["Financial_Year"]),
    how="left"
).drop(Policy_imp["Cancer type"]).drop(Policy_imp["Financial_Year"]) \
 .withColumn("Policy", coalesce(F.col("Policy"), F.lit(0))) \
 .orderBy("Cancer_Type", "Financial_Year")

display(final_result)

# COMMAND ----------

# DBTITLE 1,Create target ED
# Build the final target ED for each cancer type / FY.
# This takes the current ED position and adds both the national improvement target
# and any site-specific policy uplift sitting on top.

# We then cap that result so target ED cannot go above 92% plus any policy uplift,
# and also cannot exceed 100% under any circumstance.


final_result_with_targets = final_result.withColumn(
    "CurrentED_plus_nat_imp_plus_policy",
    F.col("Current ED") + F.col("National_improvement_target") + F.col("Policy")
).withColumn(
    "Cap92_plus_policy",
    F.lit(0.92) + F.col("Policy")
).withColumn(
    "Target_ED",
    F.least(
        F.col("CurrentED_plus_nat_imp_plus_policy"),
        F.col("Cap92_plus_policy"),
        F.lit(1.0)
    )
)

display(final_result_with_targets)

# COMMAND ----------

# MAGIC %md
# MAGIC # Diagnoses by stage projections

# COMMAND ----------

# DBTITLE 1,Add early and late target volumes
# Pull together the final staged case totals
# Work out the early vs late split from the staged total
# THIS GIVES TARGET EARLY/LATE VOLUMES FOR NEXT CELL
# Keep it all in one place before display
# Drop the helper column once the target columns are built

final_result_with_targets = final_result_with_targets.withColumn(
    "Total_cases_staged",
    F.col("Stage 1") + F.col("Stage 2") + F.col("Stage 3") + F.col("Stage 4")
).withColumn(
    "Target_early",
    F.col("Total_cases_staged") * F.col("Target_ED")
).withColumn(
    "Target_late",
    F.col("Total_cases_staged") * (1 - F.col("Target_ED"))
).drop("Total_cases_staged")

display(final_result_with_targets)

# COMMAND ----------

# DBTITLE 1,Calculate projected diagnoses by stage
# So far we have projected volumes by stage based on: current stage split, current ED, and projected inc.
# We now apportion out stage volumes based on the new ED, and the newly calc'd Target Early/Late vols
# However, instead of simply preserving the 1/2 and 3/4 ratios observed in baseline year, we apply new logic
# The purpose of the logic is to reflect that stage 2's and 3's proportions should increase relative to stage 1's and 4's, respectively.
# This change in ratio's should be relative to the ED uplift itself.
# A makeshift, yet reasonable rule -> for every 1ppt ED uplift, we shift the 1/2 ratio 0.5ppt in stage 2s favour, and shift the 3/4 ratio 2ppt in stage 3's favour.
# COMPARED TO OLD METHOD (i.e. NOT COMPARED TO BASELINE DISTBN.) This delivers: fewer 1s, more 2s, more 3s, much fewer 4s. 

final_result_with_targets = final_result_with_targets.withColumn(
    "Target_stage_1",
    F.col("Target_early") * F.greatest(
        F.lit(0.0),
        F.least(
            F.lit(1.0),
            (F.col("Stage 1") / (F.col("Stage 1") + F.col("Stage 2")))
            - (0.5 * (F.col("Target_ED") - F.col("Current ED")))
        )
    )
).withColumn(
    "Target_stage_2",
    F.col("Target_early") * (
        1 - F.greatest(
            F.lit(0.0),
            F.least(
                F.lit(1.0),
                (F.col("Stage 1") / (F.col("Stage 1") + F.col("Stage 2")))
                - (0.5 * (F.col("Target_ED") - F.col("Current ED")))
            )
        )
    )
).withColumn(
    "Target_stage_3",
    F.col("Target_late") * F.greatest(
        F.lit(0.0),
        F.least(
            F.lit(1.0),
            (F.col("Stage 3") / (F.col("Stage 3") + F.col("Stage 4")))
            + (1.5 * (F.col("Target_ED") - F.col("Current ED")))
        )
    )
).withColumn(
    "Target_stage_4",
    F.col("Target_late") * (
        1 - F.greatest(
            F.lit(0.0),
            F.least(
                F.lit(1.0),
                (F.col("Stage 3") / (F.col("Stage 3") + F.col("Stage 4")))
                + (1.5 * (F.col("Target_ED") - F.col("Current ED")))
            )
        )
    )
).withColumn(
    "Target_unstaged",
    (
        F.col("Stage 1")
        + F.col("Stage 2")
        + F.col("Stage 3")
        + F.col("Stage 4")
        + F.col("Unknown")
    )
    - F.col("Target_early")
    - F.col("Target_late")
)


display(final_result_with_targets)

# COMMAND ----------

# DBTITLE 1,Clean table (drop columns and round numbers)
# Tidy this up for the final output
# Round the stage targets so the numbers are easier to read
# Then add the total projected incidence across all stages

cleaned_result = final_result_with_targets.select(
    F.col("Financial_Year").alias("FY"),
    F.col("Cancer_Type"),
    F.col("Target_ED"),
    F.round(F.col("Target_stage_1")).alias("Target_stage_1"),
    F.round(F.col("Target_stage_2")).alias("Target_stage_2"),
    F.round(F.col("Target_stage_3")).alias("Target_stage_3"),
    F.round(F.col("Target_stage_4")).alias("Target_stage_4"),
    F.round(F.col("Target_unstaged")).alias("Target_unstaged")
).withColumn(
    "Total_proj_inc",
    F.col("Target_stage_1") +
    F.col("Target_stage_2") +
    F.col("Target_stage_3") +
    F.col("Target_stage_4") +
    F.col("Target_unstaged")
)

display(cleaned_result)

# COMMAND ----------

# MAGIC %md
# MAGIC # Output

# COMMAND ----------

# DBTITLE 1,Output
# export referral rates to lake
output_path = (
    "abfss://analytics-projects@udalstdataanalysisprod.dfs.core.windows.net/CAIT/CAIT/CALM//BCM98 - Staging Projections/Staging_projections_csv"
)

(
    cleaned_result
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(output_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC # QA checks

# COMMAND ----------

# DBTITLE 1,QA checks
# Quick QA checks
from pyspark.sql import functions as F

# 1) Check target ED is bounded correctly
qa_target_ed_bounds = final_result_with_targets.filter(
    (F.col("Target_ED") < 0) | (F.col("Target_ED") > 1)
)
print(f"Target_ED out-of-bounds rows: {qa_target_ed_bounds.count()}")
display(qa_target_ed_bounds)

# 2) Check projected stage totals equal total projected incidence
qa_total_mismatch = cleaned_result.withColumn(
    "recalc_total",
    F.col("Target_stage_1") +
    F.col("Target_stage_2") +
    F.col("Target_stage_3") +
    F.col("Target_stage_4") +
    F.col("Target_unstaged")
).filter(F.col("Total_proj_inc") != F.col("recalc_total"))
print(f"Rows where Total_proj_inc does not match summed stages: {qa_total_mismatch.count()}")
display(qa_total_mismatch)

# 3) Check one row per FY / Cancer_Type in final output
qa_duplicate_keys = cleaned_result.groupBy("FY", "Cancer_Type").count().filter(F.col("count") > 1)
print(f"Duplicate FY/Cancer_Type rows: {qa_duplicate_keys.count()}")
display(qa_duplicate_keys)

# 4) Check for nulls in key output columns
qa_nulls = cleaned_result.filter(
    F.col("FY").isNull() |
    F.col("Cancer_Type").isNull() |
    F.col("Target_ED").isNull() |
    F.col("Total_proj_inc").isNull()
)
print(f"Rows with nulls in key output columns: {qa_nulls.count()}")
display(qa_nulls)

# 5) Check rounded stage totals are close to unrounded totals
qa_rounding_diff = final_result_with_targets.select(
    F.col("Financial_Year").alias("FY"),
    "Cancer_Type",
    (F.col("Stage 1") + F.col("Stage 2") + F.col("Stage 3") + F.col("Stage 4") + F.col("Unknown")).alias("input_total"),
    (F.round(F.col("Target_stage_1")) +
     F.round(F.col("Target_stage_2")) +
     F.round(F.col("Target_stage_3")) +
     F.round(F.col("Target_stage_4")) +
     F.round(F.col("Target_unstaged"))).alias("rounded_output_total")
).withColumn(
    "difference",
    F.col("rounded_output_total") - F.col("input_total")
).filter(F.abs(F.col("difference")) > 1)
print(f"Rows with rounding difference greater than 1: {qa_rounding_diff.count()}")
display(qa_rounding_diff)


# 6) Check rounded stage totals are close to unrounded totals (greater than 2 difference)
qa_rounding_diff = final_result_with_targets.select(
    F.col("Financial_Year").alias("FY"),
    "Cancer_Type",
    (F.col("Stage 1") + F.col("Stage 2") + F.col("Stage 3") + F.col("Stage 4") + F.col("Unknown")).alias("input_total"),
    (F.round(F.col("Target_stage_1")) +
     F.round(F.col("Target_stage_2")) +
     F.round(F.col("Target_stage_3")) +
     F.round(F.col("Target_stage_4")) +
     F.round(F.col("Target_unstaged"))).alias("rounded_output_total")
).withColumn(
    "difference",
    F.col("rounded_output_total") - F.col("input_total")
).filter(F.abs(F.col("difference")) > 2)
print(f"Rows with rounding difference greater than 2: {qa_rounding_diff.count()}")
display(qa_rounding_diff)


# COMMAND ----------

# DBTITLE 1,QA 2
# QA part 2: trace where duplicate FY / Cancer_Type rows are being introduced.
# The duplicate-key check in cell 28 tells us whether duplicates exist in the final output.
# This follow-up QA block is designed to show where they originate from in the pipeline:
#   1) whether they already exist in the base projected stage table (`result`)
#   2) whether they are introduced by the FY-level national target join
#   3) whether they are introduced by the site/FY policy join
# In practice, the most likely source is the policy table if it has more than one row
# for the same Cancer type / Financial_Year combination, because that join is many-to-one only if the key is unique.
# We keep the outputs separate so it is easy to see the first step at which row multiplication appears.

from pyspark.sql import functions as F

# Start with the base projected stage table.
# There should normally be one row per Cancer_Type / Financial_Year at this stage.
qa_dupes_in_result = result.groupBy("Cancer_Type", "Financial_Year") \
    .count() \
    .filter(F.col("count") > 1) \
    .orderBy("Cancer_Type", "Financial_Year")

print(f"Duplicate Cancer_Type/Financial_Year rows already present in result: {qa_dupes_in_result.count()}")
display(qa_dupes_in_result)

# Check the national-improvement input table by FY.
# This should normally be unique by Financial_Year.
# If not, the join from `result` to `ED_target_imps` can duplicate all rows for the affected FY.
qa_dupes_in_ed_target_imps = ED_target_imps.groupBy("Financial_Year") \
    .count() \
    .filter(F.col("count") > 1) \
    .orderBy("Financial_Year")

print(f"Duplicate Financial_Year rows in ED_target_imps: {qa_dupes_in_ed_target_imps.count()}")
display(qa_dupes_in_ed_target_imps)

# Check the policy input table at the join key actually used in cell 19.
# This is the highest-risk join because it is by Cancer type + Financial_Year.
# If the policy table contains duplicate key rows here, then final_result will duplicate.
qa_dupes_in_policy_imp = Policy_imp.groupBy("Cancer type", "Financial_Year") \
    .count() \
    .filter(F.col("count") > 1) \
    .orderBy("Cancer type", "Financial_Year")

print(f"Duplicate Cancer type/Financial_Year rows in Policy_imp: {qa_dupes_in_policy_imp.count()}")
display(qa_dupes_in_policy_imp)

# Recreate the row-count impact step by step.
# This helps identify the first process step where the row count expands unexpectedly.
result_row_count = result.count()
result_distinct_keys = result.select("Cancer_Type", "Financial_Year").distinct().count()

result_with_nat_imp_row_count = result_with_nat_imp.count()
result_with_nat_imp_distinct_keys = result_with_nat_imp.select("Cancer_Type", "Financial_Year").distinct().count()

final_result_row_count = final_result.count()
final_result_distinct_keys = final_result.select("Cancer_Type", "Financial_Year").distinct().count()

qa_row_count_trace = spark.createDataFrame(
    [
        ("Base projected stage table", "result", result_row_count, result_distinct_keys, result_row_count - result_distinct_keys),
        ("After national improvement join", "result_with_nat_imp", result_with_nat_imp_row_count, result_with_nat_imp_distinct_keys, result_with_nat_imp_row_count - result_with_nat_imp_distinct_keys),
        ("After policy join", "final_result", final_result_row_count, final_result_distinct_keys, final_result_row_count - final_result_distinct_keys),
    ],
    ["Process_step", "Table_name", "Row_count", "Distinct_FY_CancerType_keys", "Excess_rows_from_duplicates"]
)

print("Row-count trace through duplicate-risk steps:")
display(qa_row_count_trace)

# If duplicates exist in the final table, pull the duplicated keys and join them back to each upstream table.
# This gives a direct view of the source rows that are causing multiplication.
qa_final_duplicate_keys = final_result.groupBy("Cancer_Type", "Financial_Year") \
    .count() \
    .filter(F.col("count") > 1) \
    .select("Cancer_Type", "Financial_Year")

# Matching rows from the base projected table.
# If rows appear here, duplicates already existed before either target join.
qa_duplicate_origin_result = qa_final_duplicate_keys.join(
    result,
    on=["Cancer_Type", "Financial_Year"],
    how="left"
).orderBy("Cancer_Type", "Financial_Year")

print("Source rows from result for duplicated final keys:")
display(qa_duplicate_origin_result)

# Matching FY rows from the national target table.
# If an FY appears multiple times here, the national target join is contributing to duplication.
qa_duplicate_origin_ed_target_imps = qa_final_duplicate_keys.select("Financial_Year").distinct().join(
    ED_target_imps,
    on="Financial_Year",
    how="left"
).orderBy("Financial_Year")

print("Source rows from ED_target_imps for duplicated final FYs:")
display(qa_duplicate_origin_ed_target_imps)

# Matching rows from the policy table.
# If multiple policy rows appear for the same Cancer type / Financial_Year,
# this is the most direct explanation for duplicates created in cell 19.
qa_duplicate_origin_policy_imp = qa_final_duplicate_keys.join(
    Policy_imp,
    (qa_final_duplicate_keys.Cancer_Type == Policy_imp["Cancer type"]) &
    (qa_final_duplicate_keys.Financial_Year == Policy_imp["Financial_Year"]),
    how="left"
).drop(Policy_imp["Financial_Year"]).orderBy("Cancer_Type", "Financial_Year")

print("Source rows from Policy_imp for duplicated final keys:")
display(qa_duplicate_origin_policy_imp)

# Recommended interpretation / actions.
# Use the outputs above in this order:
#   - If qa_dupes_in_result is non-zero, the issue starts before cell 19 and needs tracing further upstream.
#   - If qa_dupes_in_result is zero but qa_dupes_in_ed_target_imps is non-zero, the issue is the all-cancer target table by FY.
#   - If both of the above are zero but qa_dupes_in_policy_imp is non-zero, the issue is the policy input table key uniqueness.
#   - If only the row count jumps between result_with_nat_imp and final_result, that strongly points to the policy join.
#
# Advice for dealing with duplicates:
#   1) Best fix: correct the source lookup so join keys are unique before joining.
#   2) If duplicate rows are genuinely repeated versions of the same record, deduplicate before the join
#      using dropDuplicates(["Cancer type", "Financial_Year"]) or an agreed aggregation rule.
#   3) If multiple policy rows per key are intentional, aggregate them first (e.g. sum Policy)
#      so the join is one row per Cancer type / Financial_Year.
#   4) Do not just drop duplicates in the final output unless you are sure which upstream row should survive,
#      because that can hide a modelling/input data issue rather than fixing it.
#   5) After any fix, rerun cell 19 onwards and then rerun both QA cell 28 part 3 and this QA part 2 block.


# COMMAND ----------

# MAGIC %md
# MAGIC # END
# MAGIC