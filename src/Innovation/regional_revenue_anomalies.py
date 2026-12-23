# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Maven Market | Regional revenue alerts
# MAGIC Which days deserve investigation? Compare each region with its own preceding 30 calendar days. Only complete windows qualify. A missing day is unknown, never assumed to be zero. Run on Maven Cluster as an authorized engineer. All results stay in this session.

# COMMAND ----------

# One row per region and observed day. Respect the viewer's Unity Catalog permissions.
daily = spark.sql("""
SELECT sales_region, CAST(transaction_date AS DATE) AS day,
       ROUND(SUM(net_sales), 2) AS revenue
FROM maven_dev.gold.fact_sales
WHERE transaction_date IS NOT NULL AND transaction_date < current_date()
  AND sales_region IS NOT NULL AND sales_region <> 'UNKNOWN'
GROUP BY sales_region, CAST(transaction_date AS DATE)
HAVING COUNT(net_sales) = COUNT(*)
""")

# COMMAND ----------

display(daily.orderBy("sales_region", "day").limit(20))

# COMMAND ----------

# A score of +3 means three standard deviations above the prior 30-day mean.
def score(frame):
    frame.createOrReplaceTempView("mm_innovation_daily")
    return spark.sql("""
    WITH baseline AS (
      SELECT *, COUNT(*) OVER w AS history_days,
             AVG(revenue) OVER w AS typical, STDDEV_SAMP(revenue) OVER w AS spread
      FROM mm_innovation_daily
      WINDOW w AS (PARTITION BY sales_region ORDER BY datediff(day, DATE '1970-01-01')
                   RANGE BETWEEN 30 PRECEDING AND 1 PRECEDING)
    ), scores AS (
      SELECT *, try_divide(revenue - typical, spread) AS z
      FROM baseline
    )
    SELECT sales_region, day, revenue, ROUND(typical, 2) AS expected,
           ROUND(revenue - typical, 2) AS difference, ROUND(z, 3) AS z_score,
           CASE WHEN history_days < 30 THEN 'Incomplete'
                WHEN spread = 0 THEN 'Flat baseline'
                WHEN z <= -3 THEN 'Drop'
                WHEN z >= 3 THEN 'Spike'
                ELSE 'Normal' END AS signal
    FROM scores
    """)

results = score(daily).orderBy("sales_region", "day").toPandas()
flags = results[results.signal.isin(["Spike", "Drop"])]
print(results.signal.value_counts().to_string())
print("Review these dates first. A flag is a lead, not proof of a business incident.")
display(flags.sort_values("difference", key=abs, ascending=False).head(15))

# COMMAND ----------

# Show the region with the largest flagged dollar deviation.
import matplotlib.pyplot as plt
eligible = results[results.signal.isin(["Normal", "Spike", "Drop"])]
if eligible.empty:
    print("No eligible history. Check data coverage and permissions.")
else:
    focus = flags if not flags.empty else eligible
    region = focus.loc[focus.difference.abs().idxmax(), "sales_region"]
    chart = eligible[eligible.sales_region == region]
    fig, ax = plt.subplots(figsize=(12, 4))
    ax.plot(chart.day, chart.revenue, color="#528AC4", linewidth=1, label="Daily revenue")
    ax.plot(chart.day, chart.expected, color="#12345B", linewidth=2, label="Prior 30-day mean")
    for signal, color in [("Spike", "#008575"), ("Drop", "#CC403C")]:
        marks = chart[chart.signal == signal]
        ax.scatter(marks.day, marks.revenue, color=color, s=48, label=signal, zorder=4)
    ax.set_title(f"{region}  |  Daily net revenue ($)  •  Eligible days only", loc="left")
    ax.grid(axis="y", alpha=0.2)
    ax.legend(ncol=4, frameon=False)
    fig.autofmt_xdate()
    plt.tight_layout()
    plt.show()

# COMMAND ----------

# Controlled proof. Three synthetic series share the same history and differ only on day 31.
sample = spark.sql("""
SELECT label AS sales_region, date_add(DATE '2025-01-01', id) AS day,
       CASE WHEN id = 30 THEN amount ELSE 990 + 20 * (id % 2) END AS revenue
FROM (SELECT explode(sequence(0,30)) AS id)
CROSS JOIN VALUES ('Test A', 1000), ('Test B', 600), ('Test C', 1400) AS t(label, amount)
""")
proof = score(sample).where("day = DATE '2025-01-31'").orderBy("sales_region").collect()
assert [r.signal for r in proof] == ["Normal", "Drop", "Spike"]
assert all(r.expected == 1000 for r in proof)
for r in proof:
    print(f"{r.sales_region} | expected ${r.expected} | actual ${r.revenue} | {r.signal}")
print("3/3 checks passed. No synthetic rows were written to Gold.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Innovation note | Finding unusual regional revenue
# MAGIC **Business question** — Which days should a regional manager investigate first?
# MAGIC
# MAGIC **What this adds** — The standard regional dashboard reports revenue and profit. This experiment ranks unusual daily changes by dollar impact using a separate moving benchmark for each region. The independent learning topic is statistical monitoring with time-based Spark SQL windows. Confirm curriculum and team overlap with the evaluator.
# MAGIC
# MAGIC **Method** — Sum daily net sales from governed Gold data. Subtract the mean of the preceding 30 calendar days and divide by their sample standard deviation. Flag scores at or beyond ±3. Excluding the day under review prevents it from changing its own benchmark. This is a statistical rule, not a trained model.
# MAGIC
# MAGIC **Validation snapshot • 22 Dec 2026** — Of 7,104 observed region-days, 3,278 lacked a complete history. Of 3,826 scored days, 3,792 were normal, 33 spiked and one dropped. The shortlist covers 0.89% of scored days. This measures review volume, not prediction accuracy or savings. Three controlled checks passed with a $1,000 baseline and final values of $1,000, $600 and $1,400.
# MAGIC
# MAGIC **Demo** — Point to NORTH WEST on 11 June 2025. Revenue was $31.84 against a $103.10 baseline, a $71.26 shortfall. Check data completeness, closures and promotions before drawing conclusions. The rule does not adjust for weekday patterns or holidays. Missing days need a separate freshness check. No automatic notifications are configured.
# MAGIC
# MAGIC **References** — [Spark SQL window functions](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-window.html) · [NIST control charts and three-sigma limits](https://www.itl.nist.gov/div898/handbook/pmc/section3/pmc31.htm)
