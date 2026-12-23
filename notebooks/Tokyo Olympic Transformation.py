# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BASE = "abfss://tokyo-olympic@divvydata262.dfs.core.windows.net"
RAW = f"{BASE}/raw-data"
OUT = f"{BASE}/transformed-data"


# COMMAND ----------

def has_text(df, pattern):
    return any(df.filter(F.col(c).contains(pattern)).limit(1).count()
               for c, t in df.dtypes if t == "string")

def read_csv(file, schema):
    reader = spark.read.option("header", True).schema(schema)
    df = reader.option("encoding", "UTF-8").csv(f"{RAW}/{file}")
    if has_text(df, "\ufffd"):
        df = reader.option("encoding", "ISO-8859-1").csv(f"{RAW}/{file}")
        assert not has_text(df, "\u00ef\u00bf\u00bd"), f"{file} is damaged, upload it again"
    return df

athletes = read_csv("Athletes.csv", "PersonName STRING, Country STRING, Discipline STRING")
coaches = read_csv("Coaches.csv", "Name STRING, Country STRING, Discipline STRING, Event STRING")
teams = read_csv("teams.csv", "TeamName STRING, Discipline STRING, Country STRING, Event STRING")
entriesgender = read_csv("EntriesGender.csv", "Discipline STRING, Female INT, Male INT, Total INT")
medals = read_csv("Medals.csv", "Rank INT, Team_Country STRING, Gold INT, Silver INT, Bronze INT, Total INT, Rank_by_Total INT")

# COMMAND ----------

def clean(df):
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.regexp_replace(F.col(name), "\u0092", "\u2019")))
    return df.dropDuplicates()

raw_tables = {"athletes": athletes, "coaches": coaches, "teams": teams,
              "entriesgender": entriesgender, "medals": medals}
tables = {name: clean(df) for name, df in raw_tables.items()}
tables["coaches"] = tables["coaches"].fillna({"Event": "Not specified"})

# COMMAND ----------

for name, df in tables.items():
    before, after = raw_tables[name].count(), df.count()
    print(f"{name}: {before} rows, {before - after} duplicates removed")
    assert after > 0, f"{name} is empty"
    for c, dtype in df.dtypes:
        if dtype == "string":
            assert df.filter(F.col(c).contains("\ufffd")).count() == 0, f"Encoding problem in {name}.{c}"

assert tables["entriesgender"].filter(F.col("Female") + F.col("Male") != F.col("Total")).count() == 0
assert tables["medals"].filter(F.col("Gold") + F.col("Silver") + F.col("Bronze") != F.col("Total")).count() == 0


# COMMAND ----------

display(tables["medals"].filter(F.col("Team_Country").contains("Ivoire")))

# COMMAND ----------

gender_ratio = (tables["entriesgender"]
    .withColumn("Female_Pct", F.round(F.col("Female") / F.col("Total") * 100, 1))
    .withColumn("Male_Pct", F.round(F.col("Male") / F.col("Total") * 100, 1))
    .orderBy(F.desc("Female_Pct")))

medal_ranking = (tables["medals"]
    .withColumn("Gold_Pct", F.round(F.col("Gold") / F.col("Total") * 100, 1))
    .withColumn("Gold_Rank", F.dense_rank().over(Window.orderBy(F.desc("Gold"))))
    .orderBy("Gold_Rank"))

athletes_per_country = (tables["athletes"]
    .groupBy("Country")
    .agg(F.count("*").alias("Athletes"), F.countDistinct("Discipline").alias("Disciplines")))

medal_efficiency = (tables["medals"]
    .join(athletes_per_country, tables["medals"]["Team_Country"] == athletes_per_country["Country"], "left")
    .select("Team_Country", "Athletes", "Disciplines", "Total",
            F.round(F.col("Total") / F.col("Athletes") * 100, 1).alias("Medals_per_100_Athletes"))
    .orderBy(F.desc("Medals_per_100_Athletes")))

for df in (gender_ratio, medal_ranking, medal_efficiency):
    display(df)

# COMMAND ----------

outputs = {**tables,
           "gender_ratio": gender_ratio,
           "medal_ranking": medal_ranking,
           "medal_efficiency": medal_efficiency}

for name, df in outputs.items():
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}")
    print(f"Saved {name}")