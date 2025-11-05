# Databricks notebook source
!pip install datacompy==0.12.1

# COMMAND ----------

# %pip install datacompy==0.11.3

# COMMAND ----------

try:
    import datacompy.legacy.LegacySparkCompare
except ModuleNotFoundError:
    print("ModuleNotFoundError, proceed")

# COMMAND ----------

spark.conf.set("spark.sql.readSideCharPadding", "true")

# COMMAND ----------

#TODO: check with EHI if the key and scope values are same

dbutils.widgets.text("scope", "")
dbutils.widgets.text("key", "")
dbutils.widgets.text("tdPassword", "")
dbutils.widgets.text("tdUsername", "")
dbutils.widgets.text("url", "")
dbutils.widgets.text("driver", "")
dbutils.widgets.text("table_or_query", "")
dbutils.widgets.text("tdTable_or_query", "")
dbutils.widgets.text("dbTable_or_query", "")
dbutils.widgets.text("primary_keys", "")
dbutils.widgets.text("report_schema", "")
dbutils.widgets.text("report_name", "")
dbutils.widgets.text("known_differences", "")

# COMMAND ----------

pw_scope = dbutils.widgets.get("scope")
pw_key = dbutils.widgets.get("key")
tdPassword = dbutils.secrets.get(scope = pw_scope, key = pw_key)
tdUsername = dbutils.widgets.get("tdUsername")
url = dbutils.widgets.get("url")
driver = dbutils.widgets.get("driver")
table_or_query = dbutils.widgets.get("table_or_query")
tdTable_or_query = dbutils.widgets.get("tdTable_or_query")
dbTable_or_query = dbutils.widgets.get("dbTable_or_query")
primary_keys = dbutils.widgets.get("primary_keys").split(", ")
report_schema = dbutils.widgets.get("report_schema")
report_name = dbutils.widgets.get("report_name")
known_differences = dbutils.widgets.get("known_differences").split(", ")

print(primary_keys)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from acrl_l2_tb.appl_cntrl_log_l2 
# MAGIC -- update 
# MAGIC -- Update  acrl_l2_tb.appl_cntrl_log_l2  set status_cde = "COMPLETE" 
# MAGIC -- where appl_cntrl_id= 52

# COMMAND ----------

from datetime import datetime
from io import StringIO
import datacompy
from pyspark.sql import Row


def spark_validation(session,base,compare,primary_keys,name):   
    try:
        comparison = datacompy.legacy.LegacySparkCompare(
            cache_intermediates=True,
            spark_session=session,
            base_df=base,
            compare_df=compare,
            join_columns=primary_keys,
            show_all_columns=False,
            match_rates=True
        )

        summary: str = f"summary for {name}:\n"
        summary += (
            "********************************************************************\n\n"
        )

        report_table_name = f"{report_schema}.{name}_validation_report_on_{datetime.now().strftime('%Y_%m_%d_%H_%M')}" 
        comparison_result = StringIO()
        comparison.report()
        compare_only = f"{report_table_name}_compare_only"
        base_only = f"{report_table_name}_base_only"
        missmatch_only = f"{report_table_name}_mismatch_only"
        all = f"{report_table_name}_all"
        comparison.rows_only_compare.write.option("delta.feature.allowColumnDefaults","supported").saveAsTable(compare_only)
        comparison.rows_only_base.write.option("delta.feature.allowColumnDefaults","supported").saveAsTable(base_only)
        comparison.rows_both_mismatch.write.option("delta.feature.allowColumnDefaults","supported").saveAsTable(missmatch_only)
        # comparison.rows_both_all.write.option("delta.feature.allowColumnDefaults","supported").saveAsTable(all)

        summary += f"compare only: {compare_only}\n"
        summary += f"base only: {base_only}\n"
        summary += f"mismatch only: {missmatch_only}\n"
        # summary += f"all: {all}\n"
        summary += comparison_result.getvalue() + "\n\n"
        summary += f"end summary: {name}\n"
        summary += (
            "********************************************************************\n"
        )
        print(summary)
        return(compare_only,base_only,missmatch_only,all)
    except TypeError as e:
        if "unsupported operand type(s) for +: 'int' and 'NoneType'" in str(e):
            print(f"Error: There are no common records for joining. Please verify the primary keys.")
        else:
            print(f"Caught a TypeError: {e}")
    except Exception as e:
        print(f"{e}")

# COMMAND ----------

teradata_df = (spark.read
.format("jdbc")
.option("url",url) 
.option("driver",driver)
.option(table_or_query, tdTable_or_query) #the possible values for table_or_query are "dbtable" or "query"
# .option("sessions", "4")
.option("charset", "UTF16")
.option("user", tdUsername)
.option("password", tdPassword)
.load())

# COMMAND ----------

delta_df = spark.sql(f""" select * from ({dbTable_or_query})""")

# COMMAND ----------

td_table_name = f"{report_schema}.{report_name}_basetable_{datetime.now().strftime('%Y_%m_%d_%H_%M')}" 

# COMMAND ----------

teradata_df.write.saveAsTable(td_table_name)

# COMMAND ----------

print("Base table at ", td_table_name)
# teradata_df = spark.sql(rf"""select * from {td_table_name}""")

# COMMAND ----------

teradata_df = teradata_df.drop(*known_differences)
delta_df = delta_df.drop(*known_differences)

# COMMAND ----------

if teradata_df.count() == 0:
    raise ValueError("Error: 0 rows in teradata_df.")

if delta_df.count() == 0:
    raise ValueError("Error: 0 rows in delta_df.")

# COMMAND ----------

data= spark_validation(spark,teradata_df,delta_df,primary_keys,report_name)

# COMMAND ----------

if data is not None:
    # Unpack the values from the iterable (assuming data is iterable)
    compare_only,base_only,missmatch_only,all  = data
    print(f"compare_only : {compare_only}")
    print(f"base_only : {base_only}")
    print(f"missmatch_only : {missmatch_only}")
    # print(f"all : {all}")
  

# COMMAND ----------

# if data is not None:
#     display(spark.sql(f"""select * from {all}"""))

# COMMAND ----------

if data is not None:
    display(spark.sql(f"""select * from {missmatch_only}"""))

# COMMAND ----------

if data is not None:
    display(spark.sql(f"""select * from {compare_only}"""))

# COMMAND ----------

if data is not None:
    display(spark.sql(f"""select * from {base_only}"""))
