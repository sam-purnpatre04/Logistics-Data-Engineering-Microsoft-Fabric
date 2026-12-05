# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "64011ae5-ab7e-4016-8d00-4f02767981b2",
# META       "default_lakehouse_name": "Bronze",
# META       "default_lakehouse_workspace_id": "2bb54068-9938-44aa-8b02-8086a722933a",
# META       "known_lakehouses": [
# META         {
# META           "id": "64011ae5-ab7e-4016-8d00-4f02767981b2"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
import com.microsoft.spark.fabric

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

masterPipelineRunID = "12345"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

configDF = spark.read.synapsesql('DW.CONFIGURATION.OBJECTS_CONFIGURATION_TABLE').filter(col("IS_RUN")==1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/Raw/in/Account/Account.csv")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def load_data_into_delta(ObjectName, filePath):
    df = spark.read.format("csv").option("header", "true").load(filePath)
    df = df.withColumn("Added_By", lit(masterPipelineRunID))\
           .withColumn("Added_On", current_timestamp())\
           .withColumn("Modified_By", lit(masterPipelineRunID))\
           .withColumn("Modified_On", current_timestamp())
    targetSchema = spark.table(f"dbo.{ObjectName}").schema
    columns = []
    for field in targetSchema.fields:
       columns.append(col(field.name))
    df = df.select(*columns)
    df.write.mode("overwrite").insertInto(f"dbo.{ObjectName}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/Raw/in/Account/Account.csv")
# df now is a Spark DataFrame containing CSV data from "Files/Raw/in/Account/Account.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

try:
    for row in configDF.collect():
        ObjectName = row['OBJECT_NAME']
        folderPath = row['FOLDER_PATH']
        load_data_into_delta(ObjectName,folderPath+'/*.csv')
except Exception as e:
    print(f"Error occurred: {e}")
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Move File to archive folder
try:
    for row in configDF.collect():
            ObjectName = row['OBJECT_NAME']
            folderPath = row['FOLDER_PATH']
            sourcePath = folderPath+'/'
            archivePath = f"Files/Processed/{ObjectName}/"
            mssparkutils.fs.mkdirs(archivePath)
            for f in mssparkutils.fs.ls(sourcePath):
                if f.name.endswith(".csv"):
                    destinationPath = archivePath + f.name
                    if mssparkutils.fs.exists(destinationPath):
                        mssparkutils.fs.rm(destinationPath)
                    # Move new file to archive
                    mssparkutils.fs.mv(f.path, archivePath)
except Exception as e:
    print(f"Error occurred: {e}")
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
