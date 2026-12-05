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
# META         },
# META         {
# META           "id": "26a55a53-0721-4017-85c2-b5a247a86e0d"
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

masterPipelineRunID = "1234"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

configSilverDF = spark.read.synapsesql("DW.CONFIGURATION.SILVER_CONFIGURATION_TABLE").filter(col("IS_RUN")==1)
display(configSilverDF)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

columnMappingDF = spark.read.synapsesql("DW.CONFIGURATION.Column_Mapping").filter(col("IS_RUN")==1)
columnMappingDF.createOrReplaceTempView("fieldMappingView")  #Creating the Temperory View for the session

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#creating Column Mapping Dictionary
def create_column_mapping_dict(ObjectName,columnMappingDF):
    source_cols = columnMappingDF.filter(col("SOURCE_TABLE")==f'{ObjectName}').orderBy("ID").select("SOURCE_COLUMN").rdd.flatMap(lambda x: x).collect()
    target_cols =  columnMappingDF.filter(col("SOURCE_TABLE")==f'{ObjectName}').orderBy("ID").select("TARGET_COLUMN").rdd.flatMap(lambda x: x).collect()
    column_mapping_dict = dict(zip(source_cols, target_cols))
    return column_mapping_dict


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Handling Nulls
def handle_nulls(bronzeDF, columnMappingDF,ObjectName):
    nullColList = columnMappingDF.filter((col("VALUE").isNotNull()) & (col('SOURCE_TABLE')==f'{ObjectName}')).select("TARGET_COLUMN").rdd.flatMap(lambda x: x).collect()
    nullValueList = columnMappingDF.filter((col("VALUE").isNotNull()) & (col('SOURCE_TABLE')==f'{ObjectName}')).select("VALUE").rdd.flatMap(lambda x: x).collect()
    nullHandlingDict = dict(zip(nullColList, nullValueList))
    for column, value in nullHandlingDict.items():
        bronzeDF = bronzeDF.fillna({column:value})
    return bronzeDF

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def data_type_casting(bronzeDF, columnMappingDF,ObjectName):
    dataTypeColList = columnMappingDF.filter(col("SOURCE_TABLE")==f'{ObjectName}').orderBy("ID").select("TARGET_COLUMN").rdd.flatMap(lambda x: x).collect()
    dataTypeList = columnMappingDF.filter(col("SOURCE_TABLE")==f'{ObjectName}').orderBy("ID").select("TARGET_DATATYPE").rdd.flatMap(lambda x: x).collect()
    dataTypeDict = dict(zip(dataTypeColList, dataTypeList))
    for column, value in dataTypeDict.items():
        bronzeDF = bronzeDF.withColumn(column, bronzeDF[column].cast(value))
    return bronzeDF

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

def getColumnsForMerge(sourceName, targetTableName, sourceAlias="s", targetAlias="t", skipCols=None):
    if skipCols is None:
        skipCols = ["Added_On", "Added_By", "Modified_On", "Modified_By"]
    targetTableName = targetTableName.split('.')[-1]
    rows = spark.sql(f"""
                SELECT TARGET_COLUMN
                FROM fieldMappingView
                WHERE lower(SOURCE_SYSTEM) = lower('{sourceName}')
                AND lower(TARGET_TABLE) = lower('{targetTableName}')
                AND TARGET_COLUMN NOT IN (
                    'ADDED_BY',
                    'ADDED_ON',
                    'MODIFIED_BY',
                    'MODIFIED_ON')
                            ORDER BY ID, TARGET_COLUMN
                        """).collect()
    
    if not rows:
        raise ValueError(f"No mappings found for {sourceName} -> {targetTableName}")

    src_columns = []
    tgt_columns = []
    merge_pairs = []

    for r in rows:
        dest_col = r["TARGET_COLUMN"]
        src_col  = r["TARGET_COLUMN"]

        if dest_col in skipCols:
            continue

        src_columns.append(f"{sourceAlias}.{src_col}")
        tgt_columns.append(dest_col)
        merge_pairs.append(f"{targetAlias}.{dest_col} = {sourceAlias}.{src_col}")

    
    # audit_fields = ["Added_On", "Added_By", "Modified_On", "Modified_By"]
    target_columns_full = tgt_columns 

    merge_pairs.append(f"{targetAlias}.ADDED_ON = {sourceAlias}.ADDED_ON")
    merge_pairs.append(f"{targetAlias}.ADDED_BY = {sourceAlias}.ADDED_BY")

    sourceColumn = ", ".join(src_columns)
    targetColumn = ", ".join(target_columns_full)
    mergeColumnStatement = ", ".join(merge_pairs)
    targetColumn = targetColumn + ", ADDED_BY, ADDED_ON, MODIFIED_BY, MODIFIED_ON"
    insertSourceColumn = sourceColumn + ", s.ADDED_BY, s.ADDED_ON, s.MODIFIED_BY, s.MODIFIED_ON"

    return sourceColumn,insertSourceColumn, targetColumn, mergeColumnStatement

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def load_data_into_silver(sourceName,objectName ,targetTableName, bronzeDF, operationType, keyColumnName,isFullLoad,masterPipelineRunID):
    bronzeDF.createOrReplaceTempView("tempView")
    srcColumns,insertSourceColumn,targetColumns,mergeColumnStatement = getColumnsForMerge(sourceName, targetTableName, sourceAlias="s", targetAlias="t", skipCols=None)
    if operationType.lower() == "upsert":
            if isFullLoad == 1:
                print(f"FULL LOAD STARTED FOR {objectName}")
                targetSchema = spark.table(targetTableName).schema
                bronzeDF = bronzeDF.select(*[col(f.name).cast(f.dataType).alias(f.name) for f in targetSchema.fields])
                delete_query = f"TRUNCATE TABLE {targetTableName}"
                spark.sql(delete_query)
                insert_query = f"""INSERT INTO {targetTableName} ({targetColumns})
                                    SELECT {insertSourceColumn}
                                    FROM tempView s
                                    """
                spark.sql(insert_query)
                df_history = spark.sql(f"describe history {targetTableName} limit 1").first()
                rowsInserted = df_history["operationMetrics"]["numOutputRows"]
                print("Number of Rows Inserted :", rowsInserted)
            else:
                print(f"Merge Operation Started on {targetTableName}")
                mergeQuery = f"""
                MERGE INTO {targetTableName} t
                USING tempView s ON s.{keyColumnName}=t.{keyColumnName}
                WHEN MATCHED THEN UPDATE
                SET {mergeColumnStatement},Modified_On = CURRENT_TIMESTAMP, Modified_By = '{masterPipelineRunID}'
                WHEN NOT MATCHED THEN INSERT ({targetColumns}) VALUES ({srcColumns},CURRENT_TIMESTAMP,'{masterPipelineRunID}', CURRENT_TIMESTAMP, '{masterPipelineRunID}')
                """
                print("Executing merge query")
                spark.sql(mergeQuery)
    

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

try:
    for row in configSilverDF.collect():
            ObjectName = row['OBJECT_NAME']
            sourceName = 'FILE_SYSTEM'
            targetTableName = row['SILVER_TABLE_NAME']
            operationType = row['OPERATION_TYPE']
            keyColumnName = row['KEY_COLUMN_NAME']
            isFullLoad = row['IS_FULL_LOAD']
            sourceTableName = row['BRONZE_TABLE_NAME']
            bronzeDF = spark.table(f"{sourceTableName}")
            objectdict = create_column_mapping_dict(ObjectName,columnMappingDF)
            for old_col,new_col in objectdict.items():
                   bronzeDF = bronzeDF.withColumnRenamed(old_col, new_col)
            handle_nulls(bronzeDF, columnMappingDF,ObjectName)
            data_type_casting(bronzeDF, columnMappingDF,ObjectName)
            load_data_into_silver(sourceName,ObjectName ,targetTableName, bronzeDF, operationType, keyColumnName,isFullLoad,masterPipelineRunID)
except Exception as e:
    print(f"Error occurred: {e}")
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
