# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "26a55a53-0721-4017-85c2-b5a247a86e0d",
# META       "default_lakehouse_name": "Silver",
# META       "default_lakehouse_workspace_id": "2bb54068-9938-44aa-8b02-8086a722933a",
# META       "known_lakehouses": [
# META         {
# META           "id": "26a55a53-0721-4017-85c2-b5a247a86e0d"
# META         },
# META         {
# META           "id": "8cf34f13-071c-4bfa-8811-907b17e10e22"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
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

configGoldDF = spark.read.synapsesql("DW.CONFIGURATION.GOLD_OBJECTS_CONFIGURATION")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def getColumnsForMerge(ObjectName, sourceAlias="s", targetAlias="t", skipCols=None):
    if skipCols is None:
        skipCols = [ "MODIFIED_ON", "MODIFIED_BY"]

    row = (
        configGoldDF
        .filter(col("OBJECT_NAME") == ObjectName).orderBy("ID","GOLD_COLUMN_NAMES")
        .select("GOLD_COLUMN_NAMES")
        .first()
    )

    if not row:
        raise ValueError(f"No mappings found for {ObjectName}")

    cols = [c.strip() for c in row["GOLD_COLUMN_NAMES"].split(",")]
    
    src_columns = []
    tgt_columns = []
    merge_pairs = []

    for c in cols:
        src_columns.append(f"{sourceAlias}.{c}")
        tgt_columns.append(c)

        if c not in skipCols and c != "ACCOUNT_KEY":
            merge_pairs.append(f"{targetAlias}.{c} = {sourceAlias}.{c}")
    cols_to_remove = ["ADDED_BY","ADDED_ON","MODIFIED_BY", "MODIFIED_ON"]
    for col_name in cols_to_remove:
        aliased_col = f"{sourceAlias}.{col_name}"
        if aliased_col in src_columns:
            src_columns.remove(aliased_col)
    sourceColumn = ", ".join(src_columns)
    targetColumn = ", ".join(tgt_columns)
    mergeColumnStatement = ", ".join(merge_pairs)
    insertSourceColumn = sourceColumn + ", s.ADDED_BY, s.ADDED_ON, s.MODIFIED_BY, s.MODIFIED_ON"
    
    return sourceColumn, insertSourceColumn,targetColumn,mergeColumnStatement


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def load_data_into_gold(objectName ,targetTableName, finalDF, operationType, keyColumnName,isFullLoad,masterPipelineRunID):
    sourceName = 'FILE_SYSTEM'
    finalDF.createOrReplaceTempView("tempView")
    srcColumns,insertSourceColumn,targetColumns,mergeColumnStatement = getColumnsForMerge(ObjectName, sourceAlias="s", targetAlias="t", skipCols=None)
    if operationType.lower() == "upsert":
            if isFullLoad == 1:
                print(f"FULL LOAD STARTED FOR {objectName}")
                delete_query = spark.sql(f"DELETE FROM {targetTableName}")
                insert_query = spark.sql(f"""
                                    INSERT INTO {targetTableName} ({targetColumns})
                                    SELECT {insertSourceColumn}
                                    FROM tempView s
                                    """)
                df_history = spark.sql(f"describe history {targetTableName} limit 1").first()
                rowsInserted = df_history["operationMetrics"]["numOutputRows"]
                print("Number of Rows Inserted :", rowsInserted)
                print(f"Data Loading for {objectName} completed")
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
                print(f"Data Loading for {objectName} completed")
                
    

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def dim_account():
    accountDF = spark.read.table('silver.dbo.Account').filter(col("ISDELETED")==False)\
                .select(col('ID').alias('ACCOUNT_CODE')\
                ,col('NAME').alias('ACCOUNT_NAME')
                ,col('TYPE').alias('ACCOUNT_TYPE')
                ,col('OWNERID').alias('ACCOUNT_OWNER_CODE')
                ,col('CURRENCYISOCODE').alias('ACCOUNT_CURRENCY_CODE')
                ,col('BILLINGSTREET').alias('ACCOUNT_BILLING_ADDRESS')
                ,col('BILLINGCOUNTRYCODE').alias('ACCOUNT_BILLING_COUNTRY_CODE'))
    finalDF = accountDF.withColumn('ACCOUNT_KEY',row_number().over(Window.orderBy(col('ACCOUNT_CODE'))))
    finalDF = finalDF.withColumn('ADDED_ON',current_timestamp())\
                     .withColumn('ADDED_BY',lit(masterPipelineRunID))\
                     .withColumn('MODIFIED_ON',current_timestamp())\
                     .withColumn('MODIFIED_BY',lit(masterPipelineRunID))
    targetTableDF = spark.read.table("gold.dbo.DIM_ACCOUNT_DETAILS")
    targetSchema = targetTableDF.schema
    finalDF = finalDF.select(*[ col(field.name).cast(field.dataType).alias(field.name) for field in targetSchema])
    return finalDF

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def fact_equipment():
    equipmentDF = spark.read.table('silver.dbo.Equipment').filter(col("ISDELETED")==False)\
                .select(col('ID').alias('EQUIPMENT_CODE')\
                ,col('NAME').alias('EQUIPMENT_NAME')
                ,col('CURRENCYISOCODE').alias('EQUIPMENT_CURRENCY_CODE')
                ,col('CATEGORY').alias('EQUIPMENT_CATEGORY')
                ,col('MAX_WEIGHT').alias('EQUIPMENT_MAX_WEIGHT')
                ,col('MAX_VOLUME').alias('EQUIPMENT_MAX_VOLUME')
                ,col('MAX_PALLETS').alias('EQUIPMENT_MAX_PALLETS'))
    equipmentDF = equipmentDF.withColumn('EQUIPMENT_MAX_WEIGHT_IN_KG',round(col("EQUIPMENT_MAX_WEIGHT") * 0.45359237, 2))
    finalDF = equipmentDF.withColumn('EQUIPMENT_KEY',row_number().over(Window.orderBy(col('EQUIPMENT_CODE'))))
    finalDF = finalDF.withColumn('ADDED_ON',current_timestamp())\
                     .withColumn('ADDED_BY',lit(masterPipelineRunID))\
                     .withColumn('MODIFIED_ON',current_timestamp())\
                     .withColumn('MODIFIED_BY',lit(masterPipelineRunID))
    targetTableDF = spark.read.table("gold.dbo.FACT_EQUIPMENT")
    targetSchema = targetTableDF.schema
    finalDF = finalDF.select(*[ col(field.name).cast(field.dataType).alias(field.name) for field in targetSchema])
    return finalDF

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

try:
    for row in configGoldDF.collect():
            ObjectName = row['OBJECT_NAME']
            sourceName = 'FILE_SYSTEM'
            targetTableName = row['GOLD_TABLE_NAME']
            operationType = row['OPERATION_TYPE']
            keyColumnName = row['GOLD_KEY_COLUMN_NAME']
            isFullLoad = row['IS_FULL_LOAD']
            if ObjectName.lower() == 'dim_account_details':
                finalDF = dim_account()
                load_data_into_gold(ObjectName ,targetTableName, finalDF, operationType, keyColumnName,isFullLoad,masterPipelineRunID)
            elif ObjectName.lower() == 'fact_equipment':
                finalDF = fact_equipment()
                load_data_into_gold(ObjectName ,targetTableName, finalDF, operationType, keyColumnName,isFullLoad,masterPipelineRunID)
            else:
                print(f"Invalid Object Name {ObjectName}")
except Exception as e:
    print(f"Error occurred: {e}")
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
