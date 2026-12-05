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

# MAGIC %%sql
# MAGIC drop TABLE dbo.Account

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC create table if not exists dbo.Account(
# MAGIC Id string,
# MAGIC IsDeleted string,
# MAGIC MasterRecordId string,
# MAGIC Name string,
# MAGIC Type string,
# MAGIC ParentId string,
# MAGIC BillingStreet string,
# MAGIC BillingCity string,
# MAGIC BillingState string,
# MAGIC BillingPostalCode string,
# MAGIC BillingCountry string,
# MAGIC BillingStateCode string,
# MAGIC BillingCountryCode string,
# MAGIC BillingLatitude string,
# MAGIC BillingLongitude string,
# MAGIC BillingGeocodeAccuracy string,
# MAGIC ShippingStreet string,
# MAGIC ShippingCity string,
# MAGIC ShippingState string,
# MAGIC ShippingPostalCode string,
# MAGIC ShippingCountry string,
# MAGIC ShippingStateCode string,
# MAGIC ShippingCountryCode string,
# MAGIC ShippingLatitude string,
# MAGIC ShippingLongitude string,
# MAGIC ShippingGeocodeAccuracy string,
# MAGIC Phone string,
# MAGIC Fax string,
# MAGIC AccountNumber string,
# MAGIC Website string,
# MAGIC PhotoUrl string,
# MAGIC Sic string,
# MAGIC Industry string,
# MAGIC AnnualRevenue string,
# MAGIC NumberOfEmployees string,
# MAGIC Ownership string,
# MAGIC TickerSymbol string,
# MAGIC Description string,
# MAGIC Rating string,
# MAGIC Site string,
# MAGIC CurrencyIsoCode string,
# MAGIC OwnerId string,
# MAGIC CreatedDate string,
# MAGIC CreatedById string,
# MAGIC LastModifiedDate string,
# MAGIC LastModifiedById string,
# MAGIC SystemModstamp string,
# MAGIC LastViewedDate string,
# MAGIC LastReferencedDate string,
# MAGIC IsPartner string,
# MAGIC IsCustomerPortal string,
# MAGIC ChannelProgramName string,
# MAGIC ChannelProgramLevelName string,
# MAGIC Jigsaw string,
# MAGIC JigsawCompanyId string,
# MAGIC AccountSource string,
# MAGIC SicDesc string,
# MAGIC rtms__TMS_Type__c string,
# MAGIC rtms__TMS_Type_for_Sharing__c string,
# MAGIC rtms__Transportation_Profile__c string,
# MAGIC rtms__UN_Location_Code__c string,
# MAGIC Account_Supported_by_Team__c string,
# MAGIC Remit_To__c string,
# MAGIC Is_Remit_To__c string,
# MAGIC AcctSeed__Account_Payable_Terms__c string,
# MAGIC AcctSeed__Accounting_Active__c string,
# MAGIC AcctSeed__Accounting_Type__c string,
# MAGIC AcctSeed__Activity_Statement_Format__c string,
# MAGIC AcctSeed__Alternate_Payee_Name__c string,
# MAGIC AcctSeed__Billing_Contact__c string,
# MAGIC AcctSeed__Billing_Days_Due__c string,
# MAGIC AcctSeed__Billing_Discount_Days_Due__c string,
# MAGIC AcctSeed__Billing_Discount_Percent__c string,
# MAGIC AcctSeed__Billing_Format__c string,
# MAGIC AcctSeed__Billing_Terms_Name__c string,
# MAGIC AcctSeed__Credit_Card_Vendor__c string,
# MAGIC AcctSeed__Default_1099_Box__c string,
# MAGIC AcctSeed__Default_Expense_GL_Account__c string,
# MAGIC AcctSeed__Discount_Days_Due__c string,
# MAGIC AcctSeed__Discount_Percent__c string,
# MAGIC AcctSeed__File_Import_Match_Name__c string,
# MAGIC AcctSeed__GL_Account_Variable_1__c string,
# MAGIC AcctSeed__GL_Account_Variable_2__c string,
# MAGIC AcctSeed__GL_Account_Variable_3__c string,
# MAGIC AcctSeed__GL_Account_Variable_4__c string,
# MAGIC AcctSeed__Outstanding_Statement_Format__c string,
# MAGIC AcctSeed__Shipping_Contact__c string,
# MAGIC AcctSeed__Stripe_Customer_Id__c string,
# MAGIC AcctSeed__Taxpayer_Identification_Number__c string,
# MAGIC AcctSeed__X1099_Vendor__c string,
# MAGIC Customer_Abbreviation__c string,
# MAGIC Bill_To_Abbreviation__c string,
# MAGIC Mail_To_Abbreviation__c string,
# MAGIC Salesperson__c string,
# MAGIC Territory__c string,
# MAGIC Is_Bill_To__c string,
# MAGIC Is_Mail_To__c string,
# MAGIC Do_Not_Use__c string,
# MAGIC Payment_Type__c string,
# MAGIC Contract_Date__c string,
# MAGIC Remittance_Account_Abbr__c string,
# MAGIC Inside_Sales_Rep__c string,
# MAGIC Customer_Sales_Rep2__c string,
# MAGIC New_Customer_Date__c string,
# MAGIC Carrier_Abbreviation__c string,
# MAGIC Vendor_Abbreviation__c string,
# MAGIC Payment_Type_Notes__c string,
# MAGIC AcctSeed__Last_Statement_Sent__c string,
# MAGIC AcctSeed__Statement_Needed__c string,
# MAGIC Billing_Type__c string,
# MAGIC AcctSeed__Entity_Use_Code__c string,
# MAGIC AcctSeed__Exemption_Number__c string,
# MAGIC AcctSeed__VAT_Business_Identification_Number__c string,
# MAGIC Shipping_State_Code__c string,
# MAGIC Client_SCAC_ID__c string,
# MAGIC FourKites_Customer_Load_Tracking__c string,
# MAGIC rtms__DBA_Name__c string,
# MAGIC MC__c string,
# MAGIC US_DOT__c string,
# MAGIC Macropoint_ELD_Value__c string,
# MAGIC Trimble_Customer_Load_Tracking__c string,
# MAGIC BDS_Group_Email__c string,
# MAGIC DOZISF__ZoomInfo_First_Updated__c string,
# MAGIC rtms__Default_Payment_Method__c string,
# MAGIC includeStopInformation__c string,
# MAGIC AcctSeed__Default_Form_1099_Box__c string,
# MAGIC AcctSeed__Default_Form_Category_Id__c string,
# MAGIC DOZISF__ZoomInfo_Id__c string,
# MAGIC DOZISF__ZoomInfo_Last_Updated__c string,
# MAGIC EDI_Customer__c string,
# MAGIC EDI_Trading_Partner_ID__c string,
# MAGIC Total_Reward_Points__c string,
# MAGIC Total_Carrier_Load_Points__c string,
# MAGIC DRIV_Password__c string,
# MAGIC rtms__Customer_Sales_Rep__c string,
# MAGIC rtms__Posting_City__c string,
# MAGIC rtms__Posting_State_Province__c string,
# MAGIC ShippingPostalCode_5__c string,
# MAGIC Carrier_18_char_ID__c string,
# MAGIC rtms__Timezone__c string,
# MAGIC Total_Loads_MTD__c string,
# MAGIC Customer_Account_Type__c string,
# MAGIC factor_uuid__c string,
# MAGIC Quickpay__c string,
# MAGIC ACCTID__c string,
# MAGIC rtms__Accounting_Status__c string,
# MAGIC Auto_ID__c string,
# MAGIC rtms__Shipping_Latitude_for_Reports__c string,
# MAGIC rtms__Shipping_Longitude_for_Reports__c string,
# MAGIC Payment_Method_Type__c string,
# MAGIC AcctSeed__AS_Pay_Type__c string,
# MAGIC AcctSeed__Aggregate_by_Payee__c string,
# MAGIC AcctSeed__Enable_Payment_Services__c string,
# MAGIC AcctSeed__Last_Payment_Services_Sync_Date__c string,
# MAGIC AcctSeed__Payment_Services_Enrollment_Status__c string,
# MAGIC AcctSeed__Payment_Services_Vendor_ID__c string,
# MAGIC Managed_Transportation_Provider__c string,
# MAGIC Added_By string,
# MAGIC Added_On timestamp,
# MAGIC Modified_By string,
# MAGIC Modified_On timestamp
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC create table if not exists dbo.Equipment(
# MAGIC CreatedById string,
# MAGIC CreatedDate string,
# MAGIC CurrencyIsoCode string,
# MAGIC Id string,
# MAGIC IsDeleted string,
# MAGIC LastModifiedById string,
# MAGIC LastModifiedDate string,
# MAGIC Name string,
# MAGIC OwnerId string,
# MAGIC SystemModstamp string,
# MAGIC Blue_Yonder_Code__c string,
# MAGIC Blue_Yonder_Mode__c string,
# MAGIC Border_Connect_Trailer_Code__c string,
# MAGIC Carrier_Application__c string,
# MAGIC Category__c string,
# MAGIC DAT_Posting__c string,
# MAGIC Dimension_Units__c string,
# MAGIC Enabled__c string,
# MAGIC Height__c string,
# MAGIC ISO_Size_Type__c string,
# MAGIC ISO_Type_Group__c string,
# MAGIC Length__c string,
# MAGIC Max_Pallets__c string,
# MAGIC Max_Volume__c string,
# MAGIC Max_Weight__c string,
# MAGIC Mode__c string,
# MAGIC Post_Everywhere_Posting__c string,
# MAGIC TEU__c string,
# MAGIC Tare_Weight__c string,
# MAGIC TransCore_Posting__c string,
# MAGIC Trucker_Tools_Posting__c string,
# MAGIC Truckstop_Posting__c string,
# MAGIC Volume_Units__c string,
# MAGIC Weight_Units__c string,
# MAGIC Width__c string,
# MAGIC Added_By string,
# MAGIC Added_On timestamp,
# MAGIC Modified_By string,
# MAGIC Modified_On timestamp
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
