CREATE TABLE [CONFIGURATION].[GOLD_OBJECTS_CONFIGURATION] (
    [ID]                   INT            NULL,
    [OBJECT_NAME]          VARCHAR (100)  NULL,
    [IS_RUN]               BIT            NULL,
    [GOLD_KEY_COLUMN_NAME] VARCHAR (50)   NULL,
    [GOLD_COLUMN_NAMES]    VARCHAR (8000) NULL,
    [GOLD_TABLE_NAME]      VARCHAR (200)  NULL,
    [OPERATION_TYPE]       VARCHAR (20)   NULL,
    [IS_FULL_LOAD]         INT            NULL,
    [MODIFIED_ON]          DATETIME2 (0)  NULL,
    [MODIFIED_BY]          VARCHAR (100)  NULL
);


GO