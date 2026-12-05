CREATE TABLE [CONFIGURATION].[OBJECTS_CONFIGURATION_TABLE] (
    [ID]                  INT           NULL,
    [OBJECT_NAME]         VARCHAR (255) NULL,
    [SOURCE_SCHEMA]       VARCHAR (255) NULL,
    [INCREMENTAL_COLUMN]  VARCHAR (255) NULL,
    [FOLDER_PATH]         VARCHAR (255) NULL,
    [FILE_NAME]           VARCHAR (255) NULL,
    [IS_RUN]              INT           NULL,
    [IS_FULL_LOAD]        INT           NULL,
    [LAST_SUCCESSFUL_RUN] DATETIME2 (6) NULL,
    [ADDED_BY]            VARCHAR (100) NULL,
    [ADDED_ON]            DATETIME2 (6) NULL
);


GO