CREATE TABLE [CONFIGURATION].[pipeline_run_status] (
    [id]                    INT           NULL,
    [pipeline_name]         VARCHAR (200) NULL,
    [is_last_run_completed] INT           NULL,
    [added_by]              VARCHAR (100) NULL,
    [added_on]              DATETIME2 (6) NULL
);


GO