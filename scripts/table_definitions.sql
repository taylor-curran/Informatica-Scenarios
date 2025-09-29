
CREATE TABLE IF NOT EXISTS bronze.departments (
    XPK_Department BIGINT COMMENT 'Generated primary key for department',
    DEPT_ID INT COMMENT 'Department ID from source',
    DEPT_NAME STRING COMMENT 'Department name'
)
USING DELTA
LOCATION '/mnt/delta/bronze/departments'
COMMENT 'Bronze layer table containing raw department data from XML source';

CREATE TABLE IF NOT EXISTS bronze.employees (
    XPK_Employee BIGINT COMMENT 'Generated primary key for employee',
    FK_Department BIGINT COMMENT 'Foreign key to department (XPK_Department)',
    EMP_ID INT COMMENT 'Employee ID from source',
    FIRST_NAME STRING COMMENT 'Employee first name',
    LAST_NAME STRING COMMENT 'Employee last name',
    SALARY INT COMMENT 'Employee salary'
)
USING DELTA
LOCATION '/mnt/delta/bronze/employees'
COMMENT 'Bronze layer table containing raw employee data from XML source';


CREATE TABLE IF NOT EXISTS silver.hr_denormalized (
    XPK_Department BIGINT COMMENT 'Primary key for department (may be null if employee has no department)',
    DEPT_ID INT COMMENT 'Department ID',
    DEPT_NAME STRING COMMENT 'Department name',
    XPK_Employee BIGINT COMMENT 'Primary key for employee',
    FK_Department BIGINT COMMENT 'Foreign key to department',
    EMP_ID INT COMMENT 'Employee ID',
    FIRST_NAME STRING COMMENT 'Employee first name',
    LAST_NAME STRING COMMENT 'Employee last name',
    SALARY INT COMMENT 'Employee salary'
)
USING DELTA
LOCATION '/mnt/delta/silver/hr_denormalized'
COMMENT 'Silver layer table containing denormalized HR data with employees joined to departments using Master Outer Join';

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Bronze layer schema for raw data';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Silver layer schema for transformed data';

ALTER TABLE bronze.departments SET TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

ALTER TABLE bronze.employees SET TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

ALTER TABLE silver.hr_denormalized SET TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);
