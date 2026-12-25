
# =====================================================================
# Script Name  : validate_clean_transform.py
# Project      : Batch 16 - Python Task 7
# Objective    : Source File Validation, Cleansing & Transformation
#                (Life Sciences)
# Created By   : Santhosh Kumar
# Created Date : 25-12-2026
# Modified Date: 25-12-2026
#
# Comments:
# This program validates incoming pharmacy order CSV files, checks
# file size and required headers, standardizes source records,
# removes duplicate orders, quarantines invalid records, calculates
# gross and net revenue, loads valid records into PostgreSQL,
# archives processed files and performs batch reconciliation.
#
# =====================================================================
# PSEUDOCODE:
#
# Step 1  : Import libraries and read configuration settings.
# Step 2  : Configure logging and connect to PostgreSQL.
# Step 3  : Initialize the required database table.
# Step 4  : Validate incoming CSV files using file size and headers.
# Step 5  : Read valid CSV files and standardize source data.
# Step 6  : Handle missing values, mixed dates and duplicate orders.
# Step 7  : Apply business rules and quarantine invalid records.
# Step 8  : Calculate gross and net revenue.
# Step 9  : Load valid records into PostgreSQL and archive files.
# Step 10 : Reconcile row counts and log execution completion.
#
# =====================================================================


import sys
import logging
import configparser
import shutil

from pathlib import Path
from datetime import datetime

import pandas as pd

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ---------------------------------------------------------------------
# STEP 1: READ CONFIGURATION AND DEFINE PROJECT PATHS
# ---------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

config = configparser.ConfigParser()

if not CONFIG_FILE.exists():
    raise FileNotFoundError(
        f"Configuration file not found: {CONFIG_FILE}"
    )

config.read(CONFIG_FILE)


# Database configuration
DB_USER = config.get("database", "user")
DB_PASSWORD = config.get("database", "password")
DB_HOST = config.get("database", "host")
DB_PORT = config.getint("database", "port")
DB_NAME = config.get("database", "dbname")

# File paths
INCOMING_DIR = BASE_DIR / config.get("paths", "incoming_dir")
ARCHIVE_DIR = BASE_DIR / config.get("paths", "archive_dir")
REJECTED_DIR = BASE_DIR / config.get("paths", "rejected_dir")

QUARANTINE_FILE = BASE_DIR / config.get(
    "paths", "quarantine_csv"
)

SQL_FILE = BASE_DIR / config.get(
    "paths", "sql_init_file"
)

LOG_FILE = BASE_DIR / config.get(
    "paths", "log_file"
)

# Validation configuration
MIN_FILE_SIZE = config.getint(
    "validation", "min_file_size_bytes"
)

MAX_REBATE = config.getfloat(
    "validation", "max_rebate_pct"
)

REQUIRED_COLUMNS = [
    column.strip()
    for column in config.get(
        "validation", "required_columns"
    ).replace("\n", "").split(",")
    if column.strip()
]


# Create required directories
for directory in [
    INCOMING_DIR,
    ARCHIVE_DIR,
    REJECTED_DIR,
    QUARANTINE_FILE.parent,
    LOG_FILE.parent
]:
    directory.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------
# STEP 2: CONFIGURE LOGGING AND CONNECT TO POSTGRESQL
# ---------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(
            LOG_FILE,
            encoding="utf-8"
        ),
        logging.StreamHandler(sys.stdout)
    ],
    force=True
)

logger = logging.getLogger(__name__)


def log_step_start(step_number, description):
    logger.info(
        "step_%d: %s started",
        step_number,
        description
    )


def log_step_success(step_number):
    logger.info(
        "step_%d completed successfully.",
        step_number
    )


# Support PostgreSQL or optional SQLite fallback
CONNECTION_URL = config.get(
    "database",
    "connection_url",
    fallback=""
).strip()

if CONNECTION_URL:
    engine = create_engine(
        CONNECTION_URL,
        pool_pre_ping=True
    )

else:
    db_url = URL.create(
        drivername="postgresql+psycopg2",
        username=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME
    )

    engine = create_engine(
        db_url,
        pool_pre_ping=True
    )


# ---------------------------------------------------------------------
# STEP 3: INITIALIZE DATABASE TABLE
# ---------------------------------------------------------------------

def create_tables():

    if not SQL_FILE.exists():
        raise FileNotFoundError(
            f"SQL schema file not found: {SQL_FILE}"
        )

    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    statements = [
        statement.strip()
        for statement in sql_script.split(";")
        if statement.strip()
    ]

    with engine.begin() as connection:

        for statement in statements:
            connection.exec_driver_sql(statement)

    logger.info(
        "Database table stg_clean_pharmacy_orders initialized."
    )


# ---------------------------------------------------------------------
# STEP 4: VALIDATE INCOMING CSV FILES
# ---------------------------------------------------------------------

def validate_file(file_path):

    # File size validation
    file_size = file_path.stat().st_size

    if file_size < MIN_FILE_SIZE:

        logger.warning(
            "%s rejected: file size %d bytes is below minimum %d bytes.",
            file_path.name,
            file_size,
            MIN_FILE_SIZE
        )

        return False

    # Header-only inspection
    try:

        headers = pd.read_csv(
            file_path,
            nrows=0
        ).columns.tolist()

    except Exception as error:

        logger.warning(
            "%s rejected: unable to read CSV headers. Reason: %s",
            file_path.name,
            error
        )

        return False

    # Check required columns
    missing_columns = [
        column
        for column in REQUIRED_COLUMNS
        if column not in headers
    ]

    if missing_columns:

        logger.warning(
            "%s rejected: missing required columns: %s",
            file_path.name,
            ", ".join(missing_columns)
        )

        return False

    logger.info(
        "%s passed file-level validation.",
        file_path.name
    )

    return True


def move_file(file_path, destination_dir):

    destination = destination_dir / file_path.name

    if destination.exists():

        timestamp = datetime.now().strftime(
            "%Y%m%d%H%M%S"
        )

        destination = destination_dir / (
            f"{file_path.stem}_{timestamp}{file_path.suffix}"
        )

    shutil.move(
        str(file_path),
        str(destination)
    )

    logger.info(
        "File moved successfully: %s",
        destination
    )


# ---------------------------------------------------------------------
# STEP 5: READ VALID CSV FILES AND STANDARDIZE SOURCE DATA
# ---------------------------------------------------------------------

def load_data(valid_files):

    dataframes = []

    for file_path in valid_files:

        dataframe = pd.read_csv(
            file_path,
            dtype=str,
            keep_default_na=False
        )

        logger.info(
            "Source file loaded: %s | Records: %d",
            file_path.name,
            len(dataframe)
        )

        dataframe["source_file"] = file_path.name

        dataframes.append(dataframe)

    if not dataframes:
        return pd.DataFrame(columns=REQUIRED_COLUMNS)

    combined_data = pd.concat(
        dataframes,
        ignore_index=True
    )

    logger.info(
        "Total incoming source records: %d",
        len(combined_data)
    )

    return combined_data


def standardize_data(dataframe):

    dataframe = dataframe.copy()

    text_columns = [
        "order_id",
        "drug_code",
        "hcp_name",
        "territory",
        "order_status"
    ]

    for column in text_columns:

        dataframe[column] = (
            dataframe[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    return dataframe


# ---------------------------------------------------------------------
# STEP 6: HANDLE MISSING VALUES, DATES AND DUPLICATES
# ---------------------------------------------------------------------

def clean_data(dataframe):

    dataframe = standardize_data(dataframe)

    # Replace missing rebate values with 0.00
    dataframe["rebate_pct"] = (
        pd.to_numeric(
            dataframe["rebate_pct"],
            errors="coerce"
        )
        .fillna(0.00)
        .astype("float64")
    )

    # Convert quantity to integer
    dataframe["vials_qty"] = pd.to_numeric(
        dataframe["vials_qty"],
        errors="raise"
    ).astype("int64")

    # Convert unit price to float
    dataframe["unit_price_usd"] = pd.to_numeric(
        dataframe["unit_price_usd"],
        errors="raise"
    ).astype("float64")

    # Standardize mixed date formats
    dataframe["order_date"] = pd.to_datetime(
        dataframe["order_date"],
        format="mixed",
        dayfirst=True,
        errors="raise"
    ).dt.date

    # Remove duplicate order IDs, retaining the last record
    duplicate_count = dataframe.duplicated(
        subset=["order_id"],
        keep="last"
    ).sum()

    dataframe = dataframe.drop_duplicates(
        subset=["order_id"],
        keep="last"
    ).copy()

    logger.info(
        "Duplicate records dropped: %d",
        duplicate_count
    )

    logger.info(
        "Records remaining after cleansing: %d",
        len(dataframe)
    )

    return dataframe, int(duplicate_count)


# ---------------------------------------------------------------------
# STEP 7: APPLY BUSINESS RULES AND QUARANTINE INVALID RECORDS
# ---------------------------------------------------------------------

def quarantine_data(dataframe):

    dataframe = dataframe.copy()

    # Quantity validation
    mask_qty = dataframe["vials_qty"] <= 0

    # Rebate validation
    mask_rebate = (
        (dataframe["rebate_pct"] < 0)
        |
        (dataframe["rebate_pct"] > MAX_REBATE)
    )

    # Identify invalid records
    invalid_mask = mask_qty | mask_rebate

    rejected = dataframe.loc[
        invalid_mask
    ].copy()

    valid = dataframe.loc[
        ~invalid_mask
    ].copy()

    # Generate rejection reasons
    def get_rejection_reason(row):

        reasons = []

        if row["vials_qty"] <= 0:
            reasons.append("INVALID_QTY")

        if (
            row["rebate_pct"] < 0
            or row["rebate_pct"] > MAX_REBATE
        ):
            reasons.append("REBATE_OUT_OF_RANGE")

        return ";".join(reasons)

    if not rejected.empty:

        rejected["rejection_reason"] = rejected.apply(
            get_rejection_reason,
            axis=1
        )

    # Exclude cancelled records from database persistence
    cancelled_mask = (
        valid["order_status"] == "CANCELLED"
    )

    cancelled_count = int(cancelled_mask.sum())

    valid = valid.loc[
        ~cancelled_mask
    ].copy()

    logger.info(
        "Quarantined records: %d",
        len(rejected)
    )

    logger.info(
        "Cancelled records excluded: %d",
        cancelled_count
    )

    return valid, rejected, cancelled_count


# ---------------------------------------------------------------------
# STEP 8: CALCULATE GROSS AND NET REVENUE
# ---------------------------------------------------------------------

def calculate_revenue(dataframe):

    dataframe = dataframe.copy()

    # Calculate gross revenue
    dataframe["gross_amount_usd"] = (
        dataframe["vials_qty"]
        * dataframe["unit_price_usd"]
    ).round(2)

    # Calculate net revenue after rebate
    dataframe["net_amount_usd"] = (
        dataframe["gross_amount_usd"]
        *
        (
            1 - dataframe["rebate_pct"] / 100
        )
    ).round(2)

    logger.info(
        "Gross and net revenue calculations completed."
    )

    return dataframe


# ---------------------------------------------------------------------
# STEP 9: LOAD VALID RECORDS AND ARCHIVE PROCESSED FILES
# ---------------------------------------------------------------------

def save_to_database(dataframe):

    database_columns = [
        "order_id",
        "drug_code",
        "hcp_name",
        "territory",
        "vials_qty",
        "unit_price_usd",
        "rebate_pct",
        "gross_amount_usd",
        "net_amount_usd",
        "order_date",
        "order_status"
    ]

    dataframe = dataframe[database_columns].copy()

    if engine.dialect.name == "sqlite":

        clear_statement = text(
            "DELETE FROM stg_clean_pharmacy_orders"
        )

    else:

        clear_statement = text(
            "TRUNCATE TABLE stg_clean_pharmacy_orders"
        )

    # Delete and insert records within one transaction
    with engine.begin() as connection:

        connection.execute(clear_statement)

        if not dataframe.empty:

            dataframe.to_sql(
                name="stg_clean_pharmacy_orders",
                con=connection,
                if_exists="append",
                index=False
            )

    logger.info(
        "Records loaded into PostgreSQL staging table: %d",
        len(dataframe)
    )


def save_quarantine(dataframe):

    if dataframe.empty:
        return

    dataframe.to_csv(
        QUARANTINE_FILE,
        index=False
    )

    logger.info(
        "Quarantine file saved: %s",
        QUARANTINE_FILE
    )


# ---------------------------------------------------------------------
# STEP 10: RECONCILIATION AND EXECUTION COMPLETION
# ---------------------------------------------------------------------

def reconcile_data(
    source_rows,
    loaded_rows,
    quarantined_rows,
    duplicate_rows,
    cancelled_rows
):

    reconciled_rows = (
        loaded_rows
        + quarantined_rows
        + duplicate_rows
        + cancelled_rows
    )

    logger.info("========== RECONCILIATION SUMMARY ==========")

    logger.info(
        "Total incoming source rows: %d",
        source_rows
    )

    logger.info(
        "Clean records loaded: %d",
        loaded_rows
    )

    logger.info(
        "Quarantined records: %d",
        quarantined_rows
    )

    logger.info(
        "Duplicate records dropped: %d",
        duplicate_rows
    )

    logger.info(
        "Cancelled records excluded: %d",
        cancelled_rows
    )

    logger.info(
        "Reconciliation: %d = %d + %d + %d + %d",
        source_rows,
        loaded_rows,
        quarantined_rows,
        duplicate_rows,
        cancelled_rows
    )

    if source_rows == reconciled_rows:

        logger.info(
            "RECONCILIATION STATUS: BALANCED"
        )

    else:

        logger.error(
            "RECONCILIATION STATUS: NOT BALANCED"
        )

        raise ValueError(
            "Source row reconciliation failed."
        )


def main():

    start_time = datetime.now()

    logger.info(
        "validate_clean_transform.py started at %s",
        start_time.strftime("%d/%m/%Y %H:%M:%S")
    )

    try:

        # STEP 1
        log_step_start(
            1,
            "Reading configuration and defining project paths"
        )

        log_step_success(1)

        # STEP 2
        log_step_start(
            2,
            "Configuring logging and connecting to PostgreSQL"
        )

        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        logger.info("Database connection successful.")

        log_step_success(2)

        # STEP 3
        log_step_start(
            3,
            "Initializing the database table"
        )

        create_tables()

        log_step_success(3)

        # STEP 4
        log_step_start(
            4,
            "Validating incoming CSV files"
        )

        incoming_files = sorted(
            INCOMING_DIR.glob("*.csv")
        )

        valid_files = []

        for file_path in incoming_files:

            if validate_file(file_path):

                valid_files.append(file_path)

            else:

                move_file(
                    file_path,
                    REJECTED_DIR
                )

        log_step_success(4)

        if not valid_files:

            logger.info(
                "No valid source files available for processing."
            )

            return 0

        # STEP 5
        log_step_start(
            5,
            "Reading valid CSV files and standardizing source data"
        )

        source_data = load_data(valid_files)

        source_rows = len(source_data)

        log_step_success(5)

        # STEP 6
        log_step_start(
            6,
            "Cleaning data and removing duplicate records"
        )

        cleaned_data, duplicate_rows = clean_data(
            source_data
        )

        log_step_success(6)

        # STEP 7
        log_step_start(
            7,
            "Applying business rules and quarantining invalid records"
        )

        valid_data, quarantine, cancelled_rows = quarantine_data(
            cleaned_data
        )

        log_step_success(7)

        # STEP 8
        log_step_start(
            8,
            "Calculating gross and net revenue"
        )

        processed_data = calculate_revenue(
            valid_data
        )

        log_step_success(8)

        # STEP 9
        log_step_start(
            9,
            "Loading valid records and archiving processed files"
        )

        save_to_database(processed_data)

        save_quarantine(quarantine)

        # Archive files only after successful database loading
        for file_path in valid_files:

            move_file(
                file_path,
                ARCHIVE_DIR
            )

        log_step_success(9)

        # STEP 10
        log_step_start(
            10,
            "Reconciling source and processed records"
        )

        reconcile_data(
            source_rows=source_rows,
            loaded_rows=len(processed_data),
            quarantined_rows=len(quarantine),
            duplicate_rows=duplicate_rows,
            cancelled_rows=cancelled_rows
        )

        log_step_success(10)

        logger.info(
            "validate_clean_transform.py completed at %s",
            datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        )

        return 0

    except Exception:

        logger.exception(
            "Pipeline execution failed."
        )

        return 1

    finally:

        engine.dispose()


# ---------------------------------------------------------------------
# SCRIPT ENTRY POINT
# ---------------------------------------------------------------------

if __name__ == "__main__":
    sys.exit(main())
