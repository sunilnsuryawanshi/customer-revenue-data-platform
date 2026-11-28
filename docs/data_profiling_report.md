# Source Data Contract

## Customer Analytics & Revenue Retention Data Platform

**Document status:** Initial version\
**Source dataset:** IBM Telco Customer Churn\
**Source file:** `WA_Fn-UseC_-Telco-Customer-Churn.csv`\
**Source location in project:** `data/raw/`\
**Dataset reference:**
https://www.kaggle.com/datasets/blastchar/telco-customer-churn

------------------------------------------------------------------------

## 1. Source Information

  Property                Definition
  ----------------------- -------------------------------------------------
  Source name             IBM Telco Customer Churn dataset
  Source format           CSV
  File name               `WA_Fn-UseC_-Telco-Customer-Churn.csv`
  Observed record count   7,043
  Observed column count   21
  Data subject            Telecom customers and their subscribed services
  Data granularity        One row per customer
  Business outcome        Customer churn (`Churn`)
  Dataset nature          Customer-level snapshot
  Business key            `customerID`

The dataset contains customer profile information, subscribed services,
contract details, billing amounts, tenure, and a churn indicator.

The observed record count and schema are based on the copy of the source
file profiled for this project. They should be revalidated whenever a
new source file is supplied.

## 2. Record Grain

The grain of the source dataset is **one record per customer**.

Each row describes one customer's profile, service subscriptions,
contract and billing attributes, and churn status as represented in the
supplied dataset.

`customerID` is the business identifier used to identify a customer
within this source dataset.

The initial profiling found: - 7,043 records. - 7,043 unique customer
IDs. - No duplicate customer IDs. - No duplicate complete rows.

These are observations from the profiled source file, not guarantees
about future files.

## 3. Business Key

  -----------------------------------------------------------------------
  Property                            Definition
  ----------------------------------- -----------------------------------
  Business key                        `customerID`

  Source type                         String

  Expected condition                  Present, non-blank and unique
                                      within the source snapshot

  Purpose                             Identifies a customer record in the
                                      source dataset
  -----------------------------------------------------------------------

The ingestion process must validate the presence and uniqueness of
`customerID`. Records with missing or duplicate business keys must be
reported and handled according to an explicit pipeline policy; they must
not be silently discarded.

## 4. Source Schema

The following table distinguishes the values and types observed when the
CSV was read with Pandas from the intended types in the typed staging
layer.

The RAW layer will preserve the original source field values as text.
The staging types below are proposed analytical types and will be
applied only after validation.

  ----------------------------------------------------------------------------------------
                 \# Source column        Business meaning Observed      Proposed staging
                                                          Pandas type   type
  ----------------- -------------------- ---------------- ------------- ------------------
                  1 `customerID`         Customer         `str`         `VARCHAR`
                                         identifier                     

                  2 `gender`             Customer gender  `str`         `VARCHAR`

                  3 `SeniorCitizen`      Senior-citizen   `int64`       `BOOLEAN`
                                         indicator (0/1)                

                  4 `Partner`            Whether the      `str`         `BOOLEAN`
                                         customer has a                 
                                         partner                        

                  5 `Dependents`         Whether the      `str`         `BOOLEAN`
                                         customer has                   
                                         dependents                     

                  6 `tenure`             Number of months `int64`       `INTEGER`
                                         the customer has               
                                         been with the                  
                                         company                        

                  7 `PhoneService`       Whether phone    `str`         `BOOLEAN`
                                         service is                     
                                         subscribed                     

                  8 `MultipleLines`      Multiple         `str`         `VARCHAR`
                                         phone-line                     
                                         service status                 

                  9 `InternetService`    Internet service `str`         `VARCHAR`
                                         type                           

                 10 `OnlineSecurity`     Online security  `str`         `VARCHAR`
                                         service status                 

                 11 `OnlineBackup`       Online backup    `str`         `VARCHAR`
                                         service status                 

                 12 `DeviceProtection`   Device           `str`         `VARCHAR`
                                         protection                     
                                         service status                 

                 13 `TechSupport`        Technical        `str`         `VARCHAR`
                                         support service                
                                         status                         

                 14 `StreamingTV`        Streaming TV     `str`         `VARCHAR`
                                         service status                 

                 15 `StreamingMovies`    Streaming movies `str`         `VARCHAR`
                                         service status                 

                 16 `Contract`           Customer         `str`         `VARCHAR`
                                         contract type                  

                 17 `PaperlessBilling`   Whether          `str`         `BOOLEAN`
                                         paperless                      
                                         billing is                     
                                         enabled                        

                 18 `PaymentMethod`      Customer payment `str`         `VARCHAR`
                                         method                         

                 19 `MonthlyCharges`     Current monthly  `float64`     `NUMERIC(10,2)`
                                         charge amount                  

                 20 `TotalCharges`       Accumulated      `str`         `NUMERIC(12,2)`,
                                         customer charges               nullable

                 21 `Churn`              Whether the      `str`         `BOOLEAN`
                                         customer has                   
                                         churned                        
  ----------------------------------------------------------------------------------------

### 4.1 Type and mapping notes

-   `customerID` is an identifier, not a measure. It must remain a
    string.
-   `SeniorCitizen` is represented as `0` and `1` in the source and is
    proposed as a Boolean in staging.
-   `Partner`, `Dependents`, `PhoneService`, `PaperlessBilling`, and
    `Churn` contain Yes/No values and are proposed as Boolean fields in
    staging.
-   Service fields such as `MultipleLines`, `OnlineSecurity`,
    `OnlineBackup`, `DeviceProtection`, `TechSupport`, `StreamingTV`,
    and `StreamingMovies` must remain categorical strings. Values such
    as `No phone service` and `No internet service` carry meaning and
    must not be collapsed into a simple Boolean without a deliberate
    modelling decision.
-   `InternetService`, `Contract`, and `PaymentMethod` are categorical
    attributes and should be represented as strings in staging.
-   `MonthlyCharges` is numeric in the profiled source.
-   `TotalCharges` was read as text by Pandas. Its numeric conversion
    and blank-value handling must be validated before loading it into
    the typed staging column.

## 5. Expected Data Types and Layering

### 5.1 RAW layer

Proposed table: `raw.customer_churn_source`

The RAW layer will preserve the source values rather than applying
business transformations during ingestion.

Initial design: - Store the 21 source fields as text. - Preserve blank
source values as received, subject to the chosen CSV-to-database loading
method. - Add ingestion metadata separately from the 21 source fields. -
Do not silently convert blank `TotalCharges` values to zero. - Do not
silently remove invalid records.

Proposed ingestion metadata:

  Metadata field       Purpose
  -------------------- ------------------------------------
  `ingestion_id`       Identifies one ingestion execution
  `source_file_name`   Identifies the source file
  `ingested_at`        Records when the row was ingested

The final SQL data types, keys, indexes, and constraints will be
specified in the database design.

### 5.2 STAGING layer

Proposed table: `staging.customers`

The STAGING layer will contain validated and typed customer attributes.
It will: - Apply the agreed type conversions. - Standardize values only
according to documented rules. - Preserve or expose data-quality
outcomes. - Retain the source customer identifier. - Handle invalid or
missing values according to approved rules.

The staging table design and its constraints will be finalized during
database modelling.

## 6. Data Quality Expectations

The following are initial validation expectations for the supplied
source.

  -----------------------------------------------------------------------
  Field / area            Initial expectation     Observed profiling
                                                  result
  ----------------------- ----------------------- -----------------------
  Record count            Reconcile loaded        7,043
                          records with source     

  Column count            Match expected 21       21
                          source columns          

  `customerID`            Non-null, non-blank and 7,043 unique IDs; no
                          unique                  duplicates observed

  Complete-row duplicates Investigate duplicate   0 observed
                          rows                    

  Missing values          Profile null values in  0 Pandas nulls observed
                          every column            

  Blank values            Detect empty and        11 in `TotalCharges`
                          whitespace-only strings 

  `gender`                `Male` or `Female`      Two categories observed

  `SeniorCitizen`         0 or 1                  Values within expected
                                                  range

  `Partner` /             `Yes` or `No`           Two categories each
  `Dependents`                                    observed

  `tenure`                Integer from 0 through  Minimum 0; maximum 72
                          72 months               

  `MonthlyCharges`        Numeric and             Minimum 18.25; maximum
                          non-negative            118.75

  `TotalCharges`          Numeric when populated; 11 failed numeric
                          blank values            conversions
                          investigated            

  `Churn`                 `Yes` or `No`           Two categories observed

  `Contract`              `Month-to-month`,       Three categories
                          `One year`, or          observed
                          `Two year`              

  Categorical attributes  Values should match the Initial value
                          approved source         inspection completed
                          categories              
  -----------------------------------------------------------------------

### 6.1 Known `TotalCharges` issue

The initial profiling identified 11 `TotalCharges` values that could not
be converted to numeric values. Inspection showed that these values are
blank or whitespace-only.

All 11 affected records have `tenure = 0` and `Churn = No`.

This pattern may be consistent with customers who have not yet
accumulated charges, but that interpretation is not sufficient evidence
to replace the blank values with zero.

**Decision pending:** Determine and document the business treatment of
these 11 values before staging transformation. Until then, preserve the
source representation in RAW and do not silently impute zero.

### 6.2 Validation policy

-   Validation failures must be measurable and observable.
-   Invalid records must not be silently dropped.
-   Any rejected or quarantined records must be traceable to the source
    and ingestion execution.
-   Type conversions and standardizations must be documented and tested.
-   A passing result for the initial checks does not prove that every
    possible data-quality rule has been satisfied.

## 7. Known Source Limitations

1.  The dataset is a customer-level snapshot, not a historical
    transaction or event stream.
2.  It does not provide a sequence of dated customer-state changes from
    which actual historical changes can be reconstructed.
3.  `TotalCharges` is a cumulative customer-level field in the supplied
    snapshot; it is not a transaction-level revenue history.
4.  The `Churn` field is a supplied outcome label. The dataset alone
    does not provide a complete time-stamped churn-event history.
5.  Any simulated batches or historical states introduced for
    demonstrating incremental ingestion or slowly changing dimensions
    must be clearly labelled as simulated. They must not be presented as
    genuine historical source records.

## 8. Ingestion Requirements

The ingestion pipeline must satisfy the following requirements:

-   Read the source CSV from the configured source location.
-   Validate that the file exists and is readable.
-   Validate the expected source columns before loading.
-   Detect missing, blank, and unexpected values.
-   Preserve the 21 source fields in the RAW layer without business
    transformations.
-   Maintain one source record per customer for this snapshot, subject
    to key validation.
-   Capture `ingestion_id`, `source_file_name`, and `ingested_at`
    metadata.
-   Reconcile source record counts with loaded record counts.
-   Make ingestion repeatable and testable.
-   Avoid silently discarding invalid records.
-   Separate ingestion from staging transformations.
-   Log ingestion outcomes and validation failures.
-   Keep the original source file unchanged.

## 9. Open Decisions

The following decisions remain open and must be resolved before the
corresponding implementation:

  -----------------------------------------------------------------------
  Decision                            Current status
  ----------------------------------- -----------------------------------
  Treatment of the 11 blank           Pending business-rule decision
  `TotalCharges` values               

  RAW table keys, indexes and exact   Pending database design
  SQL constraints                     

  Duplicate-key handling for future   Define ingestion policy
  source files                        

  Re-ingestion and idempotency        Define during ingestion design
  strategy                            

  Whether future snapshots will be    Not established by the current
  supplied                            dataset

  Simulated batch design for          Must be explicitly labelled as
  incremental-loading demonstrations  simulated
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 10. Change History

  -----------------------------------------------------------------------
  Version                             Description
  ----------------------------------- -----------------------------------
  0.1                                 Initial source contract based on
                                      profiling of the supplied IBM Telco
                                      Customer Churn CSV

  -----------------------------------------------------------------------
