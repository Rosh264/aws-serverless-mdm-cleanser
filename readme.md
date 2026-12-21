# Serverless "Golden Record" Master Data Cleansing Pipeline on AWS

An event-driven, zero-trust, **100% serverless AWS data cleansing pipeline** built to automatically validate, normalize, and deduplicate raw vendor master data (`.csv`) before it enters enterprise ERP systems such as **SAP S/4HANA**.

Built natively on **Amazon S3**, **AWS Lambda (Python 3.12 / `boto3`)**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and **Amazon CloudWatch Logs** with **zero persistent servers** and **zero idle compute cost**.

---

## Why This Project Exists (The Business Problem)

When enterprises merge vendor spreadsheets from multiple regional procurement teams, raw CSVs routinely contain:

- **Inconsistent formatting:** Extra spaces, mixed capitalization, unformatted phone numbers (`098470-66554`, `919444011223`, `+91 98200-54321`), and missing optional fields.
- **Invalid Indian regulatory identifiers:** Malformed **GSTIN** or **PAN** numbers, or valid-looking GSTINs whose embedded PAN digits do not match the vendor's actual PAN.
- **Duplicate vendor records:** The same supplier entered multiple times within one file or across different monthly batches, leading to duplicate payments and fragmented ERP reporting.
- **Manual data-steward bottlenecks:** Engineers and analysts manually auditing spreadsheets before ERP upload.

This pipeline solves all four automatically in seconds upon file upload.

---

## System Architecture

![System Architecture](docs/architecture_diagram.png)

```text
[Raw vendors.csv]
       │
       ▼
(1) S3: mdm-raw-vendor-uploads-<id>  ──(S3 ObjectCreated: *.csv)──► (2) Lambda: master-data-cleanser (Python 3.12)
                                                                          │
                      ┌───────────────────────────────────────────────────┴───────────────────────────────────┐
                      │                                                                                       │
        [PASS: Valid & Unique]                                                                   [FAIL: Invalid or Duplicate]
                      │                                                                                       │
                      ▼                                                                                       ▼
      (3a) DynamoDB: golden-vendor-records                                                   (4a) S3: mdm-quarantine-review-<id>
      (3b) S3: mdm-clean-golden-records-<id> (Versioned)                                     (4b) SNS: mdm-data-quality-alerts
```

---

## What Data Is Cleaned & Validated (Field-by-Field Rules)

Every incoming CSV must contain these 6 columns: `vendor_name,gstin,pan,email,phone,city`. Each row passes through strict **normalization** and **validation** before being accepted:

| Field | Required? | Cleaning & Normalization Applied | Validation Rule | Failure Code |
| :--- | :---: | :--- | :--- | :--- |
| **`vendor_name`** | Yes | Strips leading/trailing spaces, collapses multiple internal spaces into a single space, converts to **Title Case**. | Must be non-empty after trimming. | `MISSING_VENDOR_NAME` |
| **`gstin`** | Yes | Strips all whitespace and converts to **UPPERCASE**. | Must match 15-character Indian GSTIN regex: `^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1}$` | `INVALID_GSTIN` |
| **`pan`** | Yes | Strips all whitespace and converts to **UPPERCASE**. | Must match 10-character Indian PAN regex: `^[A-Z]{5}[0-9]{4}[A-Z]{1}$` | `INVALID_PAN` |
| **`gstin` ↔ `pan`** | Yes | Cross-field regulatory integrity check. | Characters 3–12 of the 15-character `gstin` (`gstin[2:12]`) **must exactly match** the 10-character `pan`. | `GSTIN_PAN_MISMATCH` |
| **`email`** | Yes | Strips whitespace and converts to **lowercase**. | Must match standard email regex: `^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$` | `INVALID_CONTACT` |
| **`phone`** | Yes | Removes all non-digits (`+`, `-`, spaces); strips leading `91` (12-digit) or `0` (11-digit); formats into standard **`+91XXXXXXXXXX`**. | Must result in a valid 10-digit Indian mobile number starting with `6`, `7`, `8`, or `9`. | `INVALID_CONTACT` |
| **`city`** | No | Strips whitespace, collapses spaces, converts to **Title Case**. | Defaults to **`Unknown`** if blank. | *(Never fails)* |

### Real Before vs. After Cleaning Examples

| Field | Messy Raw Input | Cleaned Golden Record Output |
| :--- | :--- | :--- |
| **Company Name** | `  bharat   tech  solutions ` | `Bharat Tech Solutions` |
| **Company Name** | `  malabar   mechatronics  llp ` | `Malabar Mechatronics Llp` |
| **GSTIN** | `27aabcb2468p1z9` | `27AABCB2468P1Z9` |
| **PAN** | `aabcb2468p` | `AABCB2468P` |
| **Email** | `SUPPORT@BHARATTECH.IN` | `support@bharattech.in` |
| **Phone (with +91 & dash)** | `+91 98200-54321` | `+919820054321` |
| **Phone (with leading 0)** | `098470-66554` | `+919847066554` |
| **Phone (with 91 prefix)** | `919444011223` | `+919444011223` |
| **City (blank)** | *(empty)* | `Unknown` |
| **City (extra spaces/lowercase)** | `  chennai ` | `Chennai` |

---

## Deduplication & Rejection Reason Codes

### Exact Deduplication (Within-Batch & Cross-Batch)

- For every valid row, Lambda computes **`vendor_hash = SHA-256(normalized_gstin)`**.
- It checks both an in-memory set (`seen_in_batch`) and **Amazon DynamoDB (`golden-vendor-records`)**.
- If the hash already exists—even if the company name or city was typed differently in a later upload (e.g., `Bharat Tech Ltd` vs. `Bharat Tech Solutions`)—the row is blocked and quarantined as **`DUPLICATE_EXACT`**.

### Quarantine `rejection_reason` Reference

Rejected rows are written to `quarantine_<filename>.csv` with all original columns intact plus an appended `rejection_reason` column. Multiple failures on the same row are semicolon-joined (e.g., `INVALID_GSTIN;INVALID_PAN;INVALID_CONTACT`):

| Code | Meaning |
| :--- | :--- |
| `MISSING_VENDOR_NAME` | Vendor name cell is blank or whitespace-only. |
| `INVALID_GSTIN` | Fails 15-character Indian GSTIN structural regex (e.g., missing `Z` in position 14). |
| `INVALID_PAN` | Fails 10-character Indian PAN structural regex. |
| `GSTIN_PAN_MISMATCH` | Both GSTIN and PAN have valid formats individually, but `gstin[2:12] != pan`. |
| `INVALID_CONTACT` | Email format is invalid/missing, or phone number is not a valid 10-digit Indian mobile number (`6–9`). |
| `DUPLICATE_EXACT` | SHA-256 hash of `gstin` already exists in the current CSV batch or in DynamoDB. |

---

## AWS Services & Resource Inventory (`ap-south-1`)

| Layer | AWS Service | Resource Name | Configuration & Purpose |
| :--- | :--- | :--- | :--- |
| **Ingestion** | Amazon S3 | `mdm-raw-vendor-uploads-<id>` | Private landing zone (`Block All Public Access` ON). Triggers Lambda on `s3:ObjectCreated:*` with `.csv` suffix. |
| **Compute** | AWS Lambda | `master-data-cleanser` | Python 3.12 (`boto3`, `csv`, `re`, `hashlib`, `json`), 30s timeout, ephemeral `/tmp/` CSV processing. |
| **State / Dedup** | Amazon DynamoDB | `golden-vendor-records` | **On-demand** capacity mode. Partition key: `vendor_hash (String)`. Stores verified Golden Records + timestamps. |
| **Clean Vault** | Amazon S3 | `mdm-clean-golden-records-<id>` | Private bucket with **S3 Bucket Versioning enabled** for historical auditability. Stores `clean_<filename>.csv`. |
| **Quarantine Vault** | Amazon S3 | `mdm-quarantine-review-<id>` | Private bucket isolating rejected rows in `quarantine_<filename>.csv`. |
| **Alerting** | Amazon SNS | `mdm-data-quality-alerts` | Standard Pub/Sub topic dispatching real-time email summaries when quarantined rows > 0. |
| **Security** | AWS IAM | `mdm-cleanser-lambda-role` | Least-privilege execution role with scoped inline policy (zero hardcoded AWS access keys). |
| **Observability** | Amazon CloudWatch | `/aws/lambda/master-data-cleanser` | Structured JSON execution logs (`source_file`, `total_rows`, `clean_count`, `quarantined_count`). |

---

## End-to-End Test Results

The live pipeline was verified across two synthetic Indian B2B vendor batches (**14 total rows → 5 clean Golden Records persisted, 9 invalid/duplicate rows quarantined**):

| Batch | Input File | Total | Clean | Quarantined | Scenarios Verified |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Batch 1** | `test_vendors.csv` | 6 | 2 | 4 | Valid insert, in-batch `DUPLICATE_EXACT`, `INVALID_PAN`, `GSTIN_PAN_MISMATCH`, `INVALID_CONTACT`, messy whitespace/case/phone normalization + blank city → `Unknown`. |
| **Batch 2** | `test_vendors_batch2.csv` | 8 | 3 | 5 | Cross-batch `DUPLICATE_EXACT` caught via DynamoDB (`Bharat Tech Ltd` matching Batch 1's GSTIN), `0`/`91` phone prefixes, `MISSING_VENDOR_NAME`, `INVALID_GSTIN`, phone starting with `5`, and multi-error joining (`INVALID_GSTIN;INVALID_PAN;INVALID_CONTACT`). |
| **Total** | **2 Batches** | **14** | **5** | **9** | **100% pass across S3, Lambda, DynamoDB, SNS, and CloudWatch.** |

---

## Proof of Execution (Screenshots)

### Lambda S3 Trigger Configuration (`.csv` Suffix, Raw Bucket Only)
![Lambda S3 Trigger](docs/lambda_s3_trigger.png)

### CloudWatch Structured JSON Execution Log
![CloudWatch Logs](docs/cloudwatch_logs.png)

### DynamoDB (`golden-vendor-records` — Verified Items & On-demand Mode)
![DynamoDB Items](docs/dynamodb_items.png)

### Real-Time Amazon SNS Quarantine Email Alert
![SNS Alert Email](docs/sns_alert_email.png)

---

## Quick Deployment Guide

1. **Create 3 Private S3 Buckets** in the same AWS Region (e.g., `ap-south-1`), with **Block All Public Access** enabled on all three and **Bucket Versioning** enabled on `mdm-clean-golden-records-<id>`.
2. **Create DynamoDB Table** named `golden-vendor-records` with Partition Key `vendor_hash` (`String`) and **On-demand** capacity mode.
3. **Create SNS Topic** named `mdm-data-quality-alerts` (`Standard`), subscribe your email, and confirm the subscription link.
4. **Create IAM Role** (`mdm-cleanser-lambda-role`) for Lambda with `AWSLambdaBasicExecutionRole` plus the scoped inline policy in `iam/iam_policy_example.json`.
5. **Deploy Lambda Function** (`master-data-cleanser`, Python 3.12, 30s timeout) using `src/lambda_function.py` and set these 4 environment variables:
   - `CLEAN_BUCKET` = `mdm-clean-golden-records-<id>`
   - `QUARANTINE_BUCKET` = `mdm-quarantine-review-<id>`
   - `DDB_TABLE` = `golden-vendor-records`
   - `SNS_TOPIC_ARN` = `arn:aws:sns:<region>:<account-id>:mdm-data-quality-alerts`
6. **Attach S3 Trigger** on **`mdm-raw-vendor-uploads-<id>` only** (`s3:ObjectCreated:*`, suffix `.csv`).

---

## Security, Governance & FinOps Highlights

- **Zero Recursive Loops:** S3 Event Notifications are attached strictly to the raw landing bucket; clean and quarantine outputs write to separate buckets.
- **Least-Privilege IAM:** Lambda only has `s3:GetObject` on the raw bucket, `s3:PutObject` on the two output buckets, `dynamodb:GetItem`/`PutItem` on one table, and `sns:Publish` on one topic.
- **Zero Idle Compute Cost (FinOps):** 100% pay-per-use serverless execution—no idle EC2 or RDS instances.

---

## Repository Structure

```text
aws-serverless-mdm-cleanser/
├── src/
│   └── lambda_function.py          # Main Python 3.12 AWS Lambda handler
├── iam/
│   └── iam_policy_example.json     # Least-privilege IAM policy template
├── sample_data/
│   ├── test_vendors.csv            # Batch 1 raw input (6 rows)
│   ├── clean_test_vendors.csv      # Batch 1 clean output (2 rows)
│   ├── quarantine_test_vendors.csv # Batch 1 quarantined output (4 rows)
│   └── test_vendors_batch2.csv     # Batch 2 cross-batch dedup test (8 rows)
├── docs/
│   ├── architecture_diagram.png    # System architecture diagram
│   ├── lambda_s3_trigger.png       # S3 trigger configuration screenshot
│   ├── cloudwatch_logs.png         # CloudWatch JSON log screenshot
│   ├── dynamodb_items.png          # DynamoDB verified records screenshot
│   └── sns_alert_email.png         # SNS quarantine alert email screenshot
└── README.md
```

---

## Known Limitations & Planned Roadmap (Phase 1B)

- **Phase 1B (Planned):** AI-assisted fuzzy company-name duplicate detection using **Amazon Bedrock (`amazon.nova-micro-v1:0`)** with a fail-fast Python pre-filter to catch near-duplicates across different GSTINs (e.g., *"Wipro Tech Ltd"* vs. *"Wipro Technologies Limited"*).
- **GSTIN Check Digit & State Code:** Current regex validates 15-character structure and PAN cross-match, not the 15th-character mod-36 check digit or live GST portal status.
- **Enterprise Scale Fuzzy Matching:** Replace full table scans with blocking-key DynamoDB GSIs or vector embeddings in Amazon OpenSearch for 100k+ vendor tables.

---

## Author

**Roshan Sharma**  
B.Tech. Robotics Engineering, Garden City University, Bengaluru  
[GitHub](https://github.com/Rosh264) | [LinkedIn](https://linkedin.com/in/roshan-sharma-rosh)