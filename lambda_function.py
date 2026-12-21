import csv
import hashlib
import json
import os
import re
import urllib.parse
from datetime import datetime, timezone
import boto3

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

CLEAN_BUCKET = os.environ["CLEAN_BUCKET"]
QUARANTINE_BUCKET = os.environ["QUARANTINE_BUCKET"]
DDB_TABLE = os.environ["DDB_TABLE"]
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]

table = dynamodb.Table(DDB_TABLE)

GSTIN_REGEX = re.compile(r"^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1}$")
PAN_REGEX = re.compile(r"^[A-Z]{5}[0-9]{4}[A-Z]{1}$")
EMAIL_REGEX = re.compile(r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$")


def normalize_text(value: str) -> str:
    return " ".join((value or "").strip().split()).title()


def normalize_phone(value: str):
    digits = re.sub(r"\D", "", value or "")
    if len(digits) == 12 and digits.startswith("91"):
        digits = digits[2:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) == 10 and digits[0] in "6789":
        return f"+91{digits}"
    return None


def make_vendor_hash(gstin: str) -> str:
    return hashlib.sha256(gstin.encode("utf-8")).hexdigest()


def lambda_handler(event, context):
    for record in event["Records"]:
        # Stage 1: Ingestion & Parsing
        src_bucket = record["s3"]["bucket"]["name"]
        src_key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        filename = src_key.split("/")[-1]
        local_in = f"/tmp/in_{filename}"

        s3.download_file(src_bucket, src_key, local_in)

        clean_rows = []
        rejected_rows = []
        seen_in_batch = set()
        now_utc = datetime.now(timezone.utc).isoformat()

        with open(local_in, mode="r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            input_fields = list(reader.fieldnames or [])

            for row in reader:
                # Stage 2: Normalization & Regulatory Validation
                reasons = []
                vendor_name = normalize_text(row.get("vendor_name"))
                gstin = re.sub(r"\s+", "", (row.get("gstin") or "").upper())
                pan = re.sub(r"\s+", "", (row.get("pan") or "").upper())
                email = (row.get("email") or "").strip().lower()
                phone = normalize_phone(row.get("phone"))
                city = normalize_text(row.get("city")) or "Unknown"

                if not vendor_name:
                    reasons.append("MISSING_VENDOR_NAME")

                gstin_ok = bool(GSTIN_REGEX.match(gstin))
                pan_ok = bool(PAN_REGEX.match(pan))

                if not gstin_ok:
                    reasons.append("INVALID_GSTIN")
                if not pan_ok:
                    reasons.append("INVALID_PAN")
                if gstin_ok and pan_ok and gstin[2:12] != pan:
                    reasons.append("GSTIN_PAN_MISMATCH")

                if not EMAIL_REGEX.match(email) or not phone:
                    reasons.append("INVALID_CONTACT")

                if reasons:
                    bad_row = dict(row)
                    bad_row["rejection_reason"] = ";".join(reasons)
                    rejected_rows.append(bad_row)
                    continue

                # Stage 3: Exact Deduplication (DynamoDB + current batch)
                vendor_hash = make_vendor_hash(gstin)
                existing = table.get_item(Key={"vendor_hash": vendor_hash})

                if "Item" in existing or vendor_hash in seen_in_batch:
                    bad_row = dict(row)
                    bad_row["rejection_reason"] = "DUPLICATE_EXACT"
                    rejected_rows.append(bad_row)
                    continue

                seen_in_batch.add(vendor_hash)

                # Stage 4a: Persist clean Golden Record in DynamoDB
                item = {
                    "vendor_hash": vendor_hash,
                    "vendor_name": vendor_name,
                    "gstin": gstin,
                    "pan": pan,
                    "email": email,
                    "phone": phone,
                    "city": city,
                    "source_file": src_key,
                    "ingested_at": now_utc,
                    "status": "VERIFIED",
                }
                table.put_item(Item=item)

                clean_rows.append({
                    "vendor_hash": vendor_hash,
                    "vendor_name": vendor_name,
                    "gstin": gstin,
                    "pan": pan,
                    "email": email,
                    "phone": phone,
                    "city": city,
                })

        total = len(clean_rows) + len(rejected_rows)

        # Stage 4b: Write Clean CSV
        if clean_rows:
            clean_key = f"clean_{filename}"
            local_clean = f"/tmp/{clean_key}"
            clean_fields = [
                "vendor_hash",
                "vendor_name",
                "gstin",
                "pan",
                "email",
                "phone",
                "city",
            ]
            with open(local_clean, mode="w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=clean_fields)
                writer.writeheader()
                writer.writerows(clean_rows)
            s3.upload_file(local_clean, CLEAN_BUCKET, clean_key)

        # Stage 4c: Write Quarantine CSV & Dispatch SNS Alert
        if rejected_rows:
            q_key = f"quarantine_{filename}"
            local_q = f"/tmp/{q_key}"
            q_fields = input_fields + ["rejection_reason"]
            with open(local_q, mode="w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=q_fields, extrasaction="ignore")
                writer.writeheader()
                writer.writerows(rejected_rows)
            s3.upload_file(local_q, QUARANTINE_BUCKET, q_key)

            summary = (
                f"Source File: s3://{src_bucket}/{src_key}\n"
                f"Total Rows: {total}\n"
                f"Clean Golden Records: {len(clean_rows)}\n"
                f"Quarantined Rows: {len(rejected_rows)}\n"
                f"Quarantine Output: s3://{QUARANTINE_BUCKET}/{q_key}\n"
            )
            sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"MDM Alert: {len(rejected_rows)} rows quarantined ({filename})",
                Message=summary,
            )

        # Structured CloudWatch log entry
        print(json.dumps({
            "source_file": src_key,
            "total_rows": total,
            "clean_count": len(clean_rows),
            "quarantined_count": len(rejected_rows),
        }))

    return {"statusCode": 200, "body": "OK"}
