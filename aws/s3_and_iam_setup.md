# AWS S3 & IAM Least-Privilege Setup for `PAYMENT_LEDGER_DB`

This guide configures the raw landing bucket in AWS S3 and the Snowflake Storage Integration (`S3_PAYMENT_LEDGER_INT`) for `PAYMENT_LEDGER_DB`.

Replace placeholders:
- `<AWS_ACCOUNT_ID>`: Your 12-digit AWS account ID
- `<S3_BUCKET>`: Your bucket name (matches `S3_BUCKET` in `.env`, e.g. `payment-ledger-raw-dev`)
- `<ETL_UPLOADER_ROLE>`: IAM role/user used by `scripts/export_and_upload_s3.py`
- `<SNOWFLAKE_READ_ROLE>`: IAM role assumed by Snowflake Storage Integration

---

## 1. Create the S3 Bucket (Private + Encrypted)

```bash
aws s3api create-bucket \
  --bucket <S3_BUCKET> \
  --region us-east-1

aws s3api put-public-access-block \
  --bucket <S3_BUCKET> \
  --public-access-block-configuration \
    "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

aws s3api put-bucket-encryption \
  --bucket <S3_BUCKET> \
  --server-side-encryption-configuration \
    '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
```

---

## 2. Least-Privilege S3 Bucket Policy (`raw/*` Scoped + TLS Enforced)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DenyInsecureTransport",
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:*",
      "Resource": [
        "arn:aws:s3:::<S3_BUCKET>",
        "arn:aws:s3:::<S3_BUCKET>/*"
      ],
      "Condition": {
        "Bool": {
          "aws:SecureTransport": "false"
        }
      }
    },
    {
      "Sid": "AllowEtlUploaderListRawPrefix",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<ETL_UPLOADER_ROLE>"
      },
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::<S3_BUCKET>",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw",
            "raw/*"
          ]
        }
      }
    },
    {
      "Sid": "AllowEtlUploaderPutAndHeadRawObjects",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<ETL_UPLOADER_ROLE>"
      },
      "Action": [
        "s3:PutObject",
        "s3:GetObject"
      ],
      "Resource": "arn:aws:s3:::<S3_BUCKET>/raw/*"
    },
    {
      "Sid": "AllowSnowflakeReadOnlyListRawPrefix",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<SNOWFLAKE_READ_ROLE>"
      },
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::<S3_BUCKET>",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw",
            "raw/*"
          ]
        }
      }
    },
    {
      "Sid": "AllowSnowflakeReadOnlyGetRawObjects",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<SNOWFLAKE_READ_ROLE>"
      },
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion"
      ],
      "Resource": "arn:aws:s3:::<S3_BUCKET>/raw/*"
    }
  ]
}
```

---

## 3. IAM Policy for `<SNOWFLAKE_READ_ROLE>`

Attach this inline policy to `<SNOWFLAKE_READ_ROLE>` (initially trust your own AWS account, then update the trust policy in Step 5):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion"
      ],
      "Resource": "arn:aws:s3:::<S3_BUCKET>/raw/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::<S3_BUCKET>",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw/*"
          ]
        }
      }
    }
  ]
}
```

---

## 4. Snowflake Storage Integration & External Stage (`PAYMENT_LEDGER_DB`)

Run as `ACCOUNTADMIN` (or role with `CREATE INTEGRATION` privilege):

```sql
CREATE DATABASE IF NOT EXISTS PAYMENT_LEDGER_DB;
CREATE SCHEMA IF NOT EXISTS PAYMENT_LEDGER_DB.RAW;

CREATE OR REPLACE STORAGE INTEGRATION S3_PAYMENT_LEDGER_INT
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<AWS_ACCOUNT_ID>:role/<SNOWFLAKE_READ_ROLE>'
    STORAGE_ALLOWED_LOCATIONS = ('s3://<S3_BUCKET>/raw/');

-- Retrieve STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID
DESC INTEGRATION S3_PAYMENT_LEDGER_INT;
```

---

## 5. Update IAM Role Trust Policy with Snowflake Identity

Using the `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` values from `DESC INTEGRATION S3_PAYMENT_LEDGER_INT`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "<STORAGE_AWS_IAM_USER_ARN>"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "<STORAGE_AWS_EXTERNAL_ID>"
        }
      }
    }
  ]
}
```

---

## 6. Create File Format & External Stage in `PAYMENT_LEDGER_DB.RAW`

```sql
USE DATABASE PAYMENT_LEDGER_DB;
USE SCHEMA RAW;

CREATE OR REPLACE FILE FORMAT CSV_LEDGER_FMT
    TYPE = CSV
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('', 'NULL')
    TRIM_SPACE = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE;

CREATE OR REPLACE STAGE S3_RAW_STAGE
    STORAGE_INTEGRATION = S3_PAYMENT_LEDGER_INT
    URL = 's3://<S3_BUCKET>/raw/'
    FILE_FORMAT = CSV_LEDGER_FMT;

-- Verify connectivity after uploading with scripts/export_and_upload_s3.py
LIST @PAYMENT_LEDGER_DB.RAW.S3_RAW_STAGE;
```
