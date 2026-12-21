# A, once: lets the app keep the files in our S3 bucket while Spark runs on Databricks.
# Makes the IAM user cloud-spark-app that can only read/write this one bucket, makes its access key,
# and adds CSS_STORAGE=s3 + the key to $HOME\cloud-spark-dbx-env.ps1 and $HOME\cloud-spark-streamlit-secrets.toml
# run it from the repo folder after:  . $HOME\cloud-spark-dbx-env.ps1
$ErrorActionPreference = "Stop"
if ($env:CSS_BUCKET) { $Bucket = $env:CSS_BUCKET } else { $Bucket = "cloud-spark-iugaza-2026" }
$User = "cloud-spark-app"
if (-not $env:CSS_DBX_TOKEN) { throw "run  . `$HOME\cloud-spark-dbx-env.ps1  first" }

function Check($what) {
    if ($LASTEXITCODE -ne 0) { throw "FAILED: $what (see the AWS error above)" }
    Write-Host "OK: $what" -ForegroundColor Green
}

aws s3api head-bucket --bucket $Bucket
Check "bucket $Bucket is there"

$old = $ErrorActionPreference
$ErrorActionPreference = "Continue"
aws iam get-user --user-name $User *> $null
$found = ($LASTEXITCODE -eq 0)
$ErrorActionPreference = $old
if ($found) {
    Write-Host "User $User already exists, skipping"
} else {
    aws iam create-user --user-name $User | Out-Null
    Check "create IAM user $User"
}

# only this bucket, nothing else in the account
$policy = @"
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": "arn:aws:s3:::$Bucket"},
    {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], "Resource": "arn:aws:s3:::$Bucket/*"}
  ]
}
"@
$policyFile = Join-Path $env:TEMP "cloud-spark-app-s3-policy.json"
[System.IO.File]::WriteAllText($policyFile, $policy)
aws iam put-user-policy --user-name $User --policy-name cloud-spark-s3 --policy-document "file://$policyFile"
Check "give $User access to $Bucket only"

# an IAM user can have 2 keys; running this again makes a new one (delete old ones in the IAM console)
$key = aws iam create-access-key --user-name $User --output json | ConvertFrom-Json
Check "create an access key for $User"

$env:CSS_STORAGE = "s3"
$env:CSS_BUCKET = $Bucket
$env:CSS_AWS_ACCESS_KEY_ID = $key.AccessKey.AccessKeyId
$env:CSS_AWS_SECRET_ACCESS_KEY = $key.AccessKey.SecretAccessKey
uv run python infra/databricks_setup.py --settings
Check "write the settings files with the S3 key"
Write-Host "Done. New keys take about 10 seconds to work. Next: uv run python infra/databricks_setup.py --test" -ForegroundColor Green
