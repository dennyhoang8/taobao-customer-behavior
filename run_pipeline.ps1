param(
    [string]$SubnetId = "subnet-0290c96fa090f45fe"
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$Region = "us-east-1"
$ClusterId = $null
$env:AWS_PAGER = ""

function Invoke-Aws {
    $Result = & aws @args
    if ($LASTEXITCODE -ne 0) {
        throw "AWS command failed: $args"
    }
    return $Result
}

function Invoke-Python {
    & py @args
    if ($LASTEXITCODE -ne 0) {
        throw "Python command failed: $args"
    }
}

function Run-SparkStep {
    param($Name, $Script)

    $StepId = Invoke-Aws emr add-steps `
        --cluster-id $ClusterId `
        --steps "Type=Spark,Name=$Name,ActionOnFailure=CANCEL_AND_WAIT,Args=[--deploy-mode,cluster,s3://$Bucket/scripts/$Script,$Bucket]" `
        --region $Region `
        --query "StepIds[0]" --output text

    Write-Host "Started $Name : $StepId"

    do {
        Start-Sleep -Seconds 30

        $State = Invoke-Aws emr describe-step `
            --cluster-id $ClusterId `
            --step-id $StepId `
            --region $Region `
            --query "Step.Status.State" --output text

        Write-Host "$Name : $State"
    } while ($State -in @("PENDING","RUNNING","CANCEL_PENDING"))

    if ($State -ne "COMPLETED") {
        throw "$Name failed: $State"
    }
}

try {
    Write-Host "=== 1. AWS AUTHENTICATION ==="

    $AccountId = Invoke-Aws sts get-caller-identity `
        --query Account --output text

    $Bucket = "taobao-dle-$AccountId"

    Write-Host "=== 2. DATA COLLECTION ==="

    Invoke-Python collection/download_data.py

    Write-Host "=== 3. S3 STORAGE ==="

    $Buckets = Invoke-Aws s3api list-buckets `
        --query "Buckets[].Name" --output text

    if (($Buckets -split "\s+") -notcontains $Bucket) {
        Invoke-Aws s3 mb "s3://$Bucket" --region $Region
    }

    Invoke-Python collection/upload_to_s3.py

    Invoke-Aws s3 cp preparation/clean_data.py `
        "s3://$Bucket/scripts/clean_data.py"

    Invoke-Aws s3 cp analysis/customer_analysis.py `
        "s3://$Bucket/scripts/customer_analysis.py"

    Write-Host "=== 4. CREATE EMR CLUSTER ==="

    $ClusterId = Invoke-Aws emr create-cluster `
        --name "Taobao-Data-Lake-Engineering" `
        --release-label emr-7.5.0 `
        --applications Name=Spark `
        --service-role EMR_DefaultRole `
        --ec2-attributes "InstanceProfile=EMR_EC2_DefaultRole,SubnetId=$SubnetId" `
        --instance-groups `
        "InstanceGroupType=MASTER,InstanceType=m5.xlarge,InstanceCount=1" `
        "InstanceGroupType=CORE,InstanceType=m5.xlarge,InstanceCount=2" `
        --log-uri "s3://$Bucket/logs/" `
        --auto-termination-policy IdleTimeout=3600 `
        --region $Region `
        --query ClusterId --output text

    Write-Host "Cluster: $ClusterId"

    Invoke-Aws emr wait cluster-running `
        --cluster-id $ClusterId --region $Region

    Write-Host "=== 5. DATA PREPARATION ==="

    Run-SparkStep "Taobao-Data-Preparation" "clean_data.py"

    Write-Host "=== 6. CUSTOMER ANALYSIS ==="

    Run-SparkStep "Taobao-Customer-Analysis" "customer_analysis.py"

    Write-Host "=== 7. DOWNLOAD RESULTS ==="

    $Results = @(
        "view_conversion",
        "cart_abandonment",
        "hourly_activity",
        "hourly_conversion",
        "daily_trends",
        "category_opportunities",
        "cart_abandonment_comparison"
    )

    foreach ($Name in $Results) {
        $Folder = "visualizations/results/$Name"

        New-Item -ItemType Directory -Force $Folder | Out-Null

        $Key = Invoke-Aws s3api list-objects-v2 `
            --bucket $Bucket `
            --prefix "analytics/results/$Name/" `
            --query "Contents[?ends_with(Key, '.csv')].Key" `
            --output text

        if (-not $Key -or $Key -eq "None" -or @($Key -split "\s+").Count -ne 1) {
            throw "Expected one CSV for $Name"
        }

        Invoke-Aws s3 cp "s3://$Bucket/$Key" "$Folder/$Name.csv"
    }

    New-Item -ItemType Directory -Force `
        "documentation/data_quality" | Out-Null

    Invoke-Aws s3 cp "s3://$Bucket/analytics/data_quality/" `
        "documentation/data_quality/" `
        --recursive --exclude "*" --include "*.csv"

    Invoke-Aws emr list-steps `
        --cluster-id $ClusterId --region $Region `
        --output json |
        Out-File "documentation/emr_execution.json" -Encoding utf8

    Write-Host "PIPELINE COMPLETED SUCCESSFULLY" -ForegroundColor Green
}
finally {
    if ($ClusterId) {
        Write-Host "=== 8. TERMINATE EMR ==="

        Invoke-Aws emr terminate-clusters `
            --cluster-ids $ClusterId --region $Region

        Invoke-Aws emr wait cluster-terminated `
            --cluster-id $ClusterId --region $Region

        Write-Host "EMR cluster terminated."
    }
}
