import re

with open('/opt/airflow/dags/dag_daily_batch_pipeline.py', 'r') as f:
    content = f.read()

# Replace the check_bronze_data_exists function body
old = '    import subprocess\n    result = subprocess.run(\n        ["hdfs", "dfs", "-test", "-d",\n         f"/data/bronze/orders_raw/event_date={processing_date}"],\n        capture_output=True,\n    )\n\n    if result.returncode == 0:\n        logger.info("Bronze data found for date=%s \u2014 proceeding", processing_date)\n        return "run_bronze_to_silver"\n    else:\n        logger.warning("No Bronze data for date=%s \u2014 skipping batch", processing_date)\n        return "no_data_alert"'

new = '    import urllib.request\n    try:\n        url = f"http://namenode:9870/webhdfs/v1/data/bronze/orders_raw/event_date={processing_date}?op=GETFILESTATUS"\n        urllib.request.urlopen(url, timeout=10)\n        logger.info("Bronze data found for date=%s - proceeding", processing_date)\n        return "run_bronze_to_silver"\n    except Exception:\n        logger.warning("No Bronze data for date=%s - skipping", processing_date)\n        return "no_data_alert"'

if old in content:
    content = content.replace(old, new)
    print("Replaced via exact match")
else:
    # Fallback: use regex to replace the function body
    pattern = r'(def check_bronze_data_exists\(.*?\*\*context\) -> str:.*?""".*?""")(.*?)(return "no_data_alert")'
    replacement = r'\1\n    import urllib.request\n    try:\n        processing_date = context["ti"].xcom_pull(key="processing_date", task_ids="get_processing_date")\n        url = f"http://namenode:9870/webhdfs/v1/data/bronze/orders_raw/event_date={processing_date}?op=GETFILESTATUS"\n        urllib.request.urlopen(url, timeout=10)\n        logger.info("Bronze data found - proceeding")\n        return "run_bronze_to_silver"\n    except Exception:\n        logger.warning("No Bronze data - skipping")\n        return "no_data_alert"'
    content = re.sub(pattern, replacement, content, flags=re.DOTALL)
    print("Replaced via regex fallback")

with open('/opt/airflow/dags/dag_daily_batch_pipeline.py', 'w') as f:
    f.write(content)

# Verify the fix
if 'urllib.request' in content:
    print("SUCCESS: urllib.request found in DAG")
else:
    print("WARNING: Fix may not have applied correctly")
