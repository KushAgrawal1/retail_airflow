from airflow.decorators import dag, task
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

@dag(
    dag_id="retail_sales_etl",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["retail", "etl", "aws", "sales"],
)
def retail_etl_pipeline():

    @task
    def extract_sales_data():
        """Extract simulated retail sales data"""
        np.random.seed(42)
        dates = pd.date_range(end=datetime.today(), periods=1000, freq='H')
        
        data = {
            'transaction_id': range(1000),
            'timestamp': dates,
            'store_id': np.random.choice(['Store_London', 'Store_Manchester', 'Store_Birmingham'], 1000),
            'product_id': np.random.choice(['P001', 'P002', 'P003', 'P004'], 1000),
            'quantity': np.random.randint(1, 20, 1000),
            'unit_price': np.random.uniform(5.0, 150.0, 1000).round(2),
        }
        
        df = pd.DataFrame(data)
        df['total_amount'] = df['quantity'] * df['unit_price']
        
        print(f"✅ Extracted {len(df)} retail transactions")
        return df

    @task
    def transform_sales(raw_df: pd.DataFrame):
        """Transform using XCom from extract"""
        df = raw_df.copy()
        
        df['date'] = pd.to_datetime(df['timestamp']).dt.date
        df['hour'] = pd.to_datetime(df['timestamp']).dt.hour
        df['day_of_week'] = pd.to_datetime(df['timestamp']).dt.day_name()
        df['price_category'] = pd.cut(df['unit_price'],
                                     bins=[0, 20, 50, 100, 200],
                                     labels=['Low', 'Medium', 'High', 'Premium'])
        
        print(f"✅ Transformed data. Shape: {df.shape}")
        print(f"Total Sales: £{df['total_amount'].sum():.2f}")
        return df

    @task
    def load_to_s3(transformed_df: pd.DataFrame):
        """Load to S3 using XCom"""
        date_str = datetime.utcnow().strftime("%Y-%m-%d_%H%M")
        filename = f"retail_sales_{date_str}.parquet"
        
        local_path = f"/tmp/{filename}"
        transformed_df.to_parquet(local_path, index=False)
        
        s3_hook = S3Hook(aws_conn_id='aws_default')
        s3_key = f"silver/daily/{filename}"
        
        s3_hook.load_file(
            filename=local_path,
            key=s3_key,
            bucket_name="retail-airflow-bucket-kush",  # Your bucket
            replace=True
        )
        
        print(f"✅ Uploaded to s3://retail-airflow-bucket-kush/{s3_key}")
        
        return {
            "s3_key": s3_key,
            "record_count": len(transformed_df),
            "total_sales_gbp": round(float(transformed_df['total_amount'].sum()), 2)
        }

    @task
    def run_glue_crawler():
        """Start existing Glue Crawler"""
        import boto3
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
        
        hook = AwsBaseHook(aws_conn_id='aws_default', client_type='glue')
        client = hook.get_conn()
        
        try:
            client.start_crawler(Name='retail_sales_crawler')
            print("✅ Glue Crawler started successfully")
            return "Crawler started"
        except Exception as e:
            print(f"⚠️ Error starting crawler: {e}")
            return str(e)

    # Define task dependencies
    raw_data = extract_sales_data()
    cleaned_data = transform_sales(raw_data)
    metadata = load_to_s3(cleaned_data)
    glue_task = run_glue_crawler()

    metadata >> glue_task


retail_etl_pipeline()