from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime
import pandas as pd
import clickhouse_connect

def get_client():
    return clickhouse_connect.get_client(
        host='localhost',
        port=8123,
        username='default',
        password='abc123'
    )
    
# load_customers   
def load_customers():

    client = get_client()

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_customers_dataset.csv'
    )

    client.insert(
        'bronze.customers',
        df.values.tolist(),
        column_names=df.columns.tolist()
    )
    
    
# load_orders
def load_orders():

    client = get_client()

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_orders_dataset.csv',
        dtype=str
    )

    df = df.fillna('')

    client.insert(
        'bronze.orders',
        df.values.tolist(),
        column_names=df.columns.tolist()
    )
    

#load_order_items
def load_order_items():

    client = get_client()

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_order_items_dataset.csv'
    )

    df['shipping_limit_date'] = pd.to_datetime(
        df['shipping_limit_date'],
        errors='coerce'
    )

    df = df.where(pd.notnull(df), None)

    client.insert(
        'bronze.order_items',
        df.values.tolist(),
        column_names=df.columns.tolist()
    )
    
    
#load_payments
def load_payments():

    client = get_client()

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_order_payments_dataset.csv'
    )

    client.insert(
        'bronze.payments',
        df.values.tolist(),
        column_names=df.columns.tolist()
    )
    
 
 #load_products 
def load_products():

    client = get_client()

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_products_dataset.csv'
    )

    # Convert NaN values to None
    df = df.where(pd.notnull(df), None)

    client.insert(
        'bronze.products',
        df.values.tolist(),
        column_names=df.columns.tolist()
    )
        
    
#load_reviews
def load_reviews():

    client = get_client()

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_order_reviews_dataset.csv',
        dtype=str
    )

    df = df.fillna('')

    client.insert(
        table='bronze.reviews',
        data=df.values.tolist(),
        column_names=df.columns.tolist()
    )
    
#load_sellers
def load_sellers():

    client = clickhouse_connect.get_client(
        host='localhost',
        port=8123,
        username='default',
        password='abc123'
    )

    df = pd.read_csv(
        '/home/user/Desktop/clickhouse_olap_project/data/olist_sellers_dataset.csv'
    )

    client.insert(
        'bronze.sellers',
        df.values.tolist(),
        column_names=df.columns.tolist()
    )
    
with DAG(
    dag_id='ecommerce_pipeline',
    start_date=datetime(2025,1,1),
    schedule='@daily',
    catchup=False,
    tags=['ecommerce']
) as dag:
    
    customers_task = PythonOperator(
        task_id='load_customers',
        python_callable=load_customers
    )

    orders_task = PythonOperator(
        task_id='load_orders',
        python_callable=load_orders
    )

    order_items_task = PythonOperator(
        task_id='load_order_items',
        python_callable=load_order_items
    )

    products_task = PythonOperator(
        task_id='load_products',
        python_callable=load_products
    )

    payments_task = PythonOperator(
        task_id='load_payments',
        python_callable=load_payments
    )

    reviews_task = PythonOperator(
        task_id='load_reviews',
        python_callable=load_reviews
    )

    sellers_task = PythonOperator(
        task_id='load_sellers',
        python_callable=load_sellers
    )
    
    
    #Silver
    silver_task = BashOperator(
        task_id='run_dbt_silver',
        bash_command="""
        . /home/user/Desktop/clickhouse_olap_project/clickhouse/bin/activate &&
        cd /home/user/Desktop/clickhouse_olap_project/dbt/ecommerce &&
        dbt run --select silver
        """
    )        

    #gold
    gold_task = BashOperator(
        task_id='run_dbt_gold',
        bash_command="""
        . /home/user/Desktop/clickhouse_olap_project/clickhouse/bin/activate &&
        cd /home/user/Desktop/clickhouse_olap_project/dbt/ecommerce &&
        dbt run --select gold
        """
    )
    
    
    #marts_task
    marts_task = BashOperator(
        task_id='run_dbt_marts',
        bash_command="""
        . /home/user/Desktop/clickhouse_olap_project/clickhouse/bin/activate &&
        cd /home/user/Desktop/clickhouse_olap_project/dbt/ecommerce &&
        dbt run --select marts
        """
    )
    
    (
        customers_task
        >> orders_task
        >> order_items_task
        >> products_task
        >> payments_task
        >> reviews_task
        >> sellers_task
        >> silver_task
        >> gold_task
        >> marts_task
    )