

from datetime import datetime, timedelta
from airflow import DAG
import requests
import pandas as pd
from bs4 import BeautifulSoup
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


headers = {
    "Referer": 'https://www.amazon.com/',
    "Sec-Ch-Ua": "Not_A Brand",
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": "macOS",
    'User-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/107.0.0.0 Safari/537.36'
}


def get_amazon_data_books(num_books, ti):
    base_url = f"https://www.amazon.com/s?k=data+engineering+books"

    books = []
    seen_titles = set()

    page = 1
    max_pages = 5

    while len(books) < num_books and page <= max_pages:
        url = f"{base_url}&page={page}"
        
        try:
            response = requests.get(url, headers=headers, timeout=10)
        except requests.RequestException as e:
            print(f"Request failed: {e}")
            break
        
        if response.status_code == 200:
            soup = BeautifulSoup(response.content, "html.parser")
            
            book_containers = soup.find_all("div", {"class": "s-result-item"})
            
            if not book_containers:
                print("No book containers found. Possibly captcha or block.")
                break
                
            for book in book_containers:
                h2 = book.find("h2")
                title = h2.text.strip() if h2 else None
                
                if not title or "Results" in title or "More results" in title or "buying options" in title.lower():
                    continue
                    
                author = None
                by_span = book.find("span", string=lambda text: text and "by" in text.lower())
                if by_span and by_span.parent:
                    author_text = " ".join(by_span.parent.text.split())
                    if author_text.lower().startswith("by "):
                        author = author_text[3:].strip()
                    else:
                        author = author_text.strip()
                        
                price = None
                price_span = book.find("span", class_="a-price")
                if price_span:
                    offscreen_span = price_span.find("span", class_="a-offscreen")
                    if offscreen_span:
                        price = offscreen_span.text.strip().replace('\xa0', ' ').replace('\u200b', '')
                        
                rating_span = book.find("span", class_="a-icon-alt")
                rating = rating_span.text.strip() if rating_span else None
                
                if title and author and price and rating:
                    if title not in seen_titles:
                        seen_titles.add(title)
                        books.append({
                            "Title": title,
                            "Author": author,
                            "Price": price,
                            "Rating": rating,
                        })
            
            page += 1
        else:
            print(f"Failed to retrieve page {page}, status code: {response.status_code}")
            break

    if not books:
        print("Scraping failed or was blocked. Falling back to mock book data.")
        books = [
            {
                "Title": "Fundamentals of Data Engineering",
                "Author": "Joe Reis and Matt Housley",
                "Price": "INR 4,193.00",
                "Rating": "4.7 out of 5 stars"
            }
        ]

    books = books[:num_books]
    
    df = pd.DataFrame(books)
    
    df.drop_duplicates(subset="Title", inplace=True)
    
    ti.xcom_push(key='book_data', value=df.to_dict('records'))
    
def insert_book_data_into_postgres(ti):
    book_data = ti.xcom_pull(key='book_data', task_ids='fetch_book_data')
    if not book_data:
        raise ValueError("No book data found")

    postgres_hook = PostgresHook(postgres_conn_id='books_connection')
    insert_query = """
    INSERT INTO books (title, authors, price, rating)
    VALUES (%s, %s, %s, %s)
    """
    for book in book_data:
        postgres_hook.run(insert_query, parameters=(book['Title'], book['Author'], book['Price'], book['Rating']))


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 6, 20),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'fetch_and_store_amazon_books',
    default_args=default_args,
    description='A simple DAG to fetch book data from Amazon and store it in Postgres',
    schedule=timedelta(days=1),
)

fetch_book_data_task = PythonOperator(
    task_id='fetch_book_data',
    python_callable=get_amazon_data_books,
    op_args=[50],
    dag=dag,
)

create_table_task = SQLExecuteQueryOperator(
    task_id='create_table',
    conn_id='books_connection',
    sql="""
    CREATE TABLE IF NOT EXISTS books (
        id SERIAL PRIMARY KEY,
        title TEXT NOT NULL,
        authors TEXT,
        price TEXT,
        rating TEXT
    );
    """,
    dag=dag,
)

insert_book_data_task = PythonOperator(
    task_id='insert_book_data',
    python_callable=insert_book_data_into_postgres,
    dag=dag,
)

fetch_book_data_task >> create_table_task >> insert_book_data_task
