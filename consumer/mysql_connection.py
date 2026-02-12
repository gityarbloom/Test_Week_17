from dotenv import load_dotenv
import pymysql
import os

load_dotenv()

sql_host = os.getenv("SQL_HOST")
sql_user = os.getenv("SQL_USER")
sql_host = os.getenv("SQL_PASSWORD")
db_name = "orders-and-costumers-db"

_conn = None
def mysqlconnect():
    global _conn
    if _conn is None:
        _conn = pymysql.connect(sql_user, sql_host, sql_host)
    return _conn

def create_db():
    conn = mysqlconnect()
    cur = conn.cursor()
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {db_name}")
    conn.commit()

def create_table(table_name, settings):
    conn = mysqlconnect()
    cur = conn.cursor()
    create_db()
    cur.execute(f"""CREATE TABLE IF NOT EXISTS {table_name}{settings}""")
    conn.commit()


def insert_into(table_name, *columns, fields):
    conn = mysqlconnect()
    cur = conn.cursor()
    sql_query = f"""
    INSERT INTO {table_name} ({columns})
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    values = (value for value in fields)
    cur.execute(sql_query, values)
    conn.commit()



def select_all():
    conn = mysqlconnect()
    cur = conn.cursor()
    cur.execute(f"select * from {table}")
    output = cur.fetchall()
    return output


def close_connection():
    conn = mysqlconnect()
    conn.close()
    conn = None