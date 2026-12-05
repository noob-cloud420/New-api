import os
import duckdb
from fastapi import FastAPI, HTTPException, Query
from contextlib import asynccontextmanager
import threading
import queue

# Hugging Face Glob Pattern
DATASET_GLOB = "hf://datasets/avezattar/1CMR-compact/*.parquet"

# Thread-safe connection pool
connection_pool = queue.Queue(maxsize=3)

def init_db():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET enable_http_metadata_cache=true;")
    con.execute("SET enable_object_cache=true;")
    con.execute("SET memory_limit='400MB';") 
    con.execute("SET threads=1;") 
    con.execute(f"CREATE OR REPLACE VIEW icmr AS SELECT * FROM read_parquet('{DATASET_GLOB}')")
    return con

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("DuckDB setup ho raha hai...", flush=True)
    # Pool mein 3 connections daal rahe hain
    for _ in range(3):
        connection_pool.put(init_db())
    print("Database Ready! API online.", flush=True)
    yield
    # App band hote waqt sab connections close karein
    while not connection_pool.empty():
        con = connection_pool.get()
        con.close()

app = FastAPI(title="1CMR API", lifespan=lifespan)

COLUMNS = [
    "name", "fathersName", "phoneNumber", "otherNumber", "passportNumber", 
    "aadharNumber", "age", "gender", "address", "district", "pincode", "state", "town"
]

def fetch_data(sql, params):
    # Pool se ek connection nikaalo
    try:
        con = connection_pool.get(timeout=10) # 10 sec wait karega agar busy hai
    except queue.Empty:
        raise HTTPException(status_code=503, detail="Server busy. Thodi der baad try karein.")

    try:
        result = con.execute(sql, params).fetchall()
        if not result:
            return {"status": "not_found", "message": "Koi record nahi mila."}
        
        records = [dict(zip(COLUMNS, row)) for row in result]
        return {"status": "success", "count": len(records), "data": records}
    except Exception as e:
        print(f"Error: {e}", flush=True)
        raise HTTPException(status_code=500, detail=f"Query error: {str(e)}")
    finally:
        # Kaam khatam hone par connection wapas pool mein daal do
        connection_pool.put(con)

@app.get("/")
def home():
    return {
        "message": "API online.",
        "endpoints": [
            "/search/name?query=...",
            "/search/mobile?query=...",
            "/search/aadhar?query=...",
            "/search/passport?query=..."
        ]
    }

@app.get("/search/name")
def search_name(query: str = Query(..., description="Name ya Father's Name")):
    sql = "SELECT * FROM icmr WHERE LOWER(name) LIKE ? OR LOWER(fathersName) LIKE ? LIMIT 10"
    params = [f"%{query.lower()}%", f"%{query.lower()}%"]
    return fetch_data(sql, params)

@app.get("/search/mobile")
def search_mobile(query: str = Query(..., description="10 digit mobile number")):
    clean = "".join(filter(str.isdigit, query))
    sql = "SELECT * FROM icmr WHERE phoneNumber = ? OR otherNumber = ? LIMIT 10"
    params = [clean, clean]
    return fetch_data(sql, params)

@app.get("/search/aadhar")
def search_aadhar(query: str = Query(..., description="12 digit aadhar number")):
    clean = "".join(filter(str.isdigit, query))
    sql = "SELECT * FROM icmr WHERE aadharNumber = ? LIMIT 10" 
    params = [clean]
    return fetch_data(sql, params)

@app.get("/search/passport")
def search_passport(query: str = Query(..., description="Passport Number")):
    sql = "SELECT * FROM icmr WHERE passportNumber = ? LIMIT 10"
    params = [query.upper()]
    return fetch_data(sql, params)

@app.get("/schema")
def get_schema():
    try:
        con = connection_pool.get(timeout=5)
        res = con.execute("DESCRIBE SELECT * FROM icmr LIMIT 1").fetchall()
        columns = [{"name": row[0], "type": row[1]} for row in res]
        return {"status": "success", "columns": columns}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        if 'con' in locals():
            connection_pool.put(con)
