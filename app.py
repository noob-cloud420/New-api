import os
import duckdb
from fastapi import FastAPI, HTTPException, Query
from contextlib import asynccontextmanager
import queue

# Hugging Face Glob Pattern
DATASET_GLOB = "hf://datasets/avezattar/1CMR-compact/*.parquet"

# Thread-safe connection pool
connection_pool = queue.Queue(maxsize=3)

def init_db():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    # Speed aur Caching ke liye settings
    con.execute("SET enable_http_metadata_cache=true;")
    con.execute("SET enable_object_cache=true;")
    con.execute("SET memory_limit='500MB';") 
    con.execute("SET threads=2;") # Speed badhane ke liye 2 threads
    con.execute(f"CREATE OR REPLACE VIEW icmr AS SELECT * FROM read_parquet('{DATASET_GLOB}')")
    return con

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("DuckDB setup ho raha hai...", flush=True)
    for _ in range(3):
        connection_pool.put(init_db())
    print("Database Ready! API online.", flush=True)
    yield
    while not connection_pool.empty():
        con = connection_pool.get()
        con.close()

app = FastAPI(title="1CMR API", lifespan=lifespan)

COLUMNS = [
    "name", "fathersName", "phoneNumber", "otherNumber", "passportNumber", 
    "aadharNumber", "age", "gender", "address", "district", "pincode", "state", "town"
]

def fetch_data(sql, params):
    try:
        con = connection_pool.get(timeout=10)
    except queue.Empty:
        raise HTTPException(status_code=503, detail="Server busy. Thodi der baad try karein.")

    try:
        result = con.execute(sql, params).fetchall()
        
        response = {
            "status": "success" if result else "not_found",
            "count": len(result),
            "data": [dict(zip(COLUMNS, row)) for row in result] if result else [],
            # Yahan aapka footer add kar diya hai
            "_credits": "DEV: @NOOBSATER | CHA: @NOOB11001"
        }
        
        if not result:
            response["message"] = "Koi record nahi mila."
            
        return response
    except Exception as e:
        print(f"Error: {e}", flush=True)
        raise HTTPException(status_code=500, detail=f"Query error: {str(e)}")
    finally:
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
        ],
        "_credits": "DEV: @NOOBSATER | CHA: @NOOB11001"
    }

# 1. NAME & FATHERSNAME ENDPOINT
@app.get("/search/name")
def search_name(query: str = Query(..., description="Name ya Father's Name")):
    sql = "SELECT * FROM icmr WHERE LOWER(name) LIKE ? OR LOWER(fathersName) LIKE ? LIMIT 2"
    params = [f"%{query.lower()}%", f"%{query.lower()}%"]
    return fetch_data(sql, params)

# 2. PHONE NUMBER & OTHER NUMBER ENDPOINT
@app.get("/search/mobile")
def search_mobile(query: str = Query(..., description="10 digit mobile number")):
    clean = "".join(filter(str.isdigit, query))
    sql = "SELECT * FROM icmr WHERE phoneNumber = ? OR otherNumber = ? LIMIT 2"
    params = [clean, clean]
    return fetch_data(sql, params)

# 3. AADHAR ENDPOINT
@app.get("/search/aadhar")
def search_aadhar(query: str = Query(..., description="12 digit aadhar number")):
    clean = "".join(filter(str.isdigit, query))
    sql = "SELECT * FROM icmr WHERE aadharNumber = ? LIMIT 2" 
    params = [clean]
    return fetch_data(sql, params)

# 4. PASSPORT ENDPOINT
@app.get("/search/passport")
def search_passport(query: str = Query(..., description="Passport Number")):
    sql = "SELECT * FROM icmr WHERE passportNumber = ? LIMIT 2"
    params = [query.upper()]
    return fetch_data(sql, params)

@app.get("/schema")
def get_schema():
    try:
        con = connection_pool.get(timeout=5)
        res = con.execute("DESCRIBE SELECT * FROM icmr LIMIT 1").fetchall()
        columns = [{"name": row[0], "type": row[1]} for row in res]
        return {"status": "success", "columns": columns, "_credits": "DEV: @NOOBSATER | CHA: @NOOB11001"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        if 'con' in locals():
            connection_pool.put(con)
