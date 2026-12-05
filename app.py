import os
import duckdb
from fastapi import FastAPI, HTTPException, Query
from contextlib import asynccontextmanager

# Hugging Face Glob Pattern (Chaaron files ek saath)
DATASET_GLOB = "hf://datasets/avezattar/1CMR-compact/*.parquet"

# Global DuckDB connection
con = duckdb.connect()

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("DuckDB setup ho raha hai...", flush=True)
    con.execute("INSTALL httpfs; LOAD httpfs;")
    
    # RAM aur CPU bachane ke liye Render settings
    con.execute("SET enable_http_metadata_cache=true;")
    con.execute("SET enable_object_cache=true;")
    con.execute("SET memory_limit='400MB';") 
    con.execute("SET threads=1;") 
    
    # View create karna
    con.execute(f"CREATE OR REPLACE VIEW icmr AS SELECT * FROM read_parquet('{DATASET_GLOB}')")
    print("Database Ready! API online.", flush=True)
    yield
    con.close()

app = FastAPI(title="1CMR API", lifespan=lifespan)

# Sahi Columns ki list
COLUMNS = [
    "name", "fathersName", "phoneNumber", "otherNumber", "passportNumber", 
    "aadharNumber", "age", "gender", "address", "district", "pincode", "state", "town"
]

# Helper function
def fetch_data(sql, params):
    try:
        result = con.execute(sql, params).fetchall()
        if not result:
            return {"status": "not_found", "message": "Koi record nahi mila."}
        
        records = [dict(zip(COLUMNS, row)) for row in result]
        return {"status": "success", "count": len(records), "data": records}
    except Exception as e:
        print(f"Error: {e}", flush=True)
        raise HTTPException(status_code=500, detail=f"Query error: {str(e)}")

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

# 1. NAME & FATHERSNAME ENDPOINT
@app.get("/search/name")
def search_name(query: str = Query(..., description="Name ya Father's Name")):
    sql = "SELECT * FROM icmr WHERE LOWER(name) LIKE ? OR LOWER(fathersName) LIKE ? LIMIT 10"
    params = [f"%{query.lower()}%", f"%{query.lower()}%"]
    return fetch_data(sql, params)

# 2. PHONE NUMBER & OTHER NUMBER ENDPOINT
@app.get("/search/mobile")
def search_mobile(query: str = Query(..., description="10 digit mobile number")):
    clean = "".join(filter(str.isdigit, query))
    sql = "SELECT * FROM icmr WHERE phoneNumber = ? OR otherNumber = ? LIMIT 10"
    params = [clean, clean]
    return fetch_data(sql, params)

# 3. AADHAR ENDPOINT
@app.get("/search/aadhar")
def search_aadhar(query: str = Query(..., description="12 digit aadhar number")):
    clean = "".join(filter(str.isdigit, query))
    sql = "SELECT * FROM icmr WHERE aadharNumber = ? LIMIT 10" 
    params = [clean]
    return fetch_data(sql, params)

# 4. PASSPORT ENDPOINT
@app.get("/search/passport")
def search_passport(query: str = Query(..., description="Passport Number")):
    sql = "SELECT * FROM icmr WHERE passportNumber = ? LIMIT 10"
    params = [query.upper()] # Passport letters uppercase mein hota hai
    return fetch_data(sql, params)

# EXTRA: Schema check karne ke liye
@app.get("/schema")
def get_schema():
    try:
        res = con.execute("DESCRIBE SELECT * FROM icmr LIMIT 1").fetchall()
        columns = [{"name": row[0], "type": row[1]} for row in res]
        return {"status": "success", "columns": columns}
    except Exception as e:
        return {"status": "error", "message": str(e)}
